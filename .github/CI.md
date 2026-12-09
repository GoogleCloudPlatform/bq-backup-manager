# Continuous integration

| Workflow | Runs on | Credentials | Gate |
|---|---|---|---|
| `main.yml` | every pull request | none | lint |
| `integration.yml` — `unit` | every pull request | none | unit tests |
| `integration.yml` — `integration` | after maintainer approval | Workload Identity Federation | deploys, tests, then destroys, for real |

## Why the integration job is gated

This repository is public, so the usual advice applies with force: **never let
untrusted code run with credentials.** Four decisions follow.

**Approval first, test second.** The `integration` job is bound to the
`integration` GitHub Environment, which has required reviewers. A maintainer
reads the diff and approves the deployment before the job starts. The test
result then informs the review; it does not replace reading the code. This is
what "run the integration test before approving" has to mean when approving is
also what authorises the run.

**No long-lived credentials.** Authentication is Workload Identity Federation,
so there are no service account keys. The OIDC provider carries an attribute
condition that only accepts tokens whose claims name this exact repository.

**No environment detail in the tree.** Which project, region and identity CI
uses are GitHub Environment **secrets**, not committed values and not plaintext
variables. Nothing under `tests/`, `scripts/` or `terraform/` names a project,
organisation, billing account or user; `tests/integration` takes every such
value from the environment. GitHub masks secret values in logs.

**Fork pull requests are handled explicitly, not implicitly.** GitHub gives
fork PRs no OIDC token, by design. Rather than reaching for
`pull_request_target` — which would run base-branch workflow code against fork
code with credentials attached — a maintainer runs the workflow manually:

> Actions → Integration → Run workflow → ref `refs/pull/<number>/merge`

Same gate, stated out loud.

## Running it on a pull request

Apply the **`integration-test`** label. That is the opt-in: without it the
credential-free `unit` job still runs, but nothing deploys.

The label exists because a run awaiting approval holds its concurrency slot.
When every pull request queued a run automatically, one unreviewed pull request
blocked the integration test for all the others, and Dependabot produces those
faster than anyone approves them. Labelling also puts the decision "is this
worth deploying" in the right place.

## Lifecycle: deploy, test, destroy

Every run builds the stack from nothing and destroys it again. Expect roughly
50-55 minutes, against 35 for the incremental apply this replaces: a full
apply and a full destroy both take considerably longer than a diff, and the
Serverless VPC connector alone is several minutes in each direction. What the
extra time buys:

**No idle cost.** The Serverless VPC connector is the expensive part of an idle
stack, around $15 a month for two always-on instances. Between runs the project
now holds none.

**A real first-time deployment every run.** An apply onto a stack that has been
alive for months only exercises the diff. A broken module, an API nobody
enabled, a resource ordering that happens to work once things exist — all of it
is invisible to an incremental apply and fails a clean one.

**Diagnostics outlive the stack.** The reporting views are destroyed with it, so
a failed run dumps `v_run_summary_counts`, `v_errors_non_retryable` and
`v_audit_log_by_table` into the uploaded artifact first. The JUnit report says
which assertion failed; that file says why.

Three things make a destroy possible at all, and all three are deliberate:

* Neither the policies bucket nor the flags bucket enables `force_destroy`, so
  a deployment can never lose its backup policies to a stray destroy.
  `tests/integration/destroy_stack.sh` empties them itself, as the Terraform
  service account, immediately before each attempt — and only once the state
  shows a stack that was applied for disposal, so pointing it at a real
  deployment by mistake empties nothing.
* `results_dataset_deletion_protection` defaults to **true**, protecting the
  results dataset and the run-history log table. Only
  `tests/integration/stack.tfvars.tpl` sets it to false. Terraform reads it at
  destroy time from what the apply recorded in state, so it has to be set for
  the deploy too, not just the destroy.
* The Firestore database is created with `deletion_policy = "DELETE"`. The
  provider default, `ABANDON`, drops it from state but leaves it in the
  project, and the next apply then fails because `(default)` already exists.

### Keeping a stack for triage

Apply the **`keep-stack`** label to the pull request and the destroy step is
skipped, leaving the deployment up to inspect. Remove the label afterwards and
re-run, or run `tests/integration/destroy_stack.sh` by hand — a retained stack
bills until somebody deals with it.

## Isolation: one stack at a time, serialised

Labelled pull requests queue against the deployment slot via a concurrency
group scoped to the deploying job:

```yaml
    concurrency:
      group: integration-${{ github.repository }}
      cancel-in-progress: false
```

It sits on the job rather than the workflow so the credential-free `unit` job
never waits behind a deployment. Runs are not cancelled mid-flight, because a
half-applied or half-destroyed Terraform state is worse than a slow queue.

Parallel stacks were considered and rejected. Two things make them expensive:
the Firestore `(default)` database is a per-project singleton, and the subnet
CIDR is a fixed `10.0.0.0/24`. Supporting parallelism would mean threading a
prefix through roughly 25 resource names — with only about nine characters of
headroom before the 30-character service-account limit — allocating a CIDR per
stack, and moving Firestore into a shared base stack. A project per run avoids
all of that but adds project quota, billing and cleanup machinery.

This repository saw thirteen pull requests in three years. Queueing costs
minutes; a wrong isolation design costs correctness. Revisit if that changes.

Images are tagged `pr-<number>` rather than `latest`, so the images a run
deploys are the ones it built, and they can still be identified in Artifact
Registry after the stack they ran on is gone.

## Required secrets

Set these on the `integration` environment rather than at repository level, so
they are reachable only from a job that has passed the approval gate.

| Secret | Shape |
|---|---|
| `GCP_PROJECT_ID` | `<project-id>` |
| `GCP_REGION` | `<region>` |
| `GCP_BACKUP_BUCKET` | `<bucket-name>` |
| `GCP_CI_SERVICE_ACCOUNT` | `<name>@<project-id>.iam.gserviceaccount.com` |
| `GCP_CLOUDBUILD_SERVICE_ACCOUNT` | `<name>@<project-id>.iam.gserviceaccount.com` |
| `GCP_WIF_PROVIDER` | `projects/<number>/locations/global/workloadIdentityPools/<pool>/providers/<provider>` |

## Setting up a CI project

Use a project dedicated to CI, separate from anyone's development sandbox, so
a public repository's CI cannot reach work in progress.

```bash
export PROJECT_ID=<project-id>
export COMPUTE_REGION=<region>
export REPO=<owner>/<repo>

# Solution prerequisites, from this repository's own scripts.
./scripts/enable_gcp_apis.sh
./scripts/prepare_terraform_service_account.sh
./scripts/prepare_backup_operation_projects_for_terraform.sh "$PROJECT_ID"

gcloud artifacts repositories create docker-repo --repository-format=docker \
  --location="$COMPUTE_REGION" --project="$PROJECT_ID"

# A build identity: projects created after mid-2024 have no legacy one.
gcloud iam service-accounts create bqbm-cloudbuild --project="$PROJECT_ID"

# The identity GitHub federates into.
gcloud iam service-accounts create bqbm-ci --project="$PROJECT_ID"

gcloud iam workload-identity-pools create github \
  --project="$PROJECT_ID" --location=global

gcloud iam workload-identity-pools providers create-oidc github \
  --project="$PROJECT_ID" --location=global --workload-identity-pool=github \
  --issuer-uri="https://token.actions.githubusercontent.com" \
  --attribute-mapping="google.subject=assertion.sub,attribute.repository=assertion.repository,attribute.repository_owner=assertion.repository_owner" \
  --attribute-condition="assertion.repository == '${REPO}'"

PROJECT_NUMBER=$(gcloud projects describe "$PROJECT_ID" --format='value(projectNumber)')
gcloud iam service-accounts add-iam-policy-binding \
  "bqbm-ci@${PROJECT_ID}.iam.gserviceaccount.com" \
  --project="$PROJECT_ID" --role=roles/iam.workloadIdentityUser \
  --member="principalSet://iam.googleapis.com/projects/${PROJECT_NUMBER}/locations/global/workloadIdentityPools/github/attribute.repository/${REPO}"
```

The CI identity also needs to act as the Terraform and Cloud Build service
accounts — `roles/iam.serviceAccountTokenCreator` and
`roles/iam.serviceAccountUser` on each — and enough project-level access to
apply the stack.

Two things Terraform does not create, because the solution deliberately leaves
backup destinations to the data teams (README, "Assumptions"): the backup
dataset and the bucket named by `GCP_BACKUP_BUCKET`.

Note for an Argolis organisation: `constraints/iam.allowedPolicyMemberDomains`
does **not** block the `principalSet://` binding above, despite restricting IAM
members by customer ID. No org-policy exception is needed.

## Why the run begins with a discarded dry run

`BQBM_WARMUP=true`. The first requests out of a freshly deployed stack fail
with `403 VPC network mapping unavailable` while routing propagates — observed
on a CI project's first deployment, where the Tagger failed exactly once and
every later phase passed. That was with a Serverless VPC Access connector,
which the services no longer use, but direct VPC egress still has a network
interface and a private DNS zone to settle after a deploy, and a discarded run
costs a minute. CI always tests straight after a deploy, so it always warms up
first. Locally it is off by default, since an already-running stack does not
need it.
