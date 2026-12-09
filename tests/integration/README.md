# Integration test

Verifies a **deployed** BigQuery Backup Manager end to end: that the services
are serving, that a scan resolves the right scope, that each policy level and
backup method produces the artifacts it should, and that backup state is
persisted and honoured on the next run.

It is written to be the merge gate for changes to this repository, so it runs
unattended, takes its whole configuration from environment variables, and can
emit a JUnit report.

```bash
BQBM_PROJECT_ID=my-project tests/integration/seed.sh
BQBM_PROJECT_ID=my-project tests/integration/run_integration_test.sh
```

Roughly four minutes, most of it waiting for the log sink that feeds the
reporting views. It needs a deployment to run against; it does not create one.
CI deploys a stack per run and destroys it afterwards (`.github/CI.md`), which
takes the run from four minutes to around 50.

## Configuration

`BQBM_PROJECT_ID` is the only required variable. Everything else defaults to
what `terraform/variables.tf` produces for that project, so a standard
deployment needs nothing further. See `config.sh` for the full list; the ones
worth knowing:

| Variable | Default | Purpose |
|---|---|---|
| `BQBM_PROJECT_ID` | — | Project hosting the deployment |
| `BQBM_COMPUTE_REGION` / `BQBM_DATA_REGION` | `europe-west1` | Must match the deployment |
| `BQBM_BACKUP_DATASET` / `BQBM_BACKUP_BUCKET` | `bqbm_backups` / `<project>-bqbm-backups` | Where the fallback policy sends backups |
| `BQBM_JUNIT_OUT` | unset | Write a JUnit XML report here |
| `BQBM_RUN_COMPLETE_TIMEOUT` | `900` | Raise under CI load |
| `BQBM_STATE_BUCKET` / `BQBM_STATE_PREFIX` | `<project>-bq-backup-mgr` / `terraform-state` | Terraform state `destroy_stack.sh` operates on; must match the deploy |
| `BQBM_POLICIES_BUCKET` / `BQBM_FLAGS_BUCKET` | `<project>-bq-backup-manager-policies` / `-flags` | Emptied before a destroy; override if the deployment renamed them |
| `BQBM_WARMUP` | `false` | Discard one dry run first; set when testing straight after a deploy |

No variable has a default that names a real project, organisation, billing
account or user, and none is committed. This repository is public: supply them
from your shell, from a gitignored env file, or from CI secrets.

Credentials come from Application Default Credentials, so the same scripts work
under a developer login, a service account, or Workload Identity Federation.

## Phases

Select with `--phase health,scope` (default: all four, in order).

| Phase | Cost | What only this phase catches |
|---|---|---|
| `health` | none | A revision that failed to start. Without it a crash-looping service surfaces only as a timeout many minutes later. |
| `scope` | none | Scan scope and exclusion, via a dry run. |
| `backup` | a few snapshots | The real path: service invocations, policy resolution per level, backup method per table, and the artifacts. |
| `cron` | none | That the Tagger persisted `last_backup_at` and the Configurator reads it. A broken Tagger passes `backup` cleanly. |

Runs are started by publishing to the dispatcher Pub/Sub topic rather than
forcing the Cloud Scheduler job, so each phase chooses its own
`isForceRun`/`isDryRun` without depending on a payload fixed at deploy time.
Each run is identified by its `run_id` — `currentTimeMillis` plus a suffix — so
concurrent activity in the project cannot be mistaken for this test's own.

## What it asserts, and why that shape

**Artifacts, not just logs.** The reporting views are built from log records, so
a service that reported success without producing output would still look
healthy. The `backup` phase checks for the snapshot tables and the GCS objects
themselves, and asserts their *absence* where the policy excludes them.

**Service invocations balance.** Every service must have both started and
finished. A `START` without a matching `END` is a service that was invoked and
died mid-request, which otherwise shows up only as a missing artifact somewhere
further down.

## The fixture matrix

`seed.sh` creates two datasets so each policy resolution level and each backup
method is observable independently:

| Dataset | Table | Resolves to | Method |
|---|---|---|---|
| `bqbm_test_source` | `t_default` | `default_policy` | Both |
| `bqbm_test_source` | `t_table_override` | `table_overrides` | GCS Snapshot |
| `bqbm_test_source` | `t_manual` | MANUAL policy file | Both |
| `bqbm_test_source` | `t_excluded_test` | never dispatched | — |
| `bqbm_test_ds_override` | `t_dataset_scoped` | `dataset_overrides` | BigQuery Snapshot |

## Contract with the deployment

The test asserts which policy level won, so the deployment must have been given
a matching `fallback_policy`. `stack.tfvars.tpl` in this directory is that
policy; `render_tfvars.sh` fills in the project, regions and image names from
the environment and writes a `.tfvars` file for `terraform apply`:

```bash
BQBM_PROJECT_ID=my-project tests/integration/render_tfvars.sh /tmp/stack.tfvars
terraform -chdir=terraform apply -var-file=/tmp/stack.tfvars
```

Three things about that policy are load-bearing:

**No project or folder override.** Resolution runs table > dataset > project >
folder > default, so adding either would shadow `default_policy` and make the
default level unobservable. Only as many distinct levels can be observed as
there are nested scopes, which in a single project means table, dataset and
default. Parsing of all five levels is covered by `FallbackBackupPolicyTest`.

**`backup_time_travel_offset_days` is `0`.** The upstream example uses `7`. A
table created moments ago has no time travel history seven days back, so every
snapshot of a freshly seeded fixture would fail.

**`backup_cron` is yearly** (`0 0 0 1 1 *`). The `cron` phase asserts that a
table backed up moments ago is not yet due, and any shorter schedule has a
window where that is false — a 6-hourly cron run at 11:59 is genuinely due
again at 12:00. A yearly cron does not weaken the assertion, because a table
whose state was never persisted has a null `last_backup_at` and is treated as
due regardless of cron.

## Fixtures and cleanup

`seed.sh` is idempotent. `teardown.sh` removes the datasets and the policy and
state files; `teardown.sh --artifacts` also removes the snapshots and exports.

Run `teardown.sh` whenever the fixture matrix changes. Stale tables left in the
test datasets are still in scan scope, so they skew the dispatched-table counts
and the resulting failure looks like a product bug rather than leftover state.

Fixtures are not part of the stack, which matters now that CI destroys the
stack after every run: `seed.sh` creates its datasets directly, and the backup
dataset and bucket are outside the solution by design. All of it outlives a
`destroy_stack.sh`, so `teardown.sh` is still the thing that resets it.

## Destroying a stack

`destroy_stack.sh` removes the deployment, and is what CI runs after every run
so nothing idles between them:

```bash
BQBM_PROJECT_ID=my-project tests/integration/destroy_stack.sh [tfvars-path]
```

Without a tfvars path it renders a temporary one from the environment, the same
way the deploy does. It reads the same remote state the deploy writes, so the
state bucket has to exist; an empty state destroys nothing and succeeds.

The stack has to have been applied with `results_dataset_deletion_protection =
false`, which `stack.tfvars.tpl` sets. The variable defaults to true, which
protects the results dataset and the run-history log table, and Terraform reads
it at destroy time from what the apply recorded in state — so a stack deployed
with the default cannot be destroyed until it is re-applied with the flag off.

Neither the policies bucket nor the flags bucket enables `force_destroy`, on
purpose: a real deployment must not be able to lose its backup policies to a
stray destroy. Terraform therefore refuses to delete them while they hold
objects, and after a run both hold some, so the script empties them itself, as
the Terraform service account — no permission beyond the impersonation the
deploy already needs. It does that only for a state that holds a stack applied
for disposal, so a mistyped project cannot cost somebody their backup policies
on the way to destroying nothing.

## Diagnostics from a failed run

The reporting views live in the stack, so destroying it erases the evidence.
`collect_diagnostics.sh` writes the last runs from `v_run_summary_counts`,
every row of `v_errors_non_retryable` and the per-table detail of the most
recent run to a file:

```bash
BQBM_PROJECT_ID=my-project tests/integration/collect_diagnostics.sh /tmp/diag.txt
```

CI runs it when the test fails and uploads the file with the JUnit report. It
is best effort and always exits 0: a diagnostic that fails the build replaces
the failure you were investigating with one of its own.

## Standing up an environment to test against

The test needs a deployment; it does not create one. Use the repository's own
deployment path, which is what CI does too, so the test exercises the
documented route rather than a parallel one:

```bash
export BQBM_PROJECT_ID=my-project
export PROJECT_ID=$BQBM_PROJECT_ID COMPUTE_REGION=europe-west1 DATA_REGION=europe-west1

./scripts/enable_gcp_apis.sh
./scripts/prepare_terraform_service_account.sh
./scripts/deploy_services_cloudbuild.sh

tests/integration/render_tfvars.sh /tmp/stack.tfvars
terraform -chdir=terraform init -backend-config="bucket=${PROJECT_ID}-bq-backup-mgr" \
  -backend-config="prefix=terraform-state"
terraform -chdir=terraform apply -var-file=/tmp/stack.tfvars

./scripts/prepare_data_projects.sh "$PROJECT_ID"
./scripts/prepare_backup_storage_projects.sh "$PROJECT_ID"
./scripts/prepare_backup_operation_projects.sh "$PROJECT_ID"
```

Two steps Terraform does not cover: the backup destination dataset and bucket
your fallback policy points at (`BQBM_BACKUP_DATASET`, `BQBM_BACKUP_BUCKET`),
which are intentionally outside the solution (README, "Assumptions"), and the
Firestore TTL policy from the README's "Manual Deployment" section.

`tests/integration/destroy_stack.sh` takes it down again when you are done.
