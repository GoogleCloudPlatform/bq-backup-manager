#!/bin/bash
#
# Destroys the deployment the integration test ran against.
#
# CI deploys a stack, tests it, and calls this; nothing is left running between
# runs. That costs deployment time on every run and buys two things: no idle
# spend on a Serverless VPC connector nobody is using, and a test that
# exercises a first-time deployment rather than an incremental update to a
# stack that has been alive for months.
#
#   BQBM_PROJECT_ID=my-project tests/integration/destroy_stack.sh [tfvars-path]
#
# The tfvars file only has to satisfy Terraform's required variables; a destroy
# ignores the rest. Without one, render_tfvars.sh produces a temporary file
# from the BQBM_* environment, exactly as the deploy does.
#
# Safe to run against an existing but empty Terraform state: a destroy of
# nothing is a no-op. It does need the state bucket to exist, since it reads
# the same remote state the deploy writes.
#
# Nothing outside the stack is touched. The fixture datasets, the backup
# dataset and bucket, the Terraform state bucket and the service images all
# live outside Terraform, and all survive this.

set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${HERE}/config.sh"

TERRAFORM_DIR="$(cd "${HERE}/../../terraform" && pwd)"
TF_SA_EMAIL="${BQBM_TF_SERVICE_ACCOUNT}@${BQBM_PROJECT_ID}.iam.gserviceaccount.com"

log() { echo -e "\n=== $* ==="; }

TFVARS="${1:-}"
if [[ -z "${TFVARS}" ]]; then
  TFVARS="$(mktemp -t bqbm-destroy-XXXXXX.tfvars)"
  trap 'rm -f "${TFVARS}"' EXIT
fi

# Render one if it is not there. A CI run that failed before the deploy step
# never produced a tfvars file, and a destroy must still work for it.
[[ -f "${TFVARS}" ]] || "${HERE}/render_tfvars.sh" "${TFVARS}" >/dev/null

# Terraform will not delete a bucket that still holds objects unless the bucket
# declares force_destroy, and neither of these does -- deliberately. A real
# deployment must not let a stray destroy take the backup policies with it. So
# the emptying lives here, in the test harness, where it is explicit, rather
# than becoming a property of the deployment.
#
# Both buckets are non-empty after any real run: the Tagger writes policy and
# state files to the policies bucket, and every service writes flag files to
# the flags bucket.
#
# Done as the Terraform service account, which owns the buckets, so it needs no
# permission beyond the impersonation CI and developers already have.
empty_bucket() {
  local bucket="$1" err

  if ! err=$(gcloud storage buckets describe "gs://${bucket}" \
             --impersonate-service-account="${TF_SA_EMAIL}" 2>&1 >/dev/null); then
    # A bucket that is not there needs no emptying. Anything else -- an
    # expired token, a missing permission -- must not be reported that way, or
    # a destroy that later stops on a bucket nobody emptied looks inexplicable.
    # The destroy still goes ahead: the bucket may well be empty already, and
    # leaking a whole stack over a permission wrinkle is the worse outcome.
    if [[ "${err}" == *"not found"* || "${err}" == *"404"* ]]; then
      echo "  gs://${bucket} is not there, nothing to empty"
    else
      echo "  cannot inspect gs://${bucket}, leaving it as it is: ${err}" >&2
    fi
    return 0
  fi

  echo "  emptying gs://${bucket}"
  # Also fails when the bucket is already empty, which is not an error here.
  gcloud storage rm --recursive --quiet \
    --impersonate-service-account="${TF_SA_EMAIL}" \
    "gs://${bucket}/**" >/dev/null 2>&1 || true
}

# True when the state says this stack was applied as a disposable one, with
# results_dataset_deletion_protection = false. Nothing but an integration stack
# is applied that way.
#
# The emptying below is irreversible and the destroy that justifies it is not
# guaranteed to follow -- a real deployment stops at its protected log table --
# so a mistyped BQBM_PROJECT_ID would otherwise cost somebody their backup
# policies and destroy nothing.
stack_is_disposable() {
  local protection
  # map(tostring) before the default: jq's "//" treats a literal false as
  # absent, which is exactly the value being looked for here.
  protection=$(terraform -chdir="${TERRAFORM_DIR}" show -json 2>/dev/null \
    | jq -r '[.. | objects
               | select(.address? == "module.bigquery.google_bigquery_table.logging_table")
               | .values.deletion_protection] | map(tostring) | first // empty')
  [[ "${protection}" == "false" ]]
}

# Empty immediately before each destroy attempt, not once up front: the
# services are still serving until Terraform removes them, so anything that
# reaches one in the meantime writes a file back into a bucket that was emptied
# a moment ago.
destroy_attempt() {
  if stack_is_disposable; then
    log "Emptying the buckets Terraform refuses to delete while they hold objects"
    empty_bucket "${BQBM_POLICIES_BUCKET}"
    empty_bucket "${BQBM_FLAGS_BUCKET}"
  else
    log "Leaving the buckets alone"
    echo "  the state holds no disposable stack, so nothing here empties a"
    echo "  bucket; a destroy that then stops on one is telling you the"
    echo "  deployment was not applied for disposal"
  fi

  log "Terraform destroy"
  terraform -chdir="${TERRAFORM_DIR}" destroy -auto-approve -input=false \
    -var-file="${TFVARS}"
}

log "Terraform init"
terraform -chdir="${TERRAFORM_DIR}" init -reconfigure -input=false \
  -backend-config="bucket=${BQBM_STATE_BUCKET}" \
  -backend-config="prefix=${BQBM_STATE_PREFIX}" \
  -backend-config="impersonate_service_account=${TF_SA_EMAIL}"

# One retry. A destroy is resumable, and what interrupts it part way through is
# usually transient: the impersonated access token the providers use expires
# after 20 minutes, and a delete that raced an in-flight dependency succeeds
# once that dependency is gone. A second failure is real, and the caller should
# see it -- a leaked stack has to be somebody's problem.
if ! destroy_attempt; then
  log "Destroy did not complete; retrying once"
  destroy_attempt
fi

log "Stack destroyed"
