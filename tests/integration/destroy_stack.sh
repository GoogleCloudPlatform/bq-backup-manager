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
# Safe to run when nothing is deployed: destroying an empty state is a no-op.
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
  local bucket="$1"

  if ! gcloud storage buckets describe "gs://${bucket}" \
       --impersonate-service-account="${TF_SA_EMAIL}" &>/dev/null; then
    echo "  gs://${bucket} is not there, nothing to empty"
    return 0
  fi

  echo "  emptying gs://${bucket}"
  # Also fails when the bucket is already empty, which is not an error here.
  gcloud storage rm --recursive --quiet \
    --impersonate-service-account="${TF_SA_EMAIL}" \
    "gs://${bucket}/**" >/dev/null 2>&1 || true
}

# Empty immediately before each destroy attempt, not once up front: the
# services are still serving until Terraform removes them, so anything that
# reaches one in the meantime writes a file back into a bucket that was emptied
# a moment ago.
destroy_attempt() {
  log "Emptying the buckets Terraform refuses to delete while they hold objects"
  empty_bucket "${BQBM_POLICIES_BUCKET}"
  empty_bucket "${BQBM_FLAGS_BUCKET}"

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
