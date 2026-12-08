#!/bin/bash
#
# Renders stack.tfvars.tpl into a .tfvars file Terraform can apply.
#
# The template carries the fallback policy the test asserts against; this fills
# in the project, regions and image names from the BQBM_* environment. Nothing
# identifying is committed: the rendered file is gitignored (.gitignore already
# excludes *.tfvars) and the template names no environment.
#
#   BQBM_PROJECT_ID=my-project tests/integration/render_tfvars.sh [output-path]

set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${HERE}/config.sh"

OUT="${1:-${HERE}/stack.tfvars}"

# Substitute only the names we own, so Terraform's own ${...} interpolations
# would survive if any were ever added to the template.
envsubst \
  '$BQBM_PROJECT_ID $BQBM_COMPUTE_REGION $BQBM_DATA_REGION
   $BQBM_TF_SERVICE_ACCOUNT $BQBM_TEST_DATASET $BQBM_TEST_DATASET_SCOPED
   $BQBM_TABLE_TABLE_OVERRIDE $BQBM_BACKUP_DATASET $BQBM_BACKUP_BUCKET
   $BQBM_DISPATCHER_IMAGE $BQBM_CONFIGURATOR_IMAGE $BQBM_SNAPSHOTER_BQ_IMAGE
   $BQBM_SNAPSHOTER_GCS_IMAGE $BQBM_TAGGER_IMAGE' \
  < "${HERE}/stack.tfvars.tpl" > "${OUT}"

echo "Rendered ${OUT}"
