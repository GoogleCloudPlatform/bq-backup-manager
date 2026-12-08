#!/bin/bash
#
# Removes everything seed.sh created, plus the policies, state and backup
# artifacts the run produced. Idempotent.
#
# Worth running when the fixture matrix changes: stale tables left in the test
# datasets are still in scan scope, so they skew the dispatched-table counts the
# assertions depend on and the failure looks like a product bug.
#
#   --artifacts   also delete the snapshots and exports the runs produced
#
# Leaves the deployment itself alone.

set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${HERE}/config.sh"
source "${HERE}/lib/gcp.sh"

WITH_ARTIFACTS=false
[[ "${1:-}" == "--artifacts" ]] && WITH_ARTIFACTS=true

log() { echo -e "\n=== $* ==="; }

log "Fixture datasets"
for ds in "${BQBM_TEST_DATASET}" "${BQBM_TEST_DATASET_SCOPED}"; do
  if bq --project_id="${BQBM_PROJECT_ID}" show --dataset "${BQBM_PROJECT_ID}:${ds}" &>/dev/null; then
    echo "  removing ${ds}"
    bq --project_id="${BQBM_PROJECT_ID}" rm -r -f --dataset "${BQBM_PROJECT_ID}:${ds}"
  fi
done

# Policies and state are keyed by table path, so removing the tables alone would
# leave entries that make the next run look like a repeat rather than a first
# backup, which changes what the cron phase asserts.
log "Backup policies and state for fixture tables"
for ds in "${BQBM_TEST_DATASET}" "${BQBM_TEST_DATASET_SCOPED}"; do
  for kind in policy state; do
    gcloud storage rm --recursive \
      "gs://${BQBM_POLICIES_BUCKET}/${kind}/project=${BQBM_PROJECT_ID}/dataset=${ds}/**" \
      2>/dev/null || true
  done
done

if [[ "${WITH_ARTIFACTS}" == true ]]; then
  log "Backup artifacts"
  for ds in "${BQBM_TEST_DATASET}" "${BQBM_TEST_DATASET_SCOPED}"; do
    gcloud storage rm --recursive \
      "gs://${BQBM_BACKUP_BUCKET}/${BQBM_PROJECT_ID}/${ds}/**" 2>/dev/null || true
  done

  # Snapshot names embed the source project, dataset and table.
  snapshots=$(bq_json "
    SELECT table_name FROM \`${BQBM_PROJECT_ID}.${BQBM_BACKUP_DATASET}\`.INFORMATION_SCHEMA.TABLES
    WHERE table_type = 'SNAPSHOT'" | jq -r '.[].table_name')
  for t in ${snapshots}; do
    bq --project_id="${BQBM_PROJECT_ID}" rm -f -t "${BQBM_PROJECT_ID}:${BQBM_BACKUP_DATASET}.${t}" || true
  done
fi

log "Teardown complete"
