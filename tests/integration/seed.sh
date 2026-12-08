#!/bin/bash
#
# Creates the fixtures the integration test runs against. Idempotent.
#
# The fixture matrix exists to make each policy resolution level and each backup
# method observable in the results, so that a regression in one shows up as a
# specific failed assertion rather than a vague one.
#
#   dataset                table               resolves to       method
#   ---------------------- ------------------- ----------------- -----------------
#   bqbm_test_source       t_default           default_policy    Both
#   bqbm_test_source       t_table_override    table_overrides   GCS Snapshot
#   bqbm_test_source       t_manual            MANUAL file       Both
#   bqbm_test_source       t_excluded_test     never dispatched  -
#   bqbm_test_ds_override  t_dataset_scoped    dataset_overrides BigQuery Snapshot
#
# Precedence is table > dataset > project > folder > default, so observing N
# distinct levels needs N nested scopes. This deployment deliberately configures
# no project or folder override, which is what makes default_policy observable;
# parsing of all five levels is covered by FallbackBackupPolicyTest.
#
# The deployment under test must have been given a matching fallback policy --
# see tests/integration/README.md.

set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${HERE}/config.sh"
source "${HERE}/lib/gcp.sh"

log() { echo -e "\n=== $* ==="; }

mk_dataset() {
  local name="$1"
  if ! bq --project_id="${BQBM_PROJECT_ID}" show --dataset "${BQBM_PROJECT_ID}:${name}" &>/dev/null; then
    bq --project_id="${BQBM_PROJECT_ID}" mk --dataset \
      --location="${BQBM_DATA_REGION}" \
      --description="BQ Backup Manager integration test fixtures" \
      "${BQBM_PROJECT_ID}:${name}"
  fi
}

mk_table() {
  local dataset="$1" table="$2"
  bq --project_id="${BQBM_PROJECT_ID}" query --use_legacy_sql=false --quiet --nouse_cache \
    "CREATE TABLE IF NOT EXISTS \`${BQBM_PROJECT_ID}.${dataset}.${table}\`
     AS SELECT
       id,
       CONCAT('row-', CAST(id AS STRING)) AS label,
       CURRENT_TIMESTAMP()                AS created_at
     FROM UNNEST(GENERATE_ARRAY(1, 10)) AS id" >/dev/null
}

log "Datasets"
mk_dataset "${BQBM_TEST_DATASET}"
mk_dataset "${BQBM_TEST_DATASET_SCOPED}"

log "Tables"
for t in "${BQBM_TABLE_DEFAULT}" "${BQBM_TABLE_TABLE_OVERRIDE}" \
         "${BQBM_TABLE_MANUAL}" "${BQBM_TABLE_EXCLUDED}"; do
  echo "  ${BQBM_TEST_DATASET}.${t}"
  mk_table "${BQBM_TEST_DATASET}" "${t}"
done
echo "  ${BQBM_TEST_DATASET_SCOPED}.${BQBM_TABLE_DATASET_SCOPED}"
mk_table "${BQBM_TEST_DATASET_SCOPED}" "${BQBM_TABLE_DATASET_SCOPED}"

# A MANUAL policy outranks every fallback level. Field names are the
# @SerializedName values on BackupPolicy.
#
# backup_time_travel_offset_days is 0 because a table created moments ago has no
# time travel history to snapshot from; any larger value fails on fresh
# fixtures.
#
# backup_cron is yearly so the cron phase can assert that a table backed up
# moments ago is not yet due. Any shorter schedule has a window where that is
# false -- a 6-hourly cron run at 11:59 is genuinely due again at 12:00 -- and
# the test would fail for a correct product.
log "MANUAL policy for ${BQBM_TABLE_MANUAL}"
cat <<EOF | gcloud storage cp - \
  "gs://${BQBM_POLICIES_BUCKET}/policy/project=${BQBM_PROJECT_ID}/dataset=${BQBM_TEST_DATASET}/table=${BQBM_TABLE_MANUAL}/backup_policy.json"
{
  "config_source": "MANUAL",
  "backup_cron": "0 0 0 1 1 *",
  "backup_method": "Both",
  "backup_time_travel_offset_days": "0",
  "backup_storage_project": "${BQBM_PROJECT_ID}",
  "backup_operation_project": "${BQBM_PROJECT_ID}",
  "bq_snapshot_storage_dataset": "${BQBM_BACKUP_DATASET}",
  "bq_snapshot_expiration_days": "1",
  "gcs_snapshot_storage_location": "gs://${BQBM_BACKUP_BUCKET}/",
  "gcs_snapshot_format": "AVRO_SNAPPY",
  "gcs_avro_use_logical_types": "true"
}
EOF

log "Fixtures ready in ${BQBM_PROJECT_ID}"
