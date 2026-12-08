#!/bin/bash
#
# End-to-end integration test for a deployed BigQuery Backup Manager.
#
# Exits 0 only if the deployment actually listed, filtered, snapshotted,
# exported and tagged the fixture tables. Designed to be the merge gate for
# changes to this repository, so it runs unattended, reads its whole
# configuration from BQBM_* environment variables (see config.sh), and can emit
# a JUnit report for CI.
#
#   BQBM_PROJECT_ID=my-project tests/integration/run_integration_test.sh
#   BQBM_PROJECT_ID=my-project BQBM_JUNIT_OUT=out/results.xml \
#     tests/integration/run_integration_test.sh --phase health,backup
#
# Phases, each catching something the others cannot:
#
#   health   the stack is deployed and serving, before anything is published
#   scope    scan scope and exclusion resolve correctly, at no cost (dry run)
#   backup   the real path: service invocations, policy resolution per level,
#            backup method per table, and the artifacts themselves
#   cron     the Tagger persisted state and the Configurator honours it
#
# Prerequisites: the solution is deployed, tests/integration/seed.sh has run,
# and the deployment's fallback policy matches tests/integration/README.md.

set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${HERE}/config.sh"
source "${HERE}/lib/gcp.sh"
source "${HERE}/lib/assert.sh"

PHASES="health,scope,backup,cron"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --phase) PHASES="$2"; shift 2 ;;
    --phase=*) PHASES="${1#*=}"; shift ;;
    -h|--help) sed -n '2,25p' "$0" | sed 's/^# \?//'; exit 0 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done
has_phase() { [[ ",${PHASES}," == *",$1,"* ]]; }

RESULTS="${BQBM_PROJECT_ID}.${BQBM_RESULTS_DATASET}"
BACKUP_RUN_ID=""

# --- Triggering ---------------------------------------------------------------

# trigger_run <is_force_run> <is_dry_run> -- publishes a scan request and echoes
# the epoch-millisecond mark to correlate the resulting run against.
#
# Publishing to the dispatcher topic rather than forcing the Cloud Scheduler job
# keeps each phase free to choose its own flags, and avoids depending on a
# scheduler whose payload is fixed at deploy time. run_id is currentTimeMillis
# plus a suffix (TrackingHelper), so the mark identifies this run unambiguously.
trigger_run() {
  local force="$1" dry="$2" mark
  mark=$(date +%s%3N)

  local payload
  payload=$(jq -nc \
    --argjson force "${force}" \
    --argjson dry "${dry}" \
    --arg ds1 "${BQBM_PROJECT_ID}.${BQBM_TEST_DATASET}" \
    --arg ds2 "${BQBM_PROJECT_ID}.${BQBM_TEST_DATASET_SCOPED}" \
    --arg excl "${BQBM_EXCLUDE_REGEX}" \
    '{
      isForceRun: $force,
      isDryRun: $dry,
      bigQueryScope: {
        folderIncludeList: [], projectIncludeList: [], projectExcludeList: [],
        datasetIncludeList: [$ds1, $ds2], datasetExcludeList: [],
        tableIncludeList: [], tableExcludeList: [$excl]
      }
    }')

  pubsub_publish "${BQBM_DISPATCHER_TOPIC}" "${payload}"
  echo "${mark}"
}

RUN_ID=""
await_run() {
  local suffix="$1" mark="$2"
  _probe() {
    RUN_ID=$(bq_scalar "
      SELECT run_id FROM \`${RESULTS}.v_run_summary_counts\`
      WHERE ENDS_WITH(run_id, '${suffix}')
        AND CAST(SUBSTR(run_id, 1, 13) AS INT64) >= ${mark}
      ORDER BY run_id DESC LIMIT 1")
    [[ -n "${RUN_ID}" ]]
  }
  await "${BQBM_RUN_APPEAR_TIMEOUT}" "${BQBM_POLL_INTERVAL}" \
        "run '${suffix}' to reach the reporting views" _probe
}

await_completion() {
  local run_id="$1"
  _probe() {
    [[ "$(bq_scalar "
      SELECT progress.incomplete_requests FROM \`${RESULTS}.v_run_summary_counts\`
      WHERE run_id = '${run_id}'")" == "0" ]]
  }
  await "${BQBM_RUN_COMPLETE_TIMEOUT}" "${BQBM_POLL_INTERVAL}" \
        "run ${run_id} to complete" _probe
}

# --- health -------------------------------------------------------------------

phase_health() {
  suite "health: the deployment is serving"

  # Nothing downstream is meaningful if a revision failed to start, and a
  # crash-looping service otherwise shows up only as a timeout many minutes
  # later.
  for svc in "${BQBM_SERVICE_DISPATCHER}" "${BQBM_SERVICE_CONFIGURATOR}" \
             "${BQBM_SERVICE_SNAPSHOTER_BQ}" "${BQBM_SERVICE_SNAPSHOTER_GCS}" \
             "${BQBM_SERVICE_TAGGER}"; do
    local ready
    ready=$(gcloud run services describe "${svc}" \
              --project="${BQBM_PROJECT_ID}" --region="${BQBM_COMPUTE_REGION}" \
              --format='value(status.conditions[0].status)' 2>/dev/null)
    assert_eq "True" "${ready}" "health: Cloud Run service ${svc} is Ready"
  done

  local topics
  topics=$(gcloud pubsub topics list --project="${BQBM_PROJECT_ID}" \
             --format='value(name)' 2>/dev/null | grep -c . )
  assert_ge 5 "${topics}" "health: Pub/Sub topics exist"

  local views
  views=$(bq_scalar "
    SELECT COUNT(1) FROM \`${BQBM_PROJECT_ID}.${BQBM_RESULTS_DATASET}\`.INFORMATION_SCHEMA.TABLES
    WHERE table_name LIKE 'v_%'")
  assert_ge 10 "${views}" "health: reporting views exist"
}

# --- scope --------------------------------------------------------------------

phase_scope() {
  suite "scope: scan scope and exclusion (dry run)"

  local mark run_id
  mark=$(trigger_run false true)
  if ! await_run "-D" "${mark}"; then
    fail "scope: dry run never appeared in the reporting views"
    return
  fi
  run_id="${RUN_ID}"
  echo "  run_id: ${run_id}"

  assert_eq "${BQBM_EXPECTED_DISPATCHED}" \
    "$(bq_scalar "SELECT dispatched_table_requests FROM \`${RESULTS}.v_run_summary_counts\` WHERE run_id = '${run_id}'")" \
    "scope: dispatched every in-scope table"

  assert_eq "0" \
    "$(bq_scalar "SELECT COUNT(1) FROM \`${RESULTS}.v_audit_log_by_table\` WHERE run_id = '${run_id}' AND tablespec = '${FQ_EXCLUDED}'")" \
    "scope: exclusion regex kept ${BQBM_TABLE_EXCLUDED} out"

  assert_eq "0" \
    "$(bq_scalar "SELECT COUNT(1) FROM \`${RESULTS}.v_errors_non_retryable\` WHERE run_id = '${run_id}'")" \
    "scope: no non-retryable errors"

  # A dry run must not touch anything. The run id is embedded in every snapshot
  # table name, so its absence there is the proof.
  assert_eq "0" \
    "$(bq_scalar "SELECT COUNT(1) FROM \`${BQBM_PROJECT_ID}.${BQBM_BACKUP_DATASET}\`.INFORMATION_SCHEMA.TABLES WHERE table_name LIKE '%${run_id}%'")" \
    "scope: dry run created no snapshots"
}

# --- backup -------------------------------------------------------------------

# assert_table <tablespec> <label> <policy-source-fragment> <method> <expect-bq> <expect-gcs>
_assert_table() {
  local spec="$1" label="$2" source_fragment="$3" method="$4" want_bq="$5" want_gcs="$6"
  local run_id="${BACKUP_RUN_ID}"

  local row
  row=$(bq_json "
    SELECT backup_policy_source, backup_method, is_backup_time
    FROM \`${RESULTS}.v_audit_log_by_table\`
    WHERE run_id = '${run_id}' AND tablespec = '${spec}' LIMIT 1")

  if [[ "$(echo "${row}" | jq -r 'length')" == "0" ]]; then
    fail "backup/${label}: table was never processed" "no audit row for ${spec}"
    return
  fi

  assert_contains "${source_fragment}" "$(echo "${row}" | jq -r '.[0].backup_policy_source')" \
    "backup/${label}: policy resolved from the expected level"
  assert_eq "${method}" "$(echo "${row}" | jq -r '.[0].backup_method')" \
    "backup/${label}: backup method"

  # Artifacts, not just logs. The reporting views are built from log records and
  # would look healthy if a service reported success without producing output.
  local dataset table snapshots objects
  dataset="${spec#*.}"; dataset="${dataset%.*}"
  table="${spec##*.}"

  snapshots=$(bq_scalar "
    SELECT COUNT(1) FROM \`${BQBM_PROJECT_ID}.${BQBM_BACKUP_DATASET}\`.INFORMATION_SCHEMA.TABLES
    WHERE table_type = 'SNAPSHOT'
      AND table_name LIKE '%${run_id}%'
      AND table_name LIKE '%${table}%'")
  objects=$(gcs_count "gs://${BQBM_BACKUP_BUCKET}/${BQBM_PROJECT_ID}/${dataset}/${table}/${run_id}*/**")

  if [[ "${want_bq}" == "yes" ]]; then
    assert_ge 1 "${snapshots}" "backup/${label}: BigQuery snapshot created"
  else
    assert_eq "0" "${snapshots}" "backup/${label}: no BigQuery snapshot, as the method excludes it"
  fi

  if [[ "${want_gcs}" == "yes" ]]; then
    assert_ge 1 "${objects}" "backup/${label}: GCS export written"
  else
    assert_eq "0" "${objects}" "backup/${label}: no GCS export, as the method excludes it"
  fi

  # last_backup_at lives in a state file beside the policy and is what the
  # Configurator compares the cron against on the next run.
  local state
  state=$(gcs_cat "gs://${BQBM_POLICIES_BUCKET}/state/project=${BQBM_PROJECT_ID}/dataset=${dataset}/table=${table}/backup_state.json")
  assert_not_empty "$(echo "${state}" | jq -r '.last_backup_at // empty' 2>/dev/null)" \
    "backup/${label}: Tagger persisted last_backup_at"
}

phase_backup() {
  suite "backup: the real path, end to end"

  local mark
  mark=$(trigger_run true false)
  if ! await_run "-F" "${mark}"; then
    fail "backup: forced run never appeared in the reporting views"
    return
  fi
  BACKUP_RUN_ID="${RUN_ID}"
  echo "  run_id: ${BACKUP_RUN_ID}"

  if ! await_completion "${BACKUP_RUN_ID}"; then
    fail "backup: run did not complete within ${BQBM_RUN_COMPLETE_TIMEOUT}s"
  fi

  local summary
  summary=$(bq_json "
    SELECT dispatched_table_requests, details.success_count, details.failed_count,
           details.backed_up_tables_count, progress.incomplete_requests
    FROM \`${RESULTS}.v_run_summary_counts\` WHERE run_id = '${BACKUP_RUN_ID}'")

  assert_eq "${BQBM_EXPECTED_DISPATCHED}" "$(echo "${summary}" | jq -r '.[0].dispatched_table_requests')" \
    "backup: dispatched every in-scope table"
  assert_eq "${BQBM_EXPECTED_DISPATCHED}" "$(echo "${summary}" | jq -r '.[0].success_count')" \
    "backup: every table succeeded"
  assert_eq "0" "$(echo "${summary}" | jq -r '.[0].failed_count')" "backup: no failures"
  assert_eq "0" "$(echo "${summary}" | jq -r '.[0].incomplete_requests')" "backup: no incomplete requests"

  local errors
  errors=$(bq_json "
    SELECT table_info.spec, service_name, exception_name, exception_message
    FROM \`${RESULTS}.v_errors_non_retryable\` WHERE run_id = '${BACKUP_RUN_ID}'")
  if [[ "$(echo "${errors}" | jq -r 'length')" == "0" ]]; then
    pass "backup: no non-retryable errors"
  else
    fail "backup: non-retryable errors occurred" "$(echo "${errors}" | jq -c '.')"
  fi

  # Cloud Run invocation evidence. Every service must have both started and
  # finished its work; a service that was never invoked, or that was invoked and
  # died mid-request, shows up here as a START without a matching END.
  suite "backup: Cloud Run invocations"

  assert_ge 1 "$(bq_scalar "
    SELECT COUNT(1) FROM \`${RESULTS}.v_steps\`
    WHERE run_id = '${BACKUP_RUN_ID}' AND function_number = 1 AND step = 'END'")" \
    "invocations: dispatcher ran to completion"

  local calls
  calls=$(bq_json "
    SELECT
      SUM(configurator_starts)   AS cfg_s, SUM(configurator_ends)   AS cfg_e,
      SUM(bq_snapshoter_starts)  AS bq_s,  SUM(bq_snapshoter_ends)  AS bq_e,
      SUM(gcs_snapshoter_starts) AS gcs_s, SUM(gcs_snapshoter_ends) AS gcs_e,
      SUM(tagger_starts)         AS tag_s, SUM(tagger_ends)         AS tag_e
    FROM \`${RESULTS}.v_service_calls\` WHERE run_id = '${BACKUP_RUN_ID}'")

  _calls_balanced() {
    local name="$1" starts="$2" ends="$3" min="$4"
    assert_ge "${min}" "${starts}" "invocations: ${name} was invoked"
    assert_eq "${starts}" "${ends}" "invocations: every ${name} invocation finished"
  }
  _calls_balanced "configurator"   "$(echo "${calls}" | jq -r '.[0].cfg_s')" "$(echo "${calls}" | jq -r '.[0].cfg_e')" "${BQBM_EXPECTED_DISPATCHED}"
  # Three fixtures ask for a BigQuery snapshot, three for a GCS export.
  _calls_balanced "bq snapshoter"  "$(echo "${calls}" | jq -r '.[0].bq_s')"  "$(echo "${calls}" | jq -r '.[0].bq_e')"  1
  _calls_balanced "gcs snapshoter" "$(echo "${calls}" | jq -r '.[0].gcs_s')" "$(echo "${calls}" | jq -r '.[0].gcs_e')" 1
  _calls_balanced "tagger"         "$(echo "${calls}" | jq -r '.[0].tag_s')" "$(echo "${calls}" | jq -r '.[0].tag_e')" 1

  # Policy resolution and backup method, per level.
  suite "backup: policy resolution and backup methods"
  _assert_table "${FQ_DEFAULT}"         "default-level"  "level 'default'"            "BOTH"              yes yes
  _assert_table "${FQ_DATASET_SCOPED}"  "dataset-level"  "level 'dataset'"            "BIGQUERY_SNAPSHOT" yes no
  _assert_table "${FQ_TABLE_OVERRIDE}"  "table-level"    "level 'table'"              "GCS_SNAPSHOT"      no  yes
  _assert_table "${FQ_MANUAL}"          "manual"         "Manually attached policy"   "BOTH"              yes yes

  # The default-level fixture had no policy file before this run, so the Tagger
  # must have created one and marked it SYSTEM.
  assert_eq "SYSTEM" \
    "$(gcs_cat "gs://${BQBM_POLICIES_BUCKET}/policy/project=${BQBM_PROJECT_ID}/dataset=${BQBM_TEST_DATASET}/table=${BQBM_TABLE_DEFAULT}/backup_policy.json" | jq -r '.config_source // empty' 2>/dev/null)" \
    "backup: Tagger wrote a SYSTEM policy for ${BQBM_TABLE_DEFAULT}"
}

# --- cron ---------------------------------------------------------------------

phase_cron() {
  suite "cron: the schedule filter honours persisted state"

  if [[ -z "${BACKUP_RUN_ID}" ]]; then
    fail "cron: skipped because the backup phase did not produce a run"
    return
  fi

  local mark run_id
  mark=$(trigger_run false false)
  if ! await_run "-H" "${mark}"; then
    fail "cron: heartbeat run never appeared in the reporting views"
    return
  fi
  run_id="${RUN_ID}"
  echo "  run_id: ${run_id}"
  await_completion "${run_id}" || true

  # Every fixture uses a 6-hourly cron and was backed up moments ago, so none is
  # due. Had the Tagger not persisted last_backup_at, or the Configurator not
  # read it, they would all be backed up again here.
  assert_eq "${BQBM_EXPECTED_DISPATCHED}" \
    "$(bq_scalar "SELECT IFNULL(details.tables_not_due_for_backup, 0) FROM \`${RESULTS}.v_run_summary_counts\` WHERE run_id = '${run_id}'")" \
    "cron: every table correctly skipped as not due"

  assert_eq "0" \
    "$(bq_scalar "SELECT COUNT(1) FROM \`${BQBM_PROJECT_ID}.${BQBM_BACKUP_DATASET}\`.INFORMATION_SCHEMA.TABLES WHERE table_name LIKE '%${run_id}%'")" \
    "cron: no redundant snapshots taken"
}

# --- main ---------------------------------------------------------------------

echo "================================================================"
echo "BigQuery Backup Manager integration test"
echo "  project : ${BQBM_PROJECT_ID}"
echo "  region  : ${BQBM_COMPUTE_REGION} / ${BQBM_DATA_REGION}"
echo "  phases  : ${PHASES}"
echo "================================================================"

preflight || exit 1

# Prime the network path before anything is asserted. See BQBM_WARMUP in
# config.sh: a connector created moments ago rejects the first requests through
# it, and that must not be reported as a product failure.
if [[ "${BQBM_WARMUP}" == "true" ]]; then
  echo
  echo "warm-up: discarding one dry run so a cold VPC connector cannot fail the suite"
  _warmup_mark=$(trigger_run false true)
  await_run "-D" "${_warmup_mark}" >/dev/null 2>&1 || true
  await_completion "${RUN_ID}" >/dev/null 2>&1 || true
fi

has_phase health && phase_health
has_phase scope  && phase_scope
has_phase backup && phase_backup
has_phase cron   && phase_cron

if [[ -n "${BACKUP_RUN_ID}" ]]; then
  echo
  echo "Backup run for inspection: ${BACKUP_RUN_ID}"
  echo "  SELECT * FROM \`${RESULTS}.v_run_summary_counts\` WHERE run_id = '${BACKUP_RUN_ID}'"
fi

check_results
