#!/bin/bash
#
# Thin wrappers over bq, gcloud and gcloud storage.
#
# Two jobs: authenticate from Application Default Credentials so the harness
# works unchanged under a developer login, a service account, and Workload
# Identity Federation in CI; and make a failed command loud, because a query
# that errors must never be mistaken for a query that returned nothing.

# bq prints a urllib3 version warning on every invocation regardless of flags.
_strip_noise() { grep -vE 'RequestsDependencyWarning|warnings\.warn|^$' || true; }

# --- BigQuery ---------------------------------------------------------------

# bq_json <sql> -- echoes the result as a JSON array, or fails with the error.
bq_json() {
  local sql="$1" out rc
  out=$(bq --project_id="${BQBM_PROJECT_ID}" --format=json query \
          --use_legacy_sql=false --nouse_cache --quiet "${sql}" 2>&1)
  rc=$?
  out=$(echo "${out}" | _strip_noise)

  if (( rc != 0 )); then
    echo "query failed: ${out}" >&2
    return 1
  fi
  # An empty result set prints nothing rather than [].
  [[ -z "${out}" ]] && { echo "[]"; return 0; }
  echo "${out}"
}

# bq_scalar <sql> -- echoes the first column of the first row, empty if no rows.
bq_scalar() {
  local out
  out=$(bq_json "$1") || return 1
  echo "${out}" | jq -r 'if length == 0 then "" else (.[0] | to_entries[0].value // "") end'
}

# bq_field <sql> <field> -- echoes one named field of the first row.
bq_field() {
  local out
  out=$(bq_json "$1") || return 1
  echo "${out}" | jq -r --arg f "$2" 'if length == 0 then "" else (.[0][$f] // "") end'
}

# --- Cloud Storage ----------------------------------------------------------

# gcs_count <uri-pattern> -- number of objects matching, 0 if none.
#
# grep -c already prints 0 when nothing matches, and exits 1 doing so, so the
# count has to be captured before the exit status is swallowed.
gcs_count() {
  local n
  n=$(gcloud storage ls --recursive "$1" 2>/dev/null | grep -cE '[^/]$')
  echo "${n:-0}"
}

# gcs_cat <uri> -- object contents, empty if absent.
gcs_cat() {
  gcloud storage cat "$1" 2>/dev/null || true
}

# --- Pub/Sub ----------------------------------------------------------------

pubsub_publish() {
  local topic="$1" message="$2"
  gcloud pubsub topics publish "${topic}" \
    --project="${BQBM_PROJECT_ID}" --message="${message}" >/dev/null
}

# --- Preflight --------------------------------------------------------------

# Fails early with a readable message rather than letting the first query fail
# in a way that reads like a product bug.
preflight() {
  local missing=()
  for tool in bq gcloud jq; do
    command -v "${tool}" >/dev/null || missing+=("${tool}")
  done
  if (( ${#missing[@]} )); then
    echo "missing required tools: ${missing[*]}" >&2
    return 1
  fi

  if ! gcloud auth application-default print-access-token >/dev/null 2>&1 \
     && ! gcloud auth print-access-token >/dev/null 2>&1; then
    echo "no usable credentials: run 'gcloud auth application-default login'," \
         "or provide a service account / Workload Identity Federation token" >&2
    return 1
  fi

  if ! bq_scalar "SELECT 1" >/dev/null; then
    echo "cannot query BigQuery in ${BQBM_PROJECT_ID}" >&2
    return 1
  fi

  local views
  views=$(bq_scalar "
    SELECT COUNT(1)
    FROM \`${BQBM_PROJECT_ID}.${BQBM_RESULTS_DATASET}\`.INFORMATION_SCHEMA.TABLES
    WHERE table_name = 'v_run_summary_counts'") || return 1
  if [[ "${views}" != "1" ]]; then
    echo "${BQBM_PROJECT_ID}.${BQBM_RESULTS_DATASET} has no reporting views:" \
         "is the solution deployed?" >&2
    return 1
  fi
}
