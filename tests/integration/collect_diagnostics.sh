#!/bin/bash
#
# Dumps what the reporting views say about the most recent runs, before the
# stack holding them is destroyed.
#
# The views live in the Terraform-managed bq_backup_manager dataset, so a
# destroy erases the evidence for a failed run along with everything else. CI
# calls this when the test fails and uploads the output beside the JUnit
# report, which says which assertion failed but not why.
#
#   BQBM_PROJECT_ID=my-project tests/integration/collect_diagnostics.sh [out-path]
#
# Best effort, and deliberately so: no query is allowed to fail the caller.
# Diagnostics that break the build replace the failure being investigated with
# one of their own. Hence no `set -e`, and an unconditional exit 0.

set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Checked before config.sh, which would otherwise exit the shell non-zero on
# the missing variable and break the promise above.
if [[ -z "${BQBM_PROJECT_ID:-}" ]]; then
  echo "BQBM_PROJECT_ID is not set; collecting nothing" >&2
  exit 0
fi

source "${HERE}/config.sh"
source "${HERE}/lib/gcp.sh"

OUT="${1:-${PWD}/integration-diagnostics.txt}"
RESULTS="${BQBM_PROJECT_ID}.${BQBM_RESULTS_DATASET}"

{
  echo "BigQuery Backup Manager integration diagnostics"
  echo "  collected : $(date -u '+%Y-%m-%dT%H:%M:%SZ')"
  echo "  dataset   : ${RESULTS}"
} > "${OUT}"

# dump <title> <sql> -- appends the result, or the reason there isn't one.
#
# A failed query is itself a useful diagnostic: "the dataset is gone" and "the
# view returned nothing" are different findings and must not look alike.
dump() {
  local title="$1" sql="$2" out
  printf '\n==== %s ====\n' "${title}" >> "${OUT}"

  if out=$(bq_json "${sql}" 2>&1); then
    echo "${out}" | jq '.' >> "${OUT}" 2>/dev/null || echo "${out}" >> "${OUT}"
  else
    echo "unavailable: ${out}" >> "${OUT}"
  fi
}

# Every run this stack ever saw, newest first. A run that failed early may have
# produced nothing but a summary row, and the row before it shows what a
# healthy run looked like on the same stack.
dump "v_run_summary_counts (last 10 runs)" "
  SELECT * FROM \`${RESULTS}.v_run_summary_counts\`
  ORDER BY run_id DESC LIMIT 10"

# Unbounded on purpose. The stack is new in every CI run, so this is the errors
# of one test run, not of a long-lived deployment.
dump "v_errors_non_retryable (all)" "
  SELECT * FROM \`${RESULTS}.v_errors_non_retryable\`
  ORDER BY run_id DESC"

# Per-table detail for the newest run: which policy won, which method was
# chosen, and where each table stopped. run_id starts with a 13-digit
# currentTimeMillis, so the lexical maximum is the most recent run.
dump "v_audit_log_by_table (most recent run)" "
  SELECT * FROM \`${RESULTS}.v_audit_log_by_table\`
  WHERE run_id = (SELECT MAX(run_id) FROM \`${RESULTS}.v_audit_log_by_table\`)"

echo "Diagnostics written to ${OUT}"
exit 0
