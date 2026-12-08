#!/bin/bash
#
# Assertions, polling, and JUnit XML reporting.
#
# Assertions record a result and keep going, so one run reports every problem
# rather than stopping at the first. check_results() sets the process exit
# status and, when BQBM_JUNIT_OUT is set, writes a report CI can render.

ASSERT_PASSED=0
ASSERT_FAILED=0
ASSERT_FAILURES=()
_JUNIT_CASES=()
_SUITE="integration"

_use_colour() { [[ -t 1 && -z "${NO_COLOR:-}" ]]; }
_green() { if _use_colour; then printf '\033[32m%s\033[0m' "$1"; else printf '%s' "$1"; fi; }
_red()   { if _use_colour; then printf '\033[31m%s\033[0m' "$1"; else printf '%s' "$1"; fi; }

# suite <name> -- groups following assertions in the JUnit report.
suite() {
  _SUITE="$1"
  echo
  echo "----------------------------------------------------------------"
  echo "$1"
  echo "----------------------------------------------------------------"
}

_xml_escape() {
  sed -e 's/&/\&amp;/g' -e 's/</\&lt;/g' -e 's/>/\&gt;/g' -e 's/"/\&quot;/g'
}

_record() {
  local status="$1" desc="$2" detail="${3:-}"
  local name suite_esc detail_esc
  name=$(printf '%s' "${desc}" | _xml_escape)
  suite_esc=$(printf '%s' "${_SUITE}" | _xml_escape)
  if [[ "${status}" == "pass" ]]; then
    _JUNIT_CASES+=("<testcase classname=\"${suite_esc}\" name=\"${name}\"/>")
  else
    detail_esc=$(printf '%s' "${detail}" | _xml_escape)
    _JUNIT_CASES+=("<testcase classname=\"${suite_esc}\" name=\"${name}\"><failure message=\"${detail_esc}\"/></testcase>")
  fi
}

pass() {
  ASSERT_PASSED=$((ASSERT_PASSED + 1))
  echo "  $(_green PASS) $1"
  _record pass "$1"
}

fail() {
  local desc="$1" detail="${2:-}"
  ASSERT_FAILED=$((ASSERT_FAILED + 1))
  ASSERT_FAILURES+=("${desc}${detail:+ -- ${detail}}")
  echo "  $(_red FAIL) ${desc}"
  [[ -n "${detail}" ]] && echo "       ${detail}"
  _record fail "${desc}" "${detail:-${desc}}"
}

# --- Assertions -------------------------------------------------------------

assert_eq() {
  local expected="$1" actual="$2" desc="$3"
  if [[ "${expected}" == "${actual}" ]]; then
    pass "${desc} (= ${actual})"
  else
    fail "${desc}" "expected '${expected}', got '${actual}'"
  fi
}

assert_ge() {
  local min="$1" actual="$2" desc="$3"
  if [[ "${actual}" =~ ^[0-9]+$ ]] && (( actual >= min )); then
    pass "${desc} (= ${actual}, >= ${min})"
  else
    fail "${desc}" "expected at least ${min}, got '${actual}'"
  fi
}

assert_contains() {
  local needle="$1" haystack="$2" desc="$3"
  if [[ "${haystack}" == *"${needle}"* ]]; then
    pass "${desc}"
  else
    fail "${desc}" "expected something containing '${needle}', got '${haystack}'"
  fi
}

assert_not_empty() {
  local value="$1" desc="$2"
  if [[ -n "${value}" && "${value}" != "null" ]]; then
    pass "${desc} (= ${value})"
  else
    fail "${desc}" "value was empty"
  fi
}

# --- Polling ----------------------------------------------------------------

# await <timeout_s> <interval_s> <description> <command...>
#
# Retries until the command succeeds or the timeout expires. Used rather than a
# fixed sleep because the log sink feeding the reporting views has latency that
# varies with load.
await() {
  local timeout="$1" interval="$2" desc="$3"; shift 3
  local deadline=$(( SECONDS + timeout ))

  echo "  waiting: ${desc} (up to ${timeout}s)"
  while (( SECONDS < deadline )); do
    if "$@"; then return 0; fi
    sleep "${interval}"
  done

  echo "  $(_red TIMEOUT) after ${timeout}s: ${desc}"
  return 1
}

# --- Reporting --------------------------------------------------------------

_write_junit() {
  local path="$1" total=$(( ASSERT_PASSED + ASSERT_FAILED ))
  mkdir -p "$(dirname "${path}")"
  {
    echo '<?xml version="1.0" encoding="UTF-8"?>'
    echo "<testsuites tests=\"${total}\" failures=\"${ASSERT_FAILED}\">"
    echo "  <testsuite name=\"bq-backup-manager-integration\" tests=\"${total}\" failures=\"${ASSERT_FAILED}\">"
    printf '    %s\n' "${_JUNIT_CASES[@]}"
    echo "  </testsuite>"
    echo "</testsuites>"
  } > "${path}"
  echo "JUnit report: ${path}"
}

check_results() {
  echo
  echo "================================================================"
  if (( ASSERT_FAILED == 0 )); then
    echo "$(_green PASSED): ${ASSERT_PASSED} assertions"
  else
    echo "$(_red FAILED): ${ASSERT_FAILED} of $(( ASSERT_PASSED + ASSERT_FAILED )) assertions"
    for f in "${ASSERT_FAILURES[@]}"; do echo "  - ${f}"; done
  fi
  echo "================================================================"

  [[ -n "${BQBM_JUNIT_OUT}" ]] && _write_junit "${BQBM_JUNIT_OUT}"

  (( ASSERT_FAILED == 0 ))
}
