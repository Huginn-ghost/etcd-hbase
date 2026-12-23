#!/usr/bin/env bash
set -euo pipefail
umask 077
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)"
cd "$ROOT"
: "${ETCD_HBASE_JDK21_HOME:?Set ETCD_HBASE_JDK21_HOME to the pinned Temurin JDK 21 home.}"
REPORT="$ROOT/.artifacts/m2/j24/$(date -u +%Y%m%dT%H%M%SZ)-$$"
mkdir -p "$REPORT"

maven=(scripts/dev/mvn21.sh -B -ntp -pl hbase -am clean verify -Pj24-hbase-local)
unit_selector="$(python3 scripts/verify/ci_specialized_units.py j24 J24 j24-hbase-local "${UNIT_TEST_PROVIDER:-none}")"
report_args=("$REPORT")
if [[ -n "$unit_selector" ]]; then
  maven+=("-Dtest=$unit_selector" -Dsurefire.failIfNoSpecifiedTests=false)
  report_args+=(--focused-units)
fi
"${maven[@]}" \
  > "$REPORT/maven.log" 2>&1 || {
    tail -n 80 "$REPORT/maven.log" >&2
    exit 1
  }
python3 scripts/verify/j24-report.py "${report_args[@]}"
git diff --check HEAD
