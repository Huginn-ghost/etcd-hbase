#!/usr/bin/env bash
set -euo pipefail
umask 077
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)"
cd "$ROOT"

# Both report validators consume one fresh verification run in this checkout.
# Create and freeze provenance for every selected report before building.
if [[ $# -eq 1 && "$1" == J11 ]]; then
  phases=(J11)
elif [[ $# -eq 1 && "$1" =~ ^J1[2-7]$ ]]; then
  phases=("$1")
elif [[ $# -eq 2 && "$1" == J11 && "$2" == J17 ]]; then
  phases=(J11 J17)
else
  echo 'usage: storage-validation.sh J11 [J17] | J12..J17' >&2
  exit 2
fi

reports=()
run="$(date -u +%Y%m%dT%H%M%SZ)-$$"
python3 scripts/verify/test_evidence.py
for phase in "${phases[@]}"; do
  report="$ROOT/.artifacts/m1/$phase/$run"
  if [[ "$phase" == J11 ]]; then
    report="$ROOT/.artifacts/m1/j11/$run"
    python3 scripts/verify/test_j11_report.py
  else
    python3 scripts/verify/test_benchmark_evidence.py
    python3 scripts/verify/test_m1_report.py
  fi
  mkdir -p "$(dirname "$report")"
  mkdir "$report"
  python3 scripts/verify/j06-source.py "$report"
  python3 scripts/verify/source-frozen.py "$report"
  reports+=("$report")
done

scripts/dev/mvn21.sh -B -ntp -pl hbase -am clean verify -Pj11-hbase-local > "${reports[0]}/maven.log" 2>&1 || {
  tail -n 60 "${reports[0]}/maven.log" >&2
  exit 1
}
python3 scripts/verify/m0-spi.py --jar spi/target/spi-0.1.0-SNAPSHOT.jar > "${reports[0]}/boundary.json"

for index in "${!phases[@]}"; do
  report="${reports[$index]}"
  if [[ "$index" != 0 ]]; then
    cp "${reports[0]}/maven.log" "${reports[0]}/boundary.json" "$report/"
  fi
  if [[ "${phases[$index]}" == J11 ]]; then
    python3 scripts/verify/j11-report.py "$report"
  else
    python3 scripts/verify/m1-report.py "$report" "${phases[$index]}"
  fi
done
git diff --check
