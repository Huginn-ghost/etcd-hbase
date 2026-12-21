#!/usr/bin/env bash
set -euo pipefail
umask 077
export PYTHONDONTWRITEBYTECODE=1
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)"
cd "$ROOT"

scope=''
artifact_root=''
j28_shard=full
tasks=()
while (($#)); do
  case "$1" in
    --scope) (($# >= 2)) || { echo 'missing scope' >&2; exit 2; }; scope="$2"; shift 2 ;;
    --task) (($# >= 2)) || { echo 'missing task' >&2; exit 2; }; tasks+=("$2"); shift 2 ;;
    --j28-shard) (($# >= 2)) || { echo 'missing J28.2 shard' >&2; exit 2; }; j28_shard="$2"; shift 2 ;;
    --artifact-root) (($# >= 2)) || { echo 'missing artifact root' >&2; exit 2; }; artifact_root="$2"; shift 2 ;;
    *) echo 'unknown M3 verification option' >&2; exit 2 ;;
  esac
done
if [[ "$scope" != public || -z "$artifact_root" || ${#tasks[@]} != 1 ]] ||
   [[ "${tasks[0]}" != J30 && "${tasks[0]}" != J31 && "${tasks[0]}" != J32 && "${tasks[0]}" != J33 && "${tasks[0]}" != J34 && "${tasks[0]}" != J35 && "${tasks[0]}" != J28.2 ]]; then
  echo 'only public J28.2 and J30 through J35 verification are registered; other tasks are not yet delivered' >&2
  exit 2
fi
if [[ "$j28_shard" != full && ( "${tasks[0]}" != J28.2 || "$j28_shard" != baseline && "$j28_shard" != failover ) ]]; then
  echo 'invalid J28.2 shard' >&2
  exit 2
fi
: "${ETCD_HBASE_JDK21_HOME:?Set ETCD_HBASE_JDK21_HOME to the pinned Temurin JDK 21 home.}"
if [[ -n "$(git status --porcelain)" ]]; then
  echo 'M3 evidence requires a committed, clean source tree' >&2
  exit 2
fi
source_commit="$(git rev-parse HEAD)"
artifact_root="$(python3 - "$ROOT" "$artifact_root" <<'PY'
from pathlib import Path
import re
import sys

repository = Path(sys.argv[1]).resolve()
allowed = repository / '.artifacts' / 'm3'
candidate = Path(sys.argv[2]).resolve()
if (not candidate.is_relative_to(allowed) or candidate == allowed
        or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._-]{0,63}', candidate.name)):
    raise SystemExit('M3 artifact root must be a fresh named directory under .artifacts/m3')
candidate.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
candidate.mkdir(mode=0o700)
print(candidate)
PY
)"
run_id="$(basename "$artifact_root")"
prefix="etcd-hbase-m3-test/$run_id/"
python3 scripts/verify/test_m3_report.py
python3 scripts/verify/m3-report.py --validate-registry
python3 scripts/verify/test_evidence.py
scripts/verify/m3-go-tests.sh "$artifact_root" "${M3_SHARED_GO_REPORT_DIR:-}"

export M3_ARTIFACT_ROOT="$artifact_root" M3_RUN_ID="$run_id" M3_SOURCE_COMMIT="$source_commit" M3_TASK="${tasks[0]}"
if [[ "$M3_TASK" == J28.2 ]]; then
  export M3_HISTORY_ARTIFACT_ROOT="$artifact_root"
  export M3_HISTORY_DRIVER="$artifact_root/m3history"
  scripts/dev/go-m0.sh build -o "$M3_HISTORY_DRIVER" ./cmd/m3history > "$artifact_root/history-build.log" 2>&1 || {
    tail -n 100 "$artifact_root/history-build.log" >&2
    exit 1
  }
fi
if [[ "$M3_TASK" == J30 ]]; then
  scripts/dev/go-program.sh m3driver --scenario testkit/scenarios/m3-put.yaml \
    --native-data-dir "$artifact_root/native-data" --scope native-etcd --prefix "$prefix" \
    --trace "$artifact_root/native-trace.jsonl" --metadata "$artifact_root/native-metadata.json" \
    > "$artifact_root/native.log" 2>&1 || {
    tail -n 100 "$artifact_root/native.log" >&2
    exit 1
  }
  profiles='m3-hbase-local,m3-init-local,m3-public'
elif [[ "$M3_TASK" == J31 ]]; then
  # M3TxnRpcIT starts its own pinned native server and runs the identical Go suite
  # against both disposable HBase layouts in the same source-bound artifact directory.
  profiles='m3-j31-public'
elif [[ "$M3_TASK" == J32 ]]; then
  profiles='m3-j32-public'
elif [[ "$M3_TASK" == J33 ]]; then
  profiles='m3-j33-public'
elif [[ "$M3_TASK" == J34 ]]; then
  profiles='m3-j34-public'
elif [[ "$M3_TASK" == J28.2 ]]; then
  profiles='m3-j28-history-public'
else
  profiles='m3-j35-public'
fi
maven=(scripts/dev/mvn21.sh -B -ntp -pl server -am clean verify -P"$profiles")
if [[ "$j28_shard" != full ]]; then
  failover_suite="$(python3 scripts/verify/m3-report.py --j28-failover-suite)"
  if [[ "$j28_shard" == baseline ]]; then
    # Preserve the profile and reactor, including their default integration suites.
    failover_path="$(tr '.' '/' <<< "$failover_suite").java"
    maven+=("-Dfailsafe.excludes=**/*\$*,$failover_path")
  else
    maven+=("-Dit.test=$failover_suite" -Dfailsafe.failIfNoSpecifiedTests=false
            -Dm3-j28-history.hbase.failIfNoTests=false)
  fi
fi
unit_selector="$(python3 scripts/verify/ci_specialized_units.py m3 "$M3_TASK" "$profiles" "${CI_FULL_UNIT_PROVIDER:-none}")"
if [[ -n "$unit_selector" ]]; then
  maven+=("-Dtest=$unit_selector" -Dsurefire.failIfNoSpecifiedTests=false)
fi
"${maven[@]}" \
  > "$artifact_root/maven.log" 2>&1 || {
  tail -n 120 "$artifact_root/maven.log" >&2
  exit 1
}
if [[ "$M3_TASK" == J30 ]]; then
  for module in hbase admin server; do
    mkdir -p "$artifact_root/$module/target/failsafe-reports"
    cp "$module"/target/failsafe-reports/TEST-*.xml "$artifact_root/$module/target/failsafe-reports/"
  done
elif [[ "$M3_TASK" == J31 ]]; then
  for module in hbase server; do
    mkdir -p "$artifact_root/$module/target/failsafe-reports"
    cp "$module"/target/failsafe-reports/TEST-*.xml "$artifact_root/$module/target/failsafe-reports/"
  done
  for module in core grpc server; do
    mkdir -p "$artifact_root/$module/target/surefire-reports"
    cp "$module"/target/surefire-reports/TEST-*.xml "$artifact_root/$module/target/surefire-reports/"
  done
else
  # Preserve all reactor reports so a skipped or failed test cannot disappear from J32 evidence.
  for module in protocol spi core hbase grpc admin server; do
    for kind in surefire-reports failsafe-reports; do
      for report in "$module"/target/"$kind"/TEST-*.xml; do
        [[ -f "$report" ]] || continue
        mkdir -p "$artifact_root/$module/target/$kind"
        cp "$report" "$artifact_root/$module/target/$kind/"
      done
    done
  done
fi
python3 - "$artifact_root/run.json" "$j28_shard" <<'PY'
import json
import os
import sys

record = {'schema': 'etcd-hbase-m3-run/v1', 'scope': 'public-local-minicluster',
          'run_id': os.environ['M3_RUN_ID'], 'source_commit': os.environ['M3_SOURCE_COMMIT'],
          'tasks': [os.environ['M3_TASK']], 'commands_passed': True}
if sys.argv[2] != 'full':
    record['j28_shard'] = sys.argv[2]
with open(sys.argv[1], 'x', encoding='utf-8') as stream:
    json.dump(record, stream)
    stream.write('\n')
PY
python3 scripts/verify/m3-report.py --artifact-root "$artifact_root" --j28-shard "$j28_shard"
git diff --check HEAD
