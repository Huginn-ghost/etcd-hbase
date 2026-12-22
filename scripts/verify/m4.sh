#!/usr/bin/env bash
set -euo pipefail
umask 077
export PYTHONDONTWRITEBYTECODE=1

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)"
cd "$ROOT"

scope=''
task=''
artifact_request=''
j43_shard=full
j46_with_j47=false
run_all=false
seen_scope=false
seen_task=false
seen_artifact=false
while (($#)); do
  case "$1" in
    --scope)
      [[ "$seen_scope" == false && $# -ge 2 ]] || { echo 'scope must be provided once' >&2; exit 2; }
      scope="$2"; seen_scope=true; shift 2 ;;
    --task)
      [[ "$seen_task" == false && "$run_all" == false && $# -ge 2 ]] || { echo 'task must be provided once and cannot be combined with --all' >&2; exit 2; }
      task="$2"; seen_task=true; shift 2 ;;
    --all)
      [[ "$run_all" == false && "$seen_task" == false ]] || { echo '--all cannot be repeated or combined with --task' >&2; exit 2; }
      run_all=true; shift ;;
    --j43-shard)
      (($# >= 2)) || { echo 'missing J43 shard' >&2; exit 2; }
      j43_shard="$2"; shift 2 ;;
    --j46-with-j47) j46_with_j47=true; shift ;;
    --artifact-root)
      [[ "$seen_artifact" == false && $# -ge 2 ]] || { echo 'artifact root must be provided once' >&2; exit 2; }
      artifact_request="$2"; seen_artifact=true; shift 2 ;;
    --help)
      cat <<'USAGE'
用法：scripts/verify/m4.sh --scope public --task J40|J41|J42|J43|J44|J45|J46|J47 --artifact-root .artifacts/m4/<fresh-run-id>
     或 scripts/verify/m4.sh --scope public --all --artifact-root .artifacts/m4/<fresh-run-id>
USAGE
      exit 0 ;;
    *) echo "unknown M4 verification option: $1" >&2; exit 2 ;;
  esac
done

if [[ "$scope" != public || "$seen_artifact" != true || \
      ( "$seen_task" == false && "$run_all" == false ) || \
      ( "$seen_task" == true && "$run_all" == true ) ]]; then
  echo 'M4 verification requires --scope public, exactly one of --task/--all, and --artifact-root' >&2
  exit 2
fi

python3 scripts/verify/m4-report.py --validate-registry
if [[ "$run_all" == true ]]; then
  python3 scripts/verify/m4-report.py --validate-all
  echo 'M4 bulk execution is unavailable until every registered task has an execution profile.' >&2
  exit 2
fi
if [[ "$task" != J40 && "$task" != J41 && "$task" != J42 && "$task" != J43 && \
      "$task" != J44 && "$task" != J45 && "$task" != J46 && "$task" != J47 ]]; then
  echo "M4 task is not registered for public execution: $task" >&2
  exit 2
fi
if [[ "$j43_shard" != full && ( "$task" != J43 || "$j43_shard" != revoke && "$j43_shard" != load ) ]]; then
  echo 'invalid J43 shard' >&2
  exit 2
fi
if [[ "$j46_with_j47" == true && "$task" != J46 ]]; then
  echo '--j46-with-j47 requires --task J46' >&2
  exit 2
fi
: "${ETCD_HBASE_JDK21_HOME:?Set ETCD_HBASE_JDK21_HOME to the pinned Temurin JDK 21 home.}"

artifact_root="$(python3 - "$ROOT" "$artifact_request" <<'PY'
from pathlib import Path
import os
import re
import sys

repository = Path(sys.argv[1]).resolve()
requested = Path(sys.argv[2])
candidate = Path(os.path.abspath(requested if requested.is_absolute() else repository / requested))
allowed = repository / ".artifacts" / "m4"
try:
    relative = candidate.relative_to(allowed)
except ValueError as error:
    raise SystemExit("M4 artifact root must be under .artifacts/m4") from error
if not relative.parts or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}", candidate.name):
    raise SystemExit("M4 artifact root must be a fresh named directory")
current = repository
for component in (".artifacts", "m4", *relative.parts):
    current = current / component
    if current.is_symlink():
        raise SystemExit("M4 artifact path must not traverse a symbolic link")
if candidate.exists():
    raise SystemExit("M4 artifact root already exists; use a fresh run ID")
candidate.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
candidate.mkdir(mode=0o700)
print(candidate)
PY
)"

run_id="$(basename "$artifact_root")"
run_file="$artifact_root/run.json"
source_commit="$(git rev-parse HEAD)"
base_commit="$(git merge-base HEAD origin/main)"
worktree_clean=true
if [[ -n "$(git status --porcelain --untracked-files=normal)" ]]; then
  worktree_clean=false
fi
started_at="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
python3 - "$run_file" "$run_id" "$source_commit" "$base_commit" "$worktree_clean" "$started_at" "$task" "$j43_shard" "$j46_with_j47" <<'PY'
import json
import sys

path, run_id, source, base, clean, started, task, shard, paired_watch = sys.argv[1:]
scope = "public-local-unit" if task == "J45" else "public-local-minicluster"
record = {
    "schema": "etcd-hbase-m4-run/v1",
    "run_id": run_id,
    "scope": scope,
    "tasks": [task],
    "status": "running",
    "source_commit": source,
    "checkout": source,
    "base_commit": base,
    "worktree_clean": clean == "true",
    "started_at": started,
    "finished_at": "",
    "commands": [],
}
if paired_watch == "true":
    record["j46_with_j47"] = True
if shard != "full":
    record["j43_shard"] = shard
with open(path, "x", encoding="utf-8") as stream:
    json.dump(record, stream, ensure_ascii=False)
    stream.write("\n")
PY

append_command() {
  local command_name="$1"
  local command_start="$2"
  local command_end="$3"
  local command_exit="$4"
  local stdout_log="$5"
  local stderr_log="$6"
  shift 6
  python3 - "$run_file" "$command_name" "$command_start" "$command_end" "$command_exit" \
    "$stdout_log" "$stderr_log" "$@" <<'PY'
import json
import os
import sys
import tempfile

path, name, started, finished, exit_code, stdout_log, stderr_log, *argv = sys.argv[1:]
with open(path, encoding="utf-8") as stream:
    record = json.load(stream)
record["commands"].append({
    "name": name,
    "argv": argv,
    "exit_code": int(exit_code),
    "started_at": started,
    "finished_at": finished,
    "stdout_log": stdout_log,
    "stderr_log": stderr_log,
})
directory = os.path.dirname(path)
fd, temporary = tempfile.mkstemp(prefix=".run-", suffix=".json", dir=directory)
try:
    with os.fdopen(fd, "w", encoding="utf-8") as stream:
        json.dump(record, stream, ensure_ascii=False)
        stream.write("\n")
    os.replace(temporary, path)
finally:
    if os.path.exists(temporary):
        os.unlink(temporary)
PY
}

run_logged() {
  local command_name="$1"
  local stdout_log="$2"
  local stderr_log="$3"
  shift 3
  local command_start
  local command_end
  local command_exit
  command_start="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  set +e
  "$@" > "$artifact_root/$stdout_log" 2> "$artifact_root/$stderr_log"
  command_exit=$?
  set -e
  command_end="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  append_command "$command_name" "$command_start" "$command_end" "$command_exit" \
    "$stdout_log" "$stderr_log" "$@"
  if (( command_exit != 0 )); then
    echo "M4 command failed: $command_name (exit $command_exit)" >&2
    if [[ "$command_name" == go-tests ]]; then
      # Package completion can follow a failed test by more than 100 JSON events.
      # Preserve the entire stream so CI retains the assertion and its context.
      cat "$artifact_root/$stdout_log" >&2 || true
      cat "$artifact_root/$stderr_log" >&2 || true
    else
      tail -n 100 "$artifact_root/$stdout_log" >&2 || true
      tail -n 100 "$artifact_root/$stderr_log" >&2 || true
    fi
    return "$command_exit"
  fi
}

finalize_run() {
  local final_exit="$?"
  trap - EXIT
  python3 - "$run_file" "$final_exit" <<'PY'
import json
import os
import sys
import tempfile
from datetime import datetime, timezone

path, code = sys.argv[1:]
with open(path, encoding="utf-8") as stream:
    record = json.load(stream)
record["status"] = "passed" if int(code) == 0 else "failed"
record["finished_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
directory = os.path.dirname(path)
fd, temporary = tempfile.mkstemp(prefix=".run-", suffix=".json", dir=directory)
try:
    with os.fdopen(fd, "w", encoding="utf-8") as stream:
        json.dump(record, stream, ensure_ascii=False)
        stream.write("\n")
    os.replace(temporary, path)
finally:
    if os.path.exists(temporary):
        os.unlink(temporary)
PY
  exit "$final_exit"
}
trap finalize_run EXIT

export M4_ARTIFACT_ROOT="$artifact_root"
export M4_RUN_ID="$run_id"
export M4_SOURCE_COMMIT="$source_commit"
run_logged registry-check registry-check.log registry-check.stderr python3 scripts/verify/m4-report.py --validate-registry
run_logged report-tests report-tests.log report-tests.stderr python3 scripts/verify/test_m4_report.py
if [[ "$task" == J45 ]]; then
  run_logged go-tests go-test.jsonl go-test.stderr scripts/dev/go-m0.sh test -json -count=1 \
    -run '^(TestM4WatchStartScenarioMatchesPinnedNativeOracle|TestM4WatchLifecycleMatchesPinnedNativeOracle|TestLoadM4WatchStartSuiteRejectsMissingOrChangedCoverage|TestRunNativeWatchStartWritesFreshTraceAndVerifiableMetadata|TestParseRunOptionsPinsLocalWatchPhaseAndCheckpoint|TestOpenEvidenceWritesLocalWatchCheckpointMetadata|TestValidateM4LeaseAcceptsLocalServiceEvidenceScope|TestTraceAcceptsLocalServiceEvidenceScope)$' \
    ./internal/scenario ./cmd/m4driver ./internal/trace
  mkdir -p "$artifact_root/j45"
  native_prefix="etcd-hbase-m4-test/$run_id/watch/"
  run_logged native-watch-oracle j45/native.log j45/native.stderr scripts/dev/go-m0.sh run \
    ./cmd/m4driver run --scenario ../scenarios/m4-watch-starts.yaml \
    --native-data-dir "$artifact_root/j45/native-data" --scope native-etcd \
    --prefix "$native_prefix" --trace "$artifact_root/j45/native-trace.jsonl" \
    --metadata "$artifact_root/j45/native-metadata.json"
elif [[ "$task" == J46 ]]; then
  run_logged go-tests go-test.jsonl go-test.stderr scripts/dev/go-m0.sh test -json -count=1 \
    -run '^TestM4WatchProgressRequestMatchesPinnedNativeOracle$' ./internal/scenario
elif [[ "$task" == J47 ]]; then
  run_logged go-tests go-test.jsonl go-test.stderr scripts/dev/go-m0.sh test -json -count=1 \
    -tags=m4watchintegration \
    -run '^(TestM4WatchHalfCloseMatchesPinnedNativeOracle|TestM4CombinedWatchErrorDiagnosticsOmitRawStatusMessages|TestM4CombinedWatchResourceLimitErrorRecognizesRequestAndSubscriptionReasons)$' ./internal/scenario
elif [[ "$task" != J44 ]]; then
  run_logged go-module-lock go-module-lock.log go-module-lock.stderr python3 scripts/verify/go-module-lock.py
  if [[ "$j43_shard" != load ]]; then
    run_logged go-tests go-test.jsonl go-test.stderr scripts/dev/go-m0.sh test -json -count=1 \
      ./internal/trace ./internal/scenario ./internal/compare ./cmd/m4driver
  fi
fi
maven_profile=m4-j40-public
maven_goal=verify
maven_command=maven-verify
maven_extra_args=()
report_options=()
if [[ "$task" == J41 ]]; then
  maven_profile=m4-j41-public
elif [[ "$task" == J42 ]]; then
  maven_profile=m4-j42-public
elif [[ "$task" == J43 ]]; then
  maven_profile=m4-j43-public
elif [[ "$task" == J44 ]]; then
  maven_profile=m4-j44-public
elif [[ "$task" == J45 ]]; then
  maven_profile=m4-j45-public
  maven_goal=test
  maven_command=maven-unit-tests
elif [[ "$task" == J46 ]]; then
  maven_profile=m4-j46-public
  maven_goal=verify
  maven_command=maven-verify
  it_selector=-Dit.test=M4WatchRpcIT
  if [[ "$j46_with_j47" == true ]]; then
    it_selector="$(python3 scripts/verify/m4-report.py --watch-it-selector paired-j46)"
    report_options+=(--j46-with-j47)
  fi
  maven_extra_args=(-Dtest=WatchHistoryReplayTest,WatchStreamTest,WatchResponseFragmenterTest,WatchGatewayTest
                    "$it_selector" -Dsurefire.failIfNoSpecifiedTests=false -Dfailsafe.failIfNoSpecifiedTests=false)
elif [[ "$task" == J47 ]]; then
  maven_profile=m4-j47-public
  maven_goal=verify
  maven_command=maven-verify
  it_selector="$(python3 scripts/verify/m4-report.py --watch-it-selector j47)"
  maven_extra_args=(-Dtest=WatchHistoryReplayTest,WatchStreamTest,WatchGatewayTest,EventHistoryWorkerTest,M3TableGroupRuntimeWorkerLifecycleTest,SealedEventCursorTest,M3RuntimeConfigurationTest
                    "$it_selector" -Dsurefire.failIfNoSpecifiedTests=false -Dfailsafe.failIfNoSpecifiedTests=false)
fi
unit_selector="$(python3 scripts/verify/ci_specialized_units.py m4 "$task" "$maven_profile" "${CI_FULL_UNIT_PROVIDER:-none}")"
if [[ "$j43_shard" == load ]]; then
  load_suites="$(python3 scripts/verify/m4-report.py --j43-load-suites)"
  maven_extra_args+=("-Dit.test=$load_suites" -Dfailsafe.failIfNoSpecifiedTests=false
                     -Dm4-j43.hbase.failIfNoTests=false
                     '-Dtest=!*' -Dsurefire.failIfNoSpecifiedTests=false)
else
  if [[ "$j43_shard" == revoke ]]; then
    load_suites="$(python3 scripts/verify/m4-report.py --j43-load-suites)"
    IFS=',' read -r -a load_classes <<< "$load_suites"
    excludes='**/*$*'
    for load_class in "${load_classes[@]}"; do
      excludes+=",$(tr '.' '/' <<< "$load_class").java"
    done
    maven_extra_args+=("-Dfailsafe.excludes=$excludes")
  fi
  if [[ -n "$unit_selector" ]]; then
    maven_extra_args+=("-Dtest=$unit_selector" -Dsurefire.failIfNoSpecifiedTests=false)
  fi
fi
run_logged "$maven_command" maven.log maven.stderr.log scripts/dev/mvn21.sh -B -ntp \
  -pl server -am clean "$maven_goal" -P"$maven_profile" "${maven_extra_args[@]}"

collection_start="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
set +e
python3 - "$ROOT" "$artifact_root" > "$artifact_root/maven-reports.log" 2> "$artifact_root/maven-reports.stderr" <<'PY'
from pathlib import Path
import shutil
import sys

repository = Path(sys.argv[1])
artifact = Path(sys.argv[2])
modules = ("protocol", "spi", "core", "hbase", "grpc", "admin", "server")
kinds = ("surefire-reports", "failsafe-reports")
copied = 0
for module in modules:
    for kind in kinds:
        source = repository / module / "target" / kind
        if not source.is_dir():
            continue
        reports = sorted(source.glob("TEST-*.xml"))
        if not reports:
            continue
        destination = artifact / module / "target" / kind
        destination.mkdir(parents=True, exist_ok=True)
        for report in reports:
            shutil.copyfile(report, destination / report.name)
            copied += 1
if copied == 0:
    raise SystemExit("Maven verification produced no XML reports")
print(f"collected {copied} Maven XML reports")
PY
collection_exit=$?
set -e
collection_end="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
append_command collect-maven-reports "$collection_start" "$collection_end" "$collection_exit" \
  maven-reports.log maven-reports.stderr python3 -
if (( collection_exit != 0 )); then
  echo 'M4 Maven XML collection failed' >&2
  tail -n 100 "$artifact_root/maven-reports.stderr" >&2 || true
  exit "$collection_exit"
fi

python3 - "$run_file" <<'PY'
import json
import os
import sys
import tempfile
from datetime import datetime, timezone

path = sys.argv[1]
with open(path, encoding="utf-8") as stream:
    record = json.load(stream)
record["status"] = "passed"
record["finished_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
directory = os.path.dirname(path)
fd, temporary = tempfile.mkstemp(prefix=".run-", suffix=".json", dir=directory)
try:
    with os.fdopen(fd, "w", encoding="utf-8") as stream:
        json.dump(record, stream, ensure_ascii=False)
        stream.write("\n")
    os.replace(temporary, path)
finally:
    if os.path.exists(temporary):
        os.unlink(temporary)
PY
run_logged validate-artifact report-validation.log report-validation.stderr \
  python3 scripts/verify/m4-report.py --artifact-root "$artifact_root" --j43-shard "$j43_shard" ${report_options[@]+"${report_options[@]}"}
git diff --check HEAD
