#!/usr/bin/env bash
set -euo pipefail
umask 077
export PYTHONDONTWRITEBYTECODE=1

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)"
cd "$ROOT"

arguments=("$@")
for ((index = 0; index < ${#arguments[@]}; index++)); do
  case "${arguments[index]}" in
    --all|--predecessor-summary-root|--profile-task)
      exec python3 -B "$ROOT/scripts/verify/m5-j59-runner.py" "$@" ;;
    --task)
      if (( index + 1 < ${#arguments[@]} )) && [[ "${arguments[index + 1]}" == J59 ]]; then
        exec python3 -B "$ROOT/scripts/verify/m5-j59-runner.py" "$@"
      fi
      ;;
  esac
done
unset arguments

scope=''
task=''
artifact_request=''
package_request=''
j52_shard=full
seen_shard=false
seen_scope=false
seen_task=false
seen_artifact=false
seen_package=false
while (($#)); do
  case "$1" in
    --scope)
      [[ "$seen_scope" == false && $# -ge 2 ]] || { echo 'scope must be provided once' >&2; exit 2; }
      scope="$2"; seen_scope=true; shift 2 ;;
    --task)
      [[ "$seen_task" == false && $# -ge 2 ]] || { echo 'task must be provided once' >&2; exit 2; }
      task="$2"; seen_task=true; shift 2 ;;
    --artifact-root)
      [[ "$seen_artifact" == false && $# -ge 2 ]] || { echo 'artifact root must be provided once' >&2; exit 2; }
      artifact_request="$2"; seen_artifact=true; shift 2 ;;
    --j56-package-root)
      [[ "$seen_package" == false && $# -ge 2 ]] || { echo 'J56 package root must be provided once' >&2; exit 2; }
      package_request="$2"; seen_package=true; shift 2 ;;
    --j52-shard)
      [[ "$seen_shard" == false && $# -ge 2 ]] || { echo 'J52 shard must be provided once' >&2; exit 2; }
      j52_shard="$2"; seen_shard=true; shift 2 ;;
    --help)
      cat <<'USAGE'
用法：
  scripts/verify/m5.sh --scope public --task J50|J51|J52|J53|J54|J55|J56|J56.2|J56.3|J57 --artifact-root .artifacts/m5/<fresh-run-id> [--j56-package-root .artifacts/m5/<same-run-j56-package>] [--j52-shard full|storage|physical|recovery]
  scripts/verify/m5.sh --scope public --task J59 --predecessor-summary-root .artifacts/m5/<J50-J58-summaries> --j59-evidence-root .artifacts/m5/<J59.3-evidence> --artifact-root .artifacts/m5/<fresh-run-id>
  scripts/verify/m5.sh --scope public --profile-task J50|J51|J52|J53|J54|J55|J56|J57|J58 --artifact-root .artifacts/m5/<fresh-run-id>
  scripts/verify/m5.sh --scope public --all --j59-evidence-root .artifacts/m5/<J59.3-evidence> --artifact-root .artifacts/m5/<fresh-run-id>

J59 evidence must contain report.json and provenance.json from the same candidate.
USAGE
      exit 0 ;;
    *) echo "unknown M5 verification option: $1" >&2; exit 2 ;;
  esac
done

if [[ "$scope" != public || ( "$task" != J50 && "$task" != J51 && "$task" != J52 && "$task" != J53 && "$task" != J54 && "$task" != J55 && "$task" != J56 && "$task" != J56.2 && "$task" != J56.3 && "$task" != J57 ) || "$seen_scope" != true || \
      "$seen_task" != true || "$seen_artifact" != true ]]; then
  echo 'M5 public verification requires a supported task, --scope public, and --artifact-root' >&2
  exit 2
fi
if [[ ( ( "$task" == J56.2 || "$task" == J56.3 ) && "$seen_package" != true ) || \
      ( ( "$task" != J56.2 && "$task" != J56.3 ) && "$seen_package" == true ) ]]; then
  echo '--j56-package-root is required only for J56.2 and J56.3' >&2
  exit 2
fi

if [[ "$seen_shard" == true && "$task" != J52 ]]; then
  echo '--j52-shard is only available for J52' >&2
  exit 2
fi
if [[ "$j52_shard" != full && "${STAGE_TESTS:-[]}" != '[]' ]]; then
  echo 'J52 must use the full runner when extra suites are requested' >&2
  exit 2
fi
python3 scripts/verify/m5-report.py --validate-task "$task"
: "${ETCD_HBASE_JDK21_HOME:?Set ETCD_HBASE_JDK21_HOME to the pinned Temurin JDK 21 home.}"
"$ETCD_HBASE_JDK21_HOME/bin/java" -version

package_root=''
if [[ "$task" == J56.2 || "$task" == J56.3 ]]; then
  package_root="$(python3 - "$ROOT" "$package_request" <<'PY'
from pathlib import Path
import os
import sys

repository = Path(sys.argv[1]).resolve()
requested = Path(sys.argv[2])
candidate = Path(os.path.abspath(requested if requested.is_absolute() else repository / requested))
allowed = repository / ".artifacts" / "m5"
try:
    relative = candidate.relative_to(allowed)
except ValueError as error:
    raise SystemExit("J56 package root must be under .artifacts/m5") from error
if not relative.parts or not candidate.is_dir():
    raise SystemExit("J56 package root must be an existing artifact directory")
current = repository
for component in (".artifacts", "m5", *relative.parts):
    current = current / component
    if current.is_symlink():
        raise SystemExit("J56 package path must not traverse a symbolic link")
print(candidate)
PY
)"
fi

artifact_root="$(python3 - "$ROOT" "$artifact_request" <<'PY'
from pathlib import Path
import os
import re
import sys

repository = Path(sys.argv[1]).resolve()
requested = Path(sys.argv[2])
candidate = Path(os.path.abspath(requested if requested.is_absolute() else repository / requested))
allowed = repository / ".artifacts" / "m5"
try:
    relative = candidate.relative_to(allowed)
except ValueError as error:
    raise SystemExit("M5 artifact root must be under .artifacts/m5") from error
if not relative.parts or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}", candidate.name):
    raise SystemExit("M5 artifact root must be a fresh named directory")
current = repository
for component in (".artifacts", "m5", *relative.parts):
    current = current / component
    if current.is_symlink():
        raise SystemExit("M5 artifact path must not traverse a symbolic link")
if candidate.exists():
    raise SystemExit("M5 artifact root already exists; use a fresh run ID")
candidate.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
candidate.mkdir(mode=0o700)
print(candidate)
PY
)"

run_file="$artifact_root/run.json"
python3 scripts/verify/m5-report.py --init-run --task "$task" --scope public --artifact-root "$artifact_root" --j52-shard "$j52_shard"

finalize_run() {
  local final_exit="$?"
  trap - EXIT
  if python3 scripts/verify/m5-report.py --finalize-run --run-file "$run_file" --exit-code "$final_exit"; then
    exit "$final_exit"
  fi
  exit 2
}
trap finalize_run EXIT

run_logged() {
  local name="$1"
  local stdout_log="$2"
  local stderr_log="$3"
  shift 3
  local started_at finished_at command_exit
  started_at="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  set +e
  "$@" > "$artifact_root/$stdout_log" 2> "$artifact_root/$stderr_log"
  command_exit=$?
  set -e
  finished_at="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  python3 scripts/verify/m5-report.py --record-command --run-file "$run_file" \
    --name "$name" --exit-code "$command_exit" --started-at "$started_at" \
    --finished-at "$finished_at" --stdout "$stdout_log" --stderr "$stderr_log"
  if (( command_exit != 0 )); then
    echo "M5 command failed: $name (exit $command_exit)" >&2
    tail -n 100 "$artifact_root/$stdout_log" >&2 || true
    tail -n 100 "$artifact_root/$stderr_log" >&2 || true
    return "$command_exit"
  fi
}

run_logged registry-check registry-check.log registry-check.stderr \
  python3 scripts/verify/m5-report.py --validate-registry
run_logged report-tests report-tests.log report-tests.stderr \
  python3 scripts/verify/test_m5_report.py
if [[ "$task" == J56.2 || "$task" == J56.3 ]]; then
  run_logged j56-package-source j56-package-source.log j56-package-source.stderr \
    python3 scripts/verify/m5-report.py --bind-j56-package --task "$task" \
      --artifact-root "$artifact_root" --package-root "$package_root"
fi
if [[ "$task" == J56 ]]; then
  export artifact_root run_file
  export -f run_logged
  python3 scripts/verify/j09-locked.py bash -e -c '
    run_logged package-build package-build.log package-build.stderr \
      python3 scripts/verify/maven-reproducible-build.py --phase install --artifact-only \
        --output "$artifact_root/reproducible"
    run_logged package-stage package-stage.log package-stage.stderr \
      python3 scripts/verify/package-runtime.py --verification "$artifact_root/reproducible/summary.json" \
        --output "$artifact_root/runtime"
  '
  run_logged packaged-runtime packaged-runtime.log packaged-runtime.stderr \
    python3 scripts/verify/packaged-runtime.py --runtime "$artifact_root/runtime" \
      --output "$artifact_root/packaged-runtime"
  image_exit=0
  if run_logged runtime-image runtime-image.log runtime-image.stderr \
      python3 scripts/verify/runtime-image.py --runtime "$artifact_root/runtime" \
        --output "$artifact_root/runtime-image" --j56-package-contract; then
    image_exit=0
  else
    image_exit=$?
    if (( image_exit != 2 )); then
      exit "$image_exit"
    fi
  fi
  run_logged report-verify report-validation.log report-validation.stderr \
    python3 scripts/verify/m5-report.py --verify-reports --task "$task" --artifact-root "$artifact_root"
  git diff --check HEAD
  if (( image_exit == 2 )); then
    echo "M5 $task package-only verification incomplete: Docker image check unavailable" >&2
    exit 2
  fi
  echo "M5 $task package-only verification passed: $artifact_root"
  exit 0
fi
selectors="$(python3 scripts/verify/m5-report.py --maven-selectors "$task" --j52-shard "$j52_shard")"
surefire_selector="${selectors%%$'\t'*}"
failsafe_selector="${selectors#*$'\t'}"
j52_hbase_requires_tests=true
if [[ "$j52_shard" == physical || "$j52_shard" == recovery ]]; then
  [[ -z "$surefire_selector" ]] || { echo 'J52 standalone IT shard unexpectedly has unit tests' >&2; exit 2; }
  surefire_selector=NoUnitTestsInJ52IntegrationShard
  j52_hbase_requires_tests=false
fi
if [[ "$task" != J56.2 && "$task" != J56.3 ]]; then
  full_stage_selector="$(python3 scripts/verify/ci_stage_tests.py selectors m5 "$task")"
  if [[ -n "$full_stage_selector" ]]; then
    failsafe_selector="${failsafe_selector:+$failsafe_selector,}$full_stage_selector"
  fi
fi
[[ -n "$surefire_selector" ]] || {
  echo "$task Maven selectors are incomplete" >&2
  exit 2
}
if [[ "$task" == J51 ]]; then
  [[ -z "$failsafe_selector" ]] || { echo 'J51 mock gate cannot omit registered integration tests' >&2; exit 2; }
  run_logged maven-verify maven.log maven.stderr \
    scripts/dev/mvn21.sh -B -ntp -pl server -am clean test \
      "-Dtest=$surefire_selector" -Dsurefire.failIfNoSpecifiedTests=false
elif [[ "$task" == J54 ]]; then
  [[ -n "$failsafe_selector" ]] || { echo 'J54 integration selector is missing' >&2; exit 2; }
  mkdir -p "$artifact_root/bin"
  run_logged etcdctl-install etcdctl-install.log etcdctl-install.stderr \
    scripts/dev/go-j03.sh -C testkit/etcdctl build -o "$artifact_root/bin/etcdctl" go.etcd.io/etcd/etcdctl/v3
  run_logged etcdctl-version etcdctl-version.log etcdctl-version.stderr \
    python3 -c 'import subprocess, sys; out = subprocess.check_output([sys.argv[1], "version"], text=True); print(out, end=""); sys.exit(0 if "etcdctl version: 3.5.23" in out.splitlines() else 1)' "$artifact_root/bin/etcdctl"
  run_logged maven-verify maven.log maven.stderr \
    env "ETCDCTL_BIN=$artifact_root/bin/etcdctl" \
    scripts/dev/mvn21.sh -B -ntp -pl server -am clean verify -Pm5-j54-public \
      "-Dtest=$surefire_selector" -Dsurefire.failIfNoSpecifiedTests=false \
      "-Dit.test=$failsafe_selector" -Dfailsafe.failIfNoSpecifiedTests=false \
      -Dj03.skipWire=false -Dj54.etcdctl.required=true "-Dj54.etcdctl.bin=$artifact_root/bin/etcdctl"
elif [[ "$task" == J52 ]]; then
  [[ -n "$failsafe_selector" ]] || { echo 'J52 integration selector is missing' >&2; exit 2; }
  run_logged maven-verify maven.log maven.stderr \
    scripts/dev/mvn21.sh -B -ntp -pl server -am verify -Pm5-j52-public \
      "-Dj52.hbase.requireTests=$j52_hbase_requires_tests" \
      "-Dtest=$surefire_selector" -Dsurefire.failIfNoSpecifiedTests=false \
      "-Dit.test=$failsafe_selector" -Dfailsafe.failIfNoSpecifiedTests=false
  if [[ "$j52_shard" == full || "$j52_shard" == storage ]]; then
    run_logged native-oracle native-oracle.jsonl native-oracle.stderr \
      scripts/dev/go-m0.sh test -json -count=1 -run '^TestM5CompactPinnedNativeBoundaries$' ./internal/scenario
  fi
elif [[ "$task" == J56.2 || "$task" == J56.3 ]]; then
  [[ -n "$failsafe_selector" ]] || { echo "$task packaged runtime selector is missing" >&2; exit 2; }
  if [[ "$task" == J56.3 ]]; then
    full_class_selector="$(python3 scripts/verify/ci_packaged_tests.py selectors)"
    if [[ -n "$full_class_selector" ]]; then
      failsafe_selector="$failsafe_selector,$full_class_selector"
    fi
  fi
  run_logged maven-verify maven.log maven.stderr \
    env J56_TEST_RUNTIME_DIR="$package_root/runtime" \
      scripts/dev/mvn21.sh -B -ntp -pl server -am clean verify -Pm5-j56.2-public \
        "-Dtest=$surefire_selector" -Dsurefire.failIfNoSpecifiedTests=false \
        "-Dit.test=$failsafe_selector" -Dfailsafe.failIfNoSpecifiedTests=false

elif [[ "$task" == J57 ]]; then
  [[ -n "$failsafe_selector" ]] || { echo 'J57 Failsafe selector is missing' >&2; exit 2; }
  mkdir -m 700 "$artifact_root/measurements"
  candidate_head="$(git rev-parse HEAD)"
  candidate_tree="$(git rev-parse 'HEAD^{tree}')"
  run_logged maven-verify maven.log maven.stderr \
    scripts/dev/mvn21.sh -B -ntp -pl admin -am clean verify -Pm5-j57-public \
      "-Dtest=$surefire_selector" -Dsurefire.failIfNoSpecifiedTests=false \
      "-Dit.test=$failsafe_selector" -Dfailsafe.failIfNoSpecifiedTests=false \
      "-Dj57.measurement-directory=$artifact_root/measurements" \
      "-Dj57.candidate-head=$candidate_head" "-Dj57.candidate-tree=$candidate_tree"

else
  [[ -n "$failsafe_selector" ]] || { echo "$task integration selector is missing" >&2; exit 2; }
  profile="$(printf '%s' "$task" | tr '[:upper:]' '[:lower:]')"
  run_logged maven-verify maven.log maven.stderr \
    scripts/dev/mvn21.sh -B -ntp -pl server -am clean verify "-Pm5-${profile}-public" \
      "-Dtest=$surefire_selector" -Dsurefire.failIfNoSpecifiedTests=false \
      "-Dit.test=$failsafe_selector" -Dfailsafe.failIfNoSpecifiedTests=false
fi
if [[ "$task" == J56.3 ]]; then
  python3 scripts/verify/ci_packaged_tests.py verify
fi
if [[ "$task" != J56.2 && "$task" != J56.3 ]]; then
  python3 scripts/verify/ci_stage_tests.py verify m5 "$task"
fi
if [[ "$task" == J56.2 || "$task" == J56.3 ]]; then
  run_logged report-verify report-validation.log report-validation.stderr \
    python3 scripts/verify/m5-report.py --verify-reports --task "$task" \
      --artifact-root "$artifact_root" --package-root "$package_root"
else
  run_logged report-verify report-validation.log report-validation.stderr \
    python3 scripts/verify/m5-report.py --verify-reports --task "$task" --artifact-root "$artifact_root"
fi

git diff --check HEAD
if [[ "$j52_shard" == full ]]; then
  echo "M5 $task public verification passed: $artifact_root"
else
  echo "M5 $task public shard $j52_shard passed: $artifact_root"
fi
