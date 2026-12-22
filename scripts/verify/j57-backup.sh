#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)"
TEMP_ROOT="${RUNNER_TEMP:-${TMPDIR:-/tmp}}"
WORK_DIR="$(mktemp -d "$TEMP_ROOT/etcd-hbase-j57.1.XXXXXX")"
MANIFEST="$WORK_DIR/manifest.json"
OPERATION_ID="544f881f-592d-430e-8cf4-436a4564a11f"
trap 'rm -rf -- "$WORK_DIR"' EXIT

cat > "$MANIFEST" <<'JSON'
{
  "format_version": 1,
  "operation_id": "544f881f-592d-430e-8cf4-436a4564a11f",
  "source": {"trust_domain_id": "trust", "cluster_id": "cluster", "table_group_id": "group"},
  "generation": 3,
  "format_profile": {
    "schema_version": 1,
    "salt_profile_id": "salt",
    "salt_strategy_id": "crc32",
    "salt_encoding_version": 1,
    "salt_bucket_count": 16,
    "salt_width_bytes": 1,
    "history_layout_id": "history"
  },
  "boundary": {"sequence_s": 7, "revision_r": 20, "compact_revision": 10},
  "coverage": {
    "auxiliary_complete": false,
    "auxiliary_through_sequence": 0,
    "events_contiguous": false,
    "event_from_revision_exclusive": 10,
    "event_through_revision_inclusive": 10,
    "event_through_sequence": 0
  },
  "reference_closure": {"artifact_id": "closure", "reference_count": 0, "complete": false},
  "tables": [{
    "table_id": "kv",
    "physical_name": "src:kv",
    "schema_version": 1,
    "profile_version": 1,
    "descriptor_sha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
  }],
  "artifacts": [{
    "artifact_id": "data-kv",
    "kind": "TABLE_DATA",
    "table_id": "kv",
    "byte_count": 0,
    "sha256": null,
    "state": "PARTIAL"
  }],
  "completion": "INCOMPLETE"
}
JSON

source "$ROOT/scripts/dev/admin-package.sh"
status_test=io.etcdhbase.admin.backup.BackupStatusCommandTest
set --
if [[ "${J57_UNITS_ALREADY_COVERED:-false}" == true ]]; then
  set -- clean -DskipTests
elif [[ "${J57_STATUS_UNITS_ONLY:-false}" == true ]]; then
  set -- clean -Pj57-admin-units "-Dtest=$status_test"
fi
build_admin_package "$ROOT" "$@"
if [[ "${J57_STATUS_UNITS_ONLY:-false}" == true && "${J57_UNITS_ALREADY_COVERED:-false}" != true ]]; then
  PYTHONPATH="$ROOT/scripts/verify" python3 - "$ROOT" "$status_test" <<'PYTHON'
from pathlib import Path
import sys
from evidence import java_reports

java_reports(Path(sys.argv[1]), {sys.argv[2]}, ("admin",), report_kinds=("surefire-reports",))
PYTHON
fi

PLAN_OUTPUT="$(run_packaged_admin_command "$ROOT" false \
  io.etcdhbase.admin.backup.BackupPlanCommand \
  plan --manifest "$MANIFEST")"
for expected in \
  "plan_state: VALID" \
  "operation_id: $OPERATION_ID" \
  "checkpoint_state: NOT_CREATED" \
  "consistent_cut: NOT_ESTABLISHED" \
  "immutable_artifact_binding: NOT_ESTABLISHED" \
  "recovery_readiness: NOT_ESTABLISHED"; do
  if ! grep -Fxq "$expected" <<< "$PLAN_OUTPUT"; then
    printf 'J57.1 plan output is missing required evidence: %s\n' "$expected" >&2
    exit 1
  fi
done

STATUS_OUTPUT="$(run_packaged_admin_command "$ROOT" false \
  io.etcdhbase.admin.backup.BackupStatusCommand \
  status --manifest "$MANIFEST" --operation-id "$OPERATION_ID")"
for expected in \
  "manifest_state: PRESENT" \
  "status_scope: LOCAL_MANIFEST_ONLY" \
  "operation_id: $OPERATION_ID" \
  "checkpoint_state: NOT_READ" \
  "artifact_contents: NOT_VERIFIED" \
  "consistent_cut: NOT_ESTABLISHED" \
  "immutable_artifact_binding: NOT_ESTABLISHED" \
  "recovery_readiness: NOT_ESTABLISHED"; do
  if ! grep -Fxq "$expected" <<< "$STATUS_OUTPUT"; then
    printf 'J57.1 status output is missing required evidence: %s\n' "$expected" >&2
    exit 1
  fi
done

shopt -s nullglob dotglob
CREATED_FILES=("$WORK_DIR"/*)
if [[ "${#CREATED_FILES[@]}" -ne 1 || "${CREATED_FILES[0]}" != "$MANIFEST" ]]; then
  printf '%s\n' 'J57.1 plan/status must not create checkpoint or artifact files.' >&2
  exit 1
fi

printf '%s\n' 'J57.1 packaged plan/status CLI checks passed; no checkpoint or artifact was created.'
