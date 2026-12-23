"""Offline J61 catalog contract checks; this module never claims a live L3 run."""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections.abc import Callable, Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.verify.m6.audit_client import empty_range_audit, parse_r10_range_summary
from scripts.verify.m6.common import (
    M6VerificationError,
    read_bytes_safely,
    read_json_safely,
    require_non_sensitive,
    sha256_bytes,
    write_json_atomic,
)
from scripts.verify.m6.schema import validate_catalog_coverage, validate_environment_manifest, validate_evidence

DEFAULT_CASE = ROOT / "testkit/cases/m6/J61.json"
DEFAULT_MANIFEST = ROOT / "config/examples/m6/smoke-manifest.example.json"
CATALOG_TASKS = ("J61.1", "J61.2", "J61.3")
SCENARIO_IDS = tuple(f"{task.lower()}-catalog" for task in CATALOG_TASKS)
_COMMIT = re.compile(r"[0-9a-f]{40}")
REQUIRED_CATALOG_OPERATIONS = {
    "J61.1": (
        "database-crud",
        "collection-schema-scalar-vector-dynamic-bm25",
        "collection-create-concurrent-version-zero-txn",
        "partition-crud",
        "alias-create-switch",
        "index-metadata",
        "privilege-rbac-when-enabled",
        "legacy-tombstone-gc-empty-prefix-walk",
        "legacy-snapshot-gc-empty-prefix-walk",
    ),
    "J61.2": (
        "insert-flush-multiple-segments",
        "insert-delta-stats-bm25-binlog-metadata",
        "concurrent-multi-collection-recovery-scan",
        "record-read-concurrency-and-five-scan-results",
        "walk-with-prefix-paginated-no-loss-no-duplication",
        "compaction-task-metadata-advance",
        "has-prefix-presence",
        "gc-confirm-complete-prefix-read",
        "gc-confirm-backend-error-returns-false",
    ),
    "J61.3": (
        "load-multi-replica-resource-group",
        "target-channel-segment-distribution",
        "search-query",
        "upsert-delete-search-query",
        "balance-release",
        "querycoordv2-metakv-prefix-inventory",
    ),
}


def validate_case(case: Any) -> dict[str, Any]:
    """Require three separate catalogs with a stable, complete operation set."""
    if not isinstance(case, dict) or set(case) != {
        "schema", "task", "scenario_ids", "usage_ids", "catalog_tables", "not_covered",
    }:
        raise M6VerificationError("J61 case manifest has an invalid shape")
    if case["schema"] != "m6-testkit-case/v1" or case["task"] != "J61":
        raise M6VerificationError("J61 case manifest identity is invalid")
    if case["scenario_ids"] != list(SCENARIO_IDS):
        raise M6VerificationError("J61 must declare the Root, Data, and Query scenarios")
    usage_ids = case["usage_ids"]
    tables = case["catalog_tables"]
    if not isinstance(usage_ids, dict) or set(usage_ids) != set(SCENARIO_IDS):
        raise M6VerificationError("J61 scenarios must declare their source usage IDs")
    if not isinstance(tables, dict) or set(tables) != set(CATALOG_TASKS):
        raise M6VerificationError("J61 requires three independent catalog coverage tables")
    if (
        not isinstance(case["not_covered"], list)
        or not case["not_covered"]
        or any(not isinstance(item, str) or not item.strip() for item in case["not_covered"])
    ):
        raise M6VerificationError("J61 must state its uncovered runtime scope")
    if any(
        not isinstance(values, list)
        or not values
        or any(not isinstance(value, str) or not value.strip() for value in values)
        for values in usage_ids.values()
    ):
        raise M6VerificationError("J61 usage IDs must be non-empty string lists")

    for task in CATALOG_TASKS:
        table = case["catalog_tables"][task]
        if not isinstance(table, dict) or set(table) != {"required_operations"}:
            raise M6VerificationError("J61 catalog operation declaration is invalid")
        operations = table["required_operations"]
        if operations != list(REQUIRED_CATALOG_OPERATIONS[task]):
            raise M6VerificationError("J61 catalog operation declaration is incomplete or reordered")
    require_non_sensitive(case)
    return case


def validate_catalog_tables(
    tables: Any,
    *,
    case: Mapping[str, Any],
    source_commit: str,
    manifest: Mapping[str, Any] | None = None,
) -> dict[str, dict[str, Any]]:
    """Validate each catalog independently and fail on missing or partial operations."""
    checked_case = validate_case(dict(case))
    if not isinstance(source_commit, str) or _COMMIT.fullmatch(source_commit) is None:
        raise M6VerificationError("J61 source commit is invalid")
    if not isinstance(tables, Mapping) or set(tables) != set(CATALOG_TASKS):
        raise M6VerificationError("J61 requires exactly three independent catalog tables")

    checked: dict[str, dict[str, Any]] = {}
    for task in CATALOG_TASKS:
        required = checked_case["catalog_tables"][task]["required_operations"]
        table = validate_catalog_coverage(
            tables[task], manifest=manifest, required_operations=required,
        )
        if table["task"] != task or table["source_commit"] != source_commit:
            raise M6VerificationError("J61 catalog identity or source commit does not match")
        operation_status = {entry["operation"]: entry["status"] for entry in table["coverage"]}
        if (
            len(table["coverage"]) != len(required)
            or set(operation_status) != set(required)
            or any(
                operation_status[operation] != "passed" for operation in required
            )
        ):
            raise M6VerificationError("J61 catalog coverage is incomplete or not passed")
        checked[task] = table
    return checked


def _canonical_snapshot(snapshot: Any) -> dict[str, Any]:
    required_fields = {
        "collections", "partitions", "segments", "index_status", "replica_target_distribution",
    }
    if not isinstance(snapshot, Mapping) or set(snapshot) != required_fields:
        raise M6VerificationError("J61 recovery snapshot has an invalid shape")
    require_non_sensitive(snapshot)
    collections = snapshot["collections"]
    partitions = snapshot["partitions"]
    segments = snapshot["segments"]
    indexes = snapshot["index_status"]
    distribution = snapshot["replica_target_distribution"]
    if not isinstance(collections, list) or any(not isinstance(item, str) or not item for item in collections):
        raise M6VerificationError("J61 snapshot collection list is invalid")
    if not isinstance(partitions, list) or any(not isinstance(item, str) or not item for item in partitions):
        raise M6VerificationError("J61 snapshot partition list is invalid")
    if len(collections) != len(set(collections)) or len(partitions) != len(set(partitions)):
        raise M6VerificationError("J61 snapshot contains duplicate collection or partition IDs")
    if not collections or not partitions:
        raise M6VerificationError("J61 recovery snapshot must contain business collections and partitions")
    if not isinstance(segments, Mapping) or not isinstance(indexes, Mapping):
        raise M6VerificationError("J61 segment and index snapshots must be maps")
    if any(not isinstance(key, str) or not key or type(value) is not int or value < 0
           for key, value in segments.items()):
        raise M6VerificationError("J61 segment snapshot must map IDs to non-negative row counts")
    if any(not isinstance(key, str) or not key or not isinstance(value, str) or not value
           for key, value in indexes.items()):
        raise M6VerificationError("J61 index status snapshot is invalid")
    if not segments or not indexes:
        raise M6VerificationError("J61 recovery snapshot must contain flushed segments and index state")
    if not isinstance(distribution, list) or any(not isinstance(item, Mapping) for item in distribution):
        raise M6VerificationError("J61 replica and target distribution snapshot is invalid")
    if not distribution:
        raise M6VerificationError("J61 recovery snapshot must contain replica and target state")
    normalized_distribution = sorted(json.dumps(
        _canonical_json_value(dict(item)), sort_keys=True, separators=(",", ":")
    ) for item in distribution)
    return {
        "collections": sorted(collections),
        "partitions": sorted(partitions),
        "segments": dict(sorted(segments.items())),
        "index_status": dict(sorted(indexes.items())),
        "replica_target_distribution": normalized_distribution,
    }


def _canonical_json_value(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {key: _canonical_json_value(value[key]) for key in sorted(value)}
    if isinstance(value, list):
        normalized = [_canonical_json_value(item) for item in value]
        return sorted(normalized, key=lambda item: json.dumps(item, sort_keys=True, separators=(",", ":")))
    return value


def compare_recovery_snapshots(before: Any, after: Any) -> dict[str, Any]:
    """Require catalog and loaded-target state to be identical across coordinator restart."""
    first = _canonical_snapshot(before)
    second = _canonical_snapshot(after)
    if first != second:
        raise M6VerificationError("J61 coordinator restart changed the catalog recovery snapshot")
    return first


def _key_bytes(key: Any) -> bytes:
    if isinstance(key, bytes):
        return key
    if isinstance(key, str):
        try:
            return key.encode("utf-8")
        except UnicodeEncodeError as error:
            raise M6VerificationError("J61 WalkWithPrefix key is invalid") from error
    raise M6VerificationError("J61 WalkWithPrefix key must be bytes or text")


def verify_walk_pages(
    pages: Sequence[Mapping[str, Any]],
    *,
    prefix: bytes | str,
    expected_keys: Iterable[bytes | str] | None = None,
) -> list[bytes]:
    """Check WalkWithPrefix ordering, continuation token, and cross-page completeness."""
    if not isinstance(pages, Sequence) or isinstance(pages, (str, bytes)):
        raise M6VerificationError("J61 WalkWithPrefix pages are invalid")
    prefix_bytes = _key_bytes(prefix)
    if not prefix_bytes:
        raise M6VerificationError("J61 WalkWithPrefix requires a bounded non-empty prefix")
    if not pages:
        if expected_keys is not None and list(expected_keys):
            raise M6VerificationError("J61 WalkWithPrefix lost or repeated keys")
        return []
    observed: list[bytes] = []
    previous_key: bytes | None = None
    for page_index, page in enumerate(pages):
        if not isinstance(page, Mapping) or set(page) != {"keys", "more", "next_start"}:
            raise M6VerificationError("J61 WalkWithPrefix page has an invalid shape")
        keys = page["keys"]
        if not isinstance(keys, list) or type(page["more"]) is not bool:
            raise M6VerificationError("J61 WalkWithPrefix page is empty or malformed")
        if not keys and (page_index != 0 or len(pages) != 1 or page["more"] or page["next_start"] is not None):
            raise M6VerificationError("J61 WalkWithPrefix returned an invalid empty page")
        if not keys:
            continue
        page_keys = [_key_bytes(key) for key in keys]
        if page_keys != sorted(page_keys) or any(not key.startswith(prefix_bytes) for key in page_keys):
            raise M6VerificationError("J61 WalkWithPrefix page is out of order or outside its prefix")
        if previous_key is not None and page_keys[0] <= previous_key:
            raise M6VerificationError("J61 WalkWithPrefix pages contain duplicate or unordered keys")
        if len(set(page_keys)) != len(page_keys):
            raise M6VerificationError("J61 WalkWithPrefix page contains duplicate keys")
        observed.extend(page_keys)
        previous_key = page_keys[-1]
        if page["more"]:
            if page_index == len(pages) - 1 or _key_bytes(page["next_start"]) != previous_key + b"\x00":
                raise M6VerificationError("J61 WalkWithPrefix continuation skipped or repeated a key")
            continue
        if page_index != len(pages) - 1 or page["next_start"] is not None:
            raise M6VerificationError("J61 WalkWithPrefix ended before the final page")
    if expected_keys is not None:
        expected = [_key_bytes(key) for key in expected_keys]
        if observed != sorted(expected) or len(expected) != len(set(expected)):
            raise M6VerificationError("J61 WalkWithPrefix lost or repeated keys")
    return observed


def gc_confirm(read_complete_prefix: Callable[[], Iterable[Any]]) -> bool:
    """Return true only after a successful complete empty-prefix read."""
    try:
        entries = read_complete_prefix()
        iterator = iter(entries)
        next(iterator)
    except StopIteration:
        return True
    except Exception:
        return False
    return False


def r10_counter_delta(before: Any, after: Any) -> dict[str, int | bool]:
    """Compare bounded M6.0 counters and block unexpected full-range Count usage."""
    first = parse_r10_range_summary(before)
    second = parse_r10_range_summary(after)
    delta: dict[str, int | bool] = {}
    for field, current in second.items():
        if field == "unexpected_total_count_dependency_detected":
            delta[field] = current
            continue
        previous = first[field]
        if current < previous:
            raise M6VerificationError("J61 R10 counters moved backwards during the run")
        delta[field] = current - previous
    if (
        delta["range_count_only_other_rejected"]
        or first["unexpected_total_count_dependency_detected"]
        or delta["unexpected_total_count_dependency_detected"]
    ):
        raise M6VerificationError("J61 R10 audit detected an unexpected total-count dependency")
    return delta


def validate_r10_consumer_errors(count: Any) -> None:
    if type(count) is not int or count < 0:
        raise M6VerificationError("J61 revision-filtered Range error count is invalid")
    if count:
        raise M6VerificationError("J61 R10 audit detected a revision-filtered Range consumer error")


def _reject_duplicate_json_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise M6VerificationError("J61 manifest contains duplicate JSON keys")
        result[key] = value
    return result


def _reject_json_constant(value: str) -> None:
    raise M6VerificationError("J61 manifest contains a non-standard JSON number")


def _offline_evidence(manifest: Mapping[str, Any], manifest_bytes: bytes, case: Mapping[str, Any]) -> dict[str, Any]:
    checked_case = validate_case(dict(case))
    result = {
        "schema": "m6-evidence/v1",
        "task": "J61",
        "execution_mode": "offline-unit",
        "manifest_sha256": sha256_bytes(manifest_bytes),
        "source_commit": manifest["source_commit"],
        "status": "passed",
        "scenarios": [
            {
                "id": scenario_id,
                "usage_ids": checked_case["usage_ids"][scenario_id],
                "case_id": scenario_id,
                "status": "passed",
                "duration_ms": 0,
                "metrics": {},
                "error_chains": [],
                "notes": "offline contract preflight only; no Milvus or L3 operation was executed",
            }
            for scenario_id in checked_case["scenario_ids"]
        ],
        "r10_range_audit": empty_range_audit(),
        "not_covered": checked_case["not_covered"],
        "cleanup": {"containers_removed": True, "temp_secrets_removed": True, "table_group_isolated": False},
    }
    return validate_evidence(result, manifest=manifest, manifest_sha256=sha256_bytes(manifest_bytes), required_scenarios=checked_case["scenario_ids"])


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case-file", default=str(DEFAULT_CASE))
    parser.add_argument("--manifest", default=str(DEFAULT_MANIFEST))
    parser.add_argument("--evidence-file")
    return parser


def main(argv: list[str] | None = None) -> int:
    arguments = _parser().parse_args(argv)
    try:
        case = validate_case(read_json_safely(arguments.case_file))
        manifest_bytes = read_bytes_safely(arguments.manifest)
        manifest_value = json.loads(
            manifest_bytes.decode("utf-8"),
            object_pairs_hook=_reject_duplicate_json_keys,
            parse_constant=_reject_json_constant,
        )
        require_non_sensitive(manifest_value)
        manifest = validate_environment_manifest(manifest_value)
        evidence = _offline_evidence(manifest, manifest_bytes, case)
        if arguments.evidence_file:
            write_json_atomic(arguments.evidence_file, evidence)
        else:
            print(json.dumps(evidence, ensure_ascii=False, indent=2, sort_keys=True))
        return 0
    except (M6VerificationError, OSError, ValueError, TypeError) as error:
        print(f"J61 verification failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
