"""Validate captured Milvus J63.1 no-cache observations."""

from __future__ import annotations

import argparse
import json
import sys
from math import isfinite
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.verify.m6.audit_client import validate_error_chain
from scripts.verify.m6.common import M6VerificationError, read_json_safely
from scripts.verify.m6.schema import load_environment_manifest

ROLES = frozenset({"mixcoord", "proxy", "datanode", "querynode", "streamingnode"})
FAULTS = {
    "timeout": {"DEADLINE_EXCEEDED"},
    "disconnect": {"UNAVAILABLE"},
    "authorization": {"UNAUTHENTICATED", "PERMISSION_DENIED"},
}


def _records(observation: dict, field: str) -> list[dict]:
    entries = observation.get(field)
    if not isinstance(entries, list) or not entries or any(not isinstance(item, dict) for item in entries):
        raise M6VerificationError(f"J63.1 {field} must contain observation records")
    return entries


def _check_polling(observation: dict, interval: int) -> None:
    roles = set()
    for poll in _records(observation, "polls"):
        role = poll.get("component")
        elapsed = poll.get("interval_ms")
        if (not isinstance(role, str) or role not in ROLES
            or type(elapsed) is not int or not interval * 900 <= elapsed <= interval * 1100
            or poll.get("serializable") is not True or poll.get("config_applied") is not True):
            raise M6VerificationError("J63.1 polling did not apply the observed Serializable read")
        roles.add(role)
    if roles != ROLES:
        raise M6VerificationError("J63.1 polling observations omit a required Milvus component")


def _check_refreshes(observation: dict) -> None:
    refreshes = _records(observation, "refreshes")
    revisions = set()
    operations = set()
    for item in refreshes:
        operation = item.get("operation")
        committed, observed = item.get("commit_revision"), item.get("read_revision")
        writer, reader = item.get("writer"), item.get("reader")
        if (not isinstance(operation, str) or operation not in {"create", "update", "delete"}
            or not isinstance(writer, str) or not writer or not isinstance(reader, str) or not reader
            or writer == reader or item.get("serializable") is not False
            or type(committed) is not int or committed <= 0 or type(observed) is not int or observed < committed
            or item.get("expected_value_visible") is not True):
            raise M6VerificationError("J63.1 linearizable refresh missed a committed cross-replica change")
        revisions.add(committed)
        operations.add(operation)
    if len(revisions) < 20 or operations != {"create", "update", "delete"}:
        raise M6VerificationError("J63.1 requires twenty distinct commits including create, update and delete")


def _check_failures(observation: dict) -> None:
    seen = set()
    for item in _records(observation, "faults"):
        fault = item.get("kind")
        chain = validate_error_chain(item.get("error_chain"))
        if (not isinstance(fault, str) or chain["grpc_code"] not in FAULTS.get(fault, set())
            or item.get("previous_config_retained") is not True or item.get("next_poll_applied") is not True):
            raise M6VerificationError("J63.1 fault handling did not preserve and then refresh configuration")
        seen.add(fault)
    if seen != set(FAULTS):
        raise M6VerificationError("J63.1 fault observations are incomplete")


def _baseline(observation: dict, interval: int) -> dict[str, Any]:
    metrics = observation.get("metrics")
    integers = {
        "process_count", "config_count", "response_bytes",
        "hbase_logical_scans", "hbase_physical_scans",
    }
    decimals = {"range_qps", "p50_ms", "p95_ms", "p99_ms"}
    if not isinstance(metrics, dict) or set(metrics) != integers | decimals:
        raise M6VerificationError("J63.1 baseline metrics are incomplete")
    if (any(type(metrics[key]) is not int or metrics[key] < 0 for key in integers)
        or any(type(metrics[key]) not in (int, float) or not isfinite(metrics[key]) or metrics[key] < 0
               for key in decimals)
        or metrics["process_count"] < len(ROLES) or metrics["range_qps"] <= 0
        or not metrics["p50_ms"] <= metrics["p95_ms"] <= metrics["p99_ms"]):
        raise M6VerificationError("J63.1 baseline metrics are invalid")
    return {"read_cache_enabled": False, "poll_interval_seconds": interval, **metrics}


def validate_observations(observation: Any, manifest: dict, digest: str, interval: int) -> dict:
    if (not isinstance(observation, dict) or observation.get("schema") != "m6-j63.1-observation/v1"
        or observation.get("source_commit") != manifest["source_commit"]
        or observation.get("manifest_sha256") != digest):
        raise M6VerificationError("J63.1 observation identity does not match the environment manifest")
    if manifest["etcd_hbase"]["read_cache_enabled"] is not False:
        raise M6VerificationError("J63.1 baseline requires caching disabled")
    if type(interval) is not int or not 1 <= interval <= 60:
        raise M6VerificationError("J63.1 poll interval must be within 1..60 seconds")
    _check_polling(observation, interval)
    _check_refreshes(observation)
    _check_failures(observation)
    return _baseline(observation, interval)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", required=True)
    parser.add_argument("--observations", required=True)
    parser.add_argument("--poll-interval-seconds", type=int, default=5)
    arguments = parser.parse_args(argv)
    try:
        manifest, digest = load_environment_manifest(arguments.manifest)
        metrics = validate_observations(
            read_json_safely(arguments.observations), manifest, digest, arguments.poll_interval_seconds,
        )
    except M6VerificationError as error:
        print(f"j63_config_baseline: {error}", file=sys.stderr)
        return 2
    print(json.dumps({
        "task": "J63.1", "status": "observations-validated", "execution_mode": "observation-validation",
        "source_commit": manifest["source_commit"], "manifest_sha256": digest,
        "config_baseline_metrics": metrics,
    }, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
