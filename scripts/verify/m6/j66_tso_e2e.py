"""Validate imported C26 observations without attesting to their runtime provenance."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

from .audit_client import validate_error_chain
from .common import M6VerificationError, read_json_safely, require_non_sensitive
from .j66_tso_audit import EXPECTED_COMMIT
from .schema import load_environment_manifest

CASE_PATH = Path(__file__).resolve().parents[3] / "testkit/cases/m6/J66.json"
EVENT_CODES = {
    "unavailable-empty": {"Unavailable"},
    "unavailable-existing": {"Unavailable"},
    "timeout-empty": {"DeadlineExceeded"},
    "timeout-existing": {"DeadlineExceeded"},
    "authentication": {"Unauthenticated"},
    "authorization": {"PermissionDenied"},
    "read-failure-write-available": {"Unavailable", "DeadlineExceeded"},
}
REMOTE_ERROR_IDENTITIES = {
    "Unavailable": {
        "unclassified", "etcd/NoLeader", "etcd/LeaderChanged", "etcd/NotCapable", "etcd/Stopped",
        "etcd/Timeout", "etcd/TimeoutDueToLeaderFail", "etcd/TimeoutDueToConnectionLost",
        "etcd/TimeoutWaitAppliedIndex", "etcd/Unhealthy", "etcd/NotSupportedForLearner",
        "etcd/ClusterVersionUnavailable",
    },
    "DeadlineExceeded": {"unclassified", "etcd/DeadlineExceeded"},
    "Unauthenticated": {"unclassified", "etcd/InvalidAuthToken"},
    "PermissionDenied": {"etcd/PermissionDenied"},
}


def _require(condition: bool, detail: str) -> None:
    if not condition:
        raise M6VerificationError(detail)


def _positive_int(value: Any) -> bool:
    return type(value) is int and 0 < value < 2**64


def _validate_read(probe: Any, expected_codes: set[str], cluster_id: str, expected_count: int) -> None:
    _require(isinstance(probe, dict), "Go client probe observation is missing")
    _require(probe.get("schema") == "c26-go-range/v1", "unknown Go client probe schema")
    if not expected_codes:
        _require(type(probe.get("count")) is int and probe["count"] == expected_count
                 and probe.get("cluster_id") == cluster_id and "error" not in probe,
                 "successful exact read does not match the expected count and cluster")
        return
    error = probe.get("error")
    _require(isinstance(error, dict) and "count" not in probe and "cluster_id" not in probe,
             "failed exact read must have a client error and no success response")
    code = error.get("grpc_code")
    _require(isinstance(code, str) and code in expected_codes, "unexpected Go client status")
    _require(error.get("consumer_kind") in ("etcd-client-error", "grpc-status"),
             "local cancellation or deadline does not prove a remote failure")
    identity = error.get("semantic_kind")
    _require(isinstance(identity, str) and identity in REMOTE_ERROR_IDENTITIES[code],
             "Go client error identity does not match the remote status")


def _validate_control(record: dict, cluster_id: str, count: int) -> None:
    _validate_read(record.get("control_read"), set(), cluster_id, count)


def _validate_first_start(record: dict, cluster_id: str) -> dict:
    _validate_control(record, cluster_id, 0)
    observation = record.get("consumer_observation")
    _require(isinstance(observation, dict), "first-start observation is missing")
    values = [observation.get(name) for name in (
        "last_allocated_before_restart", "persisted_high_water_before_restart",
        "first_allocated_after_restart", "persisted_high_water_after_restart",
    )]
    _require(all(_positive_int(value) for value in values), "allocator values must be positive uint64")
    last, persisted, first, restarted = values
    # Allocated timestamps and persisted wall-clock windows use different encodings.
    _require(last < first and persisted < restarted, "normal restart did not advance the allocation and high-water mark")
    return {"consumer_observed": True, "normal_restart_monotonic": True}


def _validate_fault(record: dict, scenario_id: str, cluster_id: str, count: int) -> dict:
    _validate_control(record, cluster_id, count)
    expected_codes = EVENT_CODES[scenario_id]
    probe = record.get("fault_read")
    _validate_read(probe, expected_codes, cluster_id, count)
    chain = validate_error_chain(record.get("error_chain"))
    _require(chain["fault_injected"] == scenario_id, "injected fault does not match the C26 scenario")
    code = probe["error"]["grpc_code"]
    _require(chain["grpc_code"] == code
             and chain["client_sentinel"] == probe["error"]["semantic_kind"],
             "service and Go client error observations disagree")
    _require(chain["consumer_component"] == record["consumer"],
             "error chain belongs to a different consumer")
    result = {"observed_grpc_code": code, "consumer_observed": True}
    if scenario_id == "read-failure-write-available":
        observation = record.get("consumer_observation")
        _require(isinstance(observation, dict) and observation.get("write_path_available") is True,
                 "transient-read case requires evidence that writes could still proceed")
        before, after = (observation.get(name) for name in (
            "persisted_high_water_before_fault", "persisted_high_water_after_fault",
        ))
        attempts = observation.get("high_water_write_attempts")
        _require(_positive_int(before) and _positive_int(after)
                 and type(attempts) is int and attempts >= 0,
                 "transient-read case requires high-water values and write-attempt count")
        _require(attempts > 0 or before == after,
                 "without an allocator write attempt the isolated high-water mark must stay unchanged")
        result.update(high_water_write_attempts=attempts, high_water_decreased=after < before)
    return result


def validate_observations(observations: Any, manifest: dict, manifest_sha256: str) -> dict:
    """Reject contradictory records and report missing observations without inventing results."""
    _require(isinstance(observations, dict), "C26 observations must be an object")
    require_non_sensitive(observations)
    milvus = manifest["milvus"]
    _require(milvus["version"] == "v3.0.1" and milvus["source_commit"] == EXPECTED_COMMIT
             and milvus["tso_patch_applied"] is False,
             "C26 requires the pinned, unpatched Milvus version")
    bindings = {
        "schema": "c26-observations/v1",
        "manifest_sha256": manifest_sha256,
        "milvus_image_digest": milvus["image_digest"],
    }
    _require(all(observations.get(field) == value for field, value in bindings.items()),
             "observations do not match the manifest and Milvus image")
    records = observations.get("records")
    _require(isinstance(records, list), "C26 records must be an array")
    case = read_json_safely(CASE_PATH)
    expected = {
        (consumer, scenario["id"]): int(scenario["preexisting_key"])
        for consumer in case["consumers"] for scenario in case["scenarios"]
    }
    results = {}
    cluster_id = manifest["etcd_hbase"]["cluster_id"]
    for record in records:
        _require(isinstance(record, dict), "invalid C26 record")
        consumer, scenario_id = record.get("consumer"), record.get("scenario_id")
        _require(isinstance(consumer, str) and isinstance(scenario_id, str), "invalid C26 scenario identity")
        key = consumer, scenario_id
        _require(key in expected and key not in results, "unknown or repeated C26 scenario identity")
        result = (_validate_first_start(record, cluster_id) if scenario_id == "first-start"
                  else _validate_fault(record, scenario_id, cluster_id, expected[key]))
        results[key] = {"consumer": consumer, "scenario_id": scenario_id, **result}
    return {
        "schema": "c26-observation-review/v1",
        "task": "J66.2",
        "manifest_sha256": manifest_sha256,
        "status": "complete" if results.keys() == expected.keys() else "partial",
        "results": [results[key] for key in expected if key in results],
        "missing": [f"{key[0]}/{key[1]}" for key in expected if key not in results],
        "r08_status": "open",
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path)
    parser.add_argument("--observations", type=Path)
    args = parser.parse_args()
    if not args.manifest and not args.observations:
        print(json.dumps({"task": "J66.2", "status": "blocked", "reason": "missing C26 observations",
                          "r08_status": "open"}))
        return 2
    if not args.manifest or not args.observations:
        parser.error("--manifest and --observations must be supplied together")
    try:
        manifest, digest = load_environment_manifest(args.manifest)
        result = validate_observations(read_json_safely(args.observations), manifest, digest)
    except (M6VerificationError, OSError) as error:
        print(json.dumps({"task": "J66.2", "status": "failed", "reason": str(error)}))
        return 1
    print(json.dumps(result))
    return 0 if result["status"] == "complete" else 2


if __name__ == "__main__":
    raise SystemExit(main())
