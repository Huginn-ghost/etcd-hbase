"""Offline contract checks for Milvus v3.0.1 session and watcher behavior.

The checks consume observations captured by a real L3 run. The default command
only validates the case registry and reports that runtime behavior is unverified.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.verify.m6.audit_client import ERROR_CHAIN_FIELDS, validate_error_chain
from scripts.verify.m6.common import M6VerificationError, read_json_safely, require_non_sensitive
from scripts.verify.m6.fault_proxy import FaultMode, FaultProxy, FaultRule

DEFAULT_CASE = ROOT / "testkit/cases/m6/J62.json"
EXPECTED_WATCHERS = frozenset({
    "ProxyWatcher", "QueryCoord", "DataCoord", "StreamingResolver",
})
EXPECTED_DISRUPTIONS = frozenset({
    "delete-one-etcd-pod", "restart-all-etcd-pods", "list-watch-handoff-race",
})
EXPECTED_LEGACY_ROLES = frozenset({"QueryCoord", "DataCoord", "RootCoord"})
EXPECTED_COORDINATOR_WRITE_PHASES = frozenset({"after-takeover", "after-old-active-restore"})


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise M6VerificationError(message)


def _mapping(value: Any, label: str) -> Mapping[str, Any]:
    _require(isinstance(value, Mapping), f"{label} must be an object")
    return value


def _positive_integer(value: Any, label: str) -> int:
    _require(type(value) is int and value > 0, f"{label} must be a positive integer")
    return value


def _string_set(values: Any, label: str) -> set[str]:
    _require(isinstance(values, list), f"{label} must be an array")
    _require(all(isinstance(value, str) and value for value in values),
             f"{label} entries must be non-empty strings")
    _require(len(values) == len(set(values)), f"{label} entries must be unique")
    return set(values)


def _expect_equal(actual: Any, expected: Any, message: str) -> None:
    _require(actual == expected, message)


def _expect_true(actual: Any, message: str) -> None:
    _require(type(actual) is bool and actual, message)


def validate_case(case: Any) -> dict[str, Any]:
    checked = _mapping(case, "J62 case")
    require_non_sensitive(checked)
    _expect_equal(checked.get("schema"), "m6-testkit-case/v1", "case schema is invalid")
    _expect_equal(checked.get("task"), "J62", "case task is invalid")
    scenarios = _mapping(checked.get("scenarios"), "scenarios")
    _expect_equal(set(scenarios), {"J62.1", "J62.2", "J62.3", "J62.4"},
                  "case must declare all J62 slices")
    scenario_ids = _string_set(checked.get("scenario_ids"), "scenario ids")
    declared_ids = set()
    for name, scenario in scenarios.items():
        definition = _mapping(scenario, f"{name} scenario")
        _require(isinstance(definition.get("id"), str), f"{name} scenario id is missing")
        declared_ids.add(definition["id"])
        assertions = definition.get("assertions")
        _require(isinstance(assertions, list) and assertions and
                 all(isinstance(assertion, str) and assertion for assertion in assertions),
                 f"{name} assertions are missing")
    _expect_equal(scenario_ids, declared_ids, "scenario id registry does not match definitions")
    _expect_equal(checked.get("milvus"), {
        "version": "v3.0.1", "source_commit": "658cbd16899bb715a17d4d6f727531a376678ca6",
    }, "case must pin the audited Milvus source")
    _expect_equal(checked.get("etcd_client_version"), "v3.5.23",
                  "case must pin the etcd client version")
    watcher_names = _string_set(checked.get("watchers"), "watchers")
    _expect_equal(watcher_names, set(EXPECTED_WATCHERS), "watcher coverage is incomplete")
    disruptions = _string_set(checked.get("disruptions"), "disruptions")
    _expect_equal(disruptions, set(EXPECTED_DISRUPTIONS), "disruption coverage is incomplete")
    legacy_roles = _string_set(checked.get("coordinator_legacy_roles"), "legacy roles")
    _expect_equal(legacy_roles, set(EXPECTED_LEGACY_ROLES), "legacy coordinator roles are incomplete")
    not_covered = checked.get("not_covered")
    _require(isinstance(not_covered, list) and not_covered and
             all(isinstance(item, str) and item for item in not_covered),
             "case must declare its runtime limits")
    return dict(checked)


def validate_session_registration(observation: Any) -> None:
    """Check atomic registration, lease bindings, keepalive, and session loss facts."""
    item = _mapping(observation, "session registration")
    lease_id, key_names, registration_key = _validate_shared_lease_keys(item)
    _validate_session_id_allocation(item, registration_key)
    _validate_version_and_keepalive(item)
    _validate_session_revokes(item, lease_id, key_names)
    _validate_ttl_exit(item)


def _validate_session_id_allocation(item: Mapping[str, Any], registration_key: str) -> None:
    allocated_id = _positive_integer(item.get("allocated_id"), "allocated_id")
    counter_after = _positive_integer(item.get("counter_after"), "counter_after")
    _expect_equal(counter_after, allocated_id + 1, "session id counter did not advance once")
    attempts = item.get("registration_attempts")
    _require(isinstance(attempts, list) and len(attempts) >= 2,
             "VERSION=0 registration requires at least two competing attempts")
    attempt_ids: set[str] = set()
    rounds: set[str] = set()
    targets: set[str] = set()
    successes: list[bool] = []
    for attempt in attempts:
        entry = _mapping(attempt, "registration attempt")
        attempt_id = entry.get("attempt_id")
        round_id = entry.get("round_id")
        target_key = entry.get("target_key")
        _require(isinstance(attempt_id, str) and attempt_id, "registration attempt id is missing")
        _require(isinstance(round_id, str) and round_id, "registration competition round is missing")
        _require(isinstance(target_key, str) and target_key, "registration target key is missing")
        _require(type(entry.get("expected_version")) is int and entry["expected_version"] == 0,
                 "registration attempts must compare VERSION=0")
        _require(type(entry.get("succeeded")) is bool, "registration outcomes must be booleans")
        attempt_ids.add(attempt_id)
        rounds.add(round_id)
        targets.add(target_key)
        successes.append(entry["succeeded"])
    _expect_equal(len(attempt_ids), len(attempts), "registration attempt ids must be unique")
    _expect_equal(len(rounds), 1, "registration attempts must belong to one competition round")
    _expect_equal(targets, {registration_key},
                  "registration attempts must target the registered session key")
    _expect_equal(sum(successes), 1, "VERSION=0 conflict must have exactly one winner")


def _validate_shared_lease_keys(item: Mapping[str, Any]) -> tuple[str, set[str], str]:
    lease_id = item.get("lease_id")
    _require(isinstance(lease_id, str) and lease_id, "session lease id is missing")
    subject_key = _mapping(item.get("subject_key"), "subject key")
    _expect_equal(subject_key.get("lease_id"), lease_id, "subject key does not share the session lease")
    _require(isinstance(subject_key.get("key"), str) and subject_key["key"],
             "subject session key is missing")
    role_keys = item.get("role_keys")
    _require(isinstance(role_keys, list) and role_keys, "role keys are missing")
    roles = set()
    key_names = {subject_key["key"]}
    for role_key in role_keys:
        entry = _mapping(role_key, "role key")
        role = entry.get("role")
        _require(isinstance(role, str) and role, "role key name is missing")
        roles.add(role)
        key_name = entry.get("key")
        _require(isinstance(key_name, str) and key_name, "role key path is missing")
        key_names.add(key_name)
        _expect_equal(entry.get("lease_id"), lease_id, "role keys do not share one lease")
    _expect_equal(len(roles), len(role_keys), "coordinator role keys must be unique")
    _expect_equal(roles, set(EXPECTED_LEGACY_ROLES), "coordinator registration lacks legacy role keys")
    _expect_equal(len(key_names), 1 + len(role_keys),
                  "subject and coordinator role keys must be physically distinct")
    return lease_id, key_names, subject_key["key"]


def _validate_version_and_keepalive(item: Mapping[str, Any]) -> None:
    version_key = _mapping(item.get("version_key"), "version key")
    _expect_true(version_key.get("exists_after_expiry"), "expiry removed the version key")
    _expect_equal(version_key.get("lease_id"), None, "version key must not have a lease")
    keepalive = _mapping(item.get("keepalive"), "keepalive observation")
    revision_before = _positive_integer(keepalive.get("revision_before"), "keepalive revision")
    revision_after = _positive_integer(keepalive.get("revision_after"), "keepalive revision")
    _expect_equal(revision_after, revision_before, "keepalive advanced the business KV revision")
    _expect_equal(keepalive.get("put_events"), 0, "keepalive produced a business PUT event")


def _validate_session_revokes(item: Mapping[str, Any], lease_id: str, key_names: set[str]) -> None:
    graceful_events = item.get("graceful_delete_events")
    _check_delete_events(graceful_events, lease_id, key_names, "graceful revoke")
    expiry_events = item.get("expiry_delete_events")
    _check_delete_events(expiry_events, lease_id, key_names, "lease expiry")


def _validate_ttl_exit(item: Mapping[str, Any]) -> None:
    ttl_exit = _mapping(item.get("ttl_expiry_exit"), "TTL expiry exit")
    observation_type = ttl_exit.get("observation")
    _require(isinstance(observation_type, str) and
             observation_type in {"ttl_non_positive", "lease_not_found"},
             "session loss was not observed through TTL")
    process_action = ttl_exit.get("process_action")
    _require(isinstance(process_action, str) and process_action in {"restart", "shutdown"},
             "expired session process remained active")


def _check_delete_events(events: Any, lease_id: str, expected_keys: set[str], source: str) -> None:
    _require(isinstance(events, list) and events, f"{source} delete events are missing")
    revisions = set()
    actual_keys = set()
    for event in events:
        entry = _mapping(event, "expiry delete event")
        _expect_equal(entry.get("type"), "DELETE", "lease expiry must emit DELETE")
        previous = entry.get("prev_kv_value")
        _require(isinstance(previous, str) and previous, f"{source} DELETE event is missing PrevKV.Value")
        _expect_equal(entry.get("lease_id"), lease_id, f"{source} deleted a key from another lease")
        key_name = entry.get("key")
        _require(isinstance(key_name, str) and key_name, f"{source} DELETE event has no key")
        actual_keys.add(key_name)
        revisions.add(_positive_integer(entry.get("revision"), "delete revision"))
    _expect_equal(actual_keys, expected_keys, f"{source} did not delete exactly the registered session keys")
    _expect_equal(len(actual_keys), len(events), f"{source} emitted duplicate session delete events")
    _expect_equal(len(revisions), 1, f"{source} role keys were not deleted atomically")


def validate_failover(observation: Any) -> None:
    item = _mapping(observation, "failover observation")
    active_id = item.get("old_active_id")
    _require(isinstance(active_id, str) and active_id, "old active id is missing")
    _expect_true(item.get("takeover_observed"), "standby did not observe and complete takeover")
    _expect_true(item.get("standby_waited_on_watch"), "standby did not wait on the active-key Watch")
    _expect_true(item.get("old_active_restored"), "old active was not restored for fencing validation")
    _expect_true(item.get("old_active_fenced"), "restored old active was not fenced")
    old_active_state = item.get("old_active_state_after_restore")
    _require(isinstance(old_active_state, str) and old_active_state in {"standby", "restarted"},
             "restored old active did not demote or restart")
    standby_id = item.get("standby_id")
    _require(isinstance(standby_id, str) and standby_id and standby_id != active_id,
             "standby coordinator id is missing")
    new_active_id = _validate_failover_timeline(item.get("timeline"), active_id, standby_id)
    _validate_coordinator_writes(item.get("writes"), new_active_id)
    _validate_business_proof(item.get("business_proof"))


def _validate_failover_timeline(timeline: Any, active_id: str, standby_id: str) -> str:
    _require(isinstance(timeline, list) and len(timeline) >= 2, "failover timeline is incomplete")
    old_active_seen = False
    takeover_seen = False
    restoration_seen = False
    new_active_id = None
    for point in timeline:
        entry = _mapping(point, "failover timeline point")
        active = _string_set(entry.get("active_ids"), "active ids")
        _expect_equal(len(active), 1, "there must be exactly one active coordinator")
        if active == {active_id}:
            _require(not takeover_seen, "old active returned as active after takeover")
            old_active_seen = True
            continue
        _require(active_id not in active, "old active returned as active after takeover")
        current_active = next(iter(active))
        _require(new_active_id in (None, current_active), "multiple standby instances became active")
        new_active_id = current_active
        takeover_seen = True
        if entry.get("phase") == "after-old-active-restore":
            _expect_equal(current_active, standby_id, "restored old active displaced the standby")
            restoration_seen = True
    _require(old_active_seen and new_active_id, "timeline does not show an old-to-new active transition")
    _expect_true(restoration_seen, "timeline omits the restored old active observation")
    return new_active_id


def _validate_coordinator_writes(writes: Any, active_id: str) -> None:
    _require(isinstance(writes, list) and writes, "coordinator writes are missing")
    observed_phases: set[str] = set()
    for write in writes:
        entry = _mapping(write, "coordinator write")
        phase = entry.get("phase")
        _require(isinstance(phase, str) and phase in EXPECTED_COORDINATOR_WRITE_PHASES,
                 "coordinator write phase is unknown")
        observed_phases.add(phase)
        _expect_equal(entry.get("writer_id"), active_id,
                      "old active wrote coordinator metadata after takeover")
    _expect_equal(observed_phases, set(EXPECTED_COORDINATOR_WRITE_PHASES),
                  "coordinator writes must cover takeover and old-active restoration")


def _validate_business_proof(value: Any) -> None:
    proof = _mapping(value, "business proof")
    _expect_true(proof.get("ddl_succeeded"), "takeover DDL proof is missing")
    _expect_true(proof.get("query_succeeded"), "takeover query proof is missing")


def validate_compact_recovery(observation: Any) -> None:
    item = _mapping(observation, "compact recovery observation")
    list_options = _mapping(item.get("list_options"), "resolver list options")
    _expect_true(list_options.get("serializable"), "resolver initial list must be Serializable")
    _expect_true(list_options.get("with_prefix"), "resolver initial list must cover the session prefix")
    list_revision = _positive_integer(item.get("list_revision"), "list revision")
    _expect_equal(item.get("watch_start_revision"), list_revision + 1,
                  "resolver watch must start at list revision R+1")
    compact_revision = _positive_integer(item.get("compact_revision"), "compact revision")
    _require(compact_revision > list_revision, "compact revision must advance past the initial list")
    _expect_equal(item.get("watch_error_code"), "Canceled", "compacted Watch code must be Canceled")
    _expect_equal(item.get("watch_error_cause"), "ErrCompacted", "compacted Watch cause is missing")
    _expect_true(item.get("retriable_watch_error"),
                 "Milvus did not recognize the compacted Watch as retriable")
    _expect_true(item.get("relisted_after_error"), "resolver did not relist after compaction")
    _expect_true(item.get("watch_rebuilt"), "resolver did not establish a replacement Watch")

    chains = item.get("error_chains")
    _require(isinstance(chains, list) and chains, "compact recovery is missing its five-layer error chain")
    for chain in chains:
        validated = validate_error_chain(chain)
        _require(set(validated) == set(ERROR_CHAIN_FIELDS), "compact error chain is incomplete")
        _expect_equal(validated["grpc_code"], "Canceled", "compact error chain gRPC code is invalid")
        _expect_equal(validated["client_sentinel"], "ErrCompacted",
                      "compact error chain sentinel is invalid")
        _require(f"compact_revision={compact_revision}" in validated["grpc_description"],
                 "compact error chain omits compact_revision")

    authoritative = _string_set(item.get("authoritative_sessions"), "authoritative sessions")
    _expect_equal(_string_set(item.get("resolver_sessions"), "resolver sessions"), authoritative,
                  "resolver session view differs from authoritative M/session")
    _expect_true(item.get("old_token_rejected"), "old client token was not rejected")
    _expect_true(item.get("token_refreshed"), "client token was not refreshed")
    _expect_true(item.get("healthy_sessions_preserved"),
                 "resolver cleared healthy sessions during token refresh")


def validate_watcher_reconciliation(observation: Any) -> None:
    item = _mapping(observation, "watcher reconciliation")
    authoritative = _string_set(item.get("authoritative_sessions"), "authoritative sessions")
    watcher_views = _mapping(item.get("watcher_sessions"), "watcher sessions")
    _expect_equal(set(watcher_views), set(EXPECTED_WATCHERS), "watcher view coverage is incomplete")
    for watcher, sessions in watcher_views.items():
        _expect_equal(_string_set(sessions, f"{watcher} sessions"), authoritative,
                      f"{watcher} has a ghost session or missed an online session")
    _validate_watcher_event_coverage(item.get("watcher_event_coverage"))

    disruptions = item.get("disruption_observations")
    _require(isinstance(disruptions, list), "disruption observations are missing")
    seen = set()
    for disruption in disruptions:
        entry = _mapping(disruption, "disruption observation")
        name = entry.get("name")
        _require(isinstance(name, str) and name in EXPECTED_DISRUPTIONS, "unknown etcd disruption")
        _require(name not in seen, "duplicate etcd disruption observation")
        seen.add(name)
        _expect_true(entry.get("node_offline_during_disruption"),
                     "disruption did not overlap a node going offline")
        _expect_true(entry.get("node_online_during_disruption"),
                     "disruption did not overlap a node coming online")
        _expect_true(entry.get("rewatch_observed"), "cross-Pod rewatch was not observed")
        _validate_disruption_views(entry, authoritative)
    _expect_equal(seen, set(EXPECTED_DISRUPTIONS), "all cross-Pod disruptions must be observed")


def _validate_watcher_event_coverage(value: Any) -> None:
    coverage = _mapping(value, "watcher event coverage")
    _expect_equal(set(coverage), set(EXPECTED_WATCHERS), "watcher event coverage is incomplete")
    for watcher, events in coverage.items():
        event_names = _string_set(events, f"{watcher} events")
        _expect_equal(event_names, {"session_add", "session_delete", "rewatch"},
                      f"{watcher} event coverage is incomplete")


def _validate_disruption_views(entry: Mapping[str, Any], authoritative: set[str]) -> None:
    views = _mapping(entry.get("watcher_sessions"), "disruption watcher sessions")
    _expect_equal(set(views), set(EXPECTED_WATCHERS), "disruption watcher coverage is incomplete")
    for watcher, sessions in views.items():
        _expect_equal(_string_set(sessions, f"{watcher} disruption sessions"), authoritative,
                      f"{watcher} view did not converge after disruption")


def validate_observation_bundle(observations: Any) -> dict[str, Any]:
    """Validate recorded facts; this function does not attest runtime provenance."""
    checked = _mapping(observations, "J62 observations")
    require_non_sensitive(checked)
    _expect_equal(checked.get("source_commit"), "658cbd16899bb715a17d4d6f727531a376678ca6",
                  "observations are not bound to the pinned Milvus source")
    for field, validator in (
        ("session_registration", validate_session_registration),
        ("failover", validate_failover),
        ("compact_recovery", validate_compact_recovery),
        ("watcher_reconciliation", validate_watcher_reconciliation),
    ):
        validator(checked.get(field))
    return dict(checked)


def fault_proxy_for_watch(upstream_host: str, upstream_port: int) -> FaultProxy:
    """Create the M6.0 proxy with a bounded reset for a watch-reconnect run."""
    return FaultProxy(
        upstream_host,
        upstream_port,
        rule=FaultRule(FaultMode.RESET_AFTER_BYTES, 1),
    )


async def inject_watch_disconnect(proxy: FaultProxy, reconnect_window_seconds: float) -> None:
    """Apply a bounded drop window to subsequent Watch connections and always restore."""
    if not isinstance(proxy, FaultProxy):
        raise M6VerificationError("watch fault proxy is invalid")
    if (isinstance(reconnect_window_seconds, bool) or
            not isinstance(reconnect_window_seconds, (int, float)) or
            not math.isfinite(reconnect_window_seconds) or
            not 0 < reconnect_window_seconds <= 300):
        raise M6VerificationError("reconnect window must be within five minutes")
    proxy.set_rule(FaultRule(FaultMode.DROP_IMMEDIATELY))
    try:
        await asyncio.sleep(reconnect_window_seconds)
    finally:
        proxy.set_rule(FaultRule(FaultMode.PASSTHROUGH))


def _offline_result(case: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "schema": "m6-preflight/v1",
        "task": "J62",
        "execution_mode": "offline-unit",
        "status": "blocked",
        "case_scenarios": case["scenarios"],
        "not_covered": list(case["not_covered"]),
        "notes": "Offline preflight is not runtime evidence and cannot establish session/watch pass.",
    }


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", type=Path, default=DEFAULT_CASE)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    arguments = _parser().parse_args(argv)
    try:
        case = validate_case(read_json_safely(arguments.case))
    except (M6VerificationError, OSError) as error:
        print(json.dumps({"status": "failed", "error": str(error)}, ensure_ascii=False))
        return 1
    print(json.dumps(_offline_result(case), ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
