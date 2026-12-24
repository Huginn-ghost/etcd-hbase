"""Fail-closed contract checks for J62 session and watcher observations."""

from __future__ import annotations

import asyncio
import copy
import unittest

from scripts.verify.m6.common import M6VerificationError, read_json_safely
from scripts.verify.m6.fault_proxy import FaultMode, FaultProxy
from scripts.verify.m6.j62_session_watch import (
    DEFAULT_CASE,
    _offline_result,
    validate_case,
    validate_compact_recovery,
    validate_failover,
    validate_observation_bundle,
    validate_session_registration,
    validate_watcher_reconciliation,
    fault_proxy_for_watch,
    inject_watch_disconnect,
)


def make_delete_event(revision: int, key: str) -> dict[str, object]:
    return {
        "type": "DELETE",
        "prev_kv_value": '{"ServerID":7,"ServerName":"QueryCoord"}',
        "lease_id": "lease-7",
        "revision": revision,
        "key": key,
    }


def make_delete_events(revision: int) -> list[dict[str, object]]:
    return [
        make_delete_event(revision, "/root/session/MixCoord-7"),
        make_delete_event(revision, "/root/session/QueryCoord"),
        make_delete_event(revision, "/root/session/DataCoord"),
        make_delete_event(revision, "/root/session/RootCoord"),
    ]


def make_session_observation() -> dict[str, object]:
    return {
        "allocated_id": 7,
        "counter_after": 8,
        "registration_attempts": [
            {"attempt_id": "create-a", "round_id": "registration-7", "target_key": "/root/session/MixCoord-7",
             "expected_version": 0, "succeeded": True},
            {"attempt_id": "create-b", "round_id": "registration-7", "target_key": "/root/session/MixCoord-7",
             "expected_version": 0, "succeeded": False},
        ],
        "lease_id": "lease-7",
        "subject_key": {"key": "/root/session/MixCoord-7", "lease_id": "lease-7"},
        "role_keys": [
            {"role": role, "key": f"/root/session/{role}", "lease_id": "lease-7"}
            for role in ("QueryCoord", "DataCoord", "RootCoord")
        ],
        "version_key": {"exists_after_expiry": True, "lease_id": None},
        "keepalive": {"revision_before": 22, "revision_after": 22, "put_events": 0},
        "graceful_delete_events": make_delete_events(23),
        "expiry_delete_events": make_delete_events(24),
        "ttl_expiry_exit": {"observation": "lease_not_found", "process_action": "restart"},
    }


def make_failover_observation() -> dict[str, object]:
    return {
        "old_active_id": "coord-old",
        "standby_id": "coord-new",
        "takeover_observed": True,
        "standby_waited_on_watch": True,
        "old_active_restored": True,
        "old_active_fenced": True,
        "old_active_state_after_restore": "standby",
        "timeline": [
            {"phase": "before-failure", "active_ids": ["coord-old"]},
            {"active_ids": ["coord-new"]},
            {"phase": "after-old-active-restore", "active_ids": ["coord-new"]},
        ],
        "writes": [
            {"phase": "after-takeover", "writer_id": "coord-new"},
            {"phase": "after-old-active-restore", "writer_id": "coord-new"},
        ],
        "business_proof": {"ddl_succeeded": True, "query_succeeded": True},
    }


def make_compact_observation() -> dict[str, object]:
    return {
        "list_revision": 40,
        "list_options": {"serializable": True, "with_prefix": True},
        "watch_start_revision": 41,
        "compact_revision": 43,
        "watch_error_code": "Canceled",
        "watch_error_cause": "ErrCompacted",
        "retriable_watch_error": True,
        "relisted_after_error": True,
        "watch_rebuilt": True,
        "error_chains": [{
            "fault_injected": "compact-after-watch-pause",
            "hbase_cause": "compacted-history",
            "service_category": "COMPACTED",
            "grpc_code": "Canceled",
            "grpc_description": "watch canceled compact_revision=43",
            "client_sentinel": "ErrCompacted",
            "consumer_component": "StreamingResolver",
            "consumer_outcome": "relist-and-rewatch",
        }],
        "authoritative_sessions": ["node-a", "node-b"],
        "resolver_sessions": ["node-a", "node-b"],
        "old_token_rejected": True,
        "token_refreshed": True,
        "healthy_sessions_preserved": True,
    }


def make_watcher_observation() -> dict[str, object]:
    sessions = ["node-a", "node-b"]
    views = {
        name: list(sessions)
        for name in ("ProxyWatcher", "QueryCoord", "DataCoord", "StreamingResolver")
    }
    events = {name: ["session_add", "session_delete", "rewatch"] for name in views}
    disruptions = [
        {
            "name": name,
            "node_offline_during_disruption": True,
            "node_online_during_disruption": True,
            "rewatch_observed": True,
            "watcher_sessions": copy.deepcopy(views),
        }
        for name in (
            "delete-one-etcd-pod", "restart-all-etcd-pods", "list-watch-handoff-race",
        )
    ]
    return {
        "authoritative_sessions": sessions,
        "watcher_sessions": views,
        "watcher_event_coverage": events,
        "disruption_observations": disruptions,
    }


def make_observation_bundle() -> dict[str, object]:
    return {
        "source_commit": "658cbd16899bb715a17d4d6f727531a376678ca6",
        "session_registration": make_session_observation(),
        "failover": make_failover_observation(),
        "compact_recovery": make_compact_observation(),
        "watcher_reconciliation": make_watcher_observation(),
    }


class J62SessionWatchTests(unittest.TestCase):
    def test_case_registry_covers_each_slice_and_watcher(self) -> None:
        case = validate_case(read_json_safely(DEFAULT_CASE))
        self.assertEqual({"J62.1", "J62.2", "J62.3", "J62.4"}, set(case["scenarios"]))
        self.assertTrue(case["not_covered"])

    def test_valid_session_registration_records_atomic_revokes(self) -> None:
        validate_session_registration(make_session_observation())

    def test_session_registration_requires_two_attempts_in_one_round(self) -> None:
        observation = make_session_observation()
        observation["registration_attempts"] = observation["registration_attempts"][:1]
        with self.assertRaisesRegex(M6VerificationError, "at least two competing"):
            validate_session_registration(observation)

        observation = make_session_observation()
        observation["registration_attempts"][1]["round_id"] = "other-round"
        with self.assertRaisesRegex(M6VerificationError, "one competition round"):
            validate_session_registration(observation)

    def test_session_registration_attempts_must_target_the_subject_key(self) -> None:
        for wrong_attempt_indexes in ((1,), (0, 1)):
            observation = make_session_observation()
            for index in wrong_attempt_indexes:
                observation["registration_attempts"][index]["target_key"] = "/root/session/MixCoord-8"
            with self.subTest(wrong_attempt_indexes=wrong_attempt_indexes):
                with self.assertRaisesRegex(M6VerificationError, "must target the registered session key"):
                    validate_session_registration(observation)

    def test_session_registration_requires_exactly_one_racing_winner(self) -> None:
        for outcomes in ([True, True], [False, False]):
            observation = make_session_observation()
            for attempt, succeeded in zip(observation["registration_attempts"], outcomes):
                attempt["succeeded"] = succeeded
            with self.subTest(outcomes=outcomes), self.assertRaisesRegex(M6VerificationError, "exactly one winner"):
                validate_session_registration(observation)

    def test_session_delete_without_prevkv_is_rejected(self) -> None:
        observation = make_session_observation()
        events = make_delete_events(24)
        events[0]["prev_kv_value"] = ""
        observation["expiry_delete_events"] = events
        with self.assertRaisesRegex(M6VerificationError, "PrevKV"):
            validate_session_registration(observation)

    def test_session_expiry_must_preserve_unleased_version_key(self) -> None:
        observation = make_session_observation()
        observation["version_key"] = {"exists_after_expiry": False, "lease_id": None}
        with self.assertRaisesRegex(M6VerificationError, "version key"):
            validate_session_registration(observation)

    def test_session_roles_must_share_lease_and_delete_revision(self) -> None:
        observation = make_session_observation()
        observation["role_keys"][0]["lease_id"] = "other-lease"
        with self.assertRaisesRegex(M6VerificationError, "share one lease"):
            validate_session_registration(observation)
        observation = make_session_observation()
        observation["expiry_delete_events"] = [
            *make_delete_events(24)[:2], *make_delete_events(25)[2:],
        ]
        with self.assertRaisesRegex(M6VerificationError, "atomically"):
            validate_session_registration(observation)

    def test_session_registration_requires_distinct_physical_keys(self) -> None:
        observation = make_session_observation()
        observation["role_keys"][0]["key"] = observation["subject_key"]["key"]
        with self.assertRaisesRegex(M6VerificationError, "physically distinct"):
            validate_session_registration(observation)

        observation = make_session_observation()
        observation["role_keys"][1]["key"] = observation["role_keys"][0]["key"]
        with self.assertRaisesRegex(M6VerificationError, "physically distinct"):
            validate_session_registration(observation)

    def test_keepalive_must_not_create_revision_or_put(self) -> None:
        observation = make_session_observation()
        observation["keepalive"]["revision_after"] += 1
        with self.assertRaisesRegex(M6VerificationError, "business KV revision"):
            validate_session_registration(observation)

    def test_coordinator_failover_rejects_old_active_after_takeover(self) -> None:
        observation = make_failover_observation()
        observation["timeline"].append({"phase": "after-old-active-restore", "active_ids": ["coord-old"]})
        with self.assertRaisesRegex(M6VerificationError, "old active returned"):
            validate_failover(observation)

    def test_coordinator_failover_rejects_old_metadata_writer(self) -> None:
        for phase in ("after-takeover", "after-old-active-restore"):
            observation = make_failover_observation()
            observation["writes"] = [
                {"phase": "after-takeover", "writer_id": "coord-new"},
                {"phase": phase, "writer_id": "coord-old"},
            ]
            with self.subTest(phase=phase), self.assertRaisesRegex(M6VerificationError, "old active wrote"):
                validate_failover(observation)

    def test_coordinator_failover_rejects_unknown_write_phase(self) -> None:
        observation = make_failover_observation()
        observation["writes"].append({"phase": "after-some-future-phase", "writer_id": "coord-new"})
        with self.assertRaisesRegex(M6VerificationError, "phase is unknown"):
            validate_failover(observation)

    def test_expired_session_must_stop_serving(self) -> None:
        observation = make_session_observation()
        observation["ttl_expiry_exit"]["process_action"] = "continue"
        with self.assertRaisesRegex(M6VerificationError, "remained active"):
            validate_session_registration(observation)

    def test_compact_recovery_requires_revision_and_complete_five_layer_chain(self) -> None:
        validate_compact_recovery(make_compact_observation())
        observation = make_compact_observation()
        del observation["compact_revision"]
        with self.assertRaisesRegex(M6VerificationError, "compact revision"):
            validate_compact_recovery(observation)
        observation = make_compact_observation()
        del observation["error_chains"][0]["consumer_outcome"]
        with self.assertRaisesRegex(M6VerificationError, "five-layer"):
            validate_compact_recovery(observation)

    def test_compact_recovery_requires_r_plus_one_relist_and_preserved_sessions(self) -> None:
        observation = make_compact_observation()
        observation["watch_start_revision"] = 40
        with self.assertRaisesRegex(M6VerificationError, r"R\+1"):
            validate_compact_recovery(observation)
        observation = make_compact_observation()
        observation["healthy_sessions_preserved"] = False
        with self.assertRaisesRegex(M6VerificationError, "cleared healthy"):
            validate_compact_recovery(observation)

    def test_watcher_view_difference_of_one_is_rejected(self) -> None:
        observation = make_watcher_observation()
        observation["watcher_sessions"]["ProxyWatcher"].remove("node-b")
        with self.assertRaisesRegex(M6VerificationError, "ghost session or missed"):
            validate_watcher_reconciliation(observation)

    def test_cross_pod_scenarios_require_overlap_events_and_convergence(self) -> None:
        observation = make_watcher_observation()
        observation["disruption_observations"][0]["node_online_during_disruption"] = False
        with self.assertRaisesRegex(M6VerificationError, "node coming online"):
            validate_watcher_reconciliation(observation)
        observation = make_watcher_observation()
        observation["disruption_observations"][1]["watcher_sessions"]["DataCoord"].append("ghost")
        with self.assertRaisesRegex(M6VerificationError, "did not converge"):
            validate_watcher_reconciliation(observation)

    def test_observation_bundle_validates_semantics_without_attesting_provenance(self) -> None:
        validate_observation_bundle(make_observation_bundle())
        observations = make_observation_bundle()
        observations["source_commit"] = "0" * 40
        with self.assertRaisesRegex(M6VerificationError, "pinned Milvus source"):
            validate_observation_bundle(observations)

    def test_offline_preflight_never_claims_runtime_pass(self) -> None:
        result = _offline_result(validate_case(read_json_safely(DEFAULT_CASE)))
        self.assertEqual("offline-unit", result["execution_mode"])
        self.assertEqual("blocked", result["status"])
        self.assertIn("not runtime evidence", result["notes"])

    def test_watch_fault_proxy_is_bounded_and_disconnect_rule_is_restored(self) -> None:
        proxy = fault_proxy_for_watch("127.0.0.1", 2379)
        self.assertIsInstance(proxy, FaultProxy)
        self.assertEqual(FaultMode.RESET_AFTER_BYTES, proxy.rule.mode)

        async def inject_and_check() -> None:
            await inject_watch_disconnect(proxy, 0.001)
            self.assertEqual(FaultMode.PASSTHROUGH, proxy.rule.mode)

        asyncio.run(inject_and_check())


if __name__ == "__main__":
    unittest.main()
