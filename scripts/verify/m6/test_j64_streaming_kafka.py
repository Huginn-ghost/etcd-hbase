from __future__ import annotations

import hashlib
import time
import tempfile
import unittest
from argparse import Namespace
from pathlib import Path

from scripts.verify.m6.common import M6VerificationError, read_json_safely
from scripts.verify.m6.orchestrator import CommandResult
from scripts.verify.m6.j64_streaming_kafka import (
    DEFAULT_CASE,
    DEFAULT_MANIFEST,
    DEFAULT_POLICY,
    POM_PATHS,
    PRODUCTION_MODULES,
    _offline_evidence,
    check_network_policy,
    check_pom_dependencies,
    check_runtime_manifest,
    inspect_runtime_replicas,
    validate_cross_fault_recovery,
    validate_metadata_order,
    validate_reassignment_fencing,
    validate_replay_recovery,
    validate_runtime_snapshot,
    validate_live_recovery_observations,
)

ROOT = Path(__file__).resolve().parents[3]


class RuntimeSnapshotCommandRunner:
    def __init__(self, *, environment: bytes = b"JAVA_HOME=/usr/lib/jvm\0", config_match: bool = False) -> None:
        self.environment = environment
        self.config_match = config_match

    def run(self, command, *, timeout: float) -> CommandResult:
        arguments = list(command)
        if "namespace" in arguments and "get" in arguments:
            return self._result(b'{"metadata":{"name":"runtime-test","labels":{"etcd-hbase.dev/m6-temporary":"true"}},"status":{"phase":"Active"}}')
        if "deployment" in arguments and "get" in arguments:
            return self._result(b'{"metadata":{"name":"runtime"},"spec":{"replicas":1,"selector":{"matchLabels":{"app.kubernetes.io/name":"etcd-hbase-runtime"}}},"status":{"readyReplicas":1}}')
        if "pods" in arguments and "get" in arguments:
            return self._result(b'{"items":[{"metadata":{"name":"runtime-0"},"spec":{"containers":[{"name":"server"}]},"status":{"phase":"Running","containerStatuses":[{"name":"server","ready":true}]}}]}')
        if "exec" not in arguments:
            raise AssertionError(f"unhandled command: {arguments}")
        if "getent" in arguments:
            return self._result(b"192.0.2.25 STREAM broker\n")
        if "grep" in arguments:
            return self._result(b"", returncode=0 if self.config_match else 1)
        if "ss" in arguments:
            return self._result(b"ESTAB 0 0 192.0.2.10:2379 192.0.2.20:54000\n")
        if "sh" in arguments and "-c" in arguments:
            script = arguments[arguments.index("-c") + 1]
            if "/proc/1/environ" in script:
                return self._result(self.environment)
            if "find " in script:
                return self._result(b"/etc/etcd-hbase/server.json\0")
        raise AssertionError(f"unhandled command: {arguments}")

    @staticmethod
    def _result(stdout: bytes, *, returncode: int = 0) -> CommandResult:
        return CommandResult(returncode, stdout, b"")


def runtime_manifest() -> dict:
    return {
        "project_modules": sorted(PRODUCTION_MODULES),
        "classpath_order": [
            {"file": f"{module}-1.0.jar", "sha256": "0" * 64} for module in PRODUCTION_MODULES
        ] + [{"file": "protobuf-java-4.0.jar", "sha256": "1" * 64}],
    }


def metadata_events() -> list[dict]:
    return [
        {"kind": "submetadata", "key": "M/streamingcoord-meta/segment/1", "mod_revision": 41},
        {"kind": "submetadata", "key": "M/streamingnode-meta/wal/p1/vchannel/1", "mod_revision": 43},
        {
            "kind": "salvage_checkpoint", "key": "M/streamingnode-meta/wal/p1/salvage",
            "mod_revision": 44, "references": [{"key": "M/streamingcoord-meta/segment/1", "mod_revision": 41}],
        },
        {
            "kind": "consume_checkpoint", "key": "M/streamingnode-meta/wal/p1/consume",
            "mod_revision": 46,
            "references": [{"key": "M/streamingnode-meta/wal/p1/vchannel/1", "mod_revision": 43}],
        },
        {"kind": "submetadata", "key": "M/streamingnode-meta/wal/p2/vchannel/1", "mod_revision": 47},
        {
            "kind": "salvage_checkpoint", "key": "M/streamingnode-meta/wal/p2/salvage",
            "mod_revision": 48, "references": [{"key": "M/streamingnode-meta/wal/p2/vchannel/1", "mod_revision": 47}],
        },
        {
            "kind": "consume_checkpoint", "key": "M/streamingnode-meta/wal/p2/consume",
            "mod_revision": 50, "references": [{"key": "M/streamingnode-meta/wal/p2/vchannel/1", "mod_revision": 47}],
        },
    ]


def replay_observation() -> dict:
    return {
        "acknowledged_primary_keys": ["row-1", "row-2", "row-3"],
        "query_primary_key_counts": {"row-1": 1, "row-2": 1, "row-3": 1},
        "checkpoint_before": {"p1": 40, "p2": 50},
        "checkpoint_after": {"p1": 47, "p2": 56},
    }


def policy_fixture() -> dict:
    return {
        "apiVersion": "networking.k8s.io/v1",
        "kind": "NetworkPolicy",
        "metadata": {"name": "etcd-hbase-no-kafka-egress"},
        "spec": {
            "podSelector": {"matchLabels": {"app.kubernetes.io/name": "etcd-hbase-runtime"}},
            "policyTypes": ["Egress"],
            "egress": [{"ports": [{"protocol": "TCP", "port": 2379}]}],
        },
    }


def recovery_observations(manifest: dict, manifest_bytes: bytes, case: dict) -> dict:
    metadata = metadata_events()
    replay = replay_observation()
    scenario_ids = case["streaming_scenario_ids"]
    return {
        "schema": case["live_observation_schema"],
        "run_id": "j64-public-l3-example-01",
        "execution_mode": "live-l3",
        "driver_mode": "real-l3",
        "mocked": False,
        "source_commit": manifest["source_commit"],
        "manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
        "scenarios": {
            scenario_ids[0]: {"metadata_events": metadata},
            scenario_ids[1]: {
                "component": "StreamingNode", "signal": "SIGKILL",
                "kafka_replay_completed": True, "flush_load_query_completed": True,
                "metadata_events": metadata, "replay": replay,
            },
            scenario_ids[2]: {
                "streamingcoord_restarted": True, "pchannel_reallocated": True,
                "reassignment": {
                    "previous_assignment": {"owner": "node-a", "fence": 7, "mod_revision": 80},
                    "current_assignment": {"owner": "node-b", "fence": 8, "mod_revision": 82},
                    "stale_write_succeeded": False,
                    "stored_assignment": {"owner": "node-b", "fence": 8, "mod_revision": 82},
                },
            },
            scenario_ids[3]: {
                "fault": "owner-pod-delete", "business_writes_resumed": True,
                "metadata_events": metadata, "replay": replay,
            },
        },
    }


class J64StreamingKafkaTests(unittest.TestCase):
    def test_metadata_events_require_children_before_salvage_and_consume_checkpoints(self) -> None:
        result = validate_metadata_order(metadata_events())
        self.assertEqual(4, len(result))

    def test_checkpoint_before_referenced_child_metadata_is_rejected(self) -> None:
        events = metadata_events()
        checkpoint = events.pop(2)
        events.insert(0, checkpoint)
        with self.assertRaisesRegex(M6VerificationError, "precedes or references stale"):
            validate_metadata_order(events)

    def test_checkpoint_revision_older_than_submetadata_is_rejected(self) -> None:
        events = metadata_events()
        events[2]["mod_revision"] = 40
        with self.assertRaisesRegex(M6VerificationError, "older than referenced"):
            validate_metadata_order(events)

    def test_acknowledged_writes_survive_replay_exactly_once(self) -> None:
        advances = validate_replay_recovery(replay_observation())
        self.assertEqual({"p1": 7, "p2": 6}, advances)

    def test_missing_confirmed_primary_key_after_replay_is_rejected(self) -> None:
        observation = replay_observation()
        del observation["query_primary_key_counts"]["row-2"]
        with self.assertRaisesRegex(M6VerificationError, "missing, duplicated"):
            validate_replay_recovery(observation)

    def test_duplicate_replay_does_not_damage_primary_key_visibility(self) -> None:
        observation = replay_observation()
        observation["query_primary_key_counts"]["row-2"] = 2
        with self.assertRaisesRegex(M6VerificationError, "missing, duplicated"):
            validate_replay_recovery(observation)

    def test_streamingcoord_reassignment_fences_stale_owner(self) -> None:
        observation = {
            "previous_assignment": {"owner": "node-a", "fence": 7, "mod_revision": 80},
            "current_assignment": {"owner": "node-b", "fence": 8, "mod_revision": 82},
            "stale_write_succeeded": False,
            "stored_assignment": {"owner": "node-b", "fence": 8, "mod_revision": 82},
        }
        self.assertTrue(validate_reassignment_fencing(observation)["owner_changed"])
        observation["stale_write_succeeded"] = True
        with self.assertRaisesRegex(M6VerificationError, "was not fenced"):
            validate_reassignment_fencing(observation)

    def test_cross_fault_recovery_reuses_order_and_replay_invariants(self) -> None:
        observation = {
            "fault": "write-timeout-unknown-result",
            "business_writes_resumed": True,
            "metadata_events": metadata_events(),
            "replay": replay_observation(),
        }
        self.assertEqual("write-timeout-unknown-result", validate_cross_fault_recovery(observation)["fault"])
        observation["business_writes_resumed"] = False
        with self.assertRaisesRegex(M6VerificationError, "did not resume"):
            validate_cross_fault_recovery(observation)

    def test_all_production_poms_and_networkpolicy_are_kafka_free(self) -> None:
        self.assertEqual(8, len(POM_PATHS))
        check_pom_dependencies()
        check_network_policy(read_json_safely(DEFAULT_POLICY))

    def test_pom_kafka_client_dependency_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory(dir=ROOT) as directory:
            pom = Path(directory) / "pom.xml"
            pom.write_text(
                "<project><dependencies><dependency><groupId>org.apache.kafka</groupId>"
                "<artifactId>kafka-clients</artifactId></dependency></dependencies></project>",
                encoding="utf-8",
            )
            with self.assertRaisesRegex(M6VerificationError, "POM declares a Kafka"):
                check_pom_dependencies((pom,))

    def test_runtime_manifest_kafka_clients_dependency_is_rejected(self) -> None:
        manifest = runtime_manifest()
        manifest["classpath_order"].append({"file": "kafka-clients-3.8.0.jar", "sha256": "2" * 64})
        with self.assertRaisesRegex(M6VerificationError, "contains a Kafka client"):
            check_runtime_manifest(manifest)

    def test_incomplete_runtime_manifest_is_rejected(self) -> None:
        manifest = runtime_manifest()
        manifest["project_modules"].remove("server")
        with self.assertRaisesRegex(M6VerificationError, "all production modules"):
            check_runtime_manifest(manifest)

    def test_networkpolicy_kafka_port_and_unbounded_egress_are_rejected(self) -> None:
        policy = policy_fixture()
        policy["spec"]["egress"][0]["ports"].append({"protocol": "TCP", "port": 9092})
        with self.assertRaisesRegex(M6VerificationError, "Kafka broker port"):
            check_network_policy(policy)
        policy = policy_fixture()
        policy["spec"]["egress"][0].pop("ports")
        with self.assertRaisesRegex(M6VerificationError, "unbounded egress"):
            check_network_policy(policy)

    def test_networkpolicy_endport_ranges_are_checked_for_kafka_overlap(self) -> None:
        policy = policy_fixture()
        policy["spec"]["egress"][0]["ports"] = [
            {"protocol": "TCP", "port": 9000, "endPort": 10000},
        ]
        with self.assertRaisesRegex(M6VerificationError, "Kafka broker port"):
            check_network_policy(policy)

        policy["spec"]["egress"][0]["ports"] = [
            {"protocol": "TCP", "port": 9300, "endPort": 9400},
        ]
        check_network_policy(policy)

        policy["spec"]["egress"][0]["ports"] = [
            {"protocol": "TCP", "port": 9400, "endPort": 9300},
        ]
        with self.assertRaisesRegex(M6VerificationError, "port range is invalid"):
            check_network_policy(policy)

    def test_runtime_process_snapshot_rejects_kafka_environment_config_and_connections(self) -> None:
        baseline = ({"JAVA_HOME": "/usr/lib/jvm"}, [{"logging": {"level": "INFO"}}], [])
        self.assertEqual(1, validate_runtime_snapshot(*baseline)["environment_entries"])
        cases = (
            ({"KAFKA_BROKERS": "broker.invalid:19092"}, baseline[1], [], []),
            (baseline[0], [{"kafka": {"bootstrap": "broker.invalid:19092"}}], [], []),
            (baseline[0], baseline[1], ["192.0.2.10:9092"], []),
            (baseline[0], baseline[1], ["192.0.2.10:19092"], ["broker.invalid:19092", "192.0.2.10:19092"]),
        )
        self.assertEqual(1, validate_runtime_snapshot(
            *baseline[:2], ["192.0.2.11:19092"], ["192.0.2.10:19092"],
        )["established_connections"])
        for snapshot in cases:
            with self.subTest(snapshot=snapshot):
                with self.assertRaises(M6VerificationError):
                    validate_runtime_snapshot(*snapshot)

    def test_live_runtime_probe_checks_every_ready_temporary_replica(self) -> None:
        arguments = Namespace(
            context="public-temporary", etcd_hbase_namespace="runtime-test",
            etcd_hbase_deployment="runtime", container="server",
            config_directory="/etc/etcd-hbase", kafka_endpoint=["broker.invalid:9092"],
            kubectl_bin="kubectl", timeout_seconds=900,
        )
        metrics = inspect_runtime_replicas(
            RuntimeSnapshotCommandRunner(), arguments, deadline=time.monotonic() + 30,
        )
        self.assertEqual(1, metrics["replicas_inspected"])
        self.assertEqual(1, metrics["config_documents"])

    def test_live_runtime_probe_accepts_resolved_duplicate_ip_endpoints(self) -> None:
        for endpoints in (
            ["192.0.2.25:19092"],
            ["broker-a.invalid:19092", "broker-b.invalid:19092"],
        ):
            arguments = Namespace(
                context="public-temporary", etcd_hbase_namespace="runtime-test",
                etcd_hbase_deployment="runtime", container="server",
                config_directory="/etc/etcd-hbase", kafka_endpoint=endpoints,
                kubectl_bin="kubectl", timeout_seconds=900,
            )
            metrics = inspect_runtime_replicas(
                RuntimeSnapshotCommandRunner(), arguments, deadline=time.monotonic() + 30,
            )
            self.assertEqual(1, metrics["replicas_inspected"])

    def test_live_runtime_probe_rejects_kafka_environment_before_writing_evidence(self) -> None:
        arguments = Namespace(
            context="public-temporary", etcd_hbase_namespace="runtime-test",
            etcd_hbase_deployment="runtime", container="server",
            config_directory="/etc/etcd-hbase", kafka_endpoint=["broker.invalid:9092"],
            kubectl_bin="kubectl", timeout_seconds=900,
        )
        runner = RuntimeSnapshotCommandRunner(environment=b"KAFKA_BROKER=broker.invalid:9092\0")
        with self.assertRaisesRegex(M6VerificationError, "contains a Kafka"):
            inspect_runtime_replicas(runner, arguments, deadline=time.monotonic() + 30)

    def test_live_runtime_probe_rejects_kafka_endpoint_in_json_configuration(self) -> None:
        arguments = Namespace(
            context="public-temporary", etcd_hbase_namespace="runtime-test",
            etcd_hbase_deployment="runtime", container="server",
            config_directory="/etc/etcd-hbase", kafka_endpoint=["broker.invalid:9092"],
            kubectl_bin="kubectl", timeout_seconds=900,
        )
        runner = RuntimeSnapshotCommandRunner(config_match=True)
        with self.assertRaisesRegex(M6VerificationError, "configuration contains a Kafka endpoint"):
            inspect_runtime_replicas(runner, arguments, deadline=time.monotonic() + 30)

    def test_l3_observations_bind_source_manifest_and_all_recovery_scenarios(self) -> None:
        manifest_path = DEFAULT_MANIFEST
        manifest = read_json_safely(manifest_path)
        manifest_bytes = manifest_path.read_bytes()
        case = read_json_safely(DEFAULT_CASE)
        results = validate_live_recovery_observations(
            recovery_observations(manifest, manifest_bytes, case), manifest, manifest_bytes, case,
        )
        self.assertEqual(set(case["streaming_scenario_ids"]), set(results))

    def test_l3_observations_reject_mocked_results_and_wrong_manifest(self) -> None:
        manifest_path = DEFAULT_MANIFEST
        manifest = read_json_safely(manifest_path)
        manifest_bytes = manifest_path.read_bytes()
        case = read_json_safely(DEFAULT_CASE)
        observation = recovery_observations(manifest, manifest_bytes, case)
        observation["mocked"] = True
        with self.assertRaisesRegex(M6VerificationError, "mocked"):
            validate_live_recovery_observations(observation, manifest, manifest_bytes, case)
        observation = recovery_observations(manifest, manifest_bytes, case)
        observation["manifest_sha256"] = "f" * 64
        with self.assertRaisesRegex(M6VerificationError, "different environment manifest"):
            validate_live_recovery_observations(observation, manifest, manifest_bytes, case)

    def test_offline_evidence_never_claims_l3_recovery(self) -> None:
        manifest_path = DEFAULT_MANIFEST
        manifest = read_json_safely(manifest_path)
        manifest_bytes = manifest_path.read_bytes()
        case = read_json_safely(DEFAULT_CASE)
        evidence = _offline_evidence(manifest, manifest_bytes, case)
        self.assertEqual("offline-unit", evidence["execution_mode"])
        self.assertEqual("partial", evidence["status"])
        self.assertTrue(all(
            item["status"] == "not-covered" for item in evidence["scenarios"]
            if item["id"] in case["live_scenario_ids"]
        ))


if __name__ == "__main__":
    unittest.main()
