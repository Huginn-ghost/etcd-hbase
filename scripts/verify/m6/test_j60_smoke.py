from __future__ import annotations

import copy
import io
import json
import re
import secrets
import shutil
import tempfile
import time
import unittest
from argparse import Namespace
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

from scripts.verify.m6.common import M6VerificationError, read_json_safely, sha256_bytes
from scripts.verify.m6.j60_smoke import (
    ApplyContext,
    DEFAULT_CASE,
    DEFAULT_MANIFEST,
    DEFAULT_POLICY,
    DEFAULT_VALUES,
    VALUES_SCHEMA,
    _offline_evidence,
    _parse_json_yaml,
    _prepare_apply_context,
    _render_chart_values,
    _release_proxy_uri,
    _verify_all_selected_egress_policies,
    _verify_empty_table_group,
    _verify_live_chart,
    _command_output,
    _verify_owned_resources_absent,
    main,
    run_apply,
    validate_offline_inputs,
)
from scripts.verify.m6.orchestrator import CommandResult
from scripts.verify.m6.schema import validate_evidence

ROOT = Path(__file__).resolve().parents[3]


def fixture_inputs() -> tuple[dict, dict, dict, dict, dict]:
    return (
        read_json_safely(DEFAULT_VALUES),
        read_json_safely(DEFAULT_MANIFEST),
        read_json_safely(DEFAULT_POLICY),
        read_json_safely(DEFAULT_CASE),
        read_json_safely(VALUES_SCHEMA),
    )


class FakeCommandRunner:
    def __init__(self, policy: dict, *, populated: bool = False) -> None:
        self.policy = policy
        self.policies = [policy]
        self.preexisting_policies: list[dict] = []
        self.preexisting_releases: list[dict] = []
        self.policy_applied = False
        self.fail_policy_apply = False
        self.fail_policy_delete = False
        self.topic_prefix: str | None = None
        self.topics = {"unrelated-topic"}
        self.deleted_topics: set[str] = set()
        self.populated = populated
        self.commands: list[list[str]] = []
        self.commit = "a" * 40

    def run(self, command, *, timeout: float) -> CommandResult:
        argv = list(command)
        self.commands.append(argv)
        if argv[:2] == ["git", "rev-parse"]:
            return self._result((self.commit + "\n").encode())
        if argv[:2] == ["git", "status"]:
            return self._result(b"")
        if "--output=json" in argv and "namespace" in argv:
            namespace_name = argv[argv.index("namespace") + 1]
            return self._result(json.dumps({
                "metadata": {"name": namespace_name, "labels": {
                    "etcd-hbase.dev/m6-temporary": "true",
                }},
                "status": {"phase": "Active"},
            }).encode())
        if "--output=json" in argv and any(item.startswith("all,networkpolicy") for item in argv):
            return self._result(b'{"items":[]}')
        if "--output=json" in argv and "deployment" in argv:
            return self._result(b'{"spec":{"replicas":1,"template":{"metadata":{"labels":{"app.kubernetes.io/name":"etcd-hbase-runtime"}}}},"status":{"readyReplicas":1}}')
        if "--output=json" in argv and "secret" in argv:
            secret_name = argv[argv.index("secret") + 1]
            return self._result(json.dumps({"metadata": {"name": secret_name}}).encode())
        if argv[0] == "scripts/dev/m3-admin.sh":
            return self._result(b"bootstrap status=ACTIVE registry_phase=ACTIVE operation_id=smoke\n")
        if argv[0] == "scripts/dev/launch-server.sh":
            return self._result(b'{"initialized":true,"groups":[{"table_group_id":"j60-smoke-isolated-example","enabled":true}]}')
        if argv[0] == "etcdctl":
            payload = {"header": {"cluster_id": 42}}
            if self.populated:
                payload["count"] = 1
            return self._result(json.dumps(payload).encode())
        if "--output=json" in argv and "networkpolicy" in argv:
            return self._result(json.dumps(self.policy).encode())
        if "--output=json" in argv and "networkpolicies" in argv:
            policies = self.policies if self.policy_applied else self.preexisting_policies
            return self._result(json.dumps({"items": policies}).encode())
        if argv[0] == "helm" and "list" in argv:
            return self._result(json.dumps(self.preexisting_releases).encode())
        if "--output=json" in argv and "endpoints" in argv:
            return self._result(b'{"subsets":[{"addresses":[{"ip":"192.0.2.10"}]}]}')
        if argv[0] == "kubectl" and ("apply" in argv or "delete" in argv):
            if "apply" in argv:
                self.policy_applied = True
                if self.fail_policy_apply:
                    return CommandResult(1, b"", b"client timed out after API write")
            else:
                if self.fail_policy_delete:
                    return CommandResult(1, b"", b"delete failed")
                self.policy_applied = False
            return self._result(b"")
        if argv[0] == "kubectl" and "exec" in argv:
            return self._result(b"")
        if argv[:2] == ["helm", "upgrade"]:
            chart = read_json_safely(Path(argv[argv.index("--values") + 1]))
            config = json.loads(chart["extraConfigFiles"]["user.yaml"])
            self.topic_prefix = config["msgChannel"]["chanNamePrefix"]["cluster"]
            self.topics.update({f"{self.topic_prefix}-rootcoord-dml_0", f"{self.topic_prefix}-rootcoord-dml_1"})
            self.topics.add(f"{self.topic_prefix}other-unrelated-topic")
        if argv[0] == "kafka-topics.sh":
            if "--list" in argv:
                return self._result("\n".join(sorted(self.topics)).encode())
            if "--delete" in argv:
                pattern = argv[argv.index("--topic") + 1]
                self.deleted_topics = {topic for topic in self.topics if re.fullmatch(pattern, topic)}
                self.topics -= self.deleted_topics
                return self._result(b"")
            raise AssertionError("smoke runner must not create unrelated stand-in topics")
        if argv[0] == "helm" or "MilvusClient" in " ".join(argv):
            return self._result(b"")
        raise AssertionError(f"unhandled command: {argv}")

    @staticmethod
    def _result(stdout: bytes) -> CommandResult:
        return CommandResult(0, stdout, b"")


class RepositoryTemporaryDirectory:
    """Create test scratch space beneath the repository so security checks do not traverse /var."""

    def __enter__(self) -> str:
        root = Path(__file__).resolve().parents[3] / ".artifacts" / "verify-tmp"
        root.mkdir(parents=True, exist_ok=True)
        self.path = Path(tempfile.mkdtemp(prefix="j60-smoke-", dir=root))
        return str(self.path)

    def __exit__(self, exception_type, exception, traceback) -> None:
        shutil.rmtree(self.path)
        if self.path.exists():
            raise RuntimeError("temporary test directory cleanup failed")


class J60SmokeTests(unittest.TestCase):
    def setUp(self) -> None:
        self.values, self.manifest, self.policy, self.case, self.schema = fixture_inputs()

    def assert_invalid_inputs(self, values=None, manifest=None, policy=None, case=None) -> None:
        with self.assertRaises(M6VerificationError):
            validate_offline_inputs(
                self.values if values is None else values,
                self.manifest if manifest is None else manifest,
                self.policy if policy is None else policy,
                self.case if case is None else case,
                self.schema,
            )

    def test_offline_inputs_accept_only_pinned_external_etcd_kafka_values(self) -> None:
        values, manifest, policy, case = validate_offline_inputs(
            self.values, self.manifest, self.policy, self.case, self.schema,
        )
        self.assertFalse(values["etcd"]["use"]["embed"])
        self.assertEqual("public-temporary-l3", manifest["scope"])
        self.assertEqual("NetworkPolicy", policy["kind"])
        self.assertTrue(case["not_covered"])

    def test_embedded_etcd_is_rejected(self) -> None:
        values = copy.deepcopy(self.values)
        values["etcd"]["use"]["embed"] = True
        self.assert_invalid_inputs(values=values)

    def test_non_kafka_message_queues_are_rejected(self) -> None:
        for queue_type in ("pulsar", "rocksmq", "woodpecker"):
            with self.subTest(queue_type=queue_type):
                values = copy.deepcopy(self.values)
                values["mq"]["type"] = queue_type
                self.assert_invalid_inputs(values=values)

    def test_plaintext_credentials_and_extra_auth_fields_are_rejected(self) -> None:
        values = copy.deepcopy(self.values)
        values["etcd"]["auth"]["password"] = secrets.token_urlsafe(16)
        self.assert_invalid_inputs(values=values)

    def test_json_compatible_yaml_rejects_duplicate_fields(self) -> None:
        with RepositoryTemporaryDirectory() as temporary_directory:
            path = Path(temporary_directory) / "duplicate-values.yaml"
            path.write_text('{"etcd":{},"etcd":{}}', encoding="utf-8")
            with self.assertRaisesRegex(M6VerificationError, "duplicate fields"):
                _parse_json_yaml(path, "values")

    def test_missing_and_latest_image_digests_are_rejected(self) -> None:
        missing = copy.deepcopy(self.values)
        del missing["milvus"]["image"]["digest"]
        self.assert_invalid_inputs(values=missing)
        latest = copy.deepcopy(self.values)
        latest["milvus"]["image"]["digest"] = "v3.0.1:latest"
        self.assert_invalid_inputs(values=latest)

    def test_network_policy_rejects_kafka_egress_port(self) -> None:
        policy = copy.deepcopy(self.policy)
        policy["spec"]["egress"][0]["ports"].append({"protocol": "TCP", "port": 9092})
        self.assert_invalid_inputs(policy=policy)

    def test_network_policy_checks_every_peer_port_pair(self) -> None:
        policy = copy.deepcopy(self.policy)
        first_rule, second_rule, *_ = policy["spec"]["egress"]
        first_rule["to"].extend(second_rule["to"])
        first_rule["ports"].extend(second_rule["ports"])
        self.assert_invalid_inputs(policy=policy)

    def test_chart_values_use_pinned_milvus_kafka_and_tls(self) -> None:
        values = copy.deepcopy(self.values)
        values["etcd"]["endpoints"] = ["https://etcd-hbase.example.invalid:2379"]
        values["etcd"]["auth"]["enabled"] = True
        values["etcd"]["ssl"]["enabled"] = True
        checked, *_ = validate_offline_inputs(values, self.manifest, self.policy, self.case, self.schema)
        chart = _render_chart_values(checked, "smoke", "owned-prefix")
        config = json.loads(chart["extraConfigFiles"]["user.yaml"])

        self.assertFalse(chart["etcd"]["enabled"])
        self.assertEqual(values["etcd"]["endpoints"], chart["externalEtcd"]["endpoints"])
        self.assertEqual(values["kafka"]["address"], chart["externalKafka"]["brokerList"])
        self.assertEqual("kafka", config["mq"]["type"])
        self.assertEqual("owned-prefix", config["msgChannel"]["chanNamePrefix"]["cluster"])
        self.assertEqual(values["metastore"], config["metastore"])
        self.assertEqual(values["etcd"]["requestTimeout"], config["etcd"]["requestTimeout"])
        self.assertTrue(config["etcd"]["ssl"]["enabled"])
        self.assertTrue(config["etcd"]["auth"]["enabled"])
        self.assertIn(values["milvus"]["image"]["digest"], chart["image"]["all"]["tag"])
        for role in values["milvus"]["components"]:
            self.assertEqual(["username", "password"],
                             [entry["valueFrom"]["secretKeyRef"]["key"] for entry in chart[role]["extraEnv"]])
        self.assertNotIn("configSubPath", config["etcd"])
        values["etcd"]["ssl"]["enabled"] = False
        self.assert_invalid_inputs(values=values)

    def test_other_selected_egress_policies_cannot_reopen_kafka(self) -> None:
        runner = FakeCommandRunner(self.policy)
        unsafe = copy.deepcopy(self.policy)
        unsafe["metadata"]["name"] = "other-egress"
        unsafe["spec"]["egress"][0]["ports"].append({"protocol": "TCP", "port": 9092})
        runner.policies.append(unsafe)
        runner.policy_applied = True
        arguments = Namespace(context="temporary-context", etcd_hbase_namespace="temporary-service",
                              kubectl_bin="kubectl")
        with self.assertRaisesRegex(M6VerificationError, "Kafka broker egress"):
            _verify_all_selected_egress_policies(
                runner, arguments, {"app.kubernetes.io/name": "etcd-hbase-runtime"},
                "etcd-hbase-no-kafka-egress", 10**12,
            )

    def test_existing_policy_or_helm_release_is_never_taken_over(self) -> None:
        context = ApplyContext("", 10**12, 10**12, 0.0, "a" * 40, Path("/tmp/evidence"),
                               "existing-release", "topic", "collection")
        arguments = Namespace(context="temporary-context", etcd_hbase_namespace="temporary-service",
                              namespace="temporary-milvus", kubectl_bin="kubectl", helm_bin="helm")
        cases = (
            ([self.policy], []),
            ([], [{"name": "existing-release", "status": "deployed"}]),
        )
        for policies, releases in cases:
            with self.subTest(policies=policies, releases=releases):
                runner = FakeCommandRunner(self.policy)
                runner.preexisting_policies = policies
                runner.preexisting_releases = releases
                with self.assertRaisesRegex(M6VerificationError, "pre-existing"):
                    _verify_owned_resources_absent(
                        runner, arguments, context, "etcd-hbase-no-kafka-egress", 10**12,
                    )
                self.assertFalse(any("apply" in command or "upgrade" in command
                                     for command in runner.commands))

    def test_expired_command_deadline_fails_closed(self) -> None:
        runner = FakeCommandRunner(self.policy)
        with self.assertRaisesRegex(M6VerificationError, "exceeded its deadline"):
            _command_output(runner, ["never-run"], 0.0)
        self.assertEqual([], runner.commands)

    def test_manifest_source_commit_mismatch_fails_before_evidence_setup(self) -> None:
        with RepositoryTemporaryDirectory() as temporary_directory:
            evidence_directory = Path(temporary_directory) / "evidence"
            arguments = Namespace(timeout_seconds=300, evidence_dir=str(evidence_directory), release=None)
            with self.assertRaisesRegex(M6VerificationError, "source identity"):
                _prepare_apply_context(
                    arguments, "", self.manifest, FakeCommandRunner(self.policy), time.monotonic(),
                )
            self.assertFalse(evidence_directory.exists())

    def test_offline_cli_binds_evidence_to_exact_manifest_bytes(self) -> None:
        raw = json.dumps(self.manifest, indent=3).encode() + b"\n"
        output = io.StringIO()
        with RepositoryTemporaryDirectory() as temporary_directory, redirect_stdout(output):
            manifest_path = Path(temporary_directory) / "manifest.json"
            manifest_path.write_bytes(raw)
            self.assertEqual(0, main(["--manifest", str(manifest_path)]))
        self.assertEqual(sha256_bytes(raw), json.loads(output.getvalue())["manifest_sha256"])

    def test_skipped_scenario_is_rejected_as_evidence(self) -> None:
        digest = sha256_bytes(json.dumps(self.manifest).encode())
        evidence = _offline_evidence(self.manifest, digest, self.case)
        evidence["scenarios"][0]["status"] = "skipped"
        with self.assertRaisesRegex(M6VerificationError, "skipped scenarios"):
            validate_evidence(
                evidence, manifest=self.manifest, manifest_sha256=digest,
                required_scenarios=self.case["scenario_ids"],
            )

    def test_old_or_reused_table_group_is_rejected(self) -> None:
        manifest = copy.deepcopy(self.manifest)
        manifest["etcd_hbase"]["table_group_id"] = "legacy-group"
        self.assert_invalid_inputs(manifest=manifest)

    def test_empty_not_covered_list_is_rejected(self) -> None:
        case = copy.deepcopy(self.case)
        case["not_covered"] = []
        self.assert_invalid_inputs(case=case)

    def test_existing_business_keys_block_apply_before_deployment(self) -> None:
        arguments = Namespace(
            etcdctl_bin="etcdctl", etcdctl_ca=None, etcdctl_cert=None, etcdctl_key=None,
            password_env=None,
        )
        runner = FakeCommandRunner(self.policy, populated=True)
        with self.assertRaisesRegex(M6VerificationError, "existing business keys"):
            _verify_empty_table_group(runner, arguments, self.values, 42, 10**12)
        self.assertIn("--from-key", runner.commands[0])
        self.assertIn("--count-only", runner.commands[0])
        self.assertIn("--limit=1", runner.commands[0])
        with self.assertRaisesRegex(M6VerificationError, "unexpected cluster ID"):
            _verify_empty_table_group(runner, arguments, self.values, 43, 10**12)

    def test_live_operations_bind_uri_to_the_owned_proxy_service(self) -> None:
        arguments = Namespace(kubectl_bin="kubectl", context="temporary", namespace="isolated", milvus_uri=None)
        context = Namespace(release="smoke", operation_deadline=time.monotonic() + 5)
        service = {
            "metadata": {"name": "smoke", "namespace": "isolated", "annotations": {
                "meta.helm.sh/release-name": "smoke", "meta.helm.sh/release-namespace": "isolated",
            }},
            "spec": {"selector": {"app.kubernetes.io/instance": "smoke", "component": "proxy"},
                     "clusterIP": "192.0.2.21", "ports": [{"name": "milvus", "protocol": "TCP", "port": 19530}]},
        }
        with patch("scripts.verify.m6.j60_smoke._json_command", return_value=service):
            self.assertEqual("http://smoke.isolated.svc:19530",
                             _release_proxy_uri(FakeCommandRunner(self.policy), arguments, context, "smoke"))
            arguments.milvus_uri = "http://other-service.example.invalid:19530"
            with self.assertRaisesRegex(M6VerificationError, "must target"):
                _release_proxy_uri(FakeCommandRunner(self.policy), arguments, context, "smoke")
            service["metadata"]["annotations"]["meta.helm.sh/release-name"] = "other-release"
            with self.assertRaisesRegex(M6VerificationError, "does not belong"):
                _release_proxy_uri(FakeCommandRunner(self.policy), arguments, context, "smoke")

    def test_live_chart_requires_the_locked_archive(self) -> None:
        with RepositoryTemporaryDirectory() as directory:
            archive = Path(directory) / "chart.tgz"
            chart = b"pinned-test-chart"
            archive.write_bytes(chart)
            with patch("scripts.verify.m6.j60_smoke.SMOKE_CHART_SHA256", sha256_bytes(chart)):
                _verify_live_chart(archive)
                archive.write_bytes(b"wrong-chart")
                with self.assertRaisesRegex(M6VerificationError, "locked Milvus"):
                    _verify_live_chart(archive)

    def test_controlled_runner_completes_smoke_and_writes_valid_bound_evidence(self) -> None:
        self.manifest["source_commit"] = "a" * 40
        self.manifest["worktree_clean"] = True
        self.values["milvus"]["image"]["digest"] = "sha256:" + "a" * 64
        self.manifest["milvus"]["image_digest"] = self.values["milvus"]["image"]["digest"]
        arguments = Namespace(
            timeout_seconds=300, evidence_dir="", auth_registry_config=None, m3_config=None,
            chart="", j55_config="j55.json", bootstrap_input="bootstrap.json",
            bootstrap_operator_config="operator.json", pin_registry="2:16:60000",
            milvus_uri="http://milvus.example.invalid:19530", milvus_token_env=None,
            password_env=None, context="temporary-context", namespace="temporary-milvus",
            etcdctl_bin="etcdctl", etcdctl_ca=None, etcdctl_cert=None, etcdctl_key=None,
            kafka_topics_bin="kafka-topics.sh", kafka_command_config=None,
            kafka_address=self.values["kafka"]["address"], helm_bin="helm", kubectl_bin="kubectl",
            etcd_hbase_deployment="etcd-hbase-runtime", rootcoord_service="milvus-rootcoord",
            etcd_hbase_namespace="temporary-service",
            proxy_service="milvus-proxy", network_policy=str(DEFAULT_POLICY),
            values=str(DEFAULT_VALUES), release=None,
        )
        runner = FakeCommandRunner(self.policy)
        with RepositoryTemporaryDirectory() as temporary_directory:
            chart = Path(temporary_directory) / "chart"
            chart.mkdir()
            evidence_directory = Path(temporary_directory) / "evidence"
            arguments.chart = str(chart)
            arguments.evidence_dir = str(evidence_directory)
            evidence = run_apply(
                arguments, self.values, self.manifest, self.policy, self.case,
                sha256_bytes(json.dumps(self.manifest).encode()), runner, "offline-unit",
            )
            written = read_json_safely(evidence_directory / "evidence-J60.1.json")
        validate_evidence(
            written, manifest=self.manifest, manifest_sha256=sha256_bytes(json.dumps(self.manifest).encode()),
            required_scenarios=["J60.1-smoke"],
        )
        self.assertEqual("offline-unit", evidence["execution_mode"])
        self.assertEqual("passed", evidence["status"])
        self.assertEqual(self.manifest["source_commit"], written["source_commit"])
        self.assertEqual(sha256_bytes(json.dumps(self.manifest).encode()), written["manifest_sha256"])
        self.assertEqual(self.case["not_covered"], written["not_covered"])
        self.assertFalse(evidence["cleanup"]["table_group_isolated"])
        self.assertIn("not an L3 result", written["scenarios"][0]["notes"])
        commands = [" ".join(command) for command in runner.commands]
        self.assertTrue(any("--from-key --count-only --limit=1" in command for command in commands))
        self.assertFalse(any("auth-registry" in command for command in commands))
        self.assertEqual(
            {f"{runner.topic_prefix}-rootcoord-dml_0", f"{runner.topic_prefix}-rootcoord-dml_1"},
            runner.deleted_topics,
        )
        self.assertEqual({"unrelated-topic", f"{runner.topic_prefix}other-unrelated-topic"}, runner.topics)
        uninstall = next(index for index, command in enumerate(commands) if command.startswith("helm uninstall "))
        delete = next(index for index, command in enumerate(commands) if "--delete --if-exists --topic" in command)
        self.assertLess(uninstall, delete)
        self.assertTrue(any("--list" in command for command in commands[delete + 1:]))
        smoke_command = next(command for command in commands if "MilvusClient" in command)
        for operation in ("create_collection", "insert", "flush", "create_index", "load_collection", "search", "drop_collection"):
            self.assertIn(operation, smoke_command)

    def test_policy_apply_failure_still_cleans_up_the_persisted_policy(self) -> None:
        self.manifest["source_commit"] = "a" * 40
        self.manifest["worktree_clean"] = True
        self.values["milvus"]["image"]["digest"] = "sha256:" + "a" * 64
        self.manifest["milvus"]["image_digest"] = self.values["milvus"]["image"]["digest"]
        arguments = Namespace(
            timeout_seconds=300, evidence_dir="", auth_registry_config=None, m3_config=None,
            chart="", j55_config="j55.json", bootstrap_input="bootstrap.json",
            bootstrap_operator_config="operator.json", pin_registry="2:16:60000",
            milvus_uri="http://milvus.example.invalid:19530", milvus_token_env=None,
            password_env=None, context="temporary-context", namespace="temporary-milvus",
            etcdctl_bin="etcdctl", etcdctl_ca=None, etcdctl_cert=None, etcdctl_key=None,
            kafka_topics_bin="kafka-topics.sh", kafka_command_config=None,
            kafka_address=self.values["kafka"]["address"], helm_bin="helm", kubectl_bin="kubectl",
            etcd_hbase_deployment="etcd-hbase-runtime", rootcoord_service="milvus-rootcoord",
            etcd_hbase_namespace="temporary-service",
            proxy_service="milvus-proxy", network_policy=str(DEFAULT_POLICY),
            values=str(DEFAULT_VALUES), release=None,
        )
        for delete_fails in (False, True):
            with self.subTest(delete_fails=delete_fails), RepositoryTemporaryDirectory() as temporary_directory:
                chart = Path(temporary_directory) / "chart"
                chart.mkdir()
                evidence_directory = Path(temporary_directory) / "evidence"
                arguments.chart = str(chart)
                arguments.evidence_dir = str(evidence_directory)
                runner = FakeCommandRunner(self.policy)
                runner.fail_policy_apply = True
                runner.fail_policy_delete = delete_fails
                with self.assertRaisesRegex(M6VerificationError, "command failed"):
                    run_apply(
                        arguments, self.values, self.manifest, self.policy, self.case,
                        sha256_bytes(json.dumps(self.manifest).encode()), runner, "offline-unit",
                    )
                written = read_json_safely(evidence_directory / "evidence-J60.1.json")
                self.assertEqual("failed", written["status"])
                self.assertEqual(not delete_fails, written["cleanup"]["containers_removed"])
                self.assertEqual(delete_fails, runner.policy_applied)
                self.assertEqual(delete_fails, "network-policy" in written["scenarios"][0]["notes"])
                self.assertTrue(any(
                    command[0] == "kubectl" and "delete" in command and "--ignore-not-found=true" in command
                    for command in runner.commands
                ))
                self.assertFalse(any(command[:2] == ["helm", "upgrade"] for command in runner.commands))

    def test_secure_smoke_checks_j51_status_and_rejects_inflight_update(self) -> None:
        self.manifest["etcd_hbase"]["auth_mode"] = "SECURE_PASSWORD_ADAPTER"
        self.manifest["source_commit"] = "a" * 40
        values = copy.deepcopy(self.values)
        values["etcd"]["auth"]["enabled"] = True
        values["milvus"]["image"]["digest"] = "sha256:" + "a" * 64
        self.manifest["milvus"]["image_digest"] = values["milvus"]["image"]["digest"]
        arguments = Namespace(
            timeout_seconds=300, evidence_dir="", auth_registry_config="auth.json", m3_config="m3.json",
            chart="", j55_config="j55.json", bootstrap_input="bootstrap.json",
            bootstrap_operator_config="operator.json", pin_registry="2:16:60000",
            milvus_uri="https://milvus.example.invalid:19530", milvus_token_env=None,
            password_env=None, context="temporary-context", namespace="temporary-milvus",
            etcdctl_bin="etcdctl", etcdctl_ca=None, etcdctl_cert=None, etcdctl_key=None,
            kafka_topics_bin="kafka-topics.sh", kafka_command_config=None,
            kafka_address=values["kafka"]["address"], helm_bin="helm", kubectl_bin="kubectl",
            etcd_hbase_deployment="etcd-hbase-runtime", rootcoord_service="milvus-rootcoord",
            etcd_hbase_namespace="temporary-service",
            proxy_service="milvus-proxy", network_policy=str(DEFAULT_POLICY),
            values=str(DEFAULT_VALUES), release=None,
        )
        with RepositoryTemporaryDirectory() as temporary_directory:
            chart = Path(temporary_directory) / "chart"
            chart.mkdir()
            arguments.chart = str(chart)
            arguments.evidence_dir = str(Path(temporary_directory) / "evidence")
            runner = FakeCommandRunner(self.policy)
            original_run = runner.run

            def fail_auth_status(command, *, timeout: float):
                if command[0] == "scripts/dev/launch-server.sh":
                    runner.commands.append(list(command))
                    return CommandResult(0, b'{"initialized":true,"configuration_update":{},"groups":[]}', b"")
                return original_run(command, timeout=timeout)

            runner.run = fail_auth_status
            with self.assertRaisesRegex(M6VerificationError, "configuration update"):
                run_apply(arguments, values, self.manifest, self.policy, self.case,
                          sha256_bytes(json.dumps(self.manifest).encode()), runner, "offline-unit")
            self.assertTrue(any("auth-registry" in " ".join(command) for command in runner.commands))

    def test_cleanup_failure_is_recorded_and_fails_apply(self) -> None:
        self.manifest["source_commit"] = "a" * 40
        self.manifest["worktree_clean"] = True
        self.values["milvus"]["image"]["digest"] = "sha256:" + "a" * 64
        self.manifest["milvus"]["image_digest"] = self.values["milvus"]["image"]["digest"]
        arguments = Namespace(
            timeout_seconds=300, evidence_dir="", auth_registry_config=None, m3_config=None,
            chart="", j55_config="j55.json", bootstrap_input="bootstrap.json",
            bootstrap_operator_config="operator.json", pin_registry="2:16:60000",
            milvus_uri="http://milvus.example.invalid:19530", milvus_token_env=None,
            password_env=None, context="temporary-context", namespace="temporary-milvus",
            etcdctl_bin="etcdctl", etcdctl_ca=None, etcdctl_cert=None, etcdctl_key=None,
            kafka_topics_bin="kafka-topics.sh", kafka_command_config=None,
            kafka_address=self.values["kafka"]["address"], helm_bin="helm", kubectl_bin="kubectl",
            etcd_hbase_deployment="etcd-hbase-runtime", rootcoord_service="milvus-rootcoord",
            etcd_hbase_namespace="temporary-service", proxy_service="milvus-proxy",
            network_policy=str(DEFAULT_POLICY), values=str(DEFAULT_VALUES), release=None,
        )

        class CleanupFailureRunner(FakeCommandRunner):
            def run(self, command, *, timeout: float):
                argv = list(command)
                if argv[:2] in (["helm", "upgrade"], ["helm", "uninstall"]):
                    self.commands.append(argv)
                    return CommandResult(1, b"", b"injected failure")
                return super().run(command, timeout=timeout)

        with RepositoryTemporaryDirectory() as temporary_directory:
            chart = Path(temporary_directory) / "chart"
            chart.mkdir()
            arguments.chart = str(chart)
            evidence_directory = Path(temporary_directory) / "evidence"
            arguments.evidence_dir = str(evidence_directory)
            runner = CleanupFailureRunner(self.policy)
            with self.assertRaisesRegex(M6VerificationError, "command failed"):
                run_apply(
                    arguments, self.values, self.manifest, self.policy, self.case,
                    sha256_bytes(json.dumps(self.manifest).encode()), runner, "offline-unit",
                )
            written = read_json_safely(evidence_directory / "evidence-J60.1.json")
        self.assertEqual("failed", written["status"])
        self.assertFalse(written["cleanup"]["containers_removed"])
        self.assertTrue(any(command[:2] == ["helm", "uninstall"] for command in runner.commands))


if __name__ == "__main__":
    unittest.main()
