"""Offline contract and fail-closed checks for the J60.2 formal runner."""

from __future__ import annotations

import copy
import io
import json
import tempfile
import time
import unittest
from contextlib import ExitStack, redirect_stderr, redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from scripts.verify.m6 import j60_formal
from scripts.verify.m6.common import M6VerificationError
from scripts.verify.m6.orchestrator import CommandResult

ROOT = Path(__file__).resolve().parents[3]
J60_1_POLICY = {
    "apiVersion": "networking.k8s.io/v1",
    "kind": "NetworkPolicy",
    "metadata": {"name": "etcd-hbase-no-kafka-egress"},
    "spec": {
        "podSelector": {"matchLabels": {"app.kubernetes.io/name": "etcd-hbase-runtime"}},
        "policyTypes": ["Egress"],
        "egress": [
            {
                "to": [{"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "hbase"}}}],
                "ports": [
                    {"protocol": "TCP", "port": 16000},
                    {"protocol": "TCP", "port": 16020},
                    {"protocol": "TCP", "port": 2181},
                ],
            },
            {
                "to": [{
                    "namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "security"}},
                    "podSelector": {"matchLabels": {"app.kubernetes.io/name": "kerberos-kdc"}},
                }],
                "ports": [{"protocol": "TCP", "port": 88}, {"protocol": "UDP", "port": 88}],
            },
            {
                "to": [{
                    "namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "kube-system"}},
                    "podSelector": {"matchLabels": {"k8s-app": "kube-dns"}},
                }],
                "ports": [{"protocol": "UDP", "port": 53}, {"protocol": "TCP", "port": 53}],
            },
            {
                "to": [{"podSelector": {"matchLabels": {"app.kubernetes.io/name": "etcd-hbase-runtime"}}}],
                "ports": [{"protocol": "TCP", "port": 2379}, {"protocol": "TCP", "port": 2380}],
            },
        ],
    },
}


class FixedRunner:
    def __init__(self, returncode: int) -> None:
        self.returncode = returncode
        self.commands = []

    def run(self, command, *, timeout: float) -> CommandResult:
        self.commands.append(list(command))
        return CommandResult(self.returncode, b"", b"")


class FormalContractTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.values = json.loads((ROOT / "deploy/milvus/values-formal-template.yaml").read_text())
        cls.manifest = json.loads((ROOT / "config/examples/m6/formal-manifest.example.json").read_text())
        cls.case = json.loads((ROOT / "testkit/cases/m6/J60.2.json").read_text())

    def validate_contract(self, values=None, manifest=None, policy=None, case=None):
        return j60_formal._validate_values(
            copy.deepcopy(self.values if values is None else values),
            copy.deepcopy(self.manifest if manifest is None else manifest),
            copy.deepcopy(J60_1_POLICY if policy is None else policy),
            copy.deepcopy(self.case if case is None else case),
        )

    def write_test_approval(self, path, manifest):
        provenance = manifest["helper_provenance"]
        record = {field: provenance[field] for field in ("repository", "tag", "digest", "provenance")}
        record.update(id=provenance["approval_id"], approved_by="unit-test-only")
        payload = json.dumps({"schema": "j67-helper-approved-images/v1", "approvals": [record]}).encode()
        path.write_bytes(payload)
        provenance["approval_manifest_sha256"] = j60_formal.sha256_bytes(payload)

    def test_formal_chart_maps_roles_tls_and_probe(self):
        values, manifest, policy, case = self.validate_contract()
        inputs = j60_formal.FormalInputs(values, manifest, case, b"", policy)
        chart = j60_formal._formal_chart_values(inputs, "formal", "isolated-topic")
        runtime = json.loads(chart["extraConfigFiles"]["user.yaml"])
        self.assertFalse(chart["etcd"]["enabled"])
        self.assertEqual("kafka", runtime["mq"]["type"])
        self.assertEqual("isolated-topic", runtime["msgChannel"]["chanNamePrefix"]["cluster"])
        self.assertEqual("/etc/etcd-hbase/tls/client.crt", runtime["etcd"]["ssl"]["tlsCert"])
        for chart_key in ("mixCoordinator", "proxy", "streamingNode", "dataNode", "queryNode"):
            self.assertEqual(1, chart[chart_key]["replicas"])
            self.assertEqual({"username", "password"}, {
                item["valueFrom"]["secretKeyRef"]["key"] for item in chart[chart_key]["extraEnv"]
            })
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary)
            j60_formal._formal_post_renderer(path, inputs, "formal", "kubectl")
            configuration = json.loads((path / "kustomization.yaml").read_text())
            self.assertEqual({f"formal-{name}" for name in j60_formal.REQUIRED_COMPONENTS}, {
                patch["target"]["name"] for patch in configuration["patches"]
            })
            for patch in configuration["patches"]:
                self.assertEqual("wait-for-etcd-hbase-data", json.loads(patch["patch"])[0]["value"][0]["name"])

    def test_existing_topic_prefix_blocks_formal_install(self):
        runner = FixedRunner(0)
        state = SimpleNamespace(topic_prefix="owned-run", release_attempted=False)
        with patch.object(j60_formal, "_list_kafka_topics", return_value=["owned-run-topic"]):
            with self.assertRaisesRegex(M6VerificationError, "already exists"):
                j60_formal._deploy_formal_milvus(
                    SimpleNamespace(), None, runner, state, time.monotonic() + 5, None,
                )
        self.assertFalse(state.release_attempted)
        self.assertEqual([], runner.commands)

    def test_failed_release_uninstall_preserves_kafka_topics(self):
        arguments = SimpleNamespace(helm_bin="helm", context="temporary", milvus_namespace="test")
        runner = FixedRunner(1)
        state = SimpleNamespace(
            release_attempted=True, release="formal", topic_prefix="owned-run",
            total_deadline=time.monotonic() + 5, cleanup_failed=False,
        )
        with patch.object(j60_formal, "_cleanup_kafka_topics") as cleanup:
            j60_formal._cleanup_release(arguments, runner, state)
            cleanup.assert_not_called()
        self.assertTrue(state.cleanup_failed)

    def test_formal_template_and_j60_1_policy_pass_offline_contract(self):
        values, manifest, policy, case = self.validate_contract()

        self.assertEqual(values["etcd_hbase"]["replicaCount"], 3)
        self.assertEqual(manifest["scope"], "public-temporary-l3")
        self.assertEqual(policy["metadata"]["name"], "etcd-hbase-no-kafka-egress")
        self.assertEqual(case["scenario_ids"], list(j60_formal.REQUIRED_SCENARIOS))

    def test_example_preflight_entrypoint(self):
        runner = FixedRunner(0)
        with redirect_stdout(io.StringIO()) as output:
            self.assertEqual(0, j60_formal.main([
                "--values", str(j60_formal.DEFAULT_VALUES),
                "--manifest", str(j60_formal.DEFAULT_MANIFEST),
            ], runner=runner))
        self.assertEqual("offline-unit", json.loads(output.getvalue())["execution_mode"])
        self.assertEqual([], runner.commands)

    def test_example_render_entrypoint_only_templates(self):
        runner = FixedRunner(0)
        with patch.object(j60_formal, "_verify_live_chart"), redirect_stdout(
            io.TextIOWrapper(io.BytesIO(), encoding="utf-8"),
        ):
            self.assertEqual(0, j60_formal.main([
                "--render-chart", "--chart", "/path/to/milvus-5.0.30.tgz",
                "--milvus-namespace", "temporary-milvus",
            ], runner=runner))
        self.assertEqual([["helm", "template"]], [command[:2] for command in runner.commands])

    def test_offline_helper_reference_must_match_manifest(self):
        values = copy.deepcopy(self.values)
        values["milvus"]["initContainers"][0]["image"] = (
            "m6-healthcheck.example.invalid/j67:other@sha256:" + "2" * 64
        )
        with self.assertRaisesRegex(M6VerificationError, "differs from its manifest provenance"):
            self.validate_contract(values=values)

    def test_apply_checks_approval_digest_record_and_image_before_deploy(self):
        with tempfile.TemporaryDirectory() as temporary:
            approval_path = Path(temporary) / "approvals.json"
            values, manifest, policy, case = self.validate_contract()
            self.write_test_approval(approval_path, manifest)
            with patch.object(j60_formal, "HELPER_APPROVALS", approval_path):
                approved = j60_formal._require_approved_helper(
                    j60_formal.FormalInputs(values, manifest, case, b"", policy),
                )
                self.assertEqual(manifest["helper_provenance"]["digest"], approved.digest)
                for field, replacement, message in (
                    ("approval_manifest_sha256", "1" * 64, "digest is stale"),
                    ("approval_id", "other-image", "not in the approved image manifest"),
                    ("tag", "other", "provenance differs from its approved record"),
                ):
                    with self.subTest(field=field):
                        changed = copy.deepcopy(manifest)
                        changed["helper_provenance"][field] = replacement
                        changed_values = copy.deepcopy(values)
                        if field == "tag":
                            changed_values["milvus"]["initContainers"][0]["image"] = (
                                f"m6-healthcheck.example.invalid/j67:{replacement}@{approved.digest}"
                            )
                        target = Path(temporary)
                        (target / "manifest.json").write_text(json.dumps(changed))
                        (target / "values.json").write_text(json.dumps(changed_values))
                        runner = FixedRunner(0)
                        with redirect_stderr(io.StringIO()) as error:
                            self.assertEqual(1, j60_formal.main([
                                "--apply", "--manifest", str(target / "manifest.json"),
                                "--values", str(target / "values.json"),
                            ], runner=runner))
                        self.assertIn(message, error.getvalue())
                        self.assertEqual([], runner.commands)

    def test_live_helper_image_identity_requires_one_approved_pod_digest(self):
        values = copy.deepcopy(self.values)
        manifest = copy.deepcopy(self.manifest)
        policy = copy.deepcopy(J60_1_POLICY)
        case = copy.deepcopy(self.case)
        digest = values["milvus"]["initContainers"][0]["image"].rsplit("@", 1)[1]
        manifest["helper_provenance"]["digest"] = digest
        inputs = j60_formal.FormalInputs(values, manifest, case, b"", policy)
        helper = values["milvus"]["initContainers"][0]["name"]
        pods = {"items": [{
            "metadata": {"labels": {"app.kubernetes.io/instance": "formal"}},
            "status": {"initContainerStatuses": [{
                "name": helper, "imageID": "docker.io/helper/pinned@" + digest,
            }]},
        }]}
        pod = pods["items"][0]
        pod["spec"] = {"initContainers": [{
            "name": helper, "image": values["milvus"]["initContainers"][0]["image"],
            "command": values["milvus"]["initContainers"][0]["command"],
            "env": values["milvus"]["initContainers"][0]["env"],
            "volumeMounts": values["milvus"]["initContainers"][0]["volumeMounts"],
        }]}
        pod["status"]["initContainerStatuses"][0]["state"] = {
            "terminated": {"exitCode": 0},
        }
        pod["spec"]["volumes"] = [
            {"name": values["milvus"]["healthcheckVolume"]["name"],
             "configMap": {
                 "name": values["milvus"]["healthcheckVolume"]["configMapName"],
                 "defaultMode": values["milvus"]["healthcheckVolume"]["defaultMode"],
                 "items": values["milvus"]["healthcheckVolume"]["items"],
             }},
            {"name": values["milvus"]["tlsVolume"]["name"],
             "secret": {
                 "secretName": values["milvus"]["tlsVolume"]["secretName"],
                 "items": values["milvus"]["tlsVolume"]["items"],
             }},
        ]
        with tempfile.TemporaryDirectory() as temporary:
            approval_path = Path(temporary) / "approvals.json"
            self.write_test_approval(approval_path, manifest)
            with patch.object(j60_formal, "HELPER_APPROVALS", approval_path):
                approved = j60_formal._require_approved_helper(inputs)
        with patch.object(j60_formal, "_load_helper_approvals") as load:
            self.assertEqual(
                "docker.io/helper/pinned@" + digest,
                j60_formal._verify_milvus_health_init(pod, inputs, approved),
            )
            pod["status"]["initContainerStatuses"][0]["imageID"] = (
                "docker.io/helper/pinned@sha256:" + "3" * 64
            )
            with self.assertRaisesRegex(M6VerificationError, "did not run the approved"):
                j60_formal._verify_milvus_health_init(pod, inputs, approved)
            load.assert_not_called()

    def test_single_replica_is_rejected_in_values_and_manifest(self):
        values = copy.deepcopy(self.values)
        values["etcd_hbase"]["replicaCount"] = 1
        with self.assertRaises(M6VerificationError):
            self.validate_contract(values=values)

        manifest = copy.deepcopy(self.manifest)
        manifest["etcd_hbase"]["replica_count"] = 1
        with self.assertRaises(M6VerificationError):
            self.validate_contract(manifest=manifest)

    def test_tls_and_dev_no_auth_are_rejected(self):
        values = copy.deepcopy(self.values)
        manifest = copy.deepcopy(self.manifest)
        values["etcd"]["tls"]["enabled"] = False
        manifest["etcd_hbase"]["tls_enabled"] = False
        with self.assertRaises(M6VerificationError):
            self.validate_contract(values=values, manifest=manifest)

        for insecure_mode in ("DEV_NO_AUTH", "DEV_NO_AUTH_SMOKE_ONLY"):
            values = copy.deepcopy(self.values)
            manifest = copy.deepcopy(self.manifest)
            values["etcd_hbase"]["authMode"] = insecure_mode
            manifest["etcd_hbase"]["auth_mode"] = insecure_mode
            with self.subTest(auth_mode=insecure_mode), self.assertRaises(M6VerificationError):
                self.validate_contract(values=values, manifest=manifest)

    def test_j55_and_j51_scenarios_cannot_be_removed(self):
        for required in j60_formal.REQUIRED_SCENARIOS[:2]:
            case = copy.deepcopy(self.case)
            case["scenario_ids"].remove(required)
            with self.subTest(scenario=required), self.assertRaises(M6VerificationError):
                self.validate_contract(case=case)

    def test_apply_cannot_skip_j55_or_j51_inputs(self):
        arguments = j60_formal._parser().parse_args(["--apply"])

        with self.assertRaises(j60_formal.ExternalBlockerError):
            j60_formal._validate_apply_arguments(arguments)

    def test_auth_bootstrap_probe_is_rejected(self):
        values = copy.deepcopy(self.values)
        values["etcd_hbase"]["healthcheck"]["serviceName"] = "auth-bootstrap"
        values["milvus"]["initContainers"][0]["serviceName"] = "auth-bootstrap"
        command = values["milvus"]["initContainers"][0]["command"]
        command[2] = command[2].replace("etcd-hbase-data", "auth-bootstrap")

        with self.assertRaises(M6VerificationError):
            self.validate_contract(values=values)

    def test_kafka_client_dependency_is_rejected_from_inventory_and_pom(self):
        with self.assertRaises(M6VerificationError):
            j60_formal._validate_runtime_inventory(["org.apache.kafka:kafka-clients:3.8.0"])

        with tempfile.TemporaryDirectory() as temporary:
            pom = Path(temporary) / "pom.xml"
            pom.write_text(
                "<project><dependencies><dependency><groupId>org.apache.kafka</groupId>"
                "<artifactId>kafka-clients</artifactId></dependency></dependencies></project>"
            )
            with self.assertRaises(M6VerificationError):
                j60_formal._validate_project_dependencies(Path(temporary))

    def test_kafka_egress_and_unbounded_peers_are_rejected(self):
        policy = copy.deepcopy(J60_1_POLICY)
        policy["spec"]["egress"][0]["ports"][0]["port"] = 9092
        with self.assertRaises(M6VerificationError):
            j60_formal._validate_policy(policy)

        values = copy.deepcopy(self.values)
        values["kafka"]["address"] = "kafka.example.invalid:2181"
        with self.assertRaises(M6VerificationError):
            self.validate_contract(values=values)

    def test_runtime_pods_check_egress_policies_against_all_actual_labels(self):
        values, manifest, policy, case = self.validate_contract()
        inputs = j60_formal.FormalInputs(values, manifest, case, b"", policy)
        required = policy["spec"]["podSelector"]["matchLabels"]
        digest = manifest["etcd_hbase"]["package_or_image_digest"]
        replicas = manifest["etcd_hbase"]["replica_count"]
        deployment = {"spec": {
            "replicas": replicas, "selector": {"matchLabels": required},
            "template": {"metadata": {"labels": required}, "spec": {
                "containers": [{"image": "runtime@" + digest}],
            }},
        }, "status": {"readyReplicas": replicas}}
        pods = {"items": [{
            "metadata": {"name": f"runtime-{replica}", "labels": dict(required)},
            "status": {"containerStatuses": [{"ready": True, "imageID": "runtime@" + digest}]},
        } for replica in range(replicas)]}
        values["networkPolicy"]["etcdHbasePolicyName"] = policy["metadata"]["name"]
        extra = {"metadata": {"name": "extra"}, "spec": {
            "podSelector": {"matchLabels": {**required, "tier": "backend"}},
            "policyTypes": ["Egress"], "egress": [{}],
        }}
        args = SimpleNamespace(context="test", service_namespace="test",
                               kubectl_bin="kubectl", network_policy="policy.yaml")
        with patch.object(j60_formal, "_json_command", side_effect=[
            deployment, pods, {"items": [policy, extra]},
        ]):
            self.assertEqual([f"runtime-{replica}" for replica in range(replicas)],
                j60_formal._verify_deployment_and_pods(args, inputs, FixedRunner(0), time.monotonic() + 5))
        pods["items"][-1]["metadata"]["labels"]["tier"] = "backend"
        with patch.object(j60_formal, "_json_command", side_effect=[
            deployment, pods, {"items": [policy, extra]},
        ]):
            with self.assertRaisesRegex(M6VerificationError, "egress rule"):
                j60_formal._verify_deployment_and_pods(args, inputs, FixedRunner(0), time.monotonic() + 5)

    def test_tcp_egress_probe_rejects_a_reachable_broker(self):
        values, manifest, policy, case = self.validate_contract()
        inputs = j60_formal.FormalInputs(values, manifest, case, b"{}", policy)
        arguments = SimpleNamespace(kubectl_bin="kubectl", context="temporary-context",
                                   service_namespace="etcd-hbase")
        runner = FixedRunner(0)

        with self.assertRaises(M6VerificationError):
            j60_formal._verify_kafka_egress_denied(
                arguments, inputs, runner, "etcd-hbase-0", time.monotonic() + 10,
            )

        self.assertIn("/dev/tcp/", runner.commands[0][runner.commands[0].index("-ec") + 1])

    def test_tcp_egress_probe_only_accepts_expected_denial_statuses(self):
        values, manifest, policy, case = self.validate_contract()
        inputs = j60_formal.FormalInputs(values, manifest, case, b"{}", policy)
        arguments = SimpleNamespace(kubectl_bin="kubectl", context="temporary-context",
                                   service_namespace="etcd-hbase")

        for returncode in (1, 124):
            runner = FixedRunner(returncode)
            j60_formal._verify_kafka_egress_denied(
                arguments, inputs, runner, "etcd-hbase-0", time.monotonic() + 10,
            )

        with self.assertRaises(M6VerificationError):
            j60_formal._verify_kafka_egress_denied(
                arguments, inputs, FixedRunner(2), "etcd-hbase-0", time.monotonic() + 10,
            )

        policy = copy.deepcopy(J60_1_POLICY)
        policy["spec"]["egress"][0]["to"] = [{"ipBlock": {"cidr": "0.0.0.0/0"}}]
        with self.assertRaises(M6VerificationError):
            j60_formal._validate_policy(policy)

    def test_zero_digest_example_cannot_reach_apply(self):
        values, manifest, policy, case = self.validate_contract()
        inputs = j60_formal.FormalInputs(values, manifest, case, b"{}", policy)

        with self.assertRaises(M6VerificationError):
            j60_formal._reject_placeholder_digests(inputs)

    def test_example_apply_is_blocked_before_any_command(self):
        runner = FixedRunner(0)
        with redirect_stderr(io.StringIO()) as error:
            self.assertEqual(2, j60_formal.main(["--apply"], runner=runner))
        self.assertIn("J67 helper approval manifest is empty", error.getvalue())
        self.assertEqual([], runner.commands)

    def test_predeployment_failure_preserves_error_and_writes_evidence(self):
        for error_type, status in (
            (M6VerificationError, "failed"), (j60_formal.ExternalBlockerError, "blocked"),
        ):
            with self.subTest(status=status), tempfile.TemporaryDirectory() as temporary, ExitStack() as stack:
                root = Path(temporary).resolve()
                values, manifest, policy, case = self.validate_contract()
                approval_path = root / "approvals.json"
                self.write_test_approval(approval_path, manifest)
                inputs = j60_formal.FormalInputs(values, manifest, case, b"{}", policy)
                arguments = SimpleNamespace(
                    service_namespace=values["etcd_hbase"]["namespace"], milvus_namespace="milvus",
                    chart="unused", timeout_seconds=60, evidence_dir=str(root / "evidence"), release="formal",
                )
                runner = FixedRunner(0)
                failure = error_type("J55 failed before Milvus deployment")
                for name in (
                    "_validate_apply_arguments", "_reject_placeholder_digests", "_verify_live_chart",
                    "_verify_j59_release", "_verify_namespaces", "_verify_data_service",
                    "_verify_secret_exists", "_verify_healthcheck_configmap",
                ):
                    stack.enter_context(patch.object(j60_formal, name))
                stack.enter_context(patch.object(j60_formal, "HELPER_APPROVALS", approval_path))
                stack.enter_context(patch.object(
                    j60_formal, "_safe_source_identity", return_value=manifest["source_commit"],
                ))
                stack.enter_context(patch.object(j60_formal, "_verify_j55_and_isolation", side_effect=failure))
                deploy = stack.enter_context(patch.object(j60_formal, "_deploy_formal_milvus"))
                load = stack.enter_context(patch.object(
                    j60_formal, "_load_helper_approvals", wraps=j60_formal._load_helper_approvals,
                ))
                with self.assertRaises(error_type) as raised:
                    j60_formal.run_apply(arguments, inputs, runner)
                self.assertIs(failure, raised.exception)
                load.assert_called_once_with(approval_path)
                deploy.assert_not_called()
                self.assertEqual([], runner.commands)
                report = json.loads((root / "evidence" / "evidence-J60.2.json").read_text())
                self.assertEqual(status, report["status"])
                self.assertEqual(j60_formal.REQUIRED_SCENARIOS[0], report["scenarios"][0]["id"])
                self.assertEqual("failed", report["scenarios"][0]["status"])
                self.assertTrue(all(item["status"] == "not-covered" for item in report["scenarios"][1:]))
                self.assertEqual({
                    "containers_removed": True, "temp_secrets_removed": True, "table_group_isolated": False,
                }, report["cleanup"])
                self.assertNotIn("helper_provenance", report)

    def test_success_evidence_requires_an_observed_helper_image(self):
        values, manifest, policy, case = self.validate_contract()
        inputs = j60_formal.FormalInputs(values, manifest, case, b"{}", policy)
        provenance = manifest["helper_provenance"]
        approved = j60_formal.ApprovedHelper(
            provenance["approval_id"], provenance["approval_manifest_sha256"], provenance["digest"],
        )
        scenarios = []
        for scenario_id in j60_formal.REQUIRED_SCENARIOS:
            j60_formal._run_scenario(scenarios, scenario_id, lambda: None)
        with self.assertRaisesRegex(M6VerificationError, "no observed J67 helper image"):
            j60_formal._live_evidence(inputs, scenarios, manifest["source_commit"], False, True, None, approved, None)
        image_id = "docker.io/helper/pinned@" + approved.digest
        report = j60_formal._live_evidence(
            inputs, scenarios, manifest["source_commit"], False, True, None, approved, image_id,
        )
        self.assertEqual("passed", report["status"])
        self.assertEqual({
            "approval_id": approved.approval_id, "approval_manifest_sha256": approved.approval_manifest_sha256,
            "digest": approved.digest, "observed_image_id": image_id,
        }, report["helper_provenance"])


if __name__ == "__main__":
    unittest.main()
