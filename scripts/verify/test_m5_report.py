#!/usr/bin/env python3
"""Regression tests for fail-closed M5 task and test evidence validation."""

from __future__ import annotations

import importlib.util
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch
from unittest import mock
import xml.etree.ElementTree as ET
from test_j56_isolation import J56IsolationTest


SCRIPT = Path(__file__).with_name("m5-report.py")
SPEC = importlib.util.spec_from_file_location("m5_report", SCRIPT)
assert SPEC is not None and SPEC.loader is not None
m5_report = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(m5_report)


class M5ReportTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.repo = Path(self.temporary.name)
        self.registry = self.repo / "testkit/cases/m5"
        self.registry.mkdir(parents=True)
        source = Path(__file__).parents[2] / "testkit/cases/m5/J50.json"
        self.task = json.loads(source.read_text(encoding="utf-8"))
        (self.registry / "J50.json").write_text(
            json.dumps(self.task, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        self._write_profile("hbase", "**/HBaseAuthControlIT.java")
        self._write_profile("server", "**/M5AuthProcessIT.java",
                            "**/M5AuthenticateGatewayProcessIT.java",
                            "**/DeploymentBindingLifecycleIT.java")
        self._write_test_sources()

    def _write_test_sources(self) -> None:
        source_groups: dict[tuple[str, str], set[str]] = {}
        for test in self.task["tests"]:
            key = (test["module"], test["class"])
            source_groups.setdefault(key, set()).update(test["methods"])
        for (module, class_name), methods in source_groups.items():
            path = self.repo / module / "src/test/java" / Path(*class_name.split(".")).with_suffix(".java")
            path.parent.mkdir(parents=True, exist_ok=True)
            declarations = "\n".join(f"  void {method}() {{}}" for method in sorted(methods))
            path.write_text(f"class TestSource {{\n{declarations}\n}}\n", encoding="utf-8")

    def _write_profile(self, module: str, *includes: str, profile_id: str = "m5-j50-public") -> None:
        include_xml = "\n".join(f"<include>{include}</include>" for include in includes)
        profile = f"""<project xmlns="http://maven.apache.org/POM/4.0.0">
  <modelVersion>4.0.0</modelVersion>
  <profiles><profile><id>{profile_id}</id><build><plugins><plugin>
    <artifactId>maven-failsafe-plugin</artifactId><configuration>
      <skipITs>false</skipITs><includes>{include_xml}</includes>
      {"<reuseForks>false</reuseForks>" if module == "server" else ""}
    </configuration>
  </plugin></plugins></build></profile></profiles>
</project>
"""
        path = self.repo / module / "pom.xml"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(profile, encoding="utf-8")

    def _write_reports(self, overrides: dict[str, tuple[int, int, int, int]] | None = None) -> None:
        overrides = overrides or {}
        for test in self.task["tests"]:
            module = test["module"]
            kind = test["kind"]
            class_name = test["class"]
            tests, failures, errors, skipped = overrides.get(
                class_name, (len(test["methods"]), 0, 0, 0))
            root = ET.Element("testsuite", {
                "name": class_name,
                "tests": str(tests),
                "failures": str(failures),
                "errors": str(errors),
                "skipped": str(skipped),
            })
            methods = test["methods"][:tests]
            methods += [f"extra{i}" for i in range(max(0, tests - len(methods)))]
            cases = [ET.SubElement(root, "testcase", {"classname": class_name, "name": method})
                     for method in methods]
            offset = 0
            for tag, count in (("failure", failures), ("error", errors), ("skipped", skipped)):
                for case in cases[offset:offset + count]:
                    ET.SubElement(case, tag)
                offset += count
            path = self.repo / module / "target" / f"{kind}-reports" / f"TEST-{class_name}.xml"
            path.parent.mkdir(parents=True, exist_ok=True)
            ET.ElementTree(root).write(path, encoding="utf-8", xml_declaration=True)

    def _write_run(self, artifact: Path, maven_exit_code: int = 0, task_id: str = "J50") -> None:
        artifact.mkdir(parents=True)
        run = {
            "schema": m5_report.RUN_SCHEMA,
            "task": task_id,
            "scope": "public",
            "status": "running",
            "commands": [{"name": "maven-verify", "exit_code": maven_exit_code}],
            "reports": [],
        }
        (artifact / "run.json").write_text(
            json.dumps(run, ensure_ascii=False), encoding="utf-8")

    def _assert_required_test_method_rejected(
            self, original: dict, path: Path, repo: Path, class_name: str, method: str) -> None:
        task = json.loads(json.dumps(original))
        suite = next(test for test in task["tests"] if test["class"] == class_name)
        if len(suite["methods"]) == 1:
            task["tests"].remove(suite)
        else:
            suite["methods"].remove(method)
        with self.assertRaisesRegex(m5_report.ReportError, "required test methods are missing"):
            m5_report._validate_task(task, path, repo)

    def _assert_maven_profile_rejects(
            self, repo: Path, module: str, pom: Path, changed_pom: str,
            check: str, error_pattern: str | None = None) -> None:
        pom.write_text(changed_pom, encoding="utf-8")
        with self.subTest(module=module, check=check):
            if error_pattern is None:
                with self.assertRaises(m5_report.ReportError):
                    m5_report._validate_maven_profile(repo, module, "m5-j55-public")
            else:
                with self.assertRaisesRegex(m5_report.ReportError, error_pattern):
                    m5_report._validate_maven_profile(repo, module, "m5-j55-public")

    def _assert_j55_module_profile_rejects_invalid_setup(
            self, module: str, required_include: str) -> None:
        source_root = Path(__file__).parents[2]
        original = (source_root / module / "pom.xml").read_text(encoding="utf-8")
        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory)
            pom = repo / module / "pom.xml"
            pom.parent.mkdir(parents=True)
            pom.write_text(original, encoding="utf-8")
            m5_report._validate_maven_profile(repo, module, "m5-j55-public")

            missing_suite = original.replace(required_include, "**/MissingIT.java")
            self._assert_maven_profile_rejects(
                repo, module, pom, missing_suite, "required suite omission")
            if module == "admin":
                shared_fork = original.replace("<reuseForks>false</reuseForks>",
                                               "<reuseForks>true</reuseForks>")
                self._assert_maven_profile_rejects(
                    repo, module, pom, shared_fork, "shared secure MiniCluster fork",
                    "isolate secure MiniCluster")

    def test_j52_cannot_omit_a_real_backend_adapter_or_completion_scenario(self) -> None:
        repo = Path(__file__).parents[2]
        path = repo / "testkit/cases/m5/J52.json"
        original = json.loads(path.read_text(encoding="utf-8"))
        for field in ("backend_adapters", "scenarios"):
            for omitted in original[field]:
                task = json.loads(json.dumps(original))
                task[field].remove(omitted)
                with self.subTest(field=field, missing=omitted):
                    with self.assertRaises(m5_report.ReportError):
                        m5_report._validate_task(task, path, repo)


    def test_j53_cannot_omit_page_budget_or_adapter_recovery_coverage(self) -> None:
        repo = Path(__file__).parents[2]
        path = repo / "testkit/cases/m5/J53.json"
        original = json.loads(path.read_text(encoding="utf-8"))
        m5_report._validate_task(original, path, repo)

        for field in ("backend_adapters", "layouts", "scenarios"):
            for omitted in original[field]:
                task = json.loads(json.dumps(original))
                task[field].remove(omitted)
                with self.subTest(field=field, missing=omitted):
                    with self.assertRaises(m5_report.ReportError):
                        m5_report._validate_task(task, path, repo)

        for (_module, _kind, class_name), methods in m5_report.J53_REQUIRED_TESTS.items():
            for method in methods:
                task = json.loads(json.dumps(original))
                suite = next(test for test in task["tests"]
                             if test["class"] == class_name)
                if len(suite["methods"]) == 1:
                    task["tests"].remove(suite)
                else:
                    suite["methods"].remove(method)
                with self.subTest(class_name=class_name, missing=method):
                    with self.assertRaisesRegex(m5_report.ReportError,
                                                "required test methods are missing"):
                        m5_report._validate_task(task, path, repo)


    def test_j54_cannot_omit_any_required_test_or_scenario(self) -> None:
        repo = Path(__file__).parents[2]
        path = repo / "testkit/cases/m5/J54.json"
        original = json.loads(path.read_text(encoding="utf-8"))
        m5_report._validate_task(original, path, repo)
        _, failsafe_selector = m5_report._maven_selectors(m5_report._validate_registry()["J54"])
        self.assertIn(
            "DynamicOwnerForwardingIT#oldReplicaForwardsWriteToExpandedOwnerUsingPublishedPodIdentity",
            failsafe_selector.split(","))
        for scenario in original["scenarios"]:
            task = json.loads(json.dumps(original))
            task["scenarios"].remove(scenario)
            with self.subTest(scenario=scenario), self.assertRaises(m5_report.ReportError):
                m5_report._validate_task(task, path, repo)
        for (_module, _kind, class_name), methods in m5_report.J54_REQUIRED_TESTS.items():
            for method in methods:
                task = json.loads(json.dumps(original))
                suite = next(test for test in task["tests"] if test["class"] == class_name)
                if len(suite["methods"]) == 1:
                    task["tests"].remove(suite)
                else:
                    suite["methods"].remove(method)
                with self.subTest(class_name=class_name, method=method):
                    with self.assertRaises(m5_report.ReportError):
                        m5_report._validate_task(task, path, repo)

    def test_j54_profiles_reject_skipped_or_omitted_integration_suites(self) -> None:
        original_repo = Path(__file__).parents[2]
        for module, include in (("hbase", "J54MemberDirectoryStoreIT"),
                                ("hbase", "HBaseMaintenanceAlarmStoreIT"),
                                ("server", "J54MemberListAuthorizationIT"),
                                ("server", "J54MemberDirectorySyncIT"),
                                ("server", "J54MemberDirectoryRevocationIT"),
                                ("server", "DynamicOwnerForwardingIT"),
                                ("server", "DeploymentBindingLifecycleIT"),
                                ("server", "M5MaintenanceAlarmSourceIT"),
                                ("server", "M5MaintenanceAlarmGetIT"),
                                ("server", "M3MaintenanceNoOwnerStatusIT")):
            with self.subTest(module=module, include=include), tempfile.TemporaryDirectory() as directory:
                repo = Path(directory)
                pom = repo / module / "pom.xml"
                pom.parent.mkdir(parents=True)
                original = (original_repo / module / "pom.xml").read_text(encoding="utf-8")
                pom.write_text(original.replace(f"**/{include}.java", "**/MissingIT.java"), encoding="utf-8")
                with self.assertRaises(m5_report.ReportError):
                    m5_report._validate_maven_profile(repo, module, "m5-j54-public")
                pom.write_text(original.replace("<skipITs>false</skipITs>",
                                                "<skipITs>true</skipITs>"), encoding="utf-8")
                with self.assertRaises(m5_report.ReportError):
                    m5_report._validate_maven_profile(repo, module, "m5-j54-public")

    def test_j53_profile_cannot_skip_or_omit_the_real_adapter_integration_suite(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory)
            pom = repo / "hbase/pom.xml"
            pom.parent.mkdir(parents=True)
            original = (Path(__file__).parents[2] / "hbase/pom.xml").read_text(encoding="utf-8")
            pom.write_text(original, encoding="utf-8")
            m5_report._validate_maven_profile(repo, "hbase", "m5-j53-public")
            for invalid in (
                    original.replace("<skipITs>false</skipITs>", "<skipITs>true</skipITs>"),
                    original.replace("**/HBaseLeaseExpiryCandidateGcIT.java", "**/MissingIT.java")):
                with self.subTest(profile=invalid):
                    pom.write_text(invalid, encoding="utf-8")
                    with self.assertRaises(m5_report.ReportError):
                        m5_report._validate_maven_profile(repo, "hbase", "m5-j53-public")

    def test_j55_cannot_omit_a_bootstrap_format_or_backfill_failure_scenario(self) -> None:
        repo = Path(__file__).parents[2]
        path = repo / "testkit/cases/m5/J55.json"
        original = json.loads(path.read_text(encoding="utf-8"))
        m5_report._validate_task(original, path, repo)
        backfill_suite = (
            "server", "failsafe", "io.etcdhbase.server.commit.EventBackfillPublicationIT")
        self.assertIn("rejectsMissingEventPageWithoutAdvancingBackfillOnBothLayouts",
                      m5_report.J55_REQUIRED_TESTS[backfill_suite])

        for field in ("backend_adapters", "layouts", "scenarios"):
            task = json.loads(json.dumps(original))
            task[field].pop()
            with self.subTest(field=field):
                with self.assertRaises(m5_report.ReportError):
                    m5_report._validate_task(task, path, repo)

        for (_module, _kind, class_name), methods in m5_report.J55_REQUIRED_TESTS.items():
            for method in methods:
                with self.subTest(class_name=class_name, missing=method):
                    self._assert_required_test_method_rejected(
                        original, path, repo, class_name, method)

    def test_j55_profiles_cannot_skip_or_omit_a_bootstrap_or_runtime_suite(self) -> None:
        cases = (
            ("admin", "**/BootstrapRegistryIT.java"),
            ("hbase", "**/J44EventIndexControlStoreIT.java"),
            ("server", "**/M3TableGroupRuntimeIT.java"),
        )
        for module, required_include in cases:
            self._assert_j55_module_profile_rejects_invalid_setup(module, required_include)

    def test_j55_rejects_full_process_restart_claim(self) -> None:
        repo = Path(__file__).parents[2]
        path = repo / "testkit/cases/m5/J55.json"
        task = json.loads(path.read_text(encoding="utf-8"))
        task["scenarios"].remove("partial-metadata-j50-auth-control-and-provider-reopen")
        task["scenarios"].append("partial-metadata-j50-auth-control-and-full-process-restart")

        with self.assertRaisesRegex(m5_report.ReportError, "scenarios are incomplete"):
            m5_report._validate_task(task, path, repo)

    def test_j55_run_records_unverified_restart_and_acceptance(self) -> None:
        source = Path(__file__).parents[2] / "testkit/cases/m5/J55.json"
        task = json.loads(source.read_text(encoding="utf-8"))
        (self.registry / "J55.json").write_text(json.dumps(task), encoding="utf-8")
        artifact = self.repo / "j55-run"
        artifact.mkdir()
        with patch.object(m5_report, "_load_task", return_value=task), \
                patch.object(m5_report, "_source_snapshot", return_value={}), \
                patch.object(m5_report, "_java_version", return_value="test-java"):
            m5_report.init_run(self.repo, "J55", "public", artifact)

        run = json.loads((artifact / "run.json").read_text(encoding="utf-8"))
        self.assertEqual("J55", run["task"])
        self.assertEqual([
            "bootstrap recovery after all application JVMs stop and restart",
            "bootstrap recovery after all Pods are recreated",
            "target-environment acceptance",
        ], run["unverified"])

    def test_parameterized_maven_case_exposes_its_source_method_name(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory) / "TEST-Parameterized.xml"
            suite = ET.Element("testsuite", {
                "name": "Parameterized",
                "tests": "1",
                "failures": "0",
                "errors": "0",
                "skipped": "0",
            })
            ET.SubElement(suite, "testcase", {
                "classname": "io.etcdhbase.admin.BootstrapTableGroupCompatibilityIT",
                "name": "evaluatesPersistedEvidenceAndRejectsCellAuthorizedAdmission(String)[1]",
            })
            ET.ElementTree(suite).write(report, encoding="utf-8", xml_declaration=True)

            names = m5_report._test_report(report)[4]
            self.assertIn("evaluatesPersistedEvidenceAndRejectsCellAuthorizedAdmission", names)


    def test_registry_uses_repository_root_for_maven_profiles(self) -> None:
        registered = m5_report._validate_registry(self.registry)
        self.assertEqual({"J50"}, set(registered))

    def test_maven_selectors_are_derived_from_the_registered_j50_suites(self) -> None:
        surefire, failsafe = m5_report._maven_selectors(self.task)
        expected_surefire = sorted({
            test["class"].rsplit(".", 1)[-1]
            for test in self.task["tests"] if test["kind"] == "surefire"
        })
        self.assertEqual(",".join(expected_surefire), surefire)
        self.assertEqual(
            "DeploymentBindingLifecycleIT#gatesByDescriptorAndRecoversTheWinningMutationAfterUnknownAcknowledgement,"
            "HBaseAuthControlIT#provisionsExactDescriptorAndPersistsSessionAuthorityAndSlotCas,"
            "M5AuthProcessIT#sessionsActivateAllRegisteredHBaseMechanismsAcrossProcessesAndFullRestart,"
            "M5AuthenticateGatewayProcessIT#activeRuntimeRequiresItsActualAuthControlBindingBeforeRecovery+"
            "authenticatesOnAThenUsesBGetPutTxnAndReactivatesAfterFullStop",
            failsafe)

    def test_j50_cannot_omit_active_runtime_binding_test(self) -> None:
        suite = next(test for test in self.task["tests"]
                     if test["class"] == "io.etcdhbase.server.M5AuthenticateGatewayProcessIT")
        suite["methods"].remove("activeRuntimeRequiresItsActualAuthControlBindingBeforeRecovery")
        with self.assertRaisesRegex(m5_report.ReportError, "required test methods are missing"):
            m5_report._validate_task(self.task, self.registry / "J50.json", self.repo)

    def test_registry_rejects_duplicate_json_keys_and_unknown_tasks(self) -> None:
        path = self.registry / "J50.json"
        path.write_text('{"task":"J50","task":"J50"}\n', encoding="utf-8")
        with self.assertRaisesRegex(m5_report.ReportError, "duplicate JSON key"):
            m5_report._validate_registry(self.registry)

        path.write_text(json.dumps(self.task), encoding="utf-8")
        (self.registry / "J99.json").write_text("{}\n", encoding="utf-8")
        with self.assertRaisesRegex(m5_report.ReportError, "unknown M5 task ID"):
            m5_report._validate_registry(self.registry)

    def test_registry_rejects_method_names_missing_from_test_sources(self) -> None:
        first = self.task["tests"][0]
        source = (self.repo / first["module"] / "src/test/java"
                  / Path(*first["class"].split(".")).with_suffix(".java"))
        source.write_text("class TestSource {}\n", encoding="utf-8")
        with self.assertRaisesRegex(m5_report.ReportError, "methods are absent from source"):
            m5_report._validate_registry(self.registry)

    def test_registry_requires_authenticated_range_identity_and_drain_suite(self) -> None:
        required_class = "io.etcdhbase.server.commit.TxnGatewayAuthenticationTest"
        self.task["tests"] = [entry for entry in self.task["tests"]
                              if entry["class"] != required_class]
        (self.registry / "J50.json").write_text(
            json.dumps(self.task, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

        with self.assertRaisesRegex(m5_report.ReportError,
                                    "J50 required test methods are missing: "
                                    "io.etcdhbase.server.commit.TxnGatewayAuthenticationTest"):
            m5_report._validate_registry(self.registry)

    def test_registry_requires_cancelled_authentication_producer_drain(self) -> None:
        required_class = "io.etcdhbase.server.auth.AuthSessionServiceTest"
        entry = next(test for test in self.task["tests"] if test["class"] == required_class)
        entry["methods"].remove("cancelledAuthenticationKeepsItsSlotUntilPhysicalProducersDrain")
        (self.registry / "J50.json").write_text(
            json.dumps(self.task, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

        with self.assertRaisesRegex(m5_report.ReportError,
                                    "J50 required test methods are missing: " + required_class):
            m5_report._validate_registry(self.registry)

    def test_registry_requires_restorable_and_rpc_cleanup_regressions(self) -> None:
        required_class = "io.etcdhbase.server.auth.AuthSessionServiceTest"
        methods = ("failedRestorableVerificationDiscardsIdentityAndReleasesSlot",
                   "synchronousRestorableFailureDiscardsIdentityAndReleasesSlot",
                   "cancelledRpcReleasesReservationAfterRealProducerDrains")
        entry = next(test for test in self.task["tests"] if test["class"] == required_class)
        for method in methods:
            with self.subTest(method=method):
                entry["methods"].remove(method)
                (self.registry / "J50.json").write_text(
                    json.dumps(self.task, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
                with self.assertRaisesRegex(m5_report.ReportError,
                                            "J50 required test methods are missing: " + required_class):
                    m5_report._validate_registry(self.registry)
                entry["methods"].append(method)

    def test_registry_requires_authenticate_to_non_owner_gateway_rpc_suite(self) -> None:
        required_class = "io.etcdhbase.server.commit.M5GatewayAuthenticationRpcTest"
        self.task["tests"] = [entry for entry in self.task["tests"]
                              if entry["class"] != required_class]
        (self.registry / "J50.json").write_text(
            json.dumps(self.task, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

        with self.assertRaisesRegex(m5_report.ReportError,
                                    "J50 required test methods are missing: "
                                    "io.etcdhbase.server.commit.M5GatewayAuthenticationRpcTest"):
            m5_report._validate_registry(self.registry)

    def test_registry_requires_unauthenticated_put_and_txn_regression(self) -> None:
        required_class = "io.etcdhbase.server.commit.M5GatewayAuthenticationRpcTest"
        method = "noTokenPutAndTxnSucceedWithServiceIdentityWhenAuthenticationIsDisabled"
        entry = next(test for test in self.task["tests"] if test["class"] == required_class)
        entry["methods"].remove(method)
        (self.registry / "J50.json").write_text(
            json.dumps(self.task, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

        with self.assertRaisesRegex(m5_report.ReportError,
                                    "J50 required test methods are missing: " + required_class):
            m5_report._validate_registry(self.registry)

    def test_registry_requires_real_cross_process_authenticate_gateway_suite(self) -> None:
        required_class = "io.etcdhbase.server.M5AuthenticateGatewayProcessIT"
        self.task["tests"] = [entry for entry in self.task["tests"]
                              if entry["class"] != required_class]
        (self.registry / "J50.json").write_text(
            json.dumps(self.task, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

        with self.assertRaisesRegex(m5_report.ReportError,
                                    "J50 required test methods are missing: "
                                    "io.etcdhbase.server.M5AuthenticateGatewayProcessIT"):
            m5_report._validate_registry(self.registry)

    def test_registry_requires_deployment_binding_lifecycle_minicluster_it(self) -> None:
        required_class = "io.etcdhbase.server.membership.DeploymentBindingLifecycleIT"
        self.task["tests"] = [entry for entry in self.task["tests"]
                              if entry["class"] != required_class]
        (self.registry / "J50.json").write_text(
            json.dumps(self.task, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

        with self.assertRaisesRegex(m5_report.ReportError,
                                    "J50 required test methods are missing: " + required_class):
            m5_report._validate_registry(self.registry)

    def test_server_profile_isolates_temporary_kerberos_realms_by_jvm(self) -> None:
        path = self.repo / "server/pom.xml"
        content = path.read_text(encoding="utf-8")
        path.write_text(content.replace("<reuseForks>false</reuseForks>", ""), encoding="utf-8")

        with self.assertRaisesRegex(m5_report.ReportError,
                                    "J50 server profile must isolate Kerberos MiniKDC tests by JVM"):
            m5_report._validate_registry(self.registry)

    def test_server_profile_must_include_deployment_binding_lifecycle_it(self) -> None:
        path = self.repo / "server/pom.xml"
        content = path.read_text(encoding="utf-8")
        path.write_text(content.replace("<include>**/DeploymentBindingLifecycleIT.java</include>",
                                        "<include>**/MissingIT.java</include>"), encoding="utf-8")

        with self.assertRaisesRegex(m5_report.ReportError,
                                    "execution profile does not include required IT"):
            m5_report._validate_registry(self.registry)

    def test_registry_rejects_missing_or_skippable_maven_profile(self) -> None:
        for content in (
            "<project xmlns=\"http://maven.apache.org/POM/4.0.0\"><modelVersion>4.0.0</modelVersion></project>",
            """<project xmlns="http://maven.apache.org/POM/4.0.0"><modelVersion>4.0.0</modelVersion>
              <profiles><profile><id>m5-j50-public</id><build><plugins><plugin>
              <artifactId>maven-failsafe-plugin</artifactId><configuration><skipITs>true</skipITs>
              </configuration></plugin></plugins></build></profile></profiles></project>""",
        ):
            (self.repo / "hbase/pom.xml").write_text(content, encoding="utf-8")
            with self.assertRaises(m5_report.ReportError):
                m5_report._validate_registry(self.registry)
            self._write_profile("hbase", "**/HBaseAuthControlIT.java")

    def test_report_verification_copies_only_current_nonzero_successful_suites(self) -> None:
        self._write_reports()
        artifact = self.repo / ".artifacts/m5/success"
        self._write_run(artifact)

        m5_report.verify_reports(self.repo, "J50", artifact)

        run = json.loads((artifact / "run.json").read_text(encoding="utf-8"))
        self.assertEqual(len(self.task["tests"]), run["test_counts"]["suites"])
        self.assertEqual(sum(len(test["methods"]) for test in self.task["tests"]),
                         run["test_counts"]["tests"])
        copied = list((artifact / "reports").rglob("TEST-*.xml"))
        self.assertEqual(len(self.task["tests"]), len(copied))

    def test_report_verification_rejects_missing_zero_failed_and_skipped_reports(self) -> None:
        integration_test = next(test for test in self.task["tests"]
                                if test["class"] ==
                                "io.etcdhbase.server.membership.DeploymentBindingLifecycleIT")
        class_name = integration_test["class"]
        cases = (
            ("missing", None),
            ("zero", (0, 0, 0, 0)),
            ("failure", (1, 1, 0, 0)),
            ("skipped", (1, 0, 0, 1)),
        )
        for name, counters in cases:
            with self.subTest(name=name):
                self._write_reports()
                report = (self.repo / integration_test["module"] / "target"
                          / f"{integration_test['kind']}-reports"
                          / f"TEST-{class_name}.xml")
                if name == "missing":
                    report.unlink()
                else:
                    self._write_reports({class_name: counters})
                artifact = self.repo / f".artifacts/m5/{name}"
                self._write_run(artifact)
                with self.assertRaises(m5_report.ReportError):
                    m5_report.verify_reports(self.repo, "J50", artifact)

    def test_report_rejects_mismatched_case_results_and_counters(self) -> None:
        report = self.repo / "report.xml"
        for tag in ("failure", "error", "skipped"):
            with self.subTest(hidden_result=tag):
                root = ET.Element("testsuite", tests="1", failures="0", errors="0", skipped="0")
                case = ET.SubElement(root, "testcase", name="required")
                ET.SubElement(case, tag)
                ET.ElementTree(root).write(report)
                with self.assertRaisesRegex(m5_report.ReportError, "counters do not match"):
                    m5_report._test_report(report)
        for tests, case_count in ((1, 2), (2, 1), (-1, 1)):
            with self.subTest(tests=tests, cases=case_count):
                root = ET.Element("testsuite", tests=str(tests), failures="0", errors="0", skipped="0")
                for index in range(case_count):
                    ET.SubElement(root, "testcase", name=f"case{index}")
                ET.ElementTree(root).write(report)
                with self.assertRaises(m5_report.ReportError):
                    m5_report._test_report(report)
        root = ET.Element("testsuite", tests="2", failures="0", errors="0", skipped="0")
        ET.SubElement(root, "testcase", name="required")
        ET.SubElement(root, "testcase", name="additionalPassingCase")
        ET.ElementTree(root).write(report)
        self.assertEqual((2, 0, 0, 0, {"required", "additionalPassingCase"}),
                         m5_report._test_report(report))

    def test_report_verification_requires_successful_maven_and_all_registered_methods(self) -> None:
        self._write_reports()
        artifact = self.repo / ".artifacts/m5/maven-failed"
        self._write_run(artifact, maven_exit_code=1)
        with self.assertRaisesRegex(m5_report.ReportError, "successful Maven command"):
            m5_report.verify_reports(self.repo, "J50", artifact)

        integration_test = next(test for test in self.task["tests"]
                                if test["class"] ==
                                "io.etcdhbase.server.membership.DeploymentBindingLifecycleIT")
        class_name = integration_test["class"]
        self._write_reports({class_name: (1, 0, 0, 0)})
        report = (self.repo / integration_test["module"] / "target"
                  / f"{integration_test['kind']}-reports" / f"TEST-{class_name}.xml")
        root = ET.parse(report).getroot()
        root.clear()
        root.attrib.update({"name": class_name, "tests": "1", "failures": "0", "errors": "0", "skipped": "0"})
        ET.SubElement(root, "testcase", {"classname": class_name, "name": "unexpectedMethod"})
        ET.ElementTree(root).write(report, encoding="utf-8", xml_declaration=True)

        artifact = self.repo / ".artifacts/m5/missing-method"
        self._write_run(artifact)
        with self.assertRaisesRegex(m5_report.ReportError, "test methods did not run"):
            m5_report.verify_reports(self.repo, "J50", artifact)

    def test_finalize_rejects_missing_or_zero_test_evidence(self) -> None:
        artifact = self.repo / ".artifacts/m5/finalize"
        self._write_run(artifact)
        run_file = artifact / "run.json"
        record = json.loads(run_file.read_text(encoding="utf-8"))
        record["commands"] = [
            {"name": command, "exit_code": 0}
            for command in ("registry-check", "report-tests", "maven-verify", "report-verify")
        ]
        record["reports"] = [{"class": "registered-test"}]
        record["test_counts"] = {
            "suites": 1, "tests": 1, "failures": 0, "errors": 0, "skipped": 0,
        }
        run_file.write_text(json.dumps(record), encoding="utf-8")
        m5_report.finalize_run(run_file, 0)
        self.assertEqual("passed", json.loads(run_file.read_text())["status"])

        record["status"] = "running"
        record["test_counts"]["tests"] = 0
        run_file.write_text(json.dumps(record), encoding="utf-8")
        with self.assertRaisesRegex(m5_report.ReportError, "missing command or test report"):
            m5_report.finalize_run(run_file, 0)
        self.assertEqual("failed", json.loads(run_file.read_text())["status"])

    def test_j51_reports_require_each_registered_suite_and_method(self) -> None:
        source = Path(__file__).parents[2] / "testkit/cases/m5/J51.json"
        self.task = json.loads(source.read_text(encoding="utf-8"))
        (self.registry / "J51.json").write_text(json.dumps(self.task), encoding="utf-8")
        self._write_profile("server", "**/M5AuthenticateGatewayProcessIT.java",
                            profile_id="m5-j51-public")
        self._write_test_sources()
        self._write_reports()
        success = self.repo / ".artifacts/m5/j51-success"
        self._write_run(success, task_id="J51")
        m5_report.verify_reports(self.repo, "J51", success)
        run = json.loads((success / "run.json").read_text(encoding="utf-8"))
        self.assertEqual(len(self.task["tests"]), run["test_counts"]["suites"])

        first = self.task["tests"][0]
        report = (self.repo / first["module"] / "target" / f"{first['kind']}-reports"
                  / f"TEST-{first['class']}.xml")
        report.unlink()
        missing = self.repo / ".artifacts/m5/j51-missing"
        self._write_run(missing, task_id="J51")
        with self.assertRaisesRegex(m5_report.ReportError, "registered Maven test report is missing"):
            m5_report.verify_reports(self.repo, "J51", missing)


class J51RegistryTest(unittest.TestCase):
    def setUp(self) -> None:
        self.repo = Path(__file__).parents[2]
        self.path = self.repo / "testkit/cases/m5/J51.json"
        self.task = json.loads(self.path.read_text(encoding="utf-8"))

    def test_registered_m5_storage_and_auth_tasks_validate_together(self) -> None:
        registered = m5_report._validate_registry()
        self.assertEqual({"J50", "J51", "J52", "J53", "J54", "J55", "J56", "J56.2", "J56.3", "J57"}, set(registered))
        surefire, failsafe = m5_report._maven_selectors(registered["J51"])
        self.assertIn("CommitPublisherTest", surefire.split(","))
        self.assertEqual("", failsafe)

    def test_j51_rejects_missing_required_revocation_and_cache_tests(self) -> None:
        for method in ("installedRevocationBarrierRejectsASelectionUsingAnEarlierControlSnapshot",
                       "invalidationPreventsAnInFlightPhysicalReadFromRefillingTheCache",
                       "staleReservationRetriesAfterAnotherOperationOrConfigurationUpdate",
                       "deploymentRotationBlocksBothGroupsUntilTheirBarriersComplete",
                       "authStatusReturnsThePersistedBridgeRevisionAndUnavailableWhenMissing",
                       "configurationUpdateFencesAnAlreadyAuthorizedSelection"):
            with self.subTest(method=method):
                task = json.loads(self.path.read_text(encoding="utf-8"))
                entry = next(test for test in task["tests"] if method in test["methods"])
                entry["methods"].remove(method)
                with self.assertRaisesRegex(m5_report.ReportError, "J51 required test methods are missing"):
                    m5_report._validate_task(task, self.path, self.repo)

    def test_j51_rejects_non_string_module_and_test_kind(self) -> None:
        for key in ("module", "kind"):
            with self.subTest(field=key):
                task = json.loads(self.path.read_text(encoding="utf-8"))
                task["tests"][0][key] = []
                with self.assertRaisesRegex(m5_report.ReportError, "invalid module, class, kind"):
                    m5_report._validate_task(task, self.path, self.repo)


class J57RegistryTest(unittest.TestCase):
    def setUp(self) -> None:
        self.repo = Path(__file__).parents[2]
        self.path = self.repo / "scripts/verify/j57-task.json"
        self.task = json.loads(self.path.read_text(encoding="utf-8"))

    def test_registry_and_selectors_bind_real_snapshot_and_both_restore_layouts(self) -> None:
        registered = m5_report._validate_registry()
        self.assertIn("J57", registered)
        surefire, failsafe = m5_report._maven_selectors(registered["J57"])
        self.assertEqual("BackupRestoreImportTest,BackupRestoreOperationsTest", surefire)
        self.assertEqual(
            "BackupRestoreImportIT#importsPublishedBackupIntoSeparateHistoryTableAndResumes+"
            "importsPublishedBackupWithNativeCellVersionHistoryLayout,"
            "BackupSnapshotExportIT#executesExportSnapshotAndRejectsAnIdentityWithoutTableAdminPermission",
            failsafe)
        admin_test_root = self.repo / "admin/src/test/java/io/etcdhbase/admin"
        operations_test = (admin_test_root / "BackupRestoreOperationsTest.java").read_text(
            encoding="utf-8")
        self.assertIn("restoreTableNamesAreDeterministicPerOperationAndDistinctByRoleAndTable",
                      operations_test)
        self.assertNotIn("BackupRestoreImportIT", operations_test)
        test_directory = admin_test_root / "backup"
        for duplicate_entry in (
                "BackupRestoreActivationTest.java", "BackupRestoreIdentityTest.java",
                "BackupRestoreLeaseTest.java"):
            with self.subTest(duplicate_entry=duplicate_entry):
                self.assertFalse((test_directory / duplicate_entry).exists())

    def test_j57_contract_rejects_missing_fault_scenario_or_real_test(self) -> None:
        m5_report._validate_task(self.task, self.path, self.repo)
        altered = json.loads(json.dumps(self.task))
        altered["scenarios"].remove("recovery-after-real-hbase-write-with-lost-acknowledgement")
        with self.assertRaisesRegex(m5_report.ReportError, "J57 restore, failure"):
            m5_report._validate_task(altered, self.path, self.repo)
        altered = json.loads(json.dumps(self.task))
        suite = next(item for item in altered["tests"]
                     if item["class"].endswith("BackupRestoreImportIT"))
        suite["methods"].pop()
        with self.assertRaisesRegex(m5_report.ReportError, "J57 required test methods"):
            m5_report._validate_task(altered, self.path, self.repo)

    def test_j57_measurements_require_both_layouts_and_bind_the_same_candidate(self) -> None:
        head = "a" * 40
        tree = "b" * 40
        source = {"head": head, "tree": tree, "working_tree_clean": True, "changed_files": []}
        duration_fields = (
            "cut_establishment_nanos", "snapshot_export_nanos",
            "connection_failure_injection_nanos", "same_operation_resume_to_verified_nanos",
            "read_only_verify_nanos", "connection_failure_to_owner_takeover_nanos",
            "lost_ack_to_owner_takeover_nanos",
        )
        with tempfile.TemporaryDirectory() as directory:
            artifact = Path(directory)
            measurements = artifact / "measurements"
            measurements.mkdir()
            for layout, filename in (
                    ("SEPARATE_HISTORY_TABLE", "separate_history_table.json"),
                    ("NATIVE_CELL_VERSIONS", "native_cell_versions.json")):
                row = {
                    "schema": "etcd-hbase-j57-measurement/v2",
                    "candidate_head": head,
                    "candidate_tree": tree,
                    "history_layout": layout,
                    "backup_operation_id": "d1f90b14-64af-4e84-a9b8-8592fd8d3bf8",
                    "source_cut_sequence": 2,
                    "source_finalized_revision": 2,
                    "restored_finalized_revision": 2,
                    "rpo_lost_finalized_revisions": 0,
                    "wall_clock_rpo_measured": False,
                    **{key: 1_000_000 for key in duration_fields},
                }
                (measurements / filename).write_text(
                    json.dumps(row), encoding="utf-8")
            run = {"source": source}
            with mock.patch.object(m5_report, "_source_snapshot", return_value=source):
                result = m5_report._verify_j57_measurements(self.repo, run, artifact)
            self.assertEqual(2, len(result))
            self.assertTrue(all(row["rpo_lost_finalized_revisions"] == 0 for row in result))

            changed = json.loads((measurements / "native_cell_versions.json").read_text())
            changed["candidate_head"] = "c" * 40
            (measurements / "native_cell_versions.json").write_text(json.dumps(changed))
            with mock.patch.object(m5_report, "_source_snapshot", return_value=source):
                with self.assertRaisesRegex(m5_report.ReportError, "not bound to this candidate"):
                    m5_report._verify_j57_measurements(self.repo, run, artifact)


class J56_2RegistryTest(unittest.TestCase):
    def setUp(self) -> None:
        self.repo = Path(__file__).parents[2]
        self.path = self.repo / "testkit/cases/m5/J56.2.json"
        self.task = json.loads(self.path.read_text(encoding="utf-8"))

    def test_registry_and_selectors_bind_model_and_real_process_readiness(self) -> None:
        registered = m5_report._validate_registry()
        self.assertIn("J56.2", registered)
        surefire, failsafe = m5_report._maven_selectors(registered["J56.2"])
        self.assertEqual("BootstrapTest,M3RuntimeGroupsTest,RuntimeLifecycleTest", surefire)
        self.assertEqual(
            "M5AuthenticateGatewayProcessIT#authenticatesDuringRecoveryAndGatesDataUntilReady",
            failsafe,
        )

    def test_j56_package_contract_remains_package_only(self) -> None:
        task = m5_report._load_task("J56", self.repo / "testkit/cases/m5")
        self.assertEqual("m5-j56-package-only", task["execution_profile"])
        self.assertEqual(m5_report.J56_PACKAGE_CONTRACT, task["package_contract"])
        with self.assertRaisesRegex(m5_report.ReportError, "has no Maven test selectors"):
            m5_report._maven_selectors(task)

    def test_j56_2_rejects_missing_scenarios_or_required_methods(self) -> None:
        m5_report._validate_task(self.task, self.path, self.repo)
        for scenario in self.task["scenarios"]:
            task = json.loads(json.dumps(self.task))
            task["scenarios"].remove(scenario)
            with self.subTest(scenario=scenario), self.assertRaises(m5_report.ReportError):
                m5_report._validate_task(task, self.path, self.repo)
        for (_module, _kind, class_name), methods in m5_report.J56_2_REQUIRED_TESTS.items():
            for method in methods:
                task = json.loads(json.dumps(self.task))
                suite = next(test for test in task["tests"] if test["class"] == class_name)
                suite["methods"].remove(method)
                with self.subTest(class_name=class_name, method=method), self.assertRaises(m5_report.ReportError):
                    m5_report._validate_task(task, self.path, self.repo)

    def test_j56_2_profile_rejects_missing_process_suite_or_shared_kdc_fork(self) -> None:
        original_repo = Path(__file__).parents[2]
        original = (original_repo / "server/pom.xml").read_text(encoding="utf-8")
        start = original.index("      <id>m5-j56.2-public</id>")
        end = original.index("    </profile>", start)
        profile = original[start:end]
        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory)
            pom = repo / "server/pom.xml"
            pom.parent.mkdir(parents=True)
            pom.write_text(original, encoding="utf-8")
            m5_report._validate_maven_profile(repo, "server", "m5-j56.2-public")
            for damaged in (
                    profile.replace("**/M5AuthenticateGatewayProcessIT.java", "**/MissingIT.java"),
                    profile.replace("<reuseForks>false</reuseForks>", "<reuseForks>true</reuseForks>")):
                pom.write_text(original[:start] + damaged + original[end:], encoding="utf-8")
                with self.assertRaises(m5_report.ReportError):
                    m5_report._validate_maven_profile(repo, "server", "m5-j56.2-public")


class J56_3RegistryTest(unittest.TestCase):
    def setUp(self) -> None:
        self.repo = Path(__file__).parents[2]
        self.path = self.repo / "testkit/cases/m5/J56.3.json"
        self.task = json.loads(self.path.read_text(encoding="utf-8"))

    def test_registry_and_selectors_bind_drain_coverage_to_the_j56_2_profile(self) -> None:
        registered = m5_report._validate_registry()
        self.assertIn("J56.3", registered)
        surefire, failsafe = m5_report._maven_selectors(registered["J56.3"])
        self.assertIn("RuntimeShutdownBudgetTest", surefire.split(","))
        self.assertIn("RequestScopeInterceptorTest", surefire.split(","))
        self.assertIn("M3ProcessRecoveryIT", surefire.split(","))
        self.assertEqual(
            "M5AuthenticateGatewayProcessIT#shutdownBudgetExpiryStopsOwnerRenewalBeforeForcedExitAndRecovery"
            "+sigtermCompletesShutdownHookAfterWithdrawingTheConfiguredMemberAdvertisement"
            "+sigtermDuringPackagedPutResponseFramingPreservesCommittedResult",
            failsafe,
        )
        self.assertEqual([{"module": "server", "id": "m5-j56.2-public"}],
                         registered["J56.3"]["maven_profiles"])

    def test_j56_3_rejects_missing_scenarios_methods_or_profile_binding(self) -> None:
        m5_report._validate_task(self.task, self.path, self.repo)
        for scenario in self.task["scenarios"]:
            task = json.loads(json.dumps(self.task))
            task["scenarios"].remove(scenario)
            with self.subTest(scenario=scenario), self.assertRaises(m5_report.ReportError):
                m5_report._validate_task(task, self.path, self.repo)
        for (module, _kind, class_name), methods in m5_report.J56_3_REQUIRED_TESTS.items():
            for method in methods:
                task = json.loads(json.dumps(self.task))
                suite = next(test for test in task["tests"]
                             if test["module"] == module and test["class"] == class_name)
                suite["methods"].remove(method)
                with self.subTest(class_name=class_name, method=method), \
                     self.assertRaises(m5_report.ReportError):
                    m5_report._validate_task(task, self.path, self.repo)
        task = json.loads(json.dumps(self.task))
        task["maven_profiles"] = [{"module": "server", "id": "m5-j56.3-public"}]
        with self.assertRaisesRegex(m5_report.ReportError, "reuse the isolated J56.2"):
            m5_report._validate_task(task, self.path, self.repo)


class M5J56PackageReportTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.artifact_root = Path(self.temporary.name) / "j56"
        self.repo = Path(__file__).parents[2]
        self.task = m5_report._load_task("J56", self.repo / "testkit/cases/m5")
        self.head = "a" * 40
        self.tree = "b" * 40
        for directory in ("reproducible/run-1", "reproducible/run-2", "runtime",
                          "packaged-runtime", "runtime-image"):
            (self.artifact_root / directory).mkdir(parents=True)
        self.build = {
            "phase": "J09-artifact-only",
            "artifact_only": True,
            "test_execution": "not-run",
            "identical_jars": True,
            "tracked_dirty": False,
            "checkout": self.head,
            "source_tree": self.tree,
            "command": ["-B", "-ntp", "-U", "-Pm0-public", "-DskipTests=true", "-DskipITs=true",
                        "-Dj03.skipWire=true", "clean", "install"],
            "builds": [
                {"run": run_number, "test_execution": "not-run",
                 "test_report_files": [], "test_summary_lines": 0}
                for run_number in (1, 2)
            ],
            "jars": self._jars(),
        }
        self._write("reproducible/summary.json", self.build)
        for run_number in (1, 2):
            self._write(f"reproducible/run-{run_number}/summary.json", {
                "run": run_number, "test_execution": "not-run", "test_report_files": [],
                "test_summary_lines": 0, "jars": self.build["jars"]})
        self._write("runtime/runtime-dependencies.json", {
            "source_checkout": self.head, "source_tree": self.tree})
        self.image = self._image()
        self._write("runtime-image/summary.json", self.image)
        self.run = {
            "schema": m5_report.RUN_SCHEMA,
            "task": "J56",
            "scope": "public",
            "status": "running",
            "source": {"head": self.head, "tree": self.tree,
                       "working_tree_clean": True, "changed_files": []},
            "test_execution": "not-run",
            "commands": [{"name": name, "exit_code": 0}
                         for name in sorted(m5_report.J56_PACKAGE_COMMANDS - {"report-verify"})],
            "reports": [],
        }

    def _jars(self):
        modules = ("protocol", "spi", "core", "hbase", "grpc", "admin", "server", "testkit")
        jars = {f"{module}/target/{module}-0.1.0-SNAPSHOT.jar": "a" * 64 for module in modules}
        jars["hbase/target/hbase-0.1.0-SNAPSHOT-tests.jar"] = "b" * 64
        return jars

    def _image(self):
        lock = json.loads((self.repo / "build/dependency-lock.json").read_text())["runtimeImage"]
        return {
            "status": "passed",
            "scope": "j56-package-image-contract",
            "image_test_passed": True,
            "base": lock["reference"],
            "platform": lock["platform"],
            "image_id": "sha256:" + "c" * 64,
            "user": "65532:65532",
            "read_only": True,
            "network": "none",
            "java": {"specification": "21", "runtime": lock["javaRelease"],
                     "vendor": lock["javaVendor"]},
            "attempts": 3,
            "exit_code": 143,
            "grpc_code": "Unimplemented",
            "backend_semantics_verified": False,
            "formal_image_published": False,
            "owned_resources_removed": True,
            "tls_handshake_verified": False,
            "kubernetes_pvc_manifest": "not-run",
            "security_contract": {
                "read_only_root": True,
                "memory_bytes": 512 * 1024 * 1024,
                "pids_limit": 256,
                "network": "none",
                "tmpfs": {"path": "/tmp", "options": ["exec", "nosuid", "rw", "size=67108864"]},
                "declared_volumes": [],
                "secret_mount": {"destination": "/run/secrets/j56-test", "type": "bind",
                                  "read_only": True, "synthetic_fixture_only": True},
                "probe_mount": {"destination": "/verify", "type": "bind", "read_only": True},
                "application_persistent_mounts": [],
            },
        }

    def _write(self, relative, value):
        path = self.artifact_root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(value, ensure_ascii=False), encoding="utf-8")

    def _verify(self):
        with mock.patch.object(m5_report, "validate_j09_runtime",
                               return_value={"project_jars": 7, "runtime_jars": 111,
                                             "grpc_code": "Unimplemented", "shutdown_exit_code": 0}):
            m5_report._verify_j56_package(self.repo, self.task, self.run, self.artifact_root)

    def _complete_package_report(self):
        registry = self.repo / "testkit/cases/m5/J56.json"
        self.run.update({
            "run_id": "00000000-0000-0000-0000-000000000056",
            "status": "passed",
            "package_contract": m5_report.J56_PACKAGE_CONTRACT,
            "registry_sha256": hashlib.sha256(registry.read_bytes()).hexdigest(),
        })
        self._write("runtime/runtime-dependencies.json", {
            "source_checkout": self.head,
            "source_tree": self.tree,
            "project_modules": sorted(m5_report.MODULES),
            "classpath_order": [],
        })
        self.run["status"] = "running"
        self._verify()
        self.run["commands"].append({"name": "report-verify", "exit_code": 0})
        self.run["status"] = "passed"
        self._write("run.json", self.run)
        return self.run["source"]

    def test_finalized_package_requires_successful_report_verification(self):
        self._complete_package_report()
        self.run["commands"][-1]["exit_code"] = 1
        self._write("run.json", self.run)
        with mock.patch.object(m5_report, "validate_j09_runtime"):
            with self.assertRaisesRegex(m5_report.ReportError, "prerequisite command failed: report-verify"):
                m5_report._j56_package_input_evidence(self.repo, self.artifact_root, self.run["source"], "J56.3")
        self.run["commands"].pop()
        self._write("run.json", self.run)
        with self.assertRaisesRegex(m5_report.ReportError, "command ledger is incomplete or duplicated"):
            m5_report._j56_package_input_evidence(self.repo, self.artifact_root, self.run["source"], "J56.3")

    def test_package_only_task_has_no_maven_test_selectors(self):
        with self.assertRaisesRegex(m5_report.ReportError, "has no Maven test selectors"):
            m5_report._maven_selectors(self.task)

    def test_package_only_evidence_passes_without_claiming_tests_or_j56_completion(self):
        self._verify()
        evidence = self.run["package_evidence"]
        self.assertEqual("passed", evidence["status"])
        self.assertEqual("J56.1a-package-only", evidence["scope"])
        self.assertEqual("not-run", evidence["test_execution"])
        self.assertFalse(evidence["j56_complete"])
        self.assertNotIn("test_counts", self.run)
        self.assertEqual(9, evidence["build"]["jar_count"])

    def test_j56_2_binds_the_same_candidate_package_report_and_runtime_manifest(self):
        source = self._complete_package_report()
        current = Path(self.temporary.name) / "j56.2"
        current.mkdir()
        j56_2_run = {
            "schema": m5_report.RUN_SCHEMA,
            "task": "J56.2",
            "scope": "public",
            "status": "running",
            "source": source,
        }
        (current / "run.json").write_text(json.dumps(j56_2_run), encoding="utf-8")
        with mock.patch.object(m5_report, "validate_j09_runtime",
                               return_value={"project_jars": 7, "runtime_jars": 111,
                                             "grpc_code": "Unimplemented", "shutdown_exit_code": 0}):
            m5_report.bind_j56_package(self.repo, "J56.2", current, self.artifact_root)
            run = json.loads((current / "run.json").read_text(encoding="utf-8"))
            m5_report._verify_j56_2_package_input(self.repo, run, self.artifact_root)
        evidence = run["package_input"]
        self.assertEqual(m5_report.J56_2_PACKAGE_INPUT_SCHEMA, evidence["schema"])
        self.assertEqual(self.head, evidence["source_head"])
        self.assertEqual(self.tree, evidence["source_tree"])
        self.assertEqual("runtime", evidence["runtime_directory"])
        self.assertEqual(sorted(m5_report.MODULES), evidence["project_modules"])

    def test_j56_3_binds_the_same_candidate_package_report_and_runtime_manifest(self):
        source = self._complete_package_report()
        current = Path(self.temporary.name) / "j56.3"
        current.mkdir()
        j56_3_run = {
            "schema": m5_report.RUN_SCHEMA,
            "task": "J56.3",
            "scope": "public",
            "status": "running",
            "source": source,
        }
        (current / "run.json").write_text(json.dumps(j56_3_run), encoding="utf-8")
        with mock.patch.object(m5_report, "validate_j09_runtime",
                               return_value={"project_jars": 7, "runtime_jars": 111,
                                             "grpc_code": "Unimplemented", "shutdown_exit_code": 0}):
            m5_report.bind_j56_package(self.repo, "J56.3", current, self.artifact_root)
            run = json.loads((current / "run.json").read_text(encoding="utf-8"))
            m5_report._verify_j56_package_input(self.repo, run, self.artifact_root, "J56.3")
        evidence = run["package_input"]
        self.assertEqual(m5_report.J56_3_PACKAGE_INPUT_SCHEMA, evidence["schema"])
        self.assertEqual(self.head, evidence["source_head"])
        self.assertEqual(self.tree, evidence["source_tree"])
        self.assertEqual("runtime", evidence["runtime_directory"])

    def test_j56_3_finalizer_requires_package_binding_and_source_command(self):
        run_file = Path(self.temporary.name) / "j56.3-run.json"
        run = {
            "schema": m5_report.RUN_SCHEMA,
            "task": "J56.3",
            "scope": "public",
            "status": "running",
            "commands": [{"name": name, "exit_code": 0}
                         for name in sorted(m5_report.COMMANDS)],
            "reports": [{"class": "registered-test"}],
            "test_counts": {
                "suites": 1, "tests": 1, "failures": 0, "errors": 0, "skipped": 0,
            },
        }
        run_file.write_text(json.dumps(run), encoding="utf-8")
        with self.assertRaisesRegex(m5_report.ReportError, "missing command or test report"):
            m5_report.finalize_run(run_file, 0)
        self.assertEqual("failed", json.loads(run_file.read_text(encoding="utf-8"))["status"])

        run["status"] = "running"
        run["commands"].append({"name": "j56-package-source", "exit_code": 0})
        run_file.write_text(json.dumps(run), encoding="utf-8")
        with self.assertRaisesRegex(m5_report.ReportError, "missing command or test report"):
            m5_report.finalize_run(run_file, 0)
        self.assertEqual("failed", json.loads(run_file.read_text(encoding="utf-8"))["status"])

        run["status"] = "running"
        run["package_input"] = {}
        run_file.write_text(json.dumps(run), encoding="utf-8")
        m5_report.finalize_run(run_file, 0)
        self.assertEqual("passed", json.loads(run_file.read_text(encoding="utf-8"))["status"])

    def test_j56_2_package_binding_rejects_different_head_or_runtime_manifest(self):
        source = self._complete_package_report()
        with mock.patch.object(m5_report, "validate_j09_runtime",
                               return_value={"project_jars": 7, "runtime_jars": 111,
                                             "grpc_code": "Unimplemented", "shutdown_exit_code": 0}):
            with self.assertRaisesRegex(m5_report.ReportError, "commit and tree must match"):
                m5_report._j56_package_input_evidence(
                    self.repo, self.artifact_root,
                    {**source, "head": "c" * 40})
            self._write("runtime/runtime-dependencies.json", {
                "source_checkout": self.head,
                "source_tree": "d" * 40,
                "project_modules": sorted(m5_report.MODULES),
                "classpath_order": [],
            })
            with self.assertRaisesRegex(
                    m5_report.ReportError,
                    "runtime package does not match|runtime manifest does not match"):
                m5_report._j56_package_input_evidence(self.repo, self.artifact_root, source)

    def test_artifact_only_evidence_matches_the_generated_maven_command(self):
        script = Path(__file__).with_name("maven-reproducible-build.py")
        spec = importlib.util.spec_from_file_location("maven_reproducible_j56", script)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        self.build["command"] = module.maven_command(["m0-public"], "install", artifact_only=True)[1:]
        self._write("reproducible/summary.json", self.build)
        m5_report._validate_j56_build(self.run, self.artifact_root)
        for argument in ("-U", "-DskipTests=true", "-DskipITs=true", "-Dj03.skipWire=true"):
            altered = dict(self.build, command=[item for item in self.build["command"] if item != argument])
            self._write("reproducible/summary.json", altered)
            with self.subTest(argument=argument), self.assertRaises(m5_report.ReportError):
                m5_report._validate_j56_build(self.run, self.artifact_root)

    def test_artifact_only_contract_rejects_missing_failsafe_skip_flag(self):
        self.build["command"].remove("-DskipITs=true")
        self._write("reproducible/summary.json", self.build)
        with mock.patch.object(m5_report, "validate_j09_runtime"):
            with self.assertRaisesRegex(m5_report.ReportError, "skip Surefire and Failsafe"):
                m5_report._verify_j56_package(self.repo, self.task, self.run, self.artifact_root)

    def test_artifact_only_contract_rejects_missing_server_failsafe_override(self):
        self.build["command"].remove("-Dj03.skipWire=true")
        self._write("reproducible/summary.json", self.build)
        with mock.patch.object(m5_report, "validate_j09_runtime"):
            with self.assertRaisesRegex(m5_report.ReportError, "skip Surefire and Failsafe"):
                m5_report._verify_j56_package(self.repo, self.task, self.run, self.artifact_root)

    def test_artifact_only_contract_rejects_recorded_test_report(self):
        for run_number in (1, 2):
            path = self.artifact_root / f"reproducible/run-{run_number}/summary.json"
            summary = json.loads(path.read_text())
            summary["test_report_files"] = ["server/target/failsafe-reports/TEST-ProbeIT.xml"]
            path.write_text(json.dumps(summary))
        with mock.patch.object(m5_report, "validate_j09_runtime"):
            with self.assertRaisesRegex(m5_report.ReportError, "misleading test evidence"):
                m5_report._verify_j56_package(self.repo, self.task, self.run, self.artifact_root)

    def test_image_contract_rejects_writable_secret_or_business_volume(self):
        self.image["security_contract"]["secret_mount"]["read_only"] = False
        self._write("runtime-image/summary.json", self.image)
        with mock.patch.object(m5_report, "validate_j09_runtime"):
            with self.assertRaisesRegex(m5_report.ReportError, "read-only, resource, or no-volume"):
                m5_report._verify_j56_package(self.repo, self.task, self.run, self.artifact_root)

    def test_docker_unavailable_is_saved_as_incomplete_with_not_run_tests(self):
        self.image = {"status": "unavailable", "reason": "docker-cli-unavailable",
                      "image_test_passed": False}
        self._write("runtime-image/summary.json", self.image)
        for command in self.run["commands"]:
            if command["name"] == "runtime-image":
                command["exit_code"] = 2
        self._verify()
        self.assertEqual("incomplete", self.run["package_evidence"]["status"])
        self.assertEqual("not-run", self.run["package_evidence"]["test_execution"])

    def test_package_only_evidence_rejects_test_reports(self):
        self.run["reports"] = [{"module": "server", "tests": 1}]
        with self.assertRaisesRegex(m5_report.ReportError, "missing or mislabeled"):
            self._verify()

    def test_finalizer_marks_docker_unavailability_incomplete_not_passed(self):
        run_file = self.artifact_root / "run.json"
        self.run["commands"] = [
            {"name": name, "exit_code": 2 if name == "runtime-image" else 0}
            for name in sorted(m5_report.J56_PACKAGE_COMMANDS)
        ]
        self.run["package_evidence"] = {"status": "incomplete", "image": {"status": "unavailable"}}
        run_file.write_text(json.dumps(self.run), encoding="utf-8")
        m5_report.finalize_run(run_file, 2)
        saved = json.loads(run_file.read_text())
        self.assertEqual("incomplete", saved["status"])
        self.assertEqual(["runtime-image"], saved["unavailable_commands"])
        self.assertEqual([], saved["failed_commands"])

    def test_finalizer_does_not_mark_incomplete_run_with_test_reports(self):
        run_file = self.artifact_root / "run.json"
        self.run["commands"] = [
            {"name": name, "exit_code": 2 if name == "runtime-image" else 0}
            for name in sorted(m5_report.J56_PACKAGE_COMMANDS)
        ]
        self.run["package_evidence"] = {"status": "incomplete", "image": {"status": "unavailable"}}
        self.run["reports"] = [{"module": "server", "tests": 1}]
        run_file.write_text(json.dumps(self.run), encoding="utf-8")
        m5_report.finalize_run(run_file, 2)
        self.assertEqual("failed", json.loads(run_file.read_text())["status"])


class M5J52ReportTest(unittest.TestCase):
    def test_j52_shards_partition_the_complete_registered_method_set(self) -> None:
        task = json.loads((m5_report.REGISTRY / "J52.json").read_text())
        original = {
            (entry["module"], entry["kind"], entry["class"], method)
            for entry in task["tests"] for method in entry["methods"]
        }
        seen = set()
        for shard in ("storage", "physical", "recovery"):
            with self.subTest(shard=shard):
                selected = m5_report.j52_shard_task(task, shard)
                methods = {
                    (entry["module"], entry["kind"], entry["class"], method)
                    for entry in selected["tests"] for method in entry["methods"]
                }
                self.assertTrue(methods)
                self.assertFalse(seen & methods)
                if shard != "storage":
                    self.assertEqual({"server"}, {entry["module"] for entry in selected["tests"]})
                    self.assertEqual({"failsafe"}, {entry["kind"] for entry in selected["tests"]})
                seen.update(methods)
        self.assertEqual(original, seen)
        self.assertIs(task, m5_report.j52_shard_task(task, "full"))

    def test_j52_shard_report_cannot_pass_without_every_assigned_method(self) -> None:
        task = json.loads((m5_report.REGISTRY / "J52.json").read_text())
        selected = m5_report.j52_shard_task(task, "recovery")
        entry, = selected["tests"]
        classname = entry["class"]
        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory)
            artifact = repo / "artifact"
            artifact.mkdir()
            ledger = artifact / "run.json"
            ledger.write_text(json.dumps({
                "schema": m5_report.RUN_SCHEMA, "task": "J52", "scope": "public",
                "status": "running", "j52_shard": "recovery",
                "commands": [{"name": name, "exit_code": 0} for name in m5_report.COMMANDS],
            }))
            report = repo / "server/target/failsafe-reports" / f"TEST-{classname}.xml"
            report.parent.mkdir(parents=True)
            suite = ET.Element("testsuite", tests="1", failures="0", errors="0", skipped="0")
            ET.SubElement(suite, "testcase", classname=classname, name=entry["methods"][0])
            ET.ElementTree(suite).write(report)
            with mock.patch.object(m5_report, "_load_task", return_value=task):
                with self.assertRaisesRegex(m5_report.ReportError, "test methods did not run"):
                    m5_report.verify_reports(repo, "J52", artifact)
                for method in entry["methods"][1:]:
                    ET.SubElement(suite, "testcase", classname=classname, name=method)
                suite.set("tests", str(len(entry["methods"])))
                ET.ElementTree(suite).write(report)
                m5_report.verify_reports(repo, "J52", artifact)
            m5_report.finalize_run(ledger, 0)
            result = json.loads(ledger.read_text())
            self.assertEqual("shard-passed", result["status"])
            self.assertEqual(len(entry["methods"]), result["test_counts"]["tests"])


    def test_large_candidate_retirement_is_registered_and_selected(self) -> None:
        repo = Path(__file__).parents[2]
        path = repo / "testkit/cases/m5/J52.json"
        task = json.loads(path.read_text(encoding="utf-8"))
        class_name = "io.etcdhbase.hbase.storage.HBaseSystemRecordRetirementIT"
        method = "retirementHandlesLargeCandidateIdentityWithoutAllowingResurrection"
        suite = next(test for test in task["tests"] if test["class"] == class_name)

        m5_report._validate_task(task, path, repo)
        _, failsafe = m5_report._maven_selectors(task)
        selector = next(
            part for part in failsafe.split(",")
            if part.startswith("HBaseSystemRecordRetirementIT#"))
        self.assertIn(method, selector.split("#", 1)[1].split("+"))

        suite["methods"].remove(method)
        with self.assertRaisesRegex(m5_report.ReportError, "required test methods are missing"):
            m5_report._validate_task(task, path, repo)

    def test_large_candidate_retirement_report_is_required(self) -> None:
        method = "retirementHandlesLargeCandidateIdentityWithoutAllowingResurrection"
        class_name = "io.etcdhbase.hbase.storage.HBaseSystemRecordRetirementIT"
        task = {"tests": [{
            "module": "hbase",
            "kind": "failsafe",
            "class": class_name,
            "methods": [method],
        }]}

        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory)
            artifact_root = repo / ".artifacts/m5/run"
            artifact_root.mkdir(parents=True)
            (artifact_root / "run.json").write_text(json.dumps({
                "schema": m5_report.RUN_SCHEMA,
                "task": "J52",
                "scope": "public",
                "status": "running",
                "commands": [{"name": "maven-verify", "exit_code": 0}],
            }), encoding="utf-8")

            report = (repo / "hbase/target/failsafe-reports"
                      / f"TEST-{class_name}.xml")
            report.parent.mkdir(parents=True)
            suite = ET.Element("testsuite", tests="1", failures="0", errors="0", skipped="0")
            ET.SubElement(
                suite, "testcase", {"classname": class_name, "name": "anotherRetirementTest"})
            ET.ElementTree(suite).write(report, encoding="utf-8", xml_declaration=True)

            with (
                mock.patch.object(m5_report, "_load_task", return_value=task),
                mock.patch.object(m5_report, "_verify_j52_oracle"),
            ):
                with self.assertRaisesRegex(m5_report.ReportError, "test methods did not run"):
                    m5_report.verify_reports(repo, "J52", artifact_root)

    def test_j57_page_suites_are_required_by_j52_case_registry(self) -> None:
        repo = Path(__file__).parents[2]
        path = repo / "testkit/cases/m5/J52.json"
        original = json.loads(path.read_text(encoding="utf-8"))
        required = {
            "io.etcdhbase.core.commit.PagedWorksetIndexTest":
                m5_report.J52_REQUIRED_TESTS[
                    ("core", "surefire", "io.etcdhbase.core.commit.PagedWorksetIndexTest")
                ],
            "io.etcdhbase.core.commit.SystemRecordPageTest":
                m5_report.J52_REQUIRED_TESTS[
                    ("core", "surefire", "io.etcdhbase.core.commit.SystemRecordPageTest")
                ],
        }
        for class_name, methods in required.items():
            for method in methods:
                self._assert_j52_page_test_is_required(original, path, repo, class_name, method)

    def _assert_j52_page_test_is_required(
        self, original: dict[str, object], path: Path, repo: Path,
        class_name: str, method: str,
    ) -> None:
        task = json.loads(json.dumps(original))
        suite = next(test for test in task["tests"] if test["class"] == class_name)
        suite["methods"].remove(method)
        with self.assertRaises(m5_report.ReportError):
            m5_report._validate_task(task, path, repo)

    def test_storage_gate_requires_retention_descriptor_suite_and_each_method(self) -> None:
        repo = Path(__file__).parents[2]
        path = repo / "testkit/cases/m5/J52.json"
        original = json.loads(path.read_text(encoding="utf-8"))
        m5_report._validate_task(original, path, repo)
        suite_name = "io.etcdhbase.hbase.storage.J52RetentionDescriptorTest"
        suite = next(test for test in original["tests"] if test["class"] == suite_name)
        for method in [None, *suite["methods"]]:
            with self.subTest(method=method):
                task = json.loads(json.dumps(original))
                mutated = next(test for test in task["tests"] if test["class"] == suite_name)
                if method is None:
                    task["tests"].remove(mutated)
                else:
                    mutated["methods"].remove(method)
                with self.assertRaises(m5_report.ReportError):
                    m5_report._validate_task(task, path, repo)

    def test_storage_gate_requires_active_read_pin_collection_and_exact_retirement(self) -> None:
        repo = Path(__file__).parents[2]
        path = repo / "testkit/cases/m5/J52.json"
        task = json.loads(path.read_text(encoding="utf-8"))
        m5_report._validate_task(task, path, repo)
        suite = next(test for test in task["tests"]
                     if test["class"] == "io.etcdhbase.hbase.storage.J52HistoryCollectionIT")
        suite["methods"].remove("activeReadPinPreventsDeletionUntilReleaseInBothLayouts")
        with self.assertRaisesRegex(m5_report.ReportError, "required test methods are missing"):
            m5_report._validate_task(task, path, repo)

    def test_retention_experiments_cannot_be_omitted(self) -> None:
        repo = Path(__file__).parents[2]
        path = repo / "testkit/cases/m5/J52.json"
        original = json.loads(path.read_text(encoding="utf-8"))
        for method in (
                "nativeAdmissionPreservesPinnedHistoryWhileRawVersionEvictionIgnoresPins",
                "finiteTtlExpiresWallClockCellsAndImmediatelyHidesRevisionTimestampsInBothLayouts",
                "unfencedLatePutCanReappearAfterItsDeleteMarkerIsCompacted"):
            task = json.loads(json.dumps(original))
            suite = next(test for test in task["tests"] if test["class"].endswith("J52HistoryCollectionIT"))
            suite["methods"].remove(method)
            with self.subTest(missing=method):
                with self.assertRaisesRegex(m5_report.ReportError, "required test methods are missing"):
                    m5_report._validate_task(task, path, repo)

    def test_source_snapshot_ignores_local_python_bytecode_cache(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory)
            for arguments in (
                ["init", "--quiet"],
                ["config", "user.name", "Test Author"],
                ["config", "user.email", "author@example.invalid"],
            ):
                subprocess.run(["git", "-C", str(repo), *arguments], check=True, capture_output=True)
            source = repo / "source.txt"
            source.write_text("committed source\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(repo), "add", "."], check=True, capture_output=True)
            subprocess.run(["git", "-C", str(repo), "commit", "--quiet", "-m", "fixture"],
                           check=True, capture_output=True)
            cache = repo / "scripts/verify/__pycache__/build_process.cpython-313.pyc"
            cache.parent.mkdir(parents=True)
            cache.write_bytes(b"local bytecode cache")

            snapshot = m5_report._source_snapshot(repo)

            self.assertTrue(snapshot["working_tree_clean"])
            self.assertEqual([], snapshot["changed_files"])

    def test_source_snapshot_preserves_the_first_porcelain_status_column(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory)
            commands = [
                ["init", "--quiet"],
                ["config", "user.name", "Test Author"],
                ["config", "user.email", "author@example.invalid"],
            ]
            for arguments in commands:
                subprocess.run(["git", "-C", str(repo), *arguments], check=True, capture_output=True)
            workflow = repo / ".github/workflows/m5.yml"
            workflow.parent.mkdir(parents=True)
            workflow.write_text("before\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(repo), "add", "."], check=True, capture_output=True)
            subprocess.run(["git", "-C", str(repo), "commit", "--quiet", "-m", "fixture"],
                           check=True, capture_output=True)
            first = subprocess.run(["git", "-C", str(repo), "rev-parse", "HEAD"],
                                   check=True, capture_output=True, text=True).stdout.strip()
            subprocess.run(["git", "-C", str(repo), "update-ref", "refs/remotes/upstream/main", first],
                           check=True, capture_output=True)
            (repo / "second").write_text("second\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(repo), "add", "second"], check=True, capture_output=True)
            subprocess.run(["git", "-C", str(repo), "commit", "--quiet", "-m", "second"],
                           check=True, capture_output=True)
            head = subprocess.run(["git", "-C", str(repo), "rev-parse", "HEAD"],
                                  check=True, capture_output=True, text=True).stdout.strip()
            subprocess.run(["git", "-C", str(repo), "remote", "add", "origin", "https://example.invalid/repo"],
                           check=True, capture_output=True)
            subprocess.run(["git", "-C", str(repo), "update-ref", "refs/remotes/origin/main", head],
                           check=True, capture_output=True)
            workflow.write_text("after\n", encoding="utf-8")
            snapshot = m5_report._source_snapshot(repo)
            self.assertEqual(head, snapshot["base_sha"])
            self.assertFalse(snapshot["working_tree_clean"])
            self.assertEqual([{"path": ".github/workflows/m5.yml",
                               "sha256": hashlib.sha256(workflow.read_bytes()).hexdigest()}],
                             snapshot["changed_files"])

    def test_native_oracle_requires_each_boundary_and_rejects_skip_or_failure(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            log = root / "oracle.jsonl"
            command = [{"name": "native-oracle", "exit_code": 0, "stdout": log.name}]
            required = ["TestM5CompactPinnedNativeBoundaries"] + [
                f"TestM5CompactPinnedNativeBoundaries/watch/{revision}" for revision in (3, 4, 5, 0, -1)
            ]
            events = [{"Action": "pass", "Test": name} for name in required]
            log.write_text("\n".join(json.dumps(event) for event in events), encoding="utf-8")
            m5_report._verify_j52_oracle(command, root)
            for invalid in (events[:-1], events + [{"Action": "skip"}], events + [{"Action": "fail"}]):
                with self.subTest(events=invalid):
                    log.write_text("\n".join(json.dumps(event) for event in invalid), encoding="utf-8")
                    with self.assertRaises(m5_report.ReportError):
                        m5_report._verify_j52_oracle(command, root)
            with self.assertRaises(m5_report.ReportError):
                m5_report._verify_j52_oracle([], root)

    def test_storage_registry_cannot_omit_cancellation_or_either_layout(self) -> None:
        repo = Path(__file__).parents[2]
        path = repo / "testkit/cases/m5/J52.json"
        task = json.loads(path.read_text(encoding="utf-8"))
        m5_report._validate_task(task, path, repo)
        task["layouts"] = ["HISTORY"]
        with self.assertRaises(m5_report.ReportError):
            m5_report._validate_task(task, path, repo)
        task = json.loads(path.read_text(encoding="utf-8"))
        suite = next(test for test in task["tests"] if test["class"].endswith("J52HistoryCollectionIT"))
        suite["methods"].remove("cancellationRetainsPhysicalProducerUntilLateDeleteDrains")
        with self.assertRaises(m5_report.ReportError):
            m5_report._validate_task(task, path, repo)

    def test_storage_profile_cannot_skip_or_omit_the_real_integration_suite(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory)
            pom = repo / "hbase/pom.xml"
            pom.parent.mkdir(parents=True)
            original = (Path(__file__).parents[2] / "hbase/pom.xml").read_text(encoding="utf-8")
            pom.write_text(original, encoding="utf-8")
            m5_report._validate_maven_profile(repo, "hbase", "m5-j52-public")
            for invalid in (
                    original.replace("<skipITs>false</skipITs>", "<skipITs>true</skipITs>"),
                    original.replace("**/J52HistoryCollectionIT.java", "**/MissingIT.java")):
                with self.subTest(profile=invalid):
                    pom.write_text(invalid, encoding="utf-8")
                    with self.assertRaises(m5_report.ReportError):
                        m5_report._validate_maven_profile(repo, "hbase", "m5-j52-public")

    def test_runtime_registry_cannot_omit_worker_or_use_the_hbase_only_reactor(self) -> None:
        repo = Path(__file__).parents[2]
        path = repo / "testkit/cases/m5/J52.json"
        original = json.loads(path.read_text(encoding="utf-8"))
        for class_name in ("GcCheckpointCycleIT", "GcCheckpointCycleTest", "GcCheckpointWorkerTest", "GcCheckpointStoreTest"):
            task = json.loads(json.dumps(original))
            task["tests"] = [test for test in task["tests"] if not test["class"].endswith(class_name)]
            with self.subTest(missing=class_name), self.assertRaises(m5_report.ReportError):
                m5_report._validate_task(task, path, repo)
        task = json.loads(json.dumps(original))
        task["maven_reactor"] = "hbase"
        with self.assertRaises(m5_report.ReportError):
            m5_report._validate_task(task, path, repo)
        task = json.loads(json.dumps(original))
        task["maven_profiles"] = task["maven_profiles"][:1]
        with self.assertRaises(m5_report.ReportError):
            m5_report._validate_task(task, path, repo)

    def test_bucket_local_history_enumeration_is_required(self) -> None:
        repo = Path(__file__).parents[2]
        path = repo / "testkit/cases/m5/J52.json"
        original = json.loads(path.read_text(encoding="utf-8"))
        for method in (
                "enumeratesEveryKeyWithBucketLocalExclusiveResumePoints",
                "doesNotEndEnumerationInsideAHighChurnKey",
                "resumesAcrossSaltBucketsWithoutComparingGlobalLogicalOrder"):
            task = json.loads(json.dumps(original))
            suite = next(test for test in task["tests"]
                         if test["class"].endswith("J52HistoryCollectionIT"))
            suite["methods"].remove(method)
            with self.subTest(missing=method), self.assertRaises(m5_report.ReportError):
                m5_report._validate_task(task, path, repo)

    def test_compact_authorization_suite_and_critical_boundaries_are_required(self) -> None:
        repo = Path(__file__).parents[2]
        path = repo / "testkit/cases/m5/J52.json"
        original = json.loads(path.read_text(encoding="utf-8"))
        task = json.loads(json.dumps(original))
        task["tests"] = [test for test in task["tests"]
                         if not test["class"].endswith("CompactGatewayAuthorizationTest")]
        with self.assertRaises(m5_report.ReportError):
            m5_report._validate_task(task, path, repo)
        for method in (
                "missingAndInvalidTokensCannotCreateOperationsOrAdvanceControl",
                "managementPermissionRevokedBeforeSelectionCannotAdvanceControl",
                "cancellationRetainsUserBorrowUntilLatePermissionRpcDrains",
                "rpcMetadataSelectsTheRequestSessionInsteadOfTheBackgroundIdentity"):
            task = json.loads(json.dumps(original))
            suite = next(test for test in task["tests"]
                         if test["class"].endswith("CompactGatewayAuthorizationTest"))
            suite["methods"].remove(method)
            with self.subTest(missing=method), self.assertRaises(m5_report.ReportError):
                m5_report._validate_task(task, path, repo)

    def test_durable_kv_completion_cannot_omit_a_suite_or_critical_boundary(self) -> None:
        repo = Path(__file__).parents[2]
        path = repo / "testkit/cases/m5/J52.json"
        original = json.loads(path.read_text(encoding="utf-8"))
        required = {
            "HistoryGcCheckpointStoreTest": "aNewOwnerFencesOldProgressButKeepsTheConfirmedCursor",
            "HistoryGcCycleTest": "unknownDeletionCannotAdvanceTheDurableVersionCursor",
            "PhysicalGcSummaryCycleTest": "conservativePinBoundsDoNotCompleteTheRequestedTarget",
            "CompactForwarderTest": "unknownSendOutcomeNeverAllocatesAnotherAttempt",
            "CompactOwnerLaneTest": "queuedCompactRechecksOwnerAndCancellationCannotDispatchIt",
            "PhysicalGcCompletionReaderTest": "durableOlderReceiptSurvivesANewerPendingSweepAndOwnerTakeover",
            "LeaseExpiryWorkerTest": "publishesEmptyWindowsAndDoesNotDelayDueCandidates",
            "PhysicalCompactionWaiterTest": "cancellationDetachesTheRpcButRetainsAdmissionUntilTheRealReadDrains",
            "CompactGatewayTest": "physicalWaitDoesNotHoldTheOwnerLane",
            "J52PhysicalCompactRecoveryIT": "cancelledPhysicalRpcResumesAfterOwnerProcessDeathAndLogicalOnlyRegistration",
            "M5AuthenticateGatewayProcessIT": "ordinaryUserCompactViaStandbyIsDeniedWithoutPersistingWork",
        }
        m5_report._validate_task(original, path, repo)
        for class_name, method in required.items():
            for remove_suite in (False, True):
                task = json.loads(json.dumps(original))
                if remove_suite:
                    task["tests"] = [test for test in task["tests"]
                                     if not test["class"].endswith("." + class_name)]
                else:
                    suite = next(test for test in task["tests"]
                                 if test["class"].endswith("." + class_name))
                    suite["methods"].remove(method)
                with self.subTest(suite=class_name, remove_suite=remove_suite):
                    with self.assertRaises(m5_report.ReportError):
                        m5_report._validate_task(task, path, repo)

    def test_system_completion_requires_pending_drain_and_durable_reference_regressions(self) -> None:
        repo = Path(__file__).parents[2]
        path = repo / "testkit/cases/m5/J52.json"
        original = json.loads(path.read_text(encoding="utf-8"))
        required = (
            ("GcCheckpointStoreTest", "pendingPrefixSurvivesTakeoverAndCleanEofDoesNotPublishCompletion"),
            ("GcCheckpointCycleTest", "failedProducerOrCleanupCannotPublishCheckpointProgress"),
            ("HBaseSystemRecordClosureTest", "exactRootProtectionCountsAsPendingEvenAboveNumericFloors"),
            ("HBaseSystemRecordClosureTest", "unselectedInvocationProtectsRecordsUntilItsClosureIsProven"),
            ("HBaseSystemRecordRetirementIT", "retirementAcknowledgementRequiresStrongTombstoneReadbackBeforeSuccess"),
            ("GcCheckpointCycleIT", "durableCompletionNeedsAnotherSweepAfterTheReferenceChainDrains"),
        )
        m5_report._validate_task(original, path, repo)
        for class_name, method in required:
            task = json.loads(json.dumps(original))
            suite = next(test for test in task["tests"] if test["class"].endswith("." + class_name))
            suite["methods"].remove(method)
            with self.subTest(missing=method):
                with self.assertRaisesRegex(m5_report.ReportError, "required test methods are missing"):
                    m5_report._validate_task(task, path, repo)

    def test_resumable_proof_and_auxiliary_history_regressions_cannot_be_omitted(self) -> None:
        repo = Path(__file__).parents[2]
        path = repo / "testkit/cases/m5/J52.json"
        original = json.loads(path.read_text(encoding="utf-8"))
        required = {
            'GcCheckpointStoreTest': (
                'proofCursorSurvivesEncodingRefencingAndTakeoverButNotANewPlan',
                'aCompletedLowerBoundRemainsTrueWhileOtherShardsMoveToStrongerPlans',
            ),
            'HBaseSystemRecordClosureTest': (
                'orphanProofBeyondTheRowBudgetResumesAcrossWorkerRecreation',
                'retiredTargetAfterALostCheckpointCasDiscardsItsSavedProof',
                'auxiliaryDirectoryAndPageProtectTheirActualChildren',
                'auxiliaryScanIncludesTheEnvelopeOutsideTheMaximumPayload',
                'preparationPageReadBudgetStopsBeforeUnprocessedInvocationRoot',
            ),
            'PreparationClosurePageBudgetTest': (
                'readCountBudgetIsSharedAcrossInvocationRootsAndResetsForANewPage',
                'maximumReadByteBudgetIsSharedAcrossInvocationRoots',
            ),
            'HBaseSystemRecordClosureIT': (
                'auxiliaryClosureReleasesOldLeaseVersionsWhileKeepingSequenceBaselines',
            ),
            'GcCheckpointCycleTest': (
                'savedProofResumesAndOnlySuccessfulDrainCanPublishItsContinuation',
            ),
        }
        for class_name, methods in required.items():
            for method in methods:
                task = json.loads(json.dumps(original))
                suite = next(test for test in task["tests"] if test["class"].endswith("." + class_name))
                suite["methods"].remove(method)
                with self.subTest(suite=class_name, missing=method):
                    with self.assertRaisesRegex(m5_report.ReportError, "required test methods are missing"):
                        m5_report._validate_task(task, path, repo)

    def test_physical_summary_cannot_omit_its_owner_drain_and_coverage_boundaries(self) -> None:
        repo = Path(__file__).parents[2]
        path = repo / "testkit/cases/m5/J52.json"
        original = json.loads(path.read_text(encoding="utf-8"))
        required = {
            "PhysicalGcSummaryCycleTest": (
                "everyDomainAndBucketNeedsBothTargetBounds",
                "mixedOperationGenerationsCannotBeCombinedIntoASummary",
                "finalReceiptCannotPublishBeforePhysicalProducersAndCleanupDrain",
                "ownerChangeDuringFinalDrainCannotPublishWithAnOldLocalToken",
                "verifiedShardsDoNotCompleteAnRpcBeforeTheSummaryIsDurable",
                "cancellationStillDrainsTheLastReceiptButCannotPublish",
                "aLostSummaryAcknowledgementIsRecoveredFromTheDurableControlValue",
            ),
            "PhysicalGcCompletionReaderTest": ("successorSummaryMustDominateBothBoundsAndBothTopologies",),
            "PhysicalCompactionSummaryTest": ("anOperationSummaryCannotBeChangedOrRegressAfterPublication",),
            "CommitControlMessagesTest": ("physicalSummaryRoundTripsWithoutWeakeningStrictControlDecoding",),
            "HBaseCommitControlStoreTest": ("physicalSummaryCannotBeDroppedRewrittenOrPublishedTogetherWithAnOwnerChange",),
            "PhysicalGcMaintenanceCycleTest": ("historyProducersAndCleanupDrainBeforeSummaryWorkStarts",),
        }
        for class_name, methods in required.items():
            for method in methods:
                task = json.loads(json.dumps(original))
                suite = next(test for test in task["tests"] if test["class"].endswith("." + class_name))
                suite["methods"].remove(method)
                with self.subTest(suite=class_name, missing=method):
                    with self.assertRaisesRegex(m5_report.ReportError, "required test methods are missing"):
                        m5_report._validate_task(task, path, repo)

    def test_compact_task_bounds_and_durable_receipts_cannot_be_omitted(self) -> None:
        repo = Path(__file__).parents[2]
        path = repo / "testkit/cases/m5/J52.json"
        original = json.loads(path.read_text(encoding="utf-8"))
        required = {
            "SystemRecordRetirementPermitTest": (
                "compactTargetRemainsFixedAcrossPinLimitsAndLaterPublications",
                "permitRejectsNegativeCompactTargets",
            ),
            "GcCheckpointCycleTest": (
                "laterPublicationsCannotEnlargeTheSelectedCompactionTask",
                "completedTaskIsNotReopenedByLaterPublicationsOrAnOwnerTakeover",
                "releasedPinRequiresWorkBeyondTheOlderCompletedBounds",
                "anExistingWiderUnfinishedSweepKeepsItsAuthorizedBounds",
                "aCompletedReceiptCannotSkipAnotherGenerationOrAFutureOwner",
            ),
            "PhysicalGcSummaryCycleTest": (
                "durableReceiptsSurviveOwnerTakeoverAndAnUnfinishedRefence",
                "receiptsFromAFutureOwnerCannotBeSealed",
            ),
        }
        for class_name, methods in required.items():
            for method in methods:
                task = json.loads(json.dumps(original))
                suite = next(test for test in task["tests"] if test["class"].endswith("." + class_name))
                suite["methods"].remove(method)
                with self.subTest(suite=class_name, missing=method):
                    with self.assertRaisesRegex(m5_report.ReportError, "required test methods are missing"):
                        m5_report._validate_task(task, path, repo)

    def test_zero_completion_and_real_pin_rpc_cannot_be_omitted(self) -> None:
        repo = Path(__file__).parents[2]
        path = repo / "testkit/cases/m5/J52.json"
        original = json.loads(path.read_text(encoding="utf-8"))
        for class_name, method in (
                ("PhysicalGcSummaryCycleTest", "defaultZeroCountersAreNotACompletedZeroRevisionSweep"),
                ("J52PhysicalCompactIT", "physicalRpcWaitsForAnOldPinThenConfirmsEveryEligibleVersionInBothLayouts"),
                ("J52PhysicalCompactIT", "resultQueryPinKeepsPhysicalRpcWaitingUntilItsPageAndAllSystemReceiptsDrainInBothLayouts"),
                ("J52PhysicalCompactIT", "pinnedGoClientVerifiesCompactRangeAndWatchOnBothLayouts"),
                ("M5AuthenticateGatewayProcessIT", "forwardedCompactRequiresActualAdminAndRejectsRevocation"),
                ("J52HistoryCollectionIT", "boundsKeyEnumerationToOneDurableBucketInBothLayouts"),
                ("CompactForwarderTest", "logicalReceiptWaitsForPhysicalDrainAndCannotHideCleanupFailure")):
            task = json.loads(json.dumps(original))
            suite = next(test for test in task["tests"] if test["class"].endswith(class_name))
            suite["methods"].remove(method)
            with self.subTest(missing=method):
                with self.assertRaisesRegex(m5_report.ReportError, "required test methods are missing"):
                    m5_report._validate_task(task, path, repo)

    def test_runtime_profile_requires_real_physical_rpc_and_kerberos_jvm_isolation(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory)
            pom = repo / "server/pom.xml"
            pom.parent.mkdir(parents=True)
            original = (Path(__file__).parents[2] / "server/pom.xml").read_text(encoding="utf-8")
            pom.write_text(original, encoding="utf-8")
            m5_report._validate_maven_profile(repo, "server", "m5-j52-public")
            forks = "<forkCount>1</forkCount>\n              <reuseForks>false</reuseForks>\n              <runOrder>alphabetical</runOrder>"
            self.assertEqual(1, original.count(forks))
            for invalid in (
                    original.replace("**/J52PhysicalCompactIT.java", "**/MissingIT.java"),
                    original.replace("**/J52PhysicalCompactRecoveryIT.java", "**/MissingRecoveryIT.java"),
                    original.replace(forks, forks.replace("<forkCount>1</forkCount>", "<forkCount>2</forkCount>")),
                    original.replace(forks, forks.replace("<forkCount>1</forkCount>", "<forkCount>3</forkCount>")),
                    original.replace("**/M5AuthenticateGatewayProcessIT.java", "**/MissingAuthIT.java"),
                    original.replace("<reuseForks>false</reuseForks>", "")):
                pom.write_text(invalid, encoding="utf-8")
                with self.subTest(profile=invalid), self.assertRaises(m5_report.ReportError):
                    m5_report._validate_maven_profile(repo, "server", "m5-j52-public")

    def test_j52_selects_both_physical_shards_and_keeps_every_original_scenario(self) -> None:
        repo = Path(__file__).parents[2]
        path = repo / "testkit/cases/m5/J52.json"
        task = json.loads(path.read_text(encoding="utf-8"))
        suites = {entry["class"]: set(entry["methods"]) for entry in task["tests"]}
        boundary = suites["io.etcdhbase.server.J52PhysicalCompactIT"]
        recovery = suites["io.etcdhbase.server.J52PhysicalCompactRecoveryIT"]
        self.assertEqual(6, len(boundary))
        self.assertEqual({
            "standbyForwardsCompactOverMtlsAndKeepsWaitingAcrossOwnerTakeoverInBothLayouts",
            "cancelledPhysicalRpcResumesAfterOwnerProcessDeathAndLogicalOnlyRegistration",
        }, recovery)
        self.assertTrue(boundary.isdisjoint(recovery))
        _, selector = m5_report._maven_selectors(task)
        self.assertIn("J52PhysicalCompactIT#", selector)
        self.assertIn("J52PhysicalCompactRecoveryIT#", selector)
        for method in recovery:
            damaged = json.loads(json.dumps(task))
            suite = next(entry for entry in damaged["tests"]
                         if entry["class"].endswith(".J52PhysicalCompactRecoveryIT"))
            suite["methods"].remove(method)
            with self.subTest(missing=method), self.assertRaisesRegex(
                    m5_report.ReportError, "required test methods are missing"):
                m5_report._validate_task(damaged, path, repo)

    def test_j52_runner_keeps_hbase_serial_and_does_not_override_server_forks(self) -> None:
        repo = Path(__file__).parents[2]
        script = (repo / "scripts/verify/m5.sh").read_text(encoding="utf-8")
        branch = script.split('elif [[ "$task" == J52 ]]; then', 1)[1].split("\nelif ", 1)[0]
        self.assertIn("-Pm5-j52-public", branch)
        self.assertNotIn("-DforkCount", branch)
        namespace = {"m": "http://maven.apache.org/POM/4.0.0"}
        root = ET.parse(repo / "hbase/pom.xml").getroot()
        configuration = root.find(
            "m:profiles/m:profile[m:id='m5-j52-public']/m:build/m:plugins/"
            "m:plugin[m:artifactId='maven-failsafe-plugin']/m:configuration", namespace)
        self.assertEqual("1", configuration.findtext("m:forkCount", namespaces=namespace))

    def test_zero_revision_requires_no_scan_worker_and_real_nonempty_rpc_regressions(self) -> None:
        repo = Path(__file__).parents[2]
        path = repo / "testkit/cases/m5/J52.json"
        original = json.loads(path.read_text(encoding="utf-8"))
        m5_report._validate_task(original, path, repo)
        for class_name, method in (
                ("HistoryGcCycleTest", "zeroRevisionPersistsCompletionWithoutEnumeratingANonemptyBucket"),
                ("HistoryGcCycleTest", "ownerLossBeforeZeroRevisionClaimReturnsCannotPublishCompletion"),
                ("J52PhysicalCompactIT", "zeroRevisionOnANonemptyTablePersistsCompletionWithoutBusinessScansInBothLayouts"),
                ("J52PhysicalCompactIT", "eventProtectionKeepsPhysicalRpcWaitingAfterKvCompletionInBothLayouts")):
            task = json.loads(json.dumps(original))
            suite = next(test for test in task["tests"] if test["class"].endswith("." + class_name))
            suite["methods"].remove(method)
            with self.subTest(missing=method):
                with self.assertRaisesRegex(m5_report.ReportError, "required test methods are missing"):
                    m5_report._validate_task(task, path, repo)

    def test_runtime_profile_cannot_skip_or_omit_the_real_worker_integration_suite(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory)
            pom = repo / "server/pom.xml"
            pom.parent.mkdir(parents=True)
            original = (Path(__file__).parents[2] / "server/pom.xml").read_text(encoding="utf-8")
            pom.write_text(original, encoding="utf-8")
            m5_report._validate_maven_profile(repo, "server", "m5-j52-public")
            for invalid in (
                    original.replace("<skipITs>false</skipITs>", "<skipITs>true</skipITs>"),
                    original.replace("**/GcCheckpointCycleIT.java", "**/MissingIT.java")):
                with self.subTest(profile=invalid):
                    pom.write_text(invalid, encoding="utf-8")
                    with self.assertRaises(m5_report.ReportError):
                        m5_report._validate_maven_profile(repo, "server", "m5-j52-public")


class M5J53ReportTest(unittest.TestCase):
    def setUp(self) -> None:
        self.repo = Path(__file__).parents[2]
        self.path = self.repo / "testkit/cases/m5/J53.json"
        self.task = json.loads(self.path.read_text(encoding="utf-8"))

    def test_j53_gate_selects_both_lease_gc_and_import_suites(self) -> None:
        m5_report._validate_task(self.task, self.path, self.repo)
        surefire, failsafe = m5_report._maven_selectors(self.task)
        self.assertIn("LeaseExpiryCandidateGcPlannerTest", surefire.split(","))
        self.assertIn("GenerationRebuildPlanTest", surefire.split(","))
        self.assertIn("SystemRecordGcFenceTest", surefire.split(","))
        self.assertIn("RestoreRootTest", surefire.split(","))
        self.assertIn("HBaseGenerationRebuildImporterTest", surefire.split(","))
        progress = next(test for test in self.task["tests"]
                        if test["class"] == "io.etcdhbase.core.maintenance.GenerationRebuildProgressTest")
        self.assertIn("replayRejectsCompletedImportWithoutEveryCompletePlannedStream",
                      progress["methods"])
        self.assertIn("HBaseLeaseExpiryCandidateGcIT#", failsafe)
        self.assertIn("restartAfterLostRetirementAcknowledgementAdvancesThroughDurableTombstone",
                      failsafe)
        self.assertIn("J53GenerationRebuildIT#", failsafe)
        self.assertIn("rejectsOversizedSourceRowWithoutAdvancingThePageOrPublishingRoot", failsafe)
        self.assertIn("refusesToPersistRestoreRootWithPageReceiptsDifferentFromDurableProgress", failsafe)
        self.assertIn("durableProgressCasFailurePreservesTheWinningCursorAndAllowsRetry", failsafe)
        self.assertIn("resumesAfterSecondSystemPageCasFailureWithExactRowsAndNoEarlyRoot", failsafe)
        self.assertIn("resumesV4RootFromEveryDurableImportStage", failsafe)
        self.assertIn("rejectsNewSystemDomainDuringV4ResumeWithoutChangingRootOrProgress", failsafe)
        rebuild_selector = next(selector for selector in failsafe.split(",")
                                if selector.startswith("J53GenerationRebuildIT#"))
        selected_methods = set(rebuild_selector.split("#", 1)[1].split("+"))
        self.assertTrue({
            "resumesV5RootFromEveryDurableImportStage",
            "v6ProvesButDoesNotCopyActiveMarker",
            "v5ResumePreservesRootAndRejectsActiveOutsideHistoricalDomain",
        }.issubset(selected_methods))

    def test_j53_rejects_each_missing_new_restore_format_method(self) -> None:
        for missing in (
                "resumesV5RootFromEveryDurableImportStage",
                "v6ProvesButDoesNotCopyActiveMarker",
                "v5ResumePreservesRootAndRejectsActiveOutsideHistoricalDomain"):
            task = json.loads(json.dumps(self.task))
            suite = next(test for test in task["tests"]
                         if test["class"] == "io.etcdhbase.admin.J53GenerationRebuildIT")
            suite["methods"].remove(missing)
            with self.subTest(missing=missing), self.assertRaisesRegex(
                    m5_report.ReportError, "required test methods are missing"):
                m5_report._validate_task(task, self.path, self.repo)

    def test_j53_requires_the_real_admin_maven_profile(self) -> None:
        task = json.loads(json.dumps(self.task))
        task["maven_profiles"] = []
        with self.assertRaisesRegex(m5_report.ReportError, "both HBase GC and admin import profiles"):
            m5_report._validate_task(task, self.path, self.repo)

        for module in ("hbase", "admin"):
            task = json.loads(json.dumps(self.task))
            task["maven_profiles"] = [
                profile for profile in task["maven_profiles"] if profile["module"] != module]
            with self.subTest(missing_profile=module):
                with self.assertRaisesRegex(
                        m5_report.ReportError, "both HBase GC and admin import profiles"):
                    m5_report._validate_task(task, self.path, self.repo)

        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory)
            pom = repo / "admin/pom.xml"
            pom.parent.mkdir(parents=True)
            original = (self.repo / "admin/pom.xml").read_text(encoding="utf-8")
            pom.write_text(original, encoding="utf-8")
            m5_report._validate_maven_profile(repo, "admin", "m5-j53-public")
            for invalid in (
                    original.replace("<skipITs>false</skipITs>", "<skipITs>true</skipITs>"),
                    original.replace("**/J53GenerationRebuildIT.java", "**/MissingIT.java")):
                with self.subTest(profile=invalid):
                    pom.write_text(invalid, encoding="utf-8")
                    with self.assertRaises(m5_report.ReportError):
                        m5_report._validate_maven_profile(repo, "admin", "m5-j53-public")


if __name__ == "__main__":
    unittest.main()
