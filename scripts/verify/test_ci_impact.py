#!/usr/bin/env python3
"""Verify CI impact selection, fail-closed behavior, and the stable summary gate."""

from __future__ import annotations

import ast
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import textwrap
import unittest
from unittest.mock import patch
import xml.etree.ElementTree as ET


from ci_focused_tests import EXACT_STAGE_TEST_TASKS
import ci_impact_observation as observation
import ci_specialized_units as specialized_units

sys.dont_write_bytecode = True
ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location("ci_impact", ROOT / "scripts/verify/ci_impact.py")
CI_IMPACT = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(CI_IMPACT)
JDK_SPEC = importlib.util.spec_from_file_location(
    "download_locked_jdk", ROOT / "scripts/dev/download-locked-jdk.py")
LOCKED_JDK = importlib.util.module_from_spec(JDK_SPEC)
JDK_SPEC.loader.exec_module(LOCKED_JDK)
PUBLIC_POLICY_SPEC = importlib.util.spec_from_file_location(
    "public_build_policy", ROOT / "scripts/verify/public-build-policy.py")
PUBLIC_BUILD_POLICY = importlib.util.module_from_spec(PUBLIC_POLICY_SPEC)
PUBLIC_POLICY_SPEC.loader.exec_module(PUBLIC_BUILD_POLICY)


def summary_selection(groups, docs=False):
    return {
        "groups": groups,
        "full": groups == list(CI_IMPACT.WORKFLOW_GROUPS),
        "tasks": {
            stage: list(tasks) if stage in groups else []
            for stage, tasks in CI_IMPACT.STAGE_TASKS.items()
        },
        "workflow_task_inputs": {
            stage: list(tasks) if stage in groups else []
            for stage, tasks in CI_IMPACT.STAGE_TASKS.items()
        },
        "modules": CI_IMPACT._maven_modules_for_groups(groups),
        "maven": any(group in CI_IMPACT.MAVEN_GROUPS for group in groups),
        "docs": docs,
        "stage_valid": True,
    }


def summary_selection_for_paths(paths):
    selection = CI_IMPACT.classify_paths(paths)
    selection.update({
        "stage": "",
        "final_task": "",
        "candidate_sha": "",
        "stage_valid": True,
        "workflow_task_inputs": {
            stage: list(task_ids) for stage, task_ids in selection["tasks"].items()
        },
    })
    return selection


def completed_group_statuses(groups, shared_units):
    return {
        "maven-dependencies": (
            "success" if any(group in CI_IMPACT.MAVEN_GROUPS for group in groups) else "skipped"
        ),
        "shared-unit-tests": shared_units,
        "focused-java-tests": "skipped",
        "docs-validation": "skipped",
        **{group: "success" if group in groups else "skipped" for group in CI_IMPACT.WORKFLOW_GROUPS},
    }


def registered_m5_integration_consumers():
    consumers = {}
    for path in (ROOT / "testkit/cases/m5").glob("*.json"):
        task = json.loads(path.read_text(encoding="utf-8"))
        for entry in task.get("tests", []):
            if entry["kind"] != "failsafe":
                continue
            source = f"{entry['module']}/src/test/java/{entry['class'].replace('.', '/')}.java"
            consumers.setdefault(source, set()).add(task["task"])
    return consumers


R4_DEPENDENCY_PATHS = (
    "grpc/src/main/java/io/etcdhbase/grpc/RequestCompletionRecorder.java",
    "core/src/main/java/io/etcdhbase/core/scan/PointResult.java",
    "scripts/dev/admin-command.sh",
    "scripts/verify/j05.sh",
    "scripts/verify/j08.sh",
    "scripts/verify/j36-proof.sh",
    "scripts/verify/j53_1.sh",
    "scripts/verify/j56_kubernetes_chart.py",
)


class PublicBuildOrchestrationPolicyTest(unittest.TestCase):
    def test_policy_accepts_extensible_stage_inputs_and_candidate_gate(self):
        result = PUBLIC_BUILD_POLICY.ci_orchestration_policy(ROOT)
        self.assertTrue(result["stage_candidate_gate"])

    def test_policy_rejects_missing_candidate_gate_summary_dependency(self):
        workflow = (ROOT / PUBLIC_BUILD_POLICY.MAVEN_ORCHESTRATION).read_text(encoding="utf-8")
        damaged = workflow.replace("      - stage-candidate-gate\n", "", 1)
        self.assertNotEqual(workflow, damaged)
        with self.assertRaises(ValueError):
            PUBLIC_BUILD_POLICY.ci_orchestration_policy(ROOT, damaged)

    def test_policy_rejects_selection_without_candidate_gate_dependency(self):
        workflow = (ROOT / PUBLIC_BUILD_POLICY.MAVEN_ORCHESTRATION).read_text(encoding="utf-8")
        damaged = workflow.replace(
            "    needs: [stage-candidate-gate]\n", "    needs: []\n", 1)
        self.assertNotEqual(workflow, damaged)
        with self.assertRaises(ValueError):
            PUBLIC_BUILD_POLICY.ci_orchestration_policy(ROOT, damaged)


    def test_policy_rejects_new_pr_entrypoint_in_either_workflow_extension(self):
        with tempfile.TemporaryDirectory() as directory:
            workflow_dir = Path(directory)
            for suffix, event in (
                (".yml", "on:\n  push:\n\n  pull_request:\n"),
                (".yaml", "'on': [workflow_dispatch, pull_request_target]\n"),
            ):
                with self.subTest(suffix=suffix):
                    workflow = workflow_dir / f"new-check{suffix}"
                    workflow.write_text("name: New check\n" + event + "jobs: {}\n")
                    with self.assertRaisesRegex(ValueError, "must register PR checks through ci.yml"):
                        PUBLIC_BUILD_POLICY.require_single_pr_entrypoint(workflow_dir)
                    workflow.unlink()


class ImpactSelectionTest(unittest.TestCase):
    def test_pr_check_selection_preserves_paths_and_target_branches(self):
        cases = (
            ("main", ["docs/usage.md"], {"j59-1-public-build", "j59-3-e2e"}),
            ("main", ["scripts/verify/ci_impact.py"],
             {"ci-focused-regression", "j59-1-public-build", "j59-3-e2e"}),
            ("release", ["scripts/verify/ci_impact.py"], set()),
            ("release", ["server/src/main/Example.java"], {"j58-5-default-isolation"}),
            ("release", ["examples/lib/pom.xml"], {"j58-5-default-isolation"}),
            ("release", ["server/src-alternate/Example.java"], set()),
            ("release", None, {"j58-5-default-isolation"}),
        )
        for target, paths, selected in cases:
            with self.subTest(target=target, paths=paths):
                self.assertEqual(selected, set(CI_IMPACT.select_pr_checks(target, paths)))

    def test_selected_pr_check_failure_fails_the_summary(self):
        selection = {"groups": [], "maven": False, "docs": False, "pr_checks": ["j59-3-e2e"]}
        statuses = dict.fromkeys((*CI_IMPACT.WORKFLOW_GROUPS, *CI_IMPACT.PR_CHECKS), "skipped")
        statuses.update({
            "maven-dependencies": "skipped",
            "shared-unit-tests": "skipped",
            "docs-validation": "skipped",
            "j59-3-e2e": "success",
        })
        self.assertEqual([], CI_IMPACT._validate_result_statuses([], selection, statuses))
        statuses["j59-3-e2e"] = "failure"
        self.assertEqual(
            ["j59-3-e2e: expected success, received failure"],
            CI_IMPACT._validate_result_statuses([], selection, statuses),
        )

    def test_markdown_only_change_runs_document_validation(self):
        selection = CI_IMPACT.classify_paths(("README.md", "docs/build/j09-public-delivery.md"))
        self.assertEqual([], selection["groups"])
        self.assertFalse(selection["maven"])
        self.assertTrue(selection["docs"])
        self.assertFalse(selection["full"])

    def test_markdown_inside_build_paths_remains_document_only(self):
        selection = CI_IMPACT.classify_paths((".github/workflows/README.md",))
        self.assertEqual([], selection["groups"])
        self.assertTrue(selection["docs"])
        self.assertFalse(selection["full"])

    def test_watch_code_selects_complete_m4_regression(self):
        selection = CI_IMPACT.classify_paths((
            "core/src/main/java/io/etcdhbase/core/lease/LeaseTimeRules.java",
        ))
        self.assertEqual(["m4"], selection["groups"])
        self.assertTrue(selection["maven"])
        self.assertFalse(selection["full"])

    def test_protocol_and_clients_select_both_ends_and_affected_watch_regression(self):
        cases = (
            ("protocol/src/main/proto/etcdserverpb/rpc.proto",
             ["j03", "j04", "j06", "j07", "j23", "j24", "m3", "m4", "m5"]),
            ("grpc/src/main/java/io/etcdhbase/grpc/service/WatchService.java",
             ["j03", "j04", "j06", "j07", "j23", "j24", "m3", "m4", "m5"]),
            ("testkit/go/internal/wire/probe.go", ["j03", "j06", "j07", "m3", "m4", "m5"]),
        )
        for path, expected in cases:
            with self.subTest(path=path):
                self.assertEqual(expected, CI_IMPACT.classify_paths((path,))["groups"])

    def test_request_scope_changes_select_authentication_regression(self):
        selection = CI_IMPACT.classify_paths((
            "core/src/main/java/io/etcdhbase/core/request/RequestScope.java",
        ))
        self.assertEqual(["j06", "m4", "m5"], selection["groups"])

    def test_java_contract_tests_select_the_spi_contract_stage(self):
        selection = CI_IMPACT.classify_paths((
            "testkit/src/test/java/io/etcdhbase/testkit/contract/IdentityProviderContractTest.java",
        ))
        self.assertEqual(["j08"], selection["groups"])

    def test_m3_testkit_change_selects_m3(self):
        selection = CI_IMPACT.classify_paths(("testkit/go/internal/scenario/m3_txn.go",))
        self.assertEqual(["m3"], selection["groups"])
        self.assertFalse(selection["full"])

    def test_scan_dependencies_select_all_dependent_stages(self):
        selection = CI_IMPACT.classify_paths((
            "core/src/main/java/io/etcdhbase/core/scan/ScanScheduler.java",
        ))
        self.assertEqual(["j10", "j11", "m1", "m3", "m4", "m5"], selection["groups"])

    def test_j57_commit_page_changes_select_m5_and_register_both_page_suites(self):
        changed_sources = (
            "core/src/main/java/io/etcdhbase/core/commit/PagedWorksetIndex.java",
            "core/src/main/java/io/etcdhbase/core/commit/SystemRecordPage.java",
        )
        for path in changed_sources:
            with self.subTest(path=path):
                selection = CI_IMPACT.classify_paths((path,))
                self.assertTrue(selection["full"])
                self.assertIn("m5", selection["groups"])
                self.assertEqual(CI_IMPACT.STAGE_TASKS["m5"], selection["tasks"]["m5"])

        task = json.loads((ROOT / "testkit/cases/m5/J52.json").read_text(encoding="utf-8"))
        registered = {entry["class"]: set(entry["methods"]) for entry in task["tests"]}
        expected = {
            "io.etcdhbase.core.commit.PagedWorksetIndexTest": {
                "pagesLargeOperationAndReadsOnlyCompletedBucketKeyOrder",
                "incompleteOperationNeverChangesTheCommittedRootAndFailureFencesTheAttempt",
                "detectsCorruptPagesAndDoesNotReuseAnotherTransaction",
                "durableStartPreventsBlindReplayOfAnUnfinishedInvocation",
                "laterCompletedOperationReplacesOneKeyButKeepsAllEventOrdinals",
                "cancelledCursorFutureDoesNotReleaseItsInFlightReadOrSuppressFailure",
            },
            "io.etcdhbase.core.commit.SystemRecordPageTest": {
                "preservesStorageOrderForLengthFramedIdentities",
                "rejectsDuplicateIdentitiesRegardlessOfStorageEncoding",
            },
        }
        for class_name, methods in expected.items():
            with self.subTest(class_name=class_name):
                self.assertTrue(methods.issubset(registered.get(class_name, set())))

    def test_admin_backup_paths_select_the_registered_admin_module_checks(self):
        selection = CI_IMPACT.classify_paths((
            "admin/src/main/java/io/etcdhbase/admin/backup/BackupManifest.java",
            "admin/src/test/java/io/etcdhbase/admin/backup/BackupManifestJsonReaderTest.java",
            "docs/admin/j57-backup-plan-status.md",
        ))
        self.assertEqual(["m5", "j57-backup"], selection["groups"])
        self.assertEqual(["J57"], selection["tasks"]["m5"])
        self.assertIn("admin", selection["modules"])
        self.assertTrue(selection["docs"])
        self.assertFalse(selection["full"])

    def test_j57_backup_cli_has_a_separate_gate_and_unregistered_sources_fail_closed(self):
        selection = CI_IMPACT.classify_paths(("scripts/dev/admin-command.sh",))
        self.assertEqual(["j09", "m3", "j57-backup"], selection["groups"])
        self.assertNotIn("j57-backup", CI_IMPACT.STAGE_TASKS["m5"])
        self.assertEqual(("J57.1",), CI_IMPACT.WORKFLOW_TASK_REGISTRY["j57-backup"])

        unregistered_backup_source = CI_IMPACT.classify_paths((
            "admin/src/main/java/io/etcdhbase/admin/backup/BackupSnapshotCoordinator.java",
        ))
        self.assertTrue(unregistered_backup_source["full"])
        self.assertEqual("unrecognized-path", unregistered_backup_source["reason"])

    def test_shared_specialized_unit_policy_requires_all_consumers(self):
        path = "scripts/verify/ci_specialized_units.py"
        selection = summary_selection_for_paths((path,))
        self.assertTrue(selection["full"])
        self.assertEqual(list(CI_IMPACT.WORKFLOW_GROUPS), selection["groups"])
        self.assertEqual(CI_IMPACT.ALL_MAVEN_MODULES, selection["modules"])
        self.assertEqual(CI_IMPACT.STAGE_TASKS, selection["tasks"])
        self.assertTrue(selection["maven"])

        statuses = completed_group_statuses(selection["groups"], "skipped")
        self.assertEqual([], CI_IMPACT.validate_results("success", selection, statuses))
        for consumer in ("j05", "j57-backup"):
            for result in (None, "failure"):
                with self.subTest(consumer=consumer, result=result):
                    invalid = statuses.copy()
                    if result is None:
                        invalid.pop(consumer)
                    else:
                        invalid[consumer] = result
                    self.assertIn(f"{consumer}: expected success, received {result or 'missing'}",
                                  CI_IMPACT.validate_results("success", selection, invalid))

    def test_task_specific_scripts_and_chart_use_registered_checks(self):
        cases = (
            ("scripts/verify/m5-report.py", ["m5"], True),
            ("scripts/verify/j09-locked.py", ["m5"], True),
            ("scripts/verify/j57-backup.sh", ["j57-backup"], True),
            ("scripts/dev/admin-package.sh", ["j09", "m3", "j57-backup"], True),
            ("scripts/verify/storage-validation.sh", ["j11", "m1"], True),
            ("scripts/verify/report-index.py", ["j09"], False),
            ("deploy/kubernetes/templates/deployment.yaml", ["j56-kubernetes"], False),
            ("scripts/verify/j56_kubernetes_chart.py", ["j56-kubernetes"], False),
            (".github/workflows/j56-kubernetes.yml", ["j56-kubernetes"], False),
        )
        for path, expected_groups, expected_maven in cases:
            with self.subTest(path=path):
                selection = CI_IMPACT.classify_paths((path,))
                self.assertEqual(expected_groups, selection["groups"])
                self.assertEqual(expected_maven, selection["maven"])
                self.assertFalse(selection["full"])
        self.assertTrue(CI_IMPACT.classify_paths(("scripts/verify/ci_impact.py",))["full"])
        for shared_script in (
            "scripts/dev/go-j03.sh",
            "scripts/verify/evidence.py",
            "scripts/verify/j06-source.py",
            "scripts/verify/m0-spi.py",
            "scripts/verify/public-build-policy.py",
            "scripts/verify/test_evidence.py",
        ):
            with self.subTest(shared_script=shared_script):
                self.assertTrue(CI_IMPACT.classify_paths((shared_script,))["full"])
        chart_workflow = (ROOT / ".github/workflows/j56-kubernetes.yml").read_text(encoding="utf-8")
        self.assertIn("  workflow_call:", chart_workflow)
        self.assertNotIn("  workflow_dispatch:", chart_workflow)
        self.assertNotIn("  pull_request:", chart_workflow)

    def test_dynamic_owner_forwarding_it_selects_the_j54_gate(self):
        path = "server/src/test/java/io/etcdhbase/server/DynamicOwnerForwardingIT.java"
        self.assertTrue((ROOT / path).is_file())
        with patch.object(CI_IMPACT, "git_changed_paths", return_value=[path]):
            selection = CI_IMPACT.classify_event("pull_request", "a" * 40, "b" * 40)

        self.assertEqual(["m5"], selection["groups"])
        self.assertEqual(["J54"], selection["tasks"]["m5"])
        self.assertEqual([], selection["tasks"]["m3"])
        self.assertEqual([], selection["tasks"]["m4"])
        self.assertTrue(selection["maven"])
        self.assertFalse(selection["full"])

    def test_j57_1_group_executes_the_packaged_plan_status_commands(self):
        workflow = (ROOT / ".github/workflows/j57-backup.yml").read_text(encoding="utf-8")
        script = (ROOT / "scripts/verify/j57-backup.sh").read_text(encoding="utf-8")
        self.assertIn("bash scripts/verify/j57-backup.sh", workflow)
        self.assertIn("J57_STATUS_UNITS_ONLY: ${{ inputs.status_units_only }}", workflow)
        self.assertIn("set -- clean -Pj57-admin-units", script)
        self.assertEqual(1, script.count('build_admin_package "$ROOT"'))
        self.assertEqual(2, script.count('run_packaged_admin_command "$ROOT" false'))
        self.assertLess(script.index('build_admin_package "$ROOT"'), script.index('PLAN_OUTPUT='))
        self.assertIn("io.etcdhbase.admin.backup.BackupPlanCommand", script)
        self.assertIn("io.etcdhbase.admin.backup.BackupStatusCommand", script)
        self.assertIn("checkpoint_state: NOT_CREATED", script)
        self.assertIn("checkpoint_state: NOT_READ", script)
        self.assertIn("artifact_contents: NOT_VERIFIED", script)
        self.assertIn("consistent_cut: NOT_ESTABLISHED", script)

    def test_document_and_code_changes_union_their_checks(self):
        selection = CI_IMPACT.classify_paths((
            "docs/testing/m4-stage-acceptance-report.md",
            "config/examples/m4/watch.yaml",
        ))
        self.assertEqual(["m4"], selection["groups"])
        self.assertTrue(selection["docs"])


class M5TestImpactSelectionTest(unittest.TestCase):
    def test_documented_test_tasks_match_the_selector_mapping(self):
        document = (ROOT / "docs/build/ci-impact-matrix.md").read_text(encoding="utf-8")
        header = "| Java 测试路径 | M5 任务 |"
        expected = "\n".join([
            header,
            "| --- | --- |",
            *(f"| `{path}` | {'、'.join(tasks)} |"
              for path, tasks in CI_IMPACT.M5_TEST_TASKS.items()),
        ])
        tables = [block for block in document.split("\n\n") if block.startswith(header)]
        self.assertEqual([expected], tables, "sync the M5 test table with M5_TEST_TASKS")

    def test_reviewed_test_paths_select_every_registered_consumer(self):
        consumers = registered_m5_integration_consumers()
        for path, tasks in CI_IMPACT.M5_TEST_TASKS.items():
            with self.subTest(path=path):
                self.assertTrue((ROOT / path).is_file(), "remove stale path mappings on deletion")
                self.assertEqual(consumers[path], set(tasks))
                selection = CI_IMPACT.classify_paths((path,))
                self.assertFalse(selection["full"])
                self.assertEqual(["m5"], selection["groups"])
                self.assertEqual(list(tasks), selection["tasks"]["m5"])
                self.assertEqual([], selection["tasks"]["m3"])
                self.assertEqual([], selection["tasks"]["m4"])
                self.assertTrue(selection["maven"])
                self.assertEqual(CI_IMPACT.ALL_MAVEN_MODULES, selection["modules"])

    def test_reviewed_tests_are_in_their_consuming_maven_profiles(self):
        namespace = {"m": "http://maven.apache.org/POM/4.0.0"}
        includes_path = (
            "m:build/m:plugins/m:plugin[m:artifactId='maven-failsafe-plugin']/"
            "m:configuration/m:includes/m:include"
        )
        for path, tasks in CI_IMPACT.M5_TEST_TASKS.items():
            module = Path(path).parts[0]
            pom = ET.parse(ROOT / module / "pom.xml").getroot()
            expected_profiles = {f"m5-{task.lower()}-public" for task in tasks}
            consuming_profiles = set()
            for profile in pom.findall("m:profiles/m:profile", namespace):
                includes = {element.text for element in profile.findall(includes_path, namespace)}
                if f"**/{Path(path).name}" in includes:
                    consuming_profiles.add(profile.findtext("m:id", namespaces=namespace))
            with self.subTest(path=path):
                self.assertEqual(expected_profiles, consuming_profiles)

    def test_mapped_tests_have_no_direct_verification_script_consumers(self):
        for script in (ROOT / "scripts/verify").glob("*.sh"):
            content = script.read_text(encoding="utf-8")
            for path in CI_IMPACT.M5_TEST_TASKS:
                with self.subTest(script=script.name, path=path):
                    self.assertNotRegex(content, rf"\b{re.escape(Path(path).stem)}\b")

    def test_multiple_test_changes_union_tasks_and_keep_document_validation(self):
        selection = CI_IMPACT.classify_paths((
            "server/src/test/java/io/etcdhbase/server/J54MemberDirectorySyncIT.java",
            "hbase/src/test/java/io/etcdhbase/hbase/storage/J52HistoryCollectionIT.java",
            "docs/build/ci-impact-matrix.md",
        ))
        self.assertEqual(["m5"], selection["groups"])
        self.assertEqual(["J52", "J54"], selection["tasks"]["m5"])
        self.assertTrue(selection["docs"])
        self.assertFalse(selection["full"])

    def test_shared_binding_test_selects_both_authentication_and_directory_tasks(self):
        selection = CI_IMPACT.classify_paths((
            "server/src/test/java/io/etcdhbase/server/membership/DeploymentBindingLifecycleIT.java",
        ))
        self.assertEqual(["m5"], selection["groups"])
        self.assertEqual(["J50", "J54"], selection["tasks"]["m5"])

    def test_shared_helpers_cross_stage_tests_and_unknown_paths_keep_full_fallback(self):
        broader_paths = (
            "server/src/test/java/io/etcdhbase/server/M5AuthenticateGatewayProcessIT.java",
            "server/src/test/java/io/etcdhbase/server/J52PhysicalRuntimeProcess.java",
            "hbase/src/test/java/io/etcdhbase/hbase/storage/M1TestEnvironment.java",
            "hbase/src/test/java/io/etcdhbase/hbase/storage/HBaseMaintenanceAlarmStoreIT.java",
            "server/src/test/java/io/etcdhbase/server/M5MaintenanceAlarmSourceIT.java",
            "server/src/test/java/io/etcdhbase/server/commit/EventBackfillPublicationIT.java",
            "hbase/src/main/java/io/etcdhbase/hbase/storage/HBaseCommitControlStore.java",
            "server/src/main/java/io/etcdhbase/server/commit/OwnerForwardingRuntime.java",
            "server/src/test/java/io/etcdhbase/server/RenamedDirectorySyncIT.java",
            "pom.xml",
        )
        for path in broader_paths:
            with self.subTest(path=path):
                selection = CI_IMPACT.classify_paths((
                    "server/src/test/java/io/etcdhbase/server/J54MemberDirectorySyncIT.java", path,
                ))
                self.assertTrue(selection["full"])
                self.assertEqual(list(CI_IMPACT.WORKFLOW_GROUPS), selection["groups"])

    def test_shared_m5_runner_change_keeps_every_m5_task(self):
        selection = CI_IMPACT.classify_paths((
            "server/src/test/java/io/etcdhbase/server/J54MemberDirectorySyncIT.java",
            "scripts/verify/m5.sh",
        ))
        self.assertEqual(["m5"], selection["groups"])
        self.assertEqual(CI_IMPACT.STAGE_TASKS["m5"], selection["tasks"]["m5"])

class FocusedSelectionTest(unittest.TestCase):
    WATCH_STORAGE_AUDIT_FIXTURE_DIGEST = "9fd261cf67d8bb852f8ec56d0ac253aa573f537e29d45b52d7e81a56c6d9c8ac"
    SERVER_TESTS = "server/src/test/java/io/etcdhbase/server"
    OWNER_IMPLEMENTATION = "server/src/main/java/io/etcdhbase/server/commit/OwnerForwardingRuntime.java"
    OWNER_CONTRACT = "core/src/main/java/io/etcdhbase/core/commit/OwnerForwarding.java"
    UNIT_TEST_PATH = f"{SERVER_TESTS}/commit/DynamicOwnerForwardingTest.java"
    CONTRACT_TEST_PATH = f"{SERVER_TESTS}/DynamicOwnerForwardingIT.java"

    def candidate(self, paths):
        with patch.object(CI_IMPACT, "git_changed_paths", return_value=paths):
            return CI_IMPACT.classify_event("pull_request", "a" * 40, "b" * 40)

    def test_production_change_keeps_original_plan_even_when_index_is_available(self):
        checkout = self.git(ROOT, "rev-parse", "HEAD")
        with tempfile.TemporaryDirectory() as directory:
            index = Path(directory) / "dependencies"
            index.write_text(json.dumps({
                "schema": 1, "kind": "dependencies", "checkout": checkout,
                "sources": {self.OWNER_CONTRACT: [self.UNIT_TEST_PATH]},
            }))
            with patch.dict("os.environ", {"CI_JAVA_DEPENDENCIES": str(index)}):
                with patch.object(CI_IMPACT, "git_changed_paths", return_value=[self.OWNER_CONTRACT]):
                    selection = CI_IMPACT.classify_event("pull_request", checkout, checkout)
        self.assertTrue(selection["full"])
        self.assertNotIn("focused_tests", selection)
        self.assertEqual([], selection["packaged_tests"])

    def test_observation_uses_both_indexes_without_changing_the_gate(self):
        production = self.OWNER_CONTRACT
        with tempfile.TemporaryDirectory() as directory:
            files = [Path(directory) / name for name in ("base", "checkout")]
            for index, (sha, test) in enumerate(zip(
                ("a" * 40, "b" * 40), (self.UNIT_TEST_PATH, self.CONTRACT_TEST_PATH),
            )):
                files[index].write_text(json.dumps({
                    "schema": 1, "kind": "dependencies", "checkout": sha,
                    "sources": {production: [test]},
                }))
            with patch.object(observation, "git_checkout", return_value="b" * 40), patch.object(
                observation, "git_changed_paths", return_value=[production, "pom.xml"],
            ), patch.object(observation.subprocess, "check_output", return_value="a" * 40), patch.object(
                CI_IMPACT, "git_changed_paths", return_value=[production, "pom.xml"],
            ):
                result = observation.observe(ROOT, "a" * 40, "b" * 40, *files)
        self.assertEqual({"merge_base": "loaded", "checkout": "loaded"}, result["index_status"])
        self.assertTrue(result["active_plan"]["full"])
        self.assertNotIn("focused_tests", result["active_plan"])
        self.assertEqual({"surefire", "failsafe"},
                         {candidate["runner"] for candidate in result["indexed_candidates"]})
        self.assertEqual([production, "pom.xml"], [entry["path"] for entry in result["changed_paths"]])
        registered_tasks = {candidate["runner"]: candidate["registered_tasks"]
                            for candidate in result["indexed_candidates"]}
        self.assertEqual([], registered_tasks["surefire"])
        self.assertEqual([{"group": "m5", "task": "J54"}], registered_tasks["failsafe"])

    def test_observed_service_loader_consumers_do_not_shrink_the_production_gate(self):
        from ci_test_index import dependent_tests, service_loader_edges

        service = "io.etcdhbase.spi.identity.BackendIdentityProviderFactory"
        provider = "io.etcdhbase.server.identity.HBaseBackendIdentityProviderFactory"
        unregistered = "io.etcdhbase.server.identity.UnregisteredFactory"
        path = f"server/src/main/java/{provider.replace('.', '/')}.java"
        consumer = "io.etcdhbase.server.identity.BackendIdentityProviderTckTest"
        reverse = {service: {consumer}}
        suites = {consumer: {f"{self.SERVER_TESTS}/identity/BackendIdentityProviderTckTest.java"}}
        self.assertEqual(set(), dependent_tests(provider, reverse, suites))
        service_loader_edges(ROOT, {"server"}, {provider, unregistered}, reverse)
        self.assertEqual(suites[consumer], dependent_tests(provider, reverse, suites))
        self.assertEqual(set(), dependent_tests(unregistered, reverse, suites))
        self.assertTrue(self.candidate([path])["full"])

    def test_observation_distinguishes_empty_unsafe_and_wrong_checkout_inputs(self):
        with tempfile.TemporaryDirectory() as directory:
            index = Path(directory) / "index.json"
            payload = {
                "schema": 1, "kind": "dependencies", "checkout": "a" * 40,
                "sources": {self.OWNER_CONTRACT: ["../outside.java"]},
            }
            index.write_text(json.dumps(payload))
            self.assertEqual(({}, "wrong-version-or-checkout"), observation.read_index(index, "b" * 40))
            self.assertEqual(({}, "invalid-map"), observation.read_index(index, "a" * 40))
            payload["sources"] = {self.OWNER_CONTRACT: []}
            index.write_text(json.dumps(payload))
            mapping, status = observation.read_index(index, "a" * 40)
        self.assertEqual("loaded", status)
        result = observation.explain_paths(ROOT, [self.OWNER_CONTRACT], {}, mapping)
        self.assertEqual([self.OWNER_CONTRACT], result["empty_or_missing_index_paths"])
        self.assertEqual([], result["indexed_candidates"])

    def test_missing_index_keeps_legacy_coverage(self):
        with patch.dict("os.environ", {"CI_JAVA_DEPENDENCIES": "", "CI_JAVA_COVERAGE": ""}):
            selection = self.candidate([self.OWNER_CONTRACT])
        self.assertTrue(selection["full"])
        self.assertNotIn("focused_tests", selection)

    def test_test_classes_used_as_fixtures_keep_existing_validation(self):
        paths = (
            "core/src/test/java/io/etcdhbase/core/maintenance/GenerationRebuildPlanTest.java",
            "server/src/test/java/io/etcdhbase/server/config/RuntimeConfigurationFixtures.java",
        )
        for path in paths:
            with self.subTest(path=path):
                selection = self.candidate([path])
                self.assertTrue(selection["full"])
                self.assertIn("j09", selection["groups"])
                self.assertNotIn("focused_tests", selection)

    def test_test_bodies_are_selectable_after_shared_fixture_extraction(self):
        paths = (
            "server/src/test/java/io/etcdhbase/server/config/RuntimeConfigurationLoaderTest.java",
            "core/src/test/java/io/etcdhbase/core/scan/SortedMergeCursorTest.java",
            "core/src/test/java/io/etcdhbase/core/scan/ExistsExecutorTest.java",
            "admin/src/test/java/io/etcdhbase/admin/M3TableGroupPlanTest.java",
            "admin/src/test/java/io/etcdhbase/admin/backup/BackupSnapshotExportTest.java",
        )
        for path in paths:
            with self.subTest(path=path):
                selection = self.candidate([path])
                self.assertEqual([], selection["groups"])
                self.assertEqual(1, len(selection["focused_tests"]))
                self.assertEqual("changed-test", selection["focused_tests"][0]["reason"])

    def test_same_simple_unit_test_names_in_other_packages_do_not_expand_the_gate(self):
        paths = (
            "spi/src/test/java/io/etcdhbase/spi/identity/BackendIdentityProviderFactoryTest.java",
            f"{self.SERVER_TESTS}/BackendIdentityProviderFactoryTest.java",
        )
        for path in paths:
            with self.subTest(path=path):
                selection = self.candidate([path])
                self.assertEqual([], selection["groups"])
                self.assertEqual([path.split("/", 1)[0]], [
                    test["module"] for test in selection["focused_tests"]
                ])

    def test_scan_fixture_edit_keeps_all_existing_consumers(self):
        fixture = "core/src/test/java/io/etcdhbase/core/scan/ScanFixtures.java"
        expected = CI_IMPACT.classify_paths((fixture,))
        self.assertEqual(["j10", "j11", "m1", "m3", "m4", "m5"], expected["groups"])
        self.assertEqual(expected["groups"], self.candidate([fixture])["groups"])

    def test_fixture_changes_include_transitive_consumers_and_fall_back_for_it(self):
        fixture = "core/src/test/java/io/etcdhbase/core/scan/ScanFixtures.java"
        intermediary = "core/src/test/java/io/etcdhbase/core/scan/ScanRecordFixture.java"
        test_path = "core/src/test/java/io/etcdhbase/core/scan/ScanConsumerTest.java"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.git(root, "init", "--quiet")
            self.git(root, "config", "user.name", "CI fixture")
            self.git(root, "config", "user.email", "fixture@example.invalid")
            module_header = '<project xmlns="http://maven.apache.org/POM/4.0.0">'
            (root / "pom.xml").write_text(module_header + "<modules><module>core</module></modules></project>")
            (root / fixture).parent.mkdir(parents=True)
            (root / "core/pom.xml").write_text(module_header + "</project>")
            (root / fixture).write_text("final class ScanFixtures {}\n")
            (root / intermediary).write_text("final class ScanRecordFixture { ScanFixtures fixture; }\n")
            (root / test_path).write_text(
                "package io.etcdhbase.core.scan;\n"
                "class ScanConsumerTest {\n  @Test void usesFixture() { new ScanRecordFixture(); }\n}\n"
            )
            self.git(root, "add", ".")
            self.git(root, "commit", "--quiet", "-m", "fixture and test")
            base = self.git(root, "rev-parse", "HEAD")
            with patch("ci_focused_tests.SCOPABLE_TEST_FIXTURES", {fixture, intermediary}):
                (root / fixture).write_text("final class ScanFixtures { int count; }\n")
                self.git(root, "commit", "--quiet", "-am", "edit fixture")
                head = self.git(root, "rev-parse", "HEAD")
                selection = CI_IMPACT.classify_event("pull_request", base, head, root=root)
                self.assertEqual([], selection["groups"])
                self.assertEqual(["io.etcdhbase.core.scan.ScanConsumerTest"],
                                 [test["classname"] for test in selection["focused_tests"]])
                self.assertFalse(CI_IMPACT.classify_event("merge_group", base, head, root=root)
                                 .get("focused_tests"))

                self.git(root, "switch", "--detach", "--quiet", base)
                integration = (root / test_path).with_name("ScanConsumerIT.java")
                integration.write_text((root / test_path).read_text().replace("ScanConsumerTest", "ScanConsumerIT"))
                self.git(root, "add", ".")
                self.git(root, "commit", "--quiet", "-m", "record integration consumer")
                base_with_it = self.git(root, "rev-parse", "HEAD")
                (root / fixture).write_text("final class ScanFixtures { int count; }\n")
                self.git(root, "commit", "--quiet", "-am", "edit fixture")
                head = self.git(root, "rev-parse", "HEAD")
                selection = CI_IMPACT.classify_event("pull_request", base_with_it, head, root=root)
                self.assertIn("m3", selection["groups"])
                self.assertNotIn("focused_tests", selection)

    def test_server_schema_routes_to_reader_contract_and_retains_mixed_fallback(self):
        schema_path = "config/schema/server.schema.json"
        self.assertTrue(self.candidate([schema_path])["full"])
        with patch.object(CI_IMPACT, "single_modified_path", return_value=True):
            self.assertEqual(["j06"], self.candidate([schema_path])["groups"])
            self.assertIn("server", self.candidate([schema_path])["modules"])
        self.assertTrue(self.candidate([schema_path, "pom.xml"])["full"])
        self.assertTrue(self.candidate(["config/schema/bootstrap-plan-input.schema.json"])["full"])

    def test_path_explanation_keeps_all_independent_fallback_reasons(self):
        test_path = f"{self.SERVER_TESTS}/M3SortComparisonIT.java"
        paths = ["pom.xml", self.OWNER_IMPLEMENTATION, test_path, "README.md"]
        plan = self.candidate(paths)
        self.assertTrue(plan["full"])
        decisions = {decision["path"]: decision for decision in plan["changed_path_decisions"]}
        self.assertEqual("build-ci-or-high-risk-change", decisions["pom.xml"]["reason"])
        self.assertEqual("unrecognized-path", decisions[self.OWNER_IMPLEMENTATION]["reason"])
        self.assertEqual(["m3/J35"], decisions[test_path]["checks"])
        self.assertEqual("documentation-only", decisions["README.md"]["reason"])

    def test_exact_stage_suites_keep_every_registered_runner(self):
        suites = {
            "M3SortComparisonIT": ("m3", ["J35"]),
            "M3NestedRpcIT": ("m3", ["J32"]),
            "M3HistoryRpcIT": ("m3", ["J28.2"]),
            "M3RangeRpcIT": ("m3", ["J34", "J35"]),
            "M3RangeComparisonIT": ("m3", ["J34", "J35"]),
            "M3DeleteRpcIT": ("m3", ["J33", "J34", "J35"]),
            "M3HistoryFailoverIT": ("m3", ["J28.2"]),
            "M3PutRpcIT": ("m3", ["J30"]),
            "M3TxnCommitIT": ("m3", ["J28.2", "J31", "J32", "J33", "J34", "J35"]),
            "M3WorksetIT": ("m3", ["J32", "J33", "J34", "J35"]),
            "M4LeaseBindingRpcIT": ("m4", ["J41"]),
            "M4LeaseKeepAliveRpcIT": ("m4", ["J42", "J43"]),
            "M4LeaseRevokeRpcIT": ("m4", ["J43"]),
            "M3CacheOversizeIT": ("j36-proof", []),
            "M3CacheProcessIT": ("j36-proof", []),
            "M3CacheProofIT": ("j36-proof", []),
            "M3CacheRuntimeIT": ("j36-proof", []),
            "M4WatchRpcIT": ("m4", ["J46", "J47"]),
            "commit/J47WatchReplayGcIT": ("m4", ["J47"]),
        }
        for name, (group, tasks) in suites.items():
            with self.subTest(suite=name):
                path = f"{self.SERVER_TESTS}/{name}.java"
                selection = self.candidate([path])
                self.assertEqual([group], selection["groups"])
                self.assertEqual(tasks, selection["tasks"].get(group, []))
                self.assertEqual([f"{group}/{task}" for task in tasks] or [group],
                                 selection["changed_path_decisions"][0]["checks"])
                self.assertNotIn("focused_tests", selection)
                self.assertEqual([], selection["stage_tests"])
                # Keep the broad fallback if a test starts supplying another suite.
                with patch("ci_focused_tests.referenced_by_other_test", return_value=True):
                    self.assertTrue(self.candidate([path])["full"])
                self.assertTrue(self.candidate([path, self.OWNER_CONTRACT])["full"])

    def test_exact_stage_suites_have_only_registered_shell_consumers(self):
        consumer_files = [
            *(ROOT / "scripts").rglob("*.sh"),
            *(ROOT / ".github/workflows").glob("*.yml"),
        ]
        for consumer in consumer_files:
            content = consumer.read_text(encoding="utf-8")
            for suite, (group, _) in EXACT_STAGE_TEST_TASKS.items():
                name = suite.rsplit(".", 1)[-1]
                matches = re.findall(rf"\b{name}\b", content)
                expected = int(
                    (name == "M4WatchRpcIT" and consumer == ROOT / "scripts/verify/m4.sh")
                    or (group == "j36-proof" and consumer == ROOT / "scripts/verify/j36-proof.sh")
                )
                self.assertEqual(expected, len(matches), str(consumer))

    def test_shared_m3_integration_tests_keep_full_scope(self):
        for name in ("M3ProcessRecoveryIT", "M3TxnRpcIT"):
            with self.subTest(suite=name):
                self.assertTrue(self.candidate([f"{self.SERVER_TESTS}/{name}.java"])["full"])

    def test_shared_provider_removes_only_covered_unit_tests(self):
        test = "core/src/test/java/io/etcdhbase/core/commit/MutationForwardRequestTest.java"
        selection = self.candidate([test, "config/examples/m4/watch.yaml"])
        self.assertEqual(["m4"], selection["groups"])
        self.assertIn("core", selection["modules"])
        self.assertNotIn("focused_tests", selection)

    def test_production_changes_preserve_full_unit_coverage_for_untagged_consumers(self):
        paths = (
            "server/src/main/java/io/etcdhbase/server/commit/MutationForwardReceiver.java",
            "server/src/main/java/io/etcdhbase/server/commit/MutationRelay.java",
            self.OWNER_IMPLEMENTATION,
        )
        for path in paths:
            with self.subTest(path=path):
                selection = self.candidate([path])
                self.assertTrue(selection["full"])
                self.assertIn("j09", selection["groups"])
                self.assertEqual("j09", CI_IMPACT.unit_test_provider(selection["groups"]))
                self.assertIn("server", selection["modules"])

    def test_only_changed_unit_test_is_planned(self):
        selection = self.candidate([self.UNIT_TEST_PATH])
        self.assertEqual([], selection["groups"])
        self.assertEqual(1, len(selection["focused_tests"]))
        self.assertEqual("changed-test", selection["focused_tests"][0]["reason"])

    def test_shared_and_specialized_changes_keep_legacy_coverage(self):
        shared = self.candidate([self.UNIT_TEST_PATH, "pom.xml"])
        self.assertEqual(list(CI_IMPACT.WORKFLOW_GROUPS), shared["groups"])
        self.assertNotIn("focused_tests", shared)
        specialized = self.candidate([self.CONTRACT_TEST_PATH])
        self.assertEqual(["J54"], specialized["tasks"]["m5"])
        self.assertNotIn("focused_tests", specialized)

    def test_shared_integration_suite_keeps_original_checks_and_executes_all_methods(self):
        path = "hbase/src/test/java/io/etcdhbase/hbase/storage/HBaseMaintenanceAlarmStoreIT.java"
        selection = self.candidate([path])
        self.assertTrue(selection["full"])
        self.assertIn("j03", selection["groups"])
        self.assertIn("J54", selection["tasks"]["m5"])
        self.assertNotIn("focused_tests", selection)

    def test_registered_integration_suite_uses_specialized_runner(self):
        from ci_focused_tests import MavenIncludes, plan_tests

        path = "hbase/src/test/java/io/etcdhbase/hbase/storage/HBaseMaintenanceAlarmStoreIT.java"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / path
            source.parent.mkdir(parents=True)
            namespace = "http://maven.apache.org/POM/4.0.0"
            (root / "pom.xml").write_text(
                f'<project xmlns="{namespace}"><modules><module>hbase</module></modules></project>'
            )
            (root / "hbase/pom.xml").write_text(f'<project xmlns="{namespace}"/>')
            source.write_text(
                "package io.etcdhbase.hbase.storage;\n"
                "class HBaseMaintenanceAlarmStoreIT {\n"
                "  @Test\n  void alreadyRegistered() {}\n"
                "  @Test\n  void newlyAddedMethod() {}\n"
                "}\n"
            )
            routes = {("m5", "J54")}
            with patch.object(MavenIncludes, "routes", return_value=routes):
                plan = plan_tests(root, [path], "a" * 40, "b" * 40)
            self.assertNotIn(path, plan.covered)
            self.assertIn(("m5", "J54"), plan.stage_checks)
            self.assertEqual([], plan.tests)
            self.assertTrue(CI_IMPACT.classify_paths([path])["full"])

    def test_stage_runner_selects_only_registered_full_suites(self):
        from ci_stage_tests import select_stage_tests

        entry = {"module": "server", "runner": "failsafe",
                 "classname": "io.etcdhbase.server.M5MaintenanceAlarmGetIT",
                 "reason": "changed-integration-test"}
        self.assertEqual([entry], select_stage_tests(ROOT, [entry], "m5", "J54"))
        self.assertEqual([], select_stage_tests(ROOT, [entry], "m5", "J52"))
        with self.assertRaises(ValueError):
            select_stage_tests(ROOT, [dict(entry, classname="missing.SuiteIT")], "m5", "J54")

    def test_stage_suite_report_must_exist_and_pass(self):
        from ci_focused_tests import require_reports

        plan = [{"module": "server", "runner": "failsafe",
                 "classname": "io.etcdhbase.server.M5MaintenanceAlarmGetIT",
                 "reason": "changed-integration-test"}]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            report = root / "server/target/failsafe-reports/TEST-io.etcdhbase.server.M5MaintenanceAlarmGetIT.xml"
            report.parent.mkdir(parents=True)
            with self.assertRaises(ValueError):
                require_reports(root, plan)
            report.write_text('<testsuite name="io.etcdhbase.server.M5MaintenanceAlarmGetIT" tests="1" failures="0" errors="0" skipped="1"><testcase name="test"><skipped/></testcase></testsuite>')
            with self.assertRaises(ValueError):
                require_reports(root, plan)
            report.write_text('<testsuite name="io.etcdhbase.server.M5MaintenanceAlarmGetIT" tests="1" failures="0" errors="0" skipped="0"><testcase name="test"/></testsuite>')
            require_reports(root, plan)

    def test_j36_partial_suite_uses_complete_specialized_runner(self):
        path = "hbase/src/test/java/io/etcdhbase/hbase/probe/SecureHBaseAuthenticationIT.java"
        selection = self.candidate([path])
        self.assertIn("j36-proof", selection["groups"])
        self.assertNotIn("focused_tests", selection)
        self.assertEqual("io.etcdhbase.hbase.probe.SecureHBaseAuthenticationIT",
                         selection["stage_tests"][0]["classname"])
        from ci_stage_tests import select_stage_tests
        self.assertEqual(selection["stage_tests"],
                         select_stage_tests(ROOT, selection["stage_tests"], "j36-proof", ""))
        script = (ROOT / "scripts/verify/j36-proof.sh").read_text()
        self.assertIn("ci_stage_tests.py selectors j36-proof", script)
        self.assertIn("ci_stage_tests.py verify j36-proof", script)

    def test_etcdctl_integration_uses_j54_without_generic_runner(self):
        path = f"{self.SERVER_TESTS}/M5MaintenanceAlarmGetIT.java"
        selection = self.candidate([path])
        self.assertIn("J54", selection["tasks"]["m5"])
        self.assertNotIn("focused_tests", selection)
        entry = selection["stage_tests"][0]
        self.assertEqual("io.etcdhbase.server.M5MaintenanceAlarmGetIT", entry["classname"])
        selection["workflow_task_inputs"] = selection["tasks"]
        self.assertTrue(CI_IMPACT._validate_selection_metadata(selection, selection["groups"], ""))
        selection["workflow_stage_tests"] = selection["stage_tests"]
        self.assertFalse(CI_IMPACT._validate_selection_metadata(selection, selection["groups"], ""))
        saved_tasks = selection["tasks"]["m5"]
        selection["tasks"]["m5"] = []
        self.assertTrue(CI_IMPACT._validate_selection_metadata(selection, selection["groups"], ""))
        selection["tasks"]["m5"] = saved_tasks
        workflow = (ROOT / ".github/workflows/m5.yml").read_text()
        job = workflow.split("\n  j54:\n", 1)[1].split("\n  j55:\n", 1)[0]
        self.assertIn("STAGE_TESTS: ${{ inputs.stage_tests }}", job)
        script = (ROOT / "scripts/verify/m5.sh").read_text()
        self.assertIn('ci_stage_tests.py selectors m5 "$task"', script)
        self.assertIn('ci_stage_tests.py verify m5 "$task"', script)
        self.assertIn('ETCDCTL_BIN=$artifact_root/bin/etcdctl', script)

    def test_packaged_integration_reuses_j56_stage_and_covers_full_class(self):
        path = f"{self.SERVER_TESTS}/M5AuthenticateGatewayProcessIT.java"
        selection = self.candidate([path])
        self.assertNotIn("focused_tests", selection)
        self.assertEqual(["J56", "J56.2", "J56.3"],
                         [task for task in selection["tasks"]["m5"] if task.startswith("J56")])
        self.assertEqual("io.etcdhbase.server.M5AuthenticateGatewayProcessIT",
                         selection["packaged_tests"][0]["classname"])
        workflow = (ROOT / ".github/workflows/m5.yml").read_text()
        job = workflow.split("\n  j56_3:\n", 1)[1].split("\n  j57:\n", 1)[0]
        self.assertIn("needs.j56.result == 'success'", job)
        self.assertIn("needs.j56_2.result == 'success'", job)
        self.assertIn("--j56-package-root", job)
        self.assertIn("PACKAGED_TESTS:", job)
        script = (ROOT / "scripts/verify/m5.sh").read_text()
        self.assertIn("ci_packaged_tests.py selectors", script)
        self.assertIn("ci_packaged_tests.py verify", script)
        self.assertIn('env J56_TEST_RUNTIME_DIR="$package_root/runtime"', script)
        self.assertEqual(1, script.count('env J56_TEST_RUNTIME_DIR="$package_root/runtime"'))

    def test_packaged_plan_rejects_missing_stage_or_unforwarded_test_selection(self):
        path = f"{self.SERVER_TESTS}/M5AuthenticateGatewayProcessIT.java"
        selection = self.candidate([path])
        selection["workflow_task_inputs"] = selection["tasks"]
        selection["workflow_packaged_tests"] = selection["packaged_tests"]
        self.assertFalse(CI_IMPACT._validate_selection_metadata(selection, selection["groups"], ""))
        selection["workflow_packaged_tests"] = []
        self.assertTrue(CI_IMPACT._validate_selection_metadata(selection, selection["groups"], ""))

    def test_production_to_production_edges_reach_indirect_tests(self):
        from ci_test_index import dependent_tests, test_edges
        output = """
   sample.DirectTest -> sample.Backend       project
   sample.Client -> sample.Backend           project
   sample.IntegrationIT -> sample.Client      project
"""
        with patch("ci_test_index.subprocess.check_output", return_value=output):
            reverse = test_edges([Path("classes"), Path("test-classes")], {
                "sample.Backend", "sample.Client", "sample.DirectTest", "sample.IntegrationIT",
            })
        suites = {"sample.DirectTest": {"DirectTest.java"},
                  "sample.IntegrationIT": {"IntegrationIT.java"}}
        self.assertEqual({"DirectTest.java", "IntegrationIT.java"},
                         dependent_tests("sample.Backend", reverse, suites))

    def test_rename_and_addition_use_candidate_suite_name_without_pom_includes(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.git(root, "init", "--quiet")
            self.git(root, "config", "user.name", "CI tests")
            self.git(root, "config", "user.email", "ci@example.invalid")
            namespace = "http://maven.apache.org/POM/4.0.0"
            (root / "server").mkdir()
            (root / "pom.xml").write_text(
                f'<project xmlns="{namespace}"><modules><module>server</module></modules></project>'
            )
            (root / "server/pom.xml").write_text(f'<project xmlns="{namespace}"/>')
            previous = root / self.SERVER_TESTS / "PreviousTest.java"
            previous.parent.mkdir(parents=True)
            self.write_test(previous)
            base = self.commit(root, "base")

            changed = previous.with_name("ForwardingTest.java")
            previous.unlink()
            self.write_test(changed)
            self.write_test(changed.with_name("UnregisteredForwardingIT.java"))
            head = self.commit(root, "rename and add")
            selection = CI_IMPACT.classify_event("pull_request", base, head, root=root)
            self.assertTrue(selection["full"])
            self.assertEqual(head, selection["focused_checkout"])
            expected = {
                ("failsafe", "io.etcdhbase.server.UnregisteredForwardingIT"),
            }
            self.assertEqual(expected, {
                (test["runner"], test["classname"]) for test in selection["focused_tests"]
            })

            changed.unlink()
            deleted = self.commit(root, "delete without replacement")
            selection = CI_IMPACT.classify_event("pull_request", head, deleted, root=root)
            self.assertTrue(selection["full"])

    def test_summary_requires_success_and_verified_checkout_even_without_legacy_groups(self):
        selection = self.candidate([self.UNIT_TEST_PATH])
        selection["workflow_task_inputs"] = selection["tasks"]
        statuses = {group: "skipped" for group in CI_IMPACT.WORKFLOW_GROUPS}
        statuses.update({"maven-dependencies": "success", "shared-unit-tests": "success",
                         "docs-validation": "skipped"})
        self.assertTrue(CI_IMPACT.validate_results("success", selection, statuses))
        selection["workflow_checkout"] = selection["focused_checkout"]
        self.assertTrue(CI_IMPACT.validate_results("success", selection, statuses))
        selection["focused_verified_checkout"] = "0" * 40
        self.assertTrue(CI_IMPACT.validate_results("success", selection, statuses))
        selection["focused_verified_checkout"] = selection["focused_checkout"]
        self.assertEqual([], CI_IMPACT.validate_results("success", selection, statuses))
        statuses["shared-unit-tests"] = "skipped"
        self.assertTrue(CI_IMPACT.validate_results("success", selection, statuses))
        statuses["shared-unit-tests"] = "success"
        self.assertEqual([], CI_IMPACT.validate_results("success", selection, statuses))

    def test_watch_fragmenter_removes_only_audited_storage_checks(self):
        path = CI_IMPACT.WATCH_FRAGMENTER
        base = "a" * 40
        head = "b" * 40
        with (patch.object(CI_IMPACT, "git_changed_paths", return_value=[path]),
              patch.object(CI_IMPACT, "single_modified_path", return_value=True),
              patch.object(CI_IMPACT, "watch_storage_audit_matches", return_value=True)):
            selection = CI_IMPACT.classify_event("pull_request", base, head)
            self.assertFalse(selection["full"])
            self.assertEqual({"j10", "j11", "j24", "m1"},
                             set(CI_IMPACT.WORKFLOW_GROUPS) - set(selection["groups"]))
            self.assertEqual(CI_IMPACT.STAGE_TASKS, selection["tasks"])
            self.assertEqual("j09", CI_IMPACT.unit_test_provider(selection["groups"]))
            self.assertTrue(CI_IMPACT.classify_event("push", base, head)["full"])
            self.assertTrue(CI_IMPACT.classify_event("merge_group", base, head)["full"])
            self.assertTrue(CI_IMPACT.classify_event("pull_request", base, head, stage="M4")["full"])

        with (patch.object(CI_IMPACT, "git_changed_paths", return_value=[path]),
              patch.object(CI_IMPACT, "single_modified_path", return_value=True),
              patch.object(CI_IMPACT, "watch_storage_audit_matches", return_value=False)):
            self.assertTrue(CI_IMPACT.classify_event("pull_request", base, head)["full"])

        with (patch.object(CI_IMPACT, "git_changed_paths", return_value=[path]),
              patch.object(CI_IMPACT, "single_modified_path", return_value=False)):
            self.assertTrue(CI_IMPACT.classify_event("pull_request", base, head)["full"])

        with (patch.object(CI_IMPACT, "git_changed_paths", return_value=[path, "README.md"]),
              patch.object(CI_IMPACT, "single_modified_path", return_value=True),
              patch.object(CI_IMPACT, "watch_storage_audit_matches", return_value=True)):
            self.assertTrue(CI_IMPACT.classify_event("pull_request", base, head)["full"])

    def test_watch_fragmenter_real_git_falls_back_when_audited_inputs_drift(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.git(root, "init", "--quiet")
            self.git(root, "config", "user.name", "CI fixture")
            self.git(root, "config", "user.email", "ci@example.invalid")
            workflow = root / ".github/workflows/ci.yml"
            storage = root / "hbase/pom.xml"
            fragmenter = root / CI_IMPACT.WATCH_FRAGMENTER
            workflow.parent.mkdir(parents=True, exist_ok=True)
            workflow.write_text(textwrap.dedent("""\
                name: fixed watch audit fixture
                jobs:
                  j10:
                    uses: ./.github/workflows/j10.yml
                  j11:
                    uses: ./.github/workflows/j11.yml
                  j24:
                    uses: ./.github/workflows/j24.yml
                  m1:
                    uses: ./.github/workflows/m1.yml
                """), encoding="utf-8")
            for path in CI_IMPACT.WATCH_STORAGE_INPUTS:
                target = root / path
                if path in {".mvn", "build", "config", "spi", "core", "hbase", "testkit",
                            ".github/actions", "scripts/dev"} or any(
                        other.startswith(path.rstrip("/") + "/")
                       for other in CI_IMPACT.WATCH_STORAGE_INPUTS):
                    target.mkdir(parents=True, exist_ok=True)
                    (target / "fixture.txt").write_text(f"fixed audit fixture: {path}\n", encoding="utf-8")
                else:
                    target.parent.mkdir(parents=True, exist_ok=True)
                    target.write_text(f"fixed audit fixture: {path}\n", encoding="utf-8")
            storage.parent.mkdir(parents=True, exist_ok=True)
            storage.write_text("<project/>\n", encoding="utf-8")
            fragmenter.parent.mkdir(parents=True, exist_ok=True)
            fragmenter.write_text("final class WatchResponseFragmenter {}\n", encoding="utf-8")
            self.git(root, "add", ".")
            self.git(root, "commit", "--quiet", "-m", "audited inputs")
            audit = self.git(root, "rev-parse", "HEAD")

            digest = CI_IMPACT.watch_storage_audit_digest(root)
            self.assertEqual(self.WATCH_STORAGE_AUDIT_FIXTURE_DIGEST, digest)

            for drift in (None, "storage", "workflow"):
                with self.subTest(drift=drift), patch.object(
                        CI_IMPACT, "WATCH_STORAGE_AUDIT", self.WATCH_STORAGE_AUDIT_FIXTURE_DIGEST):
                    self.git(root, "switch", "--detach", "--quiet", audit)
                    self.assertTrue(CI_IMPACT.watch_storage_audit_matches(root))
                    if drift == "storage":
                        storage.write_text("<project><!-- new input --></project>\n", encoding="utf-8")
                        self.git(root, "commit", "--quiet", "-am", "advance audited storage input")
                    if drift == "workflow":
                        content = workflow.read_text(encoding="utf-8")
                        workflow.write_text(content.replace("  j24:\n", "  j24:\n    # audited job changed\n", 1),
                                            encoding="utf-8")
                        self.git(root, "commit", "--quiet", "-am", "change audited workflow job")
                    self.assertEqual(not drift, CI_IMPACT.watch_storage_audit_matches(root))
                    base = self.git(root, "rev-parse", "HEAD")
                    fragmenter.write_text("final class WatchResponseFragmenter { int limit; }\n",
                                          encoding="utf-8")
                    self.git(root, "commit", "--quiet", "-am", "modify existing fragmenter")
                    head = self.git(root, "rev-parse", "HEAD")
                    self.assertEqual([CI_IMPACT.WATCH_FRAGMENTER],
                                     CI_IMPACT.git_changed_paths(base, head, root))
                    selection = CI_IMPACT.classify_event("pull_request", base, head, root)
                    expected = set(CI_IMPACT.WORKFLOW_GROUPS)
                    if not drift:
                        expected -= CI_IMPACT.WATCH_STORAGE_GROUPS
                    self.assertEqual(bool(drift), selection["full"])
                    self.assertEqual(expected, set(selection["groups"]))

    def test_watch_rpc_it_leaves_unit_tests_to_both_required_tasks(self):
        path = CI_IMPACT.WATCH_RPC_IT
        with (patch.object(CI_IMPACT, "git_changed_paths", return_value=[path]),
              patch.object(CI_IMPACT, "single_modified_path", return_value=True)):
            selection = CI_IMPACT.classify_event("pull_request", "a" * 40, "b" * 40)
            self.assertEqual("m4-watch-tasks", CI_IMPACT.planned_unit_test_provider(selection))
            self.assertEqual(["J46", "J47"], selection["tasks"]["m4"])
            self.assertEqual([], selection["modules"])
            selection["workflow_task_inputs"] = selection["tasks"]
            statuses = completed_group_statuses(["m4"], "skipped")
            self.assertEqual([], CI_IMPACT.validate_results("success", selection, statuses))
            statuses["m4"] = "failure"
            self.assertIn("m4: expected success, received failure",
                          CI_IMPACT.validate_results("success", selection, statuses))

        with (patch.object(CI_IMPACT, "git_changed_paths", return_value=[path, "README.md"]),
              patch.object(CI_IMPACT, "single_modified_path", return_value=True)):
            selection = CI_IMPACT.classify_event("pull_request", "a" * 40, "b" * 40)
            self.assertEqual("shared-unit-tests", CI_IMPACT.planned_unit_test_provider(selection))
            self.assertEqual(CI_IMPACT.ALL_MAVEN_MODULES, selection["modules"])

    def test_j57_production_change_scopes_units_only_for_the_exact_pr_checkout(self):
        source = "admin/src/main/java/io/etcdhbase/admin/backup/BackupStatusCommand.java"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.git(root, "init", "--quiet")
            self.git(root, "config", "user.name", "CI fixture")
            self.git(root, "config", "user.email", "ci@example.invalid")
            file = root / source
            file.parent.mkdir(parents=True)
            file.write_text("final class BackupStatusCommand {}\n")
            direct_test = root / "admin/src/test/java/io/etcdhbase/admin/backup/BackupStatusCommandTest.java"
            direct_test.parent.mkdir(parents=True)
            direct_test.write_text("class BackupStatusCommandTest { BackupStatusCommand command; }\n")
            self.git(root, "add", ".")
            self.git(root, "commit", "--quiet", "-m", "baseline")
            base = self.git(root, "rev-parse", "HEAD")
            file.write_text("final class BackupStatusCommand { int modified; }\n")
            self.git(root, "commit", "--quiet", "-am", "modify existing Admin Java source")
            head = self.git(root, "rev-parse", "HEAD")
            self.assertTrue(CI_IMPACT.classify_event("pull_request", base, head, root)["j57_status_units_only"])
            for name in ("BackupManifest", "BackupPlanCommand"):
                self.assertFalse(CI_IMPACT.j57_status_units_only(root, base, [
                    f"admin/src/main/java/io/etcdhbase/admin/backup/{name}.java",
                ]))
            self.assertFalse(CI_IMPACT.classify_event("push", base, head, root).get("j57_status_units_only"))
            self.assertFalse(CI_IMPACT.classify_event("pull_request", base, head, root, stage="M5")
                             .get("j57_status_units_only"))

            (root / "concurrent-change").write_text("different checkout")
            self.git(root, "add", ".")
            self.git(root, "commit", "--quiet", "-m", "concurrent change")
            self.assertFalse(CI_IMPACT.classify_event("pull_request", base, head, root).get("j57_status_units_only"))

            self.git(root, "switch", "--detach", "--quiet", head)
            file.unlink()
            self.git(root, "commit", "--quiet", "-am", "remove Admin source")
            deleted = self.git(root, "rev-parse", "HEAD")
            self.assertFalse(CI_IMPACT.classify_event("pull_request", base, deleted, root).get("j57_status_units_only"))

            self.git(root, "switch", "--detach", "--quiet", base)
            consumer = direct_test.with_name("AnotherStatusTest.java")
            consumer.write_text("class Consumer { Class<?> command = BackupStatusCommand.class; }")
            self.git(root, "add", ".")
            self.git(root, "commit", "--quiet", "-m", "record external consumer")
            consumer_base = self.git(root, "rev-parse", "HEAD")
            file.write_text("final class BackupStatusCommand { int modified; }\n")
            self.git(root, "commit", "--quiet", "-am", "modify Admin command")
            consumer_head = self.git(root, "rev-parse", "HEAD")
            self.assertFalse(CI_IMPACT.classify_event("pull_request", consumer_base, consumer_head, root)
                             .get("j57_status_units_only"))

    def test_each_planned_report_must_have_executed_and_passed(self):
        selection = self.candidate([self.UNIT_TEST_PATH])
        classname = selection["focused_tests"][0]["classname"]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            report = root / "server/target/surefire-reports" / f"TEST-{classname}.xml"
            report.parent.mkdir(parents=True)
            with self.assertRaises(ValueError):
                CI_IMPACT.require_reports(root, selection["focused_tests"])
            for result in ("skipped", "failure", "error", ""):
                with self.subTest(result=result):
                    counts = {"failures": int(result == "failure"), "errors": int(result == "error"),
                              "skipped": int(result == "skipped")}
                    attributes = " ".join(f'{name}="{count}"' for name, count in counts.items())
                    child = f"<{result}/>" if result else ""
                    report.write_text(f'<testsuite name="{classname}" tests="1" {attributes}>'
                                      f'<testcase name="contract">{child}</testcase></testsuite>')
                    if result:
                        with self.assertRaises(ValueError):
                            CI_IMPACT.require_reports(root, selection["focused_tests"])
                    else:
                        CI_IMPACT.require_reports(root, selection["focused_tests"])

    @staticmethod
    def write_test(path):
        path.write_text(
            f"package io.etcdhbase.server;\n"
            f"class {path.stem} {{\n"
            "  @Test\n"
            "  void verifiesForwardedOperationThroughPublishedOwner() {\n"
            "    assertEquals(expectedOperation, actualOperation);\n"
            "  }\n"
            "}\n",
            encoding="utf-8",
        )

    @staticmethod
    def git(root, *args):
        return subprocess.check_output(["git", "-C", str(root), *args], text=True).strip()

    def commit(self, root, message):
        self.git(root, "add", "--all")
        self.git(root, "commit", "--quiet", "-m", message)
        return self.git(root, "rev-parse", "HEAD")


class FullFallbackTest(unittest.TestCase):
    def test_pr_rename_and_deletion_diff_preserves_all_source_paths(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            self._run_git(root, "init", "--quiet")
            self._run_git(root, "config", "user.name", "CI impact test")
            self._run_git(root, "config", "user.email", "ci-impact@example.invalid")
            old_source = root / "core/src/main/java/io/etcdhbase/core/lease/LeaseTimeRules.java"
            deleted_scenario = root / "testkit/go/internal/scenario/m3_range.go"
            old_source.parent.mkdir(parents=True)
            deleted_scenario.parent.mkdir(parents=True)
            old_source.write_text("class LeaseTimeRules {}\n", encoding="utf-8")
            deleted_scenario.write_text("package scenario\n", encoding="utf-8")
            self._run_git(root, "add", "--all")
            self._run_git(root, "commit", "--quiet", "-m", "base")
            base_sha = self._run_git(root, "rev-parse", "HEAD")

            old_source.unlink()
            new_source = root / "core/src/main/java/io/etcdhbase/core/newlease/LeaseRules.java"
            new_source.parent.mkdir(parents=True)
            new_source.write_text("class LeaseRules {}\n", encoding="utf-8")
            deleted_scenario.unlink()
            self._run_git(root, "add", "--all")
            self._run_git(root, "commit", "--quiet", "-m", "rename and delete")
            head_sha = self._run_git(root, "rev-parse", "HEAD")

            changed_paths = CI_IMPACT.git_changed_paths(base_sha, head_sha, root)
            self.assertEqual({
                "core/src/main/java/io/etcdhbase/core/lease/LeaseTimeRules.java",
                "core/src/main/java/io/etcdhbase/core/newlease/LeaseRules.java",
                "testkit/go/internal/scenario/m3_range.go",
            }, set(changed_paths or ()))
            selection = CI_IMPACT.classify_event(
                "pull_request", base_sha, head_sha, root=root
            )
            self.assertTrue(selection["full"])

    def _run_git(self, root: Path, *arguments: str) -> str:
        result = subprocess.run(
            ["git", "-C", str(root), *arguments],
            check=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        return result.stdout.strip()

    def test_public_spi_storage_format_txn_and_recovery_paths_run_full_suite(self):
        paths = (
            "spi/src/main/java/io/etcdhbase/spi/identity/BackendIdentityProvider.java",
            "hbase/src/main/java/io/etcdhbase/hbase/codec/CommitControlMessages.java",
            "core/src/main/java/io/etcdhbase/core/bytes/ByteKey.java",
            "core/src/main/java/io/etcdhbase/core/commit/CommitPublisher.java",
            "core/src/main/java/io/etcdhbase/core/kv/TxnEvaluator.java",
            "core/src/main/java/io/etcdhbase/core/storage/RecordStore.java",
            "grpc/src/main/proto/etcdhbase/internal/v1/owner.proto",
        )
        for path in paths:
            with self.subTest(path=path):
                selection = CI_IMPACT.classify_paths((path,))
                self.assertTrue(selection["full"])
                self.assertEqual(list(CI_IMPACT.WORKFLOW_GROUPS), selection["groups"])

    def test_build_lock_workflow_and_verification_script_changes_run_full_suite(self):
        paths = (
            "pom.xml",
            "build/dependency-lock.json",
            ".github/workflows/ci.yml",
            "scripts/dev/mvn21.sh",
            "scripts/verify/ci_impact.py",
            "testkit/go/go.sum",
        )
        for path in paths:
            with self.subTest(path=path):
                self.assertTrue(CI_IMPACT.classify_paths((path,))["full"])

    def test_unknown_and_incomplete_diffs_run_full_suite(self):
        self.assertTrue(CI_IMPACT.classify_paths(("LICENSE",))["full"])
        self.assertTrue(CI_IMPACT.classify_paths(("src/new-module/File.java",))["full"])
        incomplete = CI_IMPACT.classify_paths(("docs/readme.md",), complete=False)
        self.assertTrue(incomplete["full"])
        self.assertTrue(incomplete["docs"])
        invalid = CI_IMPACT.classify_paths(("../outside.md",))
        self.assertTrue(invalid["full"])
        self.assertTrue(invalid["docs"])
        self.assertTrue(CI_IMPACT.classify_paths(())["full"])

    def test_main_and_merge_group_events_run_full_suite(self):
        for event in ("push", "merge_group"):
            with self.subTest(event=event):
                selection = CI_IMPACT.classify_event(event)
                self.assertTrue(selection["full"])
                self.assertTrue(selection["docs"])
                self.assertEqual(list(CI_IMPACT.WORKFLOW_GROUPS), selection["groups"])


class StableSummaryGateTest(unittest.TestCase):
    def test_dependency_union_covering_every_group_passes_full_summary(self):
        self.assertTrue(all((ROOT / path).is_file() for path in R4_DEPENDENCY_PATHS))
        selection = summary_selection_for_paths(R4_DEPENDENCY_PATHS)
        self.assertEqual(list(CI_IMPACT.WORKFLOW_GROUPS), selection["groups"])
        self.assertTrue(selection["full"])
        self.assertEqual(CI_IMPACT.STAGE_TASKS, selection["tasks"])
        self.assertEqual(CI_IMPACT.ALL_MAVEN_MODULES, selection["modules"])
        self.assertTrue(selection["maven"])

        statuses = {
            "maven-dependencies": "success",
            "shared-unit-tests": "skipped",
            "docs-validation": "skipped",
            **{group: "success" for group in CI_IMPACT.WORKFLOW_GROUPS},
        }
        self.assertEqual([], CI_IMPACT.validate_results("success", selection, statuses))

    def test_dependency_union_missing_one_group_stays_partial_and_passes(self):
        selection = summary_selection_for_paths(R4_DEPENDENCY_PATHS[1:])
        self.assertEqual(13, len(selection["groups"]))
        self.assertFalse(selection["full"])

        statuses = {
            "maven-dependencies": "success",
            "shared-unit-tests": "skipped",
            "docs-validation": "skipped",
            **{
                group: "success" if group in selection["groups"] else "skipped"
                for group in CI_IMPACT.WORKFLOW_GROUPS
            },
        }
        self.assertEqual([], CI_IMPACT.validate_results("success", selection, statuses))

    def test_docs_only_run_passes_when_maven_and_code_groups_are_skipped(self):
        selection = summary_selection([], docs=True)
        statuses = {
            "maven-dependencies": "skipped",
            "shared-unit-tests": "skipped",
            "docs-validation": "success",
            **{group: "skipped" for group in CI_IMPACT.WORKFLOW_GROUPS},
        }
        self.assertEqual([], CI_IMPACT.validate_results("success", selection, statuses))

    def test_selected_group_must_succeed_and_unselected_group_must_skip(self):
        selection = summary_selection(["m4"])
        statuses = {
            "maven-dependencies": "success",
            "shared-unit-tests": "success",
            "docs-validation": "skipped",
            **{group: ("success" if group == "m4" else "skipped")
               for group in CI_IMPACT.WORKFLOW_GROUPS},
        }
        self.assertEqual([], CI_IMPACT.validate_results("success", selection, statuses))
        statuses["m4"] = "skipped"
        self.assertTrue(CI_IMPACT.validate_results("success", selection, statuses))

    def test_chart_only_selection_skips_maven_and_requires_the_chart_gate(self):
        selection = summary_selection(["j56-kubernetes"])
        statuses = {
            "maven-dependencies": "skipped",
            "shared-unit-tests": "skipped",
            "docs-validation": "skipped",
            **{group: ("success" if group == "j56-kubernetes" else "skipped")
               for group in CI_IMPACT.WORKFLOW_GROUPS},
        }
        self.assertFalse(selection["maven"])
        self.assertEqual([], selection["modules"])
        self.assertEqual([], CI_IMPACT.validate_results("success", selection, statuses))
        statuses["m4"] = "success"
        statuses["m3"] = "success"
        self.assertTrue(CI_IMPACT.validate_results("success", selection, statuses))

    def test_selected_m5_cannot_be_skipped_or_fail(self):
        selection = summary_selection(["m5"])
        statuses = {
            "maven-dependencies": "success",
            "shared-unit-tests": "success",
            "docs-validation": "skipped",
            **{group: ("success" if group == "m5" else "skipped")
               for group in CI_IMPACT.WORKFLOW_GROUPS},
        }
        self.assertEqual([], CI_IMPACT.validate_results("success", selection, statuses))
        for result in ("skipped", "failure", ""):
            with self.subTest(result=result):
                statuses["m5"] = result
                self.assertTrue(CI_IMPACT.validate_results("success", selection, statuses))

    def test_m5_summary_requires_the_always_run_j59_4_check(self):
        workflow = (ROOT / ".github/workflows/m5.yml").read_text(encoding="utf-8")
        summary = workflow.split("\n  summary:\n", 1)[1]
        script = textwrap.dedent(summary.split("        run: |\n", 1)[1])
        business_tasks = tuple(CI_IMPACT.STAGE_TASKS["m5"])
        for selected in (business_tasks, ("J52", "J58.4")):
            statuses = {
                f"{task.replace('.', '_')}_RESULT": "success" if task in selected else "skipped"
                for task in business_tasks
            }
            for j59_4_result in ("success", "failure", "skipped"):
                with self.subTest(selected=selected, j59_4=j59_4_result):
                    env = {**os.environ, **statuses, "SELECTED_TASKS": json.dumps(selected),
                           "J59_4_RESULT": j59_4_result}
                    result = subprocess.run(["bash", "-c", script], env=env,
                                            capture_output=True, text=True, check=False)
                    self.assertEqual(0 if j59_4_result == "success" else 1,
                                     result.returncode, result.stdout + result.stderr)
                    self.assertIn(f"j59_4: expected success, received {j59_4_result}", result.stdout)

    def test_j53_1_gate_is_selected_and_required_by_the_stable_summary(self):
        cases = (
            ("scripts/verify/j53_1.sh", False),
            (".github/workflows/j53-1.yml", True),
            ("server/src/test/java/io/etcdhbase/server/commit/PreparationGcCycleTest.java", True),
            ("hbase/src/test/java/io/etcdhbase/hbase/storage/HBaseSystemRecordClosureIT.java", True),
            ("hbase/src/test/java/io/etcdhbase/hbase/storage/HBaseSystemRecordRetirementIT.java", True),
        )
        for path, expected_full in cases:
            with self.subTest(path=path):
                selection = CI_IMPACT.classify_paths((path,))
                self.assertEqual(expected_full, selection["full"])
                self.assertIn("j53-1", selection["groups"])
        self.assertIn("j53-1", CI_IMPACT.MAVEN_GROUPS)

        workflow = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
        self.assertIn("  j53-1:", workflow)
        self.assertIn("uses: ./.github/workflows/j53-1.yml", workflow)
        self.assertIn("contains(fromJSON(needs.plan.outputs.groups), 'j53-1')", workflow)
        self.assertIn("      - j53-1\n", workflow)
        self.assertIn("RESULT_J53_1: ${{ needs.j53-1.result }}", workflow)

        selection = summary_selection(["j53-1"])
        statuses = {
            "maven-dependencies": "success",
            "shared-unit-tests": "success",
            "docs-validation": "skipped",
            **{group: ("success" if group == "j53-1" else "skipped")
               for group in CI_IMPACT.WORKFLOW_GROUPS},
        }
        self.assertEqual([], CI_IMPACT.validate_results("success", selection, statuses))
        for result in ("skipped", "failure", ""):
            with self.subTest(result=result):
                statuses["j53-1"] = result
                self.assertTrue(CI_IMPACT.validate_results("success", selection, statuses))

    def test_failed_plan_or_maven_preparation_cannot_pass(self):
        selection = summary_selection(["j03"])
        statuses = {
            "maven-dependencies": "failure",
            "shared-unit-tests": "skipped",
            "docs-validation": "skipped",
            **{group: "skipped" for group in CI_IMPACT.WORKFLOW_GROUPS},
        }
        self.assertTrue(CI_IMPACT.validate_results("failure", selection, statuses))
        self.assertTrue(CI_IMPACT.validate_results("success", selection, statuses))

    def test_shared_unit_test_failure_blocks_selected_integration_groups(self):
        selection = summary_selection(["m4"])
        statuses = {
            "maven-dependencies": "success",
            "shared-unit-tests": "failure",
            "docs-validation": "skipped",
            **{group: ("success" if group == "m4" else "skipped")
               for group in CI_IMPACT.WORKFLOW_GROUPS},
        }
        self.assertTrue(CI_IMPACT.validate_results("success", selection, statuses))

    def test_full_flag_must_match_all_registered_groups(self):
        selection = summary_selection(["m5"])
        selection["full"] = True
        statuses = {
            "maven-dependencies": "success",
            "shared-unit-tests": "success",
            "docs-validation": "skipped",
            **{group: ("success" if group == "m5" else "skipped")
               for group in CI_IMPACT.WORKFLOW_GROUPS},
        }
        self.assertTrue(CI_IMPACT.validate_results("success", selection, statuses))

    def test_reusable_task_inputs_must_match_the_selected_task_map(self):
        selection = summary_selection(["m5"])
        selection["workflow_task_inputs"]["m5"].remove("J52")
        statuses = {
            "maven-dependencies": "success",
            "shared-unit-tests": "success",
            "docs-validation": "skipped",
            **{group: ("success" if group == "m5" else "skipped")
               for group in CI_IMPACT.WORKFLOW_GROUPS},
        }
        issues = CI_IMPACT.validate_results("success", selection, statuses)
        self.assertIn(
            "m5 reusable workflow task input does not match the selected task map", issues
        )

    def test_stage_candidate_requires_registered_final_task_and_exact_head(self):
        candidate_sha = "a" * 40
        selection = CI_IMPACT.classify_event(
            "workflow_dispatch",
            head_sha=candidate_sha,
            stage="M4",
            final_task="J47",
            candidate_sha=candidate_sha,
        )
        self.assertTrue(selection["full"])
        self.assertTrue(selection["stage_valid"])
        self.assertEqual(list(CI_IMPACT.WORKFLOW_GROUPS), selection["groups"])
        self.assertFalse(CI_IMPACT.classify_event(
            "workflow_dispatch", head_sha=candidate_sha, stage="M4", final_task="J46",
            candidate_sha=candidate_sha,
        )["stage_valid"])
        self.assertFalse(CI_IMPACT.classify_event(
            "workflow_dispatch", head_sha="b" * 40, stage="M4", final_task="J47",
            candidate_sha=candidate_sha,
        )["stage_valid"])
        valid_stages = {"M0": "J09", "M4": "J47"}
        unregistered_stages = {"M1": "J19", "M2": "J29", "M3": "J36"}
        for stage, final_task in valid_stages.items():
            with self.subTest(stage=stage):
                self.assertTrue(CI_IMPACT.classify_event(
                    "workflow_dispatch", head_sha=candidate_sha, stage=stage,
                    final_task=final_task, candidate_sha=candidate_sha,
                )["stage_valid"])
        for stage, final_task in unregistered_stages.items():
            with self.subTest(stage=stage):
                selection = CI_IMPACT.classify_event(
                    "workflow_dispatch", head_sha=candidate_sha, stage=stage,
                    final_task=final_task, candidate_sha=candidate_sha,
                )
                self.assertTrue(selection["full"])
                self.assertFalse(selection["stage_valid"])
        unavailable = CI_IMPACT.classify_event(
            "workflow_dispatch", head_sha=candidate_sha, stage="M5", final_task="J59.5",
            candidate_sha=candidate_sha,
        )
        self.assertTrue(unavailable["full"])
        self.assertFalse(unavailable["stage_valid"])
        self.assertIn("M5 runner is unregistered",
                      CI_IMPACT.stage_declaration_error(
                          "workflow_dispatch", "M5", "J59.5", candidate_sha, candidate_sha
                      ))

    def test_stage_candidate_pull_request_runs_full_selector_for_registered_runner(self):
        candidate_sha = "a" * 40
        with patch.object(CI_IMPACT, "git_changed_paths", return_value=[
            "docs/testing/stage-candidates/M4.json",
        ]):
            selection = CI_IMPACT.classify_event(
                "pull_request", "b" * 40, candidate_sha, stage="M4",
                final_task="J47", candidate_sha=candidate_sha,
            )
        self.assertTrue(selection["full"])
        self.assertEqual(list(CI_IMPACT.WORKFLOW_GROUPS), selection["groups"])
        self.assertEqual("M4", selection["stage"])
        self.assertTrue(selection["stage_valid"])

        blocked = CI_IMPACT.classify_event(
            "pull_request", "b" * 40, candidate_sha, stage="M5",
            final_task="J59.5", candidate_sha=candidate_sha,
        )
        self.assertTrue(blocked["full"])
        self.assertFalse(blocked["stage_valid"])

    def test_ordinary_pull_request_keeps_path_selection_with_candidate_gate_success(self):
        with patch.object(CI_IMPACT, "git_changed_paths", return_value=[
            "core/src/main/java/io/etcdhbase/core/lease/LeaseTimeRules.java",
        ]):
            selection = CI_IMPACT.classify_event("pull_request", "a" * 40, "b" * 40)
        self.assertEqual(["m4"], selection["groups"])
        self.assertFalse(selection["full"])
        self.assertEqual("", selection["stage"])

    def test_stage_candidate_pr_passes_gate_identity_to_shared_unit_tests(self):
        workflow = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
        shared = workflow.split("\n  shared-unit-tests:\n", maxsplit=1)[1].split(
            "\n  j03:\n", maxsplit=1
        )[0]
        self.assertIn(
            "    needs: [stage-candidate-gate, plan, maven-dependencies]\n", shared
        )
        for name, output in (
            ("STAGE", "stage"),
            ("FINAL_TASK", "final_task"),
            ("CANDIDATE_SHA", "candidate_sha"),
        ):
            with self.subTest(name=name):
                self.assertIn(
                    f"{name}: ${{{{ inputs.{output} || "
                    f"needs.stage-candidate-gate.outputs.{output} || '' }}}}",
                    shared,
                )

    def test_stage_candidate_summary_requires_the_pr_gate_and_combined_groups(self):
        selection = CI_IMPACT.classify_event(
            "pull_request", head_sha="a" * 40, stage="M4", final_task="J47",
            candidate_sha="a" * 40,
        )
        selection["workflow_task_inputs"] = {
            stage: list(tasks) for stage, tasks in selection["tasks"].items()
        }
        statuses = {
            "maven-dependencies": "success",
            "shared-unit-tests": "skipped",
            "docs-validation": "success",
            "m5-stage-aggregate": "skipped",
            "stage-candidate-gate": "success",
            **{group: "success" for group in CI_IMPACT.WORKFLOW_GROUPS},
        }
        issues = CI_IMPACT.validate_results(
            "success", selection, statuses, "", "pull_request",
        )
        self.assertEqual([], issues)
        for result in ("skipped", "failure", "cancelled"):
            with self.subTest(result=result):
                statuses["stage-candidate-gate"] = result
                issues = CI_IMPACT.validate_results(
                    "success", selection, statuses, "", "pull_request"
                )
                self.assertTrue(any(
                    "stage-candidate-gate: expected success" in issue for issue in issues
                ))

    def test_workflow_dispatch_requires_the_candidate_gate_to_be_skipped(self):
        candidate_sha = "a" * 40
        selection = CI_IMPACT.classify_event(
            "workflow_dispatch", head_sha=candidate_sha, stage="M4", final_task="J47",
            candidate_sha=candidate_sha,
        )
        selection["workflow_task_inputs"] = {
            stage: list(tasks) for stage, tasks in selection["tasks"].items()
        }
        statuses = {
            "maven-dependencies": "success",
            "shared-unit-tests": "skipped",
            "docs-validation": "success",
            "m5-stage-aggregate": "skipped",
            **{group: "success" for group in CI_IMPACT.WORKFLOW_GROUPS},
        }
        issues = CI_IMPACT.validate_results(
            "success", selection, statuses, "", "workflow_dispatch"
        )
        self.assertTrue(any("stage-candidate-gate: expected skipped" in issue for issue in issues))
        statuses["stage-candidate-gate"] = "skipped"
        self.assertEqual([], CI_IMPACT.validate_results(
            "success", selection, statuses, "", "workflow_dispatch"
        ))

    def test_m5_stage_requires_a_successful_composed_report(self):
        candidate_sha = "a" * 40
        selection = CI_IMPACT.classify_event(
            "pull_request", head_sha=candidate_sha, stage="M5", final_task="J59.5",
            candidate_sha=candidate_sha,
        )
        selection["stage_valid"] = True
        selection["workflow_task_inputs"] = selection["tasks"]
        statuses = {
            "maven-dependencies": "success", "shared-unit-tests": "skipped",
            "docs-validation": "success", "stage-candidate-gate": "success",
            **{group: "success" for group in CI_IMPACT.WORKFLOW_GROUPS},
        }
        for result in ("success", "failure", "skipped", "cancelled"):
            with self.subTest(result=result):
                issues = CI_IMPACT.validate_results(
                    "success", selection, {**statuses, "m5-stage-aggregate": result}, "", "pull_request")
                self.assertEqual([] if result == "success" else [
                    f"m5-stage-aggregate: expected success, received {result}",
                ], issues)

    def test_registered_future_stages_fail_closed_until_their_runner_is_registered(self):
        candidate_sha = "a" * 40
        for stage, final_task in (("M6", "J67"), ("M7", "J77"), ("M8", "J86")):
            with self.subTest(stage=stage):
                selection = CI_IMPACT.classify_event(
                    "workflow_dispatch", head_sha=candidate_sha, stage=stage,
                    final_task=final_task, candidate_sha=candidate_sha,
                )
                self.assertTrue(selection["full"])
                self.assertFalse(selection["stage_valid"])
                error = CI_IMPACT.stage_declaration_error(
                    "workflow_dispatch", stage, final_task, candidate_sha, candidate_sha
                )
                self.assertIn("runner is unregistered", error)

    def test_workflow_dispatch_requires_every_full_group_to_succeed(self):
        candidate_sha = "a" * 40
        selection = CI_IMPACT.classify_event(
            "workflow_dispatch", head_sha=candidate_sha, stage="M4", final_task="J47",
            candidate_sha=candidate_sha,
        )
        selection["workflow_task_inputs"] = {
            stage: list(tasks) for stage, tasks in selection["tasks"].items()
        }
        statuses = {
            "maven-dependencies": "success",
            "shared-unit-tests": "skipped",
            "docs-validation": "success",
            **{group: "success" for group in CI_IMPACT.WORKFLOW_GROUPS},
        }
        self.assertEqual([], CI_IMPACT.validate_results("success", selection, statuses))
        statuses["m5"] = "skipped"
        self.assertTrue(CI_IMPACT.validate_results("success", selection, statuses))

    def test_all_selector_groups_are_wired_to_a_reusable_job_and_summary(self):
        workflow = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
        summary = workflow.split("\n  ci-result:\n", maxsplit=1)[1]
        self.assertIn(
            "    if: ${{ always() && (github.event_name != 'pull_request' "
            "|| needs.stage-candidate-gate.result != 'skipped') }}",
            summary,
        )
        for group in CI_IMPACT.WORKFLOW_GROUPS:
            env_name = re.sub(r"[^A-Za-z0-9]+", "_", group).upper()
            with self.subTest(group=group):
                self.assertIn(f"  {group}:", workflow)
                self.assertIn(f"uses: ./.github/workflows/{group}.yml", workflow)
                self.assertIn(f"contains(fromJSON(needs.plan.outputs.groups), '{group}')", workflow)
                self.assertIn(f"RESULT_{env_name}: ${{{{ needs.{group}.result }}}}", workflow)
        for stage in CI_IMPACT.STAGE_TASKS:
            with self.subTest(summary_task_input=stage):
                self.assertIn(
                    f"{stage.upper()}_TASKS: ${{{{ needs.plan.outputs.{stage}_tasks }}}}",
                    summary,
                )

    def test_m3_task_map_covers_real_shared_consumers_and_registered_paths(self):
        expected_tasks = {
            "testkit/go/internal/scenario/m3_put.go": [
                "J30", "J31", "J32", "J33", "J34", "J35",
            ],
            "testkit/go/internal/scenario/m3_txn.go": [
                "J31", "J32", "J33", "J34", "J35",
            ],
            "testkit/go/internal/scenario/m3_nested.go": ["J32", "J33"],
            "testkit/go/internal/scenario/m3_delete.go": ["J33", "J34"],
            "testkit/go/internal/scenario/m3_range.go": ["J34", "J35"],
            "testkit/go/internal/scenario/m3_sort.go": ["J35"],
        }
        registered_tasks = {
            **CI_IMPACT.M3_SCENARIO_TASKS,
            **CI_IMPACT.M3_SHARED_HELPER_TASKS,
        }
        self.assertEqual(
            expected_tasks, {path: list(tasks) for path, tasks in registered_tasks.items()}
        )
        matrix = (ROOT / "docs/build/ci-impact-matrix.md").read_text(encoding="utf-8")
        self.assertIn("testkit/go/internal/scenario/m3_nested.go", matrix)
        self.assertNotIn("m3_nested_txn.go", matrix)
        for path, tasks in expected_tasks.items():
            with self.subTest(path=path):
                self.assertTrue((ROOT / path).is_file(), f"missing registered M3 source: {path}")
                selection = CI_IMPACT.classify_paths((path,))
                self.assertEqual(tasks, selection["tasks"]["m3"])
                self.assertEqual(["m3"], selection["groups"])

        unregistered = CI_IMPACT.classify_paths((
            "testkit/go/internal/scenario/m3_unregistered.go",
        ))
        self.assertEqual(CI_IMPACT.STAGE_TASKS["m3"], unregistered["tasks"]["m3"])

    def test_task_selection_is_narrowed_only_for_registered_inputs(self):
        m3 = CI_IMPACT.classify_paths(("testkit/go/internal/scenario/m3_txn.go",))
        self.assertEqual(["J31", "J32", "J33", "J34", "J35"], m3["tasks"]["m3"])
        self.assertEqual([], m3["tasks"]["m4"])
        self.assertEqual([], m3["tasks"]["m5"])

        m4 = CI_IMPACT.classify_paths((
            "core/src/main/java/io/etcdhbase/core/lease/LeaseTimeRules.java",
        ))
        self.assertEqual(CI_IMPACT.STAGE_TASKS["m4"], m4["tasks"]["m4"])

        m5 = CI_IMPACT.classify_paths(("testkit/cases/m5/J56.3.json",))
        self.assertEqual(["J56", "J56.2", "J56.3"], m5["tasks"]["m5"])

    def test_shared_core_lease_sources_select_all_m4_tasks_including_j47(self):
        paths = (
            "core/src/main/java/io/etcdhbase/core/lease/LeaseTimeRules.java",
            "core/src/main/java/io/etcdhbase/core/lease/LeaseState.java",
        )
        for path in paths:
            with self.subTest(path=path):
                self.assertTrue((ROOT / path).is_file())
                selection = CI_IMPACT.classify_paths((path,))
                self.assertFalse(selection["full"])
                self.assertEqual(["m4"], selection["groups"])
                self.assertEqual(CI_IMPACT.STAGE_TASKS["m4"], selection["tasks"]["m4"])
                self.assertIn("J47", selection["tasks"]["m4"])

        go_scenario = "testkit/go/internal/scenario/m4_lease.go"
        self.assertTrue((ROOT / go_scenario).is_file())
        selection = CI_IMPACT.classify_paths((go_scenario,))
        self.assertEqual(["J40", "J41", "J42", "J43"], selection["tasks"]["m4"])

    def test_stage_task_maps_reach_workflow_job_conditions_and_summary(self):
        ci_workflow = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
        for stage in ("m3", "m4", "m5"):
            workflow = (ROOT / f".github/workflows/{stage}.yml").read_text(encoding="utf-8")
            with self.subTest(stage=stage):
                self.assertIn(f"selected_tasks: ${{{{ needs.plan.outputs.{stage}_tasks }}}}", ci_workflow)
                self.assertIn("selected_tasks:", workflow)
                self.assertIn("contains(fromJSON(inputs.selected_tasks)", workflow)
                self.assertIn("SELECTED_TASKS: ${{ inputs.selected_tasks }}", workflow)
                self.assertIn("expected %s, received %s", workflow)
                self.assertIn("shared-unit-tests", ci_workflow)

        self.assertEqual(set(CI_IMPACT.WORKFLOW_GROUPS), set(CI_IMPACT.GROUP_MODULES))
        task_job_ids = {
            "J28.2": "j28-history",
            "J56.2": "j56_2",
            "J56.3": "j56_3",
        }
        for stage, task_ids in CI_IMPACT.STAGE_TASKS.items():
            workflow = (ROOT / f".github/workflows/{stage}.yml").read_text(encoding="utf-8")
            for task_id in task_ids:
                job_id = task_job_ids.get(task_id, task_id.lower().replace(".", "_"))
                with self.subTest(stage=stage, task=task_id):
                    self.assertIn(f"contains(fromJSON(inputs.selected_tasks), '{task_id}')", workflow)
                    self.assertIn(f"{job_id}.result", workflow)

    def test_stage_candidate_document_check_uses_the_registered_main_base(self):
        workflow = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
        docs_validation = workflow.split("\n  docs-validation:\n", maxsplit=1)[1].split(
            "\n  ci-result:\n", maxsplit=1
        )[0]
        self.assertIn('[[ "$EVENT_NAME" == "workflow_dispatch" ]]', docs_validation)
        self.assertIn('git merge-base origin/main "$HEAD_SHA"', docs_validation)
        self.assertIn('git diff --check "$BASE_SHA...$HEAD_SHA"', docs_validation)

    def test_all_stage_final_tasks_are_manifest_driven_and_inputs_are_future_extensible(self):
        workflow = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
        manifest = json.loads(
            (ROOT / "docs/testing/stage-candidates/manifest.json").read_text(encoding="utf-8")
        )
        for stage, declaration in manifest["stages"].items():
            error = CI_IMPACT.stage_declaration_error(
                "workflow_dispatch", stage, declaration["final_task"], "a" * 40, "a" * 40
            )
            if stage in {"M0", "M4"}:
                self.assertEqual("", error)
                continue
            self.assertNotEqual("", error)
        self.assertIn("stage:\n        description: 阶段候选\n        required: true\n        type: string", workflow)
        self.assertIn("final_task:\n        description: 阶段最终任务声明\n        required: true\n        type: string", workflow)
        self.assertNotIn("type: choice", workflow)
        self.assertEqual(manifest["stages"]["M5"]["required_tasks"],
                         CI_IMPACT._stage_required_tasks("M5"))
        self.assertEqual([], CI_IMPACT._stage_production_exceptions("M5"))
        self.assertEqual({"J71.1", "J75"}, {
            exception["owner"] for exception in CI_IMPACT._stage_production_exceptions("M7")
        })

    def test_future_manifest_stage_uses_existing_registered_combo_runner(self):
        future_manifest = {
            "schema": CI_IMPACT.STAGE_ACCEPTANCE.MANIFEST_SCHEMA,
            "stages": {
                "M9": {
                    "stage": "M9",
                    "final_task": "J47",
                    "acceptance_status": "not_signed",
                    "required_tasks": ["J47"],
                    "tasks": [{"id": "J47", "status": "registered", "pull_requests": [54]}],
                    "runner": {
                        "status": "registered",
                        "checks": [{"group": "m4", "tasks": ["J47"]}],
                        "required_tasks": ["J47"],
                        "entries": [".github/workflows/m4.yml"],
                    },
                    "production_only": [],
                },
            },
        }
        with patch.object(CI_IMPACT, "_load_stage_manifest", return_value=future_manifest):
            self.assertEqual("", CI_IMPACT.stage_declaration_error(
                "pull_request", "M9", "J47", "a" * 40, "a" * 40
            ))
            invalid = CI_IMPACT.stage_declaration_error(
                "workflow_dispatch", "M9", "J46", "a" * 40, "a" * 40
            )
        self.assertIn("must declare final task J47", invalid)

    def test_main_push_uses_path_selection_and_falls_back_when_diff_is_missing(self):
        with patch.object(CI_IMPACT, "git_changed_paths", return_value=[
            "core/src/main/java/io/etcdhbase/core/lease/LeaseTimeRules.java",
        ]):
            selection = CI_IMPACT.classify_event("push", "a" * 40, "b" * 40)
        self.assertEqual(["m4"], selection["groups"])
        self.assertEqual(CI_IMPACT.STAGE_TASKS["m4"], selection["tasks"]["m4"])
        with patch.object(CI_IMPACT, "git_changed_paths", return_value=None):
            incomplete = CI_IMPACT.classify_event("push", "a" * 40, "b" * 40)
        self.assertTrue(incomplete["full"])

    def test_pull_request_uses_the_changed_task_map(self):
        with patch.object(CI_IMPACT, "git_changed_paths", return_value=[
            "testkit/go/internal/scenario/m3_txn.go",
        ]):
            selection = CI_IMPACT.classify_event("pull_request", "a" * 40, "b" * 40)
        self.assertEqual(["m3"], selection["groups"])
        self.assertEqual(["J31", "J32", "J33", "J34", "J35"], selection["tasks"]["m3"])

    def test_final_task_changes_do_not_claim_stage_closeout(self):
        m3_final = CI_IMPACT.classify_paths(("testkit/go/internal/scenario/m3_range.go",))
        self.assertFalse(m3_final["full"])
        self.assertEqual(["m3"], m3_final["groups"])
        self.assertEqual(["J34", "J35"], m3_final["tasks"]["m3"])
        m4_final = CI_IMPACT.classify_paths(("testkit/go/internal/scenario/m4_watch_start.go",))
        self.assertFalse(m4_final["full"])
        self.assertEqual(["m4"], m4_final["groups"])
        self.assertEqual(["J44", "J45", "J46", "J47"], m4_final["tasks"]["m4"])
        self.assertNotIn("stage", m3_final)
        self.assertNotIn("stage", m4_final)

        for final_task in ("J59.4", "J59.5"):
            with self.subTest(final_task=final_task):
                m5_final = CI_IMPACT.classify_paths((f"testkit/cases/m5/{final_task}.json",))
                self.assertTrue(m5_final["full"])
                self.assertFalse(m5_final["stage_valid"])


class UnitTestProviderTest(unittest.TestCase):
    def test_provider_tracks_complete_test_coverage_not_the_full_flag(self):
        cases = (
            (["j09"], "j09"),
            (["j09", "m4"], "j09"),
            (list(CI_IMPACT.WORKFLOW_GROUPS), "j09"),
            (["m5"], "shared-unit-tests"),
            (["j57-backup"], "j57-backup"),
            (["j56-kubernetes", "j57-backup"], "j57-backup"),
            (["m4", "j57-backup"], "shared-unit-tests"),
            (["j56-kubernetes"], "none"),
            ([], "none"),
        )
        for groups, provider in cases:
            with self.subTest(groups=groups):
                self.assertEqual(provider, CI_IMPACT.unit_test_provider(groups))

    def test_j09_covers_units_when_the_redundant_job_is_skipped(self):
        for groups in (["j09"], ["j09", "m4"]):
            with self.subTest(groups=groups):
                statuses = completed_group_statuses(groups, "skipped")
                self.assertEqual([], CI_IMPACT.validate_results(
                    "success", summary_selection(groups), statuses))

    def test_missing_failed_or_cancelled_j09_cannot_supply_unit_evidence(self):
        groups = ["j09", "m4"]
        statuses = completed_group_statuses(groups, "skipped")
        for result in ("failure", "cancelled", "skipped", "", "missing"):
            with self.subTest(result=result):
                statuses["j09"] = result
                issues = CI_IMPACT.validate_results("success", summary_selection(groups), statuses)
                self.assertIn(f"j09: expected success, received {result or 'missing'}", issues)

    def test_j57_package_owns_full_units_only_for_the_admin_scope(self):
        paths = [
            "admin/src/main/java/io/etcdhbase/admin/backup/BackupStatusCommand.java",
            "admin/src/test/java/io/etcdhbase/admin/backup/BackupStatusCommandTest.java",
        ]
        with patch.object(CI_IMPACT, "git_changed_paths", return_value=paths):
            selection = CI_IMPACT.classify_event("pull_request", "a" * 40, "b" * 40)
        self.assertEqual(["j57-backup"], selection["groups"])
        self.assertNotIn("focused_tests", selection)
        statuses = completed_group_statuses(selection["groups"], "skipped")
        self.assertEqual([], CI_IMPACT.validate_results(
            "success", summary_selection_for_paths(paths), statuses))
        for failed_result in ("skipped", "failure", "cancelled"):
            with self.subTest(failed_result=failed_result):
                statuses["j57-backup"] = failed_result
                self.assertIn(f"j57-backup: expected success, received {failed_result}",
                              CI_IMPACT.validate_results("success", summary_selection_for_paths(paths), statuses))

        launcher = (ROOT / "scripts/dev/admin-package.sh").read_text(encoding="utf-8")
        self.assertIn('mvn21.sh" -B -ntp -pl admin -am "$@" package', launcher)
        self.assertNotIn("-DskipTests", launcher)

    def test_shared_backup_production_paths_require_both_export_and_restore(self):
        for path in sorted(CI_IMPACT.J57_SHARED_MANIFEST_SOURCES):
            with self.subTest(path=path), patch.object(CI_IMPACT, "git_changed_paths", return_value=[path]):
                selection = CI_IMPACT.classify_event("pull_request", "a" * 40, "b" * 40)
                self.assertEqual(["m5", "j57-backup"], selection["groups"])
                self.assertEqual(["J57"], selection["tasks"]["m5"])
                self.assertTrue(selection["j57_units_already_covered"])
                self.assertEqual([dict(CI_IMPACT.J57_EXPORT_TEST._asdict(), reason="backup-manifest-consumer")],
                                 selection["focused_tests"])
                command = CI_IMPACT.maven_command(ROOT, selection["focused_tests"])
                self.assertIn("-Pj57.3-backup-export-it", command)
                self.assertIn("-Dit.test=" + CI_IMPACT.J57_EXPORT_TEST.classname, command)

    def test_j57_reuses_only_the_required_complete_unit_provider_in_ordinary_prs(self):
        paths = ["pom.xml"]
        with patch.object(CI_IMPACT, "git_changed_paths", return_value=paths):
            args = ("a" * 40, "b" * 40)
            selection = CI_IMPACT.classify_event("pull_request", *args)
            self.assertTrue(selection["j57_units_already_covered"])
            self.assertFalse(CI_IMPACT.classify_event("push", *args).get("j57_units_already_covered"))
            self.assertFalse(CI_IMPACT.classify_event("pull_request", *args, stage="M5")
                             .get("j57_units_already_covered"))
            with patch.object(CI_IMPACT, "equivalent_unit_profiles", return_value=False):
                self.assertFalse(CI_IMPACT.classify_event("pull_request", *args).get("j57_units_already_covered"))
        statuses = completed_group_statuses(selection["groups"], "skipped")
        summary = summary_selection(selection["groups"])
        self.assertEqual([], CI_IMPACT.validate_results("success", summary, statuses))
        statuses["j09"] = "failure"
        self.assertIn("j09: expected success, received failure",
                      CI_IMPACT.validate_results("success", summary, statuses))

    def test_without_j09_the_shared_job_must_actually_succeed(self):
        groups = ["m5"]
        statuses = completed_group_statuses(groups, "success")
        self.assertEqual([], CI_IMPACT.validate_results("success", summary_selection(groups), statuses))
        for result in ("skipped", "failure", "cancelled", "", "missing"):
            with self.subTest(result=result):
                statuses["shared-unit-tests"] = result
                issues = CI_IMPACT.validate_results("success", summary_selection(groups), statuses)
                self.assertIn(
                    f"shared-unit-tests: expected success, received {result or 'missing'}", issues)

    def test_selected_j09_does_not_hide_an_unexpected_shared_job_result(self):
        groups = ["j09", "m5"]
        for result in ("failure", "cancelled", "success", "missing"):
            with self.subTest(result=result):
                statuses = completed_group_statuses(groups, result)
                issues = CI_IMPACT.validate_results("success", summary_selection(groups), statuses)
                self.assertIn(f"shared-unit-tests: expected skipped, received {result}", issues)

    def test_workflow_routes_each_maven_consumer_through_the_planned_provider(self):
        workflow = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
        shared = workflow.split("\n  shared-unit-tests:\n", 1)[1].split("\n  j03:\n", 1)[0]
        self.assertIn("needs.plan.outputs.unit_test_provider == 'shared-unit-tests'", shared)
        self.assertIn(
            "expected_shared_unit_result: ${{ steps.selection.outputs.expected_shared_unit_result }}",
            workflow)
        for group in CI_IMPACT.MAVEN_GROUPS:
            remainder = workflow.split(f"\n  {group}:\n", 1)[1]
            block = re.split(r"\n  (?=\S)", remainder, maxsplit=1)[0]
            with self.subTest(group=group):
                needs = ("[plan, maven-dependencies, shared-unit-tests, j11]" if group == "m1"
                         else "[plan, maven-dependencies, shared-unit-tests]")
                self.assertIn(f"needs: {needs}", block)
                self.assertIn(
                    "needs.shared-unit-tests.result == needs.plan.outputs.expected_shared_unit_result",
                    block)
                if group not in ("j09", "j56-kubernetes"):
                    self.assertIn(
                        "maven_cache_key: ${{ needs.maven-dependencies.outputs.maven_cache_key }}",
                        block,
                    )
        self.assertIn(
            "value: ${{ jobs.prepare.outputs.maven_cache_key }}",
            (ROOT / ".github/workflows/maven-dependencies.yml").read_text(encoding="utf-8"),
        )
        self.assertIn(
            "key: ${{ needs.maven-dependencies.outputs.maven_cache_key }}",
            shared,
        )
        j09 = workflow.split("\n  j09:\n", 1)[1].split("\n  j10:\n", 1)[0]
        self.assertIn("needs: plan", j09)
        self.assertNotIn("shared-unit-tests", j09)
        self.assertNotIn("maven_cache_key:", j09)

    def test_specialized_unit_plan_preserves_registry_and_j45_owns_watch_interop(self):
        cases = [
            ("m3", "J28.2", "m3-j28-history-public", 1),
            ("m3", "J31", "m3-j31-public", 8),
            ("m3", "J32", "m3-j32-public", 12),
            ("m3", "J33", "m3-j33-public", 16),
            ("m3", "J34", "m3-j34-public", 20),
            ("m3", "J35", "m3-j35-public", 23),
            *(( "m4", f"J{task}", f"m4-j{task}-public", count)
              for task, count in zip(range(40, 46), (18, 16, 15, 7, 10, 5))),
        ]
        for stage, task, profile, count in cases:
            with self.subTest(stage=stage, task=task):
                selected = specialized_units.select_units(ROOT, stage, task, {profile}, "j09")
                self.assertEqual(count, len(selected))
                self.assertEqual([], specialized_units.select_units(ROOT, stage, task, {profile}, "none"))
                self.assertEqual([], specialized_units.select_units(
                    ROOT, stage, task, {profile, "other"}, "shared-unit-tests"))
                if stage == "m4":
                    self.assertEqual(task == "J45",
                                     "io.etcdhbase.server.commit.WatchGoInteropTest" in selected)

    def test_early_tasks_select_only_report_units_with_an_equivalent_provider(self):
        cases = (
            ("j03", {"j03-wire"}, 1),
            ("j04", {"j04-hbase-local"}, 6),
            ("j06", {"j03-wire", "j04-hbase-local"}, 7),
            ("j08", set(), 7),
            ("j23", {"j23-review-local"}, 4),
            ("j24", {"j24-hbase-local"}, 4),
        )
        for stage, profiles, count in cases:
            with self.subTest(stage=stage):
                task = stage.upper()
                for provider in ("j09", "shared-unit-tests"):
                    selected = specialized_units.select_units(ROOT, stage, task, profiles, provider)
                    self.assertEqual(count, len(selected))
                    if stage == "j03":
                        self.assertEqual(["!*"], selected)
                self.assertEqual([], specialized_units.select_units(ROOT, stage, task, profiles, "none"))
                self.assertEqual([], specialized_units.select_units(
                    ROOT, stage, task, profiles | {"unknown"}, "shared-unit-tests"))

    def test_j05_preserves_the_report_units_only_with_complete_provider(self):
        from ci_specialized_units import J05_REQUIRED_UNITS, select_units

        profile = {"j05-hbase-local"}
        for provider in ("j09", "shared-unit-tests"):
            self.assertEqual(sorted(J05_REQUIRED_UNITS), select_units(ROOT, "j05", "J05", profile, provider))
        self.assertEqual([], select_units(ROOT, "j05", "J05", profile, "none"))
        self.assertEqual([], select_units(ROOT, "j05", "J05", {"m0-public"}, "j09"))
        self.assertIn("admin", CI_IMPACT._maven_modules_for_groups(["j05"]))

    def test_j30_reuses_full_unit_provider_only_for_the_equivalent_profile_set(self):
        profiles = {"m3-public", "m3-hbase-local", "m3-init-local"}
        for provider in ("j09", "shared-unit-tests"):
            with self.subTest(provider=provider):
                self.assertEqual(["!*"], specialized_units.select_units(ROOT, "m3", "J30", profiles, provider))
        self.assertEqual([], specialized_units.select_units(ROOT, "m3", "J30", profiles, "none"))
        self.assertEqual([], specialized_units.select_units(ROOT, "m3", "J30", {"m3-public"}, "j09"))
        with patch.object(specialized_units, "equivalent_unit_profiles", return_value=False):
            self.assertEqual([], specialized_units.select_units(ROOT, "m3", "J30", profiles, "shared-unit-tests"))

    def test_specialized_unit_profile_rejects_changes_beyond_failsafe(self):
        namespace = 'xmlns="http://maven.apache.org/POM/4.0.0"'
        for other_settings in (
            "<dependencies/>",
            "<activation/>",
            "<properties><caseFlag>true</caseFlag></properties>",
            "<build><plugins><plugin><artifactId>maven-surefire-plugin</artifactId></plugin></plugins></build>",
        ):
            with self.subTest(profile=other_settings):
                profile = ET.fromstring(f"<profile {namespace}><id>test</id>{other_settings}</profile>")
                self.assertFalse(specialized_units.profile_only_configures_failsafe(profile))

    def test_j10_narrows_only_when_the_summary_requires_a_full_unit_provider(self):
        workflow = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
        j10 = workflow.split("\n  j10:\n", 1)[1].split("\n  j11:\n", 1)[0]
        runner = (ROOT / ".github/workflows/j10.yml").read_text(encoding="utf-8")
        self.assertIn("unit_test_provider: ${{ needs.plan.outputs.unit_test_provider }}", j10)
        self.assertIn("j09|shared-unit-tests) bash scripts/verify/j10.sh --with-full-unit-provider", runner)
        self.assertIn("*) bash scripts/verify/j10.sh ;;", runner)
        selection = summary_selection(["j10"])
        self.assertEqual("shared-unit-tests", CI_IMPACT.unit_test_provider(selection["groups"]))
        self.assertTrue({"core", "hbase"} <= set(selection["modules"]))
        self.assertEqual([], CI_IMPACT.validate_results(
            "success", selection, completed_group_statuses(["j10"], "success")))

    def test_j09_builds_all_modules_without_test_filters_or_skip_arguments(self):
        spec = importlib.util.spec_from_file_location(
            "reproducible_build", ROOT / "scripts/verify/maven-reproducible-build.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        command = module.maven_command(["m0-public"], "install")
        self.assertEqual(["clean", "install"], command[-2:])
        for argument in command[1:]:
            self.assertFalse(argument.startswith((
                "-Dskip", "-Dmaven.test.skip", "-Dtest", "-Dit.test", "-pl", "--projects")))
        namespace = {"m": "http://maven.apache.org/POM/4.0.0"}
        parent = ET.parse(ROOT / "pom.xml").getroot()
        modules = [node.text for node in parent.findall("m:modules/m:module", namespace)]
        self.assertEqual(CI_IMPACT.ALL_MAVEN_MODULES, modules)

    def test_m0_profile_does_not_override_default_unit_test_execution(self):
        namespace = {"m": "http://maven.apache.org/POM/4.0.0"}
        profile_path = "m:profiles/m:profile[m:id='m0-public']"
        override_path = (
            "m:build/m:plugins/m:plugin[m:artifactId='maven-surefire-plugin']"
        )
        for module in ("", *CI_IMPACT.ALL_MAVEN_MODULES):
            root = ET.parse(ROOT / module / "pom.xml").getroot()
            for profile in root.findall(profile_path, namespace):
                with self.subTest(module=module):
                    self.assertIsNone(profile.find(override_path, namespace))

    def test_j09_public_runner_keeps_the_tested_reproducible_build(self):
        tree = ast.parse((ROOT / "scripts/verify/m0.py").read_text(encoding="utf-8"))
        calls = [node for node in ast.walk(tree) if isinstance(node, ast.Call)
                 and isinstance(node.func, ast.Attribute) and node.func.attr == "python"
                 and node.args and isinstance(node.args[0], ast.Constant)
                 and node.args[0].value == "reproducible"]
        self.assertEqual(1, len(calls))
        arguments = [node.value for node in calls[0].args if isinstance(node, ast.Constant)]
        self.assertIn("maven-reproducible-build.py", arguments)
        self.assertNotIn("--artifact-only", arguments)
        self.assertNotIn("--profile", arguments)

    def test_j09_eliminates_duplicate_focused_unit_execution(self):
        paths = (
            "core/src/test/java/io/etcdhbase/core/commit/MutationForwardRequestTest.java",
            "scripts/verify/m0.py",
        )
        with patch.object(CI_IMPACT, "git_changed_paths", return_value=list(paths)):
            selection = CI_IMPACT.classify_event("pull_request", "a" * 40, "b" * 40)
        self.assertIn("j09", selection["groups"])
        self.assertNotIn("focused_tests", selection)
        selection.update({"reason": "fixture", "stage": "", "final_task": "", "candidate_sha": ""})
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "outputs"
            with patch.dict("os.environ", {"GITHUB_STEP_SUMMARY": ""}):
                CI_IMPACT.write_github_outputs(selection, output)
            content = output.read_text()
            self.assertRegex(content, r"(?m)^unit_test_provider<<[^\n]+\nj09\n")
            self.assertRegex(content, r"(?m)^expected_shared_unit_result<<[^\n]+\nskipped\n")

    def test_j09_reuses_its_complete_unit_coverage_without_focused_duplicate(self):
        paths = (
            FocusedSelectionTest.UNIT_TEST_PATH,
            "scripts/verify/m0.py",
        )
        with patch.object(CI_IMPACT, "git_changed_paths", return_value=list(paths)):
            selection = CI_IMPACT.classify_event("pull_request", "a" * 40, "b" * 40)
        self.assertIn("j09", selection["groups"])
        self.assertNotIn("focused_tests", selection)
        selection.update({"reason": "fixture", "stage": "", "final_task": "", "candidate_sha": ""})
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "outputs"
            with patch.dict("os.environ", {"GITHUB_STEP_SUMMARY": ""}):
                CI_IMPACT.write_github_outputs(selection, output)
            content = output.read_text()
            self.assertRegex(content, r"(?m)^unit_test_provider<<[^\n]+\nj09\n")
            self.assertRegex(content, r"(?m)^expected_shared_unit_result<<[^\n]+\nskipped\n")

    def test_provider_is_recorded_in_plan_outputs_and_stage_evidence(self):
        cases = (
            (["j09"], "j09", "skipped"),
            (["m5"], "shared-unit-tests", "success"),
            ([], "none", "skipped"),
        )
        for groups, provider, shared_result in cases:
            selection = summary_selection(groups)
            selection.update(reason="fixture", stage="", final_task="", candidate_sha="")
            with tempfile.TemporaryDirectory() as directory:
                output = Path(directory) / "outputs"
                with patch.dict("os.environ", {"GITHUB_STEP_SUMMARY": ""}):
                    CI_IMPACT.write_github_outputs(selection, output)
                content = output.read_text()
                self.assertRegex(
                    content, rf"(?m)^unit_test_provider<<[^\n]+\n{re.escape(provider)}\n")
                self.assertRegex(
                    content, rf"(?m)^expected_shared_unit_result<<[^\n]+\n{shared_result}\n")
                evidence = Path(directory) / "stage.json"
                CI_IMPACT.write_stage_evidence(selection, {}, evidence, "passed", [])
                self.assertEqual(provider, json.loads(evidence.read_text())["unit_test_provider"])


class LockedJdkCacheTest(unittest.TestCase):
    def test_cached_jdk_archive_must_match_the_locked_checksum(self):
        content = b"locked jdk fixture"
        checksum = hashlib.sha256(content).hexdigest()
        with tempfile.TemporaryDirectory() as directory:
            archive = Path(directory) / "jdk.tar.gz"
            archive.write_bytes(content)
            self.assertEqual(checksum, LOCKED_JDK.verify_archive(archive, checksum, "fixture"))
            with self.assertRaises(ValueError):
                LOCKED_JDK.verify_archive(archive, "0" * 64, "fixture")


if __name__ == "__main__":
    unittest.main(verbosity=2)
