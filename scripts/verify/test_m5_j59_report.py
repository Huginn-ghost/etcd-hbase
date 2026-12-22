#!/usr/bin/env python3
"""Exercise M5 aggregation using synthetic evidence only."""
import copy
from contextlib import redirect_stderr, redirect_stdout
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import tarfile
import tempfile
import time
import unittest
from unittest import mock
import zipfile

import m5_j59_evidence as evidence

SPEC = importlib.util.spec_from_file_location("m5_j59_report", Path(__file__).with_name("m5-j59-report.py"))
m5 = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(m5)


def jar_bytes(marker):
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w") as archive:
        archive.writestr("META-INF/LICENSE", "synthetic license")
        archive.writestr("artifact.txt", marker)
    return output.getvalue()


def create_runtime_package(profile_root, commit, tree):
    output = profile_root / "public-build"
    runtime = output / "runtime"
    library = runtime / "lib"
    library.mkdir(parents=True)
    runtime.chmod(0o755)
    library.chmod(0o755)
    build_jars, jar_inventory = {}, []
    for module in evidence.PROJECT_MODULES:
        name = module + "-0.1.0.jar"
        content = jar_bytes(module)
        (library / name).write_bytes(content)
        (library / name).chmod(0o644)
        digest = hashlib.sha256(content).hexdigest()
        build_jars[f"{module}/target/{name}"] = digest
        jar_inventory.append({"file": name, "sha256": digest,
                              "preserved_legal_entries": ["META-INF/LICENSE"]})
    test_name = "hbase-0.1.0-tests.jar"
    build_jars[f"hbase/target/{test_name}"] = hashlib.sha256(jar_bytes("tests")).hexdigest()
    dependency_name = "protobuf-java-4.0.jar"
    dependency = jar_bytes("protobuf")
    (library / dependency_name).write_bytes(dependency)
    (library / dependency_name).chmod(0o644)
    jar_inventory.append({"file": dependency_name, "sha256": hashlib.sha256(dependency).hexdigest(),
                          "preserved_legal_entries": ["META-INF/LICENSE"]})
    (runtime / "classpath.txt").write_text(
        ":".join("lib/" + item["file"] for item in jar_inventory) + "\n", encoding="utf-8")
    for name in ("container.json", "server.json", "release-status.json"):
        (runtime / name).write_text("{}\n", encoding="utf-8")
    launcher = runtime / "etcd-hbase"
    launcher.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    launcher.chmod(0o755)
    manifest = {"source_checkout": commit, "source_tree": tree,
                "classpath_order": jar_inventory,
                "project_modules": sorted(evidence.PROJECT_MODULES),
                "formal_release": False, "complete_notice_review": False}
    (runtime / "runtime-dependencies.json").write_text(
        json.dumps(manifest, sort_keys=True) + "\n", encoding="utf-8")
    build = {"checkout": commit, "source_tree": tree, "identical_jars": True,
             "jars": build_jars,
             "builds": [{"run": number, "tests": 10, "failures": 0, "errors": 0, "skipped": 0}
                        for number in (1, 2)]}
    (output / "build-evidence.json").write_text(json.dumps(build, sort_keys=True) + "\n",
                                                encoding="utf-8")
    return runtime


def docker_save_archive(config, layer):
    output = io.BytesIO()
    with tarfile.open(fileobj=output, mode="w") as archive:
        for name, content in (
                ("manifest.json", json.dumps([{"Config": "config.json", "RepoTags": None,
                                                "Layers": ["layers/0/layer.tar"]}]).encode()),
                ("config.json", config), ("layers/0/layer.tar", layer)):
            member = tarfile.TarInfo(name)
            member.size = len(content)
            archive.addfile(member, io.BytesIO(content))
    return output.getvalue()


def task_profile(task_id):
    return {
        "id": f"required-{task_id}",
        "selector": f"{task_id}-required",
        "producer": {"path": "scripts/verify/fixture-producer.sh", "args": [],
                     "timeout_seconds": 60},
        "suites": [{"name": f"fixture.{task_id}", "path": f"reports/{task_id}.xml",
                    "tests": [f"{task_id}Required"]}],
        "artifacts": [{"path": f"{task_id}-result.json", "kind": "m5-result"}],
        "requirements": [],
        "image": None,
    }


def pending_registry():
    return {
        "schema": "etcd-hbase-m5-case-registry/v1",
        "tasks": [{"id": task_id, "profiles": []} for task_id in sorted(m5.TASKS)],
        "stage_requirements": sorted(m5.REQUIREMENTS),
    }


def task_summary(registry, task_id, commit, tree, run_id):
    selected = next(task for task in registry["tasks"] if task["id"] == task_id)
    selected_requirements = {
        requirement for profile in selected["profiles"] for requirement in profile["requirements"]
    }
    return {
        "schema": m5.TASK_REPORT_SCHEMA,
        "scope": "task-only",
        "task": task_id,
        "status": "passed",
        "aggregate_status": "pending",
        "source_commit": commit,
        "source_tree": tree,
        "run_id": run_id,
        "tasks": {
            task["id"]: "passed" if task["id"] == task_id else "pending"
            for task in registry["tasks"]
        },
        "profiles": {profile["id"]: "passed" for profile in selected["profiles"]},
        "stage_requirements": {
            name: "passed" if name in selected_requirements else "pending"
            for name in registry["stage_requirements"]
        },
        "tests": sum(len(suite["tests"]) for profile in selected["profiles"]
                     for suite in profile["suites"]),
    }


def j59_e2e_profile():
    tests = [*m5.J59_E2E_SCENARIOS, *m5.J59_E2E_LIFECYCLE]
    return {
        "id": "j59-runtime-e2e",
        "selector": "j59-runtime-e2e",
        "producer": {"path": "scripts/verify/fixture-producer.sh", "args": [],
                     "timeout_seconds": 60},
        "suites": [{"name": "j59-3.e2e", "path": "reports/j59-3.xml", "tests": tests}],
        "artifacts": [{"path": "j59-result.json", "kind": "m5-result"}],
        "requirements": sorted(m5.J59_E2E_REQUIREMENTS),
        "image": None,
        "runtime_image": {"runtime_root": "runtime/root", "archive": "image/runtime.tar",
                          "observation": "image/observation.json"},
    }


def j59_e2e_documents(candidate, tree, *, workflow_run_id=424242):
    identity = {
        "candidate_sha": candidate,
        "candidate_tree_sha": tree,
        "j591_repository": "Reidddddd/etcd-hbase",
        "j591_pr": 93,
        "j591_head": "1" * 40,
        "j591_base": "2" * 40,
        "j592_pr": 107,
        "j592_head": "3" * 40,
        "j592_base": "4" * 40,
        "workflow_run_id": workflow_run_id,
        "workflow_run_attempt": 1,
        "workflow_run_event": "push",
        "workflow_run_head_sha": "5" * 40,
        "workflow_run_tree_sha": "6" * 40,
        "workflow_run_base_sha": "7" * 40,
        "artifact_id": workflow_run_id,
        "artifact_name": f"j59-1-public-build-{workflow_run_id}-1",
        "artifact_digest": "8" * 64,
    }
    package = {
        "package_files": {"runtime/etcd-hbase": "a" * 64, "runtime/classpath.txt": "b" * 64},
        "jars": {"lib/server.jar": "c" * 64},
        "j591_image_id": "sha256:" + "d" * 64,
        "source_checkout": identity["workflow_run_head_sha"],
        "source_tree": identity["workflow_run_tree_sha"],
        "build_base_sha": identity["workflow_run_base_sha"],
    }
    provenance = {
        **identity,
        "runtime_root": "runtime",
        "runtime_package": package,
        "status": "provenance-verified",
    }
    report = {
        **identity,
        "status": "passed",
        "client_version": "v3.5.23",
        "image_digest": "sha256:" + "e" * 64,
        "endpoints": list(m5.J59_E2E_ENDPOINTS),
        "runs": [
            {"target": target, "endpoint": endpoint, "phase": "initial",
             "scenarios": [{"name": scenario, "status": "passed"}
                           for scenario in m5.J59_E2E_SCENARIOS]}
            for target in ("package", "image")
            for endpoint in m5.J59_E2E_ENDPOINTS
        ] + [
            {"target": target, "endpoint": m5.J59_E2E_ENDPOINTS[0], "phase": "rebuild",
             "scenarios": [{"name": scenario, "status": "passed"}
                           for scenario in m5.J59_E2E_SCENARIOS]}
            for target in ("package", "image")
        ],
        "rebuild_evidence": {
            "package_endpoint": m5.J59_E2E_ENDPOINTS[0],
            "image_endpoint": m5.J59_E2E_ENDPOINTS[0],
        },
        "runtime_package": package,
        "lifecycle": [{"name": name, "status": "passed"} for name in m5.J59_E2E_LIFECYCLE],
    }
    return report, provenance


def committed_selector(registry, root):
    selector_root = root / "testkit/cases/m5"
    selector_root.mkdir(parents=True, exist_ok=True)
    task = next(item for item in registry["tasks"] if item["id"] == "J59")
    selectors = {
        profile["selector"]: sorted(
            [{"suite": suite["name"], "test": test}
             for suite in profile["suites"] for test in suite["tests"]],
            key=lambda item: (item["suite"], item["test"]))
        for profile in task["profiles"]
    }
    document = {"schema": m5.TASK_SELECTOR_SCHEMA, "task": "J59", "selectors": selectors}
    data = json.dumps(document, sort_keys=True).encode("utf-8")
    (selector_root / "J59.json").write_bytes(data)
    blob = hashlib.sha1(b"blob " + str(len(data)).encode() + b"\0" + data).hexdigest()
    return selector_root, f"100644 {blob} 0\ttestkit/cases/m5-stage-selectors/J59.json\n", data


class J59E2EReceiptTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="m5-j59-e2e-receipt-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.registry = pending_registry()
        next(task for task in self.registry["tasks"] if task["id"] == "J59")["profiles"] = [
            j59_e2e_profile(),
        ]
        self.commit = "a" * 40
        self.tree = "b" * 40
        self.run_id = "j59-e2e-run"
        self.report, self.provenance = j59_e2e_documents(self.commit, self.tree)
        self.selector_root, self.tracked, self.selector_bytes = committed_selector(
            self.registry, self.root)

    def validate(self, report=None, provenance=None):
        with mock.patch.object(m5, "REPOSITORY", self.root), \
             mock.patch.object(m5, "SELECTOR_ROOT", self.selector_root), \
             mock.patch.object(m5.subprocess, "check_output",
                               side_effect=[self.tracked, self.selector_bytes]):
            return m5.validate_j59_3_receipt(
                self.report if report is None else report,
                self.provenance if provenance is None else provenance,
                self.registry, self.commit, self.tree, self.run_id)

    def test_passing_receipt_maps_to_candidate_bound_j59_task_summary(self):
        summary, selector_digest = self.validate()
        self.assertEqual(m5.TASK_REPORT_SCHEMA, summary["schema"])
        self.assertEqual(self.commit, summary["source_commit"])
        self.assertEqual(self.tree, summary["source_tree"])
        self.assertEqual(self.run_id, summary["run_id"])
        self.assertEqual("passed", summary["tasks"]["J59"])
        self.assertEqual("pending", summary["aggregate_status"])
        self.assertEqual(len(m5.J59_E2E_SCENARIOS) + len(m5.J59_E2E_LIFECYCLE), summary["tests"])
        self.assertEqual(hashlib.sha256(self.selector_bytes).hexdigest(), selector_digest)

    def test_same_candidate_new_verified_build_identity_is_accepted(self):
        report, provenance = j59_e2e_documents(
            self.commit, self.tree, workflow_run_id=777777)
        self.assertEqual(777777, report["workflow_run_id"])
        summary, _ = self.validate(report=report, provenance=provenance)
        self.assertEqual("passed", summary["status"])

    def test_stale_candidate_and_failed_report_are_rejected(self):
        stale = copy.deepcopy(self.report)
        stale["candidate_sha"] = "f" * 40
        with self.assertRaisesRegex(ValueError, "stale candidate_sha"):
            self.validate(report=stale)
        failed = copy.deepcopy(self.report)
        failed["status"] = "failed"
        with self.assertRaisesRegex(ValueError, "not passing"):
            self.validate(report=failed)

    def test_runtime_package_must_match_verified_provenance(self):
        report = copy.deepcopy(self.report)
        report["runtime_package"]["jars"]["lib/server.jar"] = "f" * 64
        with self.assertRaisesRegex(ValueError, "runtime package differs from verified provenance"):
            self.validate(report=report)

    def test_report_and_provenance_cannot_claim_a_different_tree(self):
        report = {**self.report, "candidate_tree_sha": "f" * 40}
        provenance = {**self.provenance, "candidate_tree_sha": "f" * 40}
        with self.assertRaisesRegex(ValueError, "different candidate tree"):
            self.validate(report=report, provenance=provenance)

    def test_rebuilt_runtime_image_requires_an_immutable_image_id(self):
        report = {**self.report, "image_digest": "etcd-hbase:latest"}
        with self.assertRaisesRegex(ValueError, "not bound to the tested runtime image"):
            self.validate(report=report)

    def test_missing_report_fields_and_invalid_provenance_are_rejected(self):
        missing = copy.deepcopy(self.report)
        missing.pop("runs")
        with self.assertRaisesRegex(ValueError, "unapproved fields"):
            self.validate(report=missing)
        invalid = copy.deepcopy(self.provenance)
        invalid["status"] = "unverified"
        with self.assertRaisesRegex(ValueError, "not produced by the artifact verifier"):
            self.validate(provenance=invalid)
        invalid = copy.deepcopy(self.provenance)
        invalid["runtime_package"]["jars"]["lib/server.jar"] = "bad"
        with self.assertRaisesRegex(ValueError, "invalid file digest"):
            self.validate(provenance=invalid)

    def test_failed_or_missing_required_scenario_and_lifecycle_are_rejected(self):
        failed = copy.deepcopy(self.report)
        failed["runs"][0]["scenarios"][0]["status"] = "skipped"
        with self.assertRaisesRegex(ValueError, "failed, skipped"):
            self.validate(report=failed)
        missing = copy.deepcopy(self.report)
        missing["lifecycle"].pop()
        with self.assertRaisesRegex(ValueError, "lifecycle"):
            self.validate(report=missing)

    def test_zero_tests_and_missing_committed_selector_are_rejected(self):
        profile = next(task for task in self.registry["tasks"] if task["id"] == "J59")["profiles"][0]
        profile["suites"][0]["tests"] = []
        self.selector_root.joinpath("J59.json").write_text(
            json.dumps({"schema": m5.TASK_SELECTOR_SCHEMA, "task": "J59", "selectors": {
                profile["selector"]: []}}), encoding="utf-8")
        with self.assertRaises(ValueError):
            self.validate()

        self.registry["tasks"][-1]["profiles"] = [j59_e2e_profile()]
        self.selector_root.joinpath("J59.json").unlink()
        with mock.patch.object(m5, "REPOSITORY", self.root), \
             mock.patch.object(m5, "SELECTOR_ROOT", self.selector_root):
            with self.assertRaisesRegex(ValueError, "missing, linked or oversized"):
                m5.validate_j59_3_receipt(
                    self.report, self.provenance, self.registry, self.commit, self.tree, self.run_id)

    def test_copied_evidence_bundle_is_hash_bound_and_revalidated(self):
        summary, selector_digest = self.validate()
        run_root = self.root / "run"
        evidence_root = run_root / "j59-3-evidence"
        evidence_root.mkdir(parents=True)
        report_data = json.dumps(self.report, sort_keys=True).encode()
        provenance_data = json.dumps(self.provenance, sort_keys=True).encode()
        (evidence_root / "report.json").write_bytes(report_data)
        (evidence_root / "provenance.json").write_bytes(provenance_data)
        manifest = {
            "schema": m5.J59_E2E_EVIDENCE_SCHEMA,
            "source_commit": self.commit,
            "source_tree": self.tree,
            "report_file": "j59-3-evidence/report.json",
            "report_sha256": hashlib.sha256(report_data).hexdigest(),
            "provenance_file": "j59-3-evidence/provenance.json",
            "provenance_sha256": hashlib.sha256(provenance_data).hexdigest(),
            "selector_sha256": selector_digest,
        }
        with mock.patch.object(m5, "REPOSITORY", self.root), \
             mock.patch.object(m5, "SELECTOR_ROOT", self.selector_root), \
             mock.patch.object(m5.subprocess, "check_output",
                               side_effect=[self.tracked, self.selector_bytes]):
            self.assertEqual(summary, m5.validate_j59_e2e_bundle(
                run_root, manifest, self.registry, self.commit, self.tree, self.run_id))
        changed_report = {**self.report, "image_digest": "sha256:" + "f" * 64}
        (evidence_root / "report.json").write_bytes(json.dumps(changed_report, sort_keys=True).encode())
        with self.assertRaisesRegex(ValueError, "differs from its evidence manifest"):
            m5.validate_j59_e2e_bundle(run_root, manifest, self.registry,
                                       self.commit, self.tree, self.run_id)
def write_predecessor_summary_bundle(run_root, registry, commit, tree):
    summary_root = Path(run_root) / "predecessor-summaries"
    summary_root.mkdir(parents=True, exist_ok=True)
    for task_id in m5.PREDECESSOR_TASKS:
        summary = task_summary(registry, task_id, commit, tree, f"summary-{task_id.lower()}")
        (summary_root / f"required-summary-{task_id}.json").write_text(
            json.dumps(summary, sort_keys=True), encoding="utf-8")
    manifest = m5.collect_predecessor_summaries(summary_root, registry, commit, tree)
    (Path(run_root) / "predecessor-summary-manifest.json").write_text(
        json.dumps(manifest, sort_keys=True), encoding="utf-8")
    return manifest


class RegistryTest(unittest.TestCase):
    def setUp(self):
        self.registry = pending_registry()

    def test_pending_registry_fixture_lists_every_task_and_marks_everything_pending(self):
        summary = m5.pending_summary(self.registry)
        self.assertEqual("pending", summary["status"])
        self.assertEqual(m5.TASKS, set(summary["tasks"]))
        self.assertEqual({"pending"}, set(summary["tasks"].values()))
        self.assertEqual(m5.REQUIREMENTS, set(summary["stage_requirements"]))

    def test_missing_or_duplicate_task_fails(self):
        for change in ("missing", "duplicate"):
            with self.subTest(change=change):
                registry = copy.deepcopy(self.registry)
                if change == "missing":
                    registry["tasks"].pop()
                else:
                    registry["tasks"][-1] = copy.deepcopy(registry["tasks"][0])
                with self.assertRaises(ValueError):
                    m5.validate_registry_document(registry)

    def test_missing_or_duplicate_stage_requirement_fails(self):
        for change in ("missing", "duplicate"):
            with self.subTest(change=change):
                registry = copy.deepcopy(self.registry)
                if change == "missing":
                    registry["stage_requirements"].pop()
                else:
                    registry["stage_requirements"].append(registry["stage_requirements"][0])
                with self.assertRaises(ValueError):
                    m5.validate_registry_document(registry)

    def test_repository_j59_selector_binds_only_the_real_receipt_matrix(self):
        registry = m5.expand_public_profiles(m5.REPOSITORY, m5.read_json(m5.REGISTRY))
        selector = m5.read_json(m5.SELECTOR_ROOT / "J59.json")
        profiles = m5.validate_task_selector(registry, "J59", selector)
        profile = next(task for task in registry["tasks"] if task["id"] == "J59")["profiles"][0]
        tests = {case["test"] for item in profiles.values() for case in item["cases"]}
        self.assertEqual(set(m5.J59_E2E_SCENARIOS + m5.J59_E2E_LIFECYCLE), tests)
        self.assertEqual(m5.J59_E2E_REQUIREMENTS, set(profile["requirements"]))
        self.assertIsNone(profile["producer"])
        with self.assertRaisesRegex(ValueError, "invalid profile producer"):
            m5.validate_profile(profile)
        with self.assertRaisesRegex(ValueError, "J59.3 evidence bundle"):
            m5.validate_profile_result(
                Path("."), profile, {"id": profile["id"], "status": "passed"},
                "a" * 40, "b" * 40, "J59", "run", 0, 1,
            )

    def test_profile_without_valid_producer_is_rejected(self):
        profile = {"id": "candidate", "selector": "case", "suites": [], "artifacts": [],
                   "requirements": [], "image": None}
        for producer in (None, {"path": "../producer", "args": [], "timeout_seconds": 1},
                         {"path": "scripts/verify/producer", "args": [1], "timeout_seconds": 1},
                         {"path": "scripts/verify/producer", "args": [], "timeout_seconds": 0}):
            with self.subTest(producer=producer), self.assertRaises(ValueError):
                m5.validate_profile({**profile, "producer": producer})
        with self.assertRaises(ValueError):
            m5.validate_profile(profile)


    def test_profile_evidence_paths_share_one_namespace(self):
        profile = task_profile("J59")
        profile["image"] = {
            "manifest": "image/manifest.json",
            "config": "image/config.json",
            "layers": ["image/layer.tar"],
        }
        profile["requirements"] = ["runtime-image"]
        profile["runtime_image"] = {
            "runtime_root": "package/runtime",
            "archive": "runtime-image.tar",
            "observation": "runtime-observation.json",
        }
        m5.validate_profile(profile)

        duplicate = copy.deepcopy(profile)
        duplicate["image"]["config"] = profile["suites"][0]["path"]
        with self.assertRaisesRegex(ValueError, "duplicate evidence path"):
            m5.validate_profile(duplicate)

        overlap = copy.deepcopy(profile)
        overlap["artifacts"][0]["path"] = "package/runtime/result.json"
        with self.assertRaisesRegex(ValueError, "runtime-image paths overlap profile evidence"):
            m5.validate_profile(overlap)


class TaskSelectorTest(unittest.TestCase):
    def setUp(self):
        self.registry = pending_registry()
        self.profile = task_profile("J59")
        next(task for task in self.registry["tasks"] if task["id"] == "J59")["profiles"] = [self.profile]
        self.document = {
            "schema": m5.TASK_SELECTOR_SCHEMA,
            "task": "J59",
            "selectors": {
                self.profile["selector"]: [{"suite": "fixture.J59", "test": "J59Required"}],
            },
        }

    def test_selector_cases_must_match_registered_profile_suites(self):
        profile_selectors = m5.validate_task_selector(self.registry, "J59", self.document)
        self.assertEqual({
            self.profile["id"]: {
                "selector": self.profile["selector"],
                "cases": [{"suite": "fixture.J59", "test": "J59Required"}],
            },
        }, profile_selectors)

    def test_selector_rejects_missing_extra_and_duplicate_cases(self):
        mutations = (
            lambda document: document["selectors"].pop(self.profile["selector"]),
            lambda document: document["selectors"][self.profile["selector"]].append(
                {"suite": "fixture.J59", "test": "unexpected"}),
            lambda document: document["selectors"][self.profile["selector"]].append(
                {"suite": "fixture.J59", "test": "J59Required"}),
        )
        for mutate in mutations:
            document = copy.deepcopy(self.document)
            mutate(document)
            with self.subTest(document=document), self.assertRaises(ValueError):
                m5.validate_task_selector(self.registry, "J59", document)

    def test_selector_rejects_unknown_schema_task_and_empty_profiles(self):
        for key, value in (("schema", "other/v1"), ("task", "J58")):
            document = copy.deepcopy(self.document)
            document[key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                m5.validate_task_selector(self.registry, "J59", document)
        registry = copy.deepcopy(self.registry)
        next(task for task in registry["tasks"] if task["id"] == "J59")["profiles"] = []
        with self.assertRaisesRegex(ValueError, "no registered profiles"):
            m5.validate_task_selector(registry, "J59", {**self.document, "selectors": {}})

    def test_committed_selector_loader_checks_exact_candidate_blob(self):
        with tempfile.TemporaryDirectory(prefix="m5-task-selector-") as temporary:
            root = Path(temporary)
            selector_root = root / "testkit/cases/m5"
            selector_root.mkdir(parents=True)
            selector_path = selector_root / "J59.json"
            data = json.dumps(self.document, sort_keys=True).encode("utf-8")
            selector_path.write_bytes(data)
            git_blob = hashlib.sha1(b"blob " + str(len(data)).encode() + b"\0" + data).hexdigest()
            tracked = f"100644 {git_blob} 0\ttestkit/cases/m5-stage-selectors/J59.json\n"
            with mock.patch.object(m5, "REPOSITORY", root), \
                 mock.patch.object(m5, "SELECTOR_ROOT", selector_root), \
                 mock.patch.object(m5.subprocess, "check_output", side_effect=[tracked, data]):
                _, digest, _ = m5.load_task_selector(self.registry, "J59", require_committed=True)
            self.assertEqual(hashlib.sha256(data).hexdigest(), digest)

            with mock.patch.object(m5, "REPOSITORY", root), \
                 mock.patch.object(m5, "SELECTOR_ROOT", selector_root), \
                 mock.patch.object(m5.subprocess, "check_output", side_effect=["", b""]):
                with self.assertRaisesRegex(ValueError, "not committed"):
                    m5.load_task_selector(self.registry, "J59", require_committed=True)

    def test_selector_cli_advertises_only_a_committed_candidate_selector(self):
        with tempfile.TemporaryDirectory(prefix="m5-selector-cli-") as temporary:
            root = Path(temporary)
            selector_root = root / "testkit/cases/m5"
            selector_root.mkdir(parents=True)
            data = json.dumps(self.document, sort_keys=True).encode("utf-8")
            (selector_root / "J59.json").write_bytes(data)
            git_blob = hashlib.sha1(b"blob " + str(len(data)).encode() + b"\0" + data).hexdigest()
            tracked = f"100644 {git_blob} 0\ttestkit/cases/m5-stage-selectors/J59.json\n"
            registry_path = root / "registry.json"
            registry_path.write_text(json.dumps(self.registry), encoding="utf-8")
            output = io.StringIO()
            with mock.patch.object(m5, "REPOSITORY", root), \
                 mock.patch.object(m5, "SELECTOR_ROOT", selector_root), \
                 mock.patch.object(m5, "REGISTRY", registry_path), \
                 mock.patch.object(m5, "committed_registry", return_value=(
                     "a" * 40, "b" * 40, "c" * 64)), \
                 mock.patch.object(m5.subprocess, "check_output", side_effect=[tracked, data]), \
                 mock.patch("sys.argv", ["m5-j59-report.py", "--validate-task-selector", "J59"]), \
                 redirect_stdout(output):
                self.assertEqual(0, m5.main())
            self.assertEqual(hashlib.sha256(data).hexdigest(),
                             json.loads(output.getvalue())["selector_sha256"])


class PredecessorSummaryTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="m5-predecessor-summary-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.summary_root = self.root / "inputs"
        self.summary_root.mkdir()
        self.registry = pending_registry()
        for task_id in m5.PREDECESSOR_TASKS:
            next(task for task in self.registry["tasks"] if task["id"] == task_id)["profiles"] = [
                task_profile(task_id),
            ]
        next(task for task in self.registry["tasks"] if task["id"] == "J59")["profiles"] = [
            task_profile("J59"),
        ]
        self.commit = "a" * 40
        self.tree = "b" * 40
        for task_id in m5.PREDECESSOR_TASKS:
            summary = task_summary(
                self.registry, task_id, self.commit, self.tree, f"summary-{task_id.lower()}")
            (self.summary_root / f"required-summary-{task_id}.json").write_text(
                json.dumps(summary, sort_keys=True), encoding="utf-8")

    def test_same_candidate_summaries_produce_a_bound_manifest(self):
        manifest = m5.collect_predecessor_summaries(
            self.summary_root, self.registry, self.commit, self.tree)
        self.assertEqual(m5.PREDECESSOR_SUMMARY_SCHEMA, manifest["schema"])
        self.assertEqual("J59", manifest["task"])
        self.assertEqual(self.commit, manifest["source_commit"])
        self.assertEqual(self.tree, manifest["source_tree"])
        self.assertEqual(set(m5.PREDECESSOR_TASKS), set(manifest["predecessors"]))
        self.assertEqual("summary-j50", manifest["predecessors"]["J50"]["run_id"])

    def test_composition_rejects_missing_stage_coverage_despite_passing_task_reports(self):
        j59 = task_summary(self.registry, "J59", self.commit, self.tree, "composed")
        with mock.patch.object(m5, "validate_j59_3_input_root", return_value={"summary": j59}):
            with self.assertRaisesRegex(ValueError, "lack required evidence"):
                m5.compose_stage_summary(
                    self.summary_root, self.root, self.registry, self.commit, self.tree, "composed")

    def test_composition_binds_all_receipts_and_totals_the_registered_cases(self):
        first = self.registry["tasks"][0]["profiles"][0]
        first["requirements"] = sorted(set(m5.REQUIREMENTS) - {"runtime-image"})
        self.registry["tasks"][-1]["profiles"][0]["requirements"] = ["runtime-image"]
        self.registry["tasks"][-1]["profiles"][0]["runtime_image"] = {
            "runtime_root": "runtime", "archive": "image.tar", "observation": "observation.json",
        }
        (self.summary_root / "required-summary-J50.json").write_text(json.dumps(
            task_summary(self.registry, "J50", self.commit, self.tree, "summary-j50")),
            encoding="utf-8")
        j59 = task_summary(self.registry, "J59", self.commit, self.tree, "composed")
        with mock.patch.object(m5, "validate_j59_3_input_root",
                               return_value={"summary": j59, "report_sha256": "1" * 64}):
            result = m5.compose_stage_summary(
                self.summary_root, self.root, self.registry, self.commit, self.tree, "composed")
        self.assertEqual("passed", result["summary"]["status"])
        self.assertEqual(len(self.registry["tasks"]), result["summary"]["tests"])
        self.assertEqual(set(m5.PREDECESSOR_TASKS), set(result["predecessor_evidence"]["predecessors"]))
        self.assertEqual({"report_sha256": "1" * 64}, result["j59_evidence"])

    def test_report_cli_validates_predecessor_task_summaries(self):
        registry_path = self.root / "registry.json"
        registry_path.write_text(json.dumps(self.registry), encoding="utf-8")
        output = io.StringIO()
        with mock.patch.object(m5, "REGISTRY", registry_path), \
             mock.patch.object(m5, "committed_registry", return_value=(
                 self.commit, self.tree, "c" * 64)), \
             mock.patch("sys.argv", ["m5-j59-report.py", "--validate-predecessor-summaries",
                                     str(self.summary_root)]), redirect_stdout(output):
            self.assertEqual(0, m5.main())
        manifest = json.loads(output.getvalue())
        self.assertEqual(set(m5.PREDECESSOR_TASKS), set(manifest["predecessors"]))

    def test_missing_or_wrong_candidate_summary_is_rejected(self):
        (self.summary_root / "required-summary-J58.json").unlink()
        with self.assertRaisesRegex(ValueError, "J58 task summary is missing"):
            m5.collect_predecessor_summaries(
                self.summary_root, self.registry, self.commit, self.tree)

        summary = task_summary(self.registry, "J58", "c" * 40, self.tree, "wrong-candidate")
        (self.summary_root / "required-summary-J58.json").write_text(
            json.dumps(summary, sort_keys=True), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "bound to another candidate"):
            m5.collect_predecessor_summaries(
                self.summary_root, self.registry, self.commit, self.tree)

    def test_summary_test_count_must_match_registered_cases(self):
        summary_path = self.summary_root / "required-summary-J50.json"
        summary = json.loads(summary_path.read_text(encoding="utf-8"))
        summary["tests"] += 1
        summary_path.write_text(json.dumps(summary, sort_keys=True), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "J50 task summary is incomplete"):
            m5.collect_predecessor_summaries(
                self.summary_root, self.registry, self.commit, self.tree)

    def test_skipped_or_aggregate_predecessor_summary_is_rejected(self):
        summary_path = self.summary_root / "required-summary-J50.json"
        summary = json.loads(summary_path.read_text(encoding="utf-8"))
        summary["profiles"]["required-J50"] = "pending"
        summary_path.write_text(json.dumps(summary), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "out-of-scope evidence"):
            m5.collect_predecessor_summaries(
                self.summary_root, self.registry, self.commit, self.tree)

        summary["profiles"]["required-J50"] = "passed"
        summary["aggregate_status"] = "passed"
        summary_path.write_text(json.dumps(summary), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "another candidate"):
            m5.collect_predecessor_summaries(
                self.summary_root, self.registry, self.commit, self.tree)

    def test_snapshot_manifest_rejects_tampered_or_changed_receipts(self):
        run_root = self.root / "run-1"
        run_root.mkdir()
        manifest = write_predecessor_summary_bundle(
            run_root, self.registry, self.commit, self.tree)
        self.assertEqual(manifest, m5.validate_predecessor_summary_bundle(
            run_root, self.registry, self.commit, self.tree))
        receipt = run_root / "predecessor-summaries/required-summary-J50.json"
        receipt.write_bytes(receipt.read_bytes() + b"\n")
        with self.assertRaisesRegex(ValueError, "differs from its manifest"):
            m5.validate_predecessor_summary_bundle(
                run_root, self.registry, self.commit, self.tree)


class ArtifactTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="m5-report-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name) / "run-1"
        self.root.mkdir()
        self.registry = pending_registry()
        self.profile = {"id": "fixture", "selector": "fixture-selector",
            "producer": {"path": "scripts/verify/fixture-producer.sh", "args": [],
                         "timeout_seconds": 60}, "suites": [
            {"name": "fixture.Suite", "path": "reports/TEST-fixture.xml", "tests": ["required"]}],
            "artifacts": [{"path": "result.json", "kind": "m5-result"}],
            "requirements": ["backup"], "image": None}
        self.registry["tasks"][0]["profiles"] = [self.profile]
        self.commit = "a" * 40
        self.tree = "c" * 40
        self.registry_digest = "b" * 64
        self.profile_root = self.root / "J50" / "fixture"
        self.started = time.time_ns() - 1_000_000_000
        self.write_file("reports/TEST-fixture.xml", self.xml())
        self.write_file("result.json", self.artifact("J50", self.profile))
        self.result = {"id": "fixture", "task": "J50", "status": "passed", "selector": "fixture-selector",
                       "source_commit": self.commit, "run_id": self.root.name, "started_ns": self.started,
                       "finished_ns": time.time_ns(), "exit_code": 0,
                       "evidence": self.digests(), "image_digest": None}
        self.run = {"schema": "etcd-hbase-m5-run/v1", "run_id": self.root.name,
                    "source_commit": self.commit, "source_tree": self.tree,
                    "registry_sha256": self.registry_digest,
                    "dependency_status": "passed", "started_ns": self.started,
                    "finished_ns": time.time_ns(), "tasks": [
                        {"id": task["id"], "profiles": [self.result] if task["id"] == "J50" else []}
                        for task in self.registry["tasks"]]}
        self.save_run()

    def xml(self, name="required", tests="1", skipped="0", child="", run_id=None, task_id="J50"):
        run_id = self.root.name if run_id is None else run_id
        return (f'<testsuite name="fixture.Suite" tests="{tests}" failures="0" errors="0" '
                f'skipped="{skipped}"><properties><property name="m5.run.id" value="{run_id}"/>'
                f'<property name="m5.source.commit" value="{self.commit}"/>'
                f'<property name="m5.task.id" value="{task_id}"/>'
                f'<property name="m5.profile.id" value="fixture"/>'
                f'<property name="m5.selector" value="fixture-selector"/></properties>'
                f'<testcase classname="fixture.Suite" name="{name}">{child}</testcase></testsuite>').encode()

    def artifact(self, task, profile, status="passed"):
        return json.dumps({"schema": "etcd-hbase-m5-result/v1", "task": task, "profile": profile["id"],
                           "run_id": self.root.name, "source_commit": self.commit,
                           "selector": profile["selector"], "status": status,
                           "requirements": profile["requirements"]}).encode()

    def write_file(self, relative, data):
        path = self.profile_root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        return path

    def digests(self):
        paths = ["reports/TEST-fixture.xml", "result.json"]
        if self.profile["image"] is not None:
            paths.extend((self.profile["image"]["manifest"], self.profile["image"]["config"]))
            paths.extend(self.profile["image"]["layers"])
        return {path: hashlib.sha256((self.profile_root / path).read_bytes()).hexdigest() for path in paths}

    def save_run(self):
        (self.root / "run.json").write_text(json.dumps(self.run))

    def validate(self):
        self.run["finished_ns"] = time.time_ns()
        self.save_run()
        return m5.validate_artifact(self.root, self.registry, self.commit, self.tree,
                                    self.registry_digest)

    def replace_xml(self, content):
        self.write_file("reports/TEST-fixture.xml", content)
        self.result["evidence"] = self.digests()
        self.result["finished_ns"] = time.time_ns()

    def test_valid_partial_run_reports_only_observed_profile_passed(self):
        summary = self.validate()
        self.assertEqual("pending", summary["status"])
        self.assertEqual("passed", summary["tasks"]["J50"])
        self.assertEqual("pending", summary["tasks"]["J51"])
        self.assertEqual("passed", summary["stage_requirements"]["backup"])
        self.assertEqual(1, summary["tests"])

    def test_unexecuted_profile_is_pending(self):
        self.run["tasks"][0]["profiles"] = [{"id": "fixture", "status": "pending"}]
        summary = self.validate()
        self.assertEqual("pending", summary["profiles"]["J50"]["fixture"])
        self.assertEqual("pending", summary["tasks"]["J50"])

    def test_missing_task_or_profile_fails(self):
        self.run["tasks"].pop()
        with self.assertRaises(ValueError):
            self.validate()
        self.run["tasks"].append({"id": "J59", "profiles": []})
        self.run["tasks"][0]["profiles"] = []
        with self.assertRaises(ValueError):
            self.validate()

    def test_selector_dependency_and_source_mismatch_fail(self):
        for container, key, value in ((self.result, "selector", "wrong"),
                                      (self.run, "dependency_status", "failed"),
                                      (self.result, "source_commit", "c" * 40),
                                      (self.run, "source_commit", "c" * 40),
                                      (self.run, "registry_sha256", "c" * 64)):
            with self.subTest(key=key):
                old = container[key]
                container[key] = value
                with self.assertRaises(ValueError):
                    self.validate()
                container[key] = old

    def test_missing_zero_and_skipped_tests_fail(self):
        for xml in (self.xml(name="other"), self.xml(tests="0"),
                    self.xml(skipped="1"), self.xml(child="<skipped/>")):
            with self.subTest(xml=xml):
                self.replace_xml(xml)
                with self.assertRaises(ValueError):
                    self.validate()

    def test_stale_missing_or_modified_evidence_fails(self):
        path = self.profile_root / "reports/TEST-fixture.xml"
        os.utime(path, ns=(self.started - 1, self.started - 1))
        with self.assertRaises(ValueError):
            self.validate()
        self.replace_xml(self.xml())
        path.write_bytes(b"changed")
        self.result["finished_ns"] = time.time_ns()
        with self.assertRaises(ValueError):
            self.validate()
        path.unlink()
        with self.assertRaises(ValueError):
            self.validate()

    def test_old_xml_copied_into_a_new_run_is_rejected(self):
        self.replace_xml(self.xml(run_id="previous-run"))
        with self.assertRaisesRegex(ValueError, "provenance"):
            self.validate()

    def enable_image(self, image_commit=None):
        self.profile["image"] = {"manifest": "image/manifest.json", "config": "image/config.json",
                                 "layers": ["image/layer.tar.gz"]}
        image_commit = self.commit if image_commit is None else image_commit
        config = json.dumps({"config": {"Labels": {"org.opencontainers.image.revision": image_commit}}}).encode()
        layer = b"fixture layer"
        manifest = json.dumps({"schemaVersion": 2, "mediaType": "application/vnd.oci.image.manifest.v1+json",
                               "config": {"mediaType": "application/vnd.oci.image.config.v1+json",
                                          "size": len(config),
                                          "digest": "sha256:" + hashlib.sha256(config).hexdigest()},
                               "layers": [{"mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
                                           "size": len(layer),
                                           "digest": "sha256:" + hashlib.sha256(layer).hexdigest()}]}).encode()
        self.write_file("image/config.json", config)
        self.write_file("image/manifest.json", manifest)
        self.write_file("image/layer.tar.gz", layer)
        self.write_file("result.json", self.artifact("J50", self.profile))
        self.result["image_digest"] = "sha256:" + hashlib.sha256(manifest).hexdigest()
        self.result["evidence"] = self.digests()
        self.result["finished_ns"] = time.time_ns()

    def test_image_manifest_and_revision_are_bound_to_candidate(self):
        self.enable_image()
        self.assertEqual("passed", self.validate()["profiles"]["J50"]["fixture"])
        self.result["image_digest"] = "sha256:" + "0" * 64
        with self.assertRaisesRegex(ValueError, "image manifest digest"):
            self.validate()

    def test_unmodeled_observer_declaration_is_rejected(self):
        self.enable_image()
        self.result["observation"] = {"scope": "runtime-image-execution-only", "cleanup_confirmed": True,
                                      "run_id": self.root.name, "source_commit": self.commit}
        with self.assertRaises(ValueError):
            self.validate()
        del self.result["observation"]
        self.assertEqual("passed", self.validate()["profiles"]["J50"]["fixture"])

    def test_bad_image_digest_returns_nonzero_from_report_cli(self):
        self.enable_image()
        self.result["image_digest"] = "sha256:" + "0" * 64
        self.run["finished_ns"] = time.time_ns()
        self.save_run()
        registry_path = self.root / "registry.json"
        registry_path.write_text(json.dumps(self.registry))
        with mock.patch.object(m5, "REGISTRY", registry_path), \
             mock.patch.object(m5, "committed_registry", return_value=(self.commit, self.tree,
                                                                         self.registry_digest)), \
             mock.patch("sys.argv", ["m5-j59-report.py", "--artifact-root", str(self.root)]), \
             redirect_stderr(io.StringIO()):
            self.assertEqual(1, m5.main())

    def test_image_with_different_source_commit_is_rejected(self):
        self.enable_image(image_commit="f" * 40)
        with self.assertRaisesRegex(ValueError, "image configuration or source commit"):
            self.validate()

    def test_image_with_mismatched_config_digest_is_rejected(self):
        self.enable_image()
        self.write_file("image/config.json", b'{"config":{"Labels":{}}}')
        self.result["evidence"] = self.digests()
        self.result["finished_ns"] = time.time_ns()
        with self.assertRaisesRegex(ValueError, "image configuration or source commit"):
            self.validate()

    def test_image_with_mismatched_layer_is_rejected(self):
        self.enable_image()
        self.write_file("image/layer.tar.gz", b"different layer")
        self.result["evidence"] = self.digests()
        self.result["finished_ns"] = time.time_ns()
        with self.assertRaisesRegex(ValueError, "image layer"):
            self.validate()

    def test_runtime_image_requirement_needs_explicit_evidence_paths(self):
        self.profile["requirements"].append("runtime-image")
        with self.assertRaisesRegex(ValueError, "runtime root, archive, and observation"):
            self.validate()

    def test_unexpected_or_unsafe_profile_evidence_is_rejected(self):
        self.result["evidence"]["extra"] = "a" * 64
        with self.assertRaisesRegex(ValueError, "inventory"):
            self.validate()
        del self.result["evidence"]["extra"]
        self.profile["artifacts"] = [{"path": "../escape", "kind": "m5-result"}]
        with self.assertRaisesRegex(ValueError, "path"):
            self.validate()

    def test_failed_or_skipped_profile_is_never_pending_or_passed(self):
        for status in ("failed", "skipped"):
            with self.subTest(status=status):
                self.result["status"] = status
                with self.assertRaises(ValueError):
                    self.validate()

    def test_failed_result_artifact_is_rejected_even_with_matching_digest(self):
        self.write_file("result.json", self.artifact("J50", self.profile, status="failed"))
        self.result["evidence"] = self.digests()
        self.result["finished_ns"] = time.time_ns()
        with self.assertRaisesRegex(ValueError, "result artifact"):
            self.validate()

    def test_xml_from_another_task_is_rejected(self):
        self.replace_xml(self.xml(task_id="J51"))
        with self.assertRaisesRegex(ValueError, "provenance"):
            self.validate()

    def test_xml_selector_must_match_registry(self):
        self.replace_xml(self.xml().replace(b'fixture-selector', b'other-selector'))
        with self.assertRaisesRegex(ValueError, "provenance"):
            self.validate()

    def test_xml_entity_declarations_and_non_utf8_are_rejected(self):
        for data in (b'<!DOCTYPE x [<!ENTITY e "x">]>' + self.xml(), self.xml().decode().encode("utf-16")):
            with self.subTest(data=data[:30]):
                self.replace_xml(data)
                with self.assertRaises(ValueError):
                    self.validate()

    def test_pending_registry_marks_registered_profiles_pending(self):
        summary = m5.pending_summary(self.registry)
        self.assertEqual("pending", summary["profiles"]["J50"]["fixture"])

    def test_linked_evidence_is_rejected(self):
        report = self.profile_root / "reports/TEST-fixture.xml"
        target = self.root / "external.xml"
        target.write_bytes(report.read_bytes())
        report.unlink()
        report.symlink_to(target)
        with self.assertRaisesRegex(ValueError, "linked"):
            self.validate()

    def test_task_and_profile_exit_binding_are_required(self):
        for key, value in (("task", "J51"), ("exit_code", 1), ("run_id", "old-run")):
            with self.subTest(key=key):
                old = self.result[key]
                self.result[key] = value
                with self.assertRaises(ValueError):
                    self.validate()
                self.result[key] = old

    def test_registry_command_is_not_a_passing_run(self):
        registry_path = self.root / "registry.json"
        registry_path.write_text(json.dumps(self.registry))
        output = io.StringIO()
        with mock.patch.object(m5, "REGISTRY", registry_path), \
             mock.patch("sys.argv", ["m5-j59-report.py", "--validate-registry"]), redirect_stdout(output):
            self.assertEqual(0, m5.main())
        self.assertEqual("pending", json.loads(output.getvalue())["profiles"]["J50"]["fixture"])

    def test_task_report_contract_advertises_task_only_support(self):
        registry_path = self.root / "registry.json"
        registry_path.write_text(json.dumps(self.registry))
        output = io.StringIO()
        with mock.patch.object(m5, "REGISTRY", registry_path), \
             mock.patch("sys.argv", ["m5-j59-report.py", "--validate-task-contract", "J59"]), \
             redirect_stdout(output):
            self.assertEqual(0, m5.main())
        self.assertEqual({
            "schema": "etcd-hbase-m5-task-report/v1",
            "scope": "task-only",
            "task": "J59",
            "status": "supported",
        }, json.loads(output.getvalue()))

    def test_task_report_contract_supports_each_registered_task(self):
        for task_id in sorted(m5.TASKS):
            with self.subTest(task=task_id):
                summary = m5.task_report_contract(self.registry, task_id)
                self.assertEqual(task_id, summary["task"])
                self.assertEqual("supported", summary["status"])

    def test_pending_artifact_returns_nonzero(self):
        registry_path = self.root / "registry.json"
        registry_path.write_text(json.dumps(self.registry))
        output = io.StringIO()
        with mock.patch.object(m5, "REGISTRY", registry_path), \
             mock.patch.object(m5, "committed_registry", return_value=(self.commit, self.tree,
                                                                         self.registry_digest)), \
             mock.patch("sys.argv", ["m5-j59-report.py", "--artifact-root", str(self.root)]), redirect_stdout(output):
            self.assertEqual(1, m5.main())
        self.assertEqual("pending", json.loads(output.getvalue())["status"])

    def test_candidate_change_during_validation_fails(self):
        registry_path = self.root / "registry.json"
        registry_path.write_text(json.dumps(self.registry))
        errors = io.StringIO()
        with mock.patch.object(m5, "REGISTRY", registry_path), \
             mock.patch.object(m5, "committed_registry", side_effect=[
                 (self.commit, self.tree, self.registry_digest),
                 ("d" * 40, "e" * 40, self.registry_digest)]), \
             mock.patch("sys.argv", ["m5-j59-report.py", "--artifact-root", str(self.root)]), redirect_stderr(errors):
            self.assertEqual(1, m5.main())
        self.assertIn("candidate changed", errors.getvalue())

    def test_task_only_cli_supports_registered_non_j59_task(self):
        self.validate()
        registry_path = self.root / "registry.json"
        registry_path.write_text(json.dumps(self.registry), encoding="utf-8")
        output = io.StringIO()
        arguments = ["m5-j59-report.py", "--artifact-root", str(self.root), "--task", "J50"]
        with mock.patch.object(m5, "REGISTRY", registry_path), \
             mock.patch.object(m5, "load_task_selector", return_value=(None, "d" * 64, {})), \
             mock.patch.object(m5, "committed_registry", return_value=(
                 self.commit, self.tree, self.registry_digest)), \
             mock.patch("sys.argv", arguments), redirect_stdout(output):
            self.assertEqual(0, m5.main())
        summary = json.loads(output.getvalue())
        self.assertEqual("J50", summary["task"])
        self.assertEqual("passed", summary["status"])


class RuntimeImageArtifactTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="m5-report-runtime-image-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name) / "runtime-run"
        self.root.mkdir()
        self.registry = pending_registry()
        self.commit = "a" * 40
        self.tree = "b" * 40
        self.registry_digest = "c" * 64
        self.started = time.time_ns() - 1_000_000_000
        self.profile = {
            "id": "runtime-image",
            "selector": "j59-runtime-image",
            "producer": {"path": "scripts/verify/fixture-producer.sh", "args": [],
                         "timeout_seconds": 60},
            "suites": [{"name": "fixture.RuntimeImage", "path": "reports/runtime.xml",
                        "tests": ["runtimeImageProbe"]}],
            "artifacts": [{"path": "result.json", "kind": "m5-result"}],
            "requirements": ["runtime-image"],
            "image": None,
            "runtime_image": {"runtime_root": "public-build/runtime", "archive": "image/runtime.tar",
                              "observation": "image/observation.json"},
        }
        j59 = next(task for task in self.registry["tasks"] if task["id"] == "J59")
        j59["profiles"] = [self.profile]
        self.profile_root = self.root / "J59" / self.profile["id"]
        self.write_file("reports/runtime.xml", self.xml())
        self.package_root = create_runtime_package(self.profile_root, self.commit, self.tree)
        self.package = evidence.validate_runtime_package(self.package_root, self.commit, self.tree)
        self.observer = m5.runtime_image_observer()
        self.token = "d" * 32
        self.container = "e" * 64
        self.layer = b"synthetic runtime image layer"
        self.binding = {"run_id": self.root.name, "task": "J59", "profile": self.profile["id"],
                        "selector": self.profile["selector"], "source_commit": self.commit,
                        "source_tree": self.tree}
        package_binding = {"source_commit": self.commit, "source_tree": self.tree,
                           "runtime_sha256": self.package["runtime_sha256"],
                           "package_sha256": self.package["package_sha256"]}
        labels = {
            self.observer.OWNER_LABEL: self.token,
            self.observer.REVISION_LABEL: self.commit,
            self.observer.TREE_LABEL: self.tree,
            self.observer.RUNTIME_LABEL: self.package["runtime_sha256"],
            self.observer.PACKAGE_LABEL: self.package["package_sha256"],
        }
        config = json.dumps({
            "architecture": "amd64", "os": "linux", "config": {"Labels": labels},
            "rootfs": {"type": "layers", "diff_ids": [
                "sha256:" + hashlib.sha256(self.layer).hexdigest()]},
        }, sort_keys=True, separators=(",", ":")).encode()
        self.image_id = "sha256:" + hashlib.sha256(config).hexdigest()
        self.archive_path = self.profile_root / self.profile["runtime_image"]["archive"]
        self.write_file(self.profile["runtime_image"]["archive"], docker_save_archive(config, self.layer))
        self.image = self.observer.validate_saved_image(
            self.archive_path, self.image_id, package_binding, self.token)
        probe_binding = {**self.binding, **package_binding}
        self.observation = {
            "schema": self.observer.OBSERVATION_SCHEMA,
            "scope": self.observer.OBSERVATION_SCOPE,
            **self.binding,
            "package": self.package,
            "image": self.image,
            "image_id": self.image_id,
            "container_id": self.container,
            "owner_token": self.token,
            "probe": {
                **probe_binding,
                "schema": "etcd-hbase-m5-image-probe/v1",
                "scope": "j59-runtime-image",
                "status": "passed",
                "container_id": self.container,
                "image_id": self.image_id,
                "checks": list(self.observer.CLIENT_PROBE_CHECKS),
                "started_ns": self.started + 2,
                "finished_ns": self.started + 3,
            },
            "started_ns": self.started + 1,
            "finished_ns": self.started + 5,
            "cleanup": {"confirmed": True, "finished_ns": self.started + 4},
        }
        observation_path = self.profile["runtime_image"]["observation"]
        self.write_file(observation_path,
                        json.dumps(self.observation, sort_keys=True, separators=(",", ":")).encode())
        result_artifact = {
            "schema": "etcd-hbase-m5-result/v1", "task": "J59", "profile": self.profile["id"],
            "run_id": self.root.name, "source_commit": self.commit,
            "selector": self.profile["selector"], "status": "passed",
            "requirements": self.profile["requirements"],
        }
        self.write_file("result.json", json.dumps(result_artifact).encode())
        evidence_paths = [suite["path"] for suite in self.profile["suites"]]
        evidence_paths.extend(artifact["path"] for artifact in self.profile["artifacts"])
        evidence_paths.extend((self.profile["runtime_image"]["archive"], observation_path))
        evidence_digests = {
            path: hashlib.sha256((self.profile_root / path).read_bytes()).hexdigest()
            for path in evidence_paths
        }
        self.result = {
            "id": self.profile["id"], "task": "J59", "status": "passed",
            "selector": self.profile["selector"], "source_commit": self.commit,
            "run_id": self.root.name, "started_ns": self.started,
            "finished_ns": time.time_ns(), "exit_code": 0,
            "evidence": evidence_digests, "image_digest": None,
        }
        self.run = {
            "schema": "etcd-hbase-m5-run/v1", "run_id": self.root.name,
            "source_commit": self.commit, "source_tree": self.tree,
            "registry_sha256": self.registry_digest, "dependency_status": "passed",
            "started_ns": self.started, "finished_ns": time.time_ns(),
            "tasks": [{"id": task["id"], "profiles": [self.result] if task["id"] == "J59" else []}
                      for task in self.registry["tasks"]],
        }

    def xml(self):
        return (f'<testsuite name="fixture.RuntimeImage" tests="1" failures="0" errors="0" skipped="0">'
                f'<properties><property name="m5.run.id" value="{self.root.name}"/>'
                f'<property name="m5.source.commit" value="{self.commit}"/>'
                '<property name="m5.task.id" value="J59"/>'
                f'<property name="m5.profile.id" value="{self.profile["id"]}"/>'
                f'<property name="m5.selector" value="{self.profile["selector"]}"/></properties>'
                '<testcase classname="fixture.RuntimeImage" name="runtimeImageProbe"/></testsuite>').encode()

    def write_file(self, relative, content):
        path = self.profile_root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
        return path

    def refresh_observation(self, mutation):
        relative = self.profile["runtime_image"]["observation"]
        path = self.profile_root / relative
        value = json.loads(path.read_text(encoding="utf-8"))
        mutation(value)
        content = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
        path.write_bytes(content)
        self.result["evidence"][relative] = hashlib.sha256(content).hexdigest()
        self.result["finished_ns"] = time.time_ns()

    def validate(self):
        self.run["finished_ns"] = time.time_ns()
        (self.root / "run.json").write_text(json.dumps(self.run), encoding="utf-8")
        return m5.validate_artifact(self.root, self.registry, self.commit, self.tree,
                                    self.registry_digest)

    def validate_task_only(self):
        for task_id in m5.PREDECESSOR_TASKS:
            task = next(task for task in self.registry["tasks"] if task["id"] == task_id)
            if not task["profiles"]:
                task["profiles"] = [task_profile(task_id)]
        for item in self.run["tasks"]:
            if item["id"] != "J59" and not item["profiles"]:
                task = next(task for task in self.registry["tasks"] if task["id"] == item["id"])
                item["profiles"] = [
                    {"id": profile["id"], "status": "pending"} for profile in task["profiles"]
                ]
        write_predecessor_summary_bundle(self.root, self.registry, self.commit, self.tree)
        self.run["finished_ns"] = time.time_ns()
        (self.root / "run.json").write_text(json.dumps(self.run), encoding="utf-8")
        return m5.validate_task_artifact(self.root, self.registry, self.commit, self.tree,
                                         self.registry_digest, "J59")

    def test_task_only_summary_passes_j59_without_passing_the_m5_aggregate(self):
        summary = self.validate_task_only()

        self.assertEqual("etcd-hbase-m5-task-report/v1", summary["schema"])
        self.assertEqual("task-only", summary["scope"])
        self.assertEqual("J59", summary["task"])
        self.assertEqual("passed", summary["status"])
        self.assertEqual("pending", summary["aggregate_status"])
        self.assertEqual(self.commit, summary["source_commit"])
        self.assertEqual(self.tree, summary["source_tree"])
        self.assertEqual(self.root.name, summary["run_id"])
        self.assertEqual({self.profile["id"]: "passed"}, summary["profiles"])
        self.assertEqual(1, summary["tests"])
        self.assertEqual("passed", summary["stage_requirements"]["runtime-image"])
        self.assertEqual("pending", summary["tasks"]["J50"])

    def test_task_only_cli_returns_j59_success_with_aggregate_pending(self):
        self.validate_task_only()
        registry_path = self.root / "registry.json"
        registry_path.write_text(json.dumps(self.registry), encoding="utf-8")
        output = io.StringIO()
        arguments = ["m5-j59-report.py", "--artifact-root", str(self.root), "--task", "J59"]
        with mock.patch.object(m5, "REGISTRY", registry_path), \
             mock.patch.object(m5, "load_task_selector", return_value=(None, "d" * 64, {})), \
             mock.patch.object(m5, "committed_registry", return_value=(
                 self.commit, self.tree, self.registry_digest)), \
             mock.patch("sys.argv", arguments), redirect_stdout(output):
            self.assertEqual(0, m5.main())
        summary = json.loads(output.getvalue())
        self.assertEqual("passed", summary["status"])
        self.assertEqual("pending", summary["aggregate_status"])
        self.assertEqual("J59", summary["task"])

    def test_task_only_summary_rejects_missing_or_nonpassing_j59_evidence(self):
        for status in ("pending", "skipped", "failed"):
            with self.subTest(status=status):
                self.result["status"] = status
                with self.assertRaises(ValueError):
                    self.validate_task_only()
                self.result["status"] = "passed"

        self.registry["tasks"][-1]["profiles"] = []
        with self.assertRaisesRegex(ValueError, "no registered profiles"):
            self.validate_task_only()

    def test_task_only_summary_rejects_out_of_scope_passed_profiles(self):
        self.registry["tasks"][0]["profiles"] = [{
            "id": "outside-task", "selector": "outside-selector",
            "producer": {"path": "scripts/verify/fixture-producer.sh", "args": [],
                         "timeout_seconds": 60},
            "suites": [{"name": "fixture.Outside", "path": "reports/outside.xml",
                        "tests": ["outside"]}],
            "artifacts": [{"path": "outside-result.json", "kind": "m5-result"}],
            "requirements": [], "image": None,
        }]
        self.run["tasks"][0]["profiles"] = [{
            "id": "outside-task", "status": "passed",
        }]

        with self.assertRaisesRegex(ValueError, "out-of-scope task result"):
            self.validate_task_only()

    def test_runtime_image_passes_with_revalidated_package_archive_and_probe(self):
        summary = self.validate()
        self.assertEqual("passed", summary["profiles"]["J59"]["runtime-image"])
        self.assertEqual("passed", summary["stage_requirements"]["runtime-image"])
        self.assertEqual(self.tree, summary["source_tree"])
        self.assertEqual(1, summary["tests"])

    def test_runtime_image_rejects_missing_or_tampered_archive(self):
        self.archive_path.unlink()
        with self.assertRaisesRegex(ValueError, "missing evidence|inventory"):
            self.validate()

        self.write_file(self.profile["runtime_image"]["archive"], b"tampered archive")
        self.result["evidence"][self.profile["runtime_image"]["archive"]] = hashlib.sha256(
            b"tampered archive").hexdigest()
        with self.assertRaises(ValueError):
            self.validate()

    def test_runtime_image_rejects_failed_probe_wrong_binding_and_unconfirmed_cleanup(self):
        observation_path = self.profile["runtime_image"]["observation"]
        original = (self.profile_root / observation_path).read_bytes()
        mutations = (
            ("probe status", lambda value: value["probe"].__setitem__("status", "failed")),
            ("source tree", lambda value: value.__setitem__("source_tree", "f" * 40)),
            ("cleanup", lambda value: value["cleanup"].__setitem__("confirmed", False)),
            ("time window", lambda value: value.__setitem__("started_ns", self.started - 1)),
        )
        for label, mutation in mutations:
            with self.subTest(label=label):
                self.refresh_observation(mutation)
                with self.assertRaises(ValueError):
                    self.validate()
                (self.profile_root / observation_path).write_bytes(original)
                self.result["evidence"][observation_path] = hashlib.sha256(original).hexdigest()

    def test_runtime_package_files_must_be_created_inside_profile_window(self):
        build_evidence = self.package_root.parent / "build-evidence.json"
        os.utime(build_evidence, ns=(self.started - 1, self.started - 1))
        with self.assertRaisesRegex(ValueError, "profile run window"):
            self.validate()


class CandidateBindingTest(unittest.TestCase):
    def test_candidate_must_be_clean_and_match_committed_registry(self):
        with tempfile.TemporaryDirectory(prefix="m5-candidate-") as temporary:
            root = Path(temporary)
            registry = root / "registry.json"
            registry.write_bytes(b"committed registry")
            commit = "a" * 40
            with mock.patch.object(m5, "REPOSITORY", root), mock.patch.object(m5, "REGISTRY", registry):
                tree = "b" * 40
                with mock.patch.object(m5.subprocess, "check_output",
                                       side_effect=[commit, b"", tree, registry.read_bytes()]):
                    self.assertEqual((commit, tree, hashlib.sha256(registry.read_bytes()).hexdigest()),
                                     m5.committed_registry())
                with mock.patch.object(m5.subprocess, "check_output", side_effect=[commit, b"?? changed\n"]):
                    with self.assertRaisesRegex(ValueError, "clean"):
                        m5.committed_registry()
                with mock.patch.object(m5.subprocess, "check_output",
                                       side_effect=[commit, b"", tree, b"other"]):
                    with self.assertRaisesRegex(ValueError, "registry differs"):
                        m5.committed_registry()


if __name__ == "__main__":
    unittest.main()
