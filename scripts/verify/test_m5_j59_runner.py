#!/usr/bin/env python3
"""Synthetic checks for the J59 CLI, aggregate runner, and required summary."""

from contextlib import redirect_stderr, redirect_stdout
import copy
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock


SCRIPT = Path(__file__).with_name("m5-j59-runner.py")
SPEC = importlib.util.spec_from_file_location("m5_runner", SCRIPT)
runner = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(runner)

CANDIDATE = ("a" * 40, "b" * 40)


class PublicM5HelpTest(unittest.TestCase):
    def test_j59_help_documents_required_evidence_roots(self):
        root = SCRIPT.parents[2]
        result = subprocess.run(
            [str(root / "scripts/verify/m5.sh"), "--help"],
            cwd=root,
            capture_output=True,
            check=False,
            text=True,
        )

        self.assertEqual(0, result.returncode, result.stderr)
        task_line = next(line for line in result.stdout.splitlines() if "--task J59 " in line)
        all_line = next(line for line in result.stdout.splitlines() if "--all " in line)
        self.assertIn("--predecessor-summary-root", task_line)
        self.assertIn("--j59-evidence-root", task_line)
        self.assertIn("--j59-evidence-root", all_line)
        self.assertNotIn("--predecessor-summary-root", all_line)
        self.assertIn("report.json and provenance.json from the same candidate", result.stdout)
REPORT_STUB = r'''#!/usr/bin/env python3
import hashlib
import json
import os
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[2]
registry = json.loads((root / "testkit/cases/m5-cases.json").read_text())
task_ids = [task["id"] for task in registry["tasks"]]
profiles = {
    task["id"]: {profile["id"]: "pending" for profile in task["profiles"]}
    for task in registry["tasks"]
}
if sys.argv[1:] == ["--validate-registry"]:
    print(json.dumps({
        "status": "pending",
        "tasks": {task_id: "pending" for task_id in task_ids},
        "profiles": profiles,
        "stage_requirements": {name: "pending" for name in registry["stage_requirements"]},
    }, sort_keys=True))
    raise SystemExit(0)

if sys.argv[1:] == ["--validate-task-contract", "J59"]:
    print(json.dumps({
        "schema": "etcd-hbase-m5-task-report/v1",
        "scope": "task-only",
        "task": "J59",
        "status": "supported",
    }, sort_keys=True))
    raise SystemExit(0)

if len(sys.argv) == 3 and sys.argv[1] == "--validate-task-selector":
    task_id = sys.argv[2]
    selector_path = root / "testkit/cases/m5-stage-selectors" / f"{task_id}.json"
    document = json.loads(selector_path.read_text())
    task = next(item for item in registry["tasks"] if item["id"] == task_id)
    expected = {
        profile["selector"]: sorted(
            [{"suite": suite["name"], "test": test}
             for suite in profile["suites"] for test in suite["tests"]],
            key=lambda item: (item["suite"], item["test"]))
        for profile in task["profiles"]
    }
    if (document != {"schema": "etcd-hbase-m5-task-cases/v1", "task": task_id,
                    "selectors": expected} or not expected):
        raise SystemExit(1)
    print(json.dumps({
        "schema": "etcd-hbase-m5-task-cases/v1",
        "task": task_id,
        "status": "supported",
        "selector_sha256": hashlib.sha256(selector_path.read_bytes()).hexdigest(),
    }, sort_keys=True))
    raise SystemExit(0)

if len(sys.argv) == 5 and sys.argv[1] == "--validate-j59-3-evidence-root":
    evidence_root = Path(sys.argv[2])
    run_id = sys.argv[4]
    report_data = (evidence_root / "report.json").read_bytes()
    provenance_data = (evidence_root / "provenance.json").read_bytes()
    report = json.loads(report_data)
    provenance = json.loads(provenance_data)
    if (report.get("candidate_sha") != "a" * 40 or report.get("status") != "passed"
            or provenance.get("status") != "provenance-verified"):
        raise SystemExit(1)
    task = next(item for item in registry["tasks"] if item["id"] == "J59")
    requirements = {name for profile in task["profiles"] for name in profile["requirements"]}
    summary = {
        "schema": "etcd-hbase-m5-task-report/v1",
        "scope": "task-only",
        "task": "J59",
        "status": "passed",
        "aggregate_status": "pending",
        "source_commit": "a" * 40,
        "source_tree": "b" * 40,
        "run_id": run_id,
        "tasks": {task_id: "passed" if task_id == "J59" else "pending" for task_id in task_ids},
        "profiles": {profile["id"]: "passed" for profile in task["profiles"]},
        "stage_requirements": {
            name: "passed" if name in requirements else "pending"
            for name in registry["stage_requirements"]
        },
        "tests": sum(len(suite["tests"]) for profile in task["profiles"]
                     for suite in profile["suites"]),
    }
    selector = (root / "testkit/cases/m5-stage-selectors/J59.json").read_bytes()
    print(json.dumps({
        "summary": summary,
        "report_sha256": hashlib.sha256(report_data).hexdigest(),
        "provenance_sha256": hashlib.sha256(provenance_data).hexdigest(),
        "selector_sha256": hashlib.sha256(selector).hexdigest(),
    }, sort_keys=True))
    raise SystemExit(0)

if len(sys.argv) == 3 and sys.argv[1] == "--validate-predecessor-summaries":
    summary_root = Path(sys.argv[2])
    predecessor_tasks = [f"J{number}" for number in range(50, 59)]
    summaries = {}
    for task_id in predecessor_tasks:
        filename = f"required-summary-{task_id}.json"
        data = (summary_root / filename).read_bytes()
        summary = json.loads(data)
        task = next(item for item in registry["tasks"] if item["id"] == task_id)
        requirements = {name for profile in task["profiles"] for name in profile["requirements"]}
        expected_tasks = {
            item["id"]: "passed" if item["id"] == task_id else "pending"
            for item in registry["tasks"]
        }
        expected = {
            "schema": "etcd-hbase-m5-task-report/v1",
            "scope": "task-only",
            "task": task_id,
            "status": "passed",
            "aggregate_status": "pending",
            "source_commit": "a" * 40,
            "source_tree": "b" * 40,
            "run_id": f"summary-{task_id.lower()}",
            "tasks": expected_tasks,
            "profiles": {profile["id"]: "passed" for profile in task["profiles"]},
            "stage_requirements": {
                name: "passed" if name in requirements else "pending"
                for name in registry["stage_requirements"]
            },
            "tests": sum(len(suite["tests"])
                         for profile in task["profiles"] for suite in profile["suites"]),
        }
        if summary != expected:
            raise SystemExit(1)
        summaries[task_id] = {
            "file": filename,
            "sha256": hashlib.sha256(data).hexdigest(),
            "run_id": summary["run_id"],
            "tests": summary["tests"],
        }
    print(json.dumps({
        "schema": "etcd-hbase-m5-predecessor-summary-set/v1",
        "task": "J59",
        "source_commit": "a" * 40,
        "source_tree": "b" * 40,
        "predecessors": summaries,
    }, sort_keys=True))
    raise SystemExit(0)

if (len(sys.argv) == 3 or len(sys.argv) == 5) and sys.argv[1] == "--artifact-root":
    task_only = len(sys.argv) == 5 and sys.argv[3:] == ["--task", "J59"]
    if len(sys.argv) == 5 and not task_only:
        raise SystemExit(9)
    mode = os.environ.get("M5_TEST_REPORT_MODE", "pass")
    if mode.startswith("reject"):
        print(mode, file=sys.stderr)
        raise SystemExit(1)
    run_root = Path(sys.argv[2])
    run = json.loads((run_root / "run.json").read_text())
    evidence_manifest = run["j59_3_evidence"]
    for key in ("report", "provenance"):
        filename = evidence_manifest[key + "_file"]
        data = (run_root / filename).read_bytes()
        if hashlib.sha256(data).hexdigest() != evidence_manifest[key + "_sha256"]:
            raise SystemExit(1)
    if task_only:
        manifest = json.loads((run_root / "predecessor-summary-manifest.json").read_text())
        if set(manifest["predecessors"]) != {f"J{number}" for number in range(50, 59)}:
            raise SystemExit(1)
        for task_id, entry in manifest["predecessors"].items():
            data = (run_root / "predecessor-summaries" / entry["file"]).read_bytes()
            if hashlib.sha256(data).hexdigest() != entry["sha256"]:
                raise SystemExit(1)
        j59 = next(task for task in registry["tasks"] if task["id"] == "J59")
        j59_requirements = {
            requirement for profile in j59["profiles"] for requirement in profile["requirements"]
        }
        summary = {
            "schema": "etcd-hbase-m5-task-report/v1",
            "scope": "task-only",
            "task": "J59",
            "status": "passed",
            "aggregate_status": "pending",
            "tasks": {task_id: "passed" if task_id == "J59" else "pending" for task_id in task_ids},
            "profiles": {profile["id"]: "passed" for profile in j59["profiles"]},
            "stage_requirements": {
                name: "passed" if name in j59_requirements else "pending"
                for name in registry["stage_requirements"]
            },
            "source_commit": run["source_commit"],
            "source_tree": run["source_tree"],
            "run_id": run["run_id"],
            "tests": sum(
                len(suite["tests"])
                for profile in j59["profiles"]
                for suite in profile["suites"]
            ),
        }
    else:
        summary = {
            "status": "passed",
            "tasks": {task_id: "passed" for task_id in task_ids},
            "profiles": {
                task["id"]: {profile["id"]: "passed" for profile in task["profiles"]}
                for task in registry["tasks"]
            },
            "stage_requirements": {name: "passed" for name in registry["stage_requirements"]},
            "source_commit": run["source_commit"],
            "source_tree": run["source_tree"],
            "run_id": run["run_id"],
            "tests": sum(
                len(suite["tests"])
                for task in registry["tasks"]
                for profile in task["profiles"]
                for suite in profile["suites"]
            ),
        }
    if mode == "wrong-head":
        summary["source_commit"] = "c" * 40
    if mode == "wrong-tree":
        summary["source_tree"] = "d" * 40
    if mode == "wrong-run":
        summary["run_id"] = "previous-run"
    if mode == "zero-tests":
        summary["tests"] = 0
    if mode == "missing-task":
        summary["tasks"].pop("J59")
    if mode == "missing-profile":
        summary["profiles"] = {} if task_only else {"J59": {}}
    if mode == "skipped-profile":
        if task_only:
            summary["profiles"] = {key: "pending" for key in summary["profiles"]}
        else:
            summary["profiles"]["J59"] = {key: "pending" for key in summary["profiles"]["J59"]}
    if mode == "unexpected-aggregate-pass" and task_only:
        summary["aggregate_status"] = "passed"
    if mode == "out-of-scope-pass" and task_only:
        summary["tasks"]["J50"] = "passed"
    if mode == "out-of-scope-requirement" and task_only:
        unrelated = next(name for name in registry["stage_requirements"] if name not in j59_requirements)
        summary["stage_requirements"][unrelated] = "passed"
    print(json.dumps(summary, sort_keys=True))
    raise SystemExit(0)

raise SystemExit(9)
'''


def git(root, *arguments):
    return subprocess.run(
        ["git", "-C", str(root), *arguments],
        capture_output=True, text=True, check=True).stdout.strip()


def registry_with_profiles(*, populated):
    registry = {
        "schema": "etcd-hbase-m5-case-registry/v1",
        "tasks": [],
        "stage_requirements": sorted(runner.REQUIRED_STAGE_REQUIREMENTS),
    }
    requirements_by_task = {task_id: [] for task_id in runner.TASKS}
    requirements = sorted(runner.REQUIRED_STAGE_REQUIREMENTS - runner.J59_E2E_REQUIREMENTS)
    other_tasks = [task_id for task_id in runner.TASKS if task_id != "J59"]
    for index, requirement in enumerate(requirements):
        requirements_by_task[other_tasks[index % len(other_tasks)]].append(requirement)
    requirements_by_task["J59"] = sorted(runner.J59_E2E_REQUIREMENTS)

    for task_id in runner.TASKS:
        profiles = []
        if populated:
            is_j59 = task_id == "J59"
            profile = {
                "id": "j59-runtime-e2e" if is_j59 else "required",
                "selector": "j59-runtime-e2e" if is_j59 else f"{task_id}-required",
                "producer": {
                    "path": "scripts/verify/fixture-producer.sh",
                    "args": [],
                    "timeout_seconds": 60,
                },
                "suites": [{
                    "name": "j59-3.e2e" if is_j59 else f"fixture.{task_id}",
                    "path": "reports/j59-3.xml" if is_j59 else f"reports/TEST-{task_id}.xml",
                    "tests": ([*runner.J59_E2E_SCENARIOS, *runner.J59_E2E_LIFECYCLE]
                              if is_j59 else [f"{task_id}Required"]),
                }],
                "artifacts": [{"path": "result.json", "kind": "m5-result"}],
                "requirements": requirements_by_task[task_id],
                "image": None,
            }
            if is_j59:
                profile["runtime_image"] = {
                    "runtime_root": "public-build/runtime",
                    "archive": "image/runtime.tar",
                    "observation": "image/observation.json",
                }
            profiles.append(profile)
        registry["tasks"].append({"id": task_id, "profiles": profiles})
    return registry


def write_predecessor_summaries(root, registry):
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    for task_id in runner.PREDECESSOR_TASKS:
        task = next(item for item in registry["tasks"] if item["id"] == task_id)
        requirements = {
            requirement for profile in task["profiles"] for requirement in profile["requirements"]
        }
        summary = {
            "schema": runner.TASK_REPORT_SCHEMA,
            "scope": "task-only",
            "task": task_id,
            "status": "passed",
            "aggregate_status": "pending",
            "source_commit": CANDIDATE[0],
            "source_tree": CANDIDATE[1],
            "run_id": f"summary-{task_id.lower()}",
            "tasks": {
                registered["id"]: "passed" if registered["id"] == task_id else "pending"
                for registered in registry["tasks"]
            },
            "profiles": {profile["id"]: "passed" for profile in task["profiles"]},
            "stage_requirements": {
                name: "passed" if name in requirements else "pending"
                for name in registry["stage_requirements"]
            },
            "tests": sum(len(suite["tests"]) for profile in task["profiles"]
                         for suite in profile["suites"]),
        }
        (root / f"required-summary-{task_id}.json").write_text(
            json.dumps(summary, sort_keys=True), encoding="utf-8")


def write_profile_evidence(environment, registry):
    task_id = environment["M5_TASK_ID"]
    profile_id = environment["M5_PROFILE_ID"]
    profile = next(
        profile
        for task in registry["tasks"] if task["id"] == task_id
        for profile in task["profiles"] if profile["id"] == profile_id
    )
    root = Path(environment["M5_PROFILE_ROOT"])
    for suite in profile["suites"]:
        test_cases = "".join(
            f'<testcase classname="{suite["name"]}" name="{name}"/>'
            for name in suite["tests"]
        )
        properties = {
            "m5.run.id": environment["M5_RUN_ID"],
            "m5.source.commit": environment["M5_SOURCE_COMMIT"],
            "m5.task.id": task_id,
            "m5.profile.id": profile_id,
            "m5.selector": environment["M5_SELECTOR"],
        }
        property_xml = "".join(
            f'<property name="{name}" value="{value}"/>'
            for name, value in properties.items()
        )
        xml = (
            f'<testsuite name="{suite["name"]}" tests="{len(suite["tests"])}" '
            f'failures="0" errors="0" skipped="0"><properties>{property_xml}</properties>'
            f'{test_cases}</testsuite>'
        )
        path = root / suite["path"]
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(xml, encoding="utf-8")

    artifact = {
        "schema": "etcd-hbase-m5-result/v1",
        "task": task_id,
        "profile": profile_id,
        "run_id": environment["M5_RUN_ID"],
        "source_commit": environment["M5_SOURCE_COMMIT"],
        "selector": environment["M5_SELECTOR"],
        "status": "passed",
        "requirements": profile["requirements"],
    }
    artifact_path = root / profile["artifacts"][0]["path"]
    artifact_path.parent.mkdir(parents=True, exist_ok=True)
    artifact_path.write_text(json.dumps(artifact), encoding="utf-8")

class RunnerFixture(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="m5-j59-runner-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.artifact_root = self.root / ".artifacts/m5/run-synthetic"
        self.predecessor_temporary = tempfile.TemporaryDirectory(prefix="m5-predecessor-inputs-")
        self.addCleanup(self.predecessor_temporary.cleanup)
        self.predecessor_root = Path(self.predecessor_temporary.name)
        self.j59_evidence_temporary = tempfile.TemporaryDirectory(prefix="m5-j59-evidence-input-")
        self.addCleanup(self.j59_evidence_temporary.cleanup)
        self.j59_evidence_root = Path(self.j59_evidence_temporary.name)
        (self.j59_evidence_root / "report.json").write_text(
            json.dumps({"candidate_sha": CANDIDATE[0], "status": "passed"}), encoding="utf-8")
        (self.j59_evidence_root / "provenance.json").write_text(
            json.dumps({"status": "provenance-verified"}), encoding="utf-8")

    def create_repository(self, *, populated=False, omit_selector=None, covered_requirements=None):
        git(self.root, "init", "-q")
        git(self.root, "config", "user.name", "J59 synthetic test")
        git(self.root, "config", "user.email", "j59-test@example.invalid")
        report = self.root / runner.REPORT_PATH
        report.parent.mkdir(parents=True, exist_ok=True)
        report.write_text(REPORT_STUB, encoding="utf-8")
        registry = registry_with_profiles(populated=populated)
        if covered_requirements is not None:
            for task in registry["tasks"]:
                for profile in task["profiles"]:
                    profile["requirements"] = [
                        requirement for requirement in profile["requirements"]
                        if requirement in covered_requirements
                    ]
        registry_path = self.root / runner.REGISTRY_PATH
        registry_path.parent.mkdir(parents=True, exist_ok=True)
        registry_path.write_text(json.dumps(registry, sort_keys=True), encoding="utf-8")
        producer = self.root / "scripts/verify/fixture-producer.sh"
        producer.parent.mkdir(parents=True, exist_ok=True)
        producer.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        producer.chmod(0o755)
        observer = self.root / runner.RUNTIME_IMAGE_OBSERVER_PATH
        observer.parent.mkdir(parents=True, exist_ok=True)
        observer.write_text("#!/usr/bin/env python3\nraise SystemExit(0)\n", encoding="utf-8")
        selector_root = self.root / runner.TASK_CASE_ROOT
        selector_root.mkdir(parents=True, exist_ok=True)
        for task_id in runner.TASKS:
            if task_id == omit_selector:
                continue
            task = next(item for item in registry["tasks"] if item["id"] == task_id)
            selectors = {
                profile["selector"]: sorted(
                    [{"suite": suite["name"], "test": test}
                     for suite in profile["suites"] for test in suite["tests"]],
                    key=lambda item: (item["suite"], item["test"]))
                for profile in task["profiles"]
            }
            (selector_root / f"{task_id}.json").write_text(
                json.dumps({"schema": runner.TASK_SELECTOR_SCHEMA, "task": task_id,
                            "selectors": selectors}, sort_keys=True),
                encoding="utf-8")
        git(self.root, "add", runner.REPORT_PATH, runner.REGISTRY_PATH,
            "scripts/verify/fixture-producer.sh", runner.TASK_CASE_ROOT,
            runner.RUNTIME_IMAGE_OBSERVER_PATH)
        git(self.root, "commit", "-qm", "synthetic committed M5 contract")
        if populated:
            write_predecessor_summaries(self.predecessor_root, registry)
        return registry

    def run_main(self, registry, *, report_mode="pass", producer_exit=0, producer_error=None,
                 observer_exit=0, run_id=None, task_id=None, include_predecessors=True,
                 include_j59_evidence=True):
        run_id = run_id or self.artifact_root.name
        artifact_root = self.root / ".artifacts/m5" / run_id
        stdout, stderr = io.StringIO(), io.StringIO()
        observer_invocations = []
        profile_invocations = []
        clock = {"timestamp": 1_800_000_000_000_000_000}

        def next_timestamp():
            timestamp = clock["timestamp"]
            clock["timestamp"] += 10_000_000_000
            return timestamp

        def stamp_evidence(profile, profile_root):
            timestamp = clock["timestamp"] - 5_000_000_000
            paths, _, _ = runner.evidence_paths(profile)
            for relative in paths:
                path = Path(profile_root) / relative
                if path.is_file():
                    os.utime(path, ns=(timestamp, timestamp))

        def fake_producer(command, log_path, cwd, *, timeout, environment, stderr_path, termination_grace):
            if len(command) > 1 and Path(command[1]).name == Path(runner.RUNTIME_IMAGE_OBSERVER_PATH).name:
                arguments = command[2:]
                def option(name):
                    return arguments[arguments.index(name) + 1]
                runtime_root = Path(environment["M5_PROFILE_ROOT"]) / option("--runtime-root")
                runtime_root.mkdir(parents=True)
                archive = Path(environment["M5_PROFILE_ROOT"]) / option("--archive")
                observation = Path(environment["M5_PROFILE_ROOT"]) / option("--observation")
                archive.parent.mkdir(parents=True, exist_ok=True)
                observation.parent.mkdir(parents=True, exist_ok=True)
                archive.write_bytes(b"synthetic saved image")
                observation.write_text(json.dumps({
                    "run_id": environment["M5_RUN_ID"],
                    "source_commit": environment["M5_SOURCE_COMMIT"],
                    "source_tree": environment["M5_SOURCE_TREE"],
                }), encoding="utf-8")
                runtime_image = next(
                    profile for task in registry["tasks"] if task["id"] == environment["M5_TASK_ID"]
                    for profile in task["profiles"] if profile["id"] == environment["M5_PROFILE_ID"]
                )["runtime_image"]
                timestamp = clock["timestamp"] - 5_000_000_000
                for relative in (runtime_image["archive"], runtime_image["observation"]):
                    path = Path(environment["M5_PROFILE_ROOT"]) / relative
                    os.utime(path, ns=(timestamp, timestamp))
                observer_invocations.append({"command": command, "environment": environment.copy()})
                return observer_exit
            profile_invocations.append(environment["M5_TASK_ID"])
            write_profile_evidence(environment, registry)
            profile = next(
                profile for task in registry["tasks"] if task["id"] == environment["M5_TASK_ID"]
                for profile in task["profiles"] if profile["id"] == environment["M5_PROFILE_ID"]
            )
            stamp_evidence(profile, environment["M5_PROFILE_ROOT"])
            if producer_error is not None:
                raise producer_error
            return producer_exit

        task_arguments = ["--task", task_id] if task_id is not None else ["--all"]
        if task_id == "J59" and include_predecessors:
            task_arguments.extend(["--predecessor-summary-root", str(self.predecessor_root)])
        if include_j59_evidence:
            task_arguments.extend(["--j59-evidence-root", str(self.j59_evidence_root)])
        with mock.patch.object(runner, "ROOT", self.root), \
             mock.patch.object(runner, "candidate_source_identity", return_value=CANDIDATE), \
             mock.patch.object(runner, "run_logged", side_effect=fake_producer), \
             mock.patch.object(runner.time, "time_ns", side_effect=next_timestamp), \
             mock.patch.dict(os.environ, {"M5_TEST_REPORT_MODE": report_mode}, clear=False), \
             redirect_stdout(stdout), redirect_stderr(stderr):
            result = runner.main([
                "--scope", "public", *task_arguments, "--artifact-root", str(artifact_root),
            ])
        self.profile_invocations = profile_invocations
        return result, stdout.getvalue(), stderr.getvalue(), artifact_root, observer_invocations


class ReportBoundaryTest(RunnerFixture):
    def test_runner_does_not_import_report_module(self):
        self.assertFalse(hasattr(runner, "report"))

    def test_main_restores_callers_umask(self):
        registry = self.create_repository(populated=False)
        previous_umask = os.umask(0o022)
        try:
            result, _, errors, _, _ = self.run_main(registry)
            self.assertEqual(2, result, errors)
            self.assertEqual(0o022, os.umask(0o022))
        finally:
            os.umask(previous_umask)

    def test_registry_readiness_uses_the_committed_report_cli(self):
        self.create_repository(populated=False)
        with mock.patch.object(runner, "ROOT", self.root), \
             mock.patch.object(runner, "report_command", wraps=runner.report_command) as report_command:
            self.assertTrue(runner.report_contract_ready(self.root))
        self.assertEqual([
            ["--validate-registry"],
            ["--validate-task-contract", "J59"],
        ], [call.args[1] for call in report_command.call_args_list])

    def test_missing_task_report_contract_fails_closed_before_artifacts(self):
        registry = self.create_repository(populated=True)
        responses = [
            subprocess.CompletedProcess(
                ["m5-report.py"], 0, json.dumps(runner.expected_pending_summary(registry)), ""),
            subprocess.CompletedProcess(["m5-report.py"], 1, "", "task report mode unavailable"),
        ]
        with mock.patch.object(runner, "ROOT", self.root), \
             mock.patch.object(runner, "report_command", side_effect=responses):
            result, _, errors, artifact_root, _ = self.run_main(registry, task_id="J59")
        self.assertEqual(2, result)
        self.assertIn("NOT_READY", errors)
        self.assertIn("report contract is unavailable or invalid", errors)
        self.assertFalse(artifact_root.exists())

    def test_modified_report_blob_is_not_executed(self):
        self.create_repository(populated=False)
        (self.root / runner.REPORT_PATH).write_text("raise SystemExit('must not run')\n")
        with mock.patch.object(runner, "report_command") as report_command:
            self.assertFalse(runner.report_contract_ready(self.root))
        report_command.assert_not_called()

    def test_empty_profiles_keep_all_not_ready_without_artifacts(self):
        self.create_repository(populated=False)
        result, _, errors, artifact_root, _ = self.run_main(registry_with_profiles(populated=False))
        self.assertEqual(2, result)
        self.assertIn("NOT_READY", errors)
        self.assertIn("required profiles are not registered", errors)
        self.assertFalse(artifact_root.exists())

    def test_missing_per_task_selector_keeps_all_not_ready(self):
        registry = self.create_repository(populated=True, omit_selector="J59")
        result, _, errors, artifact_root, _ = self.run_main(registry)
        self.assertEqual(2, result)
        self.assertIn("committed per-task selector registries are missing", errors)
        self.assertFalse(artifact_root.exists())

    def test_uncovered_stage_requirement_keeps_all_not_ready(self):
        covered = set(runner.REQUIRED_STAGE_REQUIREMENTS) - {"restore"}
        registry = self.create_repository(populated=True, covered_requirements=covered)
        result, _, errors, artifact_root, _ = self.run_main(registry)
        self.assertEqual(2, result)
        self.assertIn("stage requirements have no registered profile", errors)
        self.assertFalse(artifact_root.exists())


class RequiredSummaryTest(RunnerFixture):
    def setUp(self):
        super().setUp()
        self.registry = registry_with_profiles(populated=True)
        self.summary = {
            "status": "passed",
            "tasks": {task_id: "passed" for task_id in runner.TASKS},
            "profiles": {
                task["id"]: {profile["id"]: "passed" for profile in task["profiles"]}
                for task in self.registry["tasks"]
            },
            "stage_requirements": {name: "passed" for name in runner.REQUIRED_STAGE_REQUIREMENTS},
            "source_commit": CANDIDATE[0],
            "source_tree": CANDIDATE[1],
            "run_id": self.artifact_root.name,
            "tests": 10,
        }

    def test_valid_required_summary_is_accepted(self):
        runner.validate_required_summary(self.summary, self.registry, CANDIDATE, self.artifact_root.name)

    def test_missing_or_nonpassing_required_evidence_is_rejected(self):
        mutations = (
            lambda value: value["tasks"].pop("J59"),
            lambda value: value["profiles"]["J59"].clear(),
            lambda value: value["stage_requirements"].__setitem__("restore", "pending"),
            lambda value: value.__setitem__("source_tree", "d" * 40),
            lambda value: value.__setitem__("tests", 0),
            lambda value: value.__setitem__("status", "pending"),
        )
        for mutate in mutations:
            with self.subTest(mutate=mutate):
                summary = copy.deepcopy(self.summary)
                mutate(summary)
                with self.assertRaises(ValueError):
                    runner.validate_required_summary(
                        summary, self.registry, CANDIDATE, self.artifact_root.name)

    def test_previous_candidate_or_run_summary_is_rejected(self):
        for field, value in (("source_commit", "c" * 40), ("source_tree", "d" * 40),
                             ("run_id", "previous-run")):
            with self.subTest(field=field):
                summary = copy.deepcopy(self.summary)
                summary[field] = value
                with self.assertRaisesRegex(ValueError, "another run/candidate"):
                    runner.validate_required_summary(
                        summary, self.registry, CANDIDATE, self.artifact_root.name)


class TaskSummaryTest(RunnerFixture):
    def setUp(self):
        super().setUp()
        self.registry = registry_with_profiles(populated=True)
        selected = next(task for task in self.registry["tasks"] if task["id"] == "J59")
        selected_requirements = {
            requirement for profile in selected["profiles"] for requirement in profile["requirements"]
        }
        self.summary = {
            "schema": runner.TASK_REPORT_SCHEMA,
            "scope": "task-only",
            "task": "J59",
            "status": "passed",
            "aggregate_status": "pending",
            "tasks": {task_id: "passed" if task_id == "J59" else "pending" for task_id in runner.TASKS},
            "profiles": {profile["id"]: "passed" for profile in selected["profiles"]},
            "stage_requirements": {
                requirement: "passed" if requirement in selected_requirements else "pending"
                for requirement in self.registry["stage_requirements"]
            },
            "source_commit": CANDIDATE[0],
            "source_tree": CANDIDATE[1],
            "run_id": self.artifact_root.name,
            "tests": sum(len(suite["tests"]) for profile in selected["profiles"]
                         for suite in profile["suites"]),
        }

    def validate(self, summary):
        return runner.validate_task_summary(
            summary, self.registry, CANDIDATE, self.artifact_root.name, "J59")

    def test_valid_task_summary_keeps_aggregate_pending(self):
        self.validate(self.summary)

    def test_task_summary_rejects_out_of_scope_or_incomplete_statuses(self):
        for name, mutate in (
                ("aggregate pass", lambda value: value.__setitem__("aggregate_status", "passed")),
                ("other task pass", lambda value: value["tasks"].__setitem__("J50", "passed")),
                ("missing task", lambda value: value["tasks"].pop("J59")),
                ("missing profile", lambda value: value["profiles"].clear()),
                ("skipped profile", lambda value: value["profiles"].__setitem__(
                    next(iter(value["profiles"])), "pending")),
                ("out-of-scope requirement", lambda value: value["stage_requirements"].__setitem__(
                    next(requirement for requirement, status in value["stage_requirements"].items()
                         if status == "pending"), "passed")),
                ("wrong test count", lambda value: value.__setitem__("tests", 2)),
                ("zero tests", lambda value: value.__setitem__("tests", 0)),
                ("pending task", lambda value: value.__setitem__("status", "pending"))):
            with self.subTest(name=name):
                summary = copy.deepcopy(self.summary)
                mutate(summary)
                with self.assertRaises(ValueError):
                    self.validate(summary)

    def test_task_summary_is_bound_to_this_candidate_and_run(self):
        for field, value in (("source_commit", "c" * 40), ("source_tree", "d" * 40),
                             ("run_id", "previous-run")):
            with self.subTest(field=field):
                summary = copy.deepcopy(self.summary)
                summary[field] = value
                with self.assertRaisesRegex(ValueError, "another run/candidate"):
                    self.validate(summary)


class TaskOnlyExecutionTest(RunnerFixture):
    def test_summary_snapshot_io_failure_remains_not_ready(self):
        with tempfile.TemporaryDirectory(prefix="m5-summary-snapshot-") as temporary:
            path = Path(temporary) / "summary.json"
            path.write_text("{}", encoding="utf-8")
            with mock.patch.object(runner.os, "read", side_effect=OSError("synthetic read failure")):
                with self.assertRaisesRegex(runner.NotReady, "changed while being snapshotted"):
                    runner.read_summary_snapshot(path, "J50", "0" * 64)

    def test_task_only_maps_j59_3_receipt_and_preserves_pending_aggregate(self):
        registry = self.create_repository(populated=True, omit_selector="J50")
        result, output, errors, artifact_root, observer_invocations = self.run_main(
            registry, task_id="J59")

        self.assertEqual(0, result, errors)
        summary = json.loads(output)
        self.assertEqual("passed", summary["status"])
        self.assertEqual("pending", summary["aggregate_status"])
        self.assertEqual("J59", summary["task"])
        self.assertEqual(CANDIDATE[0], summary["source_commit"])
        self.assertEqual(CANDIDATE[1], summary["source_tree"])
        self.assertEqual(artifact_root.name, summary["run_id"])
        self.assertEqual([], self.profile_invocations)
        self.assertEqual([], observer_invocations)

        manifest = json.loads((artifact_root / "predecessor-summary-manifest.json").read_text())
        self.assertEqual(set(runner.PREDECESSOR_TASKS), set(manifest["predecessors"]))
        for task_id in runner.PREDECESSOR_TASKS:
            receipt = artifact_root / "predecessor-summaries" / f"required-summary-{task_id}.json"
            self.assertTrue(receipt.is_file())
            self.assertEqual(
                manifest["predecessors"][task_id]["sha256"],
                hashlib.sha256(receipt.read_bytes()).hexdigest())

        run = json.loads((artifact_root / "run.json").read_text())
        self.assertEqual("passed", run["dependency_status"])
        self.assertEqual(CANDIDATE[0], run["j59_3_evidence"]["source_commit"])
        self.assertEqual(CANDIDATE[1], run["j59_3_evidence"]["source_tree"])
        self.assertTrue((artifact_root / "j59-3-evidence/report.json").is_file())
        self.assertTrue((artifact_root / "j59-3-evidence/provenance.json").is_file())
        task_statuses = {item["id"]: item["profiles"] for item in run["tasks"]}
        self.assertEqual("pending", task_statuses["J59"][0]["status"])
        self.assertTrue(all(
            all(profile["status"] == "pending" for profile in task_statuses[task_id])
            for task_id in runner.TASKS if task_id != "J59"
        ))
        saved = json.loads((artifact_root / "required-summary-J59.json").read_text())
        self.assertEqual(summary, saved)
        self.assertFalse((artifact_root / "required-summary.json").exists())

    def test_task_only_requires_same_candidate_predecessor_summaries_before_artifacts(self):
        registry = self.create_repository(populated=True)
        (self.predecessor_root / "required-summary-J58.json").unlink()
        result, _, errors, artifact_root, _ = self.run_main(
            registry, task_id="J59", run_id="not-ready-missing-predecessor")
        self.assertEqual(2, result)
        self.assertIn("NOT_READY", errors)
        self.assertIn("same-candidate J50-J58 task summaries are unavailable", errors)
        self.assertFalse(artifact_root.exists())

        write_predecessor_summaries(self.predecessor_root, registry)
        summary_path = self.predecessor_root / "required-summary-J58.json"
        summary = json.loads(summary_path.read_text(encoding="utf-8"))
        summary["source_commit"] = "c" * 40
        summary_path.write_text(json.dumps(summary), encoding="utf-8")
        result, _, errors, artifact_root, _ = self.run_main(
            registry, task_id="J59", run_id="not-ready-wrong-predecessor")
        self.assertEqual(2, result)
        self.assertIn("NOT_READY", errors)
        self.assertIn("same-candidate J50-J58 task summaries are unavailable", errors)
        self.assertFalse(artifact_root.exists())

    def test_task_only_rejects_linked_predecessor_summary_during_snapshot(self):
        self.create_repository(populated=True)
        summary_path = self.predecessor_root / "required-summary-J50.json"
        original = summary_path.read_bytes()
        external = self.root / "outside-summary.json"
        external.write_bytes(original)
        summary_path.unlink()
        summary_path.symlink_to(external)

        with self.assertRaisesRegex(runner.NotReady, "changed while being snapshotted"):
            runner.predecessor_summary_snapshot(self.root, self.predecessor_root, CANDIDATE)

    def test_task_only_requires_explicit_predecessor_summary_root(self):
        registry = self.create_repository(populated=True)
        result, _, errors, artifact_root, _ = self.run_main(
            registry, task_id="J59", include_predecessors=False,
            run_id="not-ready-no-predecessor-root")
        self.assertEqual(2, result)
        self.assertIn("same-candidate J50-J58 task summaries", errors)
        self.assertFalse(artifact_root.exists())

    def test_task_only_requires_j59_3_report_and_verified_provenance(self):
        registry = self.create_repository(populated=True)
        result, _, errors, artifact_root, _ = self.run_main(
            registry, task_id="J59", include_j59_evidence=False,
            run_id="not-ready-no-j59-evidence")
        self.assertEqual(2, result)
        self.assertIn("J59.3 report.json and provenance.json", errors)
        self.assertFalse(artifact_root.exists())

        (self.j59_evidence_root / "report.json").write_text(
            json.dumps({"candidate_sha": CANDIDATE[0], "status": "failed"}), encoding="utf-8")
        result, _, errors, artifact_root, _ = self.run_main(
            registry, task_id="J59", run_id="not-ready-failed-j59-report")
        self.assertEqual(2, result)
        self.assertIn("J59.3 report or verified provenance is unavailable or invalid", errors)
        self.assertFalse(artifact_root.exists())

    def test_missing_j59_profiles_is_not_ready_without_artifacts(self):
        registry = self.create_repository(populated=False)
        result, _, errors, artifact_root, _ = self.run_main(
            registry, task_id="J59", run_id="not-ready-no-profiles")
        self.assertEqual(2, result)
        self.assertIn("NOT_READY", errors)
        self.assertIn("required profiles are not registered", errors)
        self.assertFalse(artifact_root.exists())

    def test_missing_j59_selector_is_not_ready_without_artifacts(self):
        registry = self.create_repository(populated=True, omit_selector="J59")
        result, _, errors, artifact_root, _ = self.run_main(
            registry, task_id="J59", run_id="not-ready-no-selector")
        self.assertEqual(2, result)
        self.assertIn("NOT_READY", errors)
        self.assertIn("selector registry is unavailable", errors)
        self.assertFalse(artifact_root.exists())

    def test_report_rejections_never_become_task_success(self):
        registry = self.create_repository(populated=True)
        rejected_evidence = (
            "missing-task", "missing-test", "zero-tests", "old-xml", "skipped",
            "selector-error", "dependency-failure", "infrastructure-failure",
            "image-mismatch", "different-head-report",
        )
        for index, scenario in enumerate(rejected_evidence):
            with self.subTest(scenario=scenario):
                result, _, errors, artifact_root, _ = self.run_main(
                    registry, report_mode="reject-" + scenario,
                    run_id=f"reject-task-{index}", task_id="J59")
                self.assertEqual(1, result)
                self.assertIn("M5 report rejected J59 task evidence", errors)
                self.assertFalse((artifact_root / "required-summary-J59.json").exists())

    def test_inconsistent_task_summaries_are_rejected(self):
        registry = self.create_repository(populated=True)
        scenarios = (
            "wrong-head", "wrong-tree", "wrong-run", "zero-tests", "missing-task",
            "missing-profile", "skipped-profile", "unexpected-aggregate-pass",
            "out-of-scope-pass", "out-of-scope-requirement",
        )
        for index, scenario in enumerate(scenarios):
            with self.subTest(scenario=scenario):
                result, _, errors, artifact_root, _ = self.run_main(
                    registry, report_mode=scenario,
                    run_id=f"bad-task-summary-{index}", task_id="J59")
                self.assertEqual(1, result)
                self.assertIn("M5 runner failed", errors)
                self.assertFalse((artifact_root / "required-summary-J59.json").exists())

class EvidencePathTest(unittest.TestCase):
    def test_profile_evidence_rejects_linked_roots_and_files(self):
        with tempfile.TemporaryDirectory(prefix="m5-evidence-path-") as temporary:
            root = Path(temporary)
            profile_root = root / "profile"
            profile_root.mkdir()
            target = profile_root / "target.xml"
            target.write_text("<testsuite/>", encoding="utf-8")
            (profile_root / "linked.xml").symlink_to(target)
            linked_root = root / "linked-profile"
            linked_root.symlink_to(profile_root, target_is_directory=True)

            with self.assertRaisesRegex(ValueError, "root is missing or linked"):
                runner.digest_evidence_file(linked_root, "target.xml", 0, 10**30)
            with self.assertRaisesRegex(ValueError, "traverses a symlink"):
                runner.digest_evidence_file(profile_root, "linked.xml", 0, 10**30)

    def test_runtime_image_archive_uses_large_evidence_limit(self):
        with tempfile.TemporaryDirectory(prefix="m5-runtime-image-evidence-") as temporary:
            profile_root = Path(temporary) / "profile"
            profile_root.mkdir()
            archive = profile_root / "image/runtime.tar"
            archive.parent.mkdir()
            with archive.open("wb") as stream:
                stream.truncate(runner.MAX_EVIDENCE_BYTES + 1)
            observation = profile_root / "image/observation.json"
            observation.write_text("{}", encoding="utf-8")
            profile = {
                "suites": [],
                "artifacts": [],
                "image": None,
                "runtime_image": {
                    "archive": "image/runtime.tar",
                    "observation": "image/observation.json",
                },
            }

            digests, image_digest = runner.profile_evidence(profile_root, profile, 0, 10**30)

        self.assertEqual(64, len(digests["image/runtime.tar"]))
        self.assertEqual(64, len(digests["image/observation.json"]))
        self.assertIsNone(image_digest)


class AggregateExecutionTest(RunnerFixture):
    def setUp(self):
        super().setUp()
        self.registry = self.create_repository(populated=True)

    def test_all_profiles_write_one_candidate_bound_run_and_summary(self):
        result, output, errors, artifact_root, observer_invocations = self.run_main(self.registry)
        self.assertEqual(0, result, errors)
        summary = json.loads(output)
        self.assertEqual("passed", summary["status"])
        self.assertEqual(CANDIDATE[0], summary["source_commit"])
        self.assertEqual(CANDIDATE[1], summary["source_tree"])
        self.assertEqual(artifact_root.name, summary["run_id"])
        self.assertEqual(set(runner.TASKS), set(summary["tasks"]))
        run = json.loads((artifact_root / "run.json").read_text())
        self.assertEqual(CANDIDATE[0], run["source_commit"])
        self.assertEqual(CANDIDATE[1], run["source_tree"])
        self.assertEqual("passed", run["dependency_status"])
        self.assertEqual(set(runner.TASKS), {task["id"] for task in run["tasks"]})
        saved = json.loads((artifact_root / "required-summary.json").read_text())
        self.assertEqual(summary, saved)
        self.assertEqual([], observer_invocations)

    def test_report_rejections_never_become_success(self):
        rejection_modes = (
            "reject-missing-task",
            "reject-missing-test",
            "reject-zero-tests",
            "reject-old-xml",
            "reject-skipped",
            "reject-selector-error",
            "reject-dependency-failure",
            "reject-infrastructure-failure",
            "reject-image-mismatch",
            "reject-different-head-report",
        )
        for index, mode in enumerate(rejection_modes):
            with self.subTest(mode=mode):
                result, _, errors, artifact_root, _ = self.run_main(
                    self.registry, report_mode=mode, run_id=f"reject-{index}")
                self.assertEqual(1, result)
                self.assertIn("M5 report rejected", errors)
                self.assertFalse((artifact_root / "required-summary.json").exists())

    def test_inconsistent_success_summary_is_rejected(self):
        for index, mode in enumerate((
                "wrong-head", "wrong-tree", "wrong-run", "zero-tests", "missing-task",
                "missing-profile", "skipped-profile")):
            with self.subTest(mode=mode):
                result, _, errors, artifact_root, _ = self.run_main(
                    self.registry, report_mode=mode, run_id=f"bad-summary-{index}")
                self.assertEqual(1, result)
                self.assertIn("M5 runner failed", errors)
                self.assertFalse((artifact_root / "required-summary.json").exists())

    def test_dependency_or_infrastructure_failure_writes_failed_run_and_stops(self):
        for index, (exit_code, producer_error) in enumerate((
                (1, None),
                (0, OSError("synthetic dependency preparation failure")),
        )):
            with self.subTest(exit_code=exit_code, producer_error=producer_error):
                result, _, errors, artifact_root, _ = self.run_main(
                    self.registry, producer_exit=exit_code, producer_error=producer_error,
                    run_id=f"producer-failure-{index}")
                self.assertEqual(1, result)
                self.assertIn("M5 runner failed", errors)
                run = json.loads((artifact_root / "run.json").read_text())
                self.assertEqual("failed", run["dependency_status"])
                self.assertFalse((artifact_root / "required-summary.json").exists())

if __name__ == "__main__":
    unittest.main()
