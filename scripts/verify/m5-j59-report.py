#!/usr/bin/env python3
"""Validate M5 registry and source-bound evidence; a pending profile is never a pass.

Only the committed registry can define executable profiles. Runtime-image profiles also
require a source-bound package, validated image archive, and completed observer receipt.
"""
from __future__ import annotations

import argparse
from collections import Counter
import hashlib
import importlib.util
import json
import os
from pathlib import Path, PurePosixPath
import re
import stat
import subprocess
import sys
import time
import xml.etree.ElementTree as ET

from m5_j59_evidence import validate_runtime_package, validate_runtime_package_summary

REPOSITORY = Path(__file__).resolve().parents[2]
REGISTRY = REPOSITORY / "testkit/cases/m5-cases.json"
SELECTOR_ROOT = REPOSITORY / "testkit/cases/m5"
IMAGE_OBSERVER = Path(__file__).with_name("m5-j59-image-observer.py")
IMAGE_OBSERVER_MODULE = "m5_report_runtime_image_observer"
TASKS = {f"J{number}" for number in range(50, 60)}
PREDECESSOR_TASKS = tuple(f"J{number}" for number in range(50, 59))
TASK_REPORT_SCHEMA = "etcd-hbase-m5-task-report/v1"
TASK_SELECTOR_SCHEMA = "etcd-hbase-m5-task-cases/v1"
PREDECESSOR_SUMMARY_SCHEMA = "etcd-hbase-m5-predecessor-summary-set/v1"
J59_E2E_EVIDENCE_SCHEMA = "etcd-hbase-m5-j59-3-evidence/v1"
MAX_TASK_SUMMARY_BYTES = 4 * 1024 * 1024
REQUIREMENTS = {
    "history-table-layout", "native-cell-versions-layout", "authenticated-identity",
    "two-processes", "temporary-kubernetes", "garbage-collection", "backup", "restore",
    "independent-extension", "runtime-package", "runtime-image", "native-client-end-to-end",
    "development-quickstart", "secure-quickstart", "restart-and-shutdown",
}
NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}\Z")
COMMIT = re.compile(r"[0-9a-f]{40}\Z")
DIGEST = re.compile(r"[0-9a-f]{64}\Z")
J59_E2E_IDENTITY = {
    "j591_pr": 93,
    "j591_head": "e2edb0a300ad55fcdf66656f46fa5b857e88f251",
    "workflow_run_id": 48540973738,
    "artifact_name": "j59-1-public-build-48540973738-1",
    "artifact_digest": "sha256:522618a19010e2990d539ef753714e92f076430bc7e48ba923df765898b2fda0",
    "j592_head": "1cb92a6760a16cd6b4c53425e5ab4f397f39c3e0",
}
J59_E2E_ENDPOINTS = ("https://127.0.0.1:23791", "https://127.0.0.1:23792")
J59_E2E_SCENARIOS = (
    "authenticate", "kv", "txn", "lease-grant-register", "lease-keepalive",
    "watch", "lease-expiry", "lease-revoke", "compact", "graceful-close",
    "authenticate-rejection", "request-timeout", "request-cancellation",
)
J59_E2E_LIFECYCLE = (
    "dual-instance", "service-recreation", "graceful-shutdown",
    "container-stop", "credential-cleanup", "cancel-cleanup",
)
J59_E2E_REQUIREMENTS = frozenset({
    "authenticated-identity", "two-processes", "runtime-package", "runtime-image",
    "native-client-end-to-end", "restart-and-shutdown",
})
J59_E2E_REPORT_FIELDS = frozenset({
    "candidate_sha", "j591_pr", "j591_head", "workflow_run_id", "artifact_name",
    "artifact_digest", "j592_head", "status", "client_version", "image_digest",
    "endpoints", "runs", "runtime_package", "lifecycle",
})
J59_E2E_PROVENANCE_FIELDS = frozenset({
    "j591_pr", "j591_head", "workflow_run_id", "artifact_name", "artifact_digest",
    "j592_head", "runtime_root", "runtime_package", "status",
})


def unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def runtime_image_observer():
    if IMAGE_OBSERVER.is_symlink() or not IMAGE_OBSERVER.is_file():
        raise ValueError("runtime-image observer is unavailable")
    spec = importlib.util.spec_from_file_location(IMAGE_OBSERVER_MODULE, IMAGE_OBSERVER)
    if spec is None or spec.loader is None:
        raise ValueError("runtime-image observer cannot be loaded")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def read_json(path):
    if path.is_symlink() or not path.is_file() or path.stat().st_size > 4 * 1024 * 1024:
        raise ValueError("missing, linked or oversized JSON")
    with path.open(encoding="utf-8") as stream:
        return json.load(stream, object_pairs_hook=unique_pairs)


def unique_strings(value, label, *, nonempty=True):
    if (not isinstance(value, list) or (nonempty and not value)
            or any(not isinstance(item, str) or not item.strip() for item in value)
            or len(value) != len(set(value))):
        raise ValueError(f"invalid {label}")
    return value


def evidence_path(value):
    if not isinstance(value, str) or not value or "\\" in value:
        raise ValueError("invalid evidence path")
    path = PurePosixPath(value)
    if path.is_absolute() or any(part in {".", ".."} for part in value.split("/")) or str(path) != value:
        raise ValueError("invalid evidence path")
    return value


def paths_overlap(first, second):
    first_parts = PurePosixPath(first).parts
    second_parts = PurePosixPath(second).parts
    return first_parts[:len(second_parts)] == second_parts or second_parts[:len(first_parts)] == first_parts


def validate_registry_document(registry):
    """Validate planned coverage; a registered profile does not prove execution."""
    if (not isinstance(registry, dict)
            or set(registry) != {"schema", "tasks", "stage_requirements"}
            or registry["schema"] != "etcd-hbase-m5-case-registry/v1"):
        raise ValueError("invalid M5 registry schema")
    requirements = unique_strings(registry["stage_requirements"], "stage requirements")
    if set(requirements) != REQUIREMENTS:
        raise ValueError("M5 stage requirements are incomplete")
    tasks = registry["tasks"]
    if not isinstance(tasks, list) or len(tasks) != len(TASKS):
        raise ValueError("M5 task registry is incomplete")
    seen = set()
    for task in tasks:
        if not isinstance(task, dict) or set(task) != {"id", "profiles"}:
            raise ValueError("invalid M5 task")
        task_id = task["id"]
        if not isinstance(task_id, str) or task_id not in TASKS or task_id in seen:
            raise ValueError("unknown or duplicate M5 task")
        seen.add(task_id)
        if not isinstance(task["profiles"], list):
            raise ValueError("invalid profile list")
        names = set()
        selectors = set()
        for profile in task["profiles"]:
            validate_profile(profile)
            if "runtime-image" in profile["requirements"] and task_id != "J59":
                raise ValueError("runtime-image profile must belong to J59")
            if profile["id"] in names:
                raise ValueError("duplicate profile")
            if profile["selector"] in selectors:
                raise ValueError("duplicate task profile selector")
            names.add(profile["id"])
            selectors.add(profile["selector"])
    return registry


def validate_profile(profile):
    profile_fields = {"id", "selector", "producer", "suites", "artifacts", "requirements", "image"}
    allowed_fields = {frozenset(profile_fields), frozenset(profile_fields | {"runtime_image"})}
    if (not isinstance(profile, dict) or frozenset(profile) not in allowed_fields
            or not isinstance(profile["id"], str) or not NAME.fullmatch(profile["id"])
            or not isinstance(profile["selector"], str) or not NAME.fullmatch(profile["selector"])):
        raise ValueError("invalid profile or selector")
    producer = profile["producer"]
    if (not isinstance(producer, dict) or set(producer) != {"path", "args", "timeout_seconds"}
            or not isinstance(producer["path"], str)
            or not producer["path"].startswith("scripts/verify/")
            or not isinstance(producer["args"], list)
            or any(not isinstance(arg, str) or "\x00" in arg for arg in producer["args"])
            or type(producer["timeout_seconds"]) is not int
            or not 1 <= producer["timeout_seconds"] <= 86400):
        raise ValueError("invalid profile producer")
    evidence_path(producer["path"])
    requirements = unique_strings(profile["requirements"], "profile requirements", nonempty=False)
    if not set(requirements).issubset(REQUIREMENTS):
        raise ValueError("unknown profile requirement")
    paths = set()
    suites = profile["suites"]
    if not isinstance(suites, list) or not suites:
        raise ValueError("profile suites are missing")
    names = set()
    for suite in suites:
        if (not isinstance(suite, dict) or set(suite) != {"name", "path", "tests"}
                or not isinstance(suite["name"], str) or not suite["name"].strip()
                or suite["name"] in names):
            raise ValueError("invalid or duplicate suite")
        names.add(suite["name"])
        path = evidence_path(suite["path"])
        if path in paths:
            raise ValueError("duplicate evidence path")
        paths.add(path)
        unique_strings(suite["tests"], "suite tests")
    artifacts = profile["artifacts"]
    if not isinstance(artifacts, list) or not artifacts:
        raise ValueError("profile artifacts are missing")
    for artifact in artifacts:
        if (not isinstance(artifact, dict) or set(artifact) != {"path", "kind"}
                or artifact["kind"] != "m5-result"):
            raise ValueError("unsupported artifact contract")
        path = artifact["path"]
        evidence_path(path)
        if path in paths:
            raise ValueError("duplicate evidence path")
        paths.add(path)
    image = profile["image"]
    if image is not None:
        if not isinstance(image, dict) or set(image) != {"manifest", "config", "layers"}:
            raise ValueError("invalid image specification")
        image_paths = [image["manifest"], image["config"], *unique_strings(image["layers"], "image layers")]
        for path in image_paths:
            evidence_path(path)
            if path in paths:
                raise ValueError("duplicate evidence path")
            paths.add(path)
    runtime_image = profile.get("runtime_image")
    if "runtime-image" in requirements:
        if (not isinstance(runtime_image, dict)
                or set(runtime_image) != {"runtime_root", "archive", "observation"}):
            raise ValueError("runtime-image requirement needs runtime root, archive, and observation paths")
        runtime_root = evidence_path(runtime_image["runtime_root"])
        archive = evidence_path(runtime_image["archive"])
        observation = evidence_path(runtime_image["observation"])
        if (archive == observation or any(path in paths for path in (archive, observation))
                or any(paths_overlap(runtime_root, path) for path in paths)
                or paths_overlap(runtime_root, archive) or paths_overlap(runtime_root, observation)
                or paths_overlap(archive, observation)):
            raise ValueError("runtime-image paths overlap profile evidence")
        paths.update((archive, observation))
    elif "runtime_image" in profile:
        raise ValueError("runtime-image paths require the runtime-image requirement")


def validate_task_selector(registry, task_id, selector_document):
    """Bind one task selector file to exactly the profiles and tests in the main registry."""
    validate_registry_document(registry)
    task = next((item for item in registry["tasks"] if item["id"] == task_id), None)
    if task is None:
        raise ValueError("selector task is not registered")
    if not task["profiles"]:
        raise ValueError("task selector has no registered profiles")
    if (not isinstance(selector_document, dict)
            or set(selector_document) != {"schema", "task", "selectors"}
            or selector_document["schema"] != TASK_SELECTOR_SCHEMA
            or selector_document["task"] != task_id
            or not isinstance(selector_document["selectors"], dict)):
        raise ValueError("invalid task selector registry")

    expected = {}
    profile_selectors = {}
    for profile in task["profiles"]:
        selector = profile["selector"]
        if selector in expected:
            raise ValueError("duplicate task profile selector")
        cases = [
            {"suite": suite["name"], "test": test}
            for suite in profile["suites"] for test in suite["tests"]
        ]
        case_keys = [(case["suite"], case["test"]) for case in cases]
        if not cases or len(case_keys) != len(set(case_keys)):
            raise ValueError("profile selector has missing or duplicate tests")
        expected[selector] = sorted(case_keys)
        profile_selectors[profile["id"]] = {
            "selector": selector,
            "cases": [
                {"suite": suite, "test": test}
                for suite, test in expected[selector]
            ],
        }

    selectors = selector_document["selectors"]
    if set(selectors) != set(expected):
        raise ValueError("task selector registry profiles differ from the M5 registry")
    for selector, expected_cases in expected.items():
        cases = selectors[selector]
        if not isinstance(cases, list) or not cases:
            raise ValueError("task selector has no test cases")
        actual_cases = []
        for case in cases:
            if (not isinstance(case, dict) or set(case) != {"suite", "test"}
                    or not isinstance(case["suite"], str) or not case["suite"].strip()
                    or not isinstance(case["test"], str) or not case["test"].strip()):
                raise ValueError("invalid task selector test case")
            actual_cases.append((case["suite"], case["test"]))
        if len(actual_cases) != len(set(actual_cases)) or actual_cases != expected_cases:
            raise ValueError("task selector test cases differ from the M5 profile suites")
    return profile_selectors


def load_task_selector(registry, task_id, *, require_committed=False):
    if not isinstance(task_id, str) or task_id not in TASKS:
        raise ValueError("selector task is not registered")
    relative = f"testkit/cases/m5/{task_id}.json"
    selector_path = SELECTOR_ROOT / f"{task_id}.json"
    current = REPOSITORY
    for component in PurePosixPath(relative).parts:
        current = current / component
        if current.is_symlink():
            raise ValueError("task selector path is linked")
    selector_document = read_json(selector_path)
    data = selector_path.read_bytes()
    profiles = validate_task_selector(registry, task_id, selector_document)
    if require_committed:
        tracked = subprocess.check_output(
            ["git", "-C", str(REPOSITORY), "ls-files", "--stage", "--", relative], text=True)
        fields = tracked.strip().split("\t")
        metadata = fields[0].split() if len(fields) == 2 and fields[1] == relative else []
        committed = subprocess.check_output(
            ["git", "-C", str(REPOSITORY), "show", f"HEAD:{relative}"])
        if (len(metadata) != 3 or metadata[0] not in {"100644", "100755"}
                or metadata[2] != "0" or committed != data):
            raise ValueError("task selector registry is not committed to the candidate")
    return selector_document, hashlib.sha256(data).hexdigest(), profiles


def validate_task_summary_document(summary, registry, commit, tree, task_id):
    """Validate a task-only report without accepting aggregate or cross-candidate evidence."""
    if task_id not in TASKS:
        raise ValueError("unknown task-only report task")
    tasks_by_id = {task["id"]: task for task in registry["tasks"]}
    selected = tasks_by_id.get(task_id)
    if selected is None or not selected["profiles"]:
        raise ValueError(f"{task_id} task report has no registered profiles")
    fields = {"schema", "scope", "task", "status", "aggregate_status", "source_commit",
              "source_tree", "run_id", "tasks", "profiles", "stage_requirements", "tests"}
    expected_tasks = {
        registered_task["id"]: "passed" if registered_task["id"] == task_id else "pending"
        for registered_task in registry["tasks"]
    }
    expected_profiles = {profile["id"]: "passed" for profile in selected["profiles"]}
    selected_requirements = {
        requirement for profile in selected["profiles"] for requirement in profile["requirements"]
    }
    expected_tests = sum(
        len(suite["tests"]) for profile in selected["profiles"] for suite in profile["suites"]
    )
    expected_requirements = {
        requirement: "passed" if requirement in selected_requirements else "pending"
        for requirement in registry["stage_requirements"]
    }
    if (not isinstance(summary, dict) or set(summary) != fields
            or summary["schema"] != TASK_REPORT_SCHEMA or summary["scope"] != "task-only"
            or summary["task"] != task_id or summary["status"] != "passed"
            or summary["aggregate_status"] != "pending"
            or summary["source_commit"] != commit or summary["source_tree"] != tree
            or not isinstance(summary["run_id"], str) or not NAME.fullmatch(summary["run_id"])
            or type(summary["tests"]) is not int or summary["tests"] != expected_tests):
        raise ValueError(f"{task_id} task summary is incomplete or bound to another candidate")
    if (summary["tasks"] != expected_tasks or summary["profiles"] != expected_profiles
            or summary["stage_requirements"] != expected_requirements):
        raise ValueError(f"{task_id} task summary has missing or out-of-scope evidence")
    return summary


def validate_j59_3_receipt(report, provenance, registry, commit, tree, run_id):
    """Map a passing J59.3 report and verified provenance to one J59 task summary."""
    validate_registry_document(registry)
    if not COMMIT.fullmatch(commit) or not COMMIT.fullmatch(tree) or not isinstance(run_id, str) \
            or not NAME.fullmatch(run_id):
        raise ValueError("invalid J59.3 candidate or task-summary run identity")
    if not isinstance(report, dict) or report.get("status") != "passed":
        raise ValueError("J59.3 report is missing or not passing")
    if set(report) != J59_E2E_REPORT_FIELDS:
        raise ValueError("J59.3 report has missing or unapproved fields")
    if not isinstance(provenance, dict) or set(provenance) != J59_E2E_PROVENANCE_FIELDS:
        raise ValueError("J59.1 provenance has missing or unapproved fields")

    expected_report_identity = {
        "candidate_sha": commit,
        **J59_E2E_IDENTITY,
        "status": "passed",
    }
    for field, expected in expected_report_identity.items():
        if report.get(field) != expected:
            raise ValueError(f"J59.3 report has invalid or stale {field}")
        if field != "candidate_sha" and field != "status" and provenance.get(field) != expected:
            raise ValueError(f"J59.1 provenance does not match the pinned {field}")
    if provenance.get("status") != "provenance-verified":
        raise ValueError("J59.1 provenance was not verified")

    runtime_root = provenance.get("runtime_root")
    if not isinstance(runtime_root, str):
        raise ValueError("J59.1 provenance runtime root is invalid")
    evidence_path(runtime_root)
    package = provenance.get("runtime_package")
    if not isinstance(package, dict) or set(package) != {"package_files", "jars", "j591_image_id"}:
        raise ValueError("J59.1 package provenance has missing or unapproved fields")
    for inventory_name in ("package_files", "jars"):
        inventory = package[inventory_name]
        if not isinstance(inventory, dict) or not inventory:
            raise ValueError("J59.1 package provenance inventory is empty or invalid")
        for filename, digest in inventory.items():
            if not isinstance(filename, str) or not re.fullmatch(r"[A-Za-z0-9_./+-]+", filename):
                raise ValueError("J59.1 package provenance contains an invalid file name")
            relative = PurePosixPath(filename)
            if relative.is_absolute() or ".." in relative.parts or "\\" in filename:
                raise ValueError("J59.1 package provenance contains an unsafe file name")
            if not isinstance(digest, str) or not DIGEST.fullmatch(digest):
                raise ValueError("J59.1 package provenance contains an invalid file digest")
    image_id = package.get("j591_image_id")
    if not isinstance(image_id, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", image_id):
        raise ValueError("J59.1 provenance has no valid immutable image ID")
    if report.get("runtime_package") != package:
        raise ValueError("J59.3 report package inventory differs from verified provenance")
    if report.get("client_version") != "v3.5.23":
        raise ValueError("J59.3 report does not use the pinned Go client")
    image_digest = report.get("image_digest")
    if not isinstance(image_digest, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", image_digest):
        raise ValueError("J59.3 report has no valid runtime image digest")
    if image_digest != image_id:
        raise ValueError("J59.3 runtime image digest differs from the pinned J59.1 image ID")

    endpoints = report.get("endpoints")
    if (not isinstance(endpoints, list) or len(endpoints) != len(J59_E2E_ENDPOINTS)
            or any(not isinstance(endpoint, str) for endpoint in endpoints)
            or set(endpoints) != set(J59_E2E_ENDPOINTS)):
        raise ValueError("J59.3 report does not cover both pinned runtime endpoints")
    expected_runs = {(target, endpoint) for target in ("package", "image")
                     for endpoint in J59_E2E_ENDPOINTS}
    runs = report.get("runs")
    if not isinstance(runs, list) or len(runs) != len(expected_runs):
        raise ValueError("J59.3 report has an incomplete package/image scenario matrix")
    observed_runs = set()
    for run in runs:
        if not isinstance(run, dict) or set(run) != {"target", "endpoint", "scenarios"}:
            raise ValueError("J59.3 scenario execution record is invalid")
        target, endpoint = run.get("target"), run.get("endpoint")
        if not isinstance(target, str) or not isinstance(endpoint, str):
            raise ValueError("J59.3 scenario execution target or endpoint is invalid")
        identity = (target, endpoint)
        if identity not in expected_runs or identity in observed_runs:
            raise ValueError("J59.3 scenario execution target or endpoint is invalid")
        observed_runs.add(identity)
        scenarios = run.get("scenarios")
        if not isinstance(scenarios, list) or len(scenarios) != len(J59_E2E_SCENARIOS):
            raise ValueError("J59.3 scenario execution record is incomplete")
        observed_scenarios = []
        for item in scenarios:
            if not isinstance(item, dict) or set(item) != {"name", "status"}:
                raise ValueError("J59.3 scenario outcome is invalid")
            if item.get("status") != "passed" or item.get("name") not in J59_E2E_SCENARIOS:
                raise ValueError("a required J59.3 API scenario failed or was skipped")
            observed_scenarios.append(item["name"])
        if Counter(observed_scenarios) != Counter(J59_E2E_SCENARIOS):
            raise ValueError("J59.3 scenario execution record omits or duplicates a required scenario")
    if observed_runs != expected_runs:
        raise ValueError("J59.3 report omits a package/image endpoint execution")

    lifecycle = report.get("lifecycle")
    if not isinstance(lifecycle, list) or len(lifecycle) != len(J59_E2E_LIFECYCLE):
        raise ValueError("J59.3 report has incomplete lifecycle evidence")
    lifecycle_names = []
    for item in lifecycle:
        if (not isinstance(item, dict) or set(item) != {"name", "status"}
                or item.get("status") != "passed" or item.get("name") not in J59_E2E_LIFECYCLE):
            raise ValueError("a required J59.3 lifecycle check failed or was skipped")
        lifecycle_names.append(item["name"])
    if Counter(lifecycle_names) != Counter(J59_E2E_LIFECYCLE):
        raise ValueError("J59.3 report omits or duplicates a required lifecycle check")

    task = next(item for item in registry["tasks"] if item["id"] == "J59")
    if not task["profiles"]:
        raise ValueError("J59 task report has no registered profiles")
    _, selector_digest, selected_profiles = load_task_selector(
        registry, "J59", require_committed=True)
    selected_requirements = {
        requirement for profile in task["profiles"] for requirement in profile["requirements"]
    }
    if selected_requirements != J59_E2E_REQUIREMENTS:
        raise ValueError("J59 selector requirements do not match the J59.3 evidence scope")
    selected_test_names = [
        case["test"] for profile in selected_profiles.values() for case in profile["cases"]
    ]
    expected_test_names = [*J59_E2E_SCENARIOS, *J59_E2E_LIFECYCLE]
    expected_tests = sum(
        len(suite["tests"]) for profile in task["profiles"] for suite in profile["suites"]
    )
    if (expected_tests <= 0 or expected_tests != len(expected_test_names)
            or Counter(selected_test_names) != Counter(expected_test_names)):
        raise ValueError("J59 committed selector is missing required J59.3 tests or has zero tests")

    summary = {
        "schema": TASK_REPORT_SCHEMA,
        "scope": "task-only",
        "task": "J59",
        "status": "passed",
        "aggregate_status": "pending",
        "source_commit": commit,
        "source_tree": tree,
        "run_id": run_id,
        "tasks": {
            registered_task["id"]: "passed" if registered_task["id"] == "J59" else "pending"
            for registered_task in registry["tasks"]
        },
        "profiles": {profile["id"]: "passed" for profile in task["profiles"]},
        "stage_requirements": {
            requirement: "passed" if requirement in selected_requirements else "pending"
            for requirement in registry["stage_requirements"]
        },
        "tests": expected_tests,
    }
    validate_task_summary_document(summary, registry, commit, tree, "J59")
    return summary, selector_digest


def read_bounded_regular_file(path, label, *, limit=MAX_TASK_SUMMARY_BYTES):
    """Read one stable regular file without following a final-component symlink."""
    path = Path(path)
    if path.is_symlink():
        raise ValueError(f"{label} is missing, linked, or oversized")
    try:
        descriptor = os.open(
            path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0))
    except OSError as failure:
        raise ValueError(f"{label} is missing, linked, or oversized") from failure
    try:
        before = os.fstat(descriptor)
        if not stat.S_ISREG(before.st_mode) or not 0 < before.st_size <= limit:
            raise ValueError(f"{label} is missing, linked, or oversized")
        chunks = []
        size = 0
        while True:
            block = os.read(descriptor, min(1024 * 1024, limit + 1 - size))
            if not block:
                break
            size += len(block)
            if size > limit:
                raise ValueError(f"{label} is missing, linked, or oversized")
            chunks.append(block)
        after = os.fstat(descriptor)
        if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns) != (
                after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns):
            raise ValueError(f"{label} changed while being read")
        return b"".join(chunks)
    except OSError as failure:
        raise ValueError(f"{label} changed while being read") from failure
    finally:
        os.close(descriptor)


def validate_j59_e2e_bundle(run_root, manifest, registry, commit, tree, run_id):
    """Revalidate the copied J59.3 report and provenance attached to an M5 run."""
    fields = {"schema", "source_commit", "source_tree", "report_file", "report_sha256",
              "provenance_file", "provenance_sha256", "selector_sha256"}
    if (not isinstance(manifest, dict) or set(manifest) != fields
            or manifest["schema"] != J59_E2E_EVIDENCE_SCHEMA
            or manifest["source_commit"] != commit or manifest["source_tree"] != tree
            or manifest["report_file"] != "j59-3-evidence/report.json"
            or manifest["provenance_file"] != "j59-3-evidence/provenance.json"
            or not isinstance(manifest["report_sha256"], str)
            or not DIGEST.fullmatch(manifest["report_sha256"])
            or not isinstance(manifest["provenance_sha256"], str)
            or not DIGEST.fullmatch(manifest["provenance_sha256"])
            or not isinstance(manifest["selector_sha256"], str)
            or not DIGEST.fullmatch(manifest["selector_sha256"])):
        raise ValueError("J59.3 evidence manifest is invalid or bound to another candidate")
    root = Path(run_root)
    directory = root / "j59-3-evidence"
    if root.is_symlink() or directory.is_symlink() or not directory.is_dir():
        raise ValueError("J59.3 evidence bundle is missing or linked")
    report_data = read_bounded_regular_file(directory / "report.json", "J59.3 report")
    provenance_data = read_bounded_regular_file(directory / "provenance.json", "J59.1 provenance")
    if (hashlib.sha256(report_data).hexdigest() != manifest["report_sha256"]
            or hashlib.sha256(provenance_data).hexdigest() != manifest["provenance_sha256"]):
        raise ValueError("J59.3 report or provenance differs from its evidence manifest")
    try:
        report = json.loads(report_data.decode("utf-8"), object_pairs_hook=unique_pairs)
        provenance = json.loads(provenance_data.decode("utf-8"), object_pairs_hook=unique_pairs)
    except (UnicodeDecodeError, json.JSONDecodeError) as failure:
        raise ValueError("J59.3 report or provenance is not valid UTF-8 JSON") from failure
    summary, selector_digest = validate_j59_3_receipt(
        report, provenance, registry, commit, tree, run_id)
    if selector_digest != manifest["selector_sha256"]:
        raise ValueError("J59 committed selector differs from its J59.3 evidence manifest")
    return summary


def read_task_summary(path, registry, commit, tree, task_id):
    """Read one bounded task-summary file and return its bytes and validated document."""
    path = Path(path)
    if path.is_symlink():
        raise ValueError(f"{task_id} task summary is missing, linked, or oversized")
    try:
        descriptor = os.open(
            path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0))
    except OSError as failure:
        raise ValueError(f"{task_id} task summary is missing, linked, or oversized") from failure
    try:
        before = os.fstat(descriptor)
        if not stat.S_ISREG(before.st_mode) or before.st_size > MAX_TASK_SUMMARY_BYTES:
            raise ValueError(f"{task_id} task summary is missing, linked, or oversized")
        chunks = []
        size = 0
        while True:
            block = os.read(descriptor, 1024 * 1024)
            if not block:
                break
            size += len(block)
            if size > MAX_TASK_SUMMARY_BYTES:
                raise ValueError(f"{task_id} task summary is missing, linked, or oversized")
            chunks.append(block)
        after = os.fstat(descriptor)
        if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns) != (
                after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns):
            raise ValueError(f"{task_id} task summary changed while being read")
        data = b"".join(chunks)
    finally:
        os.close(descriptor)
    try:
        summary = json.loads(data.decode("utf-8"), object_pairs_hook=unique_pairs)
    except (UnicodeDecodeError, json.JSONDecodeError) as failure:
        raise ValueError(f"{task_id} task summary is not valid UTF-8 JSON") from failure
    validate_task_summary_document(summary, registry, commit, tree, task_id)
    return data, summary


def collect_predecessor_summaries(summary_root, registry, commit, tree):
    """Validate J50-J58 task summaries and bind their exact bytes to this candidate."""
    validate_registry_document(registry)
    root = Path(summary_root)
    if root.is_symlink() or not root.is_dir():
        raise ValueError("predecessor task-summary root is missing or linked")
    predecessors = {}
    for task_id in PREDECESSOR_TASKS:
        filename = f"required-summary-{task_id}.json"
        data, summary = read_task_summary(root / filename, registry, commit, tree, task_id)
        predecessors[task_id] = {
            "file": filename,
            "sha256": hashlib.sha256(data).hexdigest(),
            "run_id": summary["run_id"],
            "tests": summary["tests"],
        }
    return {
        "schema": PREDECESSOR_SUMMARY_SCHEMA,
        "task": "J59",
        "source_commit": commit,
        "source_tree": tree,
        "predecessors": predecessors,
    }


def validate_predecessor_summary_bundle(run_root, registry, commit, tree):
    """Revalidate the copied J50-J58 summaries attached to a J59 run."""
    run_root = Path(run_root)
    manifest_path = run_root / "predecessor-summary-manifest.json"
    manifest = read_json(manifest_path)
    expected = collect_predecessor_summaries(
        run_root / "predecessor-summaries", registry, commit, tree)
    if manifest != expected:
        raise ValueError("predecessor task-summary bundle differs from its manifest")
    return manifest


def pending_summary(registry):
    validate_registry_document(registry)
    return {"status": "pending", "tasks": {task["id"]: "pending" for task in registry["tasks"]},
            "profiles": {task["id"]: {profile["id"]: "pending" for profile in task["profiles"]}
                         for task in registry["tasks"]},
            "stage_requirements": {name: "pending" for name in registry["stage_requirements"]}}


def task_report_contract(registry, task_id):
    """Advertise task-only report support separately from aggregate validation."""
    validate_registry_document(registry)
    if not isinstance(task_id, str) or task_id not in TASKS:
        raise ValueError("unknown task-only report task")
    if task_id not in {task["id"] for task in registry["tasks"]}:
        raise ValueError("task-only report task is not registered")
    return {"schema": TASK_REPORT_SCHEMA, "scope": "task-only", "task": task_id, "status": "supported"}


def read_evidence(root, relative, started, finished, *, digest_only=False):
    """Read a bounded, non-linked file created within this profile's run."""
    evidence_path(relative)
    path = root
    for part in relative.split("/"):
        path = path / part
        if path.is_symlink():
            raise ValueError("linked evidence path")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    try:
        descriptor = os.open(path, flags)
    except FileNotFoundError as failure:
        raise ValueError(f"missing evidence: {relative}") from failure
    with os.fdopen(descriptor, "rb") as stream:
        before = os.fstat(stream.fileno())
        limit = 8 * 1024 ** 3 if digest_only else 16 * 1024 * 1024
        if not stat.S_ISREG(before.st_mode) or not 0 < before.st_size <= limit:
            raise ValueError("empty, non-regular or oversized evidence")
        if not started <= before.st_mtime_ns <= finished:
            raise ValueError("evidence is outside the profile run window")
        if digest_only:
            digest = hashlib.sha256()
            length = 0
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                length += len(block)
                if length > limit:
                    raise ValueError("oversized evidence")
                digest.update(block)
            data = (digest.hexdigest(), length)
        else:
            data = stream.read(limit + 1)
            length = len(data)
        after = os.fstat(stream.fileno())
        if (length != before.st_size or after.st_size != before.st_size
                or after.st_mtime_ns != before.st_mtime_ns):
            raise ValueError("evidence changed while being read")
        return data


def validate_suite(data, suite, run_id, commit, task_id, profile_id, selector):
    text = data.decode("utf-8-sig")
    if "<!DOCTYPE" in text.upper() or "<!ENTITY" in text.upper():
        raise ValueError("XML declarations are not allowed")
    root = ET.fromstring(text)
    if root.tag != "testsuite" or root.get("name") != suite["name"]:
        raise ValueError("suite identity differs")
    required_properties = {"m5.run.id": run_id, "m5.source.commit": commit, "m5.task.id": task_id,
                           "m5.profile.id": profile_id, "m5.selector": selector}
    for name, expected in required_properties.items():
        values = [item.get("value") for item in root.findall("./properties/property")
                  if item.get("name") == name]
        if values != [expected]:
            raise ValueError("suite provenance differs")
    try:
        counts = {key: int(root.attrib[key]) for key in ("tests", "failures", "errors", "skipped")}
    except (KeyError, ValueError) as failure:
        raise ValueError("invalid suite counters") from failure
    cases = root.findall("testcase")
    names = [case.get("name") for case in cases]
    if (counts["tests"] <= 0 or len(cases) != counts["tests"]
            or any(counts[key] != 0 for key in ("failures", "errors", "skipped"))
            or any(item.tag in {"failure", "error", "skipped"} for item in root.iter())
            or any(not name or case.get("classname") != suite["name"] for name, case in zip(names, cases))
            or len(names) != len(set(names))
            or not set(suite["tests"]).issubset(names)):
        raise ValueError("suite has missing, empty, failed or skipped tests")
    return counts["tests"]


def validate_image(data, layers, spec, image_digest, commit):
    manifest_data = data[spec["manifest"]]
    config_data = data[spec["config"]]
    if image_digest != "sha256:" + hashlib.sha256(manifest_data).hexdigest():
        raise ValueError("image manifest digest differs")
    manifest = json.loads(manifest_data, object_pairs_hook=unique_pairs)
    config = json.loads(config_data, object_pairs_hook=unique_pairs)
    manifest_types = {"application/vnd.oci.image.manifest.v1+json",
                      "application/vnd.docker.distribution.manifest.v2+json"}
    config_types = {"application/vnd.oci.image.config.v1+json",
                    "application/vnd.docker.container.image.v1+json"}
    if (not isinstance(manifest, dict) or type(manifest.get("schemaVersion")) is not int
            or manifest["schemaVersion"] != 2 or manifest.get("mediaType") not in manifest_types
            or not isinstance(manifest.get("config"), dict)
            or manifest["config"].get("mediaType") not in config_types
            or type(manifest["config"].get("size")) is not int
            or manifest["config"]["size"] != len(config_data)
            or manifest["config"].get("digest") != "sha256:" + hashlib.sha256(config_data).hexdigest()
            or not isinstance(manifest.get("layers"), list) or not manifest["layers"]
            or not isinstance(config, dict) or not isinstance(config.get("config"), dict)
            or not isinstance(config["config"].get("Labels"), dict)
            or config["config"]["Labels"].get("org.opencontainers.image.revision") != commit):
        raise ValueError("image configuration or source commit differs")
    if len(manifest["layers"]) != len(spec["layers"]):
        raise ValueError("image layer inventory differs")
    for layer, path in zip(manifest["layers"], spec["layers"]):
        if (not isinstance(layer, dict) or not isinstance(layer.get("mediaType"), str)
                or not layer["mediaType"].strip() or type(layer.get("size")) is not int
                or layer["size"] <= 0 or not isinstance(layer.get("digest"), str)
                or not layer["digest"].startswith("sha256:") or not DIGEST.fullmatch(layer["digest"][7:])
                or layers[path] != (layer["digest"][7:], layer["size"])):
            raise ValueError("invalid image layer descriptor")


def profile_directory(profile_root, relative):
    evidence_path(relative)
    path = Path(profile_root)
    for index, part in enumerate(PurePosixPath(relative).parts):
        path = path / part
        if path.is_symlink():
            raise ValueError("runtime package path traverses a symlink")
        if index < len(PurePosixPath(relative).parts) - 1 and not path.is_dir():
            raise ValueError("runtime package parent is not a directory")
    if not path.is_dir():
        raise ValueError("runtime package root is missing")
    return path


def validate_runtime_image(profile_root, spec, observation_data, archive_digest, commit, tree,
                           task_id, profile, selector, run_id, started, finished):
    runtime_root = profile_directory(profile_root, spec["runtime_root"])
    package = validate_runtime_package(runtime_root, commit, tree, file_window=(started, finished))
    try:
        observation = json.loads(observation_data.decode("utf-8"), object_pairs_hook=unique_pairs)
    except (UnicodeError, json.JSONDecodeError) as failure:
        raise ValueError("runtime-image observation is invalid JSON") from failure
    binding = {
        "run_id": run_id,
        "task": task_id,
        "profile": profile["id"],
        "selector": selector,
        "source_commit": commit,
        "source_tree": tree,
    }
    package_binding = {
        "source_commit": commit,
        "source_tree": tree,
        "runtime_sha256": package["runtime_sha256"],
        "package_sha256": package["package_sha256"],
    }
    archive_path = Path(profile_root) / spec["archive"]
    observer = runtime_image_observer()
    image = observer.validate_saved_image(
        archive_path, observation.get("image_id") if isinstance(observation, dict) else None,
        package_binding, observation.get("owner_token") if isinstance(observation, dict) else None,
    )
    if image["archive_sha256"] != archive_digest:
        raise ValueError("runtime-image archive digest differs from the profile evidence")
    observer.validate_observation(observation, binding, package, image, started, finished)


def validate_result_artifact(data, profile, task_id, run_id, commit):
    result = json.loads(data, object_pairs_hook=unique_pairs)
    fields = {"schema", "task", "profile", "run_id", "source_commit", "selector", "status", "requirements"}
    if (not isinstance(result, dict) or set(result) != fields
            or result["schema"] != "etcd-hbase-m5-result/v1" or result["task"] != task_id
            or result["profile"] != profile["id"] or result["run_id"] != run_id
            or result["source_commit"] != commit or result["selector"] != profile["selector"]
            or result["status"] != "passed"):
        raise ValueError("result artifact identity or status differs")
    requirements = unique_strings(result["requirements"], "result requirements", nonempty=False)
    if set(requirements) != set(profile["requirements"]):
        raise ValueError("result artifact requirements differ")


def validate_profile_result(root, profile, result, commit, tree, task_id, run_id, run_started, run_finished):
    if not isinstance(result, dict) or result.get("id") != profile["id"]:
        raise ValueError("profile identity differs")
    if result.get("status") == "pending" and set(result) == {"id", "status"}:
        return None
    fields = {"id", "task", "status", "selector", "source_commit", "run_id", "started_ns", "finished_ns",
              "exit_code", "evidence", "image_digest"}
    if (set(result) != fields or result.get("status") != "passed"
            or result.get("selector") != profile["selector"] or result.get("source_commit") != commit
            or result.get("run_id") != run_id or result.get("task") != task_id
            or type(result.get("exit_code")) is not int or result["exit_code"] != 0):
        raise ValueError("profile failed or selector/source differs")
    started, finished = result["started_ns"], result["finished_ns"]
    if (type(started) is not int or type(finished) is not int
            or not run_started <= started <= finished <= run_finished):
        raise ValueError("invalid profile run window")
    expected = {suite["path"] for suite in profile["suites"]} | {
        artifact["path"] for artifact in profile["artifacts"]}
    layer_paths = set()
    if profile["image"] is not None:
        image = profile["image"]
        layer_paths = set(image["layers"])
        expected.update((image["manifest"], image["config"], *layer_paths))
    runtime_image = profile.get("runtime_image")
    archive_path = None
    if runtime_image is not None:
        archive_path = runtime_image["archive"]
        expected.update((archive_path, runtime_image["observation"]))
    digests = result["evidence"]
    if not isinstance(digests, dict) or set(digests) != expected:
        raise ValueError("profile evidence inventory differs")
    data, layers, large_evidence = {}, {}, {}
    for relative in expected:
        digest = digests[relative]
        if not isinstance(digest, str) or not DIGEST.fullmatch(digest):
            raise ValueError("invalid evidence digest")
        if relative in layer_paths or relative == archive_path:
            large_evidence[relative] = read_evidence(root, relative, started, finished, digest_only=True)
            actual_digest = large_evidence[relative][0]
            if relative in layer_paths:
                layers[relative] = large_evidence[relative]
        else:
            data[relative] = read_evidence(root, relative, started, finished)
            actual_digest = hashlib.sha256(data[relative]).hexdigest()
        if actual_digest != digest:
            raise ValueError("evidence digest differs")
    if profile["image"] is not None:
        validate_image(data, layers, profile["image"], result["image_digest"], commit)
    elif result["image_digest"] is not None:
        raise ValueError("unexpected image digest")
    for artifact in profile["artifacts"]:
        validate_result_artifact(data[artifact["path"]], profile, task_id, run_id, commit)
    count = sum(validate_suite(data[suite["path"]], suite, run_id, commit, task_id, profile["id"],
                               profile["selector"])
                for suite in profile["suites"])
    if runtime_image is not None:
        validate_runtime_image(
            root, runtime_image, data[runtime_image["observation"]], large_evidence[archive_path][0],
            commit, tree, task_id, profile, profile["selector"], run_id, started, finished,
        )
    return count


def validate_artifact(root, registry, commit, tree, registry_digest, *, task_id=None):
    """Validate a full aggregate, or only one task while leaving the aggregate pending."""
    validate_registry_document(registry)
    selected_task_id = task_id
    if task_id is not None:
        if not isinstance(task_id, str) or task_id not in TASKS:
            raise ValueError("unknown task-only report task")
        selected_task = next(task for task in registry["tasks"] if task["id"] == task_id)
        if not selected_task["profiles"]:
            raise ValueError(f"{task_id} task-only report has no registered profiles")
    if (root.is_symlink() or not root.is_dir() or not COMMIT.fullmatch(commit) or not COMMIT.fullmatch(tree)
            or not DIGEST.fullmatch(registry_digest)):
        raise ValueError("invalid artifact root or source identity")
    run = read_json(root / "run.json")
    run_fields = {"schema", "run_id", "source_commit", "registry_sha256", "dependency_status",
                  "source_tree", "started_ns", "finished_ns", "tasks"}
    if (not isinstance(run, dict)
            or frozenset(run) not in {frozenset(run_fields), frozenset(run_fields | {"j59_3_evidence"})}
            or run["schema"] != "etcd-hbase-m5-run/v1" or run["run_id"] != root.name
            or not isinstance(run["run_id"], str) or not NAME.fullmatch(run["run_id"])
            or run["source_commit"] != commit or run["source_tree"] != tree
            or run["registry_sha256"] != registry_digest
            or run["dependency_status"] != "passed" or not isinstance(run["tasks"], list)):
        raise ValueError("run identity or dependency status differs")
    if selected_task_id == "J59":
        validate_predecessor_summary_bundle(root, registry, commit, tree)
    j59_summary = None
    if selected_task_id in (None, "J59") and "j59_3_evidence" in run:
        j59_summary = validate_j59_e2e_bundle(
            root, run["j59_3_evidence"], registry, commit, tree, run["run_id"])
    started, finished = run["started_ns"], run["finished_ns"]
    if (type(started) is not int or type(finished) is not int
            or not 0 < started <= finished <= time.time_ns()):
        raise ValueError("invalid aggregate run window")
    results = {}
    for item in run["tasks"]:
        if (not isinstance(item, dict) or set(item) != {"id", "profiles"}
                or not isinstance(item["id"], str) or item["id"] not in TASKS
                or item["id"] in results or not isinstance(item["profiles"], list)):
            raise ValueError("invalid or duplicate task result")
        results[item["id"]] = item["profiles"]
    if set(results) != TASKS:
        raise ValueError("task results are incomplete")
    summary = pending_summary(registry)
    summary["source_commit"] = commit
    summary["source_tree"] = tree
    summary["run_id"] = run["run_id"]
    summary["profiles"] = {}
    summary["tests"] = 0
    for task in registry["tasks"]:
        current_task_id = task["id"]
        actual = {}
        for item in results[current_task_id]:
            if not isinstance(item, dict) or not isinstance(item.get("id"), str) or item["id"] in actual:
                raise ValueError("invalid or duplicate profile result")
            actual[item["id"]] = item
        if set(actual) != {profile["id"] for profile in task["profiles"]}:
            raise ValueError("profile results are incomplete or unexpected")
        if current_task_id == "J59" and j59_summary is not None:
            expected_pending = {
                profile["id"]: {"id": profile["id"], "status": "pending"}
                for profile in task["profiles"]
            }
            if actual != expected_pending:
                raise ValueError("J59 task profiles must be derived only from the validated J59.3 receipt")
            summary["profiles"][current_task_id] = j59_summary["profiles"]
            summary["tasks"][current_task_id] = "passed"
            summary["tests"] += j59_summary["tests"]
            for requirement, status in j59_summary["stage_requirements"].items():
                if status == "passed":
                    summary["stage_requirements"][requirement] = "passed"
            continue
        if selected_task_id is not None and selected_task_id != current_task_id:
            expected_pending = {
                profile["id"]: {"id": profile["id"], "status": "pending"}
                for profile in task["profiles"]
            }
            if actual != expected_pending:
                raise ValueError("task-only report contains an out-of-scope task result")
            summary["profiles"][current_task_id] = {
                profile_id: "pending" for profile_id in expected_pending
            }
            continue
        statuses = {}
        for profile in task["profiles"]:
            profile_root = root / current_task_id / profile["id"]
            if profile_root.is_symlink() or profile_root.parent.is_symlink():
                raise ValueError("linked profile directory")
            count = validate_profile_result(profile_root, profile, actual[profile["id"]], commit, tree,
                                            current_task_id, run["run_id"], started, finished)
            statuses[profile["id"]] = "pending" if count is None else "passed"
            if count is not None:
                summary["tests"] += count
                for requirement in profile["requirements"]:
                    summary["stage_requirements"][requirement] = "passed"
        summary["profiles"][current_task_id] = statuses
        if statuses and all(status == "passed" for status in statuses.values()):
            summary["tasks"][current_task_id] = "passed"
    if all(status == "passed" for status in summary["tasks"].values()) and all(
            status == "passed" for status in summary["stage_requirements"].values()):
        summary["status"] = "passed"
    if selected_task_id is not None:
        selected_profiles = summary["profiles"][selected_task_id]
        if (summary["tasks"][selected_task_id] != "passed" or not selected_profiles
                or any(status != "passed" for status in selected_profiles.values())):
            raise ValueError(f"{selected_task_id} task-only report lacks passing profile evidence")
        if summary["status"] != "pending":
            raise ValueError("task-only report unexpectedly certified the aggregate")
        return {
            "schema": TASK_REPORT_SCHEMA,
            "scope": "task-only",
            "task": selected_task_id,
            "status": "passed",
            "aggregate_status": summary["status"],
            "source_commit": commit,
            "source_tree": tree,
            "run_id": run["run_id"],
            "tasks": summary["tasks"],
            "profiles": selected_profiles,
            "stage_requirements": summary["stage_requirements"],
            "tests": summary["tests"],
        }
    return summary


def validate_task_artifact(root, registry, commit, tree, registry_digest, task_id):
    """Validate one registered task without turning its partial run into M5 success."""
    return validate_artifact(root, registry, commit, tree, registry_digest, task_id=task_id)


def committed_registry():
    """Bind the registry and report to the clean candidate checkout, not caller-supplied metadata."""
    commit = subprocess.check_output(["git", "-C", str(REPOSITORY), "rev-parse", "HEAD"], text=True).strip()
    status = subprocess.check_output(["git", "-C", str(REPOSITORY), "status", "--porcelain", "--untracked-files=all"])
    if status or not COMMIT.fullmatch(commit):
        raise ValueError("candidate checkout must be clean")
    tree = subprocess.check_output(["git", "-C", str(REPOSITORY), "rev-parse", "HEAD^{tree}"], text=True).strip()
    if not COMMIT.fullmatch(tree):
        raise ValueError("candidate source tree is invalid")
    data = subprocess.check_output(["git", "-C", str(REPOSITORY), "show", "HEAD:testkit/cases/m5-cases.json"])
    if data != REGISTRY.read_bytes():
        raise ValueError("registry differs from the candidate commit")
    return commit, tree, hashlib.sha256(data).hexdigest()


def validate_j59_3_input_root(evidence_root, registry, commit, tree, run_id):
    root = Path(evidence_root)
    if root.is_symlink() or not root.is_dir():
        raise ValueError("J59.3 evidence input root is missing or linked")
    children = list(root.iterdir())
    if {path.name for path in children} != {"report.json", "provenance.json"} or len(children) != 2:
        raise ValueError("J59.3 evidence input must contain only report.json and provenance.json")
    report_data = read_bounded_regular_file(root / "report.json", "J59.3 report")
    provenance_data = read_bounded_regular_file(root / "provenance.json", "J59.1 provenance")
    try:
        report = json.loads(report_data.decode("utf-8"), object_pairs_hook=unique_pairs)
        provenance = json.loads(provenance_data.decode("utf-8"), object_pairs_hook=unique_pairs)
    except (UnicodeDecodeError, json.JSONDecodeError) as failure:
        raise ValueError("J59.3 report or provenance is not valid UTF-8 JSON") from failure
    summary, selector_digest = validate_j59_3_receipt(
        report, provenance, registry, commit, tree, run_id)
    return {
        "summary": summary,
        "report_sha256": hashlib.sha256(report_data).hexdigest(),
        "provenance_sha256": hashlib.sha256(provenance_data).hexdigest(),
        "selector_sha256": selector_digest,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--validate-registry", action="store_true")
    mode.add_argument("--artifact-root", type=Path)
    mode.add_argument("--validate-task-contract", choices=sorted(TASKS))
    mode.add_argument("--validate-task-selector", choices=sorted(TASKS))
    mode.add_argument("--validate-predecessor-summaries", type=Path)
    mode.add_argument("--validate-j59-3-evidence-root", type=Path)
    parser.add_argument("--task", choices=sorted(TASKS))
    parser.add_argument("--run-id")
    args = parser.parse_args()
    try:
        if args.task is not None and args.artifact_root is None:
            raise ValueError("--task requires --artifact-root")
        if args.task is not None and (args.validate_task_selector is not None
                                      or args.validate_predecessor_summaries is not None
                                      or args.validate_j59_3_evidence_root is not None):
            raise ValueError("--task cannot be combined with task-input validation")
        if args.run_id is not None and args.validate_j59_3_evidence_root is None:
            raise ValueError("--run-id only applies to J59.3 evidence validation")
        registry = read_json(REGISTRY)
        if args.validate_registry:
            summary = pending_summary(registry)
        elif args.validate_task_contract is not None:
            if args.task is not None:
                raise ValueError("--task cannot be combined with --validate-task-contract")
            summary = task_report_contract(registry, args.validate_task_contract)
        elif args.validate_task_selector is not None:
            identity = committed_registry()
            _, selector_digest, _ = load_task_selector(
                registry, args.validate_task_selector, require_committed=True)
            if committed_registry() != identity:
                raise ValueError("candidate changed during selector validation")
            summary = {
                "schema": TASK_SELECTOR_SCHEMA,
                "task": args.validate_task_selector,
                "status": "supported",
                "selector_sha256": selector_digest,
            }
        elif args.validate_predecessor_summaries is not None:
            identity = committed_registry()
            summary = collect_predecessor_summaries(
                args.validate_predecessor_summaries, registry, identity[0], identity[1])
            if committed_registry() != identity:
                raise ValueError("candidate changed during predecessor-summary validation")
        elif args.validate_j59_3_evidence_root is not None:
            if args.run_id is None:
                raise ValueError("J59.3 evidence validation requires --run-id")
            identity = committed_registry()
            summary = validate_j59_3_input_root(
                args.validate_j59_3_evidence_root, registry, identity[0], identity[1], args.run_id)
            if committed_registry() != identity:
                raise ValueError("candidate changed during J59.3 evidence validation")
        else:
            commit, tree, digest = committed_registry()
            if args.task is None:
                summary = validate_artifact(args.artifact_root, registry, commit, tree, digest)
            else:
                load_task_selector(registry, args.task, require_committed=True)
                summary = validate_task_artifact(
                    args.artifact_root, registry, commit, tree, digest, args.task)
            if committed_registry() != (commit, tree, digest):
                raise ValueError("candidate changed during validation")
        print(json.dumps(summary, sort_keys=True))
        return (0 if args.validate_registry or args.validate_task_contract is not None
                or args.validate_task_selector is not None
                or args.validate_predecessor_summaries is not None
                or args.validate_j59_3_evidence_root is not None
                or args.task is not None or summary["status"] == "passed" else 1)
    except (OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError, ET.ParseError) as failure:
        print(f"M5 evidence validation failed: {failure}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
