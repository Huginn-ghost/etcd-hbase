#!/usr/bin/env python3
"""Implementation behind the supported public M5 aggregate entrypoint.

Invoke ``scripts/verify/m5.sh --scope public --task J59 --predecessor-summary-root
<directory> --j59-evidence-root <directory> --artifact-root .artifacts/m5/<run-id>``
for a source-bound J59 report. The input directories contain the J50-J58 task
summaries and the J59.3 ``report.json``/``provenance.json`` pair. Use ``--all``
to execute every committed J50-J58 profile and compose J59 from the same-candidate
J59.3 receipt in one aggregate summary.
The shell wrapper is the stable public command.
"""

import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import stat
import subprocess
import sys
import time

from build_process import run_logged
from m5_profile_registry import expand_public_profiles, profile_selector_path, task_selector_path
from m5_j59_evidence import EvidenceError, candidate_source_identity


ROOT = Path(__file__).resolve().parents[2]
PRODUCER_TERMINATION_GRACE_SECONDS = 45
REPORT_VALIDATION_TIMEOUT_SECONDS = 3600
RUNTIME_IMAGE_OBSERVER_TIMEOUT_SECONDS = 20 * 60
REGISTRY_PATH = "testkit/cases/m5-cases.json"
TASK_CASE_ROOT = "testkit/cases/m5-stage-selectors"
REPORT_PATH = "scripts/verify/m5-j59-report.py"
TASK_REPORT_SCHEMA = "etcd-hbase-m5-task-report/v1"
RUNTIME_IMAGE_OBSERVER_PATH = "scripts/verify/m5-j59-image-observer.py"
TASKS = tuple(f"J{number}" for number in range(50, 60))
PREDECESSOR_TASKS = tuple(f"J{number}" for number in range(50, 59))
TASK_SELECTOR_SCHEMA = "etcd-hbase-m5-task-cases/v1"
PREDECESSOR_SUMMARY_SCHEMA = "etcd-hbase-m5-predecessor-summary-set/v1"
J59_E2E_EVIDENCE_SCHEMA = "etcd-hbase-m5-j59-3-evidence/v1"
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
    "native-client-end-to-end", "restart-and-shutdown", "secure-quickstart",
})
REQUIRED_STAGE_REQUIREMENTS = frozenset({
    "history-table-layout",
    "native-cell-versions-layout",
    "authenticated-identity",
    "two-processes",
    "temporary-kubernetes",
    "garbage-collection",
    "backup",
    "restore",
    "independent-extension",
    "runtime-package",
    "runtime-image",
    "native-client-end-to-end",
    "development-quickstart",
    "secure-quickstart",
    "restart-and-shutdown",
})
MAX_REGISTRY_BYTES = 4 * 1024 * 1024
MAX_SUMMARY_BYTES = 4 * 1024 * 1024
MAX_EVIDENCE_BYTES = 16 * 1024 * 1024
MAX_IMAGE_EVIDENCE_BYTES = 8 * 1024 * 1024 * 1024
PRODUCER_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
SHA256 = re.compile(r"[0-9a-f]{64}\Z")


class NotReady(ValueError):
    """The committed task, selector, or report contract is unavailable."""


def unique_pairs(pairs):
    value = {}
    for key, item in pairs:
        if key in value:
            raise ValueError("M5 JSON contains a duplicate key")
        value[key] = item
    return value


def decode_json(data, label):
    if len(data) > MAX_REGISTRY_BYTES:
        raise ValueError(f"{label} is oversized")
    try:
        return json.loads(data, object_pairs_hook=unique_pairs)
    except (UnicodeDecodeError, json.JSONDecodeError) as failure:
        raise ValueError(f"{label} is not valid UTF-8 JSON") from failure


def read_json_file(path, label):
    path = Path(path)
    if path.is_symlink() or not path.is_file() or path.stat().st_size > MAX_REGISTRY_BYTES:
        raise ValueError(f"{label} is missing, linked, or oversized")
    return decode_json(path.read_bytes(), label)


def committed_file(root, relative):
    """Accept only a regular working file identical to the current commit blob."""
    root = Path(root)
    if not isinstance(relative, str) or not relative:
        return False
    normalized = PurePosixPath(relative)
    if (normalized.is_absolute() or "\\" in relative
            or any(part in {".", ".."} for part in normalized.parts)
            or normalized.as_posix() != relative):
        return False
    path = root
    for part in normalized.parts:
        path = path / part
        if path.is_symlink():
            return False
    try:
        tracked = subprocess.run(
            ["git", "-C", str(root), "ls-files", "--stage", "--", relative],
            text=True, capture_output=True, check=False)
        if tracked.returncode:
            return False
        blob = subprocess.run(
            ["git", "-C", str(root), "show", f"HEAD:{relative}"],
            capture_output=True, check=False)
    except (OSError, subprocess.SubprocessError):
        return False
    if blob.returncode:
        return False
    fields = tracked.stdout.strip().split("\t")
    if len(fields) != 2 or fields[1] != relative:
        return False
    metadata = fields[0].split()
    return (len(metadata) == 3 and metadata[0] in {"100644", "100755"} and metadata[2] == "0"
            and path.is_file() and path.read_bytes() == blob.stdout)


def expected_pending_summary(registry):
    return {
        "status": "pending",
        "tasks": {task["id"]: "pending" for task in registry["tasks"]},
        "profiles": {
            task["id"]: {profile["id"]: "pending" for profile in task["profiles"]}
            for task in registry["tasks"]
        },
        "stage_requirements": {name: "pending" for name in registry["stage_requirements"]},
    }


def report_command(root, arguments, *, timeout):
    environment = os.environ.copy()
    environment["PYTHONDONTWRITEBYTECODE"] = "1"
    return subprocess.run(
        [sys.executable, str(Path(root) / REPORT_PATH), *arguments],
        cwd=root, capture_output=True, text=True, timeout=timeout, env=environment)


def report_contract_ready(root):
    """Validate the committed registry through the report CLI without importing it."""
    if not committed_file(root, REPORT_PATH) or not committed_file(root, REGISTRY_PATH):
        return False
    try:
        registry = expand_public_profiles(
            root, read_json_file(Path(root) / REGISTRY_PATH, "M5 case registry"))
        result = report_command(root, ["--validate-registry"], timeout=30)
        if result.returncode != 0:
            return False
        summary = decode_json(result.stdout.encode("utf-8"), "M5 pending summary")
        if summary != expected_pending_summary(registry):
            return False
        task_contract_result = report_command(
            root, ["--validate-task-contract", "J59"], timeout=30)
        if task_contract_result.returncode != 0:
            return False
        task_contract = decode_json(
            task_contract_result.stdout.encode("utf-8"), "J59 task report contract")
        if task_contract != {
                "schema": TASK_REPORT_SCHEMA,
                "scope": "task-only",
                "task": "J59",
                "status": "supported",
        }:
            return False
        runtime_image_profiles = [
            (task["id"], profile) for task in registry["tasks"] for profile in task["profiles"]
            if "runtime-image" in profile["requirements"] and profile["producer"] is not None
        ]
        if any(task_id != "J59" or not isinstance(profile.get("runtime_image"), dict)
               or set(profile["runtime_image"]) != {"runtime_root", "archive", "observation"}
               for task_id, profile in runtime_image_profiles):
            return False
        return not runtime_image_profiles or committed_file(root, RUNTIME_IMAGE_OBSERVER_PATH)
    except (OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError):
        return False


def task_selector_contract_ready(root, task_id):
    """Delegate selector parsing and profile binding to the committed report CLI."""
    try:
        result = report_command(root, ["--validate-task-selector", task_id], timeout=30)
        if result.returncode != 0:
            return False
        document = decode_json(result.stdout.encode("utf-8"), f"{task_id} selector contract")
        return (isinstance(document, dict)
                and set(document) == {"schema", "task", "status", "selector_sha256"}
                and document["schema"] == TASK_SELECTOR_SCHEMA
                and document["task"] == task_id
                and document["status"] == "supported"
                and isinstance(document["selector_sha256"], str)
                and SHA256.fullmatch(document["selector_sha256"]) is not None)
    except (OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError):
        return False


def read_summary_snapshot(path, task_id, expected_digest):
    """Read a bounded regular summary without following links or accepting concurrent changes."""
    message = f"{task_id} task-summary receipt changed while being snapshotted"
    try:
        descriptor = os.open(
            path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0))
    except OSError as failure:
        raise NotReady(message) from failure
    try:
        before = os.fstat(descriptor)
        if not stat.S_ISREG(before.st_mode) or before.st_size > MAX_SUMMARY_BYTES:
            raise NotReady(message)
        chunks = []
        size = 0
        while True:
            block = os.read(descriptor, min(1024 * 1024, MAX_SUMMARY_BYTES + 1 - size))
            if not block:
                break
            size += len(block)
            if size > MAX_SUMMARY_BYTES:
                raise NotReady(message)
            chunks.append(block)
        after = os.fstat(descriptor)
        if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns) != (
                after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns):
            raise NotReady(message)
        data = b"".join(chunks)
    except OSError as failure:
        raise NotReady(message) from failure
    finally:
        os.close(descriptor)
    if hashlib.sha256(data).hexdigest() != expected_digest:
        raise NotReady(message)
    return data


def predecessor_summary_snapshot(root, summary_root, candidate):
    """Validate predecessor reports with the J59 report contract, then snapshot their bytes."""
    summary_root = Path(os.path.abspath(summary_root if summary_root.is_absolute()
                                         else Path(root) / summary_root))
    result = report_command(
        root, ["--validate-predecessor-summaries", str(summary_root)], timeout=30)
    if result.returncode != 0:
        raise NotReady("same-candidate J50-J58 task summaries are unavailable or invalid")
    manifest = decode_json(result.stdout.encode("utf-8"), "J59 predecessor summary set")
    expected_tasks = set(PREDECESSOR_TASKS)
    if (not isinstance(manifest, dict)
            or set(manifest) != {"schema", "task", "source_commit", "source_tree", "predecessors"}
            or manifest["schema"] != PREDECESSOR_SUMMARY_SCHEMA or manifest["task"] != "J59"
            or manifest["source_commit"] != candidate[0] or manifest["source_tree"] != candidate[1]
            or not isinstance(manifest["predecessors"], dict)
            or set(manifest["predecessors"]) != expected_tasks):
        raise NotReady("J50-J58 task summaries do not match the J59 candidate contract")

    if summary_root.is_symlink() or not summary_root.is_dir():
        raise NotReady("J50-J58 task-summary root is missing or linked")
    snapshot = {}
    for task_id in PREDECESSOR_TASKS:
        filename = f"required-summary-{task_id}.json"
        entry = manifest["predecessors"][task_id]
        if (not isinstance(entry, dict) or set(entry) != {"file", "sha256", "run_id", "tests"}
                or entry["file"] != filename or not isinstance(entry["sha256"], str)
                or SHA256.fullmatch(entry["sha256"]) is None
                or not isinstance(entry["run_id"], str) or not PRODUCER_NAME.fullmatch(entry["run_id"])
                or type(entry["tests"]) is not int or entry["tests"] <= 0):
            raise NotReady(f"{task_id} task-summary receipt has an invalid manifest entry")
        path = summary_root / filename
        snapshot[task_id] = read_summary_snapshot(path, task_id, entry["sha256"])
    return manifest, snapshot


def copy_predecessor_summaries(root, manifest, snapshot):
    """Preserve every accepted predecessor report beside the J59 run evidence."""
    directory = Path(root) / "predecessor-summaries"
    directory.mkdir(mode=0o700)
    for task_id in PREDECESSOR_TASKS:
        filename = manifest["predecessors"][task_id]["file"]
        (directory / filename).write_bytes(snapshot[task_id])
    write_json(Path(root) / "predecessor-summary-manifest.json", manifest)


def read_j59_evidence_file(path, label):
    """Read one bounded J59.3 artifact file without following links or accepting races."""
    try:
        descriptor = os.open(
            path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0))
    except OSError as failure:
        raise NotReady(f"{label} is missing, linked, or oversized") from failure
    try:
        before = os.fstat(descriptor)
        if not stat.S_ISREG(before.st_mode) or not 0 < before.st_size <= MAX_SUMMARY_BYTES:
            raise NotReady(f"{label} is missing, linked, or oversized")
        chunks = []
        size = 0
        while True:
            block = os.read(descriptor, min(1024 * 1024, MAX_SUMMARY_BYTES + 1 - size))
            if not block:
                break
            size += len(block)
            if size > MAX_SUMMARY_BYTES:
                raise NotReady(f"{label} is missing, linked, or oversized")
            chunks.append(block)
        after = os.fstat(descriptor)
        if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns) != (
                after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns):
            raise NotReady(f"{label} changed while being snapshotted")
        return b"".join(chunks)
    except OSError as failure:
        raise NotReady(f"{label} changed while being snapshotted") from failure
    finally:
        os.close(descriptor)


def j59_evidence_snapshot(root, evidence_root, candidate, registry, run_id):
    """Validate J59.3 report/provenance and preserve the exact input bytes for this run."""
    if evidence_root is None:
        raise NotReady("J59 composition requires J59.3 report.json and provenance.json")
    evidence_root = Path(os.path.abspath(
        evidence_root if evidence_root.is_absolute() else Path(root) / evidence_root))
    if evidence_root.is_symlink() or not evidence_root.is_dir():
        raise NotReady("J59.3 evidence input root is missing or linked")
    children = list(evidence_root.iterdir())
    if ({path.name for path in children} != {"report.json", "provenance.json"}
            or len(children) != 2):
        raise NotReady("J59.3 evidence input must contain only report.json and provenance.json")
    snapshot = {
        filename: read_j59_evidence_file(evidence_root / filename, f"J59.3 {filename}")
        for filename in ("report.json", "provenance.json")
    }
    result = report_command(
        root, ["--validate-j59-3-evidence-root", str(evidence_root), "--run-id", run_id], timeout=30)
    if result.returncode != 0:
        raise NotReady("J59.3 report or verified provenance is unavailable or invalid for this candidate")
    validated = decode_json(result.stdout.encode("utf-8"), "J59.3 task-summary mapping")
    expected_fields = {"summary", "report_sha256", "provenance_sha256", "selector_sha256"}
    if not isinstance(validated, dict) or set(validated) != expected_fields:
        raise NotReady("J59.3 report validator returned an invalid task-summary mapping")
    summary = validated["summary"]
    validate_task_summary(summary, registry, candidate, run_id, "J59")
    passed_requirements = {
        requirement for requirement, status in summary["stage_requirements"].items()
        if status == "passed"
    }
    if passed_requirements != J59_E2E_REQUIREMENTS:
        raise NotReady("J59.3 report mapping returned out-of-scope required evidence")
    hashes = {
        "report_sha256": hashlib.sha256(snapshot["report.json"]).hexdigest(),
        "provenance_sha256": hashlib.sha256(snapshot["provenance.json"]).hexdigest(),
    }
    if any(validated[field] != digest for field, digest in hashes.items()):
        raise NotReady("J59.3 report or provenance changed after validation")
    selector_digest = validated["selector_sha256"]
    if not isinstance(selector_digest, str) or not SHA256.fullmatch(selector_digest):
        raise NotReady("J59 committed selector digest is invalid")
    manifest = {
        "schema": J59_E2E_EVIDENCE_SCHEMA,
        "source_commit": candidate[0],
        "source_tree": candidate[1],
        "report_file": "j59-3-evidence/report.json",
        "report_sha256": hashes["report_sha256"],
        "provenance_file": "j59-3-evidence/provenance.json",
        "provenance_sha256": hashes["provenance_sha256"],
        "selector_sha256": selector_digest,
    }
    return manifest, snapshot


def copy_j59_evidence(root, manifest, snapshot):
    """Copy the prevalidated J59.3 files into the immutable M5 run artifact."""
    directory = Path(root) / "j59-3-evidence"
    directory.mkdir(mode=0o700)
    for filename, digest_field in (("report.json", "report_sha256"),
                                   ("provenance.json", "provenance_sha256")):
        data = snapshot[filename]
        if hashlib.sha256(data).hexdigest() != manifest[digest_field]:
            raise ValueError("J59.3 evidence changed before being copied")
        (directory / filename).write_bytes(data)


def load_committed_registry(root):
    if not report_contract_ready(root):
        raise NotReady("committed M5 registry/report contract is unavailable or invalid")
    data = (Path(root) / REGISTRY_PATH).read_bytes()
    registry = expand_public_profiles(root, decode_json(data, "M5 case registry"))
    return registry, hashlib.sha256(data).hexdigest()


def require_complete_registry(root, registry):
    task_ids = [task["id"] for task in registry["tasks"]]
    if len(task_ids) != len(TASKS) or set(task_ids) != set(TASKS):
        raise NotReady("M5 task registry is incomplete")
    if set(registry["stage_requirements"]) != REQUIRED_STAGE_REQUIREMENTS:
        raise NotReady("M5 required stage coverage is incomplete")

    tasks_by_id = {task["id"]: task for task in registry["tasks"]}
    missing_profiles = [task_id for task_id in TASKS if not tasks_by_id[task_id]["profiles"]]
    if missing_profiles:
        raise NotReady("M5 required profiles are not registered: " + ", ".join(missing_profiles))

    covered_requirements = {
        requirement
        for task in registry["tasks"]
        for profile in task["profiles"]
        for requirement in profile["requirements"]
    }
    missing_requirements = sorted(REQUIRED_STAGE_REQUIREMENTS - covered_requirements)
    if missing_requirements:
        raise NotReady("M5 stage requirements have no registered profile: " + ", ".join(missing_requirements))

    missing_selectors = [
        task_selector_path(registry, task_id)
        for task_id in TASKS
        if not committed_file(root, task_selector_path(registry, task_id))
    ]
    if missing_selectors:
        raise NotReady("committed per-task selector registries are missing: " + ", ".join(missing_selectors))


def producer_path(producer):
    """Only execute an executable regular file owned by the clean candidate commit."""
    relative = producer.get("path") if isinstance(producer, dict) else None
    if not isinstance(relative, str) or not relative:
        raise ValueError("producer path must be a committed relative path")
    normalized = PurePosixPath(relative)
    parts = normalized.parts
    if (normalized.is_absolute() or "\\" in relative or not parts
            or any(part in {".", ".."} for part in parts) or normalized.as_posix() != relative):
        raise ValueError("producer path must be a normalized committed relative path")
    path = ROOT.joinpath(*parts)
    if any((ROOT / Path(*parts[:index])).is_symlink() for index in range(1, len(parts) + 1)):
        raise ValueError("producer path traverses a symlink")
    metadata = subprocess.check_output(
        ["git", "-C", str(ROOT), "ls-files", "--stage", "--", relative], text=True).strip()
    fields = metadata.split("\t")
    if (len(fields) != 2 or fields[1] != relative or not fields[0].startswith("100755 ")
            or not fields[0].endswith(" 0") or not path.is_file() or not os.access(path, os.X_OK)):
        raise ValueError("producer must be a committed executable regular file")
    committed = subprocess.check_output(["git", "-C", str(ROOT), "show", f"HEAD:{relative}"])
    if path.read_bytes() != committed:
        raise ValueError("producer differs from candidate commit")
    return path


def fresh_root(requested):
    """Reserve a fresh artifact directory using the public M5 location contract."""
    if requested is None:
        raise ValueError("--artifact-root is required for execution")
    path = Path(os.path.abspath(requested if requested.is_absolute() else ROOT / requested))
    parent = ROOT / ".artifacts/m5"
    if path.parent != parent or not PRODUCER_NAME.fullmatch(path.name):
        raise ValueError("artifact root must be .artifacts/m5/<new-run-id>")
    current = ROOT
    for component in (".artifacts", "m5"):
        current = current / component
        if current.is_symlink():
            raise ValueError("artifact path traverses a symlink")
        current.mkdir(mode=0o700, exist_ok=True)
        if not current.is_dir():
            raise ValueError("artifact parent is not a directory")
    path.mkdir(mode=0o700)
    return path


def write_json(path, value):
    with Path(path).open("x", encoding="utf-8") as stream:
        json.dump(value, stream, sort_keys=True, indent=2)
        stream.write("\n")


def assert_candidate(expected):
    if candidate_source_identity(ROOT) != expected:
        raise ValueError("candidate source changed during execution")


def evidence_paths(profile):
    paths = [suite["path"] for suite in profile["suites"]]
    paths.extend(artifact["path"] for artifact in profile["artifacts"])
    image = profile["image"]
    large_paths = set()
    manifest_path = None
    if image is not None:
        manifest_path = image["manifest"]
        image_layers = image["layers"]
        large_paths.update(image_layers)
        paths.extend((image["manifest"], image["config"], *image_layers))
    runtime_image = profile.get("runtime_image")
    if runtime_image is not None:
        paths.extend((runtime_image["archive"], runtime_image["observation"]))
        large_paths.add(runtime_image["archive"])
    if len(paths) != len(set(paths)):
        raise ValueError("profile evidence paths are duplicated")
    return paths, large_paths, manifest_path


def digest_evidence_file(profile_root, relative, started, finished, *, large_evidence=False):
    profile_root = Path(profile_root)
    if profile_root.is_symlink() or profile_root.parent.is_symlink() or not profile_root.is_dir():
        raise ValueError("profile evidence root is missing or linked")
    normalized = PurePosixPath(relative)
    if (not isinstance(relative, str) or not relative or normalized.is_absolute()
            or "\\" in relative or any(part in {".", ".."} for part in relative.split("/"))
            or normalized.as_posix() != relative):
        raise ValueError("profile evidence path is not normalized")
    path = Path(profile_root)
    for part in normalized.parts:
        path = path / part
        if path.is_symlink():
            raise ValueError("profile evidence path traverses a symlink")

    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    try:
        descriptor = os.open(path, flags)
    except OSError as failure:
        raise ValueError(f"profile evidence is missing or unsafe: {relative}") from failure
    try:
        before = os.fstat(descriptor)
        size_limit = MAX_IMAGE_EVIDENCE_BYTES if large_evidence else MAX_EVIDENCE_BYTES
        if (not stat.S_ISREG(before.st_mode) or before.st_size <= 0 or before.st_size > size_limit
                or not started <= before.st_mtime_ns <= finished):
            raise ValueError(f"profile evidence is empty, oversized, or outside its run window: {relative}")
        digest = hashlib.sha256()
        with os.fdopen(descriptor, "rb", closefd=False) as stream:
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(block)
        after = os.fstat(descriptor)
        if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns) != (
                after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns):
            raise ValueError(f"profile evidence changed while hashing: {relative}")
        return digest.hexdigest()
    finally:
        os.close(descriptor)


def profile_evidence(profile_root, profile, started, finished):
    paths, large_paths, manifest_path = evidence_paths(profile)
    digests = {
        relative: digest_evidence_file(
            profile_root, relative, started, finished, large_evidence=relative in large_paths)
        for relative in paths
    }
    image_digest = "sha256:" + digests[manifest_path] if manifest_path is not None else None
    return digests, image_digest


def run_runtime_image_observer(profile, log_root, environment):
    runtime_image = profile.get("runtime_image")
    if runtime_image is None:
        return None
    if not committed_file(ROOT, RUNTIME_IMAGE_OBSERVER_PATH):
        raise ValueError("runtime-image observer is not committed in the candidate")
    command = [
        sys.executable,
        str(ROOT / RUNTIME_IMAGE_OBSERVER_PATH),
        "--runtime-root", runtime_image["runtime_root"],
        "--archive", runtime_image["archive"],
        "--observation", runtime_image["observation"],
    ]
    started = time.time_ns()
    exit_code = run_logged(
        command, log_root / (profile["id"] + ".observer.stdout"), ROOT,
        timeout=RUNTIME_IMAGE_OBSERVER_TIMEOUT_SECONDS, environment=environment,
        stderr_path=log_root / (profile["id"] + ".observer.stderr"),
        termination_grace=PRODUCER_TERMINATION_GRACE_SECONDS,
    )
    finished = time.time_ns()
    return started, finished, exit_code


def prepare_profile_execution(root, task_id, profile, candidate, run_started):
    """Create the isolated directory, environment, and command for one profile."""
    assert_candidate(candidate)
    producer = producer_path(profile["producer"])
    profile_root = root / task_id / profile["id"]
    profile_root.mkdir(parents=True, mode=0o700)
    log_root = root / "runner-logs" / task_id
    log_root.mkdir(parents=True, exist_ok=True, mode=0o700)
    task_case_file = profile_selector_path(task_id, profile)
    environment = os.environ.copy()
    environment.update({
        "M5_RUN_ID": root.name,
        "M5_SOURCE_COMMIT": candidate[0],
        "M5_SOURCE_TREE": candidate[1],
        "M5_TASK_ID": task_id,
        "M5_PROFILE_ID": profile["id"],
        "M5_SELECTOR": profile["selector"],
        "M5_TASK_CASE_FILE": task_case_file,
        "M5_ARTIFACT_ROOT": str(root),
        "M5_PROFILE_ROOT": str(profile_root),
        "PYTHONDONTWRITEBYTECODE": "1",
    })
    return {
        "root": root, "task_id": task_id, "profile": profile, "candidate": candidate,
        "run_started": run_started, "profile_root": profile_root, "log_root": log_root,
        "environment": environment, "started": time.time_ns(),
        "command": [str(producer), *profile["producer"]["args"]],
        "metadata_path": log_root / (profile["id"] + ".json"),
    }


def write_profile_metadata(
    execution, *, producer_exit_code, observer_exit_code, status,
    observer_started=None, observer_finished=None, finished=None,
):
    profile = execution["profile"]
    candidate = execution["candidate"]
    write_json(execution["metadata_path"], {
        "task": execution["task_id"], "profile": profile["id"],
        "selector": profile["selector"], "producer": profile["producer"],
        "source_commit": candidate[0], "source_tree": candidate[1],
        "run_id": execution["root"].name,
        "run_started_ns": execution["run_started"], "started_ns": execution["started"],
        "finished_ns": finished or time.time_ns(),
        "exit_code": observer_exit_code if observer_exit_code is not None else producer_exit_code,
        "producer_exit_code": producer_exit_code, "observer_exit_code": observer_exit_code,
        "observer_started_ns": observer_started, "observer_finished_ns": observer_finished,
        "status": status,
    })


def run_profile_producer(execution):
    try:
        exit_code = run_logged(
            execution["command"], execution["log_root"] / (execution["profile"]["id"] + ".stdout"),
            ROOT, timeout=execution["profile"]["producer"]["timeout_seconds"],
            environment=execution["environment"],
            stderr_path=execution["log_root"] / (execution["profile"]["id"] + ".stderr"),
            termination_grace=PRODUCER_TERMINATION_GRACE_SECONDS)
    except subprocess.TimeoutExpired as failure:
        write_profile_metadata(execution, producer_exit_code=None, observer_exit_code=None,
                               status="timed_out")
        raise ValueError(
            f"{execution['task_id']}/{execution['profile']['id']} producer timed out") from failure
    if exit_code != 0:
        write_profile_metadata(execution, producer_exit_code=exit_code, observer_exit_code=None,
                               status="producer_failed")
        raise ValueError(
            f"{execution['task_id']}/{execution['profile']['id']} producer exited {exit_code}")
    return exit_code


def run_profile_observer(execution, producer_exit_code):
    try:
        return run_runtime_image_observer(
            execution["profile"], execution["log_root"], execution["environment"])
    except subprocess.TimeoutExpired as failure:
        write_profile_metadata(execution, producer_exit_code=producer_exit_code,
                               observer_exit_code=None, status="observer_timed_out")
        raise ValueError(
            f"{execution['task_id']}/{execution['profile']['id']} runtime-image observer timed out"
        ) from failure


def execute_profile(root, task_id, profile, candidate, run_started):
    """Run one committed producer and bind its evidence to this candidate and run."""
    execution = prepare_profile_execution(root, task_id, profile, candidate, run_started)
    producer_exit_code = run_profile_producer(execution)
    observer_result = run_profile_observer(execution, producer_exit_code)
    observer_started = observer_finished = observer_exit_code = None
    if observer_result is not None:
        observer_started, observer_finished, observer_exit_code = observer_result
    finished = time.time_ns()
    status = "observer_failed" if observer_exit_code not in (None, 0) \
        else "producer_and_observer_exited_zero" if observer_result is not None \
        else "producer_exited_zero"
    write_profile_metadata(
        execution, producer_exit_code=producer_exit_code, observer_exit_code=observer_exit_code,
        observer_started=observer_started, observer_finished=observer_finished,
        finished=finished, status=status)
    assert_candidate(candidate)
    if observer_exit_code not in (None, 0):
        raise ValueError(
            f"{task_id}/{profile['id']} runtime-image observer exited {observer_exit_code}")
    evidence, image_digest = profile_evidence(
        execution["profile_root"], profile, execution["started"], finished)
    return {
        "id": profile["id"], "task": task_id, "status": "passed",
        "selector": profile["selector"], "source_commit": candidate[0],
        "run_id": root.name, "started_ns": execution["started"],
        "finished_ns": finished, "exit_code": 0, "evidence": evidence,
        "image_digest": image_digest,
    }

def task_results(registry, completed):
    return [
        {
            "id": task_id,
            "profiles": [
                completed.get(task_id, {}).get(profile["id"], {"id": profile["id"], "status": "pending"})
                for profile in next(task for task in registry["tasks"] if task["id"] == task_id)["profiles"]
            ],
        }
        for task_id in TASKS
    ]


def run_document(root, registry_digest, candidate, started, finished, dependency_status, completed, registry,
                 j59_evidence=None):
    document = {
        "schema": "etcd-hbase-m5-run/v1",
        "run_id": root.name,
        "source_commit": candidate[0],
        "source_tree": candidate[1],
        "registry_sha256": registry_digest,
        "dependency_status": dependency_status,
        "started_ns": started,
        "finished_ns": finished,
        "tasks": task_results(registry, completed),
    }
    if j59_evidence is not None:
        document["j59_3_evidence"] = j59_evidence
    return document


def validate_required_summary(summary, registry, candidate, run_id):
    fields = {"status", "tasks", "profiles", "stage_requirements", "source_commit", "source_tree",
              "run_id", "tests"}
    expected_profiles = {
        task["id"]: {profile["id"] for profile in task["profiles"]}
        for task in registry["tasks"]
    }
    if (not isinstance(summary, dict) or set(summary) != fields
            or summary["status"] != "passed" or summary["source_commit"] != candidate[0]
            or summary["source_tree"] != candidate[1]
            or summary["run_id"] != run_id or type(summary["tests"]) is not int or summary["tests"] <= 0):
        raise ValueError("required M5 summary is missing, empty, or bound to another run/candidate")
    if (not isinstance(summary["tasks"], dict) or set(summary["tasks"]) != set(TASKS)
            or any(status != "passed" for status in summary["tasks"].values())):
        raise ValueError("required M5 summary has a missing or non-passing task")
    if (not isinstance(summary["profiles"], dict) or set(summary["profiles"]) != set(TASKS)
            or any(not isinstance(summary["profiles"][task_id], dict)
                   or set(summary["profiles"][task_id]) != expected_profiles[task_id]
                   or any(status != "passed" for status in summary["profiles"][task_id].values())
                   for task_id in TASKS)):
        raise ValueError("required M5 summary has a missing or non-passing profile")
    if (not isinstance(summary["stage_requirements"], dict)
            or set(summary["stage_requirements"]) != REQUIRED_STAGE_REQUIREMENTS
            or any(status != "passed" for status in summary["stage_requirements"].values())):
        raise ValueError("required M5 summary has a missing or non-passing stage requirement")


def validate_task_summary(summary, registry, candidate, run_id, task_id):
    """Require one task's complete evidence while every other task stays pending."""
    fields = {"schema", "scope", "task", "status", "aggregate_status", "source_commit",
              "source_tree", "run_id", "tasks", "profiles", "stage_requirements", "tests"}
    tasks_by_id = {task["id"]: task for task in registry["tasks"]}
    selected = tasks_by_id.get(task_id)
    if selected is None or not selected["profiles"]:
        raise ValueError(f"{task_id} task report has no registered profiles")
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
    expected_tasks = {
        registered_task["id"]: "passed" if registered_task["id"] == task_id else "pending"
        for registered_task in registry["tasks"]
    }
    if (not isinstance(summary, dict) or set(summary) != fields
            or summary["schema"] != TASK_REPORT_SCHEMA or summary["scope"] != "task-only"
            or summary["task"] != task_id or summary["status"] != "passed"
            or summary["aggregate_status"] != "pending"
            or summary["source_commit"] != candidate[0] or summary["source_tree"] != candidate[1]
            or summary["run_id"] != run_id or type(summary["tests"]) is not int
            or summary["tests"] != expected_tests):
        raise ValueError("required task summary is missing, empty, or bound to another run/candidate")
    if summary["tasks"] != expected_tasks:
        raise ValueError("required task summary has a missing or out-of-scope task result")
    if summary["profiles"] != expected_profiles:
        raise ValueError("required task summary has a missing or non-passing profile")
    if summary["stage_requirements"] != expected_requirements:
        raise ValueError("required task summary has missing or out-of-scope stage evidence")


def report_aggregate(root, registry, candidate):
    assert_candidate(candidate)
    result = report_command(
        ROOT, ["--artifact-root", str(root)], timeout=REPORT_VALIDATION_TIMEOUT_SECONDS)
    if result.returncode != 0:
        detail = (result.stderr or result.stdout).strip()
        if len(detail) > 1200:
            detail = detail[-1200:]
        raise ValueError("M5 report rejected the aggregate" + (f": {detail}" if detail else ""))
    summary = decode_json(result.stdout.encode("utf-8"), "M5 required summary")
    validate_required_summary(summary, registry, candidate, root.name)
    assert_candidate(candidate)
    write_json(root / "required-summary.json", summary)
    return summary


def report_task(root, registry, candidate, task_id):
    assert_candidate(candidate)
    result = report_command(
        ROOT, ["--artifact-root", str(root), "--task", task_id],
        timeout=REPORT_VALIDATION_TIMEOUT_SECONDS)
    if result.returncode != 0:
        detail = (result.stderr or result.stdout).strip()
        if len(detail) > 1200:
            detail = detail[-1200:]
        raise ValueError(f"M5 report rejected {task_id} task evidence" + (f": {detail}" if detail else ""))
    summary = decode_json(result.stdout.encode("utf-8"), f"{task_id} task summary")
    validate_task_summary(summary, registry, candidate, root.name, task_id)
    assert_candidate(candidate)
    write_json(root / f"required-summary-{task_id}.json", summary)
    return summary


def execute_all(root, registry, registry_digest, candidate, j59_evidence_manifest, j59_evidence_bytes):
    execute_profiles(root, registry, registry_digest, candidate, PREDECESSOR_TASKS,
                     j59_evidence_manifest, j59_evidence_bytes)
    return report_aggregate(root, registry, candidate)


def execute_profiles(root, registry, registry_digest, candidate, task_ids,
                     j59_evidence_manifest=None, j59_evidence_bytes=None):
    run_started = time.time_ns()
    completed = {task_id: {} for task_id in TASKS}
    try:
        if j59_evidence_manifest is not None:
            copy_j59_evidence(root, j59_evidence_manifest, j59_evidence_bytes)
        for task_id in task_ids:
            task = next(item for item in registry["tasks"] if item["id"] == task_id)
            for profile in task["profiles"]:
                completed[task_id][profile["id"]] = execute_profile(
                    root, task_id, profile, candidate, run_started)
        assert_candidate(candidate)
        run_finished = time.time_ns()
        write_json(root / "run.json", run_document(
            root, registry_digest, candidate, run_started, run_finished, "passed", completed, registry,
            j59_evidence_manifest))
    except Exception:
        try:
            write_json(root / "run.json", run_document(
                root, registry_digest, candidate, run_started, time.time_ns(), "failed", completed, registry,
                j59_evidence_manifest))
        except OSError:
            # Preserve the original execution failure; the incomplete run directory remains inspectable.
            pass
        raise


def execute_task_only(root, registry, registry_digest, candidate, task_id,
                      predecessor_manifest, predecessor_snapshots,
                      j59_evidence_manifest, j59_evidence_bytes):
    run_started = time.time_ns()
    completed = {task_id: {}}
    try:
        copy_j59_evidence(root, j59_evidence_manifest, j59_evidence_bytes)
        copy_predecessor_summaries(root, predecessor_manifest, predecessor_snapshots)
        assert_candidate(candidate)
        run_finished = time.time_ns()
        write_json(root / "run.json", run_document(
            root, registry_digest, candidate, run_started, run_finished, "passed", completed, registry,
            j59_evidence_manifest))
    except Exception:
        try:
            write_json(root / "run.json", run_document(
                root, registry_digest, candidate, run_started, time.time_ns(), "failed", completed, registry,
                j59_evidence_manifest))
        except OSError:
            # Preserve the original execution failure; the incomplete run directory remains inspectable.
            pass
        raise
    return report_task(root, registry, candidate, task_id)


def run_profile_task(task_id, artifact_request):
    registry, digest = load_committed_registry(ROOT)
    task = next(item for item in registry["tasks"] if item["id"] == task_id)
    if not task["profiles"] or not task_selector_contract_ready(ROOT, task_id):
        raise NotReady(f"{task_id} aggregate profile or selector is not registered")
    candidate = candidate_source_identity(ROOT)
    root = fresh_root(artifact_request)
    execute_profiles(root, registry, digest, candidate, (task_id,))
    return report_task(root, registry, candidate, task_id)


def main(argv=None):
    previous_umask = os.umask(0o077)
    try:
        return _main(argv)
    finally:
        os.umask(previous_umask)


def _main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scope", choices=["public"], required=True)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--task", choices=["J59"])
    mode.add_argument("--profile-task", choices=PREDECESSOR_TASKS)
    mode.add_argument("--all", action="store_true")
    parser.add_argument("--artifact-root", type=Path, required=True)
    parser.add_argument("--predecessor-summary-root", type=Path)
    parser.add_argument("--j59-evidence-root", type=Path)
    args = parser.parse_args(argv)
    try:
        if args.profile_task:
            if args.predecessor_summary_root is not None or args.j59_evidence_root is not None:
                raise ValueError("--profile-task does not consume predecessor or J59 evidence")
            summary = run_profile_task(args.profile_task, args.artifact_root)
            print(json.dumps(summary, sort_keys=True))
            return 0
        if args.task == "J59" and args.predecessor_summary_root is None:
            raise NotReady("J59 task requires same-candidate J50-J58 task summaries")
        if args.j59_evidence_root is None:
            raise NotReady("J59 composition requires J59.3 report.json and provenance.json")
        if args.all and args.predecessor_summary_root is not None:
            raise ValueError("--predecessor-summary-root only applies to --task J59")
        registry, registry_digest = load_committed_registry(ROOT)
        requested_root = Path(os.path.abspath(
            args.artifact_root if args.artifact_root.is_absolute() else ROOT / args.artifact_root))
        run_id = requested_root.name
        if args.task == "J59":
            task = next(item for item in registry["tasks"] if item["id"] == "J59")
            if not task["profiles"]:
                raise NotReady("J59 required profiles are not registered in this candidate")
            if not committed_file(ROOT, f"{TASK_CASE_ROOT}/J59.json"):
                raise NotReady("J59 committed selector registry is unavailable")
            if not task_selector_contract_ready(ROOT, "J59"):
                raise NotReady("J59 committed selector registry is unavailable or invalid")
            try:
                candidate = candidate_source_identity(ROOT)
            except EvidenceError as failure:
                raise NotReady("J59 task verification requires a clean candidate checkout") from failure
            predecessor_manifest, predecessor_snapshots = predecessor_summary_snapshot(
                ROOT, args.predecessor_summary_root, candidate)
            j59_manifest, j59_snapshots = j59_evidence_snapshot(
                ROOT, args.j59_evidence_root, candidate, registry, run_id)
            artifact_root = fresh_root(args.artifact_root)
            summary = execute_task_only(
                artifact_root, registry, registry_digest, candidate, "J59",
                predecessor_manifest, predecessor_snapshots, j59_manifest, j59_snapshots)
            print(json.dumps(summary, sort_keys=True))
            return 0

        require_complete_registry(ROOT, registry)
        invalid_selectors = [
            task_id for task_id in TASKS if not task_selector_contract_ready(ROOT, task_id)
        ]
        if invalid_selectors:
            raise NotReady("committed per-task selector registries are invalid: "
                            + ", ".join(invalid_selectors))
        try:
            candidate = candidate_source_identity(ROOT)
        except EvidenceError as failure:
            raise NotReady("M5 aggregate verification requires a clean candidate checkout") from failure
        j59_manifest, j59_snapshots = j59_evidence_snapshot(
            ROOT, args.j59_evidence_root, candidate, registry, run_id)
        artifact_root = fresh_root(args.artifact_root)
        summary = execute_all(artifact_root, registry, registry_digest, candidate,
                              j59_manifest, j59_snapshots)
        print(json.dumps(summary, sort_keys=True))
        return 0
    except NotReady as failure:
        print(f"NOT_READY: {failure}", file=sys.stderr)
        return 2
    except (EvidenceError, OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError) as failure:
        print(f"M5 runner failed: {failure}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
