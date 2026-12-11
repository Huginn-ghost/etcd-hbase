#!/usr/bin/env python3
"""Download, bind, and validate the exact J59.1 runtime artifact consumed by J59.3."""

from __future__ import annotations

import argparse
import hashlib
import ipaddress
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import subprocess
import sys
import tempfile
import urllib.error
import urllib.request
import zipfile
from typing import BinaryIO
from urllib.parse import urlsplit


J591_PR = 93
J591_RUN_ID = 48540973738
J591_HEAD = "e2edb0a300ad55fcdf66656f46fa5b857e88f251"
J591_ARTIFACT = "j59-1-public-build-48540973738-1"
J591_ARCHIVE_SHA256 = "522618a19010e2990d539ef753714e92f076430bc7e48ba923df765898b2fda0"
J592_HEAD = "1cb92a6760a16cd6b4c53425e5ab4f397f39c3e0"
ETCD_CLIENT_VERSION = "v3.5.23"
EXPECTED_ENDPOINTS = ("https://127.0.0.1:23791", "https://127.0.0.1:23792")
MAX_ARCHIVE_BYTES = 1 << 30
MAX_EXTRACTED_BYTES = 2 << 30
MAX_ARCHIVE_FILES = 20_000
SHA256 = re.compile(r"^[0-9a-f]{64}$")
GIT_SHA = re.compile(r"^[0-9a-f]{40}$")
REQUIRED_RUNTIME_FILES = (
    "etcd-hbase", "classpath.txt", "runtime-dependencies.json", "container.json",
)
REQUIRED_SCENARIOS = (
    "authenticate", "kv", "txn", "lease-grant-register", "lease-keepalive",
    "watch", "lease-expiry", "lease-revoke", "compact", "graceful-close",
    "authenticate-rejection", "request-timeout", "request-cancellation",
)
REQUIRED_LIFECYCLE_SCENARIOS = (
    "dual-instance", "service-recreation", "graceful-shutdown",
    "container-stop", "credential-cleanup", "cancel-cleanup",
)
FAILURE_STAGES = frozenset({
    "artifact-input", "fixture-initialization", "fixture-paths", "fixture-dependencies",
    "fixture-compile", "secure-hbase-fixture-compile", "published-runtime-classpath",
    "published-runtime-fixture-compile", "hbase-start", "secure-configuration",
    "table-initialization-readiness", "table-initialization-classpath",
    "table-initialization-command-prepare", "table-initialization-command-execution",
    "table-initialization-completion",
    "table-initialization-inventory",
    "table-initialization", "auth-registry", "package-runtime", "image-build",
    "image-runtime", "hbase-shutdown", "report-validation", "cleanup", "workflow-fallback",
})
FAILURE_CLASSES = frozenset({
    "fixture", "verification", "timeout", "subprocess", "command-start", "command-error",
    "command-timeout", "command-exit", "javac-missing-type", "javac-unresolved-symbol",
    "javac-type-mismatch", "javac-signature-mismatch", "javac-toolchain", "javac-classpath",
    "javac-error", "io", "io-permission", "io-not-found", "io-not-directory",
    "io-is-directory", "io-no-space", "io-read-only", "io-descriptor-limit", "io-device",
    "io-pipe", "io-already-exists", "io-busy", "io-invalid-operation", "io-name-too-long",
    "io-cross-device", "io-other", "java-authentication", "java-permission", "java-timeout",
    "java-io", "java-state", "java-class-not-found", "java-no-such-method", "java-no-such-field",
    "java-incompatible-class-change", "java-verify", "java-unsupported-version",
    "java-class-initialization", "java-class-format", "java-bootstrap", "java-native-link",
    "java-linkage", "java-other", "unexpected", "not-run",
})
SAFE_FAILURE_DETAIL = re.compile(
    r"(?:hbase|hadoop|zookeeper|protobuf|google|jackson|etcd-hbase|jvm|apache|"
    r"dependency|j59-3-fixture):"
    r"[A-Za-z_$][A-Za-z0-9_$]{0,63}#[A-Za-z_$][A-Za-z0-9_$]{0,63}\."
    r"[A-Za-z_$][A-Za-z0-9_$]{0,63}"
)
TABLE_GROUP_CREATE_TIMEOUT_DETAIL = (
    "j59-3-fixture:InitializeFixture#await.timeout.tableGroupCreateTable"
)
SAFE_TIMEOUT_FAILURE_DETAILS = frozenset({
    "j59-3-fixture:InitializeFixture#await.timeout.tableIdentityActivation",
    "j59-3-fixture:InitializeFixture#await.timeout.tableGroupInitialization",
    "j59-3-fixture:InitializeFixture#await.timeout.tableGroupTableCreation",
    "j59-3-fixture:InitializeFixture#await.timeout.tableGroupMetadataInitialization",
    TABLE_GROUP_CREATE_TIMEOUT_DETAIL,
    "j59-3-fixture:InitializeFixture#await.timeout.tableGroupGetDescriptor",
    "j59-3-fixture:InitializeFixture#await.timeout.tableGroupGetRegions",
    "j59-3-fixture:InitializeFixture#await.timeout.tableGroupCheckEmpty",
    "j59-3-fixture:InitializeFixture#await.timeout.authControlIdentityActivation",
    "j59-3-fixture:InitializeFixture#await.timeout.authControlInitialization",
    "j59-3-fixture:InitializeFixture#await.timeout.runtimeConnection",
    "j59-3-fixture:InitializeFixture#await.timeout.aclGrant",
    "j59-3-fixture:InitializeFixture#await.timeout.aclVisibility",
})
SAFE_TIMEOUT_CAUSE_CATEGORIES = frozenset({
    "hbase-master-unavailable",
    "hbase-regionserver-unavailable",
    "hbase-regionserver-aborted",
    "hbase-rpc-timeout",
    "hbase-permission-denied",
    "hbase-table-state",
    "zookeeper-unavailable",
    "jvm-resource-exhausted",
    "hbase-io",
    "unknown",
})
SAFE_MAVEN_FAILURE_CATEGORIES = frozenset({
    "maven-central-rate-limited",
    "maven-checksum-mismatch",
    "maven-lock-rejected",
    "maven-model-invalid",
    "maven-plugin-resolution",
    "maven-artifact-not-found",
    "maven-transfer-failure",
    "maven-dependency-resolution",
    "maven-dependency-conflict",
    "maven-build-failure",
    "unknown",
})
SAFE_AUTH_REGISTRY_FAILURE_CATEGORIES = frozenset({
    "auth-registry-conflict",
    "auth-registry-write-outcome-unknown",
    "auth-registry-input-or-backend-unavailable",
    "auth-registry-plan-failed",
    "auth-registry-backend-unavailable",
    "auth-registry-hbase-master-unavailable",
    "auth-registry-hbase-regionserver-unavailable",
    "auth-registry-hbase-regionserver-aborted",
    "auth-registry-hbase-rpc-timeout",
    "auth-registry-hbase-permission-denied",
    "auth-registry-hbase-table-state",
    "auth-registry-zookeeper-unavailable",
    "auth-registry-jvm-resource-exhausted",
    "auth-registry-hbase-io",
    "unknown",
})
SAFE_COMMAND_FAILURE_CATEGORIES = (
    SAFE_MAVEN_FAILURE_CATEGORIES | SAFE_AUTH_REGISTRY_FAILURE_CATEGORIES
)
SAFE_COMMAND_FAILURE_CATEGORIES_BY_STAGE = {
    "fixture-dependencies": SAFE_MAVEN_FAILURE_CATEGORIES,
    "auth-registry": SAFE_AUTH_REGISTRY_FAILURE_CATEGORIES,
}
SAFE_TIMEOUT_HBASE_STATES = frozenset({
    "master-not-reported",
    "no-live-regionservers-dead-entry",
    "no-live-regionservers-no-dead-entry",
    "one-live-regionserver-no-hosted-regions",
    "one-live-regionserver-with-hosted-regions",
    "multiple-live-regionservers",
    "unknown",
})
SAFE_TIMEOUT_EXCEPTION_CLASS = re.compile(
    r"(?:java\.(?:io|lang|net|nio|security|util\.concurrent)|"
    r"javax\.(?:net|security)|org\.apache\.(?:hadoop|hbase|zookeeper))"
    r"(?:\.[A-Za-z_$][A-Za-z0-9_$]*)+"
    r"(?:Exception|Error|Throwable)"
)
MISSING_CLASS_EXCEPTION_TYPES = frozenset({
    "java.lang.NoClassDefFoundError",
    "java.lang.ClassNotFoundException",
})
SAFE_TIMEOUT_MISSING_JAVA_CLASS = re.compile(
    r"(?:java|javax|org\.apache|org\.slf4j|org\.rocksdb|org\.ietf|"
    r"com\.(?:google|fasterxml|github|squareup)|"
    r"io\.(?:etcdhbase|grpc|netty))"
    r"(?:\.[A-Za-z_$][A-Za-z0-9_$]*)+"
)


class E2EError(RuntimeError):
    """Raised when provenance, runtime package, or scenario evidence is incomplete."""


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        while chunk := source.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def verify_archive_digest(archive: Path, expected: str = J591_ARCHIVE_SHA256) -> None:
    if not SHA256.fullmatch(expected) or sha256_file(archive) != expected:
        raise E2EError("downloaded J59.1 archive digest does not match the pinned digest")


def parse_json(path: Path) -> dict[str, object]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as failure:
        raise E2EError(f"required JSON evidence is unreadable: {path.name}") from failure
    if not isinstance(value, dict):
        raise E2EError(f"required JSON evidence is not an object: {path.name}")
    return value


def validate_run(run: dict[str, object], run_id: int, head_sha: str) -> None:
    if run.get("id") != run_id or run.get("head_sha") != head_sha:
        raise E2EError("J59.1 workflow run identity does not match the pinned head")
    if run.get("status") != "completed" or run.get("conclusion") != "success":
        raise E2EError("J59.1 workflow run is not completed successfully")


def validate_artifact_metadata(
    artifact: dict[str, object], *, run_id: int, name: str, digest: str
) -> None:
    if artifact.get("name") != name or artifact.get("expired") is not False:
        raise E2EError("pinned J59.1 artifact is missing, renamed, or expired")
    workflow_run = artifact.get("workflow_run")
    nested_run_id = workflow_run.get("id") if isinstance(workflow_run, dict) else None
    nested_head = workflow_run.get("head_sha") if isinstance(workflow_run, dict) else None
    recorded_run_id = artifact.get("run_id", nested_run_id)
    if recorded_run_id != run_id or artifact.get("digest") != f"sha256:{digest}":
        raise E2EError("pinned J59.1 artifact run or archive digest does not match")
    if nested_head is not None and nested_head != J591_HEAD:
        raise E2EError("pinned J59.1 artifact head does not match the recorded run")
    if not isinstance(artifact.get("id"), int) or artifact["id"] <= 0:
        raise E2EError("pinned J59.1 artifact has no valid artifact ID")


def _api_json(url: str, token: str) -> dict[str, object]:
    request = urllib.request.Request(
        url,
        headers={
            "Accept": "application/vnd.github+json",
            "Authorization": f"Bearer {token}",
            "X-GitHub-Api-Version": "2022-11-28",
        },
    )
    try:
        with _secure_opener().open(request, timeout=30) as response:
            parsed = json.loads(response.read())
    except (OSError, UnicodeDecodeError, urllib.error.URLError, json.JSONDecodeError) as failure:
        raise E2EError("GitHub artifact provenance request failed") from failure
    if not isinstance(parsed, dict):
        raise E2EError("GitHub artifact provenance response is invalid")
    return parsed


def _download_archive(url: str, token: str, destination: Path) -> None:
    request = urllib.request.Request(
        url,
        headers={"Accept": "application/vnd.github+json", "Authorization": f"Bearer {token}"},
    )
    try:
        with _secure_opener().open(request, timeout=60) as response, destination.open("xb") as output:
            if urlsplit(response.geturl()).scheme != "https":
                raise E2EError("artifact archive redirect left HTTPS")
            _copy_bounded_archive(response, output)
    except E2EError:
        destination.unlink(missing_ok=True)
        raise
    except (OSError, urllib.error.URLError) as failure:
        destination.unlink(missing_ok=True)
        raise E2EError("J59.1 artifact archive download failed") from failure


def _copy_bounded_archive(response: BinaryIO, output: BinaryIO) -> None:
    total = 0
    while chunk := response.read(1024 * 1024):
        total += len(chunk)
        if total > MAX_ARCHIVE_BYTES:
            raise E2EError("J59.1 artifact archive exceeds its size limit")
        output.write(chunk)


class _GitHubRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, request, response, code, message, headers, new_url):
        if urlsplit(new_url).scheme != "https":
            raise E2EError("GitHub artifact redirect left HTTPS")
        redirected = super().redirect_request(request, response, code, message, headers, new_url)
        if redirected is None:
            return None
        if urlsplit(request.full_url).hostname != urlsplit(new_url).hostname:
            redirected.remove_header("Authorization")
            redirected.unredirected_hdrs.pop("Authorization", None)
        return redirected


def _secure_opener() -> urllib.request.OpenerDirector:
    return urllib.request.build_opener(_GitHubRedirectHandler())


def _extract_archive(archive: Path, destination: Path) -> None:
    destination.mkdir(parents=True, exist_ok=False)
    extracted = 0
    with zipfile.ZipFile(archive) as bundle:
        members = bundle.infolist()
        if not members or len(members) > MAX_ARCHIVE_FILES:
            raise E2EError("J59.1 archive has an empty or oversized member inventory")
        for member in members:
            relative = PurePosixPath(member.filename)
            mode = member.external_attr >> 16
            if relative.is_absolute() or ".." in relative.parts or mode & 0o170000 == 0o120000:
                raise E2EError("J59.1 archive contains an unsafe member path")
            extracted += member.file_size
            if extracted > MAX_EXTRACTED_BYTES:
                raise E2EError("J59.1 extracted artifact exceeds its size limit")
            target = destination.joinpath(*relative.parts)
            if member.is_dir():
                target.mkdir(parents=True, exist_ok=True)
                continue
            target.parent.mkdir(parents=True, exist_ok=True)
            with bundle.open(member) as source, target.open("xb") as output:
                shutil.copyfileobj(source, output, 1024 * 1024)
            target.chmod(mode & 0o777 if mode else 0o644)


def _locate_artifact_root(extracted: Path) -> Path:
    candidates = [path for path in extracted.rglob("runtime/runtime-dependencies.json")]
    if len(candidates) != 1:
        raise E2EError("J59.1 archive must contain exactly one runtime package")
    return candidates[0].parent.parent


def validate_runtime_package(root: Path) -> dict[str, object]:
    runtime = root / "runtime"
    if runtime.is_symlink() or (runtime / "lib").is_symlink():
        raise E2EError("runtime package directories must not be symbolic links")
    for filename in REQUIRED_RUNTIME_FILES:
        path = runtime / filename
        if not path.is_file() or path.is_symlink():
            raise E2EError(f"runtime package is missing required file: {filename}")
    manifest = parse_json(runtime / "runtime-dependencies.json")
    _validate_runtime_source(root, manifest)
    expected_modules = ["admin", "core", "grpc", "hbase", "protocol", "server", "spi"]
    if manifest.get("project_modules") != expected_modules:
        raise E2EError("runtime package project module inventory is incomplete")
    classpath_order = manifest.get("classpath_order")
    if not isinstance(classpath_order, list) or not classpath_order:
        raise E2EError("runtime package has no recorded classpath inventory")
    inventory: dict[str, str] = {}
    for entry in classpath_order:
        if not isinstance(entry, dict):
            raise E2EError("runtime classpath inventory entry is invalid")
        filename, digest = entry.get("file"), entry.get("sha256")
        if not isinstance(filename, str) or not re.fullmatch(r"[A-Za-z0-9_.+-]+\.jar", filename):
            raise E2EError("runtime classpath contains an invalid file name")
        if not isinstance(digest, str) or not SHA256.fullmatch(digest) or filename in inventory:
            raise E2EError("runtime classpath digest is invalid or duplicated")
        jar = runtime / "lib" / filename
        if jar.is_symlink() or not jar.is_file() or sha256_file(jar) != digest:
            raise E2EError(f"runtime JAR digest mismatch: {filename}")
        inventory[filename] = digest
    expected_modules = (
        "protocol", "spi", "core", "hbase", "grpc", "admin", "server",
    )
    for module in expected_modules:
        if not any(filename.startswith(module + "-") for filename in inventory):
            raise E2EError(f"runtime package is missing the {module} module JAR")
    if any(filename.endswith("-tests.jar") or filename.startswith("testkit-")
           for filename in inventory):
        raise E2EError("runtime package contains test-only JARs")
    classpath = (runtime / "classpath.txt").read_text(encoding="utf-8").strip().split(os.pathsep)
    expected_classpath = ["lib/" + item["file"] for item in classpath_order]
    if any("target/classes" in item for item in classpath):
        raise E2EError("runtime package classpath refers to unpacked classes")
    if classpath != expected_classpath:
        raise E2EError("runtime classpath order differs from the artifact inventory")
    packaged_jars = {path.name for path in (runtime / "lib").iterdir() if path.is_file()}
    if packaged_jars != set(inventory):
        raise E2EError("runtime JAR directory and its recorded inventory differ")
    summary = parse_json(root / "runtime-image" / "summary.json")
    if summary.get("status") != "passed" or summary.get("image_test_passed") is not True:
        raise E2EError("J59.1 did not verify its runtime image")
    if not isinstance(summary.get("image_id"), str) or not re.fullmatch(
        r"sha256:[0-9a-f]{64}", summary["image_id"]
    ):
        raise E2EError("J59.1 runtime image summary has no valid immutable image ID")
    return {
        "package_files": {name: sha256_file(path) for name, path in _runtime_files(runtime)},
        "jars": inventory,
        "j591_image_id": summary["image_id"],
    }


def _validate_runtime_source(root: Path, manifest: dict[str, object]) -> None:
    build = parse_json(root / "reproducible" / "summary.json")
    checkout = build.get("checkout")
    source_tree = build.get("source_tree")
    base = build.get("base")
    parents = build.get("parents")
    checkout_kind = build.get("checkout_kind")
    if (build.get("phase") != "J09-reproducible"
            or build.get("tracked_dirty") is not False
            or build.get("identical_jars") is not True
            or build.get("head") != checkout
            or build.get("pr_head") != J591_HEAD
            or not _is_git_sha(checkout)
            or not _is_git_sha(source_tree)
            or not _is_git_sha(base)
            or not isinstance(parents, list)
            or any(not _is_git_sha(parent) for parent in parents)):
        raise E2EError("J59.1 reproducible build evidence is incomplete or not bound to its pinned head")
    if checkout_kind == "pr-head":
        if checkout != J591_HEAD:
            raise E2EError("J59.1 direct checkout does not match its pinned PR head")
    elif checkout_kind == "pr-merge":
        if parents != [base, J591_HEAD]:
            raise E2EError("J59.1 merge checkout does not contain its pinned base and PR head")
    else:
        raise E2EError("J59.1 artifact was not built from a pinned PR checkout")
    if manifest.get("source_checkout") != checkout or manifest.get("source_tree") != source_tree:
        raise E2EError("runtime package source differs from its reproducible build evidence")


def _is_git_sha(value: object) -> bool:
    return isinstance(value, str) and GIT_SHA.fullmatch(value) is not None


def _runtime_files(runtime: Path):
    for path in sorted(runtime.rglob("*")):
        if path.is_file() and not path.is_symlink():
            yield path.relative_to(runtime).as_posix(), path


def validate_scenario_evidence(
    evidence: dict[str, object], *, endpoints: tuple[str, ...], image_digest: str
) -> None:
    if evidence.get("client_version") != ETCD_CLIENT_VERSION:
        raise E2EError("scenario evidence uses an unexpected etcd Go client version")
    if evidence.get("image_digest") != image_digest or not re.fullmatch(
        r"sha256:[0-9a-f]{64}", image_digest
    ):
        raise E2EError("scenario evidence is not bound to the tested runtime image")
    runs = evidence.get("runs")
    if not isinstance(runs, list) or not runs:
        raise E2EError("scenario evidence has no execution records")
    found: set[tuple[str, str]] = set()
    for run in runs:
        if not isinstance(run, dict) or set(run) != {"target", "endpoint", "scenarios"}:
            raise E2EError("scenario execution record is invalid")
        target, endpoint, scenarios = run.get("target"), run.get("endpoint"), run.get("scenarios")
        if target not in {"package", "image"} or endpoint not in endpoints:
            raise E2EError("scenario execution target or endpoint is invalid")
        if not isinstance(scenarios, list):
            raise E2EError("scenario execution record has no scenario list")
        names: set[str] = set()
        for item in scenarios:
            if not isinstance(item, dict) or set(item) != {"name", "status"}:
                raise E2EError("scenario outcome is invalid")
            name, status = item.get("name"), item.get("status")
            if name not in REQUIRED_SCENARIOS or status != "passed" or name in names:
                raise E2EError("a required scenario failed, skipped, or appeared more than once")
            names.add(name)
        if names != set(REQUIRED_SCENARIOS):
            raise E2EError("scenario record omits one or more required API paths")
        identity = (target, endpoint)
        if identity in found:
            raise E2EError("scenario execution target and endpoint are duplicated")
        found.add(identity)
    required_runs = {(target, endpoint) for target in ("package", "image") for endpoint in endpoints}
    if found != required_runs:
        raise E2EError("scenario evidence is missing a package/image endpoint execution")


def validate_report(
    report: dict[str, object], candidate_sha: str, provenance: dict[str, object]
) -> None:
    if not re.fullmatch(r"[0-9a-f]{40}", candidate_sha):
        raise E2EError("candidate checkout SHA is invalid")
    if set(provenance) != {
        "j591_pr", "j591_head", "workflow_run_id", "artifact_name", "artifact_digest",
        "j592_head", "runtime_root", "runtime_package", "status",
    }:
        raise E2EError("J59.1 provenance contains missing or unapproved fields")
    expected_identity = _expected_report_identity(candidate_sha)
    if provenance.get("status") != "provenance-verified":
        raise E2EError("J59.1 provenance was not produced by the artifact verifier")
    runtime_root = provenance.get("runtime_root")
    if not isinstance(runtime_root, str):
        raise E2EError("J59.1 provenance runtime root is invalid")
    relative_root = PurePosixPath(runtime_root)
    if relative_root.is_absolute() or ".." in relative_root.parts:
        raise E2EError("J59.1 provenance runtime root is unsafe")
    package = provenance.get("runtime_package")
    if not isinstance(package, dict) or set(package) != {"package_files", "jars", "j591_image_id"}:
        raise E2EError("J59.1 package provenance contains missing or unapproved fields")
    _validate_digest_inventory(package.get("package_files"))
    _validate_digest_inventory(package.get("jars"))
    image_id = package.get("j591_image_id")
    if not isinstance(image_id, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", image_id):
        raise E2EError("J59.1 provenance has no valid immutable image ID")
    for field, expected in expected_identity.items():
        if field == "status":
            continue
        if report.get(field) != expected:
            raise E2EError(f"J59.3 report has invalid or stale {field}")
        if field != "candidate_sha" and provenance.get(field) != expected:
            raise E2EError(f"J59.1 provenance does not match the pinned {field}")
    if report.get("status") == "failed":
        _reject_failed_report(report, expected_identity)
    if report.get("status") != "passed":
        raise E2EError("J59.3 report has invalid or stale status")
    allowed_fields = set(expected_identity) | {
        "client_version", "image_digest", "endpoints", "runs", "runtime_package", "lifecycle",
    }
    if set(report) != allowed_fields:
        raise E2EError("J59.3 report has missing or unapproved evidence fields")
    if report.get("runtime_package") != provenance.get("runtime_package"):
        raise E2EError("J59.3 report package inventory differs from the verified artifact")
    image_digest = report.get("image_digest")
    endpoints = report.get("endpoints")
    if not isinstance(image_digest, str) or not isinstance(endpoints, list):
        raise E2EError("J59.3 report is missing image or endpoint identity")
    if len(endpoints) != 2 or any(not isinstance(endpoint, str) or not _loopback_endpoint(endpoint)
                                  for endpoint in endpoints):
        raise E2EError("J59.3 report must cover both runtime instances")
    if set(endpoints) != set(EXPECTED_ENDPOINTS):
        raise E2EError("J59.3 report endpoints do not match the two isolated runtime instances")
    lifecycle = report.get("lifecycle")
    if not isinstance(lifecycle, list):
        raise E2EError("J59.3 report is missing service lifecycle evidence")
    lifecycle_results = {}
    for item in lifecycle:
        if not isinstance(item, dict) or set(item) != {"name", "status"}:
            raise E2EError("J59.3 lifecycle result is invalid")
        name, status = item.get("name"), item.get("status")
        if name not in REQUIRED_LIFECYCLE_SCENARIOS or status != "passed" or name in lifecycle_results:
            raise E2EError("a required lifecycle result failed, skipped, or was duplicated")
        lifecycle_results[name] = status
    if set(lifecycle_results) != set(REQUIRED_LIFECYCLE_SCENARIOS):
        raise E2EError("J59.3 report omits a required service lifecycle check")
    validate_scenario_evidence(
        report, endpoints=tuple(endpoints), image_digest=image_digest,
    )


def failure_report(candidate_sha: str, failure_stage: str, failure_class: str,
                   failure_detail: str | None = None,
                   failure_cause_category: str | None = None,
                   failure_hbase_state: str | None = None,
                   failure_java_exception: str | None = None,
                   failure_missing_java_class: str | None = None,
                   failure_command_category: str | None = None) -> dict[str, object]:
    report = _expected_report_identity(candidate_sha)
    report.update(
        status="failed", failure_stage=failure_stage, failure_class=failure_class,
        failure_detail=failure_detail,
    )
    if failure_class == "java-timeout":
        report["failure_cause_category"] = (
            failure_cause_category
            if isinstance(failure_cause_category, str)
            and failure_cause_category in SAFE_TIMEOUT_CAUSE_CATEGORIES
            else "unknown"
        )
        if failure_detail == TABLE_GROUP_CREATE_TIMEOUT_DETAIL:
            report["failure_hbase_state"] = (
                failure_hbase_state
                if isinstance(failure_hbase_state, str)
                and failure_hbase_state in SAFE_TIMEOUT_HBASE_STATES
                else "unknown"
            )
        if _valid_timeout_exception_class(failure_java_exception):
            report["failure_java_exception"] = failure_java_exception
        if (failure_java_exception in MISSING_CLASS_EXCEPTION_TYPES
                and _valid_timeout_missing_java_class(failure_missing_java_class)):
            report["failure_missing_java_class"] = failure_missing_java_class
    allowed_command_categories = SAFE_COMMAND_FAILURE_CATEGORIES_BY_STAGE.get(failure_stage)
    if failure_class == "command-exit" and allowed_command_categories is not None:
        report["failure_command_category"] = (
            failure_command_category
            if isinstance(failure_command_category, str)
            and failure_command_category in allowed_command_categories
            else "unknown"
        )
    return report


def _valid_failure_detail(failure_class: str, failure_detail: object) -> bool:
    if not isinstance(failure_detail, str):
        return False
    if failure_class == "java-timeout":
        return failure_detail in SAFE_TIMEOUT_FAILURE_DETAILS
    if failure_class != "java-no-such-field":
        return False
    if SAFE_FAILURE_DETAIL.fullmatch(failure_detail) is None:
        return False
    return True


def _valid_failure_hbase_state(value: object) -> bool:
    return isinstance(value, str) and value in SAFE_TIMEOUT_HBASE_STATES


def _valid_timeout_exception_class(value: object) -> bool:
    return (
        isinstance(value, str)
        and len(value) <= 192
        and SAFE_TIMEOUT_EXCEPTION_CLASS.fullmatch(value) is not None
    )


def _valid_timeout_missing_java_class(value: object) -> bool:
    return (
        isinstance(value, str)
        and len(value) <= 192
        and SAFE_TIMEOUT_MISSING_JAVA_CLASS.fullmatch(value) is not None
    )


def _expected_report_identity(candidate_sha: str) -> dict[str, object]:
    return {
        "candidate_sha": candidate_sha,
        "j591_pr": J591_PR,
        "j591_head": J591_HEAD,
        "workflow_run_id": J591_RUN_ID,
        "artifact_name": J591_ARTIFACT,
        "artifact_digest": f"sha256:{J591_ARCHIVE_SHA256}",
        "j592_head": J592_HEAD,
        "status": "passed",
    }


def _reject_failed_report(report: dict[str, object], expected_identity: dict[str, object]) -> None:
    allowed_fields = set(expected_identity) | {"failure_stage", "failure_class", "failure_detail"}
    failure_class = report.get("failure_class")
    if failure_class == "java-timeout":
        allowed_fields.add("failure_cause_category")
    failure_stage = report.get("failure_stage")
    if (isinstance(failure_stage, str)
            and failure_stage in SAFE_COMMAND_FAILURE_CATEGORIES_BY_STAGE
            and failure_class == "command-exit"):
        allowed_fields.add("failure_command_category")
    if "failure_java_exception" in report and failure_class == "java-timeout":
        allowed_fields.add("failure_java_exception")
    if "failure_missing_java_class" in report and failure_class == "java-timeout":
        allowed_fields.add("failure_missing_java_class")
    if report.get("failure_detail") == TABLE_GROUP_CREATE_TIMEOUT_DETAIL:
        allowed_fields.add("failure_hbase_state")
    if set(report) != allowed_fields:
        raise E2EError("J59.3 failure report has missing or unapproved fields")
    failure_detail = report.get("failure_detail")
    cause_category = report.get("failure_cause_category")
    hbase_state = report.get("failure_hbase_state")
    command_category = report.get("failure_command_category")
    valid_detail = failure_detail is None or (
        isinstance(failure_class, str)
        and _valid_failure_detail(failure_class, failure_detail)
    )
    valid_cause_category = failure_class != "java-timeout" or (
        isinstance(cause_category, str) and cause_category in SAFE_TIMEOUT_CAUSE_CATEGORIES
    )
    valid_hbase_state = failure_detail != TABLE_GROUP_CREATE_TIMEOUT_DETAIL or (
        isinstance(hbase_state, str) and hbase_state in SAFE_TIMEOUT_HBASE_STATES
    )
    valid_java_exception = "failure_java_exception" not in report or (
        failure_class == "java-timeout"
        and _valid_timeout_exception_class(report.get("failure_java_exception"))
    )
    valid_missing_java_class = "failure_missing_java_class" not in report or (
        failure_class == "java-timeout"
        and report.get("failure_java_exception") in MISSING_CLASS_EXCEPTION_TYPES
        and _valid_timeout_missing_java_class(report.get("failure_missing_java_class"))
    )
    allowed_command_categories = (
        SAFE_COMMAND_FAILURE_CATEGORIES_BY_STAGE.get(failure_stage)
        if isinstance(failure_stage, str) else None
    )
    valid_command_category = (
        failure_class != "command-exit"
        or allowed_command_categories is None
        or (
            isinstance(command_category, str)
            and command_category in allowed_command_categories
        )
    )
    if (not isinstance(failure_stage, str) or failure_stage not in FAILURE_STAGES
            or not isinstance(failure_class, str) or failure_class not in FAILURE_CLASSES
            or not valid_detail or not valid_cause_category or not valid_hbase_state
            or not valid_java_exception or not valid_missing_java_class
            or not valid_command_category):
        raise E2EError("J59.3 failure diagnostics contain unapproved values")
    detail_suffix = f" [{failure_detail}]" if failure_detail is not None else ""
    cause_suffix = f" [cause={cause_category}]" if cause_category is not None else ""
    hbase_state_suffix = f" [hbase-state={hbase_state}]" if hbase_state is not None else ""
    java_exception = report.get("failure_java_exception")
    exception_suffix = f" [exception={java_exception}]" if java_exception is not None else ""
    missing_class = report.get("failure_missing_java_class")
    missing_class_suffix = f" [missing-class={missing_class}]" if missing_class is not None else ""
    command_category_suffix = (f" [command-category={command_category}]"
                               if command_category is not None else "")
    raise E2EError(
        f"J59.3 runtime verification failed at {failure_stage} ({failure_class})"
        f"{detail_suffix}{cause_suffix}{hbase_state_suffix}"
        f"{exception_suffix}{missing_class_suffix}{command_category_suffix}"
    )


def _validate_digest_inventory(value: object) -> None:
    if not isinstance(value, dict) or not value:
        raise E2EError("J59.1 package digest inventory is empty or invalid")
    for name, digest in value.items():
        if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9_./+-]+", name):
            raise E2EError("J59.1 package inventory contains an invalid file name")
        relative = PurePosixPath(name)
        if relative.is_absolute() or ".." in relative.parts:
            raise E2EError("J59.1 package inventory contains an unsafe file name")
        if not isinstance(digest, str) or not SHA256.fullmatch(digest):
            raise E2EError("J59.1 package inventory contains an invalid file digest")


def _loopback_endpoint(endpoint: str) -> bool:
    try:
        parsed = urlsplit(endpoint)
        address = ipaddress.ip_address(parsed.hostname or "")
        return (
            parsed.scheme == "https"
            and parsed.username is None
            and parsed.password is None
            and parsed.path in {"", "/"}
            and not parsed.query
            and not parsed.fragment
            and address.is_loopback
            and parsed.port is not None
        )
    except ValueError:
        return False


def run_client(
    endpoint: str, ca_file: Path, credential_file: Path, run_id: str, result_file: Path,
    *, root: Path,
) -> int:
    try:
        if not _loopback_endpoint(endpoint) or not run_id:
            raise E2EError("runtime endpoint or run identity is invalid")
        if ca_file.is_symlink() or not ca_file.is_file():
            raise E2EError("trusted CA file is missing or unsafe")
        if credential_file.is_symlink() or not credential_file.is_file():
            raise E2EError("temporary runtime credential file is missing or unsafe")
        if credential_file.stat().st_mode & 0o077:
            raise E2EError("temporary runtime credential file permissions are too broad")
        with tempfile.TemporaryDirectory(prefix="j59-3-client-") as temporary:
            module = Path(temporary)
            shutil.copyfile(root / "testkit/go/go.mod", module / "go.mod")
            shutil.copyfile(root / "testkit/go/go.sum", module / "go.sum")
            shutil.copyfile(root / "scripts/verify/j59-3-e2e/client.go", module / "main.go")
            locked_module = subprocess.run(
                [str(root / "scripts/dev/go-m0.sh"), "-C", str(module), "list", "-m", "-json",
                 "go.etcd.io/etcd/client/v3"], cwd=root, stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False, timeout=300,
            )
            try:
                module_record = json.loads(locked_module.stdout)
            except json.JSONDecodeError as failure:
                raise E2EError("pinned etcd Go client module could not be resolved") from failure
            if locked_module.returncode != 0 or module_record.get("Version") != ETCD_CLIENT_VERSION:
                raise E2EError("Go client module version differs from the project lock")
            binary = module / "j59-e2e-client"
            build = subprocess.run(
                [str(root / "scripts/dev/go-m0.sh"), "-C", str(module), "build",
                 "-trimpath", "-o", str(binary), "./main.go"],
                cwd=root, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                check=False, timeout=600,
            )
            if build.returncode != 0:
                raise E2EError("pinned Go etcd client build failed")
            environment = dict(os.environ)
            environment.update({
                "J59_E2E_ENDPOINT": endpoint,
                "J59_E2E_CA_FILE": str(ca_file.resolve(strict=True)),
                "J59_E2E_CREDENTIAL_FILE": str(credential_file.resolve(strict=True)),
                "J59_E2E_RUN_ID": run_id,
                "J59_E2E_RESULT": str(result_file.resolve(strict=False)),
            })
            for name in ("J59_E2E_USERNAME", "J59_E2E_PASSWORD"):
                environment.pop(name, None)
            completed = subprocess.run(
                [str(binary)], cwd=root, env=environment, stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False, timeout=480,
            )
            if completed.returncode != 0:
                raise E2EError("one or more pinned Go client scenarios failed")
            return completed.returncode
    except (OSError, subprocess.SubprocessError) as failure:
        raise E2EError("pinned Go client execution could not be completed") from failure
    finally:
        if credential_file.is_file() and not credential_file.is_symlink():
            credential_file.unlink(missing_ok=True)


def fetch_artifact(repository: str, output: Path, token: str) -> dict[str, object]:
    if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repository) or not token:
        raise E2EError("repository or read-only GitHub token is invalid")
    api = f"https://api.github.com/repos/{repository}/actions"
    run = _api_json(f"{api}/runs/{J591_RUN_ID}", token)
    validate_run(run, J591_RUN_ID, J591_HEAD)
    response = _api_json(f"{api}/runs/{J591_RUN_ID}/artifacts", token)
    artifacts = response.get("artifacts")
    matches = [item for item in artifacts if isinstance(item, dict) and item.get("name") == J591_ARTIFACT] \
        if isinstance(artifacts, list) else []
    if len(matches) != 1:
        raise E2EError("GitHub did not return the unique pinned J59.1 artifact")
    artifact = matches[0]
    validate_artifact_metadata(
        artifact, run_id=J591_RUN_ID, name=J591_ARTIFACT, digest=J591_ARCHIVE_SHA256
    )
    archive_url = artifact.get("archive_download_url")
    if not isinstance(archive_url, str) or not archive_url.startswith("https://api.github.com/"):
        raise E2EError("GitHub returned an unexpected artifact download URL")

    output.mkdir(parents=True, exist_ok=False)
    archive = output / "j59-1-artifact.zip"
    _download_archive(archive_url, token, archive)
    verify_archive_digest(archive)
    actual_digest = sha256_file(archive)
    extracted = output / "artifact"
    _extract_archive(archive, extracted)
    root = _locate_artifact_root(extracted)
    package = validate_runtime_package(root)
    record = {
        "j591_pr": J591_PR,
        "j591_head": J591_HEAD,
        "workflow_run_id": J591_RUN_ID,
        "artifact_name": J591_ARTIFACT,
        "artifact_digest": f"sha256:{actual_digest}",
        "j592_head": J592_HEAD,
        "runtime_root": root.relative_to(output).as_posix(),
        "runtime_package": package,
        "status": "provenance-verified",
    }
    (output / "provenance.json").write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
    archive.unlink()
    return record


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["fetch", "validate-report", "run-client"])
    parser.add_argument("--repository", default=os.environ.get("GITHUB_REPOSITORY"))
    parser.add_argument("--output", type=Path)
    parser.add_argument("--report", type=Path)
    parser.add_argument("--provenance", type=Path)
    parser.add_argument("--candidate-sha", default=os.environ.get("GITHUB_SHA"))
    parser.add_argument("--endpoint", default=os.environ.get("J59_E2E_ENDPOINT"))
    parser.add_argument("--ca-file", type=Path, default=os.environ.get("J59_E2E_CA_FILE"))
    parser.add_argument("--credential-file", type=Path,
                        default=os.environ.get("J59_E2E_CREDENTIAL_FILE"))
    parser.add_argument("--run-id", default=os.environ.get("GITHUB_RUN_ID", "local"))
    parser.add_argument("--result", type=Path)
    args = parser.parse_args(argv)
    try:
        if args.command == "fetch":
            if args.output is None:
                raise E2EError("artifact output directory is required")
            record = fetch_artifact(
                args.repository or "", args.output, os.environ.get("GH_TOKEN", "")
            )
            print(json.dumps({key: record[key] for key in (
                "j591_head", "workflow_run_id", "artifact_name", "artifact_digest", "status"
            )}))
            return 0
        if args.command == "validate-report":
            if args.report is None or args.provenance is None:
                raise E2EError("report and verified provenance paths are required")
            validate_report(parse_json(args.report), args.candidate_sha or "",
                            parse_json(args.provenance))
            print(json.dumps({"status": "passed", "report": args.report.name}))
            return 0
        if args.endpoint is None or args.ca_file is None or args.credential_file is None:
            raise E2EError("endpoint, trusted CA, and temporary credential inputs are required")
        result_file = args.result
        if result_file is None and args.output is not None:
            result_file = args.output / "scenario-result.json"
        if result_file is None:
            raise E2EError("scenario result path is required")
        run_client(args.endpoint, args.ca_file, args.credential_file, args.run_id,
                   result_file, root=Path(__file__).resolve().parents[2])
        print(json.dumps({"status": "passed", "result": result_file.name}))
        return 0
    except (E2EError, OSError, zipfile.BadZipFile) as failure:
        print(f"J59.3 artifact verification failed: {failure}", file=sys.stderr)
        return 2
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
