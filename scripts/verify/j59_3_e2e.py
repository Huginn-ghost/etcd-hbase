#!/usr/bin/env python3
"""Download, bind, and validate the exact J59.1 runtime artifact consumed by J59.3."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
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
from urllib.parse import quote, urlsplit


J591_PR = 93
J591_WORKFLOW_PATH = ".github/workflows/j59-1-public-build.yml"
J591_CHECK_NAME = "J59.1a Public Runtime Package and Image"
J592_PR = 107
SOURCE_DESCRIPTOR_SCHEMA = "etcd-hbase/j59.3-source/v1"
ETCD_CLIENT_VERSION = "v3.5.23"
EXPECTED_ENDPOINTS = ("https://127.0.0.1:23791", "https://127.0.0.1:23792")
MAX_ARCHIVE_BYTES = 1 << 30
MAX_EXTRACTED_BYTES = 2 << 30
MAX_ARCHIVE_FILES = 20_000
SOURCE_DESCRIPTOR_FIELDS = frozenset({
    "schema", "repository",
    "j591_pr", "j591_head", "j591_base", "j591_tree",
    "j592_pr", "j592_head", "j592_base", "j592_tree",
    "j59_build_head", "j59_build_tree", "candidate_head",
    "workflow_path", "check_name", "run_event",
    "run_id", "run_attempt", "check_run_id", "job_id", "artifact_id",
    "artifact_name", "artifact_digest",
})
SOURCE_FAILURE_SCHEMA = "etcd-hbase/j59.3-source-failure/v1"
SOURCE_FAILURE_FIELDS = frozenset({
    "schema", "candidate_head", "status", "failure_class",
})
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
CLIENT_SCENARIO_FAILURE_DETAILS = frozenset(
    f"j59-3-fixture:client.scenario.{scenario}" for scenario in REQUIRED_SCENARIOS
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
    "image-runtime", "image-start-1-launch", "image-start-1-readiness",
    "image-start-2-launch", "image-start-2-readiness", "image-client-initial",
    "image-stop-first", "image-recreate", "image-client-rebuild",
    "image-shutdown-first", "image-shutdown-second",
    "hbase-shutdown", "report-validation", "cleanup", "workflow-fallback",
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
CLEANUP_FAILURE_DETAILS = frozenset({
    "j59-3-fixture:package.startup",
    "j59-3-fixture:package.tls-exited",
    "j59-3-fixture:package.tls-timeout",
    "j59-3-fixture:package.readiness-exited",
    "j59-3-fixture:package.readiness-timeout",
    "j59-3-fixture:image.tls-exited",
    "j59-3-fixture:image.tls-timeout",
    "j59-3-fixture:image.readiness-exited",
    "j59-3-fixture:image.readiness-timeout",
    "j59-3-fixture:cleanup.services",
    "j59-3-fixture:cleanup.hbase",
    "j59-3-fixture:cleanup.image",
    "j59-3-fixture:cleanup.secret-link",
    "j59-3-fixture:cleanup.secret-ownership",
})
PACKAGE_FAILURE_DETAILS = frozenset({
    "j59-3-fixture:package.startup",
    "j59-3-fixture:package.tls-exited",
    "j59-3-fixture:package.readiness-exited",
    "j59-3-fixture:image.tls-exited",
    "j59-3-fixture:image.readiness-exited",
})
SAFE_PACKAGE_FAILURE_CATEGORIES = frozenset({
    "package.authentication",
    "package.backend-unavailable",
    "package.bind-failed",
    "package.config-invalid",
    "package.io",
    "package.input-missing",
    "package.linkage",
    "package.missing-class",
    "package.native-link",
    "package.permission",
    "package.resource-exhausted",
    "package.runtime",
    "package.timeout",
    "package.tls",
    "package.unknown",
})
SAFE_PACKAGE_CLASS = re.compile(
    r"(?:java|javax|jdk|sun|com|org|io)"
    r"(?:\.[A-Za-z_$][A-Za-z0-9_$]*)+"
)
SAFE_PACKAGE_EXCEPTION = re.compile(
    r"(?:java|javax|jdk|sun|com|org|io)"
    r"(?:\.[A-Za-z_$][A-Za-z0-9_$]*)+"
    r"(?:Exception|Error)"
)
SAFE_PACKAGE_LINKAGE_MEMBER = re.compile(
    r"(?:java|javax|jdk|sun|com|org|io)"
    r"(?:\.[A-Za-z_$][A-Za-z0-9_$]*)+"
    r"#[A-Za-z_$][A-Za-z0-9_$]*"
)
SAFE_PACKAGE_RESOURCES = frozenset({
    "client-credential",
    "credential-key",
    "hbase-site",
    "keytab",
    "krb5-config",
    "secret-root",
    "server-config",
    "tls-certificate",
    "tls-private-key",
    "unknown",
})
SAFE_PACKAGE_HBASE_ACTIONS = frozenset({
    "READ", "WRITE", "EXEC", "CREATE", "ADMIN",
})
SAFE_PACKAGE_HBASE_TABLES = frozenset({
    "auth-control", "history", "member-directory", "system", "other",
})
SAFE_PACKAGE_IO_CATEGORIES = frozenset({
    "channel-closed", "connection-refused", "connection-reset", "dns",
    "eof", "hbase-initialization", "unknown",
})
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
REPORT_IDENTITY_FIELDS = frozenset({
    "candidate_sha", "candidate_tree_sha", "j591_repository", "j591_pr", "j591_head",
    "j591_base", "j592_pr", "j592_head", "j592_base", "workflow_run_id",
    "workflow_run_attempt", "workflow_run_event", "workflow_run_head_sha",
    "workflow_run_tree_sha", "workflow_run_base_sha", "artifact_id",
    "artifact_name", "artifact_digest",
})
PROVENANCE_FIELDS = REPORT_IDENTITY_FIELDS | {
    "runtime_root", "runtime_package", "status",
}


class E2EError(RuntimeError):
    """Raised when provenance, runtime package, or scenario evidence is incomplete."""


@dataclass(frozen=True)
class PullRequestSource:
    number: int
    head_sha: str
    head_ref: str
    head_repository: str | None
    base_sha: str


@dataclass(frozen=True)
class ExpectedSource:
    repository: str
    j591: PullRequestSource
    j591_tree: str
    j592: PullRequestSource
    j592_tree: str
    j59_build_head: str
    j59_build_tree: str
    candidate_head: str
    workflow_path: str
    check_name: str
    run_id: int
    run_attempt: int
    run_event: str
    check_run_id: int
    job_id: int
    artifact_id: int
    artifact_name: str
    artifact_digest: str


@dataclass(frozen=True)
class TrustedSource:
    repository: str
    j591: PullRequestSource
    j592: PullRequestSource


@dataclass(frozen=True)
class VerifiedArtifact:
    source: TrustedSource
    run_id: int
    run_attempt: int
    run_event: str
    run_head_sha: str
    run_tree_sha: str
    run_base_sha: str
    artifact_id: int
    artifact_name: str
    artifact_digest: str
    archive_url: str

    def report_identity(self, candidate_sha: str, candidate_tree_sha: str) -> dict[str, object]:
        return {
            "candidate_sha": candidate_sha,
            "candidate_tree_sha": candidate_tree_sha,
            "j591_repository": self.source.repository,
            "j591_pr": self.source.j591.number,
            "j591_head": self.source.j591.head_sha,
            "j591_base": self.source.j591.base_sha,
            "j592_pr": self.source.j592.number,
            "j592_head": self.source.j592.head_sha,
            "j592_base": self.source.j592.base_sha,
            "workflow_run_id": self.run_id,
            "workflow_run_attempt": self.run_attempt,
            "workflow_run_event": self.run_event,
            "workflow_run_head_sha": self.run_head_sha,
            "workflow_run_tree_sha": self.run_tree_sha,
            "workflow_run_base_sha": self.run_base_sha,
            "artifact_id": self.artifact_id,
            "artifact_name": self.artifact_name,
            "artifact_digest": self.artifact_digest,
        }


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        while chunk := source.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def verify_archive_digest(archive: Path, expected: str) -> None:
    if not SHA256.fullmatch(expected) or sha256_file(archive) != expected:
        raise E2EError("downloaded J59.1 archive digest does not match GitHub metadata")


def parse_json(path: Path) -> dict[str, object]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as failure:
        raise E2EError(f"required JSON evidence is unreadable: {path.name}") from failure
    if not isinstance(value, dict):
        raise E2EError(f"required JSON evidence is not an object: {path.name}")
    return value


def _positive_integer(value: object, label: str) -> int:
    if type(value) is not int or value <= 0:
        raise E2EError(f"J59.3 source descriptor has invalid {label}")
    return value


def _sha(value: object, label: str) -> str:
    if not _is_git_sha(value):
        raise E2EError(f"J59.3 source descriptor has invalid {label}")
    return value


def parse_source_descriptor(path: Path, candidate_sha: str) -> ExpectedSource:
    value = parse_json(path)
    if set(value) != SOURCE_DESCRIPTOR_FIELDS:
        _validate_source_descriptor_response(value)
        raise E2EError("J59.3 source descriptor has missing or unapproved fields")
    if value.get("schema") != SOURCE_DESCRIPTOR_SCHEMA:
        raise E2EError("J59.3 source descriptor schema is unsupported")
    repository = value.get("repository")
    if not isinstance(repository, str) or not re.fullmatch(
        r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repository,
    ):
        raise E2EError("J59.3 source descriptor repository is invalid")
    j591_pr = _positive_integer(value.get("j591_pr"), "j591_pr")
    j591_head = _sha(value.get("j591_head"), "j591_head")
    j591_base = _sha(value.get("j591_base"), "j591_base")
    j591_tree = _sha(value.get("j591_tree"), "j591_tree")
    j592_pr = _positive_integer(value.get("j592_pr"), "j592_pr")
    j592_head = _sha(value.get("j592_head"), "j592_head")
    j592_base = _sha(value.get("j592_base"), "j592_base")
    j592_tree = _sha(value.get("j592_tree"), "j592_tree")
    j59_build_head = _sha(value.get("j59_build_head"), "j59_build_head")
    j59_build_tree = _sha(value.get("j59_build_tree"), "j59_build_tree")
    if j59_build_head == j591_head:
        raise E2EError("J59 build head does not advance the merged J59.1 source")
    candidate_head = _sha(value.get("candidate_head"), "candidate_head")
    if not _is_git_sha(candidate_sha):
        raise E2EError("candidate checkout SHA is invalid")
    if candidate_head != candidate_sha:
        raise E2EError("J59.3 source descriptor does not name its generated checkout")
    workflow_path = value.get("workflow_path")
    check_name = value.get("check_name")
    if workflow_path != J591_WORKFLOW_PATH or check_name != J591_CHECK_NAME:
        raise E2EError("J59.3 source descriptor does not name the approved J59.1 build")
    run_id = _positive_integer(value.get("run_id"), "run_id")
    run_attempt = _positive_integer(value.get("run_attempt"), "run_attempt")
    run_event = value.get("run_event")
    if run_event not in {"pull_request", "push"}:
        raise E2EError("J59.3 source descriptor run event is invalid")
    check_run_id = _positive_integer(value.get("check_run_id"), "check_run_id")
    job_id = _positive_integer(value.get("job_id"), "job_id")
    artifact_id = _positive_integer(value.get("artifact_id"), "artifact_id")
    artifact_name = value.get("artifact_name")
    expected_name = f"j59-1-public-build-{run_id}-{run_attempt}"
    if artifact_name != expected_name:
        raise E2EError("J59.3 source descriptor artifact name does not match its run")
    digest = value.get("artifact_digest")
    if not isinstance(digest, str) or not SHA256.fullmatch(digest):
        raise E2EError("J59.3 source descriptor artifact digest is invalid")
    return ExpectedSource(
        repository=repository,
        j591=PullRequestSource(j591_pr, j591_head, "", None, j591_base),
        j591_tree=j591_tree,
        j592=PullRequestSource(j592_pr, j592_head, "", None, j592_base),
        j592_tree=j592_tree,
        j59_build_head=j59_build_head,
        j59_build_tree=j59_build_tree,
        candidate_head=candidate_head,
        workflow_path=workflow_path,
        check_name=check_name,
        run_id=run_id,
        run_attempt=run_attempt,
        run_event=run_event,
        check_run_id=check_run_id,
        job_id=job_id,
        artifact_id=artifact_id,
        artifact_name=artifact_name,
        artifact_digest=digest,
    )


def _source_descriptor_value(expected: ExpectedSource) -> dict[str, object]:
    return {
        "schema": SOURCE_DESCRIPTOR_SCHEMA,
        "repository": expected.repository,
        "j591_pr": expected.j591.number,
        "j591_head": expected.j591.head_sha,
        "j591_base": expected.j591.base_sha,
        "j591_tree": expected.j591_tree,
        "j592_pr": expected.j592.number,
        "j592_head": expected.j592.head_sha,
        "j592_base": expected.j592.base_sha,
        "j592_tree": expected.j592_tree,
        "j59_build_head": expected.j59_build_head,
        "j59_build_tree": expected.j59_build_tree,
        "candidate_head": expected.candidate_head,
        "workflow_path": expected.workflow_path,
        "check_name": expected.check_name,
        "run_id": expected.run_id,
        "run_attempt": expected.run_attempt,
        "run_event": expected.run_event,
        "check_run_id": expected.check_run_id,
        "job_id": expected.job_id,
        "artifact_id": expected.artifact_id,
        "artifact_name": expected.artifact_name,
        "artifact_digest": expected.artifact_digest,
    }


def _write_source_failure(path: Path, candidate_sha: str, failure: Exception) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    value = {
        "schema": SOURCE_FAILURE_SCHEMA,
        "candidate_head": candidate_sha if _is_git_sha(candidate_sha) else "",
        "status": "failed",
        "failure_class": _source_failure_class(failure),
    }
    path.write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")


def _source_failure_class(failure: Exception) -> str:
    if isinstance(failure, OSError):
        return "source-io"
    if isinstance(failure, urllib.error.URLError):
        return "source-network"
    return "source-verification"


def _validate_source_descriptor_response(value: dict[str, object]) -> None:
    if set(value) == SOURCE_FAILURE_FIELDS:
        if (
            value.get("schema") != SOURCE_FAILURE_SCHEMA
            or value.get("status") != "failed"
            or value.get("failure_class") not in {
                "source-io", "source-network", "source-verification",
            }
        ):
            raise E2EError("J59.3 source failure descriptor is invalid")
        raise E2EError("J59.3 expected source is unavailable")
    raise E2EError("J59.3 source descriptor is invalid")


def validate_run(
    run: dict[str, object], *, run_id: int, attempt: int,
    source: PullRequestSource, build_head: str,
) -> str:
    if (type(run.get("id")) is not int or run.get("id") != run_id
            or run.get("head_sha") != build_head):
        raise E2EError("J59.1 workflow run identity does not match the verified build head")
    if (run.get("path") != J591_WORKFLOW_PATH
            or run.get("event") not in {"pull_request", "push"}
            or type(run.get("run_attempt")) is not int
            or run.get("run_attempt") != attempt or run.get("status") != "completed"
            or run.get("conclusion") != "success"):
        raise E2EError("J59.1 workflow run is not the successful public-build check")
    build_head = run.get("head_sha")
    if run.get("event") == "push":
        if run.get("head_branch") != "main":
            raise E2EError("J59.1 main workflow run is not bound to main")
        return run.get("head_sha")
    pull_requests = run.get("pull_requests")
    matching_prs = [
        item for item in pull_requests if isinstance(item, dict)
        and type(item.get("number")) is int
        and item.get("number") == source.number
        and isinstance(item.get("head"), dict)
        and item["head"].get("sha") == build_head
        and isinstance(item.get("base"), dict)
    ] if isinstance(pull_requests, list) else []
    if len(matching_prs) != 1:
        raise E2EError("J59.1 workflow run is not bound to the expected pull request")
    base_sha = matching_prs[0]["base"].get("sha")
    if not _is_git_sha(base_sha):
        raise E2EError("J59.1 workflow run has no valid PR base identity")
    if base_sha != source.base_sha:
        raise E2EError("J59.1 workflow run is based on a stale PR base")
    return build_head


def validate_artifact_metadata(
    artifact: dict[str, object], *, run_id: int, head_sha: str, name: str,
) -> tuple[int, str]:
    if artifact.get("name") != name or artifact.get("expired") is not False:
        raise E2EError("current J59.1 artifact is missing, renamed, or expired")
    workflow_run = artifact.get("workflow_run")
    nested_run_id = workflow_run.get("id") if isinstance(workflow_run, dict) else None
    nested_head = workflow_run.get("head_sha") if isinstance(workflow_run, dict) else None
    recorded_run_id = artifact.get("run_id", nested_run_id)
    if (type(recorded_run_id) is not int or recorded_run_id != run_id
            or type(nested_run_id) is not int or nested_run_id != run_id
            or nested_head != head_sha):
        raise E2EError("J59.1 artifact is not bound to the verified workflow run and head")
    artifact_id = artifact.get("id")
    digest_value = artifact.get("digest")
    digest_match = (
        re.fullmatch(r"sha256:([0-9a-f]{64})", digest_value)
        if isinstance(digest_value, str) else None
    )
    if type(artifact_id) is not int or artifact_id <= 0 or digest_match is None:
        raise E2EError("J59.1 artifact ID or archive digest is invalid")
    return artifact_id, digest_match.group(1)


def _api_value(url: str, token: str | None) -> object:
    """Request public metadata anonymously unless the caller needs Actions access."""
    headers = {
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
    }
    if token:
        headers["Authorization"] = f"Bearer {token}"
    request = urllib.request.Request(
        url,
        headers=headers,
    )
    try:
        with _secure_opener().open(request, timeout=30) as response:
            return json.loads(response.read())
    except (OSError, UnicodeDecodeError, urllib.error.URLError, json.JSONDecodeError) as failure:
        raise E2EError("GitHub artifact provenance request failed") from failure


def _api_json(url: str, token: str | None) -> dict[str, object]:
    parsed = _api_value(url, token)
    if not isinstance(parsed, dict):
        raise E2EError("GitHub artifact provenance response is invalid")
    return parsed


def _api_array(url: str, token: str | None) -> list[object]:
    parsed = _api_value(url, token)
    if not isinstance(parsed, list):
        raise E2EError("GitHub artifact provenance response is invalid")
    return parsed


def _github_commit_tree(repository: str, revision: str) -> str:
    value = _api_json(
        f"https://api.github.com/repos/{repository}/git/commits/{revision}", None,
    )
    tree = value.get("tree")
    tree_sha = tree.get("sha") if isinstance(tree, dict) else None
    if not _is_git_sha(tree_sha):
        raise E2EError("GitHub commit tree identity is invalid")
    return tree_sha


def _resolve_pull_request(repository: str, number: int) -> PullRequestSource:
    api = f"https://api.github.com/repos/{repository}"
    pull_request = _api_json(f"{api}/pulls/{number}", None)
    head = pull_request.get("head")
    base = pull_request.get("base")
    base_repository = base.get("repo") if isinstance(base, dict) else None
    head_repository = head.get("repo") if isinstance(head, dict) else None
    head_sha = head.get("sha") if isinstance(head, dict) else None
    head_ref = head.get("ref") if isinstance(head, dict) else None
    base_sha = base.get("sha") if isinstance(base, dict) else None
    if (type(pull_request.get("number")) is not int
            or pull_request.get("number") != number
            or not isinstance(head, dict)
            or not isinstance(base, dict)
            or pull_request.get("state") not in {"open", "closed"}
            or (pull_request.get("state") == "closed" and not pull_request.get("merged_at"))
            or base.get("ref") != "main"
            or not isinstance(base_repository, dict)
            or str(base_repository.get("full_name", "")).casefold() != repository.casefold()
            or not _is_git_sha(head_sha)
            or not _is_git_sha(base_sha)
            or not isinstance(head_ref, str)
            or not head_ref):
        raise E2EError(f"J59.{1 if number == J591_PR else 2} pull request source is invalid")
    head_repository_name = (
        head_repository.get("full_name") if isinstance(head_repository, dict) else None
    )
    if head_repository_name is not None and not isinstance(head_repository_name, str):
        raise E2EError("pull request head repository identity is invalid")
    return PullRequestSource(
        number=number,
        head_sha=head_sha,
        head_ref=head_ref,
        head_repository=head_repository_name,
        base_sha=base_sha,
    )


def _resolve_merged_pull_request(repository: str, number: int) -> PullRequestSource:
    api = f"https://api.github.com/repos/{repository}"
    pull_request = _api_json(f"{api}/pulls/{number}", None)
    base = pull_request.get("base")
    base_repository = base.get("repo") if isinstance(base, dict) else None
    merge_commit = pull_request.get("merge_commit_sha")
    base_sha = base.get("sha") if isinstance(base, dict) else None
    if (
        type(pull_request.get("number")) is not int
        or pull_request.get("number") != number
        or pull_request.get("state") != "closed"
        or pull_request.get("merged") is not True
        or not isinstance(base, dict)
        or base.get("ref") != "main"
        or not isinstance(base_repository, dict)
        or str(base_repository.get("full_name", "")).casefold() != repository.casefold()
        or not _is_git_sha(merge_commit)
        or not _is_git_sha(base_sha)
    ):
        raise E2EError(f"J59.{1 if number == J591_PR else 2} merged source is invalid")
    return PullRequestSource(
        number=number, head_sha=merge_commit, head_ref="", head_repository=None,
        base_sha=base_sha,
    )


def _git_output(arguments: list[str], repository_root: Path) -> str:
    try:
        completed = subprocess.run(
            ["git", *arguments], cwd=repository_root, stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, check=False, timeout=30,
        )
    except (OSError, subprocess.SubprocessError) as failure:
        raise E2EError("candidate Git tree could not be verified") from failure
    if completed.returncode != 0:
        raise E2EError("candidate Git tree could not be verified")
    return completed.stdout.decode("ascii", errors="strict").strip()


def candidate_tree_sha(
    candidate_sha: str, repository_root: Path, *, repository: str | None = None,
) -> str:
    if not _is_git_sha(candidate_sha):
        raise E2EError("candidate checkout SHA is invalid")
    checkout_sha = _git_output(["rev-parse", "HEAD"], repository_root)
    if not _is_git_sha(checkout_sha):
        raise E2EError("candidate checkout SHA is invalid")
    if checkout_sha != candidate_sha:
        if repository is None:
            raise E2EError("candidate SHA does not match the checked out candidate")
        _require_merge_parent(repository, checkout_sha, candidate_sha)
    tree_sha = _git_output(["rev-parse", "--verify", f"{checkout_sha}^{{tree}}"], repository_root)
    if not _is_git_sha(tree_sha):
        raise E2EError("candidate Git tree identity is invalid")
    return tree_sha


def _require_merge_parent(repository: str, checkout_sha: str, candidate_sha: str) -> None:
    commit = _api_json(
        f"https://api.github.com/repos/{repository}/commits/{checkout_sha}", None,
    )
    parents = commit.get("parents") if isinstance(commit, dict) else None
    parent_shas = [
        item.get("sha") for item in parents if isinstance(item, dict)
    ] if isinstance(parents, list) else []
    if len(parent_shas) != 2 or candidate_sha not in parent_shas:
        raise E2EError("candidate SHA does not match the checked out candidate")


def _git_tree_sha(revision: str, repository_root: Path) -> str:
    tree_sha = _git_output(["rev-parse", "--verify", f"{revision}^{{tree}}"], repository_root)
    if not _is_git_sha(tree_sha):
        raise E2EError("source tree identity is invalid")
    return tree_sha


def _resolve_trusted_source(
    expected: ExpectedSource, candidate_sha: str, repository_root: Path,
) -> tuple[TrustedSource, str]:
    repository = expected.repository
    if expected.candidate_head != candidate_sha:
        raise E2EError("candidate does not match the expected source descriptor")
    j591 = expected.j591
    if j591.number != J591_PR or expected.j592.number != J592_PR:
        raise E2EError("J59.3 source descriptor names an unexpected predecessor")
    current_j591 = _resolve_pull_request(repository, J591_PR)
    if current_j591.head_sha != expected.j591.head_sha or current_j591.base_sha != expected.j591.base_sha:
        raise E2EError("J59.1 PR changed after the source descriptor was created")
    current_j592 = _resolve_merged_pull_request(repository, J592_PR)
    if current_j592.head_sha != expected.j592.head_sha or current_j592.base_sha != expected.j592.base_sha:
        raise E2EError("J59.2 PR changed after the source descriptor was created")
    if _github_commit_tree(repository, expected.j591.head_sha) != expected.j591_tree:
        raise E2EError("J59.1 source tree does not match the expected source descriptor")
    if _github_commit_tree(repository, expected.j592.head_sha) != expected.j592_tree:
        raise E2EError("J59.2 source tree does not match the expected source descriptor")
    if _git_tree_sha(expected.j59_build_head, repository_root) != expected.j59_build_tree:
        raise E2EError("J59 build tree does not match the expected source descriptor")
    if _git_output(
        ["merge-base", "--is-ancestor", expected.j59_build_head, candidate_sha], repository_root,
    ) != "":
        raise E2EError("candidate does not contain the verified J59 build head")
    if _git_output(
        ["merge-base", "--is-ancestor", expected.j592.head_sha, candidate_sha], repository_root,
    ) != "":
        raise E2EError("candidate does not contain the merged J59.2 source")
    source = TrustedSource(repository, j591, current_j592)
    tree_sha = candidate_tree_sha(
        candidate_sha, repository_root, repository=repository,
    )
    return source, tree_sha


def _action_job_identity(details_url: object, repository: str) -> tuple[int, int]:
    if not isinstance(details_url, str):
        raise E2EError("J59.1 check does not link to an exact Actions job")
    prefix = f"https://github.com/{repository}/actions/runs/"
    match = re.fullmatch(re.escape(prefix) + r"([1-9][0-9]*)/job/([1-9][0-9]*)", details_url)
    if match is None:
        raise E2EError("J59.1 check does not link to an exact Actions job")
    return int(match.group(1)), int(match.group(2))


def _job_succeeded(job: dict[str, object], job_id: int) -> bool:
    return (
        type(job.get("id")) is int
        and job.get("id") == job_id
        and job.get("name") == J591_CHECK_NAME
        and job.get("status") == "completed"
        and job.get("conclusion") == "success"
    )


def _artifact_for_run(
    repository: str, token: str, expected: ExpectedSource, source: TrustedSource,
    run: dict[str, object], run_base_sha: str,
) -> VerifiedArtifact | None:
    run_id, attempt = run.get("id"), run.get("run_attempt")
    if type(run_id) is not int or type(attempt) is not int or attempt < 1:
        raise E2EError("J59.1 workflow run ID or attempt is invalid")
    api = f"https://api.github.com/repos/{repository}/actions"
    response = _api_json(f"{api}/runs/{run_id}/artifacts?per_page=100", token)
    artifacts = response.get("artifacts")
    if not isinstance(artifacts, list):
        raise E2EError("J59.1 workflow run artifact inventory is invalid")
    name = expected.artifact_name
    matches = [item for item in artifacts if isinstance(item, dict) and item.get("name") == name]
    if not matches:
        return None
    if len(matches) != 1:
        raise E2EError("J59.1 workflow run has duplicate artifacts for its current attempt")
    artifact = matches[0]
    if artifact.get("expired") is True:
        return None
    artifact_id, digest = validate_artifact_metadata(
        artifact, run_id=run_id, head_sha=expected.j59_build_head, name=name,
    )
    if artifact_id != expected.artifact_id or digest != expected.artifact_digest:
        raise E2EError("J59.1 artifact does not match the expected source descriptor")
    archive_url = artifact.get("archive_download_url")
    if not isinstance(archive_url, str) or not archive_url.startswith("https://api.github.com/"):
        raise E2EError("GitHub returned an unexpected artifact download URL")
    event = run.get("event")
    if event not in {"pull_request", "push"}:
        raise E2EError("J59.1 workflow run event is invalid")
    return VerifiedArtifact(
        source, run_id, attempt, event, expected.j59_build_head, expected.j59_build_tree,
        run_base_sha, artifact_id, name, digest, archive_url,
    )


def _find_verified_artifact(
    expected: ExpectedSource, source: TrustedSource, token: str,
) -> VerifiedArtifact:
    repository = expected.repository
    api = f"https://api.github.com/repos/{repository}"
    run = _api_json(f"{api}/actions/runs/{expected.run_id}", token)
    run_base_sha = validate_run(
        run, run_id=expected.run_id, attempt=expected.run_attempt,
        source=source.j591, build_head=expected.j59_build_head,
    )
    run_event = run.get("event")
    jobs_response = _api_json(
        f"{api}/actions/runs/{expected.run_id}/attempts/{expected.run_attempt}"
        "/jobs?per_page=100",
        token,
    )
    jobs = jobs_response.get("jobs")
    if not isinstance(jobs, list) or not any(
        isinstance(job, dict)
        and _job_succeeded(job, expected.job_id)
        for job in jobs
    ):
        raise E2EError("J59.1 public runtime package job did not succeed")
    check_runs = _api_json(f"{api}/check-runs/{expected.check_run_id}", None)
    run_id, job_id = _action_job_identity(check_runs.get("details_url"), repository)
    if (
        type(check_runs.get("id")) is not int
        or check_runs.get("id") != expected.check_run_id
        or check_runs.get("name") != expected.check_name
        or check_runs.get("head_sha") != expected.j59_build_head
        or check_runs.get("status") != "completed"
        or check_runs.get("conclusion") != "success"
        or run_id != expected.run_id
        or job_id != expected.job_id
    ):
        raise E2EError("J59.1 check run does not match the expected source descriptor")
    artifact = _artifact_for_run(
        repository, token, expected, source, run, run_base_sha,
    )
    if artifact is None:
        raise E2EError("expected J59.1 artifact is missing, expired, or not from its run")
    return artifact


def _discover_successful_source(
    repository: str, candidate_sha: str, token: str, repository_root: Path,
) -> ExpectedSource:
    if not token:
        raise E2EError("repository or read-only GitHub token is invalid")
    if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repository):
        raise E2EError("J59.3 source descriptor repository is invalid")
    if _git_output(["rev-parse", "HEAD"], repository_root) != candidate_sha:
        raise E2EError("checked out tree does not match the GitHub candidate SHA")
    merged_j592 = _resolve_merged_pull_request(repository, J592_PR)
    prefix = merged_j592.head_sha
    j591 = _resolve_pull_request(repository, J591_PR)
    j591_tree = _github_commit_tree(repository, j591.head_sha)
    j59_tree = _git_tree_sha(prefix, repository_root)
    j592_tree = _github_commit_tree(repository, prefix)
    j592 = PullRequestSource(
        J592_PR, merged_j592.head_sha, merged_j592.head_ref,
        merged_j592.head_repository, merged_j592.base_sha,
    )
    api = f"https://api.github.com/repos/{repository}"
    checks = _api_json(
        f"{api}/commits/{prefix}/check-runs?check_name={quote(J591_CHECK_NAME, safe='')}"
        "&per_page=100",
        None,
    ).get("check_runs")
    if not isinstance(checks, list):
        raise E2EError("J59.1 check run inventory is invalid")
    matches = [
        item for item in checks if isinstance(item, dict)
        and type(item.get("id")) is int
        and item.get("head_sha") == prefix
        and item.get("name") == J591_CHECK_NAME
        and item.get("status") == "completed"
        and item.get("conclusion") == "success"
        and isinstance(item.get("app"), dict)
        and item["app"].get("slug") == "github-actions"
    ]
    for check_run in sorted(matches, key=lambda item: item.get("id", 0), reverse=True):
        run_id, job_id = _action_job_identity(check_run.get("details_url"), repository)
        run = _api_json(f"{api}/actions/runs/{run_id}", token)
        validate_run(
        run, run_id=run_id, attempt=run.get("run_attempt", 0), source=j591,
        build_head=prefix,
        )
        attempt = run.get("run_attempt")
        jobs = _api_json(
            f"{api}/actions/runs/{run_id}/attempts/{attempt}/jobs?per_page=100", token,
        ).get("jobs")
        if not isinstance(jobs, list) or not any(
            isinstance(job, dict) and _job_succeeded(job, job_id) for job in jobs
        ):
            continue
        name = f"j59-1-public-build-{run_id}-{attempt}"
        artifact_inventory = _api_json(
            f"{api}/actions/runs/{run_id}/artifacts?per_page=100", token,
        ).get("artifacts")
        if not isinstance(artifact_inventory, list):
            raise E2EError("J59.1 workflow run artifact inventory is invalid")
        artifacts = [
            item for item in artifact_inventory
            if isinstance(item, dict)
            and item.get("name") == name
            and item.get("expired") is False
        ]
        if len(artifacts) != 1:
            continue
        artifact_id, digest = validate_artifact_metadata(
            artifacts[0], run_id=run_id, head_sha=prefix, name=name,
        )
        return ExpectedSource(
            repository=repository,
            j591=j591,
            j591_tree=j591_tree,
            j592=j592,
            j592_tree=j592_tree,
            j59_build_head=prefix,
            j59_build_tree=j59_tree,
            candidate_head=candidate_sha,
            workflow_path=J591_WORKFLOW_PATH,
            check_name=J591_CHECK_NAME,
            run_id=run_id,
            run_attempt=attempt,
            run_event=run["event"],
            check_run_id=check_run["id"],
            job_id=job_id,
            artifact_id=artifact_id,
            artifact_name=name,
            artifact_digest=digest,
        )
    raise E2EError("no unexpired successful J59.1 artifact matches the merged source")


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


def validate_runtime_package(
    root: Path, source: TrustedSource, run_base_sha: str, run_event: str = "pull_request",
) -> dict[str, object]:
    runtime = root / "runtime"
    _validate_runtime_files(runtime)
    manifest = parse_json(runtime / "runtime-dependencies.json")
    build_identity = _validate_runtime_source(
        root, manifest, source, run_base_sha, run_event,
    )
    inventory = _validate_runtime_jars(runtime, manifest)
    image_id = _validate_runtime_image(root)
    return {
        "package_files": {name: sha256_file(path) for name, path in _runtime_files(runtime)},
        "jars": inventory,
        "j591_image_id": image_id,
        **build_identity,
    }


def _validate_runtime_files(runtime: Path) -> None:
    if runtime.is_symlink() or (runtime / "lib").is_symlink():
        raise E2EError("runtime package directories must not be symbolic links")
    for filename in REQUIRED_RUNTIME_FILES:
        path = runtime / filename
        if not path.is_file() or path.is_symlink():
            raise E2EError(f"runtime package is missing required file: {filename}")


def _validate_runtime_jars(
    runtime: Path, manifest: dict[str, object],
) -> dict[str, str]:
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
    return inventory


def _validate_runtime_image(root: Path) -> str:
    summary = parse_json(root / "runtime-image" / "summary.json")
    if summary.get("status") != "passed" or summary.get("image_test_passed") is not True:
        raise E2EError("J59.1 did not verify its runtime image")
    if not isinstance(summary.get("image_id"), str) or not re.fullmatch(
        r"sha256:[0-9a-f]{64}", summary["image_id"]
    ):
        raise E2EError("J59.1 runtime image summary has no valid immutable image ID")
    return summary["image_id"]


def _validate_runtime_source(
    root: Path, manifest: dict[str, object], source: TrustedSource, run_base_sha: str,
    run_event: str,
) -> dict[str, str]:
    build = parse_json(root / "reproducible" / "summary.json")
    checkout = build.get("checkout")
    source_tree = build.get("source_tree")
    base = build.get("base")
    parents = build.get("parents")
    checkout_kind = build.get("checkout_kind")
    if (build.get("phase") not in {"J09-reproducible", "J09-tested-build-pair"}
            or build.get("tracked_dirty") is not False
            or build.get("identical_jars") is not True
            or build.get("head") != checkout
            or not _is_git_sha(checkout)
            or not _is_git_sha(source_tree)
            or not isinstance(parents, list)
            or any(not _is_git_sha(parent) for parent in parents)):
        raise E2EError("J59.1 reproducible build evidence is not bound to the verified PR run")
    if run_event == "push":
        if checkout != run_base_sha or base is not None or checkout_kind != "ci-non-pr":
            raise E2EError("J59.1 main package is not bound to the verified main commit")
    elif checkout_kind == "pr-head":
        if checkout != source.j591.head_sha or build.get("pr_head") != source.j591.head_sha:
            raise E2EError("J59.1 direct checkout does not match the current PR head")
        if not _is_git_sha(base) or base != run_base_sha:
            raise E2EError("J59.1 package base differs from the verified run base")
    elif checkout_kind == "pr-merge":
        if (not _is_git_sha(base) or base != run_base_sha
                or parents != [base, source.j591.head_sha]):
            raise E2EError("J59.1 merge checkout does not contain the verified base and PR head")
    else:
        raise E2EError("J59.1 artifact was not built from a pinned PR checkout")
    if run_event == "push" and base is not None:
        raise E2EError("J59.1 main package has an unexpected PR base")
    if not _is_git_sha(run_base_sha):
        raise E2EError("J59.1 run build head is invalid")
    if manifest.get("source_checkout") != checkout or manifest.get("source_tree") != source_tree:
        raise E2EError("runtime package source differs from its reproducible build evidence")
    if checkout != run_base_sha and not _is_git_sha(run_base_sha):
        raise E2EError("J59.1 run build head is invalid")
    return {
        "source_checkout": checkout,
        "source_tree": source_tree,
        "build_base_sha": run_base_sha,
    }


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
    rebuilt: set[tuple[str, str]] = set()
    for run in runs:
        if not isinstance(run, dict) or set(run) != {
            "target", "endpoint", "phase", "scenarios",
        }:
            raise E2EError("scenario execution record is invalid")
        target = run.get("target")
        endpoint = run.get("endpoint")
        phase = run.get("phase")
        scenarios = run.get("scenarios")
        if target not in {"package", "image"} or endpoint not in endpoints:
            raise E2EError("scenario execution target or endpoint is invalid")
        if phase not in {"initial", "rebuild"}:
            raise E2EError("scenario execution phase is invalid")
        if phase == "rebuild" and (target, endpoint) not in found:
            raise E2EError("scenario rebuild has no initial execution")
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
        destination = rebuilt if phase == "rebuild" else found
        if identity in destination:
            raise E2EError("scenario execution target, endpoint, and phase are duplicated")
        destination.add(identity)
    required_runs = {(target, endpoint) for target in ("package", "image") for endpoint in endpoints}
    if found != required_runs:
        raise E2EError("scenario evidence is missing a package/image endpoint execution")
    required_rebuilds = {("package", endpoints[0]), ("image", endpoints[0])}
    if rebuilt != required_rebuilds:
        raise E2EError("scenario evidence is missing a required rebuild execution")
    expected_rebuild = {
        "package_endpoint": endpoints[0],
        "image_endpoint": endpoints[0],
    }
    if evidence.get("rebuild_evidence") != expected_rebuild:
        raise E2EError("scenario evidence has invalid rebuild endpoints")


def validate_report(
    report: dict[str, object], candidate_sha: str, provenance: dict[str, object],
    expected_identity: dict[str, object] | None = None,
) -> None:
    _validate_candidate_sha(candidate_sha)
    expected = _validated_expected_report_identity(
        candidate_sha, provenance, expected_identity,
    )
    _validate_report_fields(report, provenance, expected)
    _validate_report_status(report, expected)
    if report["status"] == "passed":
        _validate_success_report(report)
    return


def _validated_expected_report_identity(
    candidate_sha: str, provenance: dict[str, object],
    expected_identity: dict[str, object] | None,
) -> dict[str, object]:
    _validate_provenance(provenance)
    trusted_identity = expected_identity if expected_identity is not None else provenance
    return _expected_report_identity(candidate_sha, trusted_identity)


def _validate_report_fields(
    report: dict[str, object], provenance: dict[str, object],
    expected: dict[str, object],
) -> None:
    _validate_report_identity(report, provenance, expected)
    if report.get("status") not in {"passed", "failed"}:
        raise E2EError("J59.3 report has invalid or stale status")


def _validate_report_status(
    report: dict[str, object], expected: dict[str, object],
) -> None:
    if report.get("status") == "failed":
        _reject_failed_report(report, expected)
        return
    allowed_fields = set(REPORT_IDENTITY_FIELDS) | {
        "status", "client_version", "image_digest", "endpoints", "runs",
        "rebuild_evidence", "runtime_package", "lifecycle",
    }
    if set(report) != allowed_fields:
        raise E2EError("J59.3 report has missing or unapproved evidence fields")


def _validate_candidate_sha(candidate_sha: str) -> None:
    if not _is_git_sha(candidate_sha):
        raise E2EError("candidate checkout SHA is invalid")


def _validate_provenance(provenance: dict[str, object]) -> None:
    if set(provenance) != PROVENANCE_FIELDS:
        raise E2EError("J59.1 provenance contains missing or unapproved fields")
    if provenance.get("status") != "provenance-verified":
        raise E2EError("J59.1 provenance was not produced by the artifact verifier")
    _validate_runtime_package_provenance(provenance.get("runtime_root"),
                                         provenance.get("runtime_package"))
    _validated_report_identity(provenance)


def _validate_runtime_package_provenance(runtime_root: object, package: object) -> None:
    if not isinstance(runtime_root, str):
        raise E2EError("J59.1 provenance runtime root is invalid")
    relative_root = PurePosixPath(runtime_root)
    if relative_root.is_absolute() or ".." in relative_root.parts:
        raise E2EError("J59.1 provenance runtime root is unsafe")
    package_fields = {
        "package_files", "jars", "j591_image_id", "source_checkout", "source_tree",
        "build_base_sha",
    }
    if not isinstance(package, dict) or set(package) != package_fields:
        raise E2EError("J59.1 package provenance contains missing or unapproved fields")
    _validate_digest_inventory(package.get("package_files"))
    _validate_digest_inventory(package.get("jars"))
    image_id = package.get("j591_image_id")
    if not isinstance(image_id, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", image_id):
        raise E2EError("J59.1 provenance has no valid immutable image ID")
    for field in ("source_checkout", "source_tree", "build_base_sha"):
        if not _is_git_sha(package.get(field)):
            raise E2EError("J59.1 package source tree identity is invalid")


def _validated_report_identity(value: dict[str, object]) -> dict[str, object]:
    if not REPORT_IDENTITY_FIELDS.issubset(value):
        raise E2EError("J59.3 report identity is incomplete")
    integer_fields = ("j591_pr", "j592_pr", "workflow_run_id", "workflow_run_attempt", "artifact_id")
    for field in integer_fields:
        if type(value.get(field)) is not int or value[field] <= 0:
            raise E2EError(f"J59.3 report identity has invalid {field}")
    if value.get("j591_pr") != J591_PR or value.get("j592_pr") != J592_PR:
        raise E2EError("J59.3 report is bound to an unexpected predecessor PR")
    string_fields = (
        "j591_repository", "j591_head", "j591_base", "j592_head", "j592_base",
        "workflow_run_event", "workflow_run_head_sha", "workflow_run_tree_sha",
        "workflow_run_base_sha", "artifact_name", "artifact_digest", "candidate_sha",
        "candidate_tree_sha",
    )
    if any(not isinstance(value.get(field), str) for field in string_fields):
        raise E2EError("J59.3 report identity contains an invalid value")
    if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", value["j591_repository"]):
        raise E2EError("J59.3 report repository identity is invalid")
    for field in (
        "j591_head", "j591_base", "j592_head", "j592_base", "workflow_run_base_sha",
        "workflow_run_head_sha", "workflow_run_tree_sha", "candidate_sha",
        "candidate_tree_sha",
    ):
        if not _is_git_sha(value.get(field)):
            raise E2EError(f"J59.3 report identity has invalid {field}")
    expected_name = (
        f"j59-1-public-build-{value['workflow_run_id']}-{value['workflow_run_attempt']}"
    )
    if value.get("artifact_name") != expected_name:
        raise E2EError("J59.3 artifact name does not match its run and attempt")
    if not SHA256.fullmatch(value["artifact_digest"]):
        raise E2EError("J59.3 artifact digest is invalid")
    if value.get("workflow_run_event") not in {"pull_request", "push"}:
        raise E2EError("J59.3 report has an invalid workflow run event")
    return {field: value[field] for field in REPORT_IDENTITY_FIELDS}


def _expected_report_identity(
    candidate_sha: str, source_identity: dict[str, object],
) -> dict[str, object]:
    identity = _validated_report_identity(source_identity)
    if identity["candidate_sha"] != candidate_sha:
        raise E2EError("verified source identity is bound to a different candidate")
    return identity


def _validate_report_identity(
    report: dict[str, object], provenance: dict[str, object], expected: dict[str, object],
) -> None:
    for field, value in expected.items():
        if report.get(field) != value:
            raise E2EError(f"J59.3 report has invalid or stale {field}")
        if field != "candidate_sha" and provenance.get(field) != value:
            raise E2EError(f"J59.1 provenance does not match the verified {field}")


def _validate_success_report(report: dict[str, object]) -> None:
    image_digest = report.get("image_digest")
    endpoints = report.get("endpoints")
    if not isinstance(image_digest, str) or not isinstance(endpoints, list):
        raise E2EError("J59.3 report is missing image or endpoint identity")
    _validate_report_endpoints(endpoints)
    _validate_lifecycle_evidence(report.get("lifecycle"))
    validate_scenario_evidence(
        report, endpoints=tuple(endpoints), image_digest=image_digest,
    )


def _validate_report_endpoints(endpoints: list[object]) -> None:
    if len(endpoints) != 2 or any(not isinstance(endpoint, str) or not _loopback_endpoint(endpoint)
                                  for endpoint in endpoints):
        raise E2EError("J59.3 report must cover both runtime instances")
    if set(endpoints) != set(EXPECTED_ENDPOINTS):
        raise E2EError("J59.3 report endpoints do not match the two isolated runtime instances")


def _validate_lifecycle_evidence(lifecycle: object) -> None:
    if not isinstance(lifecycle, list):
        raise E2EError("J59.3 report is missing service lifecycle evidence")
    lifecycle_results: dict[str, str] = {}
    for item in lifecycle:
        if not isinstance(item, dict) or set(item) != {"name", "status"}:
            raise E2EError("J59.3 lifecycle result is invalid")
        name, status = item.get("name"), item.get("status")
        if name not in REQUIRED_LIFECYCLE_SCENARIOS or status != "passed" or name in lifecycle_results:
            raise E2EError("a required lifecycle result failed, skipped, or was duplicated")
        lifecycle_results[name] = status
    if set(lifecycle_results) != set(REQUIRED_LIFECYCLE_SCENARIOS):
        raise E2EError("J59.3 report omits a required service lifecycle check")


def failure_report(candidate_sha: str, failure_stage: str, failure_class: str,
                   failure_detail: str | None = None,
                   failure_cause_category: str | None = None,
                   failure_hbase_state: str | None = None,
                   failure_java_exception: str | None = None,
                   failure_missing_java_class: str | None = None,
                   failure_command_category: str | None = None,
                   verified_identity: dict[str, object] | None = None,
                   cleanup_detail: str | None = None,
                   failure_package_category: str | None = None,
                   failure_package_exit_code: int | None = None,
                   failure_package_missing_class: str | None = None,
                   failure_package_resource: str | None = None,
                   failure_package_exception_class: str | None = None,
                   failure_package_hbase_action: str | None = None,
                   failure_package_hbase_table: str | None = None,
                   failure_package_linkage_member: str | None = None,
                   failure_package_linkage_detail: str | None = None,
                   failure_package_io_category: str | None = None,
                   failure_package_io_detail: str | None = None) -> dict[str, object]:
    report = (
        _expected_report_identity(candidate_sha, verified_identity)
        if verified_identity is not None else {"candidate_sha": candidate_sha}
    )
    report.update(
        status="failed", failure_stage=failure_stage, failure_class=failure_class,
        failure_detail=failure_detail,
    )
    if cleanup_detail in CLEANUP_FAILURE_DETAILS:
        report["cleanup_detail"] = cleanup_detail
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
    if failure_detail in PACKAGE_FAILURE_DETAILS:
        report["failure_package_category"] = (
            failure_package_category
            if isinstance(failure_package_category, str)
            and failure_package_category in SAFE_PACKAGE_FAILURE_CATEGORIES
            else "package.unknown"
        )
        if type(failure_package_exit_code) is int and 0 <= failure_package_exit_code <= 255:
            report["failure_package_exit_code"] = failure_package_exit_code
        if (failure_package_category == "package.missing-class"
                and _valid_package_class(failure_package_missing_class)):
            report["failure_package_missing_class"] = failure_package_missing_class
        if (failure_package_category in {
                "package.input-missing", "package.permission", "package.tls",
        }):
            report["failure_package_resource"] = (
                failure_package_resource
                if isinstance(failure_package_resource, str)
                and failure_package_resource in SAFE_PACKAGE_RESOURCES
                else "unknown"
            )
        if (failure_package_category in {
                "package.authentication", "package.backend-unavailable",
                "package.io", "package.linkage", "package.permission", "package.runtime",
                "package.timeout", "package.tls",
        } and _valid_package_exception(failure_package_exception_class)):
            report["failure_package_exception_class"] = failure_package_exception_class
        if failure_package_exception_class == \
                "org.apache.hadoop.hbase.security.AccessDeniedException":
            report["failure_package_hbase_action"] = (
                failure_package_hbase_action
                if failure_package_hbase_action in SAFE_PACKAGE_HBASE_ACTIONS
                else "unknown"
            )
            report["failure_package_hbase_table"] = (
                failure_package_hbase_table
                if failure_package_hbase_table in SAFE_PACKAGE_HBASE_TABLES
                else "other"
            )
        if (failure_package_category == "package.linkage"
                and _valid_package_linkage_member(failure_package_linkage_member)):
            report["failure_package_linkage_member"] = failure_package_linkage_member
        if (failure_package_exception_class in {
                "java.lang.NoSuchMethodError", "java.lang.NoSuchFieldError",
        } and _valid_package_linkage_detail(failure_package_linkage_detail)):
            report["failure_package_linkage_detail"] = failure_package_linkage_detail
        if (failure_package_category == "package.io"
                and failure_package_exception_class == "java.io.IOException"):
            report["failure_package_io_category"] = (
                failure_package_io_category
                if failure_package_io_category in SAFE_PACKAGE_IO_CATEGORIES
                else "unknown"
            )
            if _valid_package_linkage_detail(failure_package_io_detail):
                report["failure_package_io_detail"] = failure_package_io_detail
    return report


def _valid_failure_detail(failure_class: str, failure_detail: object) -> bool:
    if not isinstance(failure_detail, str):
        return False
    if failure_class == "fixture":
        return (
            failure_detail in CLEANUP_FAILURE_DETAILS
            or failure_detail in CLIENT_SCENARIO_FAILURE_DETAILS
        )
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


def _valid_package_class(value: object) -> bool:
    return (
        isinstance(value, str)
        and 1 < len(value) <= 240
        and SAFE_PACKAGE_CLASS.fullmatch(value) is not None
    )


def _valid_package_exception(value: object) -> bool:
    return (
        isinstance(value, str)
        and len(value) <= 240
        and SAFE_PACKAGE_EXCEPTION.fullmatch(value) is not None
    )


def _valid_package_linkage_member(value: object) -> bool:
    return (
        isinstance(value, str)
        and len(value) <= 300
        and SAFE_PACKAGE_LINKAGE_MEMBER.fullmatch(value) is not None
    )


def _valid_package_linkage_detail(value: object) -> bool:
    return (
        isinstance(value, str)
        and 1 <= len(value) <= 300
        and all(
            character in "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
            "0123456789_$./;()[],:<>?' -"
            for character in value
        )
        and not any(token in value.casefold() for token in (
            "password", "secret", "token=", "/home/", "/private/",
        ))
    )


def _reject_failed_report(report: dict[str, object], expected_identity: dict[str, object]) -> None:
    allowed_fields = set(expected_identity) | {
        "status", "failure_stage", "failure_class", "failure_detail",
    }
    if report.get("cleanup_detail") in CLEANUP_FAILURE_DETAILS:
        allowed_fields.add("cleanup_detail")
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
    if report.get("failure_detail") in PACKAGE_FAILURE_DETAILS:
        allowed_fields.add("failure_package_category")
        if "failure_package_exit_code" in report:
            allowed_fields.add("failure_package_exit_code")
        if "failure_package_missing_class" in report:
            allowed_fields.add("failure_package_missing_class")
        if "failure_package_resource" in report:
            allowed_fields.add("failure_package_resource")
        if "failure_package_exception_class" in report:
            allowed_fields.add("failure_package_exception_class")
        if "failure_package_hbase_action" in report:
            allowed_fields.add("failure_package_hbase_action")
        if "failure_package_hbase_table" in report:
            allowed_fields.add("failure_package_hbase_table")
        if "failure_package_linkage_member" in report:
            allowed_fields.add("failure_package_linkage_member")
        if "failure_package_linkage_detail" in report:
            allowed_fields.add("failure_package_linkage_detail")
        if "failure_package_io_category" in report:
            allowed_fields.add("failure_package_io_category")
        if "failure_package_io_detail" in report:
            allowed_fields.add("failure_package_io_detail")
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
    cleanup_detail = report.get("cleanup_detail")
    valid_cleanup_detail = cleanup_detail is None or cleanup_detail in CLEANUP_FAILURE_DETAILS
    package_category = report.get("failure_package_category")
    valid_package_category = (
        package_category is None
        or failure_detail not in PACKAGE_FAILURE_DETAILS
        or (
            isinstance(package_category, str)
            and package_category in SAFE_PACKAGE_FAILURE_CATEGORIES
        )
    )
    package_exit_code = report.get("failure_package_exit_code")
    valid_package_exit_code = (
        package_exit_code is None
        or failure_detail not in PACKAGE_FAILURE_DETAILS
        or (type(package_exit_code) is int and 0 <= package_exit_code <= 255)
    )
    package_missing_class = report.get("failure_package_missing_class")
    valid_package_missing_class = (
        package_missing_class is None
        or failure_detail not in PACKAGE_FAILURE_DETAILS
        or (
            package_category == "package.missing-class"
            and _valid_package_class(package_missing_class)
        )
    )
    package_resource = report.get("failure_package_resource")
    valid_package_resource = (
        package_resource is None
        or failure_detail not in PACKAGE_FAILURE_DETAILS
        or (
            package_category in {
                "package.input-missing", "package.permission", "package.tls",
            }
            and isinstance(package_resource, str)
            and package_resource in SAFE_PACKAGE_RESOURCES
        )
    )
    package_exception = report.get("failure_package_exception_class")
    valid_package_exception = (
        package_exception is None
        or failure_detail not in PACKAGE_FAILURE_DETAILS
        or (
            package_category in {
                "package.authentication", "package.backend-unavailable",
                "package.io", "package.linkage", "package.permission", "package.runtime",
                "package.timeout", "package.tls",
            }
            and _valid_package_exception(package_exception)
        )
    )
    package_hbase_action = report.get("failure_package_hbase_action")
    package_hbase_table = report.get("failure_package_hbase_table")
    valid_package_hbase_access = (
        package_hbase_action is None
        or (
            package_exception ==
                "org.apache.hadoop.hbase.security.AccessDeniedException"
            and isinstance(package_hbase_action, str)
            and package_hbase_action in SAFE_PACKAGE_HBASE_ACTIONS
            and isinstance(package_hbase_table, str)
            and package_hbase_table in SAFE_PACKAGE_HBASE_TABLES
        )
    )
    package_linkage_member = report.get("failure_package_linkage_member")
    valid_package_linkage_member = (
        package_linkage_member is None
        or (
            package_category == "package.linkage"
            and _valid_package_linkage_member(package_linkage_member)
        )
    )
    package_linkage_detail = report.get("failure_package_linkage_detail")
    valid_package_linkage_detail = (
        package_linkage_detail is None
        or (
            package_exception in {
                "java.lang.NoSuchMethodError", "java.lang.NoSuchFieldError",
            }
            and _valid_package_linkage_detail(package_linkage_detail)
        )
    )
    package_io_category = report.get("failure_package_io_category")
    valid_package_io_category = (
        package_io_category is None
        or (
            package_category == "package.io"
            and package_exception == "java.io.IOException"
            and package_io_category in SAFE_PACKAGE_IO_CATEGORIES
        )
    )
    package_io_detail = report.get("failure_package_io_detail")
    valid_package_io_detail = (
        package_io_detail is None
        or (
            package_category == "package.io"
            and package_exception == "java.io.IOException"
            and _valid_package_linkage_detail(package_io_detail)
        )
    )
    if (not isinstance(failure_stage, str) or failure_stage not in FAILURE_STAGES
            or not isinstance(failure_class, str) or failure_class not in FAILURE_CLASSES
            or not valid_detail or not valid_cause_category or not valid_hbase_state
            or not valid_java_exception or not valid_missing_java_class
            or not valid_command_category or not valid_cleanup_detail
            or not valid_package_category or not valid_package_exit_code):
        raise E2EError("J59.3 failure diagnostics contain unapproved values")
    if not valid_package_missing_class:
        raise E2EError("J59.3 failure diagnostics contain unapproved values")
    if not valid_package_resource:
        raise E2EError("J59.3 failure diagnostics contain unapproved values")
    if not valid_package_exception:
        raise E2EError("J59.3 failure diagnostics contain unapproved values")
    if not valid_package_hbase_access:
        raise E2EError("J59.3 failure diagnostics contain unapproved values")
    if not valid_package_linkage_member:
        raise E2EError("J59.3 failure diagnostics contain unapproved values")
    if not valid_package_linkage_detail:
        raise E2EError("J59.3 failure diagnostics contain unapproved values")
    if not valid_package_io_category:
        raise E2EError("J59.3 failure diagnostics contain unapproved values")
    if not valid_package_io_detail:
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
    package_category_suffix = (f" [package-category={package_category}]"
                               if package_category is not None else "")
    package_exit_code = report.get("failure_package_exit_code")
    package_exit_suffix = (f" [package-exit={package_exit_code}]"
                           if package_exit_code is not None else "")
    package_missing_suffix = (
        f" [package-missing-class={report['failure_package_missing_class']}]"
        if report.get("failure_package_missing_class") else ""
    )
    package_resource_suffix = (
        f" [package-resource={report['failure_package_resource']}]"
        if report.get("failure_package_resource") else ""
    )
    package_exception_suffix = (
        f" [package-exception={report['failure_package_exception_class']}]"
        if report.get("failure_package_exception_class") else ""
    )
    package_hbase_suffix = (
        f" [package-hbase={report['failure_package_hbase_action']}:"
        f"{report['failure_package_hbase_table']}]"
        if report.get("failure_package_hbase_action") else ""
    )
    package_linkage_suffix = (
        f" [package-linkage={report['failure_package_linkage_member']}]"
        if report.get("failure_package_linkage_member") else ""
    )
    package_linkage_detail_suffix = (
        f" [package-linkage-detail={report['failure_package_linkage_detail']}]"
        if report.get("failure_package_linkage_detail") else ""
    )
    package_io_suffix = (
        f" [package-io={report['failure_package_io_category']}]"
        if report.get("failure_package_io_category") else ""
    )
    package_io_detail_suffix = (
        f" [package-io-detail={report['failure_package_io_detail']}]"
        if report.get("failure_package_io_detail") else ""
    )
    cleanup_suffix = f" [cleanup={cleanup_detail}]" if cleanup_detail is not None else ""
    raise E2EError(
        f"J59.3 runtime verification failed at {failure_stage} ({failure_class})"
        f"{detail_suffix}{cause_suffix}{hbase_state_suffix}"
        f"{exception_suffix}{missing_class_suffix}{command_category_suffix}{cleanup_suffix}"
        f"{package_category_suffix}{package_exit_suffix}{package_missing_suffix}"
        f"{package_resource_suffix}{package_exception_suffix}{package_hbase_suffix}"
        f"{package_linkage_suffix}{package_linkage_detail_suffix}{package_io_suffix}"
        f"{package_io_detail_suffix}"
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
                diagnostic = completed.stderr.decode("utf-8", errors="replace").strip()
                if diagnostic:
                    print("J59.3 client stderr:", diagnostic[:1024], file=sys.stderr)
                failed_scenario = _failed_client_scenario(result_file)
                suffix = f": {failed_scenario}" if failed_scenario else ""
                raise E2EError("one or more pinned Go client scenarios failed" + suffix)
            return completed.returncode
    except (OSError, subprocess.SubprocessError) as failure:
        raise E2EError("pinned Go client execution could not be completed") from failure
    finally:
        if credential_file.is_file() and not credential_file.is_symlink():
            credential_file.unlink(missing_ok=True)


def _failed_client_scenario(result_file: Path) -> str | None:
    try:
        value = parse_json(result_file)
    except E2EError:
        return None
    scenarios = value.get("scenarios")
    if not isinstance(scenarios, list):
        return None
    for scenario in scenarios:
        if not isinstance(scenario, dict) or scenario.get("status") != "failed":
            continue
        name = scenario.get("name")
        if isinstance(name, str) and name in REQUIRED_SCENARIOS:
            return name
    return None


def fetch_artifact(
    expected: ExpectedSource, output: Path, token: str, candidate_sha: str,
    repository_root: Path,
) -> dict[str, object]:
    if not token:
        raise E2EError("repository or read-only GitHub token is invalid")
    output.mkdir(parents=True, exist_ok=False)
    source, candidate_tree = _resolve_trusted_source(
        expected, candidate_sha, repository_root,
    )
    artifact = _find_verified_artifact(expected, source, token)
    archive = output / "j59-1-artifact.zip"
    _download_archive(artifact.archive_url, token, archive)
    verify_archive_digest(archive, artifact.artifact_digest)
    extracted = output / "artifact"
    _extract_archive(archive, extracted)
    root = _locate_artifact_root(extracted)
    package = validate_runtime_package(
        root, source, artifact.run_base_sha, artifact.run_event,
    )
    record = artifact.report_identity(candidate_sha, candidate_tree)
    record.update(
        workflow_run_base_sha=artifact.run_base_sha,
        runtime_root=f"artifact/{root.relative_to(extracted).as_posix()}",
        runtime_package=package,
        status="provenance-verified",
    )
    (output / "provenance.json").write_text(
        json.dumps(record, indent=2) + "\n", encoding="utf-8",
    )
    return record


def verify_saved_artifact(
    expected: ExpectedSource, output: Path, token: str, candidate_sha: str,
    provenance: dict[str, object], repository_root: Path,
) -> dict[str, object]:
    source, candidate_tree = _resolve_trusted_source(
        expected, candidate_sha, repository_root,
    )
    artifact = _find_verified_artifact(expected, source, token)
    archive = output / "j59-1-artifact.zip"
    verify_archive_digest(archive, artifact.artifact_digest)
    identity = artifact.report_identity(candidate_sha, candidate_tree)
    identity["workflow_run_base_sha"] = artifact.run_base_sha
    for field in REPORT_IDENTITY_FIELDS:
        if provenance.get(field) != identity[field]:
            raise E2EError(f"J59.1 provenance does not match current GitHub {field}")
    with tempfile.TemporaryDirectory(prefix="j59-3-provenance-", dir=output) as temporary:
        extracted = Path(temporary) / "artifact"
        _extract_archive(archive, extracted)
        root = _locate_artifact_root(extracted)
        package = validate_runtime_package(
            root, source, artifact.run_base_sha, artifact.run_event,
        )
        runtime_root = f"artifact/{root.relative_to(extracted).as_posix()}"
    if provenance.get("runtime_root") != runtime_root:
        raise E2EError("J59.1 provenance runtime root does not match the verified archive")
    if provenance.get("runtime_package") != package:
        raise E2EError("J59.1 provenance package digest differs from the verified archive")
    if provenance.get("status") != "provenance-verified":
        raise E2EError("J59.1 provenance was not produced by the artifact verifier")
    return identity


def _argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "command",
        choices=[
            "resolve-source", "fetch", "validate-report", "failure-report", "run-client",
        ],
    )
    parser.add_argument("--repository", default=os.environ.get("GITHUB_REPOSITORY"))
    parser.add_argument("--workspace", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--report", type=Path)
    parser.add_argument("--provenance", type=Path)
    parser.add_argument("--source", type=Path)
    parser.add_argument("--candidate-sha", default=os.environ.get("GITHUB_SHA"))
    parser.add_argument("--failure-stage", choices=sorted(FAILURE_STAGES), default="workflow-fallback")
    parser.add_argument("--failure-class", choices=sorted(FAILURE_CLASSES), default="not-run")
    parser.add_argument("--endpoint", default=os.environ.get("J59_E2E_ENDPOINT"))
    parser.add_argument("--ca-file", type=Path, default=os.environ.get("J59_E2E_CA_FILE"))
    parser.add_argument("--credential-file", type=Path,
                        default=os.environ.get("J59_E2E_CREDENTIAL_FILE"))
    parser.add_argument("--run-id", default=os.environ.get("GITHUB_RUN_ID", "local"))
    parser.add_argument("--result", type=Path)
    return parser


def _resolve_source_command(args: argparse.Namespace, repository_root: Path) -> None:
    if (args.source is None or args.repository is None
            or not _is_git_sha(args.candidate_sha)):
        raise E2EError("source output, repository, and candidate SHA are required")
    try:
        expected = _discover_successful_source(
            args.repository, args.candidate_sha, os.environ.get("GH_TOKEN", ""),
            repository_root,
        )
    except (E2EError, OSError, urllib.error.URLError) as failure:
        _write_source_failure(args.source, args.candidate_sha, failure)
        raise
    args.source.parent.mkdir(parents=True, exist_ok=True)
    args.source.write_text(
        json.dumps(_source_descriptor_value(expected), indent=2) + "\n",
        encoding="utf-8",
    )
    print(json.dumps({
        "j591_head": expected.j591.head_sha,
        "run_id": expected.run_id,
        "run_attempt": expected.run_attempt,
        "artifact_digest": expected.artifact_digest,
    }))


def _fetch_command(args: argparse.Namespace, repository_root: Path) -> None:
    if args.output is None or args.source is None:
        raise E2EError("artifact output directory and source descriptor are required")
    expected = parse_source_descriptor(args.source, args.candidate_sha or "")
    record = fetch_artifact(
        expected, args.output, os.environ.get("GH_TOKEN", ""),
        args.candidate_sha or "", repository_root,
    )
    print(json.dumps({key: record[key] for key in (
        "j591_head", "workflow_run_id", "workflow_run_attempt", "artifact_name",
        "artifact_digest", "status",
    )}))


def _validate_report_command(args: argparse.Namespace, repository_root: Path) -> None:
    if (args.report is None or args.provenance is None or args.workspace is None
            or args.source is None):
        raise E2EError(
            "report, workspace, source descriptor, and provenance inputs are required",
        )
    expected = parse_source_descriptor(args.source, args.candidate_sha or "")
    provenance = parse_json(args.provenance)
    expected_identity = verify_saved_artifact(
        expected, args.workspace, os.environ.get("GH_TOKEN", ""),
        args.candidate_sha or "", provenance, repository_root,
    )
    validate_report(
        parse_json(args.report), args.candidate_sha or "", provenance, expected_identity,
    )
    (args.workspace / "j59-1-artifact.zip").unlink(missing_ok=True)
    print(json.dumps({"status": "passed", "report": args.report.name}))


def _failure_report_command(args: argparse.Namespace, _repository_root: Path) -> None:
    if args.report is None:
        raise E2EError("failure report output path is required")
    provenance_path = args.workspace / "provenance.json" if args.workspace else None
    provenance = (
        parse_json(provenance_path)
        if provenance_path is not None and provenance_path.is_file() else None
    )
    if provenance is not None:
        try:
            _validated_report_identity(provenance)
        except E2EError:
            provenance = None
    report = failure_report(
        args.candidate_sha or "", args.failure_stage, args.failure_class,
        verified_identity=provenance,
    )
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


def _run_client_command(args: argparse.Namespace, repository_root: Path) -> None:
    if args.endpoint is None or args.ca_file is None or args.credential_file is None:
        raise E2EError("endpoint, trusted CA, and temporary credential inputs are required")
    result_file = args.result
    if result_file is None and args.output is not None:
        result_file = args.output / "scenario-result.json"
    if result_file is None:
        raise E2EError("scenario result path is required")
    run_client(
        args.endpoint, args.ca_file, args.credential_file, args.run_id, result_file,
        root=repository_root,
    )
    print(json.dumps({"status": "passed", "result": result_file.name}))


COMMAND_HANDLERS = {
    "resolve-source": _resolve_source_command,
    "fetch": _fetch_command,
    "validate-report": _validate_report_command,
    "failure-report": _failure_report_command,
    "run-client": _run_client_command,
}


def _dispatch_command(args: argparse.Namespace, repository_root: Path) -> None:
    COMMAND_HANDLERS[args.command](args, repository_root)


def main(argv: list[str] | None = None) -> int:
    args = _argument_parser().parse_args(argv)
    repository_root = Path(__file__).resolve().parents[2]
    try:
        _dispatch_command(args, repository_root)
        return 0
    except (E2EError, OSError, zipfile.BadZipFile) as failure:
        print(f"J59.3 artifact verification failed: {failure}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
