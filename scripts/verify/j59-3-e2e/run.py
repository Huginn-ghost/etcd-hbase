#!/usr/bin/env python3
"""Exercise the verified J59.1 package and a local image built from that package."""

from __future__ import annotations

import argparse
import errno
import json
import os
from pathlib import Path, PurePosixPath
import re
import secrets
import shutil
import signal
import socket
import ssl
import stat
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass


SCRIPT = Path(__file__).resolve()
ROOT = SCRIPT.parents[3]
sys.path.insert(0, str(ROOT / "scripts" / "verify"))
import j59_3_e2e as verify
import build_process


FIXTURE_DIR = ROOT / "scripts" / "verify" / "j59-3-e2e"
PACKAGE_ENDPOINTS = ("https://127.0.0.1:23791", "https://127.0.0.1:23792")
IMAGE_SECRET_ROOT = "/run/secrets/etcd-hbase"
SERVICE_UID = 65532
SERVICE_GID = 65532
STARTUP_TIMEOUT_SECONDS = 360
SHUTDOWN_TIMEOUT_SECONDS = 45
OWNER_INSTANCE_IDS = ("j59-owner-1", "j59-owner-2")
OWNER_FORWARDING_PORTS = (23891, 23892)
MAX_HBASE_DIAGNOSTIC_BYTES = 512 * 1024
MAX_COMMAND_DIAGNOSTIC_BYTES = 64 * 1024
MAX_CONTAINER_LOG_LINES = 1000
HBASE_JAVA21_OPTIONS = (
    "--add-exports=java.base/jdk.internal.misc=ALL-UNNAMED "
    "--add-opens=java.base/java.nio=ALL-UNNAMED "
    "--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED"
)
IO_FAILURE_CLASSES = {
    errno.EACCES: "io-permission",
    errno.EPERM: "io-permission",
    errno.ENOENT: "io-not-found",
    errno.ENOTDIR: "io-not-directory",
    errno.EISDIR: "io-is-directory",
    errno.ENOSPC: "io-no-space",
    errno.EROFS: "io-read-only",
    errno.EMFILE: "io-descriptor-limit",
    errno.ENFILE: "io-descriptor-limit",
    errno.EIO: "io-device",
    errno.EPIPE: "io-pipe",
    errno.EEXIST: "io-already-exists",
    errno.EBUSY: "io-busy",
    errno.EINVAL: "io-invalid-operation",
    errno.ENAMETOOLONG: "io-name-too-long",
    errno.EXDEV: "io-cross-device",
}
JAVA_FAILURE_CLASSES = frozenset({
    "java-authentication", "java-permission", "java-timeout", "java-io",
    "java-state", "java-class-not-found", "java-no-such-method", "java-no-such-field",
    "java-incompatible-class-change", "java-verify", "java-unsupported-version",
    "java-class-initialization", "java-class-format", "java-bootstrap", "java-native-link",
    "java-linkage", "java-other",
})
HBASE_FAILURE_CATEGORIES = (
    (re.compile(r"\b(?:MasterNotRunningException|PleaseHoldException|ServerNotRunningYetException)\b"),
     "hbase-master-unavailable"),
    (re.compile(r"\b(?:NoServerForRegionException|NotServingRegionException|"
                r"RegionServerNotOnlineException|RegionOfflineException)\b"),
     "hbase-regionserver-unavailable"),
    (re.compile(r"\*{5} ABORTING region server\b"), "hbase-regionserver-aborted"),
    (re.compile(r"\b(?:RetriesExhaustedException|CallTimeoutException|"
                r"SocketTimeoutException|TimeoutException)\b"), "hbase-rpc-timeout"),
    (re.compile(r"\b(?:AccessDeniedException|AccessControlException)\b"),
     "hbase-permission-denied"),
    (re.compile(r"\b(?:TableExistsException|TableNotFoundException)\b"), "hbase-table-state"),
    (re.compile(r"\b(?:KeeperException|ConnectionLossException|SessionExpiredException)\b"),
     "zookeeper-unavailable"),
    (re.compile(r"\bOutOfMemoryError\b"), "jvm-resource-exhausted"),
    (re.compile(r"\bIOException\b"), "hbase-io"),
)


def _java_tool_options(
    krb5_config: Path | str, *, diagnose_exceptions: bool = False,
) -> str:
    return (
        f"-Djava.security.krb5.conf={krb5_config} "
        "-Dzookeeper.registry.async.get.timeout=30000 "
        f"{'-Xlog:exceptions=info ' if diagnose_exceptions else ''}"
        f"{HBASE_JAVA21_OPTIONS}"
    )


def _normalize_j59_configuration(
        configuration: dict[str, object]) -> dict[str, object]:
    salt_profiles = configuration.get("salt_profiles")
    if not isinstance(salt_profiles, list) or len(salt_profiles) != 1:
        raise FixtureError("J59.3 configuration must contain one salt profile")
    salt_profile = salt_profiles[0]
    if not isinstance(salt_profile, dict):
        raise FixtureError("J59.3 salt-profile configuration is invalid")
    salt_profile.update({
        "id": "j59-two-buckets",
        "bucket_count": 2,
        "split_keys_hex": ["0001"],
    })
    groups = configuration["table_groups"]
    if not isinstance(groups, list) or not groups:
        raise FixtureError("J59.3 configuration contains no table group")
    group = groups[0]
    if not isinstance(group, dict):
        raise FixtureError("J59.3 table group configuration is invalid")
    group["salt_profile_id"] = "j59-two-buckets"
    authentication = configuration.get("authentication")
    if isinstance(authentication, dict):
        authentication["session_slots"] = 64
        authentication["maximum_identity_containers"] = 64
        auth_control = authentication.get("auth_control")
        if not isinstance(auth_control, dict):
            raise FixtureError("J59.3 auth-control configuration is invalid")
        auth_control["salt_profile_id"] = "j59-two-buckets"
    system_table = group.get("system_table")
    if not isinstance(system_table, dict):
        raise FixtureError("J59.3 system-table configuration is invalid")
    system_table["split_keys_hex"] = ["0001"]
    history_candidates = group.get("history_candidates")
    if not isinstance(history_candidates, list):
        raise FixtureError("J59.3 history candidates are invalid")
    for candidate in history_candidates:
        tables = candidate.get("tables") if isinstance(candidate, dict) else None
        if not isinstance(tables, list):
            raise FixtureError("J59.3 history candidate tables are invalid")
        for table in tables:
            if not isinstance(table, dict):
                raise FixtureError("J59.3 history table configuration is invalid")
            table["split_keys_hex"] = ["0001"]
    if not isinstance(system_table.get("record_categories"), list):
        raise FixtureError("J59.3 system-table categories are invalid")
    return configuration


class FixtureError(RuntimeError):
    """Raised when an actual package or secure service lifecycle step fails."""


class FixtureCommandStartError(FixtureError):
    """Raised when a fixture command cannot be started."""


class FixtureCommandError(FixtureError):
    """Raised when a private command cannot be prepared or completed."""


class FixtureCommandTimeoutError(FixtureError):
    """Raised when a fixture command exceeds its bounded timeout."""


class FixtureCommandExitError(FixtureError):
    """Raised when a fixture command returns a failure status."""

    def __init__(self, message: str, failure_class: str = "command-exit",
                 failure_detail: str | None = None,
                 failure_cause_category: str | None = None,
                 failure_hbase_state: str | None = None,
                 failure_java_exception: str | None = None,
                 failure_missing_java_class: str | None = None,
                 failure_command_category: str | None = None):
        super().__init__(message)
        self.failure_class = failure_class
        self.failure_detail = failure_detail
        self.failure_cause_category = failure_cause_category
        self.failure_hbase_state = failure_hbase_state
        self.failure_java_exception = failure_java_exception
        self.failure_missing_java_class = failure_missing_java_class
        self.failure_command_category = failure_command_category


class FixtureCleanupError(FixtureError):
    """Identify one allowlisted cleanup operation without exposing its cause."""

    def __init__(self, operation: str):
        super().__init__("owned fixture cleanup did not complete")
        self.failure_detail = f"j59-3-fixture:cleanup.{operation}"


class FixtureStageError(FixtureError):
    """Attach one allowlisted stage to an otherwise unspecified fixture failure."""

    def __init__(self, message: str, failure_detail: str,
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
                 failure_package_io_detail: str | None = None):
        super().__init__(message)
        self.failure_detail = failure_detail
        self.failure_package_category = failure_package_category
        self.failure_package_exit_code = failure_package_exit_code
        self.failure_package_missing_class = failure_package_missing_class
        self.failure_package_resource = failure_package_resource
        self.failure_package_exception_class = failure_package_exception_class
        self.failure_package_hbase_action = failure_package_hbase_action
        self.failure_package_hbase_table = failure_package_hbase_table
        self.failure_package_linkage_member = failure_package_linkage_member
        self.failure_package_linkage_detail = failure_package_linkage_detail
        self.failure_package_io_category = failure_package_io_category
        self.failure_package_io_detail = failure_package_io_detail


@dataclass
class RunningService:
    name: str
    endpoint: str
    process: subprocess.Popen[bytes]
    log: object
    log_offset: int | None


@dataclass
class RebuildEvidence:
    package_endpoint: str | None = None
    image_endpoint: str | None = None


@dataclass
class FixtureFailure(Exception):
    stage: str
    error: BaseException
    cleanup_detail: str | None = None

    def __str__(self) -> str:
        return f"fixture failed at {self.stage}"


class SecureRuntimeFixture:
    def __init__(self, workspace: Path, runtime_root: Path, candidate_sha: str,
                 provenance_path: Path):
        self.failure_stage = "fixture-initialization"
        self.workspace = workspace
        self.runtime_root = runtime_root
        self.candidate_sha = candidate_sha
        self.provenance_path = provenance_path
        self.logs = workspace / "private-logs"
        self.services: dict[str, RunningService] = {}
        self.containers: set[str] = set()
        self.image_tag = f"j59-3-e2e:{secrets.token_hex(8)}"
        self.image_id = ""
        self.run_records: list[dict[str, object]] = []
        self.rebuild_evidence = RebuildEvidence()
        self.client_cleanup_ok = True
        self.secret_password = ""
        self.client_password = ""
        self.client_principal = ""
        self.image_secret_owner_changed = False
        self.trust_domain = ""
        self.cluster_id = ""
        self.table_group_cluster_id = ""
        self.fixture_process: subprocess.Popen[bytes] | None = None
        self.fixture_log = None
        self.fixture_ready: Path | None = None
        self.hbase_diagnostic_offset: int | None = None
        self.fixture_root = workspace / "hbase-fixture"
        self.package_secrets = workspace / "package-secrets"
        self.image_secrets = workspace / "image-secrets"
        self.config_dir = workspace / "configs"
        self.helper_classes = workspace / "fixture-classes"
        self.fixture_classpath = ""
        self.image_built = False
        self.host_secret_link_created = False
        self.host_secret_parent_created = False

    def execute(self) -> dict[str, object]:
        steps = (
            ("fixture-paths", self._prepare_paths),
            ("fixture-dependencies", self._resolve_fixture_dependencies),
            ("fixture-compile", self._compile_fixtures),
            ("hbase-start", self._start_hbase),
            ("secure-configuration", self._prepare_configs_and_secrets),
            ("table-initialization", self._initialize_real_tables),
            ("auth-registry", self._initialize_auth_registry),
            ("package-runtime", self._exercise_package_instances),
            ("image-build", self._build_runtime_image),
            ("image-runtime", self._exercise_image_instances),
            ("hbase-shutdown", self._stop_hbase),
        )
        with build_process.termination_is_exception():
            try:
                for stage, operation in steps:
                    self.failure_stage = stage
                    operation()
                self.failure_stage = "report-validation"
                report = self._build_report()
            except BaseException as original:
                stage = self.failure_stage
                cleanup_failure = self._cleanup_owned_resources()
                raise FixtureFailure(
                    stage, original,
                    cleanup_failure.failure_detail if cleanup_failure is not None else None,
                ) from original
            cleanup_failure = self._cleanup_owned_resources()
        if cleanup_failure is not None:
            self.failure_stage = "cleanup"
            raise cleanup_failure
        self.failure_stage = "report-validation"
        return report

    def _cleanup_owned_resources(self) -> FixtureCleanupError | None:
        """Attempt every owned release and retain the first safe cleanup failure."""
        failures: list[FixtureCleanupError] = []
        for name, operation in (
            ("services", self._stop_all_services),
            ("hbase", self._stop_hbase),
            ("image", self._remove_image),
            ("secret-link", self._remove_host_secret_link),
            ("secret-ownership", self._restore_image_secret_ownership),
        ):
            try:
                operation()
            except Exception:
                failures.append(FixtureCleanupError(name))
        return failures[0] if failures else None

    def _prepare_paths(self) -> None:
        self.workspace.mkdir(parents=True, exist_ok=False)
        self.workspace.chmod(0o755)
        self.logs.mkdir(mode=0o700)
        self.fixture_root.mkdir(mode=0o755)
        self.package_secrets.mkdir(mode=0o700)
        self.image_secrets.mkdir(mode=0o755)
        self.config_dir.mkdir(mode=0o755)
        self.helper_classes.mkdir(mode=0o755)
        runtime = self.runtime_root / "runtime"
        if not runtime.is_dir() or not (runtime / "etcd-hbase").is_file():
            raise FixtureError("verified runtime package is unavailable")
        if (runtime / "etcd-hbase").is_symlink():
            raise FixtureError("verified runtime launcher is unsafe")

    def _resolve_fixture_dependencies(self) -> None:
        classpath_file = self.workspace / "fixture.classpath"
        command = [
            str(ROOT / "scripts" / "dev" / "mvn21.sh"), "--batch-mode", "--no-transfer-progress",
            "-f", str(FIXTURE_DIR / "pom.xml"), "dependency:build-classpath",
            f"-Dmdep.outputFile={classpath_file}", "-Dmdep.includeScope=runtime",
        ]
        self._run_private(
            command, "HBase fixture dependency resolution", timeout=900,
            classify_maven=True,
        )
        if not classpath_file.is_file() or not classpath_file.read_text(encoding="utf-8").strip():
            raise FixtureError("locked HBase fixture dependencies are unavailable")
        self.fixture_classpath = classpath_file.read_text(encoding="utf-8").strip()

    def _compile_fixtures(self) -> None:
        source = FIXTURE_DIR / "SecureMiniCluster.java"
        self.failure_stage = "secure-hbase-fixture-compile"
        self._run_private([
            "javac", "--release", "21", "-XDrawDiagnostics", "-Xmaxerrs", "20",
            "-cp", self.fixture_classpath,
            "-d", str(self.helper_classes), str(source),
        ], "secure HBase fixture compilation", timeout=180, classify_javac=True)
        self.failure_stage = "published-runtime-classpath"
        artifact_classpath = self._artifact_classpath()
        runtime_classpath = self._published_runtime_first_classpath(artifact_classpath)
        self.failure_stage = "published-runtime-fixture-compile"
        self._run_private([
            "javac", "--release", "21", "-XDrawDiagnostics", "-Xmaxerrs", "20", "-cp",
            runtime_classpath,
            "-d", str(self.helper_classes), str(FIXTURE_DIR / "InitializeFixture.java"),
        ], "published runtime fixture compilation", timeout=180, classify_javac=True)

    def _published_runtime_first_classpath(self, artifact_classpath: str) -> str:
        """Keep shared dependencies from the package under test ahead of fixture-only jars."""
        return os.pathsep.join((artifact_classpath, self.fixture_classpath))

    def _artifact_classpath(self) -> str:
        runtime = self.runtime_root / "runtime"
        entries = (runtime / "classpath.txt").read_text(encoding="utf-8").strip().split(os.pathsep)
        paths = []
        for entry in entries:
            relative = PurePosixPath(entry)
            if relative.is_absolute() or ".." in relative.parts:
                raise FixtureError("published runtime classpath contains an unsafe path")
            jar = runtime.joinpath(*relative.parts)
            if not jar.is_file() or jar.is_symlink():
                raise FixtureError("published runtime classpath entry is missing")
            paths.append(str(jar))
        if not paths:
            raise FixtureError("published runtime classpath is empty")
        return os.pathsep.join(paths)

    def _start_hbase(self) -> None:
        ready = self.fixture_root / "ready.properties"
        log = (self.logs / "secure-hbase-fixture.log").open("wb")
        command = [
            "java", "-cp", os.pathsep.join((str(self.helper_classes), self.fixture_classpath)),
            "SecureMiniCluster", str(self.fixture_root), str(ready),
        ]
        try:
            self.fixture_process = subprocess.Popen(
                command, cwd=ROOT, stdin=subprocess.PIPE, stdout=log, stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        except OSError as failure:
            log.close()
            raise FixtureError("real secure HBase fixture could not start") from failure
        self.fixture_log = log
        self.fixture_ready = ready
        deadline = time.monotonic() + STARTUP_TIMEOUT_SECONDS
        while time.monotonic() < deadline:
            if ready.is_file():
                self.hbase_diagnostic_offset = _private_log_offset(log)
                return
            if self.fixture_process.poll() is not None:
                break
            time.sleep(1)
        raise FixtureError("real secure HBase and Kerberos fixture did not become ready")

    def _prepare_configs_and_secrets(self) -> None:
        values = _read_properties(self.fixture_ready)
        self.secret_password = _required(values, "service_password")
        self.client_password = _required(values, "user_password")
        self.client_principal = _required(values, "user_principal")
        self.cluster_id = _required(values, "hbase_cluster_id")
        port = int(_required(values, "hbase_client_port"))
        if port < 1 or port > 65535:
            raise FixtureError("secure HBase fixture returned an invalid client port")
        namespace = "j59e2e_" + secrets.token_hex(4)
        self.trust_domain = "j59e2e-" + secrets.token_hex(4)
        credential_key = secrets.token_bytes(32)
        self._copy_secrets(values, credential_key)
        self._make_host_secret_link()
        initialization = self._secure_initialization(values, namespace)
        init_path = self.config_dir / "secure-initialize.json"
        _write_json(init_path, initialization, 0o644)
        for index, endpoint in enumerate(PACKAGE_ENDPOINTS):
            _write_json(self._config_path(endpoint), self._server_config(
                values, endpoint, namespace, self.trust_domain,
            ), 0o644)
            _write_json(self._activation_path(endpoint), self._activation(index + 1), 0o644)
            image_config = self._server_config(
                values, endpoint, namespace, self.trust_domain,
            )
            _write_json(self.image_secrets / f"server-{index + 1}.json", image_config, 0o644)
            _write_json(self.image_secrets / f"activation-{index + 1}.json",
                        self._activation(index + 3), 0o644)
        self._make_image_secrets_private()

    def _copy_secrets(self, values: dict[str, str], credential_key: bytes) -> None:
        for secret_root in (self.package_secrets, self.image_secrets):
            (secret_root / "tls").mkdir(mode=0o755)
            (secret_root / "bootstrap").mkdir(mode=0o755)
            (secret_root / "users").mkdir(mode=0o755)
            (secret_root / "keytabs").mkdir(mode=0o755)
            shutil.copyfile(_required(values, "hbase_site"), secret_root / "hbase-site.xml")
            shutil.copyfile(_required(values, "krb5_conf"), secret_root / "krb5.conf")
            shutil.copyfile(_required(values, "auth_control_keytab"),
                            secret_root / "keytabs" / "authcontrol.keytab")
            shutil.copyfile(_required(values, "background_keytab"),
                            secret_root / "keytabs" / "background.keytab")
            _write_private(secret_root / "bootstrap" / "service-identity",
                           _required(values, "service_principal") + "\n" + self.secret_password)
            _write_private(secret_root / "users" / "quickstart-user",
                           self.client_principal + "\n" + self.client_password)
            _write_private(secret_root / "credential.key", credential_key)
        _create_tls_files(self.package_secrets / "tls")
        shutil.copyfile(self.package_secrets / "tls" / "server.crt",
                        self.image_secrets / "tls" / "server.crt")
        shutil.copyfile(self.package_secrets / "tls" / "server.key",
                        self.image_secrets / "tls" / "server.key")
        shutil.copyfile(self.package_secrets / "tls" / "ca.crt",
                        self.image_secrets / "tls" / "ca.crt")
        for index in (1, 2):
            for suffix in ("crt", "key"):
                shutil.copyfile(
                    self.package_secrets / "tls" / f"owner-{index}.{suffix}",
                    self.image_secrets / "tls" / f"owner-{index}.{suffix}",
                )
        for secret_root in (self.package_secrets, self.image_secrets):
            for private_file in _private_files(secret_root):
                private_file.chmod(0o600)
            for public_file in (
                secret_root / "tls" / "server.crt",
                secret_root / "tls" / "ca.crt",
                secret_root / "tls" / "owner-1.crt",
                secret_root / "tls" / "owner-2.crt",
            ):
                public_file.chmod(0o644)

    def _secure_initialization(self, values: dict[str, str], namespace: str) -> dict[str, object]:
        secure = _read_json(ROOT / "config" / "examples" / "j59" / "secure-server.json")
        initialization = {key: secure[key] for key in (
            "schema_version", "hbase_profiles", "salt_profiles", "table_groups",
        )}
        profile = initialization["hbase_profiles"][0]
        profile.update({
            "id": "secure-hbase",
            "quorum": _required(values, "hbase_quorum"),
            "client_port": int(_required(values, "hbase_client_port")),
            "namespace": namespace,
            "authentication_mode": "CREDENTIAL_REFERENCE",
            "credential_reference": "secret://bootstrap/service-identity",
        })
        group = initialization["table_groups"][0]
        group.update({"hbase_profile_id": "secure-hbase", "identity_provider_id": "hbase"})
        return _normalize_j59_configuration(initialization)

    def _server_config(self, values: dict[str, str], endpoint: str, namespace: str,
                       trust_domain: str) -> dict[str, object]:
        config = _read_json(ROOT / "config" / "examples" / "j59" / "secure-server.json")
        profile = config["hbase_profiles"][0]
        profile.update({
            "quorum": _required(values, "hbase_quorum"),
            "client_port": int(_required(values, "hbase_client_port")),
            "namespace": namespace,
        })
        config["resources"]["max_concurrent_requests"] = 64
        config["resources"]["max_scanners_per_table"] = 32
        config["listeners"][0]["port"] = urlsplit_port(endpoint)
        config["listeners"][0]["tls"].update({
            "certificate_file": f"{IMAGE_SECRET_ROOT}/tls/server.crt",
            "private_key_file": f"{IMAGE_SECRET_ROOT}/tls/server.key",
        })
        authentication = config["authentication"]
        authentication["trust_domain"] = trust_domain
        authentication["secret_directory"] = IMAGE_SECRET_ROOT
        auth_control = authentication["auth_control"]
        auth_control["identity"].update({
            "principal": _required(values, "auth_control_principal"),
            "credential_reference": "secret://keytabs/authcontrol.keytab",
        })
        for client_profile in authentication["client_profiles"]:
            client_profile.update({
                "cluster_id": self.cluster_id,
                "hbase_site_file": f"{IMAGE_SECRET_ROOT}/hbase-site.xml",
            })
        endpoint_profile = authentication["client_profiles"][0]
        endpoint_profile["credential_versions"][0].update({
            "principal": self.client_principal,
            "credential_reference": "secret://users/quickstart-user",
        })
        background = authentication["background_identities"][0]["identity"]
        background.update({
            "principal": _required(values, "background_principal"),
            "credential_reference": "secret://keytabs/background.keytab",
        })
        return _normalize_j59_configuration(config)

    def _activation(self, member_id: int) -> dict[str, object]:
        activation = _read_json(ROOT / "config" / "examples" / "m4" / "activation.json")
        activation["member_id"] = str(member_id)
        slot = (member_id - 1) % len(OWNER_INSTANCE_IDS)
        peer_base = member_id - slot
        activation["owner_instance_id"] = OWNER_INSTANCE_IDS[slot]
        activation["owner_forwarding"] = {
            "bind_host": "127.0.0.1",
            "port": OWNER_FORWARDING_PORTS[slot],
            "certificate_file": f"{IMAGE_SECRET_ROOT}/tls/owner-{slot + 1}.crt",
            "private_key_file": f"{IMAGE_SECRET_ROOT}/tls/owner-{slot + 1}.key",
            "trusted_ca_file": f"{IMAGE_SECRET_ROOT}/tls/ca.crt",
            "peers": [
                {
                    "instance_id": owner_instance_id,
                    "host": "127.0.0.1",
                    "port": owner_port,
                    "peer_identity": owner_instance_id,
                    "member_id": str(peer_base + index),
                }
                for index, (owner_instance_id, owner_port) in enumerate(
                    zip(OWNER_INSTANCE_IDS, OWNER_FORWARDING_PORTS),
                )
            ],
        }
        return activation

    def _initialize_real_tables(self) -> None:
        completion = self.workspace / "tables-initialized"
        self.failure_stage = "table-initialization-readiness"
        values = _read_properties(self.fixture_ready)
        site = Path(_required(values, "hbase_site"))
        admin_keytab = Path(_required(values, "admin_keytab"))
        self.failure_stage = "table-initialization-classpath"
        artifact_classpath = self._artifact_classpath()
        self.failure_stage = "table-initialization-command-prepare"
        runtime_classpath = self._published_runtime_first_classpath(artifact_classpath)
        command = [
            "java", "-cp", os.pathsep.join((str(self.helper_classes), runtime_classpath)),
            "InitializeFixture", str(self.config_dir / "secure-initialize.json"), str(site),
            _required(values, "admin_principal"), str(admin_keytab), "auth-control", str(completion),
            self.client_principal, _required(values, "service_principal"),
            _required(values, "auth_control_principal"), _required(values, "background_principal"),
            self.trust_domain,
        ]
        krb5 = Path(_required(values, "krb5_conf"))
        failure_marker = self.workspace / "table-initialization.failure-class"
        failure_marker.unlink(missing_ok=True)
        command.append(str(failure_marker))
        self.failure_stage = "table-initialization-command-execution"
        hbase_log = self.logs / "secure-hbase-fixture.log"
        hbase_log_offset = self.hbase_diagnostic_offset
        try:
            self._run_private(
                command, "secure HBase table initialization", timeout=300, krb5=krb5,
                failure_marker=failure_marker,
            )
        except FixtureCommandExitError as failure:
            if failure.failure_class == "java-timeout":
                (failure.failure_cause_category, failure.failure_java_exception,
                 failure.failure_missing_java_class) = (
                    _hbase_log_failure_diagnostics(
                        hbase_log, hbase_log_offset,
                    )
                )
            raise
        self.failure_stage = "table-initialization-completion"
        try:
            self.table_group_cluster_id = completion.read_text(encoding="ascii").strip()
        except OSError as failure:
            raise FixtureError("secure HBase table initialization did not complete") from failure
        if not re.fullmatch(r"[1-9][0-9]{0,19}", self.table_group_cluster_id):
            raise FixtureError("secure HBase table initialization returned an invalid cluster ID")
        self.failure_stage = "table-initialization-inventory"
        inventory = {
            "groups": [{
                "configuration_file": str(self._config_path(PACKAGE_ENDPOINTS[0]).resolve()),
                "table_group_id": "local",
                "cluster_id": self.table_group_cluster_id,
                "enabled": True,
            }],
        }
        _write_json(self.config_dir / "inventory.json", inventory, 0o644)

    def _initialize_auth_registry(self) -> None:
        command = [
            "java", "-cp", self._artifact_classpath(), "io.etcdhbase.server.AuthRegistryAdminCommand",
        ]
        options = [
            "--config", str(self._config_path(PACKAGE_ENDPOINTS[0])),
            "--m3-config", str(self._activation_path(PACKAGE_ENDPOINTS[0])),
            "--inventory", str(self.config_dir / "inventory.json"),
        ]
        krb5 = self.package_secrets / "krb5.conf"
        command.extend(("initialize", *options))
        plan_command = [*command[:4], "plan", *options]
        hbase_log = self.logs / "secure-hbase-fixture.log"
        fixture_log = getattr(self, "fixture_log", None)
        hbase_log_offset = (
            _private_log_offset(fixture_log)
            if hasattr(fixture_log, "fileno") else None
        )
        try:
            self._run_private(
                command, "published runtime authentication registry initialization", timeout=180,
                krb5=krb5, classify_auth_registry=True,
            )
        except FixtureCommandExitError as failure:
            self._classify_auth_registry_failure(
                failure, plan_command, krb5, hbase_log, hbase_log_offset,
            )
            raise

    def _classify_auth_registry_failure(
        self, failure: FixtureCommandExitError, plan_command: list[str], krb5: Path,
        hbase_log: Path, hbase_log_offset: int | None,
    ) -> None:
        if failure.failure_command_category != "auth-registry-input-or-backend-unavailable":
            return
        try:
            self._run_private(
                plan_command, "published authentication registry read-only plan", timeout=180,
                krb5=krb5, classify_auth_registry=True,
            )
        except FixtureCommandExitError:
            failure.failure_command_category = "auth-registry-plan-failed"
            return
        except FixtureError:
            return
        hbase_category = _hbase_log_failure_category(hbase_log, hbase_log_offset)
        failure.failure_command_category = _auth_registry_hbase_failure_category(
            "auth-registry-backend-unavailable", hbase_category,
        )

    def _exercise_package_instances(self) -> None:
        for endpoint in PACKAGE_ENDPOINTS:
            self._start_package(endpoint)
        self._record_client_runs("package", PACKAGE_ENDPOINTS, phase="initial")
        first = PACKAGE_ENDPOINTS[0]
        self._stop_package(first)
        time.sleep(7)
        self._start_package(first)
        self._record_client_runs("package", (first,), phase="rebuild")
        self.rebuild_evidence.package_endpoint = first
        for endpoint in PACKAGE_ENDPOINTS:
            self._stop_package(endpoint)
        time.sleep(7)

    def _start_package(self, endpoint: str) -> None:
        for attempt in range(3):
            try:
                self._start_package_once(endpoint)
                return
            except FixtureStageError as failure:
                service = self.services.pop(endpoint, None)
                if service is not None:
                    service.log.close()
                retryable = (
                    attempt < 2
                    and failure.failure_package_category == "package.io"
                    and (
                        failure.failure_package_io_category == "hbase-initialization"
                        or "ClientCnxn$EndOfStreamException" in
                            str(failure.failure_package_exception_class)
                    )
                )
                if not retryable:
                    raise
                time.sleep(3 * (attempt + 1))
        raise AssertionError("package startup retry loop did not terminate")

    def _start_package_once(self, endpoint: str) -> None:
        runtime = self.runtime_root / "runtime"
        binary = runtime / "etcd-hbase"
        log_path = self.logs / f"package-{urlsplit_port(endpoint)}.log"
        log = log_path.open("ab")
        log_offset = _private_log_offset(log)
        environment = dict(os.environ)
        environment["JAVA_TOOL_OPTIONS"] = _java_tool_options(
            self.package_secrets / "krb5.conf",
        )
        command = [str(binary), "--config", str(self._config_path(endpoint)),
                   "--m3-config", str(self._activation_path(endpoint))]
        process = self._start_process(command, runtime, environment, log, "published package")
        self.services[endpoint] = RunningService(
            f"package-{urlsplit_port(endpoint)}", endpoint, process, log, log_offset,
        )
        try:
            self._wait_for_tls(endpoint, process, log_offset=log_offset)
        except FixtureError as failure:
            if isinstance(failure, FixtureStageError):
                raise
            raise FixtureStageError(
                "published package failed before data readiness",
                "j59-3-fixture:package.startup",
            ) from failure

    def _stop_package(self, endpoint: str) -> None:
        service = self.services.get(endpoint)
        if service is None:
            raise FixtureError("published package process is not running")
        self._stop_process(
            service.process, service.log, "published package",
            label_suffix=service.name, require_graceful=True,
        )
        if _port_accepts_tls(endpoint, self._ca_file()):
            raise FixtureError("published package listener remained open after shutdown")
        self.services.pop(endpoint, None)

    def _build_runtime_image(self) -> None:
        context = self.runtime_root / "runtime"
        command = ["docker", "build", "--pull=false", "--tag", self.image_tag,
                   "--file", str(ROOT / "server" / "src" / "main" / "docker" / "Dockerfile.m0"),
                   str(context)]
        self._run_private(command, "image build from the pinned published package", timeout=900)
        inspected = self._run_output(["docker", "image", "inspect", "--format", "{{.Id}}", self.image_tag],
                                     "immutable image identity lookup", timeout=30)
        self.image_id = inspected.strip()
        if len(self.image_id) != 71 or not self.image_id.startswith("sha256:"):
            raise FixtureError("rebuilt runtime image has no immutable image ID")
        verify.SHA256.fullmatch(self.image_id.removeprefix("sha256:")) or self._fail("invalid image identity")
        self.image_built = True

    def _exercise_image_instances(self) -> None:
        for index, endpoint in enumerate(PACKAGE_ENDPOINTS, start=1):
            self.failure_stage = f"image-start-{index}-launch"
            self._start_image(index, endpoint)
        self.failure_stage = "image-client-initial"
        self._record_client_runs("image", PACKAGE_ENDPOINTS, phase="initial")
        first = PACKAGE_ENDPOINTS[0]
        self.failure_stage = "image-stop-first"
        self._stop_image(1)
        time.sleep(7)
        self.failure_stage = "image-recreate"
        self._start_image(1, first)
        self.failure_stage = "image-client-rebuild"
        self._record_client_runs("image", (first,), phase="rebuild")
        self.rebuild_evidence.image_endpoint = first
        self.failure_stage = "image-shutdown-first"
        self._stop_image(1)
        self.failure_stage = "image-shutdown-second"
        self._stop_image(2)

    def _start_image(self, index: int, endpoint: str) -> None:
        name = f"j59-3-e2e-{secrets.token_hex(6)}"
        self.containers.add(name)
        command = [
            "docker", "run", "--detach", "--name", name, "--network", "host", "--read-only",
            "--user", f"{SERVICE_UID}:{SERVICE_GID}", "--security-opt", "no-new-privileges:true",
            "--cap-drop=ALL", "--pids-limit", "128", "--memory", "1g",
            "--tmpfs", "/tmp:rw,noexec,nosuid,size=64m",
            "--env", "JAVA_TOOL_OPTIONS=" + _java_tool_options(
                f"{IMAGE_SECRET_ROOT}/krb5.conf",
                diagnose_exceptions=True,
            ),
            "--mount", f"type=bind,src={self.image_secrets},dst={IMAGE_SECRET_ROOT},readonly",
            self.image_id, "--config", f"{IMAGE_SECRET_ROOT}/server-{index}.json",
            "--m3-config", f"{IMAGE_SECRET_ROOT}/activation-{index}.json",
        ]
        try:
            self._run_output(command, "published runtime container startup", timeout=60)
        except FixtureError:
            self._adopt_container_after_failed_start(name)
            raise
        self.failure_stage = f"image-start-{index}-readiness"
        self._wait_for_tls(endpoint, None, container_name=name)
        setattr(self, f"_container_{index}", name)

    def _adopt_container_after_failed_start(self, name: str) -> None:
        """Release ownership only when Docker explicitly confirms the name is absent."""
        try:
            result = subprocess.run(
                ["docker", "inspect", "--format", "{{.Id}}", name],
                stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                check=False, timeout=30,
            )
        except (OSError, subprocess.SubprocessError):
            return
        if (result.returncode != 0
                and _container_is_confirmed_absent(result.stderr)):
            self.containers.discard(name)

    def _stop_image(self, index: int) -> None:
        name = getattr(self, f"_container_{index}", None)
        if not name or name not in self.containers:
            raise FixtureError("published runtime container is not running")
        running = self._run_output(["docker", "inspect", "--format", "{{.State.Running}}", name],
                                   "published runtime container state lookup", timeout=30).strip()
        if running != "true":
            raise FixtureError("published runtime container exited before graceful stop")
        self._run_output(["docker", "stop", "--time", str(SHUTDOWN_TIMEOUT_SECONDS), name],
                         "published runtime container shutdown", timeout=SHUTDOWN_TIMEOUT_SECONDS + 15)
        state = self._run_output([
            "docker", "inspect", "--format", "{{json .State}}", name,
        ], "published runtime container shutdown verification", timeout=30)
        if not _container_stopped_cleanly(state):
            raise FixtureError("published runtime container did not stop cleanly")
        self._remove_container(name)
        if _port_accepts_tls(PACKAGE_ENDPOINTS[index - 1], self._ca_file()):
            raise FixtureError("published runtime container listener remained open after shutdown")

    def _remove_container(self, name: str) -> None:
        try:
            result = subprocess.run(
                ["docker", "rm", "--force", name], stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE, check=False, timeout=30,
            )
        except (OSError, subprocess.SubprocessError) as failure:
            raise FixtureError("published runtime container removal did not complete") from failure
        if result.returncode != 0 and not _container_is_confirmed_absent(result.stderr):
            try:
                inspected = subprocess.run(
                    ["docker", "inspect", "--format", "{{.Id}}", name],
                    stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                    check=False, timeout=30,
                )
            except (OSError, subprocess.SubprocessError) as failure:
                raise FixtureError(
                    "published runtime container ownership could not be confirmed absent",
                ) from failure
            if inspected.returncode == 0:
                raise FixtureError("published runtime container could not be removed")
            if not _container_is_confirmed_absent(inspected.stderr):
                raise FixtureError("published runtime container ownership is unknown")
        self.containers.discard(name)
        for index in (1, 2):
            if getattr(self, f"_container_{index}", None) == name:
                delattr(self, f"_container_{index}")

    def _record_client_runs(
        self, target: str, endpoints: tuple[str, ...], *, phase: str,
    ) -> None:
        for endpoint in endpoints:
            credential = self.workspace / f"client-{target}-{urlsplit_port(endpoint)}-{secrets.token_hex(4)}"
            result = self.workspace / f"scenario-{target}-{urlsplit_port(endpoint)}-{secrets.token_hex(4)}.json"
            _write_private(credential, self.client_principal + "\n" + self.client_password)
            try:
                verify.run_client(
                    endpoint, self._ca_file(), credential, secrets.token_hex(16), result,
                    root=ROOT,
                )
            except verify.E2EError as failure:
                match = re.search(r"scenarios failed: ([a-z][a-z-]{0,63})", str(failure))
                if match is not None and match.group(1) in verify.REQUIRED_SCENARIOS:
                    raise FixtureStageError(
                        "pinned Go client scenario failed",
                        f"j59-3-fixture:client.scenario.{match.group(1)}",
                    ) from failure
                raise
            if credential.exists():
                self.client_cleanup_ok = False
                raise FixtureError("temporary client credential was not removed")
            evidence = verify.parse_json(result)
            if set(evidence) != {"client_version", "endpoint", "scenarios"}:
                raise FixtureError("pinned Go client returned unapproved evidence fields")
            if evidence.get("endpoint") != endpoint or evidence.get("client_version") != verify.ETCD_CLIENT_VERSION:
                raise FixtureError("pinned Go client evidence identity is invalid")
            self.run_records.append({
                "target": target,
                "endpoint": endpoint,
                "phase": phase,
                "scenarios": evidence.get("scenarios"),
            })

    def _build_report(self) -> dict[str, object]:
        provenance = verify.parse_json(self.provenance_path)
        identity = verify._validated_report_identity(provenance)
        lifecycle = [
            {"name": "dual-instance", "status": "passed"},
            {"name": "service-recreation", "status": "passed"},
            {"name": "graceful-shutdown", "status": "passed"},
            {"name": "container-stop", "status": "passed"},
            {"name": "credential-cleanup", "status": "passed"},
            {"name": "cancel-cleanup", "status": "passed"},
        ]
        report = {
            **identity,
            "status": "passed",
            "client_version": verify.ETCD_CLIENT_VERSION,
            "image_digest": self.image_id,
            "endpoints": list(PACKAGE_ENDPOINTS),
            "runs": self.run_records,
            "rebuild_evidence": {
                "package_endpoint": self.rebuild_evidence.package_endpoint,
                "image_endpoint": self.rebuild_evidence.image_endpoint,
            },
            "runtime_package": provenance["runtime_package"],
            "lifecycle": lifecycle,
        }
        if not self.client_cleanup_ok:
            raise FixtureError("temporary client credential cleanup failed")
        verify.validate_report(report, self.candidate_sha, provenance, identity)
        return report

    def _start_process(self, command: list[str], cwd: Path, environment: dict[str, str],
                      log: object, label: str) -> subprocess.Popen[bytes]:
        try:
            return subprocess.Popen(command, cwd=cwd, env=environment, stdin=subprocess.DEVNULL,
                                    stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        except OSError as failure:
            log.close()
            raise FixtureError(f"{label} could not start") from failure

    def _package_exit_category(self, endpoint: str, log_offset: int | None) -> str:
        return _package_log_failure_category(
            self.logs / f"package-{urlsplit_port(endpoint)}.log", log_offset,
        )

    def _package_missing_class(self, endpoint: str, log_offset: int | None) -> str | None:
        return _package_log_missing_class(
            self.logs / f"package-{urlsplit_port(endpoint)}.log", log_offset,
        )

    def _package_resource(self, endpoint: str, log_offset: int | None) -> str:
        return _package_log_resource(
            self.logs / f"package-{urlsplit_port(endpoint)}.log", log_offset,
        )

    def _package_exception_class(self, endpoint: str, log_offset: int | None) -> str | None:
        return _package_log_exception_class(
            self.logs / f"package-{urlsplit_port(endpoint)}.log", log_offset,
        )

    def _package_hbase_access(self, endpoint: str, log_offset: int | None) -> tuple[str | None, str | None]:
        return _package_log_hbase_access(
            self.logs / f"package-{urlsplit_port(endpoint)}.log", log_offset,
        )

    def _package_linkage_member(self, endpoint: str, log_offset: int | None) -> str | None:
        return _package_log_linkage_member(
            self.logs / f"package-{urlsplit_port(endpoint)}.log", log_offset,
        )

    def _package_linkage_detail(self, endpoint: str, log_offset: int | None) -> str | None:
        return _package_log_linkage_detail(
            self.logs / f"package-{urlsplit_port(endpoint)}.log", log_offset,
        )

    def _package_io_category(self, endpoint: str, log_offset: int | None) -> str:
        return _package_log_io_category(
            self.logs / f"package-{urlsplit_port(endpoint)}.log", log_offset,
        )

    def _package_io_detail(self, endpoint: str, log_offset: int | None) -> str | None:
        return _package_log_io_detail(
            self.logs / f"package-{urlsplit_port(endpoint)}.log", log_offset,
        )

    def _wait_for_tls(
        self, endpoint: str, process: subprocess.Popen[bytes] | None,
        *, container_name: str | None = None, log_offset: int | None = None,
    ) -> None:
        deadline = time.monotonic() + STARTUP_TIMEOUT_SECONDS
        while time.monotonic() < deadline:
            if process is not None and process.poll() is not None:
                raise FixtureStageError(
                    "published package stopped before serving TLS",
                    "j59-3-fixture:package.tls-exited",
                    self._package_exit_category(endpoint, log_offset),
                    process.returncode,
                    self._package_missing_class(endpoint, log_offset),
                    self._package_resource(endpoint, log_offset),
                    self._package_exception_class(endpoint, log_offset),
                    *self._package_hbase_access(endpoint, log_offset),
                    self._package_linkage_member(endpoint, log_offset),
                    self._package_linkage_detail(endpoint, log_offset),
                    self._package_io_category(endpoint, log_offset),
                    self._package_io_detail(endpoint, log_offset),
                )
            if container_name is not None and not self._container_is_running(container_name):
                raise self._container_runtime_failure(
                    container_name, "published runtime container stopped before serving TLS",
                    "j59-3-fixture:image.tls-exited",
                )
            if _port_accepts_tls(endpoint, self._ca_file()):
                self._await_data_readiness(endpoint, process, container_name, log_offset)
                return
            time.sleep(1)
        if container_name is not None:
            raise FixtureStageError(
                "published runtime did not accept TLS connections",
                "j59-3-fixture:image.tls-timeout",
            )
        raise FixtureStageError(
            "published runtime did not accept TLS connections",
            "j59-3-fixture:package.tls-timeout",
        )

    def _await_data_readiness(
        self, endpoint: str, process: subprocess.Popen[bytes] | None,
        container_name: str | None, log_offset: int | None,
    ) -> None:
        deadline = time.monotonic() + STARTUP_TIMEOUT_SECONDS
        log_path = self.logs / f"package-{urlsplit_port(endpoint)}.log"
        while time.monotonic() < deadline:
            if process is not None and process.poll() is not None:
                raise FixtureStageError(
                    "published package stopped before data readiness",
                    "j59-3-fixture:package.readiness-exited",
                    self._package_exit_category(endpoint, log_offset),
                    process.returncode,
                    self._package_missing_class(endpoint, log_offset),
                    self._package_resource(endpoint, log_offset),
                    self._package_exception_class(endpoint, log_offset),
                    *self._package_hbase_access(endpoint, log_offset),
                    self._package_linkage_member(endpoint, log_offset),
                    self._package_linkage_detail(endpoint, log_offset),
                    self._package_io_category(endpoint, log_offset),
                    self._package_io_detail(endpoint, log_offset),
                )
            if container_name is not None and not self._container_is_running(container_name):
                raise self._container_runtime_failure(
                    container_name, "published runtime container stopped before data readiness",
                    "j59-3-fixture:image.readiness-exited",
                )
            ready = (
                _log_has_data_readiness(log_path, log_offset) if process is not None
                else _container_log_has_data_readiness(container_name)
            )
            if ready:
                return
            time.sleep(1)
        if container_name is not None:
            raise FixtureStageError(
                "published runtime did not report data readiness",
                "j59-3-fixture:image.readiness-timeout",
            )
        raise FixtureStageError(
            "published runtime did not report data readiness",
            "j59-3-fixture:package.readiness-timeout",
        )

    def _container_runtime_failure(
        self, name: str, message: str, failure_detail: str,
    ) -> FixtureStageError:
        log_path = self.logs / f"{name}.log"
        try:
            output = self._run_output(["docker", "logs", name],
                                      "published runtime container logs", timeout=30)
            _write_private(log_path, output)
        except FixtureError:
            pass
        try:
            exit_code_text = self._run_output(
                ["docker", "inspect", "--format", "{{.State.ExitCode}}", name],
                "published runtime container exit lookup", timeout=30,
            ).strip()
            exit_code = int(exit_code_text)
        except (FixtureError, ValueError):
            exit_code = None
        return FixtureStageError(
            message,
            failure_detail,
            _package_log_failure_category(log_path, 0),
            exit_code,
            _package_log_missing_class(log_path, 0),
            _package_log_resource(log_path, 0),
            _package_log_exception_class(log_path, 0),
            *_package_log_hbase_access(log_path, 0),
            _package_log_linkage_member(log_path, 0),
            _package_log_linkage_detail(log_path, 0),
            _package_log_io_category(log_path, 0),
            _package_log_io_detail(log_path, 0),
        )

    def _container_is_running(self, name: str) -> bool:
        try:
            return self._run_output(
                ["docker", "inspect", "--format", "{{.State.Running}}", name],
                "published runtime container state lookup", timeout=30,
            ).strip() == "true"
        except FixtureError:
            return False

    def _stop_process(
        self, process: subprocess.Popen[bytes], log: object, label: str,
        *, label_suffix: str, require_graceful: bool,
    ) -> None:
        exited_early = process.poll() is not None
        try:
            try:
                build_process.stop_group(process, grace=SHUTDOWN_TIMEOUT_SECONDS)
            except (OSError, subprocess.SubprocessError) as failure:
                if exited_early:
                    raise FixtureError(
                        f"{label} {label_suffix} exited early and its owned group could not settle",
                    ) from failure
                raise FixtureError(
                    f"{label} {label_suffix} did not complete graceful shutdown",
                ) from failure
            try:
                exit_code = process.wait(timeout=10)
            except subprocess.TimeoutExpired as failure:
                raise FixtureError(
                    f"{label} {label_suffix} owned process group did not settle",
                ) from failure
        finally:
            log.close()
        if exited_early and require_graceful:
            raise FixtureError(f"{label} {label_suffix} exited before graceful shutdown")
        if exit_code not in {0, 128 + signal.SIGTERM}:
            raise FixtureError(f"{label} {label_suffix} exited unexpectedly during shutdown")

    def _stop_all_services(self) -> None:
        failures: list[Exception] = []
        for endpoint, service in list(self.services.items()):
            try:
                self._stop_process(
                    service.process, service.log, "published package cleanup",
                    label_suffix=service.name, require_graceful=False,
                )
            except (FixtureError, OSError, subprocess.SubprocessError) as failure:
                failures.append(failure)
            else:
                self.services.pop(endpoint, None)
        for name in tuple(self.containers):
            try:
                self._remove_container(name)
            except (FixtureError, OSError, subprocess.SubprocessError) as failure:
                failures.append(failure)
        if failures:
            raise FixtureError("owned service cleanup did not complete") from failures[0]

    def _stop_hbase(self) -> None:
        process = self.fixture_process
        if process is None:
            return
        if process.poll() is not None or process.stdin is None:
            try:
                _terminate_fixture_process(process)
            finally:
                self._close_fixture_log()
            raise FixtureError("secure HBase fixture stopped before graceful cleanup")
        try:
            process.stdin.write(b"STOP\n")
            process.stdin.flush()
            exit_code = process.wait(timeout=SHUTDOWN_TIMEOUT_SECONDS)
        except (BrokenPipeError, OSError, subprocess.TimeoutExpired) as failure:
            _terminate_fixture_process(process)
            self._close_fixture_log()
            raise FixtureError("secure HBase fixture did not stop cleanly") from failure
        if process.stdin is not None:
            process.stdin.close()
        self._close_fixture_log()
        if exit_code != 0:
            raise FixtureError("secure HBase fixture did not stop cleanly")
        self.fixture_process = None

    def _close_fixture_log(self) -> None:
        if self.fixture_log is not None:
            self.fixture_log.close()
            self.fixture_log = None

    def _remove_image(self) -> None:
        if self.image_built:
            try:
                result = subprocess.run(
                    ["docker", "image", "rm", self.image_tag], stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL, check=False, timeout=60,
                )
            except (OSError, subprocess.SubprocessError) as failure:
                raise FixtureError("rebuilt runtime image removal did not complete") from failure
            if result.returncode != 0:
                raise FixtureError("rebuilt runtime image could not be removed")
            self.image_built = False

    def _make_image_secrets_private(self) -> None:
        for path in self.image_secrets.rglob("*"):
            if path.is_dir():
                path.chmod(0o755)
                continue
            if path.suffix in {".crt"}:
                path.chmod(0o644)
                continue
            path.chmod(0o600)
        self.image_secret_owner_changed = True
        self._run_private(["sudo", "chown", "-R", f"{SERVICE_UID}:{SERVICE_GID}",
                           str(self.image_secrets)], "container secret ownership", timeout=30)

    def _restore_image_secret_ownership(self) -> None:
        if not self.image_secret_owner_changed:
            return
        if self.image_secrets.is_symlink():
            raise FixtureError("temporary image secret directory is unsafe")
        if not self.image_secrets.exists():
            self.image_secret_owner_changed = False
            return
        if not self.image_secrets.is_dir():
            raise FixtureError("temporary image secret directory is invalid")

        paths = [self.image_secrets, *self.image_secrets.rglob("*")]
        if any(path.is_symlink() for path in paths):
            raise FixtureError("temporary image secret tree contains a symbolic link")
        self._run_private(
            ["sudo", "chown", "-R", f"{os.getuid()}:{os.getgid()}", str(self.image_secrets)],
            "temporary image secret ownership cleanup", timeout=30,
        )
        for path in paths:
            if path.is_dir():
                path.chmod(0o700)
        self.image_secret_owner_changed = False

    def _make_host_secret_link(self) -> None:
        destination = Path(IMAGE_SECRET_ROOT)
        if destination.exists() or destination.is_symlink():
            raise FixtureError("reserved temporary secret path is already in use")
        self.host_secret_parent_created = not destination.parent.exists()
        self._run_private(["sudo", "mkdir", "--parents", str(destination.parent)],
                          "temporary host secret directory setup", timeout=30)
        self._run_private(["sudo", "ln", "-s", str(self.package_secrets), str(destination)],
                          "temporary host secret path setup", timeout=30)
        self.host_secret_link_created = True

    def _remove_host_secret_link(self) -> None:
        if not self.host_secret_link_created:
            return
        try:
            result = subprocess.run(["sudo", "rm", "--", IMAGE_SECRET_ROOT],
                                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                    check=False, timeout=30)
        except (OSError, subprocess.SubprocessError) as failure:
            raise FixtureError("temporary host secret link removal did not complete") from failure
        if result.returncode != 0:
            raise FixtureError("temporary host secret link could not be removed")
        self.host_secret_link_created = False
        if self.host_secret_parent_created:
            result = subprocess.run(
                ["sudo", "rmdir", "--", str(Path(IMAGE_SECRET_ROOT).parent)],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                check=False, timeout=30,
            )
            if result.returncode != 0:
                raise FixtureError("temporary host secret directory could not be removed")
            self.host_secret_parent_created = False

    def _run_private(self, command: list[str], label: str, *, timeout: int,
                     krb5: Path | None = None, classify_javac: bool = False,
                     failure_marker: Path | None = None,
                     classify_maven: bool = False,
                     classify_auth_registry: bool = False) -> None:
        cleanup_failure = None
        try:
            environment = dict(os.environ)
            if krb5 is not None:
                environment["JAVA_TOOL_OPTIONS"] = f"-Djava.security.krb5.conf={krb5}"
            try:
                command_diagnostics = None
                if classify_maven or classify_auth_registry:
                    result, command_diagnostics, cleanup_failure = _run_with_bounded_output(
                        command, environment, timeout,
                    )
                else:
                    result = build_process.run_captured(
                        command, ROOT, timeout=timeout, environment=environment,
                        capture_stderr=classify_javac, decode_text=classify_javac,
                    )
            except subprocess.TimeoutExpired:
                raise FixtureCommandTimeoutError(f"{label} timed out") from None
            except subprocess.CalledProcessError as failure:
                cleanup_failure = failure.__cause__
                result = subprocess.CompletedProcess(
                    command, failure.returncode, failure.stdout, failure.stderr,
                )
            except OSError:
                raise FixtureCommandStartError(f"{label} could not start") from None
            except subprocess.SubprocessError:
                raise FixtureCommandError(f"{label} could not complete") from None
            if result.returncode != 0:
                if classify_javac:
                    failure_class = _javac_failure_class(result.stderr)
                    failure_detail = None
                    failure_hbase_state = None
                elif failure_marker is not None:
                    failure_class, failure_detail, failure_hbase_state = (
                        _fixture_failure_marker_info(failure_marker)
                    )
                else:
                    failure_class = "command-exit"
                    failure_detail = None
                    failure_hbase_state = None
                failure_command_category = None
                if classify_maven:
                    failure_command_category = _maven_failure_category(command_diagnostics)
                elif classify_auth_registry:
                    failure_command_category = _auth_registry_failure_category(
                        command_diagnostics,
                    )
                command_failure = FixtureCommandExitError(
                    f"{label} returned a failure status", failure_class, failure_detail,
                    failure_hbase_state=failure_hbase_state,
                    failure_command_category=failure_command_category,
                )
                if cleanup_failure is not None:
                    raise command_failure from cleanup_failure
                raise command_failure
        except OSError:
            raise FixtureCommandError(f"{label} command handling failed") from None

    def _run_output(self, command: list[str], label: str, *, timeout: int) -> str:
        try:
            result = build_process.run_captured(
                command, ROOT, timeout=timeout, capture_stdout=True, decode_text=True,
            )
        except (OSError, subprocess.SubprocessError) as failure:
            raise FixtureError(f"{label} did not complete") from failure
        if result.returncode != 0:
            raise FixtureError(f"{label} failed")
        return result.stdout

    def _config_path(self, endpoint: str) -> Path:
        return self.config_dir / f"server-{urlsplit_port(endpoint)}.json"

    def _activation_path(self, endpoint: str) -> Path:
        return self.config_dir / f"activation-{urlsplit_port(endpoint)}.json"

    def _ca_file(self) -> Path:
        return self.package_secrets / "tls" / "ca.crt"

    @staticmethod
    def _fail(message: str) -> None:
        raise FixtureError(message)


def _read_properties(path: Path | None) -> dict[str, str]:
    if path is None or not path.is_file() or path.is_symlink():
        raise FixtureError("secure HBase readiness evidence is missing")
    values = {}
    for line in path.read_text(encoding="iso-8859-1").splitlines():
        if not line or line.startswith(("#", "!")):
            continue
        key, separator, value = line.partition("=")
        if not separator or not key or key in values:
            raise FixtureError("secure HBase readiness evidence is malformed")
        values[key] = value
    return values


def _required(values: dict[str, str], key: str) -> str:
    value = values.get(key, "")
    if not value:
        raise FixtureError("secure HBase readiness evidence is incomplete")
    return value


def _read_json(path: Path) -> dict[str, object]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as failure:
        raise FixtureError("required secure runtime configuration is invalid") from failure
    if not isinstance(value, dict):
        raise FixtureError("required secure runtime configuration is invalid")
    return value


def _write_json(path: Path, value: dict[str, object], mode: int) -> None:
    path.write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")
    path.chmod(mode)


def _write_private(path: Path, value: str | bytes) -> None:
    raw = value.encode("utf-8") if isinstance(value, str) else value
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(descriptor, "wb") as output:
            output.write(raw)
            output.flush()
            os.fsync(output.fileno())
    except OSError:
        path.unlink(missing_ok=True)
        raise


def _private_files(root: Path) -> list[Path]:
    return [path for path in root.rglob("*") if path.is_file() and path.suffix != ".crt"]


def _terminate_fixture_process(process: subprocess.Popen[bytes]) -> None:
    try:
        build_process.stop_group(process, grace=10)
    except (OSError, subprocess.SubprocessError) as failure:
        raise FixtureError("secure HBase fixture cleanup failed") from failure


def _create_tls_files(directory: Path) -> None:
    ca_key = directory / "ca.key"
    ca_certificate = directory / "ca.crt"
    commands = [
        [
            "openssl", "req", "-x509", "-newkey", "rsa:3072", "-nodes", "-days", "2",
            "-subj", "/CN=J59.3 disposable owner CA",
            "-addext", "basicConstraints=critical,CA:TRUE",
            "-addext", "keyUsage=critical,keyCertSign,cRLSign",
            "-keyout", str(ca_key), "-out", str(ca_certificate),
        ],
    ]
    generated: list[Path] = []
    for index, identity in enumerate(OWNER_INSTANCE_IDS, start=1):
        key = directory / f"owner-{index}.key"
        request = directory / f"owner-{index}.csr"
        certificate = directory / f"owner-{index}.crt"
        extensions = directory / f"owner-{index}.ext"
        extensions.write_text(
            "basicConstraints=critical,CA:FALSE\n"
            "keyUsage=critical,digitalSignature,keyEncipherment\n"
            "extendedKeyUsage=serverAuth,clientAuth\n"
            f"subjectAltName=DNS:{identity},IP:127.0.0.1\n",
            encoding="ascii",
        )
        commands.extend([
            [
                "openssl", "req", "-new", "-newkey", "rsa:3072", "-nodes",
                "-subj", f"/CN={identity}", "-keyout", str(key),
                "-out", str(request),
            ],
            [
                "openssl", "x509", "-req", "-sha256", "-days", "2",
                "-in", str(request), "-CA", str(ca_certificate),
                "-CAkey", str(ca_key), "-CAcreateserial", "-extfile", str(extensions),
                "-out", str(certificate),
            ],
        ])
        generated.extend((key, request, extensions, certificate))
    try:
        for command in commands:
            result = subprocess.run(
                command, cwd=ROOT, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL, check=False, timeout=60,
            )
            if result.returncode != 0:
                raise FixtureError("temporary TLS identity could not be generated")
    except (OSError, subprocess.SubprocessError) as failure:
        raise FixtureError("temporary TLS identity could not be generated") from failure
    shutil.copyfile(directory / "owner-1.crt", directory / "server.crt")
    shutil.copyfile(directory / "owner-1.key", directory / "server.key")
    ca_key.unlink(missing_ok=True)
    for path in generated:
        if path.suffix in {".csr", ".ext"}:
            path.unlink(missing_ok=True)
    (directory / "ca.srl").unlink(missing_ok=True)
    (directory / "server.key").chmod(0o600)
    (directory / "server.crt").chmod(0o644)
    (directory / "ca.crt").chmod(0o644)
    (directory / "owner-1.key").chmod(0o600)
    (directory / "owner-2.key").chmod(0o600)
    (directory / "owner-1.crt").chmod(0o644)
    (directory / "owner-2.crt").chmod(0o644)


def _port_accepts_tls(endpoint: str, ca_file: Path) -> bool:
    context = ssl.create_default_context(cafile=str(ca_file))
    try:
        with socket.create_connection(("127.0.0.1", urlsplit_port(endpoint)), timeout=2) as raw:
            with context.wrap_socket(raw, server_hostname="127.0.0.1"):
                return True
    except (OSError, ssl.SSLError):
        return False


PACKAGE_FAILURE_PATTERNS = (
    (re.compile(rb"\b(?:NoClassDefFoundError|ClassNotFoundException)\b"),
     "package.missing-class"),
    (re.compile(rb"\bUnsatisfiedLinkError\b"), "package.native-link"),
    (re.compile(rb"\b(?:LoginException|GSSException|AuthenticationException)\b"),
     "package.authentication"),
    (re.compile(rb"\b(?:ConnectionLossException|NoServerForRegionException|"
                rb"NotServingRegionException|RegionServerNotOnlineException|"
                rb"RegionOfflineException)\b"), "package.backend-unavailable"),
    (re.compile(rb"\b(?:BindException|Address already in use)\b"), "package.bind-failed"),
    (re.compile(rb"\b(?:SocketTimeoutException|TimeoutException|"
                rb"RetriesExhaustedException|CallTimeoutException)\b"), "package.timeout"),
    (re.compile(rb"\b(?:SSLHandshakeException|SSLException|CertificateException|"
                rb"CertPathValidatorException)\b"), "package.tls"),
    (re.compile(rb"\b(?:NoSuchFileException|FileNotFoundException)\b"),
     "package.input-missing"),
    (re.compile(rb"\b(?:AccessDeniedException|Permission denied)\b"), "package.permission"),
    (re.compile(rb"\b(?:OutOfMemoryError|Too many open files)\b"),
     "package.resource-exhausted"),
    (re.compile(rb"\b(?:NoSuchMethodError|NoSuchFieldError|IncompatibleClassChangeError|"
                rb"VerifyError|ExceptionInInitializerError|LinkageError)\b"),
     "package.linkage"),
    (re.compile(rb"\b(?:JsonProcessingException|ConfigurationException|"
                rb"IllegalArgumentException|InvalidConfigurationException)\b"),
     "package.config-invalid"),
    (re.compile(rb"\b(?:RuntimeException|IllegalStateException)\b"), "package.runtime"),
    (re.compile(rb"\b(?:IOException|UncheckedIOException|ExecutionException)\b"),
     "package.io"),
)


def _package_log_failure_category(path: Path, start_offset: int | None) -> str:
    if start_offset is None or start_offset < 0 or not path.is_file() or path.is_symlink():
        return "package.unknown"
    try:
        with path.open("rb") as log:
            size = os.fstat(log.fileno()).st_size
            log.seek(max(start_offset, size - MAX_COMMAND_DIAGNOSTIC_BYTES))
            content = log.read(MAX_COMMAND_DIAGNOSTIC_BYTES)
    except OSError:
        return "package.unknown"
    matches = [
        (match.start(), category)
        for pattern, category in PACKAGE_FAILURE_PATTERNS
        for match in pattern.finditer(content)
    ]
    return max(matches)[1] if matches else "package.unknown"


PACKAGE_MISSING_CLASS_PATTERNS = (
    re.compile(rb"\b(?:NoClassDefFoundError|ClassNotFoundException)"
               rb"[^\n:]{0,240}:\s*([A-Za-z_$][A-Za-z0-9_$./-]*)\b"),
    re.compile(rb"Could not find or load main class\s+"
               rb"([A-Za-z_$][A-Za-z0-9_$./-]*)\b"),
    re.compile(rb"detailMessage'[^\n\"]{0,160}\""
               rb"([A-Za-z_$][A-Za-z0-9_$./-]*)\""),
)


def _package_log_missing_class(path: Path, start_offset: int | None) -> str | None:
    if start_offset is None or start_offset < 0 or not path.is_file() or path.is_symlink():
        return None
    try:
        with path.open("rb") as log:
            size = os.fstat(log.fileno()).st_size
            log.seek(max(start_offset, size - MAX_COMMAND_DIAGNOSTIC_BYTES))
            content = log.read(MAX_COMMAND_DIAGNOSTIC_BYTES)
    except OSError:
        return None
    matches = [
        match
        for pattern in PACKAGE_MISSING_CLASS_PATTERNS
        for match in pattern.finditer(content)
    ]
    for match in reversed(matches):
        try:
            class_name = match.group(1).decode("ascii").replace("/", ".")
        except UnicodeDecodeError:
            continue
        if verify._valid_package_class(class_name):
            return class_name
    return None


PACKAGE_RESOURCE_PATTERNS = (
    (re.compile(rb"\bkrb5\.conf\b"), "krb5-config"),
    (re.compile(rb"\b(?:keytabs?/|\.keytab\b)"), "keytab"),
    (re.compile(rb"\bserver\.key\b"), "tls-private-key"),
    (re.compile(rb"\b(?:server\.crt|ca\.crt)\b"), "tls-certificate"),
    (re.compile(rb"\bhbase-site\.xml\b"), "hbase-site"),
    (re.compile(rb"\bquickstart-user\b"), "client-credential"),
    (re.compile(rb"\bcredential\.key\b"), "credential-key"),
    (re.compile(rb"\bserver-\d+\.json\b"), "server-config"),
    (re.compile(rb"/run/secrets/etcd-hbase\b"), "secret-root"),
)


def _package_log_resource(path: Path, start_offset: int | None) -> str:
    if start_offset is None or start_offset < 0 or not path.is_file() or path.is_symlink():
        return "unknown"
    try:
        with path.open("rb") as log:
            size = os.fstat(log.fileno()).st_size
            log.seek(max(start_offset, size - MAX_COMMAND_DIAGNOSTIC_BYTES))
            content = log.read(MAX_COMMAND_DIAGNOSTIC_BYTES)
    except OSError:
        return "unknown"
    for pattern, resource in PACKAGE_RESOURCE_PATTERNS:
        if pattern.search(content):
            return resource
    return "unknown"


PACKAGE_EXCEPTION_CLASS = re.compile(
    rb"\b((?:java|javax|jdk|sun|com|org|io)[./]"
    rb"(?:[A-Za-z_$][A-Za-z0-9_$]*[./])*"
    rb"[A-Za-z_$][A-Za-z0-9_$]*(?:Exception|Error))\b"
)


def _package_log_exception_class(path: Path, start_offset: int | None) -> str | None:
    if start_offset is None or start_offset < 0 or not path.is_file() or path.is_symlink():
        return None
    try:
        with path.open("rb") as log:
            size = os.fstat(log.fileno()).st_size
            log.seek(max(start_offset, size - MAX_COMMAND_DIAGNOSTIC_BYTES))
            content = log.read(MAX_COMMAND_DIAGNOSTIC_BYTES)
    except OSError:
        return None
    classes = []
    for match in PACKAGE_EXCEPTION_CLASS.finditer(content):
        try:
            class_name = match.group(1).decode("ascii").replace("/", ".")
        except UnicodeDecodeError:
            continue
        if verify._valid_package_exception(class_name):
            classes.append(class_name)
    filtered = [
        value for value in classes
        if not value.startswith("java.lang.invoke.")
    ]
    return filtered[-1] if filtered else (classes[-1] if classes else None)


LINKAGE_MEMBER = re.compile(
    rb"\b((?:java|javax|jdk|sun|com|org|io)"
    rb"(?:\.[A-Za-z_$][A-Za-z0-9_$]*)+)"
    rb"(?:[.#])([A-Za-z_$][A-Za-z0-9_$]*)"
)


def _package_log_linkage_member(path: Path, start_offset: int | None) -> str | None:
    if start_offset is None or start_offset < 0 or not path.is_file() or path.is_symlink():
        return None
    try:
        with path.open("rb") as log:
            size = os.fstat(log.fileno()).st_size
            log.seek(max(start_offset, size - MAX_COMMAND_DIAGNOSTIC_BYTES))
            content = log.read(MAX_COMMAND_DIAGNOSTIC_BYTES)
    except OSError:
        return None
    linkage_start = -1
    for marker in (b"NoSuchMethodError", b"NoSuchFieldError"):
        found = content.find(marker)
        if found >= 0:
            linkage_start = found
            break
    if linkage_start < 0:
        return None
    window = content[linkage_start:linkage_start + 2_048]
    members = []
    for match in LINKAGE_MEMBER.finditer(window):
        try:
            owner = match.group(1).decode("ascii")
            method = match.group(2).decode("ascii")
        except UnicodeDecodeError:
            continue
        member = f"{owner}#{method}"
        if verify._valid_package_linkage_member(member):
            members.append(member)
    preferred_prefixes = (
        "io.etcdhbase.", "org.apache.", "org.slf4j.", "com.google.", "javax.net."
    )
    for member in members:
        if member.startswith(preferred_prefixes):
            return member
    for member in members:
        if not member.startswith(("java.lang.Object#", "java.lang.String#",
                                  "java.lang.Throwable#")):
            return member
    return None


def _package_log_linkage_detail(path: Path, start_offset: int | None) -> str | None:
    if start_offset is None or start_offset < 0 or not path.is_file() or path.is_symlink():
        return None
    try:
        with path.open("rb") as log:
            size = os.fstat(log.fileno()).st_size
            log.seek(max(start_offset, size - MAX_COMMAND_DIAGNOSTIC_BYTES))
            content = log.read(MAX_COMMAND_DIAGNOSTIC_BYTES)
    except OSError:
        return None
    for marker in (b"NoSuchMethodError", b"NoSuchFieldError"):
        found = content.find(marker)
        if found < 0:
            continue
        line = content[found:].splitlines()[0]
        colon = line.find(b":")
        if colon < 0:
            continue
        try:
            detail = line[colon + 1:].decode("utf-8", errors="strict").strip()
        except UnicodeDecodeError:
            continue
        if verify._valid_package_linkage_detail(detail):
            return detail[:300]
    return None


PACKAGE_IO_PATTERNS = (
    (re.compile(rb"Connection refused", re.IGNORECASE), "connection-refused"),
    (re.compile(rb"Connection reset", re.IGNORECASE), "connection-reset"),
    (re.compile(rb"(?:UnknownHostException|Name or service not known)"), "dns"),
    (re.compile(rb"\bClosedChannelException\b"), "channel-closed"),
    (re.compile(rb"\bEOFException\b"), "eof"),
    (re.compile(rb"(?:HBase|table group|table descriptor).{0,160}"
                rb"(?:initializ|recover|open|not exist|missing|closed)", re.IGNORECASE),
     "hbase-initialization"),
)


def _package_log_io_category(path: Path, start_offset: int | None) -> str:
    if start_offset is None or start_offset < 0 or not path.is_file() or path.is_symlink():
        return "unknown"
    try:
        with path.open("rb") as log:
            size = os.fstat(log.fileno()).st_size
            log.seek(max(start_offset, size - MAX_COMMAND_DIAGNOSTIC_BYTES))
            content = log.read(MAX_COMMAND_DIAGNOSTIC_BYTES)
    except OSError:
        return "unknown"
    matches = [
        (match.start(), category)
        for pattern, category in PACKAGE_IO_PATTERNS
        for match in pattern.finditer(content)
    ]
    return max(matches)[1] if matches else "unknown"


def _package_log_io_detail(path: Path, start_offset: int | None) -> str | None:
    if start_offset is None or start_offset < 0 or not path.is_file() or path.is_symlink():
        return None
    try:
        with path.open("rb") as log:
            size = os.fstat(log.fileno()).st_size
            log.seek(max(start_offset, size - MAX_COMMAND_DIAGNOSTIC_BYTES))
            content = log.read(MAX_COMMAND_DIAGNOSTIC_BYTES)
    except OSError:
        return None
    lines = content.splitlines()
    for line in reversed(lines):
        if b"IOException" not in line:
            continue
        marker = line.find(b"IOException")
        colon = line.find(b":", marker)
        if colon < 0:
            continue
        try:
            detail = line[colon + 1:].decode("utf-8", errors="strict").strip()
        except UnicodeDecodeError:
            continue
        detail = detail[:300]
        if verify._valid_package_linkage_detail(detail):
            return detail
    return None


HBASE_ACCESS_ACTION = re.compile(
    rb"\baction[=:]\s*([A-Z]+(?:[,_ ][A-Z]+)*)\b",
)
HBASE_ACCESS_TABLE = re.compile(
    rb"\btable[=:]\s*['\"]?([A-Za-z0-9_.:-]+)",
    re.IGNORECASE,
)


def _package_log_hbase_access(
    path: Path, start_offset: int | None,
) -> tuple[str | None, str | None]:
    if start_offset is None or start_offset < 0 or not path.is_file() or path.is_symlink():
        return None, None
    try:
        with path.open("rb") as log:
            size = os.fstat(log.fileno()).st_size
            log.seek(max(start_offset, size - MAX_COMMAND_DIAGNOSTIC_BYTES))
            content = log.read(MAX_COMMAND_DIAGNOSTIC_BYTES)
    except OSError:
        return None, None
    action_match = HBASE_ACCESS_ACTION.search(content)
    table_match = HBASE_ACCESS_TABLE.search(content)
    action = None
    if action_match is not None:
        try:
            candidate = action_match.group(1).decode("ascii").replace(",", "_").replace(" ", "_")
        except UnicodeDecodeError:
            candidate = ""
        actions = [item for item in candidate.split("_") if item]
        action = actions[0] if len(actions) == 1 and actions[0] in verify.SAFE_PACKAGE_HBASE_ACTIONS else None
    table = None
    if table_match is not None:
        try:
            candidate = table_match.group(1).decode("ascii").lower()
        except UnicodeDecodeError:
            candidate = ""
        leaf = re.split(r"[.:]", candidate)[-1]
        if leaf in {"system", "history"}:
            table = leaf
        elif leaf in {"auth-control", "auth_control", "authcontrol"}:
            table = "auth-control"
        elif leaf in {"member-directory", "member_directory", "memberdirectory"}:
            table = "member-directory"
        elif candidate:
            table = "other"
    return action, table


def _log_has_data_readiness(path: Path, start_offset: int | None) -> bool:
    if start_offset is None or start_offset < 0:
        return False
    if not path.is_file() or path.is_symlink():
        return False
    try:
        with path.open("rb") as log:
            metadata = os.fstat(log.fileno())
            if not stat.S_ISREG(metadata.st_mode) or start_offset > metadata.st_size:
                return False
            log.seek(start_offset)
            marker = b"data_readiness=READY"
            overlap = b""
            while log.tell() < metadata.st_size:
                current = log.tell()
                chunk = log.read(min(MAX_COMMAND_DIAGNOSTIC_BYTES, metadata.st_size - current))
                if not chunk:
                    return False
                window = overlap + chunk
                if marker in window:
                    return True
                overlap = window[-(len(marker) - 1):]
            return False
    except OSError:
        return False


def _container_log_has_data_readiness(name: str) -> bool:
    try:
        with tempfile.TemporaryFile(mode="w+b") as output:
            result = build_process.run_to_stream(
                [
                    "docker", "logs", "--tail", str(MAX_CONTAINER_LOG_LINES),
                    name,
                ], ROOT, output, timeout=30,
            )
            if result.returncode != 0:
                return False
            output.seek(0, os.SEEK_END)
            size = output.tell()
            output.seek(max(0, size - MAX_COMMAND_DIAGNOSTIC_BYTES))
            tail = output.read(MAX_COMMAND_DIAGNOSTIC_BYTES)
    except (OSError, subprocess.SubprocessError):
        return False
    return b"data_readiness=READY" in tail


def _container_is_confirmed_absent(stderr: bytes | str | None) -> bool:
    if stderr is None:
        return False
    if isinstance(stderr, bytes):
        stderr = stderr.decode("utf-8", errors="replace")
    return re.search(r"\bNo such (?:object|container)\b", stderr) is not None


def _container_stopped_cleanly(raw_state: str) -> bool:
    try:
        state = json.loads(raw_state)
    except json.JSONDecodeError:
        return False
    return (
        isinstance(state, dict)
        and state.get("ExitCode") in {0, 143}
        and state.get("OOMKilled") is False
        and state.get("Error") == ""
    )


def urlsplit_port(endpoint: str) -> int:
    from urllib.parse import urlsplit

    parsed = urlsplit(endpoint)
    if parsed.scheme != "https" or parsed.hostname != "127.0.0.1" or parsed.port is None:
        raise FixtureError("runtime endpoint is not a loopback HTTPS endpoint")
    return parsed.port


def _failure_class(failure: Exception) -> str:
    if isinstance(failure, FixtureCommandExitError):
        if failure.failure_class in verify.FAILURE_CLASSES:
            return failure.failure_class
        return "command-exit"
    if isinstance(failure, OSError):
        return IO_FAILURE_CLASSES.get(failure.errno, "io-other")
    classifications = (
        (FixtureCommandTimeoutError, "command-timeout"),
        (FixtureCommandStartError, "command-start"),
        (FixtureCommandError, "command-error"),
        (subprocess.TimeoutExpired, "timeout"),
        (subprocess.CalledProcessError, "subprocess"),
        (FixtureError, "fixture"),
        (verify.E2EError, "verification"),
    )
    for exception_type, failure_class in classifications:
        if isinstance(failure, exception_type):
            return failure_class
    return "unexpected"


def _run_with_bounded_output(
    command: list[str], environment: dict[str, str], timeout: int,
) -> tuple[subprocess.CompletedProcess[bytes], str | None, BaseException | None]:
    with tempfile.TemporaryFile(mode="w+b") as diagnostic_log:
        cleanup_failure = None
        try:
            result = build_process.run_to_stream(
                command, ROOT, diagnostic_log, timeout=timeout, environment=environment,
            )
        except subprocess.CalledProcessError as failure:
            cleanup_failure = failure.__cause__
            result = subprocess.CompletedProcess(command, failure.returncode)
        if result.returncode == 0:
            return result, None, cleanup_failure
        diagnostic_log.seek(0, os.SEEK_END)
        diagnostic_size = diagnostic_log.tell()
        diagnostic_log.seek(max(0, diagnostic_size - MAX_COMMAND_DIAGNOSTIC_BYTES))
        diagnostics = diagnostic_log.read(MAX_COMMAND_DIAGNOSTIC_BYTES).decode(
            "utf-8", errors="replace",
        )
        return result, diagnostics, cleanup_failure


MAVEN_FAILURE_CATEGORIES = (
    (re.compile(r"(?:status code:\s*429|\bToo Many Requests\b)", re.IGNORECASE),
     "maven-central-rate-limited"),
    (re.compile(r"(?:Checksum validation failed|SHA-256 mismatch|"
                r"checksums? (?:do not|does not) match)", re.IGNORECASE),
     "maven-checksum-mismatch"),
    (re.compile(r"(?:maven-lock:|Maven lock metadata mismatch)", re.IGNORECASE),
     "maven-lock-rejected"),
    (re.compile(r"(?:Malformed POM|Non-parseable POM|Unrecognised tag)", re.IGNORECASE),
     "maven-model-invalid"),
    (re.compile(r"(?:No plugin found for prefix|Plugin .* could not be resolved)", re.IGNORECASE),
     "maven-plugin-resolution"),
    (re.compile(r"(?:Could not find artifact|artifact .* was not found|status code:\s*404)",
                re.IGNORECASE), "maven-artifact-not-found"),
    (re.compile(r"(?:Could not transfer artifact|transfer failed|Connection timed out|"
                r"Remote host terminated the handshake)", re.IGNORECASE),
     "maven-transfer-failure"),
    (re.compile(r"(?:Non-resolvable import POM|Could not resolve dependencies|"
                r"artifacts could not be resolved)", re.IGNORECASE),
     "maven-dependency-resolution"),
    (re.compile(r"(?:Dependency convergence error|dependency version conflict)", re.IGNORECASE),
     "maven-dependency-conflict"),
    (re.compile(r"\bBUILD FAILURE\b", re.IGNORECASE), "maven-build-failure"),
)


def _maven_failure_category(diagnostics: str | None) -> str:
    if not diagnostics:
        return "unknown"
    for pattern, category in MAVEN_FAILURE_CATEGORIES:
        if pattern.search(diagnostics):
            return category
    return "unknown"


AUTH_REGISTRY_FAILURE_MESSAGES = (
    ("auth-registry conflict: inspect status before retry", "auth-registry-conflict"),
    ("auth-registry write outcome may be unknown; inspect status before retry",
     "auth-registry-write-outcome-unknown"),
    ("auth-registry input or backend unavailable",
     "auth-registry-input-or-backend-unavailable"),
)
AUTH_REGISTRY_HBASE_FAILURE_CATEGORIES = {
    "hbase-master-unavailable": "auth-registry-hbase-master-unavailable",
    "hbase-regionserver-unavailable": "auth-registry-hbase-regionserver-unavailable",
    "hbase-regionserver-aborted": "auth-registry-hbase-regionserver-aborted",
    "hbase-rpc-timeout": "auth-registry-hbase-rpc-timeout",
    "hbase-permission-denied": "auth-registry-hbase-permission-denied",
    "hbase-table-state": "auth-registry-hbase-table-state",
    "zookeeper-unavailable": "auth-registry-zookeeper-unavailable",
    "jvm-resource-exhausted": "auth-registry-jvm-resource-exhausted",
    "hbase-io": "auth-registry-hbase-io",
}


def _auth_registry_failure_category(diagnostics: str | None) -> str:
    if not diagnostics:
        return "unknown"
    lines = diagnostics.splitlines()
    for message, category in AUTH_REGISTRY_FAILURE_MESSAGES:
        if message in lines:
            return category
    return "unknown"


def _auth_registry_hbase_failure_category(
    command_category: str | None, hbase_category: str,
) -> str | None:
    backend_category = "auth-registry-backend-unavailable"
    if command_category != backend_category:
        return command_category
    return AUTH_REGISTRY_HBASE_FAILURE_CATEGORIES.get(hbase_category, backend_category)


def _private_log_offset(stream: object) -> int | None:
    if stream is None or not hasattr(stream, "fileno"):
        return None
    try:
        metadata = os.fstat(stream.fileno())
        if not stat.S_ISREG(metadata.st_mode):
            return None
        stream.seek(0, os.SEEK_END)
        return metadata.st_size
    except OSError:
        return None


def _hbase_log_failure_category(path: Path, start_offset: int | None) -> str:
    return _hbase_log_failure_diagnostics(path, start_offset)[0]


def _hbase_log_failure_diagnostics(
    path: Path, start_offset: int | None,
) -> tuple[str, str | None, str | None]:
    if start_offset is None or start_offset < 0:
        return "unknown", None, None
    try:
        if path.is_symlink() or not path.is_file():
            return "unknown", None, None
        with path.open("rb") as log:
            metadata = os.fstat(log.fileno())
            if not stat.S_ISREG(metadata.st_mode) or start_offset > metadata.st_size:
                return "unknown", None, None
            start = max(start_offset, metadata.st_size - MAX_HBASE_DIAGNOSTIC_BYTES)
            log.seek(start)
            failure_log = log.read(metadata.st_size - start).decode("utf-8", errors="replace")
    except OSError:
        return "unknown", None, None

    latest_position = -1
    category = "unknown"
    for pattern, candidate in HBASE_FAILURE_CATEGORIES:
        for match in pattern.finditer(failure_log):
            if match.start() > latest_position:
                latest_position = match.start()
                category = candidate
    abort_markers = list(re.finditer(r"\*{5} ABORTING region server\b", failure_log))
    if not abort_markers:
        return category, None, None
    abort_tail = failure_log[abort_markers[-1].end():]
    exception_class, missing_class = _safe_hbase_abort_diagnostics(abort_tail)
    return category, exception_class, missing_class


def _safe_hbase_abort_diagnostics(abort_tail: str) -> tuple[str | None, str | None]:
    for line in abort_tail.splitlines()[:8]:
        class_name, missing_class = _java_exception_diagnostics(line)
        if verify._valid_timeout_exception_class(class_name):
            return class_name, missing_class
    return None, None


def _java_exception_diagnostics(line: str) -> tuple[str | None, str | None]:
    value = line.strip()
    if len(value) > 256:
        return None, None
    match = re.fullmatch(
        r"(?:Caused by:\s*)?"
        r"((?:java|javax|org\.apache\.(?:hadoop|hbase|zookeeper))"
        r"(?:\.[A-Za-z_$][A-Za-z0-9_$]*)+"
        r"(?:Exception|Error|Throwable))(?::\s*(.*))?",
        value,
    )
    if match is None:
        return None, None
    exception_class = match.group(1)
    message = match.group(2)
    missing_class = _safe_missing_java_class(exception_class, message)
    return exception_class, missing_class


def _safe_missing_java_class(
    exception_class: str, message: str | None,
) -> str | None:
    if exception_class not in verify.MISSING_CLASS_EXCEPTION_TYPES or message is None:
        return None
    class_name = message.replace("/", ".")
    if not verify._valid_timeout_missing_java_class(class_name):
        return None
    return class_name


def _safe_failure_detail(failure: Exception) -> str | None:
    if isinstance(failure, FixtureStageError):
        detail = failure.failure_detail
        return detail if verify._valid_failure_detail("fixture", detail) else None
    if isinstance(failure, FixtureCleanupError):
        detail = failure.failure_detail
        return detail if verify._valid_failure_detail("fixture", detail) else None
    if not isinstance(failure, FixtureCommandExitError):
        return None
    if failure.failure_class not in {"java-no-such-field", "java-timeout"}:
        return None
    detail = failure.failure_detail
    if not verify._valid_failure_detail(failure.failure_class, detail):
        return None
    return detail


def _safe_failure_package_category(failure: Exception) -> str | None:
    if not isinstance(failure, FixtureStageError):
        return None
    if failure.failure_detail not in verify.PACKAGE_FAILURE_DETAILS:
        return None
    category = failure.failure_package_category
    if not isinstance(category, str) or category not in verify.SAFE_PACKAGE_FAILURE_CATEGORIES:
        return "package.unknown"
    return category


def _safe_failure_package_exit_code(failure: Exception) -> int | None:
    if not isinstance(failure, FixtureStageError):
        return None
    if failure.failure_detail not in verify.PACKAGE_FAILURE_DETAILS:
        return None
    exit_code = failure.failure_package_exit_code
    return exit_code if type(exit_code) is int and 0 <= exit_code <= 255 else None


def _safe_failure_package_missing_class(failure: Exception) -> str | None:
    if not isinstance(failure, FixtureStageError):
        return None
    if failure.failure_detail not in verify.PACKAGE_FAILURE_DETAILS:
        return None
    if failure.failure_package_category != "package.missing-class":
        return None
    class_name = failure.failure_package_missing_class
    return class_name if verify._valid_package_class(class_name) else None


def _safe_failure_package_resource(failure: Exception) -> str | None:
    if not isinstance(failure, FixtureStageError):
        return None
    if failure.failure_detail not in verify.PACKAGE_FAILURE_DETAILS:
        return None
    if failure.failure_package_category not in {
            "package.input-missing", "package.permission", "package.tls",
    }:
        return None
    resource = failure.failure_package_resource
    return resource if resource in verify.SAFE_PACKAGE_RESOURCES else "unknown"


def _safe_failure_package_exception_class(failure: Exception) -> str | None:
    if not isinstance(failure, FixtureStageError):
        return None
    if failure.failure_detail not in verify.PACKAGE_FAILURE_DETAILS:
        return None
    if failure.failure_package_category not in {
            "package.authentication", "package.backend-unavailable",
            "package.io", "package.linkage", "package.permission", "package.runtime",
            "package.timeout", "package.tls",
    }:
        return None
    exception_class = failure.failure_package_exception_class
    return (
        exception_class
        if verify._valid_package_exception(exception_class) else None
    )


def _safe_failure_package_hbase_access(
    failure: Exception,
) -> tuple[str | None, str | None]:
    if not isinstance(failure, FixtureStageError):
        return None, None
    if failure.failure_package_exception_class != \
            "org.apache.hadoop.hbase.security.AccessDeniedException":
        return None, None
    action = failure.failure_package_hbase_action
    table = failure.failure_package_hbase_table
    if action not in verify.SAFE_PACKAGE_HBASE_ACTIONS:
        action = "unknown"
    if table not in verify.SAFE_PACKAGE_HBASE_TABLES:
        table = "other"
    return action, table


def _safe_failure_package_linkage_member(failure: Exception) -> str | None:
    if not isinstance(failure, FixtureStageError):
        return None
    if failure.failure_package_category != "package.linkage":
        return None
    member = failure.failure_package_linkage_member
    return member if verify._valid_package_linkage_member(member) else None


def _safe_failure_package_linkage_detail(failure: Exception) -> str | None:
    if not isinstance(failure, FixtureStageError):
        return None
    if failure.failure_package_exception_class not in {
            "java.lang.NoSuchMethodError", "java.lang.NoSuchFieldError",
    }:
        return None
    detail = failure.failure_package_linkage_detail
    return detail if verify._valid_package_linkage_detail(detail) else None


def _safe_failure_package_io_category(failure: Exception) -> str | None:
    if not isinstance(failure, FixtureStageError):
        return None
    if (failure.failure_package_category != "package.io"
            or failure.failure_package_exception_class != "java.io.IOException"):
        return None
    category = failure.failure_package_io_category
    return category if category in verify.SAFE_PACKAGE_IO_CATEGORIES else "unknown"


def _safe_failure_package_io_detail(failure: Exception) -> str | None:
    if not isinstance(failure, FixtureStageError):
        return None
    if (failure.failure_package_category != "package.io"
            or failure.failure_package_exception_class != "java.io.IOException"):
        return None
    detail = failure.failure_package_io_detail
    return detail if verify._valid_package_linkage_detail(detail) else None


def _safe_failure_cause_category(failure: Exception) -> str | None:
    if not isinstance(failure, FixtureCommandExitError):
        return None
    if failure.failure_class != "java-timeout":
        return None
    category = failure.failure_cause_category
    if not isinstance(category, str) or category not in verify.SAFE_TIMEOUT_CAUSE_CATEGORIES:
        return "unknown"
    return category


def _safe_failure_java_exception(failure: Exception) -> str | None:
    if not isinstance(failure, FixtureCommandExitError):
        return None
    if failure.failure_class != "java-timeout":
        return None
    exception_class = failure.failure_java_exception
    if not verify._valid_timeout_exception_class(exception_class):
        return None
    return exception_class


def _safe_failure_missing_java_class(failure: Exception) -> str | None:
    if not isinstance(failure, FixtureCommandExitError):
        return None
    if failure.failure_class != "java-timeout":
        return None
    exception_class = failure.failure_java_exception
    if exception_class not in verify.MISSING_CLASS_EXCEPTION_TYPES:
        return None
    missing_class = failure.failure_missing_java_class
    if not verify._valid_timeout_missing_java_class(missing_class):
        return None
    return missing_class


def _safe_failure_hbase_state(failure: Exception) -> str | None:
    if not isinstance(failure, FixtureCommandExitError):
        return None
    if failure.failure_class != "java-timeout":
        return None
    if failure.failure_detail != verify.TABLE_GROUP_CREATE_TIMEOUT_DETAIL:
        return None
    state = failure.failure_hbase_state
    if not isinstance(state, str) or not verify._valid_failure_hbase_state(state):
        return "unknown"
    return state


def _safe_failure_command_category(failure: Exception) -> str | None:
    if not isinstance(failure, FixtureCommandExitError):
        return None
    if failure.failure_class != "command-exit":
        return None
    category = failure.failure_command_category
    if category is None:
        return None
    if not isinstance(category, str) or category not in verify.SAFE_COMMAND_FAILURE_CATEGORIES:
        return "unknown"
    return category


def _fixture_failure_marker_class(marker: Path) -> str:
    return _fixture_failure_marker_info(marker)[0]


def _fixture_failure_marker_info(marker: Path) -> tuple[str, str | None, str | None]:
    try:
        if marker.is_symlink() or not marker.is_file() or marker.stat().st_size > 256:
            return "command-exit", None, None
        marker_lines = marker.read_text(encoding="ascii").splitlines()
    except (OSError, UnicodeDecodeError):
        return "command-exit", None, None
    if not marker_lines or len(marker_lines) > 3:
        return "command-exit", None, None
    failure_class = marker_lines[0]
    if failure_class not in JAVA_FAILURE_CLASSES:
        return "command-exit", None, None
    if len(marker_lines) == 1:
        return failure_class, None, None
    failure_detail = marker_lines[1]
    if not verify._valid_failure_detail(failure_class, failure_detail):
        return "command-exit", None, None
    if len(marker_lines) == 2:
        return failure_class, failure_detail, None
    failure_hbase_state = marker_lines[2]
    if (failure_class != "java-timeout"
            or failure_detail != verify.TABLE_GROUP_CREATE_TIMEOUT_DETAIL
            or not verify._valid_failure_hbase_state(failure_hbase_state)):
        return "command-exit", None, None
    return failure_class, failure_detail, failure_hbase_state


def _javac_failure_class(diagnostics: str | None) -> str:
    if not diagnostics:
        return "javac-error"
    codes = set(re.findall(r"compiler\.err\.[A-Za-z0-9_.]+", diagnostics))
    categories = (
        ("compiler.err.doesnt.exist", "javac-missing-type"),
        ("compiler.err.cant.resolve.location", "javac-unresolved-symbol"),
        ("compiler.err.cant.resolve.location.args", "javac-unresolved-symbol"),
        ("compiler.err.prob.found.req", "javac-type-mismatch"),
        ("compiler.err.cant.apply.symbol", "javac-signature-mismatch"),
        ("compiler.err.invalid.source.release", "javac-toolchain"),
        ("compiler.err.bad.class.file", "javac-classpath"),
    )
    for diagnostic_code, failure_class in categories:
        if diagnostic_code in codes:
            return failure_class
    return "javac-error"


@dataclass
class FixtureExecutionFailure(Exception):
    stage: str
    original: Exception
    cleanup_detail: str | None = None


def _argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--candidate-sha", default=os.environ.get("GITHUB_SHA", ""))
    return parser


@dataclass(frozen=True)
class RunnerInputs:
    workspace: Path
    candidate_sha: str
    runtime_root: Path


def _load_runner_inputs(args: argparse.Namespace) -> RunnerInputs:
    output = args.workspace.resolve(strict=True)
    candidate_sha = args.candidate_sha
    if not output.is_dir() or not re.fullmatch(r"[0-9a-f]{40}", candidate_sha):
        raise FixtureError("artifact workspace is unavailable")
    return RunnerInputs(output, candidate_sha, _verified_runtime_root(output))


def _verified_runtime_root(output: Path) -> Path:
    runtime_relative = verify.parse_json(output / "provenance.json").get("runtime_root")
    if not isinstance(runtime_relative, str):
        raise FixtureError("verified artifact runtime root is missing")
    relative = PurePosixPath(runtime_relative)
    if relative.is_absolute() or ".." in relative.parts:
        raise FixtureError("verified artifact runtime root is unsafe")
    runtime_root = output.joinpath(*relative.parts).resolve(strict=True)
    runtime_root.relative_to(output)
    return runtime_root


def _execute_fixture(
    output: Path, candidate_sha: str, runtime_root: Path,
) -> dict[str, object]:
    fixture: SecureRuntimeFixture | None = None
    try:
        with tempfile.TemporaryDirectory(prefix="j59-3-e2e-") as temporary:
            Path(temporary).chmod(0o755)
            work = Path(temporary) / "run"
            fixture = SecureRuntimeFixture(
                work, runtime_root, candidate_sha, output / "provenance.json",
            )
            return fixture.execute()
    except FixtureFailure as failure:
        raise FixtureExecutionFailure(
            failure.stage, failure.error, failure.cleanup_detail,
        ) from failure
    except BaseException as failure:
        stage = fixture.failure_stage if fixture is not None else "fixture-initialization"
        raise FixtureExecutionFailure(stage, failure, None) from failure


def _write_success_report(
    report_path: Path, report: dict[str, object],
) -> None:
    report_path.parent.mkdir(parents=True, exist_ok=True)
    _write_json(report_path, report, 0o600)


def _write_failure_report(
    report_path: Path, workspace: Path, candidate_sha: str, failure_stage: str,
    failure: Exception, *, cleanup_detail: str | None = None,
) -> str:
    provenance = None
    provenance_path = workspace / "provenance.json"
    if provenance_path.is_file() and not provenance_path.is_symlink():
        try:
            provenance = verify.parse_json(provenance_path)
            verify._validated_report_identity(provenance)
        except verify.E2EError:
            provenance = None
    failure_class = _failure_class(failure)
    failure_detail = _safe_failure_detail(failure)
    failure_cause_category = _safe_failure_cause_category(failure)
    failure_hbase_state = _safe_failure_hbase_state(failure)
    failure_java_exception = _safe_failure_java_exception(failure)
    failure_missing_java_class = _safe_failure_missing_java_class(failure)
    failure_command_category = _safe_failure_command_category(failure)
    failure_package_category = _safe_failure_package_category(failure)
    failure_package_exit_code = _safe_failure_package_exit_code(failure)
    failure_package_missing_class = _safe_failure_package_missing_class(failure)
    failure_package_resource = _safe_failure_package_resource(failure)
    failure_package_exception_class = _safe_failure_package_exception_class(failure)
    failure_package_hbase_action, failure_package_hbase_table = (
        _safe_failure_package_hbase_access(failure)
    )
    failure_package_linkage_member = _safe_failure_package_linkage_member(failure)
    failure_package_linkage_detail = _safe_failure_package_linkage_detail(failure)
    failure_package_io_category = _safe_failure_package_io_category(failure)
    failure_package_io_detail = _safe_failure_package_io_detail(failure)
    report_path.parent.mkdir(parents=True, exist_ok=True)
    _write_json(
        report_path,
        verify.failure_report(
            candidate_sha, failure_stage, failure_class, failure_detail,
            failure_cause_category, failure_hbase_state, failure_java_exception,
            failure_missing_java_class, failure_command_category,
            provenance,
            cleanup_detail=cleanup_detail,
            failure_package_category=failure_package_category,
            failure_package_exit_code=failure_package_exit_code,
            failure_package_missing_class=failure_package_missing_class,
            failure_package_resource=failure_package_resource,
            failure_package_exception_class=failure_package_exception_class,
            failure_package_hbase_action=failure_package_hbase_action,
            failure_package_hbase_table=failure_package_hbase_table,
            failure_package_linkage_member=failure_package_linkage_member,
            failure_package_linkage_detail=failure_package_linkage_detail,
            failure_package_io_category=failure_package_io_category,
            failure_package_io_detail=failure_package_io_detail,
        ),
        0o600,
    )
    return _format_failure(
        failure_stage, failure_class, failure_detail, failure_cause_category,
        failure_hbase_state, failure_java_exception, failure_missing_java_class,
        failure_command_category, failure_package_category, failure_package_exit_code,
        failure_package_missing_class, failure_package_resource,
        failure_package_exception_class,
        failure_package_hbase_action, failure_package_hbase_table,
        failure_package_linkage_member,
        failure_package_linkage_detail,
        failure_package_io_category,
        failure_package_io_detail,
    )


def _format_failure(
    failure_stage: str, failure_class: str, failure_detail: str | None,
    failure_cause_category: str | None, failure_hbase_state: str | None,
    failure_java_exception: str | None, failure_missing_java_class: str | None,
    failure_command_category: str | None, failure_package_category: str | None,
    failure_package_exit_code: int | None,
    failure_package_missing_class: str | None,
    failure_package_resource: str | None,
    failure_package_exception_class: str | None,
    failure_package_hbase_action: str | None,
    failure_package_hbase_table: str | None,
    failure_package_linkage_member: str | None,
    failure_package_linkage_detail: str | None,
    failure_package_io_category: str | None,
    failure_package_io_detail: str | None,
) -> str:
    detail_suffix = f" [{failure_detail}]" if failure_detail is not None else ""
    cause_suffix = f" [cause={failure_cause_category}]" if failure_cause_category else ""
    state_suffix = f" [hbase-state={failure_hbase_state}]" if failure_hbase_state else ""
    exception_suffix = f" [exception={failure_java_exception}]" if failure_java_exception else ""
    missing_class_suffix = (
        f" [missing-class={failure_missing_java_class}]" if failure_missing_java_class else ""
    )
    command_suffix = (
        f" [command-category={failure_command_category}]" if failure_command_category else ""
    )
    package_suffix = (
        f" [package-category={failure_package_category}]"
        if failure_package_category else ""
    )
    package_exit_suffix = (
        f" [package-exit={failure_package_exit_code}]"
        if failure_package_exit_code is not None else ""
    )
    package_missing_suffix = (
        f" [package-missing-class={failure_package_missing_class}]"
        if failure_package_missing_class is not None else ""
    )
    package_resource_suffix = (
        f" [package-resource={failure_package_resource}]"
        if failure_package_resource is not None else ""
    )
    package_exception_suffix = (
        f" [package-exception={failure_package_exception_class}]"
        if failure_package_exception_class is not None else ""
    )
    package_hbase_suffix = (
        f" [package-hbase={failure_package_hbase_action}:{failure_package_hbase_table}]"
        if failure_package_hbase_action is not None else ""
    )
    package_linkage_suffix = (
        f" [package-linkage={failure_package_linkage_member}]"
        if failure_package_linkage_member is not None else ""
    )
    package_linkage_detail_suffix = (
        f" [package-linkage-detail={failure_package_linkage_detail}]"
        if failure_package_linkage_detail is not None else ""
    )
    package_io_suffix = (
        f" [package-io={failure_package_io_category}]"
        if failure_package_io_category is not None else ""
    )
    package_io_detail_suffix = (
        f" [package-io-detail={failure_package_io_detail}]"
        if failure_package_io_detail is not None else ""
    )
    return (
        f"J59.3 runtime verification failed at {failure_stage} ({failure_class})"
        f"{detail_suffix}{cause_suffix}{state_suffix}{exception_suffix}"
        f"{missing_class_suffix}{command_suffix}{package_suffix}{package_exit_suffix}"
        f"{package_missing_suffix}{package_resource_suffix}{package_exception_suffix}"
        f"{package_hbase_suffix}{package_linkage_suffix}{package_linkage_detail_suffix}"
        f"{package_io_suffix}{package_io_detail_suffix}"
    )


def main(argv: list[str] | None = None) -> int:
    args = _argument_parser().parse_args(argv)
    failure_stage = "artifact-input"
    try:
        inputs = _load_runner_inputs(args)
        failure_stage = "fixture-initialization"
        report = _execute_fixture(
            inputs.workspace, inputs.candidate_sha, inputs.runtime_root,
        )
        failure_stage = "report-validation"
        _write_success_report(args.report, report)
        print("J59.3 published runtime scenarios passed")
        return 0
    except Exception as failure:
        cleanup_detail = None
        if isinstance(failure, FixtureExecutionFailure):
            failure_stage = failure.stage
            cleanup_detail = failure.cleanup_detail
            failure = failure.original
        diagnostic = _write_failure_report(
            args.report, args.workspace, args.candidate_sha, failure_stage, failure,
            cleanup_detail=cleanup_detail,
        )
        print(diagnostic, file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
