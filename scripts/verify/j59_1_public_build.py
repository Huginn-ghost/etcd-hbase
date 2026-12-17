#!/usr/bin/env python3
"""Build the J59.1 runtime package through the locked public toolchain."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
import time
import uuid
import xml.etree.ElementTree as ET
from http.client import HTTPException
from pathlib import Path
from typing import BinaryIO, Callable
from urllib.error import HTTPError, URLError
from urllib.parse import urlparse
from urllib.request import urlopen
from build_process import run_logged


ROOT = Path(__file__).resolve().parents[2]
LOCK_PATH = ROOT / "build" / "dependency-lock.json"
PUBLIC_SETTINGS = ROOT / "build" / "maven-settings-public.xml"
MAVEN_ENTRYPOINT = ROOT / "scripts" / "dev" / "mvn21.sh"
MAVEN_LOCK_VERIFIER = ROOT / "scripts" / "verify" / "maven-lock.py"
MAVEN_REPRODUCIBLE_BUILD = ROOT / "scripts" / "verify" / "maven-reproducible-build.py"
PACKAGE_RUNTIME_SCRIPT = ROOT / "scripts" / "verify" / "package-runtime.py"
PACKAGED_RUNTIME_SCRIPT = ROOT / "scripts" / "verify" / "packaged-runtime.py"
RUNTIME_IMAGE_SCRIPT = ROOT / "scripts" / "verify" / "runtime-image.py"
MAVEN_MODULE = "server"
PUBLIC_CENTRAL_URL = "https://repo.maven.apache.org/maven2"
PUBLIC_JDK_HOST = "github.com"
PUBLIC_JDK_PATH_PREFIX = "/adoptium/temurin21-binaries/releases/download/"
DOWNLOAD_TIMEOUT_SECONDS = 30
RETRY_DELAYS_SECONDS = (1, 2)
MAX_ATTEMPTS = len(RETRY_DELAYS_SECONDS) + 1
MAVEN_PREPARATION_ATTEMPT_TIMEOUT_SECONDS = 1200
MAVEN_PREPARATION_TIMEOUT_SECONDS = 3600
MAVEN_ARTIFACT_VERIFICATION_TIMEOUT_SECONDS = 600
REPRODUCIBLE_BUILD_TIMEOUT_SECONDS = 3600
RUNTIME_PACKAGE_TIMEOUT_SECONDS = 1200
PACKAGED_RUNTIME_TIMEOUT_SECONDS = 900
RUNTIME_IMAGE_TIMEOUT_SECONDS = 1800
PROCESS_TERMINATION_GRACE_SECONDS = 45
CHUNK_SIZE = 1024 * 1024
POM_NAMESPACE = "http://maven.apache.org/SETTINGS/1.2.0"
XML_NAMESPACES = {"m": POM_NAMESPACE}
SHA256_PATTERN = re.compile(r"^[0-9a-f]{64}$")


class PublicBuildError(RuntimeError):
    """Raised when a public build prerequisite cannot be verified."""


def _phase_log_names(log_name: str) -> tuple[str, str]:
    return f"{log_name}.stdout.log", f"{log_name}.stderr.log"


def _log_suffix(stdout_log: Path | None, stderr_log: Path | None) -> str:
    if stdout_log is None or stderr_log is None:
        return ""
    return f"; logs: {stdout_log.name}, {stderr_log.name}"


def _cleanup_failure_suffix(failure: BaseException) -> str:
    cleanup_failure = failure.__cause__
    if cleanup_failure is None:
        return ""
    return f"; process-group cleanup also failed: {cleanup_failure!r}"


def _persist_cleanup_failure(stderr_log: Path, failure: BaseException) -> None:
    cleanup_failure = failure.__cause__
    if cleanup_failure is None:
        return
    try:
        with stderr_log.open("a", encoding="utf-8") as errors:
            errors.write(f"process-group cleanup also failed: {cleanup_failure!r}\n")
    except OSError:
        pass


def _run_phase_command(
    command: list[str],
    *,
    phase: str,
    log_directory: Path,
    log_name: str,
    cwd: Path,
    environment: dict[str, str],
    timeout: float,
    command_runner: Callable[..., subprocess.CompletedProcess] | None = None,
) -> tuple[int, Path | None, Path | None]:
    if command_runner is not None:
        try:
            completed = command_runner(command, cwd=cwd, env=environment, check=False)
        except OSError as exc:
            raise PublicBuildError(f"could not start {phase}: {exc}") from exc
        return completed.returncode, None, None

    log_directory.mkdir(parents=True, exist_ok=True)
    stdout_name, stderr_name = _phase_log_names(log_name)
    stdout_log = log_directory / stdout_name
    stderr_log = log_directory / stderr_name
    try:
        returncode = run_logged(
            command,
            stdout_log,
            cwd,
            timeout=timeout,
            environment=environment,
            stderr_path=stderr_log,
            termination_grace=PROCESS_TERMINATION_GRACE_SECONDS,
        )
    except subprocess.TimeoutExpired as exc:
        _persist_cleanup_failure(stderr_log, exc)
        raise PublicBuildError(
            f"{phase} timed out after {timeout:g}s"
            f"{_cleanup_failure_suffix(exc)}{_log_suffix(stdout_log, stderr_log)}"
        ) from exc
    except subprocess.CalledProcessError as exc:
        _persist_cleanup_failure(stderr_log, exc)
        raise PublicBuildError(
            f"{phase} failed with exit code {exc.returncode}"
            f"{_cleanup_failure_suffix(exc)}{_log_suffix(stdout_log, stderr_log)}"
        ) from exc
    except OSError as exc:
        raise PublicBuildError(
            f"could not start {phase}: {exc}{_log_suffix(stdout_log, stderr_log)}"
        ) from exc
    except BaseException as exc:
        _persist_cleanup_failure(stderr_log, exc)
        raise
    return returncode, stdout_log, stderr_log


def _new_prepare_log_directory(repository: Path) -> Path:
    return repository.parent / f"{repository.name}-j59-logs-{uuid.uuid4().hex}"


def _unique_json_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise PublicBuildError(f"dependency lock has a duplicate JSON key: {key}")
        result[key] = value
    return result


def load_dependency_lock(path: Path = LOCK_PATH) -> dict[str, object]:
    try:
        parsed = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=_unique_json_object)
    except (OSError, json.JSONDecodeError, PublicBuildError) as exc:
        raise PublicBuildError(f"cannot read dependency lock {path}: {exc}") from exc
    if not isinstance(parsed, dict):
        raise PublicBuildError(f"dependency lock is not a JSON object: {path}")
    return parsed


def locked_jdk_archive(platform: str, lock_path: Path = LOCK_PATH) -> tuple[str, str]:
    lock = load_dependency_lock(lock_path)
    jdk = lock.get("jdk")
    if not isinstance(jdk, dict):
        raise PublicBuildError("dependency lock is missing its JDK entry")
    if jdk.get("vendor") != "Eclipse Temurin":
        raise PublicBuildError("JDK lock must identify Eclipse Temurin")
    archives = jdk.get("archives")
    if not isinstance(archives, dict):
        raise PublicBuildError("JDK lock is missing platform archives")
    archive = archives.get(platform)
    if not isinstance(archive, dict):
        raise PublicBuildError(f"JDK platform is not locked: {platform}")

    url = archive.get("url")
    digest = archive.get("sha256")
    if (
        not isinstance(url, str)
        or not isinstance(digest, str)
        or not SHA256_PATTERN.fullmatch(digest)
    ):
        raise PublicBuildError(f"JDK lock entry is incomplete for platform {platform}")
    parsed_url = urlparse(url)
    try:
        port = parsed_url.port
    except ValueError as exc:
        raise PublicBuildError("JDK archive URL has an invalid port") from exc
    if (
        parsed_url.scheme != "https"
        or parsed_url.hostname != PUBLIC_JDK_HOST
        or parsed_url.username is not None
        or parsed_url.password is not None
        or (port is not None and port != 443)
        or not parsed_url.path.startswith(PUBLIC_JDK_PATH_PREFIX)
    ):
        raise PublicBuildError("JDK archive must use the public Adoptium release endpoint")
    return url, digest


def verify_public_jdk_response(response: object) -> None:
    geturl = getattr(response, "geturl", None)
    if not callable(geturl):
        raise PublicBuildError("JDK download response did not expose its final URL")
    final_url = geturl()
    if not isinstance(final_url, str):
        raise PublicBuildError("JDK download response returned an invalid final URL")

    parsed_url = urlparse(final_url)
    try:
        port = parsed_url.port
    except ValueError as exc:
        raise PublicBuildError("JDK download response returned a URL with an invalid port") from exc
    if (
        parsed_url.scheme != "https"
        or parsed_url.hostname is None
        or parsed_url.username is not None
        or parsed_url.password is not None
        or (port is not None and port != 443)
    ):
        raise PublicBuildError("JDK archive redirect must remain on HTTPS without URL credentials")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as archive:
        while chunk := archive.read(CHUNK_SIZE):
            digest.update(chunk)
    return digest.hexdigest()


def _is_retryable_download_error(error: BaseException) -> bool:
    if isinstance(error, HTTPError):
        return error.code in {408, 425, 429} or 500 <= error.code <= 599
    return isinstance(error, (HTTPException, URLError, TimeoutError, OSError, _DigestMismatch))


class _DigestMismatch(Exception):
    pass


def _stream_jdk_archive(
    url: str,
    expected_digest: str,
    output: BinaryIO,
    *,
    opener: Callable[..., object],
) -> None:
    digest = hashlib.sha256()
    with opener(url, timeout=DOWNLOAD_TIMEOUT_SECONDS) as response:  # type: ignore[attr-defined]
        verify_public_jdk_response(response)
        while chunk := response.read(CHUNK_SIZE):  # type: ignore[attr-defined]
            output.write(chunk)
            digest.update(chunk)

    actual_digest = digest.hexdigest()
    if actual_digest != expected_digest:
        raise _DigestMismatch(
            f"SHA-256 mismatch: expected {expected_digest}, got {actual_digest}"
        )


def _publish_verified_jdk_archive(
    temporary_path: Path,
    target: Path,
    expected_digest: str,
) -> None:
    try:
        os.link(temporary_path, target)
    except FileExistsError:
        if (
            target.is_symlink()
            or not target.is_file()
            or sha256_file(target) != expected_digest
        ):
            raise PublicBuildError(
                f"JDK archive destination appeared with an unexpected digest: {target}"
            )


def _download_jdk_archive_attempt(
    url: str,
    target: Path,
    expected_digest: str,
    *,
    opener: Callable[..., object],
) -> None:
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{target.name}.download-", dir=target.parent
    )
    temporary_path = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as output:
            _stream_jdk_archive(url, expected_digest, output, opener=opener)
        _publish_verified_jdk_archive(temporary_path, target, expected_digest)
    finally:
        temporary_path.unlink(missing_ok=True)


def download_locked_jdk_archive(
    platform: str,
    destination: Path,
    *,
    lock_path: Path = LOCK_PATH,
    opener: Callable[..., object] = urlopen,
    sleep: Callable[[float], None] = time.sleep,
) -> Path:
    url, expected_digest = locked_jdk_archive(platform, lock_path)
    target = Path(destination).expanduser()
    if not target.is_absolute():
        raise PublicBuildError("JDK archive destination must be an absolute path")
    if target.is_symlink():
        raise PublicBuildError(f"refusing to write through a symlink: {target}")
    target.parent.mkdir(parents=True, exist_ok=True)

    if target.exists():
        if not target.is_file():
            raise PublicBuildError(f"JDK archive destination is not a regular file: {target}")
        actual_digest = sha256_file(target)
        if actual_digest != expected_digest:
            raise PublicBuildError(
                f"existing JDK archive digest mismatch at {target}: "
                f"expected {expected_digest}, got {actual_digest}; refusing to overwrite it"
            )
        print(f"Verified existing locked Temurin JDK archive: {target}")
        return target

    last_error: BaseException | None = None
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            _download_jdk_archive_attempt(
                url,
                target,
                expected_digest,
                opener=opener,
            )
            print(f"Downloaded and verified locked Temurin JDK archive: {target}")
            return target
        except (HTTPException, HTTPError, URLError, OSError, TimeoutError, _DigestMismatch) as exc:
            last_error = exc
            if not _is_retryable_download_error(exc) or attempt == MAX_ATTEMPTS:
                raise PublicBuildError(
                    f"could not download locked JDK archive after {attempt} attempt(s): {exc}"
                ) from exc
            delay = RETRY_DELAYS_SECONDS[attempt - 1]
            print(
                f"JDK archive download attempt {attempt}/{MAX_ATTEMPTS} failed; "
                f"retrying in {delay}s: {exc}",
                file=sys.stderr,
            )
            sleep(delay)

    raise PublicBuildError(f"could not download locked JDK archive: {last_error}")


def verify_public_maven_settings(path: Path = PUBLIC_SETTINGS) -> None:
    try:
        settings = ET.parse(path).getroot()
    except (ET.ParseError, OSError) as exc:
        raise PublicBuildError(f"cannot read public Maven settings {path}: {exc}") from exc

    mirrors = settings.findall("m:mirrors/m:mirror", XML_NAMESPACES)
    if len(mirrors) != 1:
        raise PublicBuildError("public Maven settings must contain exactly one mirror")
    mirror = mirrors[0]
    if mirror.findtext("m:mirrorOf", namespaces=XML_NAMESPACES) != "*":
        raise PublicBuildError("public Maven mirror must cover every repository")
    if mirror.findtext("m:url", namespaces=XML_NAMESPACES) != PUBLIC_CENTRAL_URL:
        raise PublicBuildError("public Maven mirror must point to Maven Central over HTTPS")

    servers = settings.find("m:servers", XML_NAMESPACES)
    if servers is not None and len(servers):
        raise PublicBuildError("public Maven settings must not contain server credentials")


def verify_locked_maven_entrypoint(path: Path = MAVEN_ENTRYPOINT) -> None:
    try:
        entrypoint = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise PublicBuildError(f"cannot read locked Maven entrypoint {path}: {exc}") from exc
    if "--settings" not in entrypoint or "build/maven-settings-public.xml" not in entrypoint:
        raise PublicBuildError("locked Maven entrypoint must force public Maven settings")
    if "maven-lock.py" not in entrypoint or "--mode artifacts" not in entrypoint:
        raise PublicBuildError("locked Maven entrypoint must verify locked artifact digests")


def _resolve_empty_maven_repository(repository: Path) -> tuple[Path, Path]:
    requested = Path(repository).expanduser()
    if not requested.is_absolute():
        raise PublicBuildError("Maven repository path must be absolute")
    if requested.is_symlink():
        raise PublicBuildError(f"refusing to use a symlink as Maven repository: {requested}")
    resolved = requested.resolve(strict=False)
    personal_maven_home = (Path.home() / ".m2").resolve(strict=False)
    if resolved == personal_maven_home or personal_maven_home in resolved.parents:
        raise PublicBuildError("public build must not use the developer's ~/.m2 cache")
    if resolved.exists() and not resolved.is_dir():
        raise PublicBuildError(f"Maven repository path is not a directory: {resolved}")
    if resolved.exists() and any(resolved.iterdir()):
        raise PublicBuildError(
            f"Maven repository must start empty; refusing to trust existing artifacts: {resolved}"
        )
    resolved.mkdir(parents=True, exist_ok=True)

    isolated_home = resolved.parent / f"{resolved.name}-home"
    if isolated_home.is_symlink():
        raise PublicBuildError(
            f"refusing to use a symlink as isolated Maven home: {isolated_home}"
        )
    if isolated_home.exists() and (
        not isolated_home.is_dir() or any(isolated_home.iterdir())
    ):
        raise PublicBuildError(
            "isolated Maven home must start empty; "
            f"refusing to trust existing state: {isolated_home}"
        )
    isolated_home.mkdir(parents=True, exist_ok=True)
    return resolved, isolated_home.resolve(strict=True)


def _isolated_maven_environment(repository: Path, home: Path) -> dict[str, str]:
    environment = os.environ.copy()
    for variable in (
        "MAVEN_ARGS",
        "MAVEN_CONFIG",
        "MAVEN_USER_HOME",
        "MAVEN_HOME",
        "M2_HOME",
        "JAVA_TOOL_OPTIONS",
        "JDK_JAVA_OPTIONS",
        "_JAVA_OPTIONS",
    ):
        environment.pop(variable, None)
    environment["HOME"] = str(home)
    environment["MAVEN_OPTS"] = f"-Duser.home={home}"
    environment["ETCD_HBASE_MAVEN_REPOSITORY"] = str(repository)
    environment["PYTHONDONTWRITEBYTECODE"] = "1"
    return environment


def _resolve_m5_artifact_root(artifact_root: Path) -> Path:
    requested = Path(artifact_root).expanduser()
    if not requested.is_absolute():
        raise PublicBuildError("M5 artifact root must be an absolute path")
    candidate = Path(os.path.abspath(requested))
    allowed = ROOT / ".artifacts" / "m5"
    try:
        relative = candidate.relative_to(allowed)
    except ValueError as exc:
        raise PublicBuildError("M5 artifact root must be under .artifacts/m5") from exc
    if not relative.parts or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}", candidate.name):
        raise PublicBuildError("M5 artifact root must be a fresh named directory")

    current = ROOT
    for component in (".artifacts", "m5", *relative.parts):
        current = current / component
        if current.is_symlink():
            raise PublicBuildError("M5 artifact root must not traverse a symbolic link")
    if candidate.exists():
        raise PublicBuildError("M5 artifact root already exists; use a fresh run ID")
    return candidate


def _require_locked_jdk_home() -> Path:
    requested = os.environ.get("ETCD_HBASE_JDK21_HOME")
    if not requested:
        raise PublicBuildError("set ETCD_HBASE_JDK21_HOME to the locked Temurin JDK 21 home")
    java_home = Path(requested).expanduser()
    if not java_home.is_absolute() or not (java_home / "bin" / "java").is_file():
        raise PublicBuildError("ETCD_HBASE_JDK21_HOME must contain the locked JDK's bin/java")
    return java_home.resolve(strict=True)


def prepare_maven_dependencies(
    repository: Path,
    *,
    command_runner: Callable[..., subprocess.CompletedProcess] | None = None,
    sleep: Callable[[float], None] = time.sleep,
    log_directory: Path | None = None,
) -> tuple[Path, Path]:
    verify_public_maven_settings()
    verify_locked_maven_entrypoint()
    isolated_repository, isolated_home = _resolve_empty_maven_repository(repository)
    environment = _isolated_maven_environment(isolated_repository, isolated_home)
    prepare_command = [
        str(MAVEN_ENTRYPOINT),
        "-B",
        "-ntp",
        "-pl",
        MAVEN_MODULE,
        "-am",
        "dependency:go-offline",
    ]
    phase_logs = log_directory or _new_prepare_log_directory(isolated_repository)
    deadline = time.monotonic() + MAVEN_PREPARATION_TIMEOUT_SECONDS

    preparation_succeeded = False
    for attempt in range(1, MAX_ATTEMPTS + 1):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise PublicBuildError(
                "Maven dependency preparation exhausted its "
                f"{MAVEN_PREPARATION_TIMEOUT_SECONDS}s phase budget"
            )
        attempt_timeout = min(MAVEN_PREPARATION_ATTEMPT_TIMEOUT_SECONDS, remaining)
        returncode, stdout_log, stderr_log = _run_phase_command(
            prepare_command,
            phase="locked Maven dependency preparation",
            log_directory=phase_logs,
            log_name=f"maven-dependencies-attempt-{attempt}",
            cwd=ROOT,
            environment=environment,
            timeout=attempt_timeout,
            command_runner=command_runner,
        )
        if returncode == 0:
            preparation_succeeded = True
            break
        if attempt == MAX_ATTEMPTS:
            raise PublicBuildError(
                f"Maven dependency preparation failed after {attempt} attempts "
                f"(exit code {returncode}){_log_suffix(stdout_log, stderr_log)}"
            )
        delay = RETRY_DELAYS_SECONDS[attempt - 1]
        print(
            f"Maven dependency preparation attempt {attempt}/{MAX_ATTEMPTS} failed "
            f"(exit code {returncode}); retrying in {delay}s",
            file=sys.stderr,
        )
        sleep(delay)

    if not preparation_succeeded:
        raise PublicBuildError("Maven dependency preparation did not complete")

    verify_command = [
        sys.executable,
        "-B",
        str(MAVEN_LOCK_VERIFIER),
        "--mode",
        "artifacts",
        "--repository",
        str(isolated_repository),
    ]
    verification_code, stdout_log, stderr_log = _run_phase_command(
        verify_command,
        phase="locked Maven artifact digest verification",
        log_directory=phase_logs,
        log_name="maven-artifact-digests",
        cwd=ROOT,
        environment=environment,
        timeout=MAVEN_ARTIFACT_VERIFICATION_TIMEOUT_SECONDS,
        command_runner=command_runner,
    )
    if verification_code != 0:
        raise PublicBuildError(
            "locked Maven artifact digest verification failed "
            f"(exit code {verification_code}){_log_suffix(stdout_log, stderr_log)}"
        )
    print(
        "J59.1a public dependency preparation completed; "
        "cached locked artifact digests passed."
    )
    return isolated_repository, isolated_home


def build_public_delivery(
    repository: Path,
    artifact_root: Path,
    *,
    command_runner: Callable[..., subprocess.CompletedProcess] | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> Path:
    """Prepare locked public dependencies, then run the J09 package and image pipeline."""
    resolved_artifact_root = _resolve_m5_artifact_root(artifact_root)
    _require_locked_jdk_home()
    try:
        resolved_artifact_root.mkdir(parents=True, exist_ok=False)
    except FileExistsError as exc:
        raise PublicBuildError(
            "M5 artifact root already exists; use a fresh run ID"
        ) from exc
    isolated_repository, isolated_home = prepare_maven_dependencies(
        repository,
        command_runner=command_runner,
        sleep=sleep,
        log_directory=resolved_artifact_root / "logs",
    )
    environment = _isolated_maven_environment(isolated_repository, isolated_home)
    reproducible_output = resolved_artifact_root / "reproducible"
    runtime_output = resolved_artifact_root / "runtime"
    packaged_runtime_output = resolved_artifact_root / "packaged-runtime"
    runtime_image_output = resolved_artifact_root / "runtime-image"
    commands = (
        (
            "reproducible Maven build",
            "reproducible-maven-build",
            REPRODUCIBLE_BUILD_TIMEOUT_SECONDS,
            [
                sys.executable,
                "-B",
                str(MAVEN_REPRODUCIBLE_BUILD),
                "--phase",
                "install",
                "--output",
                str(reproducible_output),
            ],
        ),
        (
            "runtime package staging",
            "runtime-package-staging",
            RUNTIME_PACKAGE_TIMEOUT_SECONDS,
            [
                sys.executable,
                "-B",
                str(PACKAGE_RUNTIME_SCRIPT),
                "--verification",
                str(reproducible_output / "summary.json"),
                "--output",
                str(runtime_output),
            ],
        ),
        (
            "packaged runtime startup probe",
            "packaged-runtime-probe",
            PACKAGED_RUNTIME_TIMEOUT_SECONDS,
            [
                sys.executable,
                "-B",
                str(PACKAGED_RUNTIME_SCRIPT),
                "--runtime",
                str(runtime_output),
                "--output",
                str(packaged_runtime_output),
            ],
        ),
        (
            "runtime image verification",
            "runtime-image-verification",
            RUNTIME_IMAGE_TIMEOUT_SECONDS,
            [
                sys.executable,
                "-B",
                str(RUNTIME_IMAGE_SCRIPT),
                "--runtime",
                str(runtime_output),
                "--output",
                str(runtime_image_output),
            ],
        ),
    )
    for step, log_name, timeout, command in commands:
        returncode, stdout_log, stderr_log = _run_phase_command(
            command,
            phase=f"locked J09 {step}",
            log_directory=resolved_artifact_root / "logs",
            log_name=log_name,
            cwd=ROOT,
            environment=environment,
            timeout=timeout,
            command_runner=command_runner,
        )
        if returncode != 0:
            raise PublicBuildError(
                f"locked J09 {step} failed (exit code {returncode}); "
                "no existing JAR fallback is permitted"
                f"{_log_suffix(stdout_log, stderr_log)}"
            )
    print(f"J59.1 public runtime package and image verification passed: {resolved_artifact_root}")
    return resolved_artifact_root


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)

    download = subparsers.add_parser(
        "download-jdk",
        help="download and verify a locked Temurin JDK archive",
    )
    download.add_argument("--platform", default="linux-x64")
    download.add_argument("--archive", type=Path, required=True)

    prepare = subparsers.add_parser(
        "prepare-dependencies",
        help="resolve public Maven dependencies into a new isolated repository",
    )
    prepare.add_argument("--repository", type=Path, required=True)

    build = subparsers.add_parser(
        "build-public-delivery",
        help="prepare fresh public dependencies and build the verified J09 runtime package/image",
    )
    build.add_argument("--repository", type=Path, required=True)
    build.add_argument("--artifact-root", type=Path, required=True)

    args = parser.parse_args(argv)
    try:
        if args.command == "download-jdk":
            downloaded = download_locked_jdk_archive(args.platform, args.archive)
            print(downloaded)
        elif args.command == "prepare-dependencies":
            prepare_maven_dependencies(args.repository)
            print("Dependencies are ready; this subcommand did not build a runtime package or image.")
        elif args.command == "build-public-delivery":
            build_public_delivery(args.repository, args.artifact_root)
        else:
            parser.error(f"unsupported command: {args.command}")
    except (PublicBuildError, OSError) as exc:
        print(f"J59.1 public build failed: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
