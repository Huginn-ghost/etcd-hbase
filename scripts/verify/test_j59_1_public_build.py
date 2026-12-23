#!/usr/bin/env python3
"""Regression tests for isolated J59.1 public build preparation."""

from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import signal
import subprocess
import sys
import tempfile
import unittest
import uuid
from http.client import IncompleteRead
from pathlib import Path
from unittest import mock
from urllib.error import URLError

import build_process


ROOT = Path(__file__).resolve().parents[2]
MODULE_PATH = ROOT / "scripts" / "verify" / "j59_1_public_build.py"
MAVEN_LOCK_PATH = ROOT / "build" / "dependency-lock.json"
MAVEN_LOCK_MODULE_PATH = ROOT / "scripts" / "verify" / "maven-lock.py"
SPEC = importlib.util.spec_from_file_location("j59_1_public_build", MODULE_PATH)
assert SPEC is not None and SPEC.loader is not None
j59_1_public_build = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = j59_1_public_build
SPEC.loader.exec_module(j59_1_public_build)
MAVEN_LOCK_SPEC = importlib.util.spec_from_file_location(
    "j59_1_maven_lock",
    MAVEN_LOCK_MODULE_PATH,
)
assert MAVEN_LOCK_SPEC is not None and MAVEN_LOCK_SPEC.loader is not None
maven_lock = importlib.util.module_from_spec(MAVEN_LOCK_SPEC)
sys.modules[MAVEN_LOCK_SPEC.name] = maven_lock
MAVEN_LOCK_SPEC.loader.exec_module(maven_lock)


class _BytesResponse:
    def __init__(self, content: bytes, url: str) -> None:
        self._content = content
        self._url = url

    def __enter__(self) -> _BytesResponse:
        return self

    def __exit__(self, *_: object) -> None:
        return None

    def read(self, _size: int) -> bytes:
        content, self._content = self._content, b""
        return content

    def geturl(self) -> str:
        return self._url


def _kill_process_group_from_file(pid_file: Path) -> None:
    if not pid_file.exists():
        return
    try:
        os.killpg(int(pid_file.read_text()), signal.SIGKILL)
    except ProcessLookupError:
        pass


def _write_lock(path: Path, content: bytes) -> None:
    path.write_text(
        json.dumps(
            {
                "jdk": {
                    "vendor": "Eclipse Temurin",
                    "archives": {
                        "linux-x64": {
                            "url": (
                                "https://github.com/adoptium/temurin21-binaries/releases/"
                                "download/jdk-21.0.12.1%2B1/temurin.tar.gz"
                            ),
                            "sha256": hashlib.sha256(content).hexdigest(),
                        }
                    },
                }
            }
        ),
        encoding="utf-8",
    )


class J591PublicBuildTest(unittest.TestCase):
    def test_workflow_uses_protected_main_events_only(self) -> None:
        workflow_path = ROOT / ".github" / "workflows" / "j59-1-public-build.yml"
        content = workflow_path.read_text(encoding="utf-8")
        events = content.partition("on:\n")[2].partition("\npermissions:\n")[0]

        self.assertEqual(
            "  push:\n"
            "    branches:\n"
            "      - main\n"
            "  pull_request:\n"
            "    types: [opened, synchronize, reopened, ready_for_review]\n"
            "    branches:\n"
            "      - main\n"
            "  merge_group:\n"
            "    types:\n"
            "      - checks_requested\n",
            events,
        )

    def test_download_retries_with_bounded_backoff_and_verifies_digest(self) -> None:
        content = b"locked Temurin archive"
        calls: list[tuple[str, int]] = []
        delays: list[float] = []

        with tempfile.TemporaryDirectory(prefix="j59-1-download-") as temporary:
            directory = Path(temporary)
            lock_path = directory / "dependency-lock.json"
            destination = directory / "temurin.tar.gz"
            _write_lock(lock_path, content)

            def opener(url: str, *, timeout: int) -> _BytesResponse:
                calls.append((url, timeout))
                if len(calls) == 1:
                    raise IncompleteRead(b"partial archive", len(content))
                if len(calls) == 2:
                    raise URLError("temporary public source failure")
                return _BytesResponse(content, url)

            result = j59_1_public_build.download_locked_jdk_archive(
                "linux-x64",
                destination,
                lock_path=lock_path,
                opener=opener,
                sleep=delays.append,
            )

            self.assertEqual(destination, result)
            self.assertEqual(content, destination.read_bytes())
            self.assertEqual(3, len(calls))
            self.assertEqual([1, 2], delays)
            self.assertEqual(30, calls[0][1])
            self.assertEqual([], list(directory.glob(".temurin.tar.gz.download-*")))

    def test_download_rejects_insecure_or_credentialed_redirects(self) -> None:
        content = b"locked Temurin archive"
        final_urls = (
            "http://github.com/adoptium/archive.tar.gz",
            "https://user:password@github.com/adoptium/archive.tar.gz",
            "https://github.com:8443/adoptium/archive.tar.gz",
        )

        with tempfile.TemporaryDirectory(prefix="j59-1-redirect-") as temporary:
            directory = Path(temporary)
            lock_path = directory / "dependency-lock.json"
            _write_lock(lock_path, content)

            for index, final_url in enumerate(final_urls):
                with self.subTest(final_url=final_url):
                    destination = directory / f"redirect-{index}.tar.gz"
                    with self.assertRaisesRegex(
                        j59_1_public_build.PublicBuildError,
                        "HTTPS without URL credentials",
                    ):
                        j59_1_public_build.download_locked_jdk_archive(
                            "linux-x64",
                            destination,
                            lock_path=lock_path,
                            opener=lambda url, *, timeout: _BytesResponse(content, final_url),
                            sleep=lambda _: None,
                        )
                    self.assertFalse(destination.exists())

    def test_digest_mismatch_fails_after_bounded_retries(self) -> None:
        content = b"expected archive"
        calls = 0
        delays: list[float] = []

        with tempfile.TemporaryDirectory(prefix="j59-1-bad-digest-") as temporary:
            directory = Path(temporary)
            lock_path = directory / "dependency-lock.json"
            destination = directory / "temurin.tar.gz"
            _write_lock(lock_path, content)

            def opener(url: str, *, timeout: int) -> _BytesResponse:
                nonlocal calls
                calls += 1
                return _BytesResponse(b"wrong archive", url)

            with self.assertRaisesRegex(j59_1_public_build.PublicBuildError, "SHA-256 mismatch"):
                j59_1_public_build.download_locked_jdk_archive(
                    "linux-x64",
                    destination,
                    lock_path=lock_path,
                    opener=opener,
                    sleep=delays.append,
                )

            self.assertEqual(3, calls)
            self.assertEqual([1, 2], delays)
            self.assertFalse(destination.exists())
            self.assertEqual([], list(directory.glob(".temurin.tar.gz.download-*")))

    def test_stale_existing_jdk_archive_is_preserved_and_rejected(self) -> None:
        content = b"locked archive"
        stale_content = b"stale archive"

        with tempfile.TemporaryDirectory(prefix="j59-1-stale-jdk-") as temporary:
            directory = Path(temporary)
            lock_path = directory / "dependency-lock.json"
            destination = directory / "temurin.tar.gz"
            _write_lock(lock_path, content)
            destination.write_bytes(stale_content)

            def unexpected_opener(*_: object, **__: object) -> _BytesResponse:
                raise AssertionError(
                    "an existing stale archive must not be trusted or fetched over"
                )

            with self.assertRaisesRegex(
                j59_1_public_build.PublicBuildError,
                "existing JDK archive digest mismatch",
            ):
                j59_1_public_build.download_locked_jdk_archive(
                    "linux-x64",
                    destination,
                    lock_path=lock_path,
                    opener=unexpected_opener,
                    sleep=lambda _: None,
                )

            self.assertEqual(stale_content, destination.read_bytes())

    def test_nonempty_maven_repository_is_rejected_before_maven_runs(self) -> None:
        with tempfile.TemporaryDirectory(prefix="j59-1-nonempty-repo-") as temporary:
            repository = Path(temporary) / "repository"
            repository.mkdir()
            stale_artifact = repository / "stale.jar"
            stale_artifact.write_bytes(b"pre-existing artifact")
            calls: list[list[str]] = []

            def command_runner(command: list[str], **_: object) -> subprocess.CompletedProcess:
                calls.append(command)
                return subprocess.CompletedProcess(command, 0)

            with self.assertRaisesRegex(j59_1_public_build.PublicBuildError, "must start empty"):
                j59_1_public_build.prepare_maven_dependencies(
                    repository,
                    command_runner=command_runner,
                    sleep=lambda _: None,
                )

            self.assertEqual([], calls)
            self.assertEqual(b"pre-existing artifact", stale_artifact.read_bytes())

    def test_repository_inside_personal_maven_cache_is_rejected(self) -> None:
        repository = Path.home() / ".m2" / f"j59-1-test-{uuid.uuid4().hex}"
        calls: list[list[str]] = []

        def command_runner(command: list[str], **_: object) -> subprocess.CompletedProcess:
            calls.append(command)
            return subprocess.CompletedProcess(command, 0)

        with self.assertRaisesRegex(
            j59_1_public_build.PublicBuildError,
            "must not use the developer's ~/.m2 cache",
        ):
            j59_1_public_build.prepare_maven_dependencies(
                repository,
                command_runner=command_runner,
                sleep=lambda _: None,
            )

        self.assertEqual([], calls)
        self.assertFalse(repository.exists())

    def test_private_maven_mirror_and_server_credentials_are_rejected(self) -> None:
        public_settings = j59_1_public_build.PUBLIC_SETTINGS.read_text(encoding="utf-8")

        with tempfile.TemporaryDirectory(prefix="j59-1-settings-") as temporary:
            settings_path = Path(temporary) / "settings.xml"
            private_mirror = public_settings.replace(
                j59_1_public_build.PUBLIC_CENTRAL_URL,
                "https://packages.internal.example/maven",
            )
            settings_path.write_text(private_mirror, encoding="utf-8")
            with self.assertRaisesRegex(
                j59_1_public_build.PublicBuildError,
                "must point to Maven Central",
            ):
                j59_1_public_build.verify_public_maven_settings(settings_path)

            settings_with_credentials = public_settings.replace(
                "</settings>",
                "<servers><server><id>private</id><username>test</username>"
                "<password>test</password></server></servers></settings>",
            )
            settings_path.write_text(settings_with_credentials, encoding="utf-8")
            with self.assertRaisesRegex(
                j59_1_public_build.PublicBuildError,
                "must not contain server credentials",
            ):
                j59_1_public_build.verify_public_maven_settings(settings_path)

    def test_maven_failure_propagates_after_bounded_retries(self) -> None:
        calls: list[list[str]] = []
        delays: list[float] = []

        with tempfile.TemporaryDirectory(prefix="j59-1-maven-failure-") as temporary:
            repository = Path(temporary) / "repository"

            def failing_runner(command: list[str], **_: object) -> subprocess.CompletedProcess:
                calls.append(command)
                return subprocess.CompletedProcess(command, 17)

            with self.assertRaisesRegex(
                j59_1_public_build.PublicBuildError,
                r"Maven dependency preparation failed after 3 attempts \(exit code 17\)",
            ):
                j59_1_public_build.prepare_maven_dependencies(
                    repository,
                    command_runner=failing_runner,
                    sleep=delays.append,
                )

            self.assertEqual(3, len(calls))
            self.assertEqual([1, 2], delays)

    def test_owned_maven_phases_have_separate_budgets_and_logs(self) -> None:
        with tempfile.TemporaryDirectory(prefix="j59-1-phase-budget-") as temporary:
            repository = Path(temporary) / "repository"
            log_directory = Path(temporary) / "logs"
            with (
                mock.patch.object(j59_1_public_build, "run_logged", side_effect=[17, 0, 0]) as run,
                mock.patch.object(j59_1_public_build, "verify_public_maven_settings"),
                mock.patch.object(j59_1_public_build, "verify_locked_maven_entrypoint"),
            ):
                j59_1_public_build.prepare_maven_dependencies(
                    repository,
                    log_directory=log_directory,
                    sleep=lambda _: None,
                )

            self.assertEqual(3, run.call_count)
            calls = run.call_args_list
            self.assertEqual(
                [
                    "maven-dependencies-attempt-1.stdout.log",
                    "maven-dependencies-attempt-2.stdout.log",
                    "maven-artifact-digests.stdout.log",
                ],
                [Path(call.args[1]).name for call in calls],
            )
            self.assertEqual(
                [
                    "maven-dependencies-attempt-1.stderr.log",
                    "maven-dependencies-attempt-2.stderr.log",
                    "maven-artifact-digests.stderr.log",
                ],
                [Path(call.kwargs["stderr_path"]).name for call in calls],
            )
            self.assertEqual(
                [
                    j59_1_public_build.MAVEN_PREPARATION_ATTEMPT_TIMEOUT_SECONDS,
                    j59_1_public_build.MAVEN_PREPARATION_ATTEMPT_TIMEOUT_SECONDS,
                    j59_1_public_build.MAVEN_ARTIFACT_VERIFICATION_TIMEOUT_SECONDS,
                ],
                [call.kwargs["timeout"] for call in calls],
            )
            self.assertTrue(all(call.kwargs["termination_grace"] == 45 for call in calls))

    def test_public_delivery_gives_each_j09_phase_a_budget_and_log(self) -> None:
        with tempfile.TemporaryDirectory(prefix="j59-1-j09-budgets-") as temporary:
            root = Path(temporary)
            (root / ".artifacts" / "m5").mkdir(parents=True)
            repository = root / "maven-repository"
            artifact_root = root / ".artifacts" / "m5" / "j59-budget"
            jdk_home = root / "temurin21"
            (jdk_home / "bin").mkdir(parents=True)
            (jdk_home / "bin" / "java").write_text("locked JDK fixture\n", encoding="utf-8")
            scripts = {
                "MAVEN_REPRODUCIBLE_BUILD": root / "maven-reproducible-build.py",
                "PACKAGE_RUNTIME_SCRIPT": root / "package-runtime.py",
                "PACKAGED_RUNTIME_SCRIPT": root / "packaged-runtime.py",
                "RUNTIME_IMAGE_SCRIPT": root / "runtime-image.py",
            }
            with (
                mock.patch.object(j59_1_public_build, "ROOT", root),
                mock.patch.multiple(j59_1_public_build, **scripts),
                mock.patch.object(j59_1_public_build, "run_logged", side_effect=[0] * 6) as run,
                mock.patch.dict(
                    os.environ,
                    {"ETCD_HBASE_JDK21_HOME": str(jdk_home)},
                ),
            ):
                j59_1_public_build.build_public_delivery(repository, artifact_root)

            calls = run.call_args_list
            self.assertEqual(6, len(calls))
            self.assertEqual(
                [1200, 600, 7200, 1200, 900, 1800],
                [call.kwargs["timeout"] for call in calls],
            )
            self.assertEqual(
                [
                    "maven-dependencies-attempt-1.stdout.log",
                    "maven-artifact-digests.stdout.log",
                    "reproducible-maven-build.stdout.log",
                    "runtime-package-staging.stdout.log",
                    "packaged-runtime-probe.stdout.log",
                    "runtime-image-verification.stdout.log",
                ],
                [Path(call.args[1]).name for call in calls],
            )
            self.assertTrue(all(call.kwargs["termination_grace"] == 45 for call in calls))

    def test_process_cleanup_failure_does_not_replace_phase_failure(self) -> None:
        with tempfile.TemporaryDirectory(prefix="j59-1-cleanup-failure-") as temporary:
            timeout = subprocess.TimeoutExpired(["fixture"], 1)
            cleanup = PermissionError("fixture process group cleanup denied")
            process = mock.Mock()
            process.wait.side_effect = timeout
            with (
                mock.patch("build_process.subprocess.Popen", return_value=process),
                mock.patch("build_process.stop_group", side_effect=cleanup),
                self.assertRaises(subprocess.TimeoutExpired) as caught,
            ):
                build_process.run_logged(
                    ["fixture"],
                    Path(temporary) / "stdout.log",
                    Path(temporary),
                    timeout=1,
                )

            self.assertIs(timeout, caught.exception)
            self.assertIs(cleanup, caught.exception.__cause__)

            process.wait.side_effect = None
            process.wait.return_value = 17
            with (
                mock.patch("build_process.subprocess.Popen", return_value=process),
                mock.patch("build_process.stop_group", side_effect=cleanup),
                self.assertRaises(subprocess.CalledProcessError) as failed,
            ):
                build_process.run_logged(
                    ["fixture"],
                    Path(temporary) / "failed-stdout.log",
                    Path(temporary),
                )

            self.assertEqual(17, failed.exception.returncode)
            self.assertIs(cleanup, failed.exception.__cause__)

            process.wait.side_effect = SystemExit(128 + signal.SIGTERM)
            with (
                mock.patch("build_process.subprocess.Popen", return_value=process),
                mock.patch("build_process.stop_group", side_effect=cleanup),
                self.assertRaises(SystemExit) as cancelled,
            ):
                build_process.run_logged(
                    ["fixture"],
                    Path(temporary) / "cancelled-stdout.log",
                    Path(temporary),
                )

            self.assertEqual(128 + signal.SIGTERM, cancelled.exception.code)
            self.assertIs(cleanup, cancelled.exception.__cause__)

            timeout = subprocess.TimeoutExpired(["fixture"], 1)
            timeout.__cause__ = cleanup
            log_directory = Path(temporary) / "phase-logs"
            with (
                mock.patch.object(j59_1_public_build, "run_logged", side_effect=timeout),
                self.assertRaises(j59_1_public_build.PublicBuildError) as failed_phase,
            ):
                j59_1_public_build._run_phase_command(
                    ["fixture"],
                    phase="fixture phase",
                    log_directory=log_directory,
                    log_name="fixture-phase",
                    cwd=Path(temporary),
                    environment={},
                    timeout=1,
                )

            self.assertIn("fixture phase timed out after 1s", str(failed_phase.exception))
            self.assertIn("process-group cleanup also failed", str(failed_phase.exception))
            self.assertIs(timeout, failed_phase.exception.__cause__)
            self.assertIn(
                "process-group cleanup also failed",
                (log_directory / "fixture-phase.stderr.log").read_text(),
            )

    def test_public_delivery_timeout_stops_child_group_and_skips_later_phases(self) -> None:
        directory = tempfile.TemporaryDirectory(prefix="j59-1-phase-timeout-")
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        (root / ".artifacts" / "m5").mkdir(parents=True)
        repository = root / "maven-repository"
        repository.mkdir()
        isolated_home = root / "maven-repository-home"
        isolated_home.mkdir()
        artifact_root = root / ".artifacts" / "m5" / "j59-timeout"
        jdk_home = root / "temurin21"
        (jdk_home / "bin").mkdir(parents=True)
        (jdk_home / "bin" / "java").write_text("locked JDK fixture\n", encoding="utf-8")
        child_pid = root / "child.pid"
        leader_pid = root / "leader.pid"
        self.addCleanup(_kill_process_group_from_file, leader_pid)
        package_marker = root / "package-stage-started"
        reproducible_build = root / "maven-reproducible-build.py"
        child_program = (
            "import os, signal, sys, time; from pathlib import Path; "
            "signal.signal(signal.SIGTERM, signal.SIG_IGN); "
            "Path(sys.argv[1]).write_text(str(os.getpid())); time.sleep(60)"
        )
        phase_script = "\n".join(
            (
                "import os, signal, subprocess, sys, time",
                "from pathlib import Path",
                "Path(os.environ['J59_TEST_LEADER_PID']).write_text(str(os.getpid()))",
                "child = " + repr(child_program),
                "subprocess.Popen([sys.executable, '-c', child, os.environ['J59_TEST_CHILD_PID']])",
                "print('phase still running', flush=True)",
                "time.sleep(60)",
            )
        )
        reproducible_build.write_text(phase_script + "\n", encoding="utf-8")
        package_runtime = root / "package-runtime.py"
        package_runtime.write_text(
            "from pathlib import Path; Path(" + repr(str(package_marker)) + ").touch()\n",
            encoding="utf-8",
        )
        packaged_runtime = root / "packaged-runtime.py"
        packaged_runtime.write_text("raise SystemExit(91)\n", encoding="utf-8")
        runtime_image = root / "runtime-image.py"
        runtime_image.write_text("raise SystemExit(92)\n", encoding="utf-8")

        with (
            mock.patch.object(j59_1_public_build, "ROOT", root),
            mock.patch.object(
                j59_1_public_build,
                "prepare_maven_dependencies",
                return_value=(repository, isolated_home),
            ),
            mock.patch.object(
                j59_1_public_build, "MAVEN_REPRODUCIBLE_BUILD", reproducible_build
            ),
            mock.patch.object(j59_1_public_build, "PACKAGE_RUNTIME_SCRIPT", package_runtime),
            mock.patch.object(j59_1_public_build, "PACKAGED_RUNTIME_SCRIPT", packaged_runtime),
            mock.patch.object(j59_1_public_build, "RUNTIME_IMAGE_SCRIPT", runtime_image),
            mock.patch.object(j59_1_public_build, "REPRODUCIBLE_BUILD_TIMEOUT_SECONDS", 3),
            mock.patch.object(j59_1_public_build, "PROCESS_TERMINATION_GRACE_SECONDS", 0.1),
            mock.patch.dict(
                os.environ,
                {
                    "ETCD_HBASE_JDK21_HOME": str(jdk_home),
                    "J59_TEST_CHILD_PID": str(child_pid),
                    "J59_TEST_LEADER_PID": str(leader_pid),
                },
            ),
        ):
            with self.assertRaisesRegex(
                j59_1_public_build.PublicBuildError,
                "locked J09 reproducible Maven build timed out after 3s",
            ) as timed_out:
                j59_1_public_build.build_public_delivery(repository, artifact_root)

        self.assertIsInstance(timed_out.exception.__cause__, subprocess.TimeoutExpired)
        self.assertTrue(child_pid.is_file())
        log_directory = artifact_root / "logs"
        self.assertIn(
            "phase still running",
            (log_directory / "reproducible-maven-build.stdout.log").read_text(),
        )
        self.assertTrue((log_directory / "reproducible-maven-build.stderr.log").is_file())
        self.assertFalse(package_marker.exists())
        self.assertFalse((log_directory / "runtime-package-staging.stdout.log").exists())
        state = subprocess.run(
            ["ps", "-p", child_pid.read_text(), "-o", "stat="],
            capture_output=True,
            text=True,
            timeout=3,
        ).stdout.strip()
        self.assertTrue(not state or state.startswith("Z"))

    def test_artifact_digest_verification_failure_is_fatal(self) -> None:
        calls: list[list[str]] = []
        verifier_errors: list[str] = []
        stale_artifact = maven_lock.collect_artifacts(
            maven_lock.load_lock(MAVEN_LOCK_PATH)
        )[0]

        with tempfile.TemporaryDirectory(prefix="j59-1-stale-artifact-") as temporary:
            repository = Path(temporary) / "repository"

            def stale_artifact_runner(
                command: list[str], **kwargs: object
            ) -> subprocess.CompletedProcess:
                calls.append(command)
                if command[0] == str(j59_1_public_build.MAVEN_ENTRYPOINT):
                    artifact_path = repository.resolve() / stale_artifact.relative_path
                    artifact_path.parent.mkdir(parents=True)
                    artifact_path.write_bytes(b"tampered locked artifact")
                    return subprocess.CompletedProcess(command, 0)
                verification = subprocess.run(
                    command,
                    capture_output=True,
                    text=True,
                    **kwargs,
                )
                verifier_errors.append(verification.stderr)
                return verification

            with self.assertRaisesRegex(
                j59_1_public_build.PublicBuildError,
                "locked Maven artifact digest verification failed",
            ):
                j59_1_public_build.prepare_maven_dependencies(
                    repository,
                    command_runner=stale_artifact_runner,
                    sleep=lambda _: None,
                )

            self.assertEqual(2, len(calls))
            self.assertIn("dependency:go-offline", calls[0])
            self.assertIn("--mode", calls[1])
            self.assertIn("artifacts", calls[1])
            self.assertIn("SHA-256 mismatch", "\n".join(verifier_errors))

    def test_success_uses_locked_entrypoint_and_isolated_home_and_repository(self) -> None:
        calls: list[tuple[list[str], dict[str, str]]] = []

        with tempfile.TemporaryDirectory(prefix="j59-1-success-") as temporary:
            repository = Path(temporary) / "repository"

            def successful_runner(
                command: list[str], **kwargs: object
            ) -> subprocess.CompletedProcess:
                environment = kwargs["env"]
                assert isinstance(environment, dict)
                calls.append((command, environment))
                return subprocess.CompletedProcess(command, 0)

            j59_1_public_build.prepare_maven_dependencies(
                repository,
                command_runner=successful_runner,
                sleep=lambda _: None,
            )

            self.assertEqual(2, len(calls))
            prepare_command, environment = calls[0]
            verify_command, verify_environment = calls[1]
            self.assertEqual(str(j59_1_public_build.MAVEN_ENTRYPOINT), prepare_command[0])
            self.assertEqual("server", prepare_command[prepare_command.index("-pl") + 1])
            resolved_repository = repository.resolve()
            isolated_home = resolved_repository.parent / f"{resolved_repository.name}-home"
            self.assertEqual(
                str(resolved_repository),
                environment["ETCD_HBASE_MAVEN_REPOSITORY"],
            )
            self.assertEqual(str(isolated_home), environment["HOME"])
            self.assertNotIn("MAVEN_ARGS", environment)
            self.assertEqual(environment, verify_environment)
            self.assertIn("--mode", verify_command)
            self.assertIn("artifacts", verify_command)
            self.assertIn(str(resolved_repository), verify_command)

    def test_public_delivery_reuses_locked_j09_package_and_image_pipeline(self) -> None:
        with tempfile.TemporaryDirectory(prefix="j59-1-public-delivery-") as temporary:
            root = Path(temporary)
            (root / ".artifacts" / "m5").mkdir(parents=True)
            repository = root / "maven-repository"
            artifact_root = root / ".artifacts" / "m5" / "j59-test"
            jdk_home = root / "temurin21"
            (jdk_home / "bin").mkdir(parents=True)
            (jdk_home / "bin" / "java").write_text("locked JDK fixture\n", encoding="utf-8")
            calls: list[tuple[list[str], dict[str, object]]] = []

            def successful_runner(command: list[str], **kwargs: object) -> subprocess.CompletedProcess:
                calls.append((command, kwargs))
                return subprocess.CompletedProcess(command, 0)

            reproducible_build = root / "scripts" / "verify" / "maven-reproducible-build.py"
            package_runtime = root / "scripts" / "verify" / "package-runtime.py"
            packaged_runtime = root / "scripts" / "verify" / "packaged-runtime.py"
            runtime_image = root / "scripts" / "verify" / "runtime-image.py"
            with (
                mock.patch.object(j59_1_public_build, "ROOT", root),
                mock.patch.object(j59_1_public_build, "MAVEN_REPRODUCIBLE_BUILD", reproducible_build),
                mock.patch.object(j59_1_public_build, "PACKAGE_RUNTIME_SCRIPT", package_runtime),
                mock.patch.object(j59_1_public_build, "PACKAGED_RUNTIME_SCRIPT", packaged_runtime),
                mock.patch.object(j59_1_public_build, "RUNTIME_IMAGE_SCRIPT", runtime_image),
                mock.patch.dict(
                    os.environ,
                    {
                        "ETCD_HBASE_JDK21_HOME": str(jdk_home),
                        "MAVEN_ARGS": "untrusted override",
                        "MAVEN_CONFIG": "untrusted config",
                    },
                ),
            ):
                result = j59_1_public_build.build_public_delivery(
                    repository,
                    artifact_root,
                    command_runner=successful_runner,
                    sleep=lambda _: None,
                )

            self.assertEqual(artifact_root, result)
            self.assertEqual(6, len(calls))
            j09_commands = [command for command, _ in calls[2:]]
            self.assertEqual(
                [
                    str(reproducible_build),
                    str(package_runtime),
                    str(packaged_runtime),
                    str(runtime_image),
                ],
                [command[2] for command in j09_commands],
            )
            self.assertEqual("install", j09_commands[0][j09_commands[0].index("--phase") + 1])
            self.assertEqual(
                str(artifact_root / "reproducible"),
                j09_commands[0][j09_commands[0].index("--output") + 1],
            )
            self.assertEqual(
                str(artifact_root / "reproducible" / "summary.json"),
                j09_commands[1][j09_commands[1].index("--verification") + 1],
            )
            self.assertEqual(
                str(artifact_root / "runtime"),
                j09_commands[1][j09_commands[1].index("--output") + 1],
            )
            self.assertEqual(
                str(artifact_root / "runtime"),
                j09_commands[2][j09_commands[2].index("--runtime") + 1],
            )
            self.assertEqual(
                str(artifact_root / "runtime"),
                j09_commands[3][j09_commands[3].index("--runtime") + 1],
            )
            self.assertEqual(
                str(artifact_root / "packaged-runtime"),
                j09_commands[2][j09_commands[2].index("--output") + 1],
            )
            self.assertEqual(
                str(artifact_root / "runtime-image"),
                j09_commands[3][j09_commands[3].index("--output") + 1],
            )
            environment = calls[2][1]["env"]
            self.assertIsInstance(environment, dict)
            assert isinstance(environment, dict)
            self.assertEqual(str(repository.resolve()), environment["ETCD_HBASE_MAVEN_REPOSITORY"])
            self.assertEqual(str(jdk_home), environment["ETCD_HBASE_JDK21_HOME"])
            self.assertEqual(str(repository.resolve().parent / "maven-repository-home"), environment["HOME"])
            self.assertNotIn("MAVEN_ARGS", environment)
            self.assertNotIn("MAVEN_CONFIG", environment)
            self.assertTrue(
                all(
                    options["env"] == environment and options["cwd"] == root
                    for _, options in calls[2:]
                )
            )

    def _assert_public_delivery_fails_at_stage(self, failing_stage: str) -> None:
        with tempfile.TemporaryDirectory(prefix="j59-1-public-delivery-failure-") as temporary:
            root = Path(temporary)
            (root / ".artifacts" / "m5").mkdir(parents=True)
            repository = root / "maven-repository"
            artifact_root = root / ".artifacts" / "m5" / "j59-fail"
            jdk_home = root / "temurin21"
            (jdk_home / "bin").mkdir(parents=True)
            (jdk_home / "bin" / "java").write_text("locked JDK fixture\n", encoding="utf-8")
            reproducible_build = root / "scripts" / "verify" / "maven-reproducible-build.py"
            package_runtime = root / "scripts" / "verify" / "package-runtime.py"
            packaged_runtime = root / "scripts" / "verify" / "packaged-runtime.py"
            runtime_image = root / "scripts" / "verify" / "runtime-image.py"
            failing_script = reproducible_build if failing_stage == "reproducible" else runtime_image
            calls: list[list[str]] = []

            def failed_stage_runner(
                command: list[str], **_: object
            ) -> subprocess.CompletedProcess:
                calls.append(command)
                exit_code = 19 if command[2] == str(failing_script) else 0
                return subprocess.CompletedProcess(command, exit_code)

            with (
                mock.patch.object(j59_1_public_build, "ROOT", root),
                mock.patch.object(
                    j59_1_public_build, "MAVEN_REPRODUCIBLE_BUILD", reproducible_build
                ),
                mock.patch.object(
                    j59_1_public_build, "PACKAGE_RUNTIME_SCRIPT", package_runtime
                ),
                mock.patch.object(
                    j59_1_public_build, "PACKAGED_RUNTIME_SCRIPT", packaged_runtime
                ),
                mock.patch.object(
                    j59_1_public_build, "RUNTIME_IMAGE_SCRIPT", runtime_image
                ),
                mock.patch.dict(
                    os.environ,
                    {"ETCD_HBASE_JDK21_HOME": str(jdk_home)},
                ),
            ):
                with self.assertRaisesRegex(
                    j59_1_public_build.PublicBuildError,
                    "no existing JAR fallback is permitted",
                ):
                    j59_1_public_build.build_public_delivery(
                        repository,
                        artifact_root,
                        command_runner=failed_stage_runner,
                        sleep=lambda _: None,
                    )

            expected_calls = 3 if failing_stage == "reproducible" else 6
            self.assertEqual(expected_calls, len(calls))
            self.assertEqual(str(failing_script), calls[-1][2])
            self.assertTrue(artifact_root.is_dir())

    def test_public_delivery_fails_closed_for_build_and_image_failures(self) -> None:
        for failing_stage in ("reproducible", "image"):
            with self.subTest(failing_stage=failing_stage):
                self._assert_public_delivery_fails_at_stage(failing_stage)

    def test_existing_artifact_root_is_rejected_before_maven_runs(self) -> None:
        with tempfile.TemporaryDirectory(prefix="j59-1-existing-output-") as temporary:
            root = Path(temporary)
            artifact_root = root / ".artifacts" / "m5" / "existing-run"
            artifact_root.mkdir(parents=True)
            repository = root / "maven-repository"
            calls: list[list[str]] = []

            def command_runner(command: list[str], **_: object) -> subprocess.CompletedProcess:
                calls.append(command)
                return subprocess.CompletedProcess(command, 0)

            with mock.patch.object(j59_1_public_build, "ROOT", root):
                with self.assertRaisesRegex(
                    j59_1_public_build.PublicBuildError,
                    "already exists; use a fresh run ID",
                ):
                    j59_1_public_build.build_public_delivery(
                        repository,
                        artifact_root,
                        command_runner=command_runner,
                        sleep=lambda _: None,
                    )

            self.assertEqual([], calls)
            self.assertFalse(repository.exists())


if __name__ == "__main__":
    unittest.main()
