#!/usr/bin/env python3
"""Negative controls for release inputs, reproducibility, runtime classpaths and probes."""
import copy
import errno
import hashlib
import importlib.util
import io
import json
import os
import signal
import subprocess
from pathlib import Path
import shutil
import sys
import tempfile
import time
import unittest
from contextlib import contextmanager, redirect_stdout
from unittest import mock
import zipfile
from runtime_probe import await_transport, check_observation
from build_process import run_logged, stop_group

ROOT = Path(__file__).resolve().parents[2]


def load(name, filename):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(filename))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


release = load("release_readiness", "release-readiness.py")
package = load("package_runtime", "package-runtime.py")
repro = load("reproducible", "maven-reproducible-build.py")
image = load("runtime_image", "runtime-image.py")
packaged = load("packaged_runtime", "packaged-runtime.py")


def successful_build_record(run, tested):
    record = {"run": run, "jars": {"server.jar": "a" * 64}}
    if tested:
        return dict(record, test_execution="passed", tests=3, failures=0, errors=0, skipped=0)
    return dict(record, test_execution="not-run", test_report_files=[], test_summary_lines=0)


@contextmanager
def _controlled_process_group():
    program = "import os,signal,sys; signal.signal(signal.SIGTERM,signal.SIG_IGN); print('ready',flush=True); sys.stdin.readline(); os._exit(0)"
    process = subprocess.Popen([sys.executable, "-c", program], stdin=subprocess.PIPE,
                               stdout=subprocess.PIPE, start_new_session=True)
    try:
        if process.stdout.readline() != b"ready\n":
            raise AssertionError("controlled process group did not become ready")
        yield process
    finally:
        if process.poll() is None:
            process.kill()
        process.wait(timeout=5)
        process.stdin.close()
        process.stdout.close()


def _finish_as_zombie(process):
    process.stdin.write(b"exit\n")
    process.stdin.flush()
    deadline = time.monotonic() + 5
    while True:
        state = subprocess.run(["ps", "-p", str(process.pid), "-o", "stat="], capture_output=True, text=True)
        if state.stdout.strip().startswith("Z"):
            return
        if state.stderr or time.monotonic() >= deadline:
            raise AssertionError("owned unreaped exit was not observed: " + state.stderr)
        time.sleep(0.01)


class DeliveryTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)

    def test_missing_release_decisions_cannot_become_implicit_approval(self):
        (self.root / "build").mkdir()
        path = self.root / "build/release-decisions.json"
        shutil.copyfile(ROOT / "build/release-decisions.json", path)
        self.assertEqual(["I07", "I08"], release.inspect(self.root)["waiting_inputs"])
        data = json.loads(path.read_text())
        data["I07"].update(state="approved", license_spdx="fixture-license", third_party_notice_reviewed=True, approval_reference="fixture-reference")
        path.write_text(json.dumps(data))
        with self.assertRaises(ValueError):
            release.inspect(self.root)
        path.write_text('{"schema_version":1,"schema_version":1,"I07":{},"I08":{}}')
        with self.assertRaises(ValueError):
            release.inspect(self.root)

    def test_reproducibility_rejects_missing_and_changed_jars(self):
        first = {"server.jar": "first", "spi.jar": "same"}
        repro.compare_jars(first, dict(first))
        for second in ({}, {"spi.jar": "same"}, dict(first, **{"server.jar": "changed"})):
            with self.assertRaises(ValueError):
                repro.compare_jars(first, second)

    def test_public_build_pair_tests_once_and_compares_a_second_clean_build(self):
        source = {"checkout": "fixture"}
        records = [successful_build_record(1, True), successful_build_record(2, False)]
        with mock.patch.object(repro, "build_once", side_effect=records) as build:
            result = repro.build_pair(self.root, ["m0-public"], "install", source)
        build.assert_has_calls([
            mock.call(self.root, 1, repro.maven_command(["m0-public"], "install"),
                      source, artifact_only=False),
            mock.call(self.root, 2, repro.maven_command(["m0-public"], "install", True),
                      source, artifact_only=True),
        ])
        self.assertEqual(2, build.call_count)
        self.assertEqual("J09-tested-build-pair", result["phase"])
        self.assertTrue(result["identical_jars"])
        self.assertEqual(["passed", "not-run"], [r["test_execution"] for r in result["builds"]])
        self.assertEqual(3, result["builds"][0]["tests"])
        self.assertNotIn("tests", result["builds"][1])

    def test_artifact_only_build_pair_remains_untested_in_both_builds(self):
        records = [successful_build_record(run, False) for run in (1, 2)]
        with mock.patch.object(repro, "build_once", side_effect=records) as build:
            result = repro.build_pair(self.root, ["m0-public"], "install", {}, artifact_only=True)
        self.assertTrue(all(call.kwargs["artifact_only"] for call in build.call_args_list))
        self.assertEqual(2, build.call_count)
        self.assertEqual("J09-artifact-only", result["phase"])
        self.assertTrue(result["artifact_only"])
        self.assertEqual("not-run", result["test_execution"])
        self.assertNotIn("comparison_command", result)

    def test_failed_tested_build_stops_before_the_comparison_build(self):
        with mock.patch.object(repro, "build_once", side_effect=ValueError("test failure")) as build:
            with self.assertRaisesRegex(ValueError, "test failure"):
                repro.build_pair(self.root, ["m0-public"], "install", {})
        self.assertEqual(1, build.call_count)
        self.assertFalse((self.root / "summary.json").exists())

    def test_build_pair_rejects_a_changed_comparison_jar(self):
        records = [successful_build_record(1, True), successful_build_record(2, False)]
        records[1]["jars"] = {"server.jar": "b" * 64}
        with mock.patch.object(repro, "build_once", side_effect=records):
            with self.assertRaisesRegex(ValueError, "JAR inventories or SHA-256 values differ"):
                repro.build_pair(self.root, ["m0-public"], "install", {})
        self.assertFalse((self.root / "summary.json").exists())

    def test_artifact_only_build_skips_test_collection_and_records_that_status(self):
        command = repro.maven_command(["m0-public"], "install", artifact_only=True)
        self.assertEqual(["-B", "-ntp", "-U", "-Pm0-public", "-DskipTests=true", "-DskipITs=true",
                          "-Dj03.skipWire=true", "clean", "install"], command[1:])
        normal_command = repro.maven_command(["m0-public"], "install")
        for argument in repro.ARTIFACT_ONLY_SKIP_ARGUMENTS:
            self.assertNotIn(argument, normal_command)
        jars = {"server-0.1.0-SNAPSHOT.jar": "a" * 64}
        artifact_root = self.root / "artifacts"
        artifact_root.mkdir()

        def successful_build(_command, log, _root):
            Path(log).write_text("", encoding="utf-8")
            return 0

        with mock.patch.object(repro, "run_logged", side_effect=successful_build) as build, \
                mock.patch.object(repro, "ROOT", self.root), \
                mock.patch.object(repro, "require_unchanged_source"), \
                mock.patch.object(repro, "packaged_jars", return_value=jars), \
                mock.patch.object(repro, "java_reports", side_effect=AssertionError("tests must not be reported")):
            result = repro.build_once(artifact_root, 1, command, {"checkout": "fixture"}, artifact_only=True)
        self.assertEqual(1, build.call_count)
        self.assertEqual(jars, result["jars"])
        self.assertEqual("not-run", result["test_execution"])
        self.assertEqual([], result["test_report_files"])
        self.assertEqual(0, result["test_summary_lines"])
        self.assertFalse({"tests", "failures", "errors", "skipped", "suites"} & result.keys())
        self.assertEqual(result, json.loads((self.root / "artifacts/run-1/summary.json").read_text()))

    def test_artifact_only_build_requires_all_test_execution_skip_controls(self):
        command = repro.maven_command(["m0-public"], "install", artifact_only=True)
        for missing in repro.ARTIFACT_ONLY_SKIP_ARGUMENTS:
            with self.subTest(missing=missing):
                artifact_root = self.root / ("missing-" + missing.removeprefix("-D").replace("=", "-"))
                invalid_command = [argument for argument in command if argument != missing]
                with mock.patch.object(repro, "run_logged") as build, \
                        self.assertRaisesRegex(ValueError, "must skip Surefire and Failsafe"):
                    repro.build_once(artifact_root, 1, invalid_command, {"checkout": "fixture"}, artifact_only=True)
                build.assert_not_called()
                self.assertFalse(artifact_root.exists())

    def test_artifact_only_build_rejects_test_reports_or_maven_run_summaries(self):
        command = repro.maven_command(["m0-public"], "install", artifact_only=True)
        evidence_cases = ("report", "summary")
        for evidence in evidence_cases:
            with self.subTest(evidence=evidence):
                root = self.root / ("repo-" + evidence)
                root.mkdir()
                artifact_root = root / "artifacts"
                artifact_root.mkdir()

                def build_with_test_evidence(_command, log, _working_root):
                    if evidence == "report":
                        report = root / "server/target/failsafe-reports/TEST-ProbeIT.xml"
                        report.parent.mkdir(parents=True, exist_ok=True)
                        report.write_text("<testsuite/>", encoding="utf-8")
                        Path(log).write_text("", encoding="utf-8")
                    else:
                        Path(log).write_text(
                            "[INFO] Tests run: 1, Failures: 0, Errors: 0, Skipped: 0\n", encoding="utf-8")
                    return 0

                with mock.patch.object(repro, "ROOT", root), \
                        mock.patch.object(repro, "run_logged", side_effect=build_with_test_evidence), \
                        mock.patch.object(repro, "require_unchanged_source"), \
                        mock.patch.object(repro, "packaged_jars", return_value={"server.jar": "a" * 64}), \
                        self.assertRaisesRegex(
                            ValueError, "artifact-only Maven build (executed tests|produced test reports)"):
                    repro.build_once(artifact_root, 1, command, {"checkout": "fixture"}, artifact_only=True)

    def jar(self, directory, name):
        directory.mkdir(parents=True, exist_ok=True)
        path = directory / name
        with zipfile.ZipFile(path, "w") as archive:
            archive.writestr("META-INF/NOTICE", "synthetic fixture notice")
        return path

    def test_runtime_preserves_order_and_rejects_stale_colliding_or_test_entries(self):
        server = self.jar(self.root / "project", "server.jar")
        dependency = self.jar(self.root / "repository", "dependency.jar")
        expected = {server.name: hashlib.sha256(server.read_bytes()).hexdigest()}
        ordered = package.validate_runtime_jars([server, dependency], expected)
        self.assertEqual([server.resolve(), dependency.resolve()], [path for path, _ in ordered])
        colliding = self.jar(self.root / "other-group", "dependency.jar")
        test_jar = self.jar(self.root / "repository", "hbase-tests.jar")
        testkit = self.jar(self.root / "repository", "testkit-0.1.0-SNAPSHOT.jar")
        legacy = self.jar(self.root / "repository", "protobuf-java-2.5.0.jar")
        for paths, hashes in (([server, dependency, colliding], expected), ([server, test_jar], expected),
                              ([server, legacy], expected), ([server, testkit], expected), ([server], {server.name: "wrong"}), ([dependency], expected)):
            with self.assertRaises(ValueError):
                package.validate_runtime_jars(paths, hashes)
        output = self.root / "output"
        output.mkdir()
        manifest = package.copy_jars(ordered, output)
        self.assertEqual(["META-INF/NOTICE"], manifest[0]["preserved_legal_entries"])
        self.assertEqual(0o755, (output / "lib").stat().st_mode & 0o777)
        self.assertEqual(0o644, (output / "lib/server.jar").stat().st_mode & 0o777)

    def observation(self, code="Unimplemented"):
        return {"case_id": "fixture", "evidence_scope": "transport", "method": "etcdserverpb.KV/Range", "response": None,
                "error": {"grpc_code": code}, "request": {"fields": {"key": "YQD/", "revision": "18014398509481984"}}}

    def test_runtime_probe_rejects_success_wrong_scope_and_int64_loss(self):
        record = self.observation()
        check_observation(json.dumps(record).encode() + b"\n", "fixture")
        for field, value in (("evidence_scope", "target-hbase"), ("response", {})):
            bad = dict(record, **{field: value})
            with self.assertRaises(ValueError):
                check_observation(json.dumps(bad).encode(), "fixture")
        record["request"]["fields"]["revision"] = 18014398509481984
        with self.assertRaises(ValueError):
            check_observation(json.dumps(record).encode(), "fixture")
        counter = self.root / "calls.txt"
        program = "from pathlib import Path; import sys; path=Path(sys.argv[1]); path.write_text(str(int(path.read_text())+1) if path.exists() else '1'); print(sys.argv[2])"
        with self.assertRaises(ValueError):
            await_transport([sys.executable, "-c", program, str(counter), json.dumps(self.observation())],
                            "fixture", self.root, timeout=2)
        self.assertEqual("1", counter.read_text(), "successful business response was retried")

    def test_group_cleanup_does_not_confuse_leader_exit_with_descendant_exit(self):
        pid_path = self.root / "child.pid"
        child = "import signal; signal.signal(signal.SIGTERM, signal.SIG_IGN); print('ready',flush=True); signal.pause()"
        leader = "import subprocess,sys; from pathlib import Path; child=subprocess.Popen([sys.executable,'-c',sys.argv[2]],stdout=subprocess.PIPE); child.stdout.readline(); Path(sys.argv[1]).write_text(str(child.pid))"
        process = subprocess.Popen([sys.executable, "-c", leader, str(pid_path), child], start_new_session=True)
        try:
            process.wait(timeout=5)
            child_pid = int(pid_path.read_text())
            stop_group(process, grace=0.2)
            state = subprocess.run(["ps", "-p", str(child_pid), "-o", "stat="], capture_output=True, text=True).stdout.strip()
            self.assertTrue(not state or state.startswith("Z"), "TERM-ignoring descendant survived cleanup")
        finally:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.wait(timeout=5)

    def test_group_cleanup_reaps_an_already_exited_leader(self):
        with _controlled_process_group() as process:
            _finish_as_zombie(process)
            stop_group(process, grace=0.2)
            self.assertEqual(0, process.returncode)

    def test_group_cleanup_handles_exit_between_poll_and_group_probe(self):
        with _controlled_process_group() as process:
            original_poll = process.poll
            released = False

            def poll_at_exit_boundary():
                nonlocal released
                result = original_poll()
                if result is None and not released:
                    released = True
                    _finish_as_zombie(process)
                return result

            with mock.patch.object(process, "poll", side_effect=poll_at_exit_boundary):
                stop_group(process, grace=0.2)
            self.assertTrue(released, "owned exit did not occur in the intended window")
            self.assertEqual(0, process.returncode)

    def test_outer_cancellation_allows_the_resource_owner_to_finish_cleanup(self):
        pid_path = self.root / "child.pid"
        marker = self.root / "cleanup.finished"
        child = "import signal; signal.signal(signal.SIGTERM, signal.SIG_IGN); print('ready',flush=True); signal.pause()"
        owner = """import subprocess,sys,time
from pathlib import Path
sys.path.insert(0,sys.argv[1])
from build_process import termination_is_exception,stop_group
with termination_is_exception():
 child=subprocess.Popen([sys.executable,'-c',sys.argv[4]],stdout=subprocess.PIPE,start_new_session=True)
 try:
  child.stdout.readline()
  Path(sys.argv[2]).write_text(str(child.pid))
  time.sleep(60)
 finally:
  time.sleep(0.3)
  stop_group(child,grace=0.05)
  Path(sys.argv[3]).write_text('finished')
"""
        try:
            with self.assertRaises(subprocess.TimeoutExpired):
                run_logged([sys.executable, "-c", owner, str(ROOT / "scripts/verify"), str(pid_path), str(marker), child],
                           self.root / "owner.log", ROOT, timeout=2, termination_grace=2)
            self.assertEqual("finished", marker.read_text())
            child_pid = int(pid_path.read_text())
            state = subprocess.run(["ps", "-p", str(child_pid), "-o", "stat="], capture_output=True, text=True).stdout.strip()
            self.assertTrue(not state or state.startswith("Z"), "owned resource survived outer cancellation")
        finally:
            if pid_path.exists():
                try:
                    os.killpg(int(pid_path.read_text()), signal.SIGKILL)
                except ProcessLookupError:
                    pass


class ProcessGroupTimingTest(unittest.TestCase):
    """Deterministic exit-publication and clock fixtures, not native errno evidence."""
    def setUp(self):
        self.elapsed = 0.0
        self.enterContext(mock.patch("build_process.time.monotonic", side_effect=lambda: self.elapsed))
        self.enterContext(mock.patch("build_process.time.sleep", side_effect=self.advance))
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)

    def advance(self, duration):
        self.assertGreater(duration, 0, "cleanup retried without advancing its bounded clock")
        self.elapsed += duration

    def test_pending_exit_is_retried_for_each_group_operation(self):
        for pending_signal in (signal.SIGTERM, 0, signal.SIGKILL):
            with self.subTest(pending_signal=pending_signal):
                self.elapsed = 0.0
                denials = 0
                pending_observations = []
                process = mock.Mock(pid=43210)
                process.wait.return_value = 0

                def poll():
                    result = None if denials < 3 else 0
                    if denials:
                        pending_observations.append(result)
                    return result

                def signal_group(pgid, signum):
                    nonlocal denials
                    self.assertEqual(process.pid, pgid)
                    if signum == pending_signal:
                        if denials < 3:
                            denials += 1
                            raise PermissionError(errno.EPERM, "fixture exit is not yet waitable")
                        raise ProcessLookupError(errno.ESRCH, "fixture group has now disappeared")

                process.poll.side_effect = poll
                with mock.patch("build_process.os.killpg", side_effect=signal_group):
                    stop_group(process, grace=0.2)
                self.assertEqual(3, denials)
                self.assertIn(None, pending_observations)
                self.assertIn(0, pending_observations)
                process.wait.assert_called_once()
                self.assertLessEqual(self.elapsed, 5.2)

    def test_pending_group_probe_leaves_time_for_forced_cleanup(self):
        process = mock.Mock(pid=43210)
        process.poll.return_value = 0
        process.wait.return_value = 0
        operations = []

        def signal_group(pgid, signum):
            self.assertEqual(process.pid, pgid)
            operations.append((signum, self.elapsed))
            if signum == 0:
                raise PermissionError(errno.EPERM, "fixture probe remains inconclusive")

        with mock.patch("build_process.os.killpg", side_effect=signal_group):
            stop_group(process, grace=0.2)
        kills = [at for signum, at in operations if signum == signal.SIGKILL]
        self.assertEqual(1, len(kills), "an inconclusive probe suppressed the real group KILL")
        self.assertAlmostEqual(0.2, kills[0])
        self.assertAlmostEqual(5.0, process.wait.call_args.kwargs["timeout"])

    def test_cleanup_signals_and_final_wait_share_one_budget(self):
        process = mock.Mock(pid=43210)
        process.poll.return_value = None
        denials = {signal.SIGTERM: 0, signal.SIGKILL: 0}
        operations = []

        def signal_group(pgid, signum):
            self.assertEqual(process.pid, pgid)
            operations.append((signum, self.elapsed))
            if signum in denials and denials[signum] < 2:
                denials[signum] += 1
                raise PermissionError(errno.EPERM, "fixture transient signal refusal")

        def wait(timeout):
            self.elapsed += timeout
            raise subprocess.TimeoutExpired("fixture leader", timeout)

        process.wait.side_effect = wait
        with mock.patch("build_process.os.killpg", side_effect=signal_group):
            with self.assertRaises(subprocess.TimeoutExpired):
                stop_group(process, grace=0.2)
        self.assertAlmostEqual(0.2, next(at for sig, at in operations if sig == signal.SIGKILL))
        self.assertAlmostEqual(4.9, process.wait.call_args.kwargs["timeout"])
        self.assertAlmostEqual(5.2, self.elapsed, "signal recovery restarted the cleanup budget")

    def test_final_wait_keeps_its_five_second_cap_when_group_disappears_early(self):
        process = mock.Mock(pid=43210)
        process.poll.return_value = 0
        process.wait.return_value = 0
        with mock.patch("build_process.os.killpg", side_effect=ProcessLookupError(errno.ESRCH, "fixture gone")):
            stop_group(process, grace=45)
        process.wait.assert_called_once_with(timeout=5)

    def test_final_wait_has_no_new_budget_after_the_force_deadline(self):
        process = mock.Mock(pid=43210)
        process.poll.return_value = 0
        process.wait.return_value = 0

        def signal_group(pgid, signum):
            self.assertEqual(process.pid, pgid)
            if signum == signal.SIGKILL:
                self.elapsed = 5.3  # Model an OS operation returning after the deadline.

        with mock.patch("build_process.os.killpg", side_effect=signal_group):
            stop_group(process, grace=0.2)
        process.wait.assert_called_once_with(timeout=0)

    def test_group_permission_denial_is_preserved_for_live_and_exited_leaders(self):
        for exit_code in (None, 0):
            with self.subTest(exit_code=exit_code):
                self.elapsed = 0.0
                process = mock.Mock(pid=43210)
                process.poll.return_value = exit_code
                process.wait.side_effect = subprocess.TimeoutExpired("fixture leader", 0) if exit_code is None else None
                process.wait.return_value = exit_code
                error = PermissionError(errno.EPERM, "fixture group remains unsignalable")
                operations = []

                def deny(pgid, signum):
                    self.assertEqual(process.pid, pgid)
                    operations.append((signum, self.elapsed))
                    raise error

                with mock.patch("build_process.os.killpg", side_effect=deny):
                    with self.assertRaises(PermissionError) as denied:
                        stop_group(process, grace=0.2)
                self.assertIs(error, denied.exception)
                self.assertAlmostEqual(0.2, next(at for sig, at in operations if sig == signal.SIGKILL))
                self.assertAlmostEqual(5.2, self.elapsed)
                process.wait.assert_not_called()

    def test_nonzero_exit_does_not_restart_failed_cleanup(self):
        process = mock.Mock()
        process.wait.return_value = 7
        error = PermissionError(errno.EPERM, "fixture cleanup was refused")
        with mock.patch("build_process.subprocess.Popen", return_value=process):
            with mock.patch("build_process.stop_group", side_effect=error) as cleanup:
                with self.assertRaises(subprocess.CalledProcessError) as failed:
                    run_logged(["fixture"], self.root / "build.log", ROOT)
        self.assertEqual(7, failed.exception.returncode)
        self.assertIs(error, failed.exception.__cause__)
        cleanup.assert_called_once_with(process, grace=5)

    def test_recovered_transition_preserves_the_original_timeout(self):
        process = mock.Mock(pid=43210)
        original = subprocess.TimeoutExpired("fixture build", 1)
        process.wait.side_effect = [original, 0]
        process.poll.side_effect = [None, None, None, 0]
        refused = PermissionError(errno.EPERM, "fixture exit publication is pending")
        gone = ProcessLookupError(errno.ESRCH, "fixture group disappeared")
        with mock.patch("build_process.subprocess.Popen", return_value=process):
            with mock.patch("build_process.os.killpg", side_effect=[refused, refused, refused, gone]):
                with self.assertRaises(subprocess.TimeoutExpired) as expired:
                    run_logged(["fixture"], self.root / "build.log", ROOT, timeout=1, termination_grace=0.2)
        self.assertIs(original, expired.exception)
        self.assertAlmostEqual(0.15, self.elapsed)

    def test_persistent_cleanup_denial_keeps_the_timeout_as_primary_failure(self):
        process = mock.Mock(pid=43210)
        original = subprocess.TimeoutExpired("fixture build", 1)
        process.wait.side_effect = original
        process.poll.return_value = None
        error = PermissionError(errno.EPERM, "fixture permission remains denied")
        with mock.patch("build_process.subprocess.Popen", return_value=process):
            with mock.patch("build_process.os.killpg", side_effect=error):
                with self.assertRaises(subprocess.TimeoutExpired) as expired:
                    run_logged(["fixture"], self.root / "build.log", ROOT, timeout=1, termination_grace=0.2)
        self.assertIs(original, expired.exception)
        self.assertIs(error, expired.exception.__cause__)
        self.assertAlmostEqual(5.2, self.elapsed)


class PublicImageAuthRetryTest(unittest.TestCase):
    def run_build(self, failure, retry_success):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            output = root / "output"
            output.mkdir()
            ambient = root / "ambient"
            ambient.mkdir()
            (ambient / "config.json").write_text('{"auths": {"fixture": {}}}')
            calls = root / "calls"
            fake = root / "fake-docker.py"
            fake.write_text("""import os, pathlib, sys
config = pathlib.Path(os.environ['DOCKER_CONFIG'])
with open(os.environ['TASK_DOCKER_CALLS'], 'a') as output:
    output.write(str(config) + '\\n')
if config == pathlib.Path(os.environ['TASK_DOCKER_AMBIENT']):
    print(os.environ['TASK_DOCKER_FAILURE'])
    sys.exit(1)
if list(config.iterdir()):
    print('retry config was not empty')
    sys.exit(2)
print('anonymous retry executed')
sys.exit(0 if os.environ['TASK_DOCKER_RETRY'] == 'success' else 1)
""")
            docker = image.Docker(output)
            docker.prefix = [sys.executable, str(fake)]
            environment = {"DOCKER_CONFIG": str(ambient), "TASK_DOCKER_AMBIENT": str(ambient),
                           "TASK_DOCKER_CALLS": str(calls), "TASK_DOCKER_FAILURE": failure,
                           "TASK_DOCKER_RETRY": "success" if retry_success else "failure"}
            with mock.patch.dict(os.environ, environment):
                try:
                    image._build_image(docker, root, {"platform": "linux/amd64"},
                                       root / "Dockerfile", "fixture:latest", "a" * 32)
                    succeeded = True
                except ValueError:
                    succeeded = False
            call_paths = calls.read_text().splitlines()
            combined = (output / "docker-build.log").read_text()
            return succeeded, call_paths, combined, (ambient / "config.json").read_text()

    def test_docker_info_does_not_persist_login_or_proxy_details(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            docker = image.Docker(output)
            response = subprocess.CompletedProcess([], 0, b"Username: synthetic-user\nHTTP Proxy: synthetic-secret\n", b"")
            with mock.patch.object(image.subprocess, "run", return_value=response):
                docker.call(["info"], log="docker-info.log")
            saved = (output / "docker-info.log").read_text()
            self.assertIn("succeeded", saved)
            self.assertNotIn("synthetic-user", saved)
            self.assertNotIn("synthetic-secret", saved)

    def test_hub_401_retries_once_with_empty_config(self):
        result, calls, combined, ambient = self.run_build(
            "failed to fetch auth.docker.io/token: 401 Unauthorized", True)
        self.assertTrue(result)
        self.assertEqual(2, len(calls))
        self.assertNotEqual(calls[0], calls[1])
        self.assertFalse(Path(calls[1]).exists(), "temporary Docker config must be removed")
        self.assertIn("401 Unauthorized", combined)
        self.assertIn("anonymous retry executed", combined)
        self.assertIn('"fixture"', ambient)

    def test_other_failures_are_not_retried(self):
        result, calls, combined, _ = self.run_build(
            "auth.docker.io/token: 429 Too Many Requests", True)
        self.assertFalse(result)
        self.assertEqual(1, len(calls))
        self.assertIn("429 Too Many Requests", combined)

    def test_unrelated_401_does_not_trigger_retry(self):
        result, calls, combined, _ = self.run_build(
            "auth.docker.io/token completed\nanother registry: 401 Unauthorized", True)
        self.assertFalse(result)
        self.assertEqual(1, len(calls))
        self.assertIn("another registry: 401 Unauthorized", combined)

    def test_exhausted_build_budget_does_not_start_retry(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            docker = image.Docker(output)
            def failed_build(_command, log, _cwd, **_options):
                log.write_text("auth.docker.io/token: 401 Unauthorized")
                return 1
            with mock.patch.object(image.time, "monotonic", side_effect=[0, 601]), \
                 mock.patch.object(image, "run_logged", side_effect=failed_build) as run:
                with self.assertRaisesRegex(ValueError, "runtime image build failed"):
                    image._build_image(docker, output, {"platform": "linux/amd64"},
                                       output / "Dockerfile", "fixture:latest", "a" * 32)
            self.assertEqual(1, run.call_count)

    def test_failed_anonymous_retry_remains_failure(self):
        result, calls, combined, _ = self.run_build(
            "auth.docker.io/token: 401 Unauthorized", False)
        self.assertFalse(result)
        self.assertEqual(2, len(calls))
        self.assertIn("anonymous retry executed", combined)
        self.assertFalse(Path(calls[1]).exists())


class RuntimeImageLifecycleTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.output = Path(directory.name) / "output"
        self.runtime = Path(directory.name) / "runtime"
        self.commands = []
        self.token = None
        self.built = False
        self.created = False
        self.failure = None
        self.container_id = "c" * 64
        self.image_id = "sha256:" + "d" * 64
        self.console = self.enterContext(redirect_stdout(io.StringIO()))
        self.enterContext(mock.patch.object(image.shutil, "which", return_value="docker"))
        self.enterContext(mock.patch.object(image, "run_logged", side_effect=self.build))
        self.enterContext(mock.patch.object(image.Docker, "call", autospec=True, side_effect=self.docker_call))
        self.probe = self.enterContext(mock.patch.object(image, "await_transport", return_value={"attempts": 3}))

    def build(self, command, log, cwd, **options):
        if command[0].endswith("go-m0.sh"):
            self.assertEqual("build", command[1])
            Path(command[command.index("-o") + 1]).write_bytes(b"fixture probe")
            return 0
        self.assertEqual(["docker", "--context", "default", "build"], command[:4])
        self.token = command[command.index("--label") + 1].split("=", 1)[1]
        self.built = True
        if self.failure == "build":
            raise subprocess.TimeoutExpired(command, 600)
        return 0

    def docker_call(self, docker, arguments, log=None, timeout=30):
        self.commands.append((arguments, timeout))
        operation = arguments[0]
        if operation == "info":
            if self.failure == "info":
                raise ValueError("fixture unavailable daemon")
            return "fixture daemon"
        if operation == "create":
            self.assertEqual("etcd-hbase.m0.verify=" + self.token, arguments[arguments.index("--label") + 1])
            self.created = True
            if self.failure == "create":
                raise subprocess.TimeoutExpired(arguments, timeout)
            return self.container_id
        if operation in ("container", "image") and arguments[1] == "ls":
            self.assertEqual("label=etcd-hbase.m0.verify=" + self.token, arguments[-1])
            resource_exists = self.created if operation == "container" else self.built
            return (self.container_id if operation == "container" else self.image_id) if resource_exists else ""
        if operation in ("container", "image") and arguments[1] == "rm":
            self.assertFalse((self.output / "summary.json").exists(), "passed report preceded owned cleanup")
            self.assertEqual([self.container_id if operation == "container" else self.image_id], arguments[3:])
            if self.failure == "cleanup":
                raise OSError("fixture removal failure")
            if operation == "container":
                self.created = False
            else:
                self.built = False
            return ""
        if operation == "inspect":
            if arguments[2] == "{{.Config.User}}":
                return "0:0" if self.failure == "user" else "65532:65532"
            return "137" if self.failure == "exit" else "143"
        if operation == "exec":
            (docker.output / log).write_text("java.specification.version = 21\njava.runtime.version = 21.0.12.1+1-LTS\njava.vendor = Eclipse Adoptium\n")
        if operation == "image" and arguments[1] == "inspect":
            return self.image_id
        if log and operation != "exec":
            (docker.output / log).write_text("fixture log\n")
        return ""

    def assert_released_without_pass(self):
        self.assertFalse(self.created)
        self.assertFalse(self.built)
        self.assertFalse((self.output / "summary.json").exists())

    def test_success_reports_only_after_owned_resource_removal(self):
        self.assertEqual(0, image.verify(self.runtime, self.output))
        summary = json.loads((self.output / "summary.json").read_text())
        lock = json.loads((ROOT / "build/dependency-lock.json").read_text())["runtimeImage"]
        self.assertEqual({"status": "passed", "scope": "runtime-image-transport", "image_test_passed": True,
                          "base": lock["reference"], "platform": "linux/amd64", "image_id": self.image_id,
                          "user": "65532:65532", "read_only": True, "network": "none",
                          "java": {"specification": "21", "runtime": "21.0.12.1+1-LTS", "vendor": "Eclipse Adoptium"},
                          "grpc_code": "Unimplemented", "attempts": 3, "exit_code": 143,
                          "backend_semantics_verified": False, "formal_image_published": False, "owned_resources_removed": True}, summary)
        self.assertEqual(summary, json.loads(self.console.getvalue()))
        self.assertFalse(self.created or self.built)

    def test_missing_cli_is_unavailable_without_allocating_resources(self):
        with mock.patch.object(image.shutil, "which", return_value=None):
            self.assertEqual(2, image.verify(self.runtime, self.output))
        self.assertEqual({"status": "unavailable", "reason": "docker-cli-unavailable", "image_test_passed": False},
                         json.loads((self.output / "summary.json").read_text()))
        self.assertEqual([], self.commands)

    def test_unavailable_daemon_is_distinct_from_image_failure(self):
        self.failure = "info"
        self.assertEqual(2, image.verify(self.runtime, self.output))
        self.assertEqual("default-local-docker-daemon-unavailable", json.loads((self.output / "summary.json").read_text())["reason"])
        self.assertFalse(self.created or self.built)

    def test_unknown_build_outcome_still_removes_labeled_image(self):
        self.failure = "build"
        with self.assertRaises(subprocess.TimeoutExpired):
            image.verify(self.runtime, self.output)
        self.assert_released_without_pass()

    def test_probe_preparation_failure_does_not_allocate_docker_resources(self):
        with mock.patch.object(image, "run_logged", return_value=1):
            with self.assertRaisesRegex(ValueError, "Linux runtime probe"):
                image.verify(self.runtime, self.output)
        self.assertEqual(["info"], [arguments[0] for arguments, _ in self.commands])
        self.assert_released_without_pass()

    def test_unknown_create_outcome_still_removes_labeled_container(self):
        self.failure = "create"
        with self.assertRaises(subprocess.TimeoutExpired):
            image.verify(self.runtime, self.output)
        self.assert_released_without_pass()

    def test_identity_rejection_still_releases_runtime(self):
        self.failure = "user"
        with self.assertRaisesRegex(ValueError, "unprivileged"):
            image.verify(self.runtime, self.output)
        self.assert_released_without_pass()

    def test_forced_exit_is_rejected_even_after_container_stop(self):
        self.failure = "exit"
        with self.assertRaisesRegex(ValueError, "forced termination"):
            image.verify(self.runtime, self.output)
        self.assert_released_without_pass()

    def test_probe_cancellation_releases_resources_and_propagates(self):
        self.probe.side_effect = KeyboardInterrupt("fixture cancellation")
        with self.assertRaises(KeyboardInterrupt):
            image.verify(self.runtime, self.output)
        self.assert_released_without_pass()

    def test_cleanup_failure_cannot_form_passed_summary(self):
        self.failure = "cleanup"
        with self.assertRaisesRegex(ValueError, "could not be fully released"):
            image.verify(self.runtime, self.output)
        self.assertFalse((self.output / "summary.json").exists())
        self.assertEqual(2, sum(arguments[1] == "rm" for arguments, _ in self.commands if arguments[0] in {"container", "image"}))

    def test_cleanup_budget_is_shared_across_resource_types(self):
        self.output.mkdir()
        self.token, self.built, self.created = "fixture", True, True
        with mock.patch.object(image.time, "monotonic", side_effect=[0, 10, 20, 29, 30.5]):
            with self.assertRaisesRegex(ValueError, "30 seconds"):
                image.Docker(self.output).cleanup(self.token)
        self.assertEqual([20, 10, 1], [timeout for _, timeout in self.commands])
        self.assertFalse(self.created)
        self.assertTrue(self.built, "image removal exceeded the remaining cleanup budget")


class J56RuntimeImageContractTest(unittest.TestCase):
    def setUp(self):
        self.host_config = {
            "ReadonlyRootfs": True,
            "Memory": 512 * 1024 * 1024,
            "PidsLimit": 256,
            "NetworkMode": "none",
            "CapDrop": ["ALL"],
            "SecurityOpt": ["no-new-privileges"],
            "Tmpfs": {"/tmp": "rw,exec,nosuid,size=67108864"},
        }
        self.mounts = [
            {"Destination": "/verify", "Type": "bind", "RW": False},
            {"Destination": image.J56_SECRET_DESTINATION, "Type": "bind", "RW": False},
            {"Destination": "/tmp", "Type": "tmpfs", "RW": True},
        ]

    def test_container_contract_records_readonly_secret_and_no_persistent_mounts(self):
        contract = image._validate_j56_container_contract("65532:65532", self.host_config, None, self.mounts)
        self.assertTrue(contract["read_only_root"])
        self.assertEqual(512 * 1024 * 1024, contract["memory_bytes"])
        self.assertEqual(256, contract["pids_limit"])
        self.assertEqual({"destination": image.J56_SECRET_DESTINATION, "type": "bind",
                          "read_only": True, "synthetic_fixture_only": True}, contract["secret_mount"])
        self.assertEqual([], contract["declared_volumes"])
        self.assertEqual([], contract["application_persistent_mounts"])

    def test_container_contract_accepts_docker_no_new_privileges_spellings(self):
        for value in ("no-new-privileges", "no-new-privileges=true", "no-new-privileges:true"):
            with self.subTest(value=value):
                host_config = copy.deepcopy(self.host_config)
                host_config["SecurityOpt"] = [value]
                image._validate_j56_container_contract("65532:65532", host_config, None, self.mounts)

    def test_container_contract_fails_closed_on_identity_storage_or_limit_changes(self):
        cases = []
        cases.append(("0:0", copy.deepcopy(self.host_config), None, copy.deepcopy(self.mounts)))
        host = copy.deepcopy(self.host_config)
        host["ReadonlyRootfs"] = False
        cases.append(("65532:65532", host, None, copy.deepcopy(self.mounts)))
        for field, value in (("Memory", 0), ("PidsLimit", 257), ("NetworkMode", "bridge"),
                             ("CapDrop", []), ("SecurityOpt", ["no-new-privileges:false"]),
                             ("Tmpfs", {"/tmp": "rw,exec,nosuid,size=128m"})):
            host = copy.deepcopy(self.host_config)
            host[field] = value
            cases.append(("65532:65532", host, None, copy.deepcopy(self.mounts)))
        cases.append(("65532:65532", copy.deepcopy(self.host_config), {"/data": {}}, copy.deepcopy(self.mounts)))
        mounts = copy.deepcopy(self.mounts)
        mounts[1]["RW"] = True
        cases.append(("65532:65532", copy.deepcopy(self.host_config), None, mounts))
        mounts = copy.deepcopy(self.mounts)
        mounts.append({"Destination": "/app/data", "Type": "volume", "RW": True})
        cases.append(("65532:65532", copy.deepcopy(self.host_config), None, mounts))
        for user, host_config, volumes, mounts in cases:
            with self.subTest(user=user, host_config=host_config, volumes=volumes, mounts=mounts):
                with self.assertRaises(ValueError):
                    image._validate_j56_container_contract(user, host_config, volumes, mounts)

    def test_secret_fixture_contains_only_non_sensitive_test_data(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = image._prepare_j56_secret_fixture(Path(temporary))
            self.assertEqual(set(image.J56_SECRET_FIXTURES), {path.name for path in directory.iterdir()})
            for name, content in image.J56_SECRET_FIXTURES.items():
                path = directory / name
                self.assertEqual(content, path.read_bytes())
                self.assertEqual(0o444, path.stat().st_mode & 0o777)
                self.assertIn(b"synthetic", content)

    def test_container_creation_requests_a_readonly_synthetic_secret_bind(self):
        docker = mock.Mock()
        docker.call.return_value = "a" * 64
        image._create_container(docker, "fixture-image", Path("/probe"), "token", Path("/fixture"))
        command = docker.call.call_args.args[0]
        self.assertIn("type=bind,src=/fixture,dst=" + image.J56_SECRET_DESTINATION + ",readonly", command)
        self.assertIn("--read-only", command)
        self.assertIn("--memory", command)
        self.assertIn("--pids-limit", command)

    def test_docker_unavailable_is_not_reported_as_a_j56_image_pass(self):
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "image"
            runtime = Path(temporary) / "runtime"
            with mock.patch.object(image.shutil, "which", return_value=None):
                self.assertEqual(2, image.verify(runtime, output, j56_contract=True))
            summary = json.loads((output / "summary.json").read_text())
            self.assertEqual({"status": "unavailable", "reason": "docker-cli-unavailable",
                              "image_test_passed": False}, summary)
            self.assertFalse((output / "synthetic-secret-fixture").exists())


class PackagedRuntimeLifecycleTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.runtime = self.root / "runtime"
        self.runtime.mkdir()
        self.output = self.root / "output"
        (self.runtime / "server.json").write_text(json.dumps({"listeners": [{"port": 0}]}))
        self.write_server("signal.signal(signal.SIGTERM, lambda _signum, _frame: sys.exit(143))\nprint('listeners=1 data_readiness=UNIMPLEMENTED', flush=True)\nsignal.pause()\n")
        self.processes = []
        self.original_popen = subprocess.Popen
        self.force_cleanup_timeout = False
        self.enterContext(redirect_stdout(io.StringIO()))
        self.enterContext(mock.patch.dict(os.environ, {"ETCD_HBASE_JDK21_HOME": "/fixture/jdk", "JAVA_TOOL_OPTIONS": "fixture", "JDK_JAVA_OPTIONS": "fixture", "_JAVA_OPTIONS": "fixture"}))
        self.enterContext(mock.patch.object(packaged, "run_logged", return_value=0))
        self.enterContext(mock.patch.object(packaged.subprocess, "Popen", side_effect=self.launch))
        self.probe = self.enterContext(mock.patch.object(packaged, "await_transport", side_effect=self.observe))

    def write_server(self, program):
        path = self.runtime / "etcd-hbase"
        path.write_text(f"#!{sys.executable}\nimport signal,sys\n" + program)
        path.chmod(0o755)

    def launch(self, command, **options):
        self.assertEqual("/fixture/jdk", options["env"]["JAVA_HOME"])
        for variable in ("JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS", "_JAVA_OPTIONS"):
            self.assertNotIn(variable, options["env"])
        process = self.original_popen(command, **options)
        self.processes.append(process)
        self.addCleanup(self.release_process, process)
        if self.force_cleanup_timeout:
            original_wait = process.wait
            def wait(timeout=None):
                if timeout == 15:
                    raise subprocess.TimeoutExpired(command, timeout)
                return original_wait(timeout=timeout)
            process.wait = wait
        return process

    def release_process(self, process):
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)

    def observe(self, command, case, output, alive):
        self.assertTrue(alive(), "probe observed a process it did not own")
        return {"attempts": 3}

    def assert_stopped_without_pass(self):
        self.assertEqual(1, len(self.processes))
        self.assertIsNotNone(self.processes[0].poll())
        self.assertFalse((self.output / "summary.json").exists())

    def test_success_stops_owned_process_and_retains_summary(self):
        summary = packaged.verify(self.runtime, self.output)
        self.assertEqual({"scope": "packaged-transport", "started": True, "grpc_code": "Unimplemented", "attempts": 3,
                          "exit_code": 143, "backend_semantics_verified": False}, summary)
        self.assertEqual(summary, json.loads((self.output / "summary.json").read_text()))
        self.assertEqual(143, self.processes[0].poll())

    def test_early_process_exit_does_not_produce_passed_report(self):
        self.write_server("raise SystemExit(17)\n")
        with self.assertRaisesRegex(ValueError, "listener startup"):
            packaged.verify(self.runtime, self.output)
        self.assert_stopped_without_pass()
        self.probe.assert_not_called()

    def test_driver_preparation_failure_does_not_start_process(self):
        with mock.patch.object(packaged, "run_logged", return_value=1):
            with self.assertRaisesRegex(ValueError, "driver build failed"):
                packaged.verify(self.runtime, self.output)
        self.assertEqual([], self.processes)
        self.assertFalse((self.output / "summary.json").exists())

    def test_protocol_failure_stops_owned_process_and_propagates(self):
        self.probe.side_effect = ValueError("fixture protocol failure")
        with self.assertRaisesRegex(ValueError, "fixture protocol failure"):
            packaged.verify(self.runtime, self.output)
        self.assert_stopped_without_pass()

    def test_bad_graceful_exit_is_not_rewritten_as_success(self):
        self.write_server("signal.signal(signal.SIGTERM, lambda _signum, _frame: sys.exit(9))\nprint('listeners=1 data_readiness=UNIMPLEMENTED', flush=True)\nsignal.pause()\n")
        with self.assertRaisesRegex(ValueError, "graceful shutdown"):
            packaged.verify(self.runtime, self.output)
        self.assert_stopped_without_pass()
        self.assertEqual(9, self.processes[0].returncode)

    def test_sigterm_during_observation_cleans_up_and_restores_handler(self):
        previous = signal.getsignal(signal.SIGTERM)
        self.probe.side_effect = lambda *args, **kwargs: os.kill(os.getpid(), signal.SIGTERM)
        with self.assertRaises(SystemExit) as cancelled:
            packaged.verify(self.runtime, self.output)
        self.assertEqual(143, cancelled.exception.code)
        self.assertEqual(previous, signal.getsignal(signal.SIGTERM))
        self.assert_stopped_without_pass()

    def test_cleanup_escalates_for_term_ignoring_process(self):
        self.write_server("signal.signal(signal.SIGTERM, signal.SIG_IGN)\nprint('listeners=1 data_readiness=UNIMPLEMENTED', flush=True)\nsignal.pause()\n")
        self.force_cleanup_timeout = True
        self.probe.side_effect = ValueError("fixture protocol failure")
        with self.assertRaisesRegex(ValueError, "fixture protocol failure"):
            packaged.verify(self.runtime, self.output)
        self.assert_stopped_without_pass()
        self.assertEqual(-signal.SIGKILL, self.processes[0].returncode)


if __name__ == "__main__":
    unittest.main()
