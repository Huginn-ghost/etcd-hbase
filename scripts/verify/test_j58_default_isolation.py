#!/usr/bin/env python3
"""Unit checks for fail-closed J58.5 package and release evidence policies."""
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import Mock, patch
import zipfile

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location(
    "j58_default_isolation", ROOT / "scripts/verify/j58-default-isolation.py")
VERIFY = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(VERIFY)


def create_temporary_artifact_directory(root):
    artifact_root = root / ".artifacts"
    artifact_root.mkdir(parents=True, exist_ok=True)
    return tempfile.TemporaryDirectory(dir=artifact_root)


class J58DefaultIsolationTest(unittest.TestCase):
    def setUp(self):
        self.temporary = create_temporary_artifact_directory(ROOT)
        self.directory = Path(self.temporary.name)
        self.runtime_count = 0

    def tearDown(self):
        self.temporary.cleanup()

    def write_runtime(self, extra_entry=None):
        self.runtime_count += 1
        runtime = self.directory / f"runtime-{self.runtime_count}"
        library_directory = runtime / "lib"
        library_directory.mkdir(parents=True)
        entries = []
        for module in sorted(VERIFY.RUNTIME_MODULES):
            jar_path = library_directory / f"{module}-0.1.0-SNAPSHOT.jar"
            with zipfile.ZipFile(jar_path, "w") as archive:
                if module == "server":
                    providers = "\n".join(sorted(VERIFY.BUILTIN_PROVIDERS)) + "\n"
                    archive.writestr(VERIFY.PROVIDER_SERVICE, providers)
                if module == "admin" and extra_entry:
                    archive.writestr(extra_entry, b"synthetic fixture")
            entries.append("lib/" + jar_path.name)
        (runtime / "classpath.txt").write_text(
            os.pathsep.join(entries) + "\n", encoding="utf-8")
        manifest = {"project_modules": sorted(VERIFY.RUNTIME_MODULES), "formal_release": False}
        (runtime / "runtime-dependencies.json").write_text(
            json.dumps(manifest), encoding="utf-8")
        return runtime

    def release_metadata(self):
        expected = VERIFY.EXPECTED_ARTIFACT
        pull_request = VERIFY.EXPECTED_PULL_REQUEST
        return (
            {"id": expected["id"], "name": expected["name"],
             "digest": expected["digest"], "expired": False,
             "workflow_run": {"id": expected["run_id"],
                              "head_sha": expected["head_sha"]}},
            {"id": expected["run_id"], "run_attempt": expected["run_attempt"],
             "head_sha": expected["head_sha"],
             "head_branch": pull_request["head_ref"], "event": "pull_request",
             "status": "completed", "conclusion": "success",
             "repository": {"full_name": VERIFY.EXPECTED_REPOSITORY},
             "pull_requests": []},
            [{"name": expected["check_name"], "conclusion": "success",
              "run_id": expected["run_id"], "head_sha": expected["head_sha"],
              "check_run_url": VERIFY.EXPECTED_CHECK_RUN_URL}],
            {"number": pull_request["number"],
             "head": {"sha": pull_request["head_sha"], "ref": pull_request["head_ref"],
                      "repo": {"full_name": pull_request["head_repository"]}},
             "base": {"ref": pull_request["base_ref"],
                      "repo": {"full_name": pull_request["base_repository"]}}},
            {"id": expected["check_run_id"], "name": expected["check_name"],
             "head_sha": expected["head_sha"], "status": "completed",
             "conclusion": "success", "pull_requests": []},
        )

    def test_default_runtime_accepts_builtin_provider_set_without_example_or_fixture(self):
        VERIFY.verify_default_runtime(self.write_runtime())

    def test_root_maven_reactor_keeps_the_provider_example_separate(self):
        VERIFY.verify_root_reactor_boundary()

    def test_clean_root_build_source_allows_only_isolation_file_changes(self):
        VERIFY.validate_build_source_scope(
            VERIFY.BUILD_INDEPENDENT_PATHS,
            ("docs/progress/local-report.md",))

    def test_clean_root_build_source_rejects_modified_build_inputs(self):
        with self.assertRaisesRegex(VERIFY.VerificationError, "build inputs are modified"):
            VERIFY.validate_build_source_scope(("pom.xml",), ())

    def test_clean_root_build_source_rejects_untracked_build_inputs(self):
        with self.assertRaisesRegex(VERIFY.VerificationError, "untracked build inputs"):
            VERIFY.validate_build_source_scope((), ("server/src/main/java/Local.java",))

    def test_default_runtime_probe_discards_inherited_runtime_overrides(self):
        environment = {
            "ETCD_HBASE_JDK21_HOME": "/locked-jdk",
            "ETCD_HBASE_MAVEN_REPOSITORY": "/locked-repository",
            "ETCD_HBASE_LISTENER_PORT": "invalid-override",
            "JAVA_HOME": "/locked-jdk",
        }
        self.assertEqual(
            {"ETCD_HBASE_JDK21_HOME": "/locked-jdk",
             "ETCD_HBASE_MAVEN_REPOSITORY": "/locked-repository",
             "JAVA_HOME": "/locked-jdk"},
            VERIFY.default_runtime_environment(environment))

    def test_full_mode_preserves_extension_startup_and_provider_scenarios(self):
        required = {
            "independent-extension-tck",
            "default-runtime-startup",
            "explicit-provider-errors",
        }
        self.assertTrue(required.issubset(VERIFY.verification_phases("full")))
        self.assertTrue(required.issubset(set(VERIFY.unrun_phases("local"))))

    def test_local_mode_runs_offline_package_checks_without_claiming_full_validation(self):
        phases = VERIFY.verification_phases("local")
        self.assertTrue(VERIFY.LOCAL_MODE_PHASES.issubset(phases))
        self.assertFalse(VERIFY.FULL_MODE_ONLY_PHASES.intersection(phases))
        self.assertIn("NOT RUN (requires --mode full)",
                      (ROOT / "scripts/verify/j58-default-isolation.py").read_text())

    def test_dedicated_workflow_explicitly_invokes_full_mode(self):
        workflow = (ROOT / ".github/workflows/j58-5-default-isolation.yml").read_text()
        self.assertIn("--mode full", workflow)
        self.assertNotIn("--release-artifact-dir", workflow)

    def test_dedicated_workflow_does_not_require_historical_artifact(self):
        workflow = (ROOT / ".github/workflows/j58-5-default-isolation.yml").read_text()
        self.assertIn("  checks: read", workflow)
        self.assertIn("  pull-requests: read", workflow)
        self.assertNotIn("pulls/93", workflow)
        self.assertNotIn("actions/artifacts/16405211714", workflow)

    def test_dedicated_workflow_uses_locked_jdk_without_unregistered_maven_cache(self):
        workflow = (ROOT / ".github/workflows/j58-5-default-isolation.yml").read_text()
        self.assertNotIn("cache: maven\n", workflow)
        self.assertNotIn("distribution: jdkfile\n", workflow)
        verify_archive = workflow.index(
            'python3 scripts/dev/download-locked-jdk.py --verify '
            '"$RUNNER_TEMP/locked-temurin-jdk.tar.gz"')
        extract_jdk = workflow.index(
            'tar -xzf "$RUNNER_TEMP/locked-temurin-jdk.tar.gz"')
        configure_java = workflow.index(
            'echo "JAVA_HOME=$jdk_home" >> "$GITHUB_ENV"')
        self.assertLess(verify_archive, extract_jdk)
        self.assertLess(extract_jdk, configure_java)
        self.assertIn(
            'echo "ETCD_HBASE_JDK21_HOME=$jdk_home" >> "$GITHUB_ENV"', workflow)
        self.assertIn('echo "$jdk_home/bin" >> "$GITHUB_PATH"', workflow)

    def test_dedicated_workflow_tracks_runtime_tck_and_packaging_inputs(self):
        workflow = (ROOT / ".github/workflows/j58-5-default-isolation.yml").read_text()
        required_paths = {f"{module}/src/**" for module in VERIFY.RUNTIME_MODULES}
        required_paths.update({
            "testkit/src/**",
            "examples/extensions/minimal-provider/**",
            "config/examples/j06/**",
            "config/examples/m3/**",
            ".mvn/**",
            "mvnw",
            "scripts/verify/maven-lock.py",
            "scripts/verify/test_maven_lock.py",
            "scripts/verify/test_mvn21_args.sh",
        })

        for path in required_paths:
            self.assertIn(f"      - '{path}'", workflow)

    def test_temporary_artifact_directory_creates_missing_parent_and_cleans_up(self):
        fresh_checkout = self.directory / "fresh-checkout"
        fresh_checkout.mkdir()

        with create_temporary_artifact_directory(fresh_checkout) as temporary:
            temporary_path = Path(temporary)
            self.assertTrue(temporary_path.is_dir())
            self.assertEqual(fresh_checkout / ".artifacts", temporary_path.parent)

        self.assertFalse(temporary_path.exists())

    def test_context_copies_the_ci_event_into_the_removed_temporary_directory(self):
        event = self.directory / "event.json"
        event.write_text("{}\n")
        temporary = self.directory / "temporary"
        temporary.mkdir()
        environment = {"GITHUB_EVENT_PATH": str(event)}
        copied = VERIFY._copy_github_event(environment, temporary)
        self.assertEqual(temporary / "github-event.json", copied)
        self.assertEqual("{}\n", copied.read_text())
        self.assertEqual(str(copied), environment["GITHUB_EVENT_PATH"])

    def test_default_runtime_rejects_example_classes_and_test_identity_files(self):
        for path in ("io/etcdhbase/example/minimal/MinimalProvider.class",
                     "credentials/test-account.keytab"):
            with self.subTest(path=path):
                with self.assertRaises(VERIFY.VerificationError):
                    VERIFY.verify_default_runtime(self.write_runtime(path))

    def test_default_runtime_rejects_non_builtin_service_provider(self):
        runtime = self.write_runtime()
        server_jar = runtime / "lib/server-0.1.0-SNAPSHOT.jar"
        with zipfile.ZipFile(server_jar, "w") as archive:
            archive.writestr(VERIFY.PROVIDER_SERVICE,
                             "io.etcdhbase.example.minimal.MinimalProviderFactory\n")
        with self.assertRaisesRegex(VERIFY.VerificationError, "non-built-in provider"):
            VERIFY.verify_default_runtime(runtime)

    def test_default_runtime_rejects_test_sasl_provider_descriptor(self):
        runtime = self.write_runtime()
        server_jar = runtime / "lib/server-0.1.0-SNAPSHOT.jar"
        with zipfile.ZipFile(server_jar, "w") as archive:
            archive.writestr(VERIFY.PROVIDER_SERVICE,
                             "\n".join(sorted(VERIFY.BUILTIN_PROVIDERS)) + "\n")
            archive.writestr("META-INF/services/javax.security.sasl.SaslClientFactory",
                             "org.example.TestSaslFactory\n")
        with self.assertRaisesRegex(VERIFY.VerificationError, "test SASL provider"):
            VERIFY.verify_default_runtime(runtime)

    def test_release_metadata_requires_exact_run_head_and_passed_check(self):
        artifact, run, jobs, pull_request, check_run = self.release_metadata()
        VERIFY.verify_release_metadata(artifact, run, jobs, pull_request, check_run)
        run["head_sha"] = "0" * 40
        with self.assertRaisesRegex(VERIFY.VerificationError, "workflow run"):
            VERIFY.verify_release_metadata(artifact, run, jobs, pull_request, check_run)

    def test_release_metadata_accepts_empty_run_pull_requests_when_external_evidence_matches(self):
        artifact, run, jobs, pull_request, check_run = self.release_metadata()
        self.assertEqual([], run["pull_requests"])
        self.assertEqual([], check_run["pull_requests"])
        VERIFY.verify_release_metadata(artifact, run, jobs, pull_request, check_run)

    def test_release_metadata_requires_exact_run_attempt(self):
        artifact, run, jobs, pull_request, check_run = self.release_metadata()
        run["run_attempt"] += 1
        with self.assertRaisesRegex(VERIFY.VerificationError, "workflow run"):
            VERIFY.verify_release_metadata(artifact, run, jobs, pull_request, check_run)

    def test_release_metadata_accepts_current_pull_request_head_change(self):
        artifact, run, jobs, pull_request, check_run = self.release_metadata()
        pull_request["head"]["sha"] = "0" * 40
        VERIFY.verify_release_metadata(artifact, run, jobs, pull_request, check_run)

    def test_full_candidate_does_not_require_historical_evidence(self):
        context = VERIFY.RunContext("full", 1, self.directory, self.directory, self.directory,
                                    {}, {}, None)
        with patch.object(VERIFY, "verify_release_artifact") as historical, \
             patch.object(VERIFY, "run_phase"), \
             patch.object(VERIFY, "_find_extension_jar", return_value=self.directory / "provider.jar"), \
             patch.object(VERIFY, "build_default_runtime", return_value=self.directory), \
             patch.object(VERIFY, "verify_default_runtime"), \
             patch.object(VERIFY, "verify_explicit_provider_errors") as provider_checks:
            VERIFY.verify_candidate(context, None)
        historical.assert_not_called()
        provider_checks.assert_called_once()

    def test_nonzero_phase_stops_started_child(self):
        import build_process
        ready = self.directory / "ready"
        marker = self.directory / "survived"
        child = ("import pathlib,time; pathlib.Path(%r).touch(); "
                 "time.sleep(2); pathlib.Path(%r).touch()") % (str(ready), str(marker))
        parent = ("import pathlib,subprocess,sys,time; subprocess.Popen([sys.executable,'-c',%r]); "
                  "p=pathlib.Path(%r); exec('while not p.exists():\\n time.sleep(.01)'); sys.exit(1)") % (child, str(ready))
        with patch.object(VERIFY, "stop_group", side_effect=lambda process, grace: build_process.stop_group(process, grace=.1)):
            code = VERIFY.run_process([sys.executable, "-c", parent], self.directory / "phase.log",
                                      os.environ.copy(), 5, ROOT)
        self.assertEqual(1, code)
        self.assertTrue(ready.exists())
        time.sleep(2.1)
        self.assertFalse(marker.exists())

    def test_cleanup_failure_is_attached_to_timeout(self):
        failure = subprocess.TimeoutExpired("phase", 1)
        process = Mock()
        process.wait.side_effect = failure
        with patch.object(VERIFY.subprocess, "Popen", return_value=process), \
             patch.object(VERIFY, "stop_group", side_effect=OSError("cleanup failed")):
            with self.assertRaisesRegex(VERIFY.VerificationError, "timed out") as raised:
                VERIFY.run_process(["phase"], self.directory / "timeout.log", {}, 1, ROOT)
        self.assertIn("cleanup failed", raised.exception.__notes__[0])

    def test_outer_cleanup_allows_nested_owner_to_finish(self):
        import build_process
        ready = self.directory / "owner-ready"
        marker = self.directory / "owner-cleaned"
        owner = '''import os,pathlib,signal,subprocess,sys,time
child = subprocess.Popen([sys.executable, "-c", "import signal,time; signal.signal(signal.SIGTERM, signal.SIG_IGN); print('ready',flush=True); time.sleep(30)"], stdout=subprocess.PIPE, start_new_session=True)
child.stdout.readline()
def finish(*_):
    time.sleep(.3)
    os.killpg(child.pid, signal.SIGKILL)
    child.wait()
    pathlib.Path(sys.argv[2]).touch()
    sys.exit(0)
signal.signal(signal.SIGTERM, finish)
pathlib.Path(sys.argv[1]).touch()
time.sleep(30)
'''
        def stop_with_short_test_budget(process, grace):
            self.assertGreaterEqual(grace, 50)
            build_process.stop_group(process, grace=2)
        with patch.object(VERIFY, "stop_group", side_effect=stop_with_short_test_budget):
            with self.assertRaisesRegex(VERIFY.VerificationError, "timed out"):
                VERIFY.run_process([sys.executable, "-c", owner, str(ready), str(marker)], self.directory / "owner.log",
                                   os.environ.copy(), 1, ROOT)
        self.assertTrue(ready.exists())
        self.assertTrue(marker.exists(), "nested owner was killed before cleanup completed")

    def test_release_metadata_rejects_conflicting_run_pull_request_association(self):
        artifact, run, jobs, pull_request, check_run = self.release_metadata()
        run["pull_requests"] = [{"number": 94}]
        with self.assertRaisesRegex(VERIFY.VerificationError, "not bound to PR #93"):
            VERIFY.verify_release_metadata(artifact, run, jobs, pull_request, check_run)

    def test_release_metadata_rejects_mismatched_check_run_identity(self):
        artifact, run, jobs, pull_request, check_run = self.release_metadata()
        check_run["id"] += 1
        with self.assertRaisesRegex(VERIFY.VerificationError, "check run identity"):
            VERIFY.verify_release_metadata(artifact, run, jobs, pull_request, check_run)

    def test_release_metadata_rejects_conflicting_check_run_pull_request_association(self):
        artifact, run, jobs, pull_request, check_run = self.release_metadata()
        check_run["pull_requests"] = [
            {"number": pull_request["number"], "head": {"sha": "0" * 40}}
        ]
        with self.assertRaisesRegex(VERIFY.VerificationError, "conflicting PR #93 head"):
            VERIFY.verify_release_metadata(artifact, run, jobs, pull_request, check_run)

    def test_release_metadata_rejects_job_not_linked_to_pinned_check_run(self):
        artifact, run, jobs, pull_request, check_run = self.release_metadata()
        jobs[0]["check_run_url"] = "https://api.github.com/repos/other/repo/check-runs/1"
        with self.assertRaisesRegex(VERIFY.VerificationError, "does not match its check run"):
            VERIFY.verify_release_metadata(artifact, run, jobs, pull_request, check_run)

    def test_release_metadata_rejects_missing_or_failed_package_check(self):
        artifact, run, jobs, pull_request, check_run = self.release_metadata()
        with self.assertRaisesRegex(VERIFY.VerificationError, "check is missing"):
            VERIFY.verify_release_metadata(artifact, run, [], pull_request, check_run)
        jobs[0]["conclusion"] = "failure"
        with self.assertRaisesRegex(VERIFY.VerificationError, "check is missing"):
            VERIFY.verify_release_metadata(artifact, run, jobs, pull_request, check_run)

    def test_release_metadata_rejects_changed_artifact_digest(self):
        artifact, run, jobs, pull_request, check_run = self.release_metadata()
        artifact["digest"] = "sha256:" + "0" * 64
        with self.assertRaisesRegex(VERIFY.VerificationError, "identity differs"):
            VERIFY.verify_release_metadata(artifact, run, jobs, pull_request, check_run)

    def test_archive_validation_rejects_path_traversal_and_corrupt_zip(self):
        archive_path = self.directory / "release.zip"
        with zipfile.ZipFile(archive_path, "w") as archive:
            archive.writestr("../escape.txt", "unsafe")
        with self.assertRaisesRegex(VERIFY.VerificationError, "unsafe path"):
            VERIFY.verify_safe_archive(archive_path)
        archive_path.write_bytes(b"not a zip archive")
        with self.assertRaisesRegex(VERIFY.VerificationError, "not a readable ZIP"):
            VERIFY.verify_safe_archive(archive_path)

    def test_release_archive_digest_rejects_a_different_artifact(self):
        archive_path = self.directory / "release.zip"
        with zipfile.ZipFile(archive_path, "w") as archive:
            archive.writestr("runtime/manifest.json", "{}")
        with self.assertRaisesRegex(VERIFY.VerificationError, "digest does not match"):
            VERIFY.verify_release_archive_digest(archive_path)

    def test_startup_error_match_requires_failure_and_exact_message(self):
        message = "backend identity provider factory is not available: minimal-example"
        output = "J58_PROVIDER_STARTUP_ERROR=" + message
        self.assertTrue(VERIFY.startup_error_matches(1, output, message))
        self.assertFalse(VERIFY.startup_error_matches(0, output, message))
        self.assertFalse(VERIFY.startup_error_matches(1, output, "different provider error"))

    def test_explicit_provider_probe_uses_factory_selection(self):
        source = self.directory / "probe-source/J58ProviderStartupProbe.java"
        VERIFY._write_probe_source(source)
        java_source = source.read_text(encoding="utf-8")

        self.assertIn("BackendIdentityProviderFactories.discover().require(arguments[1]", java_source)
        self.assertIn("Capability.CONNECTION_FACTORY", java_source)

    def test_expected_artifact_digest_is_a_sha256_value(self):
        digest = VERIFY.EXPECTED_ARTIFACT["digest"].removeprefix("sha256:")
        self.assertEqual(64, len(digest))
        self.assertEqual(digest.lower(), digest)
        self.assertNotEqual(hashlib.sha256(b"unrelated artifact").hexdigest(), digest)


if __name__ == "__main__":
    unittest.main()
