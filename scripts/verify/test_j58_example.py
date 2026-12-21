#!/usr/bin/env python3
"""Fail-closed regression checks for the isolated J58 example verifier."""
import hashlib
import importlib.util
from pathlib import Path
import sys
import tempfile
import os
import signal
import subprocess
import time
from unittest.mock import patch
import unittest
import xml.etree.ElementTree as ET
import zipfile

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location("j58_example", ROOT / "scripts/verify/j58-example.py")
VERIFY = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(VERIFY)


class J58ExamplePolicyTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.directory = Path(self.temporary.name)

    def tearDown(self):
        self.temporary.cleanup()

    def write_jar(self, descriptor, version=VERIFY.EXPECTED_VERSION, include_service=True):
        jar = self.directory / "minimal-provider.jar"
        with zipfile.ZipFile(jar, "w") as archive:
            if include_service:
                archive.writestr(VERIFY.SERVICE_PATH, descriptor)
            archive.writestr(
                "META-INF/maven/io.etcdhbase.examples/minimal-provider/pom.properties",
                f"version={version}\n")
        return jar

    def report(self, tests=1, failures=0, errors=0, skipped=0, output=None,
               include_test=True):
        report_directory = self.directory / "reports"
        report_directory.mkdir(exist_ok=True)
        output = output or "\n".join((VERIFY.SUCCESS_MARKER,
                                      f"J58_PROVIDER_JAR_SHA256={'a' * 64}"))
        suite = ET.Element("testsuite", tests=str(tests), failures=str(failures),
                           errors=str(errors), skipped=str(skipped))
        if include_test:
            ET.SubElement(suite, "testcase", name=VERIFY.EXPECTED_TEST)
        ET.SubElement(suite, "system-out").text = output
        ET.ElementTree(suite).write(report_directory / "TEST-minimal.xml")
        return report_directory

    def test_provider_archive_requires_one_expected_service_and_candidate_version(self):
        jar = self.write_jar(VERIFY.FACTORY_CLASS + "\n")
        digest = VERIFY.verify_provider_jar(jar)
        self.assertEqual(64, len(digest))

    def test_provider_archive_rejects_missing_or_duplicate_service_entries(self):
        with self.assertRaisesRegex(VERIFY.VerificationError, "descriptor"):
            VERIFY.verify_provider_jar(self.write_jar(""))
        with self.assertRaisesRegex(VERIFY.VerificationError, "descriptor"):
            VERIFY.verify_provider_jar(self.write_jar("", include_service=False))
        with self.assertRaisesRegex(VERIFY.VerificationError, "duplicate"):
            VERIFY.verify_provider_jar(self.write_jar(
                VERIFY.FACTORY_CLASS + "\n" + VERIFY.FACTORY_CLASS + "\n"))

    def test_provider_archive_rejects_version_mismatch(self):
        jar = self.write_jar(VERIFY.FACTORY_CLASS + "\n", version="0.2.0")
        with self.assertRaisesRegex(VERIFY.VerificationError, "version"):
            VERIFY.verify_provider_jar(jar)

    def test_consumer_report_requires_real_non_skipped_tck_and_matching_digest(self):
        report_directory = self.report()
        VERIFY.verify_surefire_report(report_directory, "a" * 64)
        with self.assertRaisesRegex(VERIFY.VerificationError, "skipped"):
            VERIFY.verify_surefire_report(self.report(skipped=1), "a" * 64)
        with self.assertRaisesRegex(VERIFY.VerificationError, "digest"):
            VERIFY.verify_surefire_report(
                self.report(output=VERIFY.SUCCESS_MARKER + "\nJ58_PROVIDER_JAR_SHA256=" + "b" * 64),
                "a" * 64)
        with self.assertRaisesRegex(VERIFY.VerificationError, "empty"):
            VERIFY.verify_surefire_report(self.report(tests=0), "a" * 64)
        with self.assertRaisesRegex(VERIFY.VerificationError, "unexpected"):
            VERIFY.verify_surefire_report(self.report(include_test=False), "a" * 64)
        with self.assertRaisesRegex(VERIFY.VerificationError, "empty, skipped, failed"):
            VERIFY.verify_surefire_report(self.report(failures=1), "a" * 64)
        with self.assertRaisesRegex(VERIFY.VerificationError, "empty, skipped, failed"):
            VERIFY.verify_surefire_report(self.report(errors=1), "a" * 64)
        with self.assertRaisesRegex(VERIFY.VerificationError, "secure HBase"):
            VERIFY.verify_surefire_report(
                self.report(output="J58_PROVIDER_JAR_SHA256=" + "a" * 64), "a" * 64)

    def test_maven_phase_failure_is_not_silently_accepted(self):
        log_directory = self.directory / "logs"
        log_directory.mkdir()
        with self.assertRaisesRegex(VERIFY.VerificationError, "phase failed"):
            VERIFY.run_phase("phase", [sys.executable, "-c", "raise SystemExit(1)"],
                             log_directory, os.environ.copy(), 1)

    def test_failed_phases_terminate_started_child_process_group(self):
        log_directory = self.directory / "logs"
        log_directory.mkdir()
        for exit_early in (False, True):
            with self.subTest(exit_early=exit_early):
                ready = self.directory / f"ready-{exit_early}"
                marker = self.directory / f"survived-{exit_early}"
                child = ("import pathlib,time; pathlib.Path(%r).touch(); "
                         "time.sleep(3); pathlib.Path(%r).touch()") % (str(ready), str(marker))
                parent = ("import pathlib,subprocess,sys,time; "
                          "subprocess.Popen([sys.executable,'-c',%r]); "
                          "p=pathlib.Path(%r); "
                          "exec('while not p.exists():\\n time.sleep(0.01)'); %s") % (
                              child, str(ready), "sys.exit(1)" if exit_early else "time.sleep(20)")
                with self.assertRaisesRegex(VERIFY.VerificationError,
                                            "failed with exit 1" if exit_early else "timed out"):
                    VERIFY.run_phase("phase", [sys.executable, "-c", parent], log_directory,
                                     os.environ.copy(), 1)
                self.assertTrue(ready.exists(), "child did not start")
                time.sleep(3.2)
                self.assertFalse(marker.exists(), "child survived the failed phase")

    def test_sigterm_stops_started_phase(self):
        log_directory = self.directory / "logs"
        log_directory.mkdir()
        ready = self.directory / "sigterm-ready"
        marker = self.directory / "sigterm-survived"
        child = ("import pathlib,time; pathlib.Path(%r).touch(); "
                 "time.sleep(8); pathlib.Path(%r).touch()") % (str(ready), str(marker))
        owner = ("import sys; sys.path.insert(0,sys.argv[1]); "
                 "import importlib.util; s=importlib.util.spec_from_file_location('v',sys.argv[2]); "
                 "v=importlib.util.module_from_spec(s); s.loader.exec_module(v); "
                 "v.run_phase('phase',[sys.executable,'-c',sys.argv[4]],"
                 "__import__('pathlib').Path(sys.argv[3]),__import__('os').environ.copy(),60)")
        process = subprocess.Popen([sys.executable, "-c", owner, str(ROOT / "scripts/verify"),
                                    str(ROOT / "scripts/verify/j58-example.py"),
                                    str(log_directory), child])
        try:
            deadline = time.monotonic() + 5
            while not ready.exists() and time.monotonic() < deadline:
                time.sleep(0.02)
            self.assertTrue(ready.exists(), "phase did not start")
            process.send_signal(signal.SIGTERM)
            self.assertEqual(128 + signal.SIGTERM, process.wait(timeout=15))
            time.sleep(8.2)
            self.assertFalse(marker.exists(), "phase survived cancellation")
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()

    def test_cleanup_failure_does_not_replace_phase_failure(self):
        failure = VERIFY.VerificationError("phase failed with exit 1")
        with patch.object(VERIFY, "stop_group", side_effect=subprocess.TimeoutExpired("owned", 5)):
            VERIFY.stop_phase_group(object(), failure)
        self.assertIn("cleanup failed", failure.__notes__[0])
        self.assertIn("exit 1", str(failure))

    def test_final_process_wait_uses_bounded_timeout(self):
        from unittest.mock import Mock
        import build_process
        process = Mock()
        process.wait.side_effect = subprocess.TimeoutExpired("owned", 5)
        failure = VERIFY.VerificationError("phase failed")
        with patch.object(build_process, "_terminate_group", return_value=False), \
             patch.object(build_process, "_signal_group"):
            VERIFY.stop_phase_group(process, failure)
        self.assertLessEqual(process.wait.call_args.kwargs["timeout"], 5)
        self.assertIn("cleanup failed", failure.__notes__[0])

    def test_fixture_install_skips_unrelated_unit_and_integration_suites(self):
        command = VERIFY.provider_fixture_install_command("mvn", self.directory / "repository")
        self.assertIn("-DskipTests", command)
        self.assertIn("-DskipITs", command)
        self.assertIn("-pl", command)
        self.assertEqual("server,hbase,testkit", command[command.index("-pl") + 1])

    def test_isolated_repository_is_seeded_without_reactor_snapshots(self):
        source = self.directory / "shared"
        destination = self.directory / "isolated"
        public = source / "io/grpc/grpc-bom/1.84.1/grpc-bom-1.84.1.pom"
        metadata = source / "io/grpc/grpc-bom/1.84.1/_remote.repositories"
        reactor = source / "io/etcdhbase/server/0.1.0-SNAPSHOT/server.jar"
        snapshot = source / "org/example/demo/1.0-SNAPSHOT/demo.pom"
        for path in (public, metadata, reactor, snapshot):
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(path.name.encode())

        copied = VERIFY.seed_isolated_repository(source, destination)

        self.assertEqual(2, copied)
        self.assertEqual(public.read_bytes(),
                         (destination / public.relative_to(source)).read_bytes())
        self.assertEqual(metadata.read_bytes(),
                         (destination / metadata.relative_to(source)).read_bytes())
        self.assertFalse((destination / reactor.relative_to(source)).exists())
        self.assertFalse((destination / snapshot.relative_to(source)).exists())

    def test_hbase_server_protobuf_is_staged_next_to_the_installed_fixture_jar(self):
        repository = self.directory / "repository"
        artifact_directory = repository / "io/etcdhbase/hbase/0.1.0-SNAPSHOT"
        artifact_directory.mkdir(parents=True)
        (artifact_directory / "hbase-0.1.0-SNAPSHOT-tests.jar").write_bytes(b"fixture")
        source = self.directory / "protobuf-java-server.jar"
        source.write_bytes(b"locked legacy protobuf")
        expected_digest = hashlib.sha256(source.read_bytes()).hexdigest()

        VERIFY.stage_hbase_fixture_sidecar(repository, source, expected_digest)

        sidecar = artifact_directory / "server-libs/protobuf-java-server.jar"
        self.assertEqual(source.read_bytes(), sidecar.read_bytes())

    def test_hbase_server_protobuf_fixture_rejects_missing_or_unlocked_artifacts(self):
        repository = self.directory / "repository"
        artifact_directory = repository / "io/etcdhbase/hbase/0.1.0-SNAPSHOT"
        artifact_directory.mkdir(parents=True)
        source = self.directory / "protobuf-java-server.jar"
        source.write_bytes(b"fixture")
        expected_digest = hashlib.sha256(source.read_bytes()).hexdigest()
        with self.assertRaisesRegex(VERIFY.VerificationError, "test fixture jar"):
            VERIFY.stage_hbase_fixture_sidecar(repository, source, expected_digest)

        (artifact_directory / "hbase-0.1.0-SNAPSHOT-tests.jar").write_bytes(b"fixture")
        with self.assertRaisesRegex(VERIFY.VerificationError, "differs from the locked artifact"):
            VERIFY.stage_hbase_fixture_sidecar(repository, source, "0" * 64)

    def test_poms_keep_extension_out_of_reactor_and_test_dependencies_separate(self):
        namespace = {"m": "http://maven.apache.org/POM/4.0.0"}
        root_modules = [module.text for module in
                        ET.parse(ROOT / "pom.xml").findall("m:modules/m:module", namespace)]
        self.assertNotIn("examples/extensions/minimal-provider", root_modules)
        provider_pom = ET.parse(VERIFY.PROVIDER / "pom.xml")
        self.assertEqual("", provider_pom.findtext("m:parent/m:relativePath", namespaces=namespace))
        provider_dependencies = provider_pom.findall("m:dependencies/m:dependency", namespace)
        self.assertEqual(["spi"], [item.findtext("m:artifactId", namespaces=namespace)
                                   for item in provider_dependencies
                                   if item.findtext("m:scope", "compile", namespace) != "test"])
        consumer_pom = ET.parse(VERIFY.CONSUMER / "pom.xml")
        consumer_dependencies = consumer_pom.findall("m:dependencies/m:dependency", namespace)
        surefire = next(plugin for plugin in consumer_pom.findall(
            "m:build/m:plugins/m:plugin", namespace)
            if plugin.findtext("m:artifactId", namespaces=namespace) == "maven-surefire-plugin")
        self.assertEqual("-Dj58.fork.number=${surefire.forkNumber}",
                         surefire.findtext("m:configuration/m:argLine", namespaces=namespace))
        test_dependencies = {
            item.findtext("m:artifactId", namespaces=namespace):
            item.findtext("m:scope", "compile", namespace)
            for item in consumer_dependencies
        }
        for artifact in ("testkit", "server", "hbase-testing-util", "hadoop-minikdc",
                         "junit-jupiter"):
            self.assertEqual("test", test_dependencies[artifact])

    def test_extension_production_sources_use_only_jdk_and_public_spi_types(self):
        for source in (VERIFY.PROVIDER / "src/main/java").rglob("*.java"):
            for line in source.read_text(encoding="utf-8").splitlines():
                if not line.startswith("import "):
                    continue
                imported = line.removeprefix("import ").removesuffix(";")
                self.assertTrue(imported.startswith("java.")
                                or imported.startswith("io.etcdhbase.spi."),
                                f"production extension imported a non-public API: {imported}")


if __name__ == "__main__":
    unittest.main()
