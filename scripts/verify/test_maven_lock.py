#!/usr/bin/env python3
"""Regression tests for the Maven lock verifier used by the build entrypoint."""

from __future__ import annotations

import copy
import importlib.util
import shutil
import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
LOCK_PATH = ROOT / "build" / "dependency-lock.json"
MODULE_PATH = ROOT / "scripts" / "verify" / "maven-lock.py"
SPEC = importlib.util.spec_from_file_location("maven_lock", MODULE_PATH)
assert SPEC is not None and SPEC.loader is not None
maven_lock = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = maven_lock
SPEC.loader.exec_module(maven_lock)


class MavenLockTest(unittest.TestCase):
    def setUp(self) -> None:
        self.lock = maven_lock.load_lock(LOCK_PATH)

    def test_project_pins_match_dependency_lock(self) -> None:
        self.assertEqual(9, maven_lock.validate_metadata(self.lock, ROOT / "pom.xml"))

    def test_unhandled_library_lock_entry_is_rejected(self) -> None:
        lock = copy.deepcopy(self.lock)
        lock["libraries"]["futureLibrary"] = {
            "coordinate": "org.example:future-library:1.0",
            "sha256": "0" * 64,
        }

        with self.assertRaisesRegex(maven_lock.LockError, "unsupported libraries entries"):
            maven_lock.validate_metadata(lock, ROOT / "pom.xml")

    def test_hbase_testing_util_version_and_digest_are_enforced(self) -> None:
        lock = copy.deepcopy(self.lock)
        lock["libraries"]["hbaseTestingUtil"]["coordinate"] = (
            "org.apache.hbase:hbase-testing-util:0.0.0-review-mismatch"
        )
        with self.assertRaisesRegex(maven_lock.LockError, "libraries.hbaseTestingUtil"):
            maven_lock.validate_metadata(lock, ROOT / "pom.xml")

        artifacts = maven_lock.collect_artifacts(self.lock)
        artifact = next(item for item in artifacts
                        if item.coordinate == "org.apache.hbase:hbase-testing-util")
        with tempfile.TemporaryDirectory(prefix="j04-lock-hbase-test-") as directory:
            path = Path(directory) / artifact.relative_path
            path.parent.mkdir(parents=True)
            path.write_bytes(b"tampered HBase testing artifact")
            with self.assertRaisesRegex(maven_lock.LockError, "SHA-256 mismatch"):
                maven_lock.verify_artifacts([artifact], Path(directory), require_all=True)

    def test_hbase_mapreduce_export_runtime_is_managed_declared_and_checksummed(self) -> None:
        lock = copy.deepcopy(self.lock)
        lock["libraries"]["hbaseMapReduce"]["coordinate"] = (
            "org.apache.hbase:hbase-mapreduce:0.0.0-review-mismatch"
        )
        with self.assertRaisesRegex(maven_lock.LockError, "libraries.hbaseMapReduce"):
            maven_lock.validate_metadata(lock, ROOT / "pom.xml")

        artifact = next(item for item in maven_lock.collect_artifacts(self.lock)
                        if item.coordinate == "org.apache.hbase:hbase-mapreduce")
        with tempfile.TemporaryDirectory(prefix="j57-lock-hbase-mapreduce-") as directory:
            path = Path(directory) / artifact.relative_path
            path.parent.mkdir(parents=True)
            path.write_bytes(b"tampered HBase MapReduce artifact")
            with self.assertRaisesRegex(maven_lock.LockError, "SHA-256 mismatch"):
                maven_lock.verify_artifacts([artifact], Path(directory), require_all=True)

    def test_hadoop_minikdc_version_and_digest_are_enforced(self) -> None:
        lock = copy.deepcopy(self.lock)
        lock["libraries"]["hadoopMiniKdc"]["coordinate"] = (
            "org.apache.hadoop:hadoop-minikdc:0.0.0-review-mismatch"
        )
        with self.assertRaisesRegex(maven_lock.LockError, "libraries.hadoopMiniKdc"):
            maven_lock.validate_metadata(lock, ROOT / "pom.xml")

        artifact = next(item for item in maven_lock.collect_artifacts(self.lock)
                        if item.coordinate == "org.apache.hadoop:hadoop-minikdc")
        with tempfile.TemporaryDirectory(prefix="j04-lock-minikdc-") as directory:
            path = Path(directory) / artifact.relative_path
            path.parent.mkdir(parents=True)
            path.write_bytes(b"tampered MiniKdc artifact")
            with self.assertRaisesRegex(maven_lock.LockError, "SHA-256 mismatch"):
                maven_lock.verify_artifacts([artifact], Path(directory), require_all=True)

    def test_javax_annotation_version_must_match_the_managed_dependency(self) -> None:
        lock = copy.deepcopy(self.lock)
        lock["libraries"]["javaxAnnotation"]["coordinate"] = (
            "javax.annotation:javax.annotation-api:0.0.0-review-mismatch"
        )

        with self.assertRaisesRegex(maven_lock.LockError, "libraries.javaxAnnotation"):
            maven_lock.validate_metadata(lock, ROOT / "pom.xml")

    def test_isolated_server_and_test_logger_pins_and_digests_are_enforced(self) -> None:
        for name in ("hbaseServerProtobuf", "slf4jTestLogger"):
            lock = copy.deepcopy(self.lock)
            coordinate = str(lock["libraries"][name]["coordinate"])
            lock["libraries"][name]["coordinate"] = coordinate.rsplit(":", 1)[0] + ":0.0.0-review-mismatch"
            with self.assertRaisesRegex(maven_lock.LockError, "libraries." + name):
                maven_lock.validate_metadata(lock, ROOT / "pom.xml")
            artifact = next(item for item in maven_lock.collect_artifacts(self.lock)
                            if item.coordinate == coordinate.rsplit(":", 1)[0])
            with tempfile.TemporaryDirectory(prefix="j04-test-runtime-lock-") as directory:
                path = Path(directory) / artifact.relative_path
                path.parent.mkdir(parents=True)
                path.write_bytes(b"tampered isolated test artifact")
                with self.assertRaisesRegex(maven_lock.LockError, "SHA-256 mismatch"):
                    maven_lock.verify_artifacts([artifact], Path(directory), require_all=True)

    def test_server_protobuf_copy_cannot_move_to_application_compile(self) -> None:
        self.assert_pom_override_rejected("hbase/pom.xml", """
  <build><plugins><plugin>
    <groupId>org.apache.maven.plugins</groupId><artifactId>maven-dependency-plugin</artifactId>
    <executions><execution><id>stage-hbase-server-protobuf</id><phase>compile</phase>
      <goals><goal>copy</goal></goals>
    </execution></executions>
  </plugin></plugins></build>
""", "libraries.hbaseServerProtobuf must be staged only for tests")

    def test_isolated_server_runtime_cannot_be_removed_from_the_lock(self) -> None:
        lock = copy.deepcopy(self.lock)
        del lock["libraries"]["hbaseServerProtobuf"]
        with self.assertRaisesRegex(maven_lock.LockError, "libraries.hbaseServerProtobuf is required"):
            maven_lock.validate_metadata(lock, ROOT / "pom.xml")

    def test_javax_annotation_digest_is_included_in_artifact_verification(self) -> None:
        lock = copy.deepcopy(self.lock)
        lock["libraries"]["javaxAnnotation"]["sha256"] = "0" * 64
        artifacts = maven_lock.collect_artifacts(lock)
        annotation_artifact = next(
            (artifact for artifact in artifacts if artifact.coordinate == "javax.annotation:javax.annotation-api"),
            None,
        )
        self.assertIsNotNone(annotation_artifact)

        assert annotation_artifact is not None
        with tempfile.TemporaryDirectory(prefix="m0-lock-javax-annotation-") as temp_dir:
            path = Path(temp_dir) / annotation_artifact.relative_path
            path.parent.mkdir(parents=True)
            path.write_bytes(b"tampered javax.annotation-api artifact")
            with self.assertRaisesRegex(maven_lock.LockError, "SHA-256 mismatch"):
                maven_lock.verify_artifacts([annotation_artifact], Path(temp_dir), require_all=True)

    def test_duplicate_json_keys_are_rejected(self) -> None:
        with tempfile.TemporaryDirectory(prefix="m0-lock-duplicate-") as temp_dir:
            path = Path(temp_dir) / "duplicate.json"
            path.write_text('{"plugins": {}, "plugins": {}}', encoding="utf-8")
            with self.assertRaisesRegex(maven_lock.LockError, "duplicate JSON key"):
                maven_lock.load_lock(path)

    def test_changed_plugin_version_is_rejected(self) -> None:
        lock = copy.deepcopy(self.lock)
        lock["plugins"]["maven-enforcer-plugin"]["version"] = "0.0.0-review-mismatch"
        with self.assertRaisesRegex(maven_lock.LockError, "Maven lock metadata mismatch"):
            maven_lock.validate_metadata(lock, ROOT / "pom.xml")

    def test_module_plugin_management_override_is_rejected(self) -> None:
        self.assert_module_override_rejected(
            "spi/pom.xml",
            """
  <build>
    <pluginManagement>
      <plugins>
        <plugin>
          <artifactId>maven-clean-plugin</artifactId>
          <version>3.4.1</version>
        </plugin>
      </plugins>
    </pluginManagement>
  </build>
""",
            "pluginManagement",
        )

    def test_module_dependency_management_override_is_rejected(self) -> None:
        self.assert_module_override_rejected(
            "spi/pom.xml",
            """
  <dependencyManagement>
    <dependencies>
      <dependency>
        <groupId>org.slf4j</groupId>
        <artifactId>slf4j-api</artifactId>
        <version>1.7.36</version>
      </dependency>
    </dependencies>
  </dependencyManagement>
""",
            "dependencyManagement",
        )

    def test_module_property_override_of_locked_version_is_rejected(self) -> None:
        self.assert_module_override_rejected(
            "hbase/pom.xml",
            """
  <properties>
    <hbase.version>2.6.5-hadoop3</hbase.version>
  </properties>
""",
            "module overrides locked version property hbase.version",
        )

    def test_module_profile_property_override_of_locked_version_is_rejected(self) -> None:
        self.assert_module_override_rejected(
            "hbase/pom.xml",
            """
  <profiles>
    <profile>
      <id>review-override</id>
      <activation><activeByDefault>true</activeByDefault></activation>
      <properties><hbase.version>2.6.5-hadoop3</hbase.version></properties>
    </profile>
  </profiles>
""",
            "module overrides locked version property hbase.version",
        )

    def test_root_profile_property_override_of_locked_version_is_rejected(self) -> None:
        self.assert_pom_override_rejected(
            "pom.xml",
            """
  <profiles>
    <profile>
      <id>root-version-override</id>
      <activation><activeByDefault>true</activeByDefault></activation>
      <properties><hbase.version>2.6.5-hadoop3</hbase.version></properties>
    </profile>
  </profiles>
""",
            "root overrides locked version property hbase.version",
        )

    def assert_module_override_rejected(
        self, module_path: str, override: str, mismatch_label: str
    ) -> None:
        self.assert_pom_override_rejected(module_path, override, mismatch_label)

    def assert_pom_override_rejected(
        self, pom_path: str, override: str, mismatch_label: str
    ) -> None:
        with tempfile.TemporaryDirectory(prefix="m0-lock-module-override-") as temp_dir:
            project = Path(temp_dir)
            for relative in ("pom.xml", ".mvn/wrapper/maven-wrapper.properties", ".mvn/wrapper/maven-wrapper.jar"):
                source = ROOT / relative
                destination = project / relative
                destination.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(source, destination)
            for module in maven_lock.read_project(ROOT / "pom.xml")[0][1:]:
                relative = module.relative_to(ROOT)
                destination = project / relative
                destination.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(module, destination)

            target = project / pom_path
            contents = target.read_text(encoding="utf-8")
            target.write_text(contents.replace("</project>", f"{override}</project>", 1), encoding="utf-8")
            with self.assertRaisesRegex(maven_lock.LockError, mismatch_label):
                maven_lock.validate_metadata(self.lock, project / "pom.xml")

    def test_wrong_native_classifier_is_rejected(self) -> None:
        lock = copy.deepcopy(self.lock)
        lock["nativeTools"]["protocGenGrpcJava"]["platformArtifacts"]["macos-aarch_64"]["coordinate"] = (
            "io.grpc:protoc-gen-grpc-java:exe:linux-x86_64"
        )
        with self.assertRaisesRegex(maven_lock.LockError, "classifier does not match"):
            maven_lock.validate_metadata(lock, ROOT / "pom.xml")

    def test_cached_artifact_digest_mismatch_is_rejected(self) -> None:
        artifact = maven_lock.Artifact("org.example:sample", "1.0", "0" * 64)
        with tempfile.TemporaryDirectory(prefix="m0-lock-artifact-") as temp_dir:
            path = Path(temp_dir) / artifact.relative_path
            path.parent.mkdir(parents=True)
            path.write_bytes(b"changed artifact")
            with self.assertRaisesRegex(maven_lock.LockError, "SHA-256 mismatch"):
                maven_lock.verify_artifacts([artifact], Path(temp_dir), require_all=True)

    def test_missing_artifact_is_deferred_for_partial_builds(self) -> None:
        artifact = maven_lock.Artifact("org.example:sample", "1.0", "0" * 64)
        with tempfile.TemporaryDirectory(prefix="m0-lock-missing-") as temp_dir:
            self.assertEqual((0, 1), maven_lock.verify_artifacts([artifact], Path(temp_dir), require_all=False))
            with self.assertRaisesRegex(maven_lock.LockError, "not cached"):
                maven_lock.verify_artifacts([artifact], Path(temp_dir), require_all=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)
