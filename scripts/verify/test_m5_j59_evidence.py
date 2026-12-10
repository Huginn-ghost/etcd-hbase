#!/usr/bin/env python3
"""Synthetic checks for source-bound J59 package evidence."""

import hashlib
import json
from pathlib import Path
import tempfile
import unittest
import zipfile

import m5_j59_evidence as evidence


COMMIT = "a" * 40
TREE = "b" * 40


class RuntimePackageTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="m5-j59-package-")
        self.addCleanup(self.temporary.cleanup)
        self.output = Path(self.temporary.name) / "public-build"
        self.runtime = self.output / "runtime"
        self.library = self.runtime / "lib"
        self.library.mkdir(parents=True)
        self.runtime.chmod(0o755)
        self.library.chmod(0o755)

        jars = {}
        jar_inventory = []
        for module in evidence.PROJECT_MODULES:
            name = module + "-0.1.0.jar"
            data = self.jar_bytes(module)
            (self.library / name).write_bytes(data)
            (self.library / name).chmod(0o644)
            digest = hashlib.sha256(data).hexdigest()
            jars[f"{module}/target/{name}"] = digest
            jar_inventory.append({"file": name, "sha256": digest,
                                  "preserved_legal_entries": ["META-INF/LICENSE"]})
        test_name = "hbase-0.1.0-tests.jar"
        jars[f"hbase/target/{test_name}"] = hashlib.sha256(self.jar_bytes("tests")).hexdigest()

        dependency = "protobuf-java-4.0.jar"
        dependency_bytes = self.jar_bytes("protobuf")
        (self.library / dependency).write_bytes(dependency_bytes)
        (self.library / dependency).chmod(0o644)
        jar_inventory.append({"file": dependency, "sha256": hashlib.sha256(dependency_bytes).hexdigest(),
                              "preserved_legal_entries": ["META-INF/LICENSE"]})
        classpath_names = [jar["file"] for jar in jar_inventory]
        (self.runtime / "classpath.txt").write_text(":".join("lib/" + name for name in classpath_names) + "\n")
        for name, content in (("container.json", "{}\n"), ("server.json", "{}\n"),
                              ("release-status.json", "{}\n")):
            (self.runtime / name).write_text(content)
            (self.runtime / name).chmod(0o644)
        (self.runtime / "etcd-hbase").write_text("#!/bin/sh\nexit 0\n")
        (self.runtime / "etcd-hbase").chmod(0o755)
        manifest = {"source_checkout": COMMIT, "source_tree": TREE,
                    "classpath_order": jar_inventory,
                    "project_modules": sorted(evidence.PROJECT_MODULES),
                    "formal_release": False, "complete_notice_review": False}
        (self.runtime / "runtime-dependencies.json").write_text(json.dumps(manifest, sort_keys=True) + "\n")
        (self.runtime / "runtime-dependencies.json").chmod(0o644)
        build = {"checkout": COMMIT, "source_tree": TREE, "identical_jars": True, "jars": jars,
                 "builds": [{"run": number, "tests": 10, "failures": 0, "errors": 0, "skipped": 0}
                            for number in (1, 2)]}
        (self.output / "build-evidence.json").write_text(json.dumps(build, sort_keys=True) + "\n")

    @staticmethod
    def jar_bytes(marker):
        from io import BytesIO
        output = BytesIO()
        with zipfile.ZipFile(output, "w") as archive:
            archive.writestr("META-INF/LICENSE", "license text")
            archive.writestr("artifact.txt", marker)
        return output.getvalue()

    def validate(self):
        return evidence.validate_runtime_package(self.runtime, COMMIT, TREE)

    def test_valid_package_returns_candidate_bound_artifact_digests(self):
        result = self.validate()
        self.assertEqual("etcd-hbase-m5-j59-runtime-package/v1", result["schema"])
        self.assertEqual(COMMIT, result["source_commit"])
        self.assertEqual(TREE, result["source_tree"])
        self.assertRegex(result["package_sha256"], r"^[0-9a-f]{64}$")
        self.assertRegex(result["runtime_sha256"], r"^[0-9a-f]{64}$")
        self.assertIn("runtime/runtime-dependencies.json", result["files"])
        self.assertEqual(len(evidence.PROJECT_MODULES) + 1, len(result["jars"]))

    def test_wrong_commit_or_tree_is_rejected(self):
        with self.assertRaisesRegex(evidence.EvidenceError, "candidate commit and tree"):
            evidence.validate_runtime_package(self.runtime, "c" * 40, TREE)
        with self.assertRaisesRegex(evidence.EvidenceError, "candidate commit and tree"):
            evidence.validate_runtime_package(self.runtime, COMMIT, "d" * 40)

    def test_reproducibility_and_manifest_identity_are_required(self):
        build_path = self.output / "build-evidence.json"
        build = json.loads(build_path.read_text())
        build["identical_jars"] = False
        build_path.write_text(json.dumps(build))
        with self.assertRaisesRegex(evidence.EvidenceError, "reproducible build evidence"):
            self.validate()

    def test_runtime_jar_bytes_and_modes_are_checked(self):
        jar = self.library / "server-0.1.0.jar"
        jar.write_bytes(b"changed")
        with self.assertRaisesRegex(evidence.EvidenceError, "JAR content or mode differs"):
            self.validate()
        jar.write_bytes(self.jar_bytes("server"))
        jar.chmod(0o600)
        with self.assertRaisesRegex(evidence.EvidenceError, "JAR content or mode differs"):
            self.validate()

    def test_missing_extra_or_linked_package_entries_are_rejected(self):
        extra = self.runtime / "unexpected.txt"
        extra.write_text("extra")
        with self.assertRaisesRegex(evidence.EvidenceError, "incomplete or unexpected"):
            self.validate()
        extra.unlink()
        link = self.library / "alias.jar"
        link.symlink_to(self.library / "server-0.1.0.jar")
        with self.assertRaisesRegex(evidence.EvidenceError, "linked or special"):
            self.validate()

    def test_manifest_classpath_and_module_inventory_must_match(self):
        classpath = self.runtime / "classpath.txt"
        classpath.write_text("lib/server-0.1.0.jar\n")
        with self.assertRaisesRegex(evidence.EvidenceError, "classpath differs"):
            self.validate()
        classpath.write_text(":".join("lib/" + path.name for path in sorted(self.library.glob("*.jar"))) + "\n")
        manifest_path = self.runtime / "runtime-dependencies.json"
        manifest = json.loads(manifest_path.read_text())
        manifest["project_modules"].remove("admin")
        manifest_path.write_text(json.dumps(manifest))
        with self.assertRaisesRegex(evidence.EvidenceError, "runtime manifest"):
            self.validate()

    def test_duplicate_json_keys_and_unexpected_output_files_fail_closed(self):
        manifest = self.runtime / "runtime-dependencies.json"
        manifest.write_text('{"source_tree":"x","source_tree":"y"}')
        with self.assertRaisesRegex(evidence.EvidenceError, "duplicate keys"):
            self.validate()
        manifest.unlink()
        (self.output / "old-run.log").write_text("stale")
        with self.assertRaisesRegex(evidence.EvidenceError, "output contains missing or unexpected"):
            self.validate()


if __name__ == "__main__":
    unittest.main()
