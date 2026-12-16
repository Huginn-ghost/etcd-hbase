#!/usr/bin/env python3
"""Focused fixture tests for the J58.1 source and packaged API boundary checker."""

import importlib.util
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
import zipfile
from unittest.mock import patch


SPEC = importlib.util.spec_from_file_location(
    "j58_api_boundary", Path(__file__).with_name("j58-api-boundary.py")
)
boundary = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = boundary
SPEC.loader.exec_module(boundary)

MAVEN_NS = "http://maven.apache.org/POM/4.0.0"


def project_pom() -> str:
    return """<project xmlns="{}">
  <modelVersion>4.0.0</modelVersion>
  <groupId>io.etcdhbase</groupId>
  <artifactId>etcd-hbase-parent</artifactId>
  <version>0.1.0-SNAPSHOT</version>
  <modules><module>spi</module><module>hbase</module></modules>
  <properties><maven.compiler.release>21</maven.compiler.release></properties>
</project>""".format(MAVEN_NS)


def module_pom(artifact: str, dependencies: str = "") -> str:
    return """<project xmlns="{}">
  <modelVersion>4.0.0</modelVersion>
  <parent>
    <groupId>io.etcdhbase</groupId>
    <artifactId>etcd-hbase-parent</artifactId>
    <version>0.1.0-SNAPSHOT</version>
  </parent>
  <artifactId>{}</artifactId>
  {}
</project>""".format(MAVEN_NS, artifact, dependencies)


class ApiBoundaryTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        (self.root / "pom.xml").write_text(project_pom(), encoding="utf-8")

        junit_dependency = """<dependencies>
  <dependency>
    <groupId>org.junit.jupiter</groupId>
    <artifactId>junit-jupiter</artifactId>
    <scope>test</scope>
  </dependency>
</dependencies>"""
        version_token = "$" + "{project.version}"
        hbase_dependencies = """<dependencies>
  <dependency>
    <groupId>io.etcdhbase</groupId>
    <artifactId>core</artifactId>
    <version>{}</version>
  </dependency>
  <dependency>
    <groupId>io.etcdhbase</groupId>
    <artifactId>spi</artifactId>
    <version>{}</version>
  </dependency>
</dependencies>""".format(version_token, version_token)

        self.spi_pom = module_pom("spi", junit_dependency)
        self.hbase_pom = module_pom("hbase", hbase_dependencies)
        for module, contents in (("spi", self.spi_pom), ("hbase", self.hbase_pom)):
            module_root = self.root / module
            module_root.mkdir()
            (module_root / "pom.xml").write_text(contents, encoding="utf-8")

        spi_source = self.root / "spi/src/main/java/io/etcdhbase/spi"
        hbase_source = self.root / "hbase/src/main/java/io/etcdhbase/hbase/api"
        spi_source.mkdir(parents=True)
        hbase_source.mkdir(parents=True)
        (spi_source / "Api.java").write_text(
            "package io.etcdhbase.spi; public interface Api { void ping(); }",
            encoding="utf-8",
        )
        (hbase_source / "HBaseApi.java").write_text(
            "package io.etcdhbase.hbase.api; "
            "import io.etcdhbase.spi.Api; "
            "import org.apache.hadoop.conf.Configuration; "
            "public interface HBaseApi extends Api { Configuration config(); }",
            encoding="utf-8",
        )

        self.java_home = self.root / "jdk"
        (self.java_home / "bin").mkdir(parents=True)
        (self.java_home / "release").write_text(
            'IMPLEMENTOR="Eclipse Adoptium"\nJAVA_VERSION="21.0.2"\n',
            encoding="utf-8",
        )
        for tool in ("javap", "jdeps"):
            (self.java_home / "bin" / tool).write_text("", encoding="utf-8")

        self.spi_jar = self.root / "spi.jar"
        self.hbase_jar = self.root / "hbase.jar"
        self.write_jar("spi", self.spi_pom, ["io/etcdhbase/spi/Api.class"])
        self.write_jar(
            "hbase",
            self.hbase_pom,
            ["io/etcdhbase/hbase/api/HBaseApi.class"],
        )
        self.binary_references = {}
        self.jdeps_output = "java.base"
        self.missing_dependencies = ""

    def write_jar(self, module: str, pom: str, classes: list[str]):
        jar_path = self.spi_jar if module == "spi" else self.hbase_jar
        prefix = "META-INF/maven/io.etcdhbase/{}/".format(module)
        classes_root = self.root / module / "target/classes"
        with zipfile.ZipFile(jar_path, "w") as jar:
            jar.writestr(prefix + "pom.xml", pom)
            jar.writestr(
                prefix + "pom.properties",
                "groupId=io.etcdhbase\nartifactId={}\nversion=0.1.0-SNAPSHOT\n".format(
                    module
                ),
            )
            for class_entry in classes:
                class_bytes = b"fixture class bytes"
                jar.writestr(class_entry, class_bytes)
                compiled_class = classes_root / class_entry
                compiled_class.parent.mkdir(parents=True, exist_ok=True)
                compiled_class.write_bytes(class_bytes)

    def fake_tool(self, arguments, capture_output, text, check):
        executable = arguments[0]
        if executable.endswith("/javap"):
            class_name = arguments[-1]
            if "-verbose" in arguments:
                references = self.binary_references.get(
                    class_name,
                    ["java/lang/Object", class_name.replace(".", "/")],
                )
                constant_pool = "\n".join(
                    "#{} = Class #{} // {}".format(index, index + 1, reference)
                    for index, reference in enumerate(references, start=1)
                )
                return subprocess.CompletedProcess(
                    arguments, 0, stdout=constant_pool, stderr=""
                )
            output = (
                "public interface {} {{\n"
                "  public abstract void ping();\n"
                "    descriptor: ()V\n"
                "}}\n"
            ).format(class_name)
            return subprocess.CompletedProcess(arguments, 0, stdout=output, stderr="")
        output = (
            self.missing_dependencies
            if "--missing-deps" in arguments
            else self.jdeps_output
        )
        return subprocess.CompletedProcess(arguments, 0, stdout=output, stderr="")

    def verify_fixture(self):
        with patch.object(boundary.subprocess, "run", side_effect=self.fake_tool):
            return boundary.verify(
                self.root, self.spi_jar, self.hbase_jar, self.java_home
            )

    def test_current_source_and_jars_form_a_reproducible_baseline(self):
        result = self.verify_fixture()
        self.assertEqual("verified", result["current_source_binary_baseline"])
        self.assertEqual(
            {
                "jdk_version": "21.0.2",
                "jdk_implementor": "Eclipse Adoptium",
                "compiler_release": "21",
            },
            result["toolchain"],
        )
        self.assertEqual(
            "not-applicable",
            result["previous_formal_release_comparison"]["status"],
        )
        self.assertEqual([], result["artifacts"]["spi"]["non_test_pom_dependencies"])
        self.assertEqual(
            ["io.etcdhbase.spi.Api"],
            result["artifacts"]["spi"]["source_public_types"],
        )
        self.assertEqual(
            ["io.etcdhbase.spi.Api"],
            result["artifacts"]["spi"]["binary_public_types"],
        )
        self.assertEqual(
            "pass",
            result["artifacts"]["spi"]["packaged_api_class_bytes_match_maven_output"],
        )
        self.assertEqual(["java.base"], result["artifacts"]["spi"]["compiled_jdk_modules"])
        self.assertEqual(
            {"core", "spi"},
            {
                item["artifactId"]
                for item in result["artifacts"]["hbase"]["non_test_pom_dependencies"]
            },
        )

    def test_spi_production_dependency_is_rejected(self):
        compile_dependency = """<dependencies>
  <dependency><groupId>example.vendor</groupId><artifactId>api</artifactId></dependency>
</dependencies>"""
        self.spi_pom = module_pom("spi", compile_dependency)
        (self.root / "spi/pom.xml").write_text(self.spi_pom, encoding="utf-8")
        self.write_jar("spi", self.spi_pom, ["io/etcdhbase/spi/Api.class"])
        with self.assertRaisesRegex(boundary.BoundaryError, "SPI POM"):
            self.verify_fixture()

    def test_spi_source_outside_public_namespace_is_rejected(self):
        source = self.root / "spi/src/main/java/io/etcdhbase/internal/Leak.java"
        source.parent.mkdir(parents=True)
        source.write_text(
            "package io.etcdhbase.internal; public class Leak {}",
            encoding="utf-8",
        )
        with self.assertRaisesRegex(boundary.BoundaryError, "outside the public SPI package"):
            self.verify_fixture()

    def test_hbase_api_internal_source_reference_is_rejected(self):
        source = (
            self.root / "hbase/src/main/java/io/etcdhbase/hbase/api/HBaseApi.java"
        )
        source.write_text(
            "package io.etcdhbase.hbase.api; "
            "public interface HBaseApi { "
            "io.etcdhbase.core.storage.RecordStore store(); }",
            encoding="utf-8",
        )
        with self.assertRaisesRegex(boundary.BoundaryError, "outside its public boundary"):
            self.verify_fixture()

    def test_hbase_api_rejects_non_boundary_hadoop_types(self):
        source = (
            self.root / "hbase/src/main/java/io/etcdhbase/hbase/api/HBaseApi.java"
        )
        for reference in (
            "org.apache.hadoop.fs.FileSystem",
            "org.apache.hadoop.hbase.regionserver.Region",
        ):
            with self.subTest(reference=reference):
                source.write_text(
                    "package io.etcdhbase.hbase.api; "
                    "import {}; "
                    "public interface HBaseApi {{ {} value(); }}".format(
                        reference, reference.rsplit(".", 1)[-1]
                    ),
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(
                    boundary.BoundaryError, "outside its public boundary"
                ):
                    self.verify_fixture()

    def test_hbase_api_rejects_unapproved_javax_namespace_type(self):
        source = (
            self.root / "hbase/src/main/java/io/etcdhbase/hbase/api/HBaseApi.java"
        )
        source.write_text(
            "package io.etcdhbase.hbase.api; "
            "import javax.servlet.http.HttpServletRequest; "
            "public interface HBaseApi { HttpServletRequest request(); }",
            encoding="utf-8",
        )
        with self.assertRaisesRegex(
            boundary.BoundaryError, "outside its public boundary"
        ):
            self.verify_fixture()

    def test_java_string_literal_is_not_treated_as_a_type_reference(self):
        source = (
            self.root / "hbase/src/main/java/io/etcdhbase/hbase/api/HBaseApi.java"
        )
        source.write_text(
            "package io.etcdhbase.hbase.api; "
            "public interface HBaseApi { "
            'String example = "io.etcdhbase.core.storage.RecordStore"; }',
            encoding="utf-8",
        )
        self.verify_fixture()

    def test_hbase_api_internal_bytecode_reference_is_rejected(self):
        self.binary_references[
            "io.etcdhbase.hbase.api.HBaseApi"
        ] = [
            "io/etcdhbase/hbase/api/HBaseApi",
            "io/etcdhbase/core/storage/RecordStore",
        ]
        with self.assertRaisesRegex(boundary.BoundaryError, "bytecode references"):
            self.verify_fixture()

    def test_hbase_profile_cannot_depend_on_internal_implementation_module(self):
        self.hbase_pom = self.hbase_pom.replace(
            "</project>",
            """<profiles>
  <profile>
    <id>extension-only</id>
    <dependencies>
      <dependency>
        <groupId>io.etcdhbase</groupId>
        <artifactId>server</artifactId>
        <version>0.1.0-SNAPSHOT</version>
      </dependency>
    </dependencies>
  </profile>
</profiles></project>""",
        )
        (self.root / "hbase/pom.xml").write_text(self.hbase_pom, encoding="utf-8")
        self.write_jar(
            "hbase",
            self.hbase_pom,
            ["io/etcdhbase/hbase/api/HBaseApi.class"],
        )
        with self.assertRaisesRegex(
            boundary.BoundaryError, "internal implementation module"
        ):
            self.verify_fixture()

    def test_unknown_spi_dependency_module_is_rejected(self):
        self.jdeps_output = "java.base,unnamed"
        with self.assertRaisesRegex(boundary.BoundaryError, "non-JDK module"):
            self.verify_fixture()

    def test_unresolved_spi_dependency_is_rejected(self):
        self.missing_dependencies = (
            "Api -> javax.example.Unavailable not found"
        )
        with self.assertRaisesRegex(boundary.BoundaryError, "missing dependencies"):
            self.verify_fixture()

    def test_non_java_21_toolchain_is_rejected(self):
        (self.java_home / "release").write_text(
            'IMPLEMENTOR="Example JDK"\nJAVA_VERSION="17.0.10"\n',
            encoding="utf-8",
        )
        with self.assertRaisesRegex(boundary.BoundaryError, "major version must be 21"):
            self.verify_fixture()

    def test_javap_quoted_array_references_are_normalized(self):
        self.assertTrue(boundary.binary_reference_allowed("spi", '"[C"'))
        self.assertTrue(
            boundary.binary_reference_allowed(
                "spi",
                '"[Lio/etcdhbase/spi/identity/BackendIdentityException$Reason;"',
            )
        )

    def test_public_source_type_missing_from_jar_is_rejected(self):
        self.write_jar("spi", self.spi_pom, [])
        with self.assertRaisesRegex(boundary.BoundaryError, "packaged public classes"):
            self.verify_fixture()

    def test_public_binary_type_in_wrong_package_is_rejected(self):
        self.write_jar(
            "spi",
            self.spi_pom,
            ["io/etcdhbase/spi/internal/Api.class"],
        )
        with self.assertRaisesRegex(boundary.BoundaryError, "inventory differs"):
            self.verify_fixture()

    def test_nested_public_source_type_matches_its_binary_name(self):
        source = self.root / "spi/src/main/java/io/etcdhbase/spi/Outer.java"
        source.write_text(
            "package io.etcdhbase.spi; "
            "public class Outer { public enum Reason { FIRST } }",
            encoding="utf-8",
        )
        self.write_jar(
            "spi",
            self.spi_pom,
            [
                "io/etcdhbase/spi/Api.class",
                "io/etcdhbase/spi/Outer.class",
                "io/etcdhbase/spi/Outer$Reason.class",
            ],
        )
        result = self.verify_fixture()
        self.assertIn(
            "io.etcdhbase.spi.Outer$Reason",
            result["artifacts"]["spi"]["source_public_types"],
        )

    def test_interface_member_enum_is_implicitly_public(self):
        source = self.root / "spi/src/main/java/io/etcdhbase/spi/Api.java"
        source.write_text(
            "package io.etcdhbase.spi; "
            "public interface Api { enum Mode { DEFAULT } }",
            encoding="utf-8",
        )
        self.write_jar(
            "spi",
            self.spi_pom,
            ["io/etcdhbase/spi/Api.class", "io/etcdhbase/spi/Api$Mode.class"],
        )
        result = self.verify_fixture()
        self.assertEqual(
            ["io.etcdhbase.spi.Api", "io.etcdhbase.spi.Api$Mode"],
            result["artifacts"]["spi"]["source_public_types"],
        )

    def test_local_class_in_interface_method_is_not_public_api(self):
        source = self.root / "spi/src/main/java/io/etcdhbase/spi/Api.java"
        source.write_text(
            "package io.etcdhbase.spi; "
            "public interface Api { default void run() { class Local {} } }",
            encoding="utf-8",
        )
        result = self.verify_fixture()
        self.assertEqual(
            ["io.etcdhbase.spi.Api"],
            result["artifacts"]["spi"]["source_public_types"],
        )

    def test_packaged_class_bytes_must_match_current_maven_output(self):
        compiled_class = (
            self.root / "spi/target/classes/io/etcdhbase/spi/Api.class"
        )
        compiled_class.write_bytes(b"different class bytes")
        with self.assertRaisesRegex(boundary.BoundaryError, "differ from Maven output"):
            self.verify_fixture()


class VersionMatrixTest(unittest.TestCase):
    def test_matrix_has_all_required_dimensions_and_statuses(self):
        document = (
            Path(__file__).resolve().parents[2] / "docs/spi/j58-api-boundary.md"
        ).read_text(encoding="utf-8")
        lines = document.splitlines()
        start = next(
            index
            for index, line in enumerate(lines)
            if line.startswith("| 维度 | 当前基线 |")
        )
        table = []
        for line in lines[start:]:
            if not line.startswith("|"):
                break
            cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
            self.assertEqual(4, len(cells), line)
            table.append(cells)

        dimensions = {row[0] for row in table[2:]}
        self.assertEqual(
            {
                "App",
                "SPI",
                "Provider",
                "HBase client",
                "Hadoop",
                "JDK",
                "HBase 持久 schema",
                "外部备份清单格式",
                "Salt/profile",
            },
            dimensions,
        )
        for row in table[2:]:
            self.assertRegex(
                row[3], r"<code>(?:pending|verified|not-applicable)</code>", row[0]
            )


if __name__ == "__main__":
    unittest.main()
