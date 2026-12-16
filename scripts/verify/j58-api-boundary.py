#!/usr/bin/env python3
"""Verify J58.1 source and packaged boundaries for the JDK SPI and HBase API."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import zipfile
import xml.etree.ElementTree as ET
from dataclasses import dataclass


ROOT = Path(__file__).resolve().parents[2]
MAVEN_NS = {"m": "http://maven.apache.org/POM/4.0.0"}
PROJECT_GROUP = "io.etcdhbase"
API_MODULES = {
    "spi": {
        "package": "io.etcdhbase.spi",
        "allowed_imports": ("java.", "javax.", "io.etcdhbase.spi."),
    },
    "hbase": {
        "package": "io.etcdhbase.hbase.api",
        "allowed_imports": (
            "java.",
            "io.etcdhbase.spi.",
            "org.apache.hadoop.hbase.client.",
            "org.apache.hadoop.hbase.security.",
            "org.apache.hadoop.conf.Configuration",
        ),
    },
}
IMPORT_RE = re.compile(
    r"\bimport\s+(?:static\s+)?([A-Za-z_$][A-Za-z0-9_.$*]*)\s*;"
)
PACKAGE_RE = re.compile(r"^\s*package\s+([A-Za-z_$][A-Za-z0-9_.$]*)\s*;", re.MULTILINE)
QUALIFIED_REFERENCE_RE = re.compile(
    r"\b(?:java|javax|org|com|io)(?:\.[A-Za-z_$][A-Za-z0-9_$]*){2,}"
)
TYPE_DECLARATION_RE = re.compile(
    r"(?<![A-Za-z0-9_$@])(?:(public|protected|private)\s+)?"
    r"(?:(?:abstract|final|static|sealed|non-sealed|strictfp)\s+)*"
    r"(@interface|class|interface|enum|record)\s+([A-Za-z_$][A-Za-z0-9_$]*)"
)
PUBLIC_BINARY_RE = re.compile(
    r"(?m)^\s*public\s+(?:(?:abstract|final|static|sealed|non-sealed|strictfp)\s+)*"
    r"(?:class|interface|enum|record)\s+"
)
CLASS_REFERENCE_RE = re.compile(
    r"(?m)^\s*#\d+\s+=\s+Class\s+#\d+\s+//\s+([^\s]+)"
)


class BoundaryError(ValueError):
    """A public boundary or artifact invariant failed."""


@dataclass(frozen=True)
class SourceTypeDeclaration:
    start: int
    opening: int
    closing: int
    kind: str
    name: str
    public: bool


def parse_pom(path: Path, description: str) -> ET.Element:
    try:
        return ET.parse(path).getroot()
    except (OSError, ET.ParseError):
        raise BoundaryError("cannot read {} POM".format(description)) from None


def parse_pom_bytes(contents: bytes, description: str) -> ET.Element:
    try:
        return ET.fromstring(contents)
    except ET.ParseError:
        raise BoundaryError("cannot parse embedded {} POM".format(description)) from None


def jdk_metadata(java_home: Path) -> dict[str, str]:
    release_file = java_home / "release"
    try:
        lines = release_file.read_text(encoding="utf-8").splitlines()
    except OSError:
        raise BoundaryError("Java release metadata is missing") from None
    values = {}
    for line in lines:
        key, separator, value = line.partition("=")
        if separator:
            values[key] = value.strip().strip('"')
    version = values.get("JAVA_VERSION", "")
    if not re.match(r"^21(?:\.|$)", version):
        raise BoundaryError("Java major version must be 21")
    implementor = values.get("IMPLEMENTOR", "")
    if not implementor:
        raise BoundaryError("Java implementor metadata is missing")
    return {"version": version, "implementor": implementor}


def element_text(owner: ET.Element, name: str) -> str:
    value = owner.findtext("m:" + name, "", MAVEN_NS)
    return value.strip() if value else ""


def coordinates(model: ET.Element) -> dict[str, str]:
    parent = model.find("m:parent", MAVEN_NS)
    parent = parent if parent is not None else ET.Element("parent")
    return {
        "groupId": element_text(model, "groupId") or element_text(parent, "groupId"),
        "artifactId": element_text(model, "artifactId"),
        "version": element_text(model, "version") or element_text(parent, "version"),
    }


def dependency_nodes(model: ET.Element, include_profiles: bool) -> list[tuple[str, ET.Element]]:
    nodes = [("default", item) for item in model.findall("m:dependencies/m:dependency", MAVEN_NS)]
    if include_profiles:
        for profile in model.findall("m:profiles/m:profile", MAVEN_NS):
            profile_id = element_text(profile, "id") or "unnamed"
            nodes.extend(
                (profile_id, item)
                for item in profile.findall("m:dependencies/m:dependency", MAVEN_NS)
            )
    return nodes


def dependency_fingerprint(model: ET.Element) -> list[tuple[str, ...]]:
    records = []
    for profile_id, dependency in dependency_nodes(model, True):
        records.append(
            (
                profile_id,
                element_text(dependency, "groupId"),
                element_text(dependency, "artifactId"),
                element_text(dependency, "version"),
                element_text(dependency, "scope") or "compile",
                element_text(dependency, "type") or "jar",
                element_text(dependency, "classifier"),
                element_text(dependency, "optional"),
            )
        )
    return sorted(records)


def property_values(model: ET.Element) -> dict[str, str]:
    properties = model.find("m:properties", MAVEN_NS)
    if properties is None:
        return {}
    return {
        child.tag.rsplit("}", 1)[-1]: (child.text or "").strip()
        for child in list(properties)
    }


def resolve_value(value: str, model: ET.Element, properties: dict[str, str]) -> str:
    project = coordinates(model)
    parent = model.find("m:parent", MAVEN_NS)
    parent_group = element_text(parent, "groupId") if parent is not None else ""
    replacements = dict(properties)
    replacements.update(
        {
            "project.groupId": project["groupId"],
            "pom.groupId": project["groupId"],
            "project.artifactId": project["artifactId"],
            "pom.artifactId": project["artifactId"],
            "project.version": project["version"],
            "pom.version": project["version"],
            "project.parent.groupId": parent_group,
            "pom.parent.groupId": parent_group,
        }
    )
    resolved = value
    for _ in range(len(replacements) + 1):
        previous = resolved
        for key, replacement in replacements.items():
            token = "$" + "{" + key + "}"
            resolved = resolved.replace(token, replacement)
        if resolved == previous:
            break
    if "$" in resolved and "{" in resolved and "}" in resolved:
        raise BoundaryError("POM contains an unresolved coordinate or version")
    return resolved


def managed_versions(root_model: ET.Element) -> dict[tuple[str, str], str]:
    versions = {}
    nodes = root_model.findall(
        "m:dependencyManagement/m:dependencies/m:dependency", MAVEN_NS
    )
    properties = property_values(root_model)
    for dependency in nodes:
        group_id = resolve_value(element_text(dependency, "groupId"), root_model, properties)
        artifact_id = resolve_value(element_text(dependency, "artifactId"), root_model, properties)
        version = element_text(dependency, "version")
        if version:
            versions[(group_id, artifact_id)] = resolve_value(version, root_model, properties)
    return versions


def reported_dependencies(
    model: ET.Element,
    root_model: ET.Element,
    include_profiles: bool = False,
) -> list[dict[str, str]]:
    properties = property_values(root_model)
    module_properties = property_values(model)
    properties.update(module_properties)
    management = managed_versions(root_model)
    records = []
    for profile_id, dependency in dependency_nodes(model, include_profiles):
        group_id = resolve_value(element_text(dependency, "groupId"), model, properties)
        artifact_id = resolve_value(element_text(dependency, "artifactId"), model, properties)
        raw_version = element_text(dependency, "version")
        version = (
            resolve_value(raw_version, model, properties)
            if raw_version
            else management.get((group_id, artifact_id), "managed by parent")
        )
        records.append(
            {
                "profile": profile_id,
                "groupId": group_id,
                "artifactId": artifact_id,
                "version": version,
                "scope": element_text(dependency, "scope") or "compile",
            }
        )
    return sorted(records, key=lambda item: (item["profile"], item["groupId"], item["artifactId"]))


def reference_is_allowed(reference: str, allowed_references: tuple[str, ...]) -> bool:
    for allowed in allowed_references:
        if allowed.endswith("."):
            if reference.startswith(allowed):
                return True
        elif (
            reference == allowed
            or reference.startswith(allowed + ".")
            or reference.startswith(allowed + "$")
        ):
            return True
    return False


def source_without_comments_and_literals(contents: str) -> str:
    characters = list(contents)
    index = 0

    def blank(start: int, end: int) -> None:
        for position in range(start, end):
            if characters[position] not in "\r\n":
                characters[position] = " "

    while index < len(contents):
        start = index
        if contents.startswith('"""', index):
            index += 3
            while index < len(contents):
                if contents[index] == "\\":
                    index += 2
                elif contents.startswith('"""', index):
                    index += 3
                    break
                else:
                    index += 1
            blank(start, min(index, len(contents)))
            continue

        character = contents[index]
        if character in {'"', "'"}:
            index += 1
            while index < len(contents):
                if contents[index] == "\\":
                    index += 2
                elif contents[index] == character:
                    index += 1
                    break
                else:
                    index += 1
            blank(start, min(index, len(contents)))
        elif contents.startswith("//", index):
            index += 2
            while index < len(contents) and contents[index] not in "\r\n":
                index += 1
            blank(start, index)
        elif contents.startswith("/*", index):
            terminator = contents.find("*/", index + 2)
            index = len(contents) if terminator < 0 else terminator + 2
            blank(start, index)
        else:
            index += 1

    return "".join(characters)


def type_body_opening(code: str, start: int) -> int | None:
    parenthesis_depth = 0
    bracket_depth = 0
    for index in range(start, len(code)):
        character = code[index]
        if character == "(":
            parenthesis_depth += 1
        elif character == ")" and parenthesis_depth:
            parenthesis_depth -= 1
        elif character == "[":
            bracket_depth += 1
        elif character == "]" and bracket_depth:
            bracket_depth -= 1
        elif character == "{" and not parenthesis_depth and not bracket_depth:
            return index
        elif character == ";" and not parenthesis_depth and not bracket_depth:
            return None
    return None


def matching_closing_brace(code: str, opening: int) -> int | None:
    depth = 0
    for index in range(opening, len(code)):
        if code[index] == "{":
            depth += 1
        elif code[index] == "}":
            depth -= 1
            if depth == 0:
                return index
    return None


def public_java_source_files(module_root: Path, package: str) -> list[Path]:
    module_source_root = module_root / "src" / "main" / "java"
    source_root = (
        module_source_root
        if package == "io.etcdhbase.spi"
        else module_source_root / Path(package.replace(".", "/"))
    )
    source_files = sorted(
        source_file
        for source_file in source_root.rglob("*.java")
        if source_file.name != "module-info.java"
    )
    if not source_files:
        raise BoundaryError("public source package {} is missing".format(package))
    return source_files


def validate_source_package(code: str, package: str) -> str:
    package_match = PACKAGE_RE.search(code)
    source_package = package_match.group(1) if package_match else ""
    if package == "io.etcdhbase.spi":
        if source_package != package and not source_package.startswith(package + "."):
            raise BoundaryError("SPI source is outside the public SPI package")
    elif source_package != package:
        raise BoundaryError("HBase API source is outside the dedicated API package")
    return source_package


def validate_source_references(
    code: str, package: str, allowed_imports: tuple[str, ...]
) -> None:
    for imported in IMPORT_RE.findall(code):
        if not reference_is_allowed(imported, allowed_imports):
            raise BoundaryError(
                "{} source imports a type outside its public boundary".format(package)
            )

    reference_prefixes = list(allowed_imports)
    if package != "io.etcdhbase.spi":
        reference_prefixes.append(package + ".")
    for reference in QUALIFIED_REFERENCE_RE.findall(code):
        if reference == package or any(
            reference_is_allowed(reference, (prefix,))
            for prefix in reference_prefixes
        ):
            continue
        raise BoundaryError(
            "{} source references a type outside its public boundary".format(package)
        )


def source_type_declarations(
    code: str, source_file: Path
) -> list[SourceTypeDeclaration]:
    declarations = []
    for match in TYPE_DECLARATION_RE.finditer(code):
        opening = type_body_opening(code, match.end())
        closing = matching_closing_brace(code, opening) if opening is not None else None
        if closing is None:
            raise BoundaryError(
                "cannot resolve a declared type body in {}".format(source_file.name)
            )
        declarations.append(
            SourceTypeDeclaration(
                start=match.start(),
                opening=opening,
                closing=closing,
                kind=match.group(2),
                name=match.group(3),
                public=match.group(1) == "public",
            )
        )
    return declarations


def is_direct_member_type(
    code: str, parent: SourceTypeDeclaration, declaration: SourceTypeDeclaration
) -> bool:
    body_prefix = code[parent.opening + 1 : declaration.start]
    return body_prefix.count("{") == body_prefix.count("}")


def public_types_in_source(
    code: str, declarations: list[SourceTypeDeclaration], source_package: str
) -> set[str]:
    binary_names: dict[int, str] = {}
    public_types = set()
    for declaration in declarations:
        parents = [
            candidate
            for candidate in declarations
            if candidate.opening < declaration.start < candidate.closing
        ]
        parent = max(parents, key=lambda item: item.opening) if parents else None
        binary_name = (
            binary_names[parent.start] + "$" + declaration.name
            if parent
            else source_package + "." + declaration.name
        )
        binary_names[declaration.start] = binary_name
        implicitly_public = (
            parent is not None
            and parent.kind in {"interface", "@interface"}
            and is_direct_member_type(code, parent, declaration)
        )
        if declaration.public or implicitly_public:
            public_types.add(binary_name)
    return public_types


def source_public_types(
    module_root: Path, package: str, allowed_imports: tuple[str, ...]
) -> tuple[list[Path], set[str]]:
    source_files = public_java_source_files(module_root, package)

    declared_types: set[str] = set()
    for source_file in source_files:
        try:
            contents = source_file.read_text(encoding="utf-8")
        except OSError:
            raise BoundaryError("cannot read public source in {}".format(package)) from None
        code = source_without_comments_and_literals(contents)
        source_package = validate_source_package(code, package)
        validate_source_references(code, package, allowed_imports)
        declarations = source_type_declarations(code, source_file)
        declared_types.update(public_types_in_source(code, declarations, source_package))
    if not declared_types:
        raise BoundaryError("public source package {} declares no public types".format(package))
    return source_files, declared_types


def class_names_in_jar(jar: zipfile.ZipFile, package: str) -> list[tuple[str, str]]:
    prefix = package.replace(".", "/") + "/"
    entries = []
    for name in sorted(jar.namelist()):
        if not name.startswith(prefix) or not name.endswith(".class"):
            continue
        if name.endswith("/package-info.class") or name.endswith("/module-info.class"):
            continue
        entries.append((name, name[:-6].replace("/", ".")))
    if not entries:
        raise BoundaryError("packaged public classes for {} are missing".format(package))
    return entries


def class_names_in_classes(classes_root: Path, package: str) -> list[str]:
    package_root = classes_root / Path(package.replace(".", "/"))
    if not package_root.is_dir():
        raise BoundaryError("compiled classes for {} are missing".format(package))
    entries = []
    for class_file in sorted(package_root.rglob("*.class")):
        name = class_file.relative_to(classes_root).as_posix()
        if name.endswith("/package-info.class") or name.endswith("/module-info.class"):
            continue
        entries.append(name)
    if not entries:
        raise BoundaryError("compiled classes for {} are missing".format(package))
    return entries


def all_class_names_in_classes(classes_root: Path) -> list[str]:
    if not classes_root.is_dir():
        raise BoundaryError("compiled Maven classes are missing")
    return sorted(
        class_file.relative_to(classes_root).as_posix()
        for class_file in classes_root.rglob("*.class")
    )


def read_properties(contents: bytes) -> dict[str, str]:
    values = {}
    for raw_line in contents.decode("utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or line.startswith("!"):
            continue
        if "=" in line:
            key, value = line.split("=", 1)
            values[key.strip()] = value.strip()
    return values


def run_jdk_tool(executable: Path, arguments: list[str], description: str) -> str:
    try:
        result = subprocess.run(
            [str(executable)] + arguments,
            capture_output=True,
            text=True,
            check=False,
        )
    except OSError:
        raise BoundaryError("Java 21 toolchain {} could not be started".format(description)) from None
    if result.returncode != 0:
        raise BoundaryError("Java 21 toolchain {} failed".format(description))
    return result.stdout


def class_is_public(signature_output: str) -> bool:
    return bool(PUBLIC_BINARY_RE.search(signature_output))


def binary_reference_allowed(module: str, reference: str) -> bool:
    reference = reference.strip()
    if len(reference) >= 2 and reference.startswith('"') and reference.endswith('"'):
        reference = reference[1:-1]
    normalized = reference.replace("/", ".").lstrip("[")
    if normalized.startswith("L") and normalized.endswith(";"):
        normalized = normalized[1:-1]
    if re.fullmatch(r"[BCDFIJSZV]", normalized):
        return True
    prefixes = list(API_MODULES[module]["allowed_imports"])
    if module == "hbase":
        prefixes.append(API_MODULES[module]["package"] + ".")
    return reference_is_allowed(normalized, tuple(prefixes))


def compiler_release(root_model: ET.Element) -> str:
    properties = property_values(root_model)
    release = resolve_value(
        properties.get("maven.compiler.release", ""), root_model, properties
    )
    if release != "21":
        raise BoundaryError("project compiler release differs from the JDK 21 contract")
    return release


def validate_embedded_maven_metadata(
    jar: zipfile.ZipFile,
    module: str,
    expected_coordinates: dict[str, str],
    source_dependencies: list[tuple[str, ...]],
) -> set[str]:
    entries = set(jar.namelist())
    coordinate_prefix = "META-INF/maven/{}/{}/".format(
        expected_coordinates["groupId"], expected_coordinates["artifactId"]
    )
    embedded_pom_name = coordinate_prefix + "pom.xml"
    properties_name = coordinate_prefix + "pom.properties"
    if embedded_pom_name not in entries or properties_name not in entries:
        raise BoundaryError("packaged {} JAR lacks embedded Maven metadata".format(module))

    embedded_pom = parse_pom_bytes(jar.read(embedded_pom_name), module)
    if coordinates(embedded_pom) != expected_coordinates:
        raise BoundaryError("packaged {} JAR coordinates differ from its source POM".format(module))
    if dependency_fingerprint(embedded_pom) != source_dependencies:
        raise BoundaryError("packaged {} JAR dependency metadata differs from its source POM".format(module))

    embedded_properties = read_properties(jar.read(properties_name))
    for key, value in expected_coordinates.items():
        if embedded_properties.get(key) != value:
            raise BoundaryError("packaged {} JAR coordinate metadata is inconsistent".format(module))
    return entries


def validate_class_inventory(
    module: str,
    package: str,
    jar: zipfile.ZipFile,
    entries: set[str],
    classes_root: Path,
) -> tuple[list[tuple[str, str]], list[str]]:
    class_entries = class_names_in_jar(jar, package)
    if module == "spi":
        packaged_classes = {name for name in entries if name.endswith(".class")}
        spi_prefix = package.replace(".", "/") + "/"
        unexpected_classes = sorted(
            name
            for name in packaged_classes
            if not name.startswith(spi_prefix) and name != "module-info.class"
        )
        if unexpected_classes:
            raise BoundaryError(
                "SPI JAR contains classes outside its public package: {}".format(
                    unexpected_classes
                )
            )
        compiled_classes = set(all_class_names_in_classes(classes_root))
        if compiled_classes != packaged_classes:
            raise BoundaryError("packaged SPI JAR class inventory differs from Maven output")
        return class_entries, sorted(packaged_classes)

    compiled_entries = set(class_names_in_classes(classes_root, package))
    packaged_entries = {name for name, _ in class_entries}
    if compiled_entries != packaged_entries:
        raise BoundaryError(
            "packaged {} JAR class inventory differs from Maven output".format(module)
        )
    return class_entries, sorted(packaged_entries)


def validate_packaged_class_bytes(
    jar: zipfile.ZipFile,
    module: str,
    classes_root: Path,
    class_entries: list[str],
) -> None:
    for class_entry in class_entries:
        try:
            compiled_bytes = (classes_root / Path(class_entry)).read_bytes()
            packaged_bytes = jar.read(class_entry)
        except OSError:
            raise BoundaryError(
                "cannot read packaged or compiled {} class bytes".format(module)
            ) from None
        if compiled_bytes != packaged_bytes:
            raise BoundaryError(
                "packaged {} class bytes differ from Maven output".format(module)
            )


def validate_public_signature_references(
    module: str, class_name: str, signature_output: str
) -> None:
    for reference in QUALIFIED_REFERENCE_RE.findall(signature_output):
        if not binary_reference_allowed(module, reference):
            raise BoundaryError(
                "public {} signature references a disallowed type: {}".format(
                    class_name, reference
                )
            )


def validate_bytecode_references(
    module: str, class_name: str, verbose_output: str
) -> None:
    for reference in CLASS_REFERENCE_RE.findall(verbose_output):
        if not binary_reference_allowed(module, reference):
            raise BoundaryError(
                "packaged {} bytecode references a disallowed type {} in {}".format(
                    module, reference, class_name
                )
            )


def inspect_public_binary_api(
    module: str,
    class_entries: list[tuple[str, str]],
    jar_argument: str,
    java_home: Path,
) -> tuple[set[str], dict[str, str]]:
    javap = java_home / "bin" / "javap"
    if not javap.is_file():
        raise BoundaryError("Java 21 toolchain javap is missing")

    binary_types = set()
    signatures = {}
    for _, class_name in class_entries:
        signature_output = run_jdk_tool(
            javap,
            ["-public", "-s", "-classpath", jar_argument, class_name],
            "javap",
        )
        verbose_output = run_jdk_tool(
            javap,
            ["-verbose", "-classpath", jar_argument, class_name],
            "javap",
        )
        if class_is_public(signature_output):
            binary_types.add(class_name)
            signatures[class_name] = "\n".join(
                line.rstrip() for line in signature_output.strip().splitlines()
            )
            validate_public_signature_references(module, class_name, signature_output)
        validate_bytecode_references(module, class_name, verbose_output)
    return binary_types, signatures


def validate_public_type_inventory(
    module: str, source_types: set[str], binary_types: set[str]
) -> None:
    if source_types == binary_types:
        return
    missing = sorted(source_types - binary_types)
    extra = sorted(binary_types - source_types)
    raise BoundaryError(
        "{} source/JAR public type inventory differs: missing={}, extra={}".format(
            module, missing, extra
        )
    )


def production_dependencies(
    module: str, source_pom: ET.Element, root_model: ET.Element
) -> list[dict[str, str]]:
    dependencies = [
        dependency
        for dependency in reported_dependencies(
            source_pom, root_model, include_profiles=True
        )
        if dependency["scope"] != "test"
    ]
    if module == "spi" and dependencies:
        raise BoundaryError("SPI POM declares a production dependency")
    if module == "hbase":
        project_dependencies = {
            dependency["artifactId"]
            for dependency in dependencies
            if dependency["groupId"] == PROJECT_GROUP
        }
        forbidden_projects = project_dependencies - {"core", "spi"}
        if forbidden_projects:
            raise BoundaryError("HBase module depends on an internal implementation module")
    return dependencies


def inspect_jdk_modules(
    module: str, release: str, jar_argument: str, java_home: Path
) -> list[str] | None:
    if module != "spi":
        return None
    jdeps = java_home / "bin" / "jdeps"
    if not jdeps.is_file():
        raise BoundaryError("Java 21 toolchain jdeps is missing")
    missing_dependencies = run_jdk_tool(
        jdeps,
        ["--multi-release", release, "--missing-deps", jar_argument],
        "jdeps",
    )
    if missing_dependencies.strip():
        raise BoundaryError(
            "compiled SPI JAR has missing dependencies: {}".format(
                "; ".join(line.strip() for line in missing_dependencies.splitlines())
            )
        )
    module_output = run_jdk_tool(
        jdeps,
        ["--multi-release", release, "--print-module-deps", jar_argument],
        "jdeps",
    )
    modules = sorted(
        {name.strip() for name in module_output.strip().split(",") if name.strip()}
    )
    if not modules or any(not re.fullmatch(r"java\.[a-z0-9_.]+", name) for name in modules):
        raise BoundaryError("compiled SPI JAR has a non-JDK module dependency")
    return modules


def packaged_artifact_class_entries(
    module: str,
    package: str,
    module_root: Path,
    jar_path: Path,
    expected_coordinates: dict[str, str],
    source_dependencies: list[tuple[str, ...]],
) -> list[tuple[str, str]]:
    classes_root = module_root / "target" / "classes"
    try:
        with zipfile.ZipFile(jar_path) as jar:
            corrupt_entry = jar.testzip()
            if corrupt_entry:
                raise BoundaryError("packaged {} JAR failed its CRC check".format(module))
            entries = validate_embedded_maven_metadata(
                jar, module, expected_coordinates, source_dependencies
            )
            class_entries, class_names = validate_class_inventory(
                module, package, jar, entries, classes_root
            )
            validate_packaged_class_bytes(jar, module, classes_root, class_names)
    except zipfile.BadZipFile:
        raise BoundaryError("cannot read packaged {} JAR".format(module)) from None
    return class_entries


def artifact_report(
    package: str,
    expected_coordinates: dict[str, str],
    source_files: list[Path],
    source_types: set[str],
    signatures: dict[str, str],
    class_entries: list[tuple[str, str]],
    dependencies: list[dict[str, str]],
) -> dict[str, object]:
    artifact = "{}:{}:{}".format(
        expected_coordinates["groupId"],
        expected_coordinates["artifactId"],
        expected_coordinates["version"],
    )
    return {
        "artifact": artifact,
        "api_package": package,
        "source_java_files": len(source_files),
        "source_public_types": sorted(source_types),
        "binary_public_types": sorted(signatures),
        "source_binary_inventory": "pass",
        "packaged_api_class_bytes_match_maven_output": "pass",
        "packaged_class_entries": len(class_entries),
        "non_test_pom_dependencies": dependencies,
        "public_signatures_javap_public_s": dict(sorted(signatures.items())),
    }


def inspect_artifact(
    root: Path,
    root_model: ET.Element,
    module: str,
    jar_path: Path,
    java_home: Path,
) -> dict[str, object]:
    spec = API_MODULES[module]
    package = spec["package"]
    module_root = root / module
    source_pom = parse_pom(module_root / "pom.xml", module)
    expected_coordinates = coordinates(source_pom)
    source_dependencies = dependency_fingerprint(source_pom)
    release = compiler_release(root_model)
    jar_argument = str(jar_path.resolve())
    class_entries = packaged_artifact_class_entries(
        module,
        package,
        module_root,
        jar_path,
        expected_coordinates,
        source_dependencies,
    )

    source_files, source_types = source_public_types(
        module_root, package, spec["allowed_imports"]
    )
    binary_types, signatures = inspect_public_binary_api(
        module, class_entries, jar_argument, java_home
    )
    validate_public_type_inventory(module, source_types, binary_types)
    dependencies = production_dependencies(module, source_pom, root_model)
    result = artifact_report(
        package,
        expected_coordinates,
        source_files,
        source_types,
        signatures,
        class_entries,
        dependencies,
    )
    modules = inspect_jdk_modules(module, release, jar_argument, java_home)
    if modules is not None:
        result["compiled_jdk_modules"] = modules
    return result


def verify(root: Path, spi_jar: Path, hbase_jar: Path, java_home: Path) -> dict[str, object]:
    root_model = parse_pom(root / "pom.xml", "root")
    root_coordinates = coordinates(root_model)
    toolchain = jdk_metadata(java_home)
    if root_coordinates["groupId"] != PROJECT_GROUP:
        raise BoundaryError("project group requires an explicit boundary review")
    modules = {
        (item.text or "").strip()
        for item in root_model.findall("m:modules/m:module", MAVEN_NS)
    }
    if not {"spi", "hbase"}.issubset(modules):
        raise BoundaryError("J08 public modules are missing from the Maven reactor")

    root_production_dependencies = [
        dependency
        for dependency in reported_dependencies(root_model, root_model, include_profiles=True)
        if dependency["scope"] != "test"
    ]
    if root_production_dependencies:
        raise BoundaryError("root POM injects a production dependency into child modules")

    spi_model = parse_pom(root / "spi" / "pom.xml", "SPI")
    spi_dependencies = [
        item
        for item in dependency_nodes(spi_model, True)
        if (element_text(item[1], "scope") or "compile") != "test"
    ]
    if spi_dependencies:
        raise BoundaryError("SPI POM declares a non-test dependency")

    results = {
        "spi": inspect_artifact(root, root_model, "spi", spi_jar, java_home),
        "hbase": inspect_artifact(root, root_model, "hbase", hbase_jar, java_home),
    }
    return {
        "schema_version": 1,
        "compiler_release": "21",
        "current_source_binary_baseline": "verified",
        "previous_formal_release_comparison": {
            "status": "not-applicable",
            "reason": "No previous formal public artifact was supplied; this run records the current JAR baseline.",
        },
        "toolchain": {
            "jdk_version": toolchain["version"],
            "jdk_implementor": toolchain["implementor"],
            "compiler_release": "21",
        },
        "artifacts": results,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--spi-jar", type=Path, required=True)
    parser.add_argument("--hbase-jar", type=Path, required=True)
    default_java_home = os.environ.get("ETCD_HBASE_JDK21_HOME")
    parser.add_argument(
        "--java-home",
        type=Path,
        default=Path(default_java_home) if default_java_home else None,
    )
    arguments = parser.parse_args()
    if arguments.java_home is None:
        print("Set ETCD_HBASE_JDK21_HOME or pass --java-home.", file=sys.stderr)
        return 2
    if not arguments.java_home.is_dir():
        print("Locked JDK home is unavailable.", file=sys.stderr)
        return 2
    try:
        result = verify(
            arguments.root,
            arguments.spi_jar,
            arguments.hbase_jar,
            arguments.java_home,
        )
    except BoundaryError as error:
        print("J58.1 API boundary verification failed: {}".format(error), file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
