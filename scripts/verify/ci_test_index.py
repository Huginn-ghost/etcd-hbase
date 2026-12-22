#!/usr/bin/env python3
"""Build commit-bound Java test dependencies and observed child JVM coverage."""

from __future__ import annotations

import argparse
from collections import defaultdict
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import urllib.request
import xml.etree.ElementTree as ET


SCHEMA = 1
MAX_INDEX_BYTES = 16 * 1024 * 1024
JAVA_TYPE = re.compile(r"(?:[A-Za-z_$][\w$]*\.)+[A-Za-z_$][\w$]*", re.ASCII)
JDEPS_EDGE = re.compile(r"^\s+(\S+)\s+->\s+(\S+)\s+\S")
COVERAGE_ENTRY = re.compile(r"^\s*[0-9a-f]+\s+[1-9]\d*\s+of\s+\d+\s+(\S+)$")
MAVEN_XML = {"m": "http://maven.apache.org/POM/4.0.0"}
JACOCO_VERSION = "0.8.14"
JACOCO_TOOLS = {
    "agent": ("runtime", "3fb76eea65f81bd9415202bab34b6571728841dff1ab8e6bbe81adc2e299face"),
    "cli": ("nodeps", "811c7f8c6b358c5d68a8973cfa867f6892be7a671b697a4b13c4b447e6daf75c"),
}


def git(root: Path, *args: str) -> str:
    return subprocess.check_output(["git", *args], cwd=root, text=True).strip()


def maven_modules(root: Path) -> set[str]:
    pom = ET.parse(root / "pom.xml")
    return {module.text for module in pom.findall("m:modules/m:module", MAVEN_XML) if module.text}


def class_name(path: Path) -> str:
    return ".".join(path.with_suffix("").parts).split("$", 1)[0]


def jdk_tool(name: str) -> str:
    java_home = os.environ.get("ETCD_HBASE_JDK21_HOME") or os.environ.get("JAVA_HOME")
    return str(Path(java_home) / "bin" / name) if java_home else name


def compiled_classes(root: Path, scope: str, output: str) -> tuple[dict[str, set[str]], list[Path]]:
    sources: dict[str, set[str]] = defaultdict(set)
    outputs = []
    for module in sorted(maven_modules(root)):
        source_root = root / module / f"src/{scope}/java"
        class_root = root / module / "target" / output
        if not class_root.is_dir():
            continue
        outputs.append(class_root)
        for source in source_root.rglob("*.java"):
            relative = source.relative_to(source_root)
            if (class_root / relative.with_suffix(".class")).is_file():
                sources[class_name(relative)].add(source.relative_to(root).as_posix())
    return sources, outputs


def test_edges(outputs: list[Path], project_classes: set[str]) -> dict[str, set[str]]:
    if not outputs:
        raise ValueError("no Maven test class output found")
    result = subprocess.check_output(
        [jdk_tool("jdeps"), "--ignore-missing-deps", "-verbose:class", "-filter:none",
         *map(str, outputs)], text=True,
    )
    reverse: dict[str, set[str]] = defaultdict(set)
    for line in result.splitlines():
        match = JDEPS_EDGE.match(line)
        if not match:
            continue
        caller, target = (name.split("$", 1)[0] for name in match.groups())
        if caller in project_classes and caller != target:
            reverse[target].add(caller)
    return reverse


def service_loader_edges(
    root: Path, modules: set[str], production: set[str], reverse: dict[str, set[str]],
) -> None:
    """Treat consumers of a registered service as potential consumers of its providers."""
    for module in sorted(modules):
        providers = root / module / "src/main/resources/META-INF/services"
        if not providers.is_dir() or not providers.resolve().is_relative_to(root.resolve()):
            continue
        for registration in sorted(providers.iterdir()):
            service = registration.name
            if registration.is_symlink() or not registration.is_file() or not JAVA_TYPE.fullmatch(service):
                continue
            for line in registration.read_text(encoding="utf-8").splitlines():
                provider = line.partition("#")[0].strip()
                if provider in production and provider != service:
                    reverse.setdefault(provider, set()).add(service)


def dependent_tests(start: str, reverse: dict[str, set[str]], suites: dict[str, set[str]]) -> set[str]:
    visited = {start}
    pending = [start]
    tests = set()
    while pending:
        target = pending.pop()
        for caller in reverse.get(target, set()) - visited:
            visited.add(caller)
            pending.append(caller)
            tests.update(suites.get(caller, ()))
    return tests


def build_dependencies(root: Path, output: Path) -> None:
    # Import here because the selector also reads this module.
    from ci_focused_tests import discover_test

    production, production_outputs = compiled_classes(root, "main", "classes")
    test_sources, outputs = compiled_classes(root, "test", "test-classes")
    modules = maven_modules(root)
    suites = {
        name: {path for path in paths if discover_test(root, path, modules)}
        for name, paths in test_sources.items()
    }
    reverse = test_edges(production_outputs + outputs, set(test_sources) | set(production))
    service_loader_edges(root, modules, set(production), reverse)
    tests_by_source = {}
    for sources in (production, test_sources):
        for name, paths in sources.items():
            tests = sorted(dependent_tests(name, reverse, suites))
            for path in paths:
                tests_by_source[path] = tests
    write_index(root, output, "dependencies", tests_by_source)


def write_index(root: Path, output: Path, kind: str, sources: dict[str, list[str]]) -> None:
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps({
        "schema": SCHEMA, "kind": kind, "checkout": git(root, "rev-parse", "HEAD"),
        "sources": sources,
    }, sort_keys=True) + "\n", encoding="utf-8")
    print(f"{kind}: {len(sources)} Java source files indexed at {output}")


def download_coverage_tools(directory: Path) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    for tool, (classifier, expected) in JACOCO_TOOLS.items():
        artifact = f"org.jacoco.{tool}"
        name = f"{artifact}-{JACOCO_VERSION}-{classifier}.jar"
        url = f"https://repo.maven.apache.org/maven2/org/jacoco/{artifact}/{JACOCO_VERSION}/{name}"
        with urllib.request.urlopen(url, timeout=45) as response:
            content = response.read(MAX_INDEX_BYTES + 1)
        if len(content) > MAX_INDEX_BYTES or hashlib.sha256(content).hexdigest() != expected:
            raise ValueError(f"unexpected JaCoCo {tool} archive")
        (directory / f"{tool}.jar").write_bytes(content)


def covered_classes(cli: Path, execution_files: list[Path]) -> set[str]:
    result = subprocess.check_output(
        [jdk_tool("java"), "-jar", str(cli), "execinfo", *map(str, execution_files)], text=True,
    )
    return {
        match[1].replace("/", ".").split("$", 1)[0]
        for line in result.splitlines() if (match := COVERAGE_ENTRY.match(line))
    }


def coverage_for_suite(
    directory: Path, cli: Path, tests: dict[str, set[str]], production: dict[str, set[str]],
    root: Path,
) -> tuple[str, set[str]] | None:
    if not JAVA_TYPE.fullmatch(directory.name) or len(tests.get(directory.name, ())) != 1:
        return None
    test_path = next(iter(tests[directory.name]))
    module = test_path.split("/", 1)[0]
    report = root / module / "target/failsafe-reports" / f"TEST-{directory.name}.xml"
    if not report.is_file():
        return None
    suite = ET.parse(report).getroot()
    if (suite.get("name") != directory.name or int(suite.get("tests", "0")) < 1
            or any(suite.get(counter) != "0" for counter in ("errors", "failures", "skipped"))):
        return None
    executions = sorted(path for path in directory.glob("*.exec") if path.stat().st_size)
    if not executions:
        return None
    return test_path, {path for name in covered_classes(cli, executions)
                       for path in production.get(name, ())}


def build_coverage(root: Path, directory: Path, cli: Path, output: Path) -> None:
    production, _ = compiled_classes(root, "main", "classes")
    tests, _ = compiled_classes(root, "test", "test-classes")
    sources: dict[str, set[str]] = defaultdict(set)
    for suite in sorted(directory.iterdir()):
        if not suite.is_dir():
            continue
        coverage = coverage_for_suite(suite, cli, tests, production, root)
        if coverage:
            test_path, classes = coverage
            for source in classes:
                sources[source].add(test_path)
    if not sources:
        raise ValueError("no successful tests produced child JVM coverage")
    write_index(root, output, "coverage", {source: sorted(paths) for source, paths in sources.items()})


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    subparsers.add_parser("dependencies").add_argument("output", type=Path)
    subparsers.add_parser("download-tools").add_argument("directory", type=Path)
    coverage = subparsers.add_parser("coverage")
    coverage.add_argument("directory", type=Path)
    coverage.add_argument("cli", type=Path)
    coverage.add_argument("output", type=Path)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[2]
    if args.command == "dependencies":
        build_dependencies(root, args.output)
    elif args.command == "download-tools":
        download_coverage_tools(args.directory)
    else:
        build_coverage(root, args.directory, args.cli, args.output)


if __name__ == "__main__":
    main()
