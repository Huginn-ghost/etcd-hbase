"""Discover focused Maven tests and require fresh evidence for every selected suite."""

from __future__ import annotations

from fnmatch import fnmatchcase
from pathlib import Path
import re
import subprocess
from typing import NamedTuple
import xml.etree.ElementTree as ET

from evidence import java_reports


JAVA_NAME = r"[A-Za-z_$][A-Za-z0-9_$]*"
TEST_PATH = re.compile(rf"(?P<module>[a-z][a-z0-9-]*)/src/test/java/"
                       rf"(?P<package>(?:{JAVA_NAME}/)+)(?P<classname>{JAVA_NAME})\.java")
QUALIFIED_NAME = re.compile(rf"(?:{JAVA_NAME}\.)+{JAVA_NAME}")
MAVEN_XML = {"m": "http://maven.apache.org/POM/4.0.0"}
JAVA_COMMENTS_AND_STRINGS = re.compile(
    r'"""[\s\S]*?"""|"(?:\\.|[^"\\])*"|//[^\n]*|/\*[\s\S]*?\*/'
)
RUNNER_PATTERNS = {
    "failsafe": ("IT*", "*IT", "*ITCase"),
    "surefire": ("Test*", "*Test", "*Tests", "*TestCase"),
}


class JavaTest(NamedTuple):
    module: str
    runner: str
    classname: str


class Component(NamedTuple):
    tag: str
    modules: frozenset[str]
    implementation: re.Pattern
    contracts: frozenset[str]


COMPONENTS = (
    Component(
        tag="owner-forwarding",
        modules=frozenset({"core", "server"}),
        implementation=re.compile(
            r"server/src/main/java/io/etcdhbase/server/"
            r"(?:commit/(?:OwnerForwarding\w*|OwnerPeerIdentity\w*|MutationForwardReceiver|MutationRelay)"
            r"|membership/OwnerIdentityAssertion)\.java"
        ),
        contracts=frozenset({
            "core/src/main/java/io/etcdhbase/core/commit/OwnerForwarding.java",
            "core/src/main/java/io/etcdhbase/core/commit/MutationForwardRequest.java",
            "grpc/src/main/proto/etcdhbase/internal/v1/owner.proto",
        }),
    ),
)
COMPONENT_TAGS = {tag for component in COMPONENTS for tag in (component.tag, component.tag + "-consumer")}


def maven_modules(root: Path) -> set[str]:
    pom = ET.parse(root / "pom.xml")
    return {module.text for module in pom.findall("m:modules/m:module", MAVEN_XML) if module.text}


def maven_includes(pom: Path) -> dict[str, list[str]]:
    includes = {runner: [] for runner in RUNNER_PATTERNS}
    for plugin in ET.parse(pom).findall(".//m:plugin", MAVEN_XML):
        artifact = plugin.findtext("m:artifactId", namespaces=MAVEN_XML)
        for runner in includes:
            if artifact != f"maven-{runner}-plugin":
                continue
            entries = plugin.findall(".//m:includes/m:include", MAVEN_XML)
            includes[runner].extend(entry.text for entry in entries if entry.text)
    return includes


def discover_test(root: Path, path: str, modules: set[str]) -> tuple[JavaTest, set[str]] | None:
    match = TEST_PATH.fullmatch(path)
    if not match or match["module"] not in modules:
        return None
    name = match["classname"]
    runners = [
        runner for runner, patterns in RUNNER_PATTERNS.items()
        if any(fnmatchcase(name, pattern) for pattern in patterns)
    ]
    file = root / path
    if len(runners) != 1 or file.is_symlink() or not file.is_file():
        return None
    source = JAVA_COMMENTS_AND_STRINGS.sub(mask_java_comment, file.read_text(encoding="utf-8"))
    # Report verification is authoritative. These source conventions keep helpers out of the plan.
    package = match["package"].rstrip("/").replace("/", ".")
    package_declaration = re.search(rf"(?m)^\s*package\s+{re.escape(package)}\s*;", source)
    declaration = re.search(rf"(?m)^\s*(?:public\s+)?(?:final\s+)?class\s+{re.escape(name)}\b", source)
    test_annotation = re.search(
        r"(?m)^\s*@(?:[\w.]+\.)?(?:Test|TestFactory|TestTemplate|ParameterizedTest|RepeatedTest)\b",
        source,
    )
    if not package_declaration or not declaration or not test_annotation:
        return None
    tags = set(re.findall(r'(?m)^\s*@Tag\("([a-z0-9-]+)"\)\s*$', source[:declaration.start()]))
    return JavaTest(match["module"], runners[0], f"{package}.{name}"), tags & COMPONENT_TAGS


def mask_java_comment(match: re.Match) -> str:
    value = match[0]
    if value.startswith(("//", "/*", '"""')):
        return "\n" * value.count("\n") or " "
    return value


def has_specialized_registration(path: str, test: JavaTest, includes: dict[str, list[str]]) -> bool:
    relative = path.partition("/src/test/java/")[2]
    for pattern in includes[test.runner]:
        if fnmatchcase(relative, pattern) or fnmatchcase(relative, pattern.removeprefix("**/")):
            return True
    return False


def renamed_tests(root: Path, base: str, head: str) -> dict[str, str]:
    result = subprocess.run(
        ["git", "diff", "--diff-filter=R", "--name-status", "-M", "-z", f"{base}...{head}"],
        cwd=root, check=True, capture_output=True, text=True, encoding="utf-8", errors="surrogateescape",
    )
    fields = result.stdout.rstrip("\0").split("\0")
    return dict(zip(fields[1::3], fields[2::3]))


def discover_direct_tests(
    root: Path, changed_paths: list[str], modules: set[str], renames: dict[str, str],
) -> tuple[dict[JavaTest, set[str]], set[str]]:
    selected: dict[JavaTest, set[str]] = {}
    covered = set()
    includes_by_module = {}
    parent_includes = maven_includes(root / "pom.xml")
    for path in changed_paths:
        discovered = discover_test(root, path, modules)
        if discovered is None:
            continue
        test, tags = discovered
        if test.module not in includes_by_module:
            module_includes = maven_includes(root / test.module / "pom.xml")
            includes_by_module[test.module] = {
                runner: parent_includes[runner] + module_includes[runner] for runner in RUNNER_PATTERNS
            }
        includes = includes_by_module[test.module]
        if not tags and has_specialized_registration(path, test, includes):
            continue
        selected[test] = {"changed-test"}
        covered.add(path)

    for old_path, new_path in renames.items():
        old = TEST_PATH.fullmatch(old_path)
        new = TEST_PATH.fullmatch(new_path)
        if new_path not in covered or not old or not new or old["module"] != new["module"]:
            continue
        includes = includes_by_module[old["module"]]
        candidates = [JavaTest(old["module"], runner, "") for runner in RUNNER_PATTERNS]
        if not any(has_specialized_registration(old_path, test, includes) for test in candidates):
            covered.add(old_path)
    return selected, covered


def select_component_tests(
    root: Path, modules: set[str], component: Component, consumer_changed: bool,
) -> dict[JavaTest, set[str]]:
    selected = {}
    for module in sorted(modules & component.modules):
        for source in (root / module / "src/test/java").rglob("*.java"):
            discovered = discover_test(root, source.relative_to(root).as_posix(), modules)
            if discovered is None:
                continue
            test, tags = discovered
            if component.tag in tags:
                selected[test] = {f"{component.tag}-component"}
            if consumer_changed and f"{component.tag}-consumer" in tags:
                selected.setdefault(test, set()).add(f"{component.tag}-contract-change")
    return selected


def component_selection_complete(
    selected: dict[JavaTest, set[str]], component: Component, consumer_changed: bool,
) -> bool:
    local_runners = {test.runner for test, reasons in selected.items()
                     if f"{component.tag}-component" in reasons}
    has_consumers = any(f"{component.tag}-contract-change" in reasons for reasons in selected.values())
    return local_runners == set(RUNNER_PATTERNS) and (not consumer_changed or has_consumers)


def plan_tests(
    root: Path, paths: list[str], base: str, head: str,
) -> tuple[list[dict[str, str]], set[str]]:
    if not (root / "pom.xml").is_file():
        return [], set()
    by_component = {
        component: {path for path in paths
                    if path in component.contracts or component.implementation.fullmatch(path)}
        for component in COMPONENTS
    }
    has_test_changes = any(TEST_PATH.fullmatch(path) for path in paths)
    if not has_test_changes and not any(by_component.values()):
        return [], set()

    modules = maven_modules(root)
    removed_test = any(TEST_PATH.fullmatch(path) and not (root / path).is_file() for path in paths)
    renames = renamed_tests(root, base, head) if removed_test else {}
    selected, covered = discover_direct_tests(root, paths, modules, renames)
    for component, component_paths in by_component.items():
        if not component_paths:
            continue
        consumer_changed = bool(component.contracts & component_paths)
        component_tests = select_component_tests(root, modules, component, consumer_changed)
        if not component_selection_complete(component_tests, component, consumer_changed):
            continue
        covered.update(component_paths)
        for test, reasons in component_tests.items():
            selected.setdefault(test, set()).update(reasons)

    plan = [dict(test._asdict(), reason=", ".join(sorted(reasons)))
            for test, reasons in sorted(selected.items())]
    return plan, covered


def valid_plan(plan: object) -> bool:
    if not isinstance(plan, list):
        return False
    for entry in plan:
        if not isinstance(entry, dict) or entry.keys() != {"module", "runner", "classname", "reason"}:
            return False
        if not all(isinstance(value, str) and value for value in entry.values()):
            return False
        if entry["runner"] not in RUNNER_PATTERNS or not QUALIFIED_NAME.fullmatch(entry["classname"]):
            return False
    return len(plan) == len({(entry["module"], entry["runner"], entry["classname"]) for entry in plan})


def maven_command(root: Path, plan: list[dict[str, str]]) -> list[str]:
    modules = sorted({entry["module"] for entry in plan})
    selectors = {
        runner: ",".join(sorted({entry["classname"] for entry in plan if entry["runner"] == runner}))
        for runner in RUNNER_PATTERNS
    }
    command = [
        str(root / "scripts/dev/mvn21.sh"), "-B", "-ntp", "-pl", ",".join(modules), "-am",
        "-Dsurefire.failIfNoSpecifiedTests=false",
        f"-Dtest={selectors['surefire'] or 'NoFocusedUnitTestsSelected'}",
    ]
    if not selectors["failsafe"]:
        return [*command, "-DskipITs", "clean", "test"]
    return [
        *command, "-Dfailsafe.failIfNoSpecifiedTests=false", f"-Dit.test={selectors['failsafe']}",
        "-Dj03.skipWire=false", "clean", "verify",
    ]


def require_reports(root: Path, plan: list[dict[str, str]]) -> None:
    by_report_directory = {}
    for entry in plan:
        key = entry["module"], entry["runner"]
        by_report_directory.setdefault(key, set()).add(entry["classname"])
    for (module, runner), classnames in sorted(by_report_directory.items()):
        try:
            java_reports(root, classnames, modules=(module,), report_kinds=(f"{runner}-reports",))
        except (OSError, ValueError, KeyError, ET.ParseError) as exc:
            raise ValueError(f"{module}/{runner}: {exc}; expected {', '.join(sorted(classnames))}") from exc
