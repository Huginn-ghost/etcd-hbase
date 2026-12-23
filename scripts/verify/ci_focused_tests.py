"""Discover focused Maven tests and require fresh evidence for every selected suite."""

from __future__ import annotations

from fnmatch import fnmatchcase
import os
from pathlib import Path
import re
import subprocess
from typing import NamedTuple
import xml.etree.ElementTree as ET

from ci_stage_runners import integration_routes
from ci_test_index import MAVEN_XML, maven_modules
from evidence import java_reports


JAVA_NAME = r"[A-Za-z_$][A-Za-z0-9_$]*"
TEST_PATH = re.compile(rf"(?P<module>[a-z][a-z0-9-]*)/src/test/java/"
                       rf"(?P<package>(?:{JAVA_NAME}/)+)(?P<classname>{JAVA_NAME})\.java")
QUALIFIED_NAME = re.compile(rf"(?:{JAVA_NAME}\.)+{JAVA_NAME}")
JAVA_COMMENTS_AND_STRINGS = re.compile(
    r'"""[\s\S]*?"""|"(?:\\.|[^"\\])*"|//[^\n]*|/\*[\s\S]*?\*/'
)
RUNNER_PATTERNS = {
    "failsafe": ("IT*", "*IT", "*ITCase"),
    "surefire": ("Test*", "*Test", "*Tests", "*TestCase"),
}


# These independent IT suites have reviewed consumers. Their profiles run
# the complete classes and validate their evidence on the real backend.
EXACT_STAGE_TEST_TASKS = {
    "io.etcdhbase.server.M3DeleteRpcIT": ("m3", {"J33", "J34", "J35"}),
    "io.etcdhbase.server.M3HistoryFailoverIT": ("m3", {"J28.2"}),
    "io.etcdhbase.server.M3NestedRpcIT": ("m3", {"J32"}),
    "io.etcdhbase.server.M3PutRpcIT": ("m3", {"J30"}),
    "io.etcdhbase.server.M3RangeComparisonIT": ("m3", {"J34", "J35"}),
    "io.etcdhbase.server.M3HistoryRpcIT": ("m3", {"J28.2"}),
    "io.etcdhbase.server.M3RangeRpcIT": ("m3", {"J34", "J35"}),
    "io.etcdhbase.server.M3SortComparisonIT": ("m3", {"J35"}),
    "io.etcdhbase.server.M3TxnCommitIT": ("m3", {"J28.2", "J31", "J32", "J33", "J34", "J35"}),
    "io.etcdhbase.server.M3WorksetIT": ("m3", {"J32", "J33", "J34", "J35"}),
    "io.etcdhbase.server.M4LeaseBindingRpcIT": ("m4", {"J41"}),
    "io.etcdhbase.server.M4LeaseKeepAliveRpcIT": ("m4", {"J42", "J43"}),
    "io.etcdhbase.server.M4LeaseRevokeRpcIT": ("m4", {"J43"}),
    "io.etcdhbase.server.M4WatchRpcIT": ("m4", {"J46", "J47"}),
    "io.etcdhbase.server.commit.J47WatchReplayGcIT": ("m4", {"J47"}),
    "io.etcdhbase.server.M3CacheOversizeIT": ("j36-proof", {""}),
    "io.etcdhbase.server.M3CacheProcessIT": ("j36-proof", {""}),
    "io.etcdhbase.server.M3CacheProofIT": ("j36-proof", {""}),
    "io.etcdhbase.server.M3CacheRuntimeIT": ("j36-proof", {""}),
}


# These package-private fixtures are constructed only by repository tests.
# A new caller outside the supported Maven suites restores the original gate.
SCOPABLE_TEST_FIXTURES = frozenset({
    "admin/src/test/java/io/etcdhbase/admin/TableGroupPlanFixtures.java",
    "admin/src/test/java/io/etcdhbase/admin/backup/BackupCommitFixtures.java",
    "admin/src/test/java/io/etcdhbase/admin/backup/BackupManifestFixtures.java",
    "core/src/test/java/io/etcdhbase/core/scan/ScanFixtures.java",
    "server/src/test/java/io/etcdhbase/server/commit/WatchTimerFixtures.java",
    "server/src/test/java/io/etcdhbase/server/config/RuntimeConfigurationFixtures.java",
})


class JavaTest(NamedTuple):
    module: str
    runner: str
    classname: str


J57_EXPORT_TEST = JavaTest("server", "failsafe", "io.etcdhbase.admin.backup.BackupSnapshotExportRunIT")


class MavenIncludes:
    """Read the test patterns that already belong to specialized Maven profiles."""

    def __init__(self, root: Path):
        self.root = root
        self.parent = self.read(root / "pom.xml")
        self.modules: dict[str, list[tuple[str, str, str]]] = {}
        self.stage_routes: dict[str, set[tuple[str, str]]] | None = None

    def routes(self, test: JavaTest) -> set[tuple[str, str]]:
        if test.runner != "failsafe":
            return set()
        if self.stage_routes is None:
            self.stage_routes = integration_routes(self.root)
        return self.stage_routes.get(test.classname, set())

    @staticmethod
    def read(pom: Path) -> list[tuple[str, str, str]]:
        document = ET.parse(pom)
        locations = [("", document.getroot())]
        locations.extend((entry.findtext("m:id", default="", namespaces=MAVEN_XML), entry)
                         for entry in document.findall("m:profiles/m:profile", MAVEN_XML))
        includes = []
        for profile, location in locations:
            for plugin in location.findall("m:build//m:plugin", MAVEN_XML):
                artifact = plugin.findtext("m:artifactId", namespaces=MAVEN_XML)
                runner = next((name for name in RUNNER_PATTERNS
                               if artifact == f"maven-{name}-plugin"), None)
                if runner:
                    includes.extend((runner, profile, entry.text)
                                    for entry in plugin.findall(".//m:includes/m:include", MAVEN_XML)
                                    if entry.text)
        return includes

    def profiles(self, path: str, module: str, runner: str | None = None) -> set[str]:
        if module not in self.modules:
            self.modules[module] = self.read(self.root / module / "pom.xml")
        relative = path.partition("/src/test/java/")[2]
        return {profile for entry_runner, profile, pattern in self.parent + self.modules[module]
                if (runner is None or runner == entry_runner)
                and (fnmatchcase(relative, pattern) or fnmatchcase(relative, pattern.removeprefix("**/")))}


class Plan(NamedTuple):
    tests: list[dict[str, str]]
    covered: set[str]
    stage_checks: set[tuple[str, str]]
    packaged_tests: list[dict[str, str]]
    stage_tests: list[dict[str, str]]


def discover_test(root: Path, path: str, modules: set[str]) -> JavaTest | None:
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
    return JavaTest(match["module"], runners[0], f"{package}.{name}")

def mask_java_comment(match: re.Match) -> str:
    value = match[0]
    if value.startswith(("//", "/*", '"""')):
        return "\n" * value.count("\n") or " "
    return value


def renamed_tests(root: Path, base: str, head: str) -> dict[str, str]:
    result = subprocess.run(
        ["git", "diff", "--diff-filter=R", "--name-status", "-M", "-z", f"{base}...{head}"],
        cwd=root, check=True, capture_output=True, text=True, encoding="utf-8", errors="surrogateescape",
    )
    fields = result.stdout.rstrip("\0").split("\0")
    return dict(zip(fields[1::3], fields[2::3]))


def referenced_by_other_test(root: Path, test: JavaTest, source_path: str) -> bool:
    class_name = test.classname.rsplit(".", 1)[-1]
    token = re.compile(rf"\b{re.escape(class_name)}\b")
    modules = maven_modules(root)
    for module in modules:
        for source in (root / module / "src/test").rglob("*.java"):
            relative = source.relative_to(root).as_posix()
            if relative == source_path:
                continue
            if source.is_symlink():
                return True
            content = source.read_text(encoding="utf-8")
            if not token.search(content):
                continue
            if source.stem == class_name:
                # A different package can declare the same simple test name.
                # Keep imports, qualified references and any other mentions conservative.
                other = discover_test(root, relative, modules)
                declaration = re.search(
                    rf"(?m)^\s*(?:public\s+)?(?:final\s+)?class\s+({re.escape(class_name)})\b",
                    content,
                )
                if (other and other.classname != test.classname and declaration
                        and len(list(token.finditer(content))) == 1):
                    continue
            return True
    return False


def select_test(
    path: str, test: JavaTest, includes: MavenIncludes, reasons: set[str],
    focused: dict[JavaTest, set[str]], stage_checks: set[tuple[str, str]],
) -> bool:
    routes = includes.routes(test)
    if routes:
        stage_checks.update(routes)
    elif includes.profiles(path, test.module, test.runner):
        return False
    else:
        focused.setdefault(test, set()).update(reasons)
    return True


def existing_runner_covers_full_suite(path: str, test: JavaTest, includes: MavenIncludes,
                                      routes: set[tuple[str, str]]) -> bool:
    """Recognize runners whose existing Maven command executes the entire class."""
    profiles = includes.profiles(path, test.module, test.runner)
    m3_profiles = {
        "J28.2": {"m3-j28-history-public"}, "J30": {"m3-public", "m3-hbase-local", "m3-init-local"},
        "J31": {"m3-j31-public"}, "J32": {"m3-j32-public"}, "J33": {"m3-j33-public"},
        "J34": {"m3-j34-public"}, "J35": {"m3-j35-public"},
    }
    for group, task in routes:
        if group == "m3" and profiles & m3_profiles.get(task, set()):
            return True
        if group == "m4" and task in {"J40", "J41", "J42", "J43", "J44"}:
            if f"m4-{task.lower()}-public" in profiles:
                return True
        if group == "m4" and task == "J46" and test.classname.endswith(".M4WatchRpcIT"):
            return True
        if group == "m4" and task == "J47" and test.classname.endswith(".J47WatchReplayGcIT"):
            return True
        if group == "j36-proof":
            script = includes.root / "scripts/verify/j36-proof.sh"
            if script.is_file():
                match = re.search(r"(?m)^base_selector='([^'\n]+)'$", script.read_text(encoding="utf-8"))
                if match and test.classname.rsplit(".", 1)[-1] in match.group(1).split(","):
                    return True
    return False


def has_exact_stage_route(root: Path, path: str, test: JavaTest, includes: MavenIncludes,
                          routes: set[tuple[str, str]]) -> bool:
    registration = EXACT_STAGE_TEST_TASKS.get(test.classname)
    if test.module != "server" or registration is None:
        return False
    group, tasks = registration
    if routes != {(group, task) for task in tasks}:
        return False
    profile_overrides = {"J28.2": "m3-j28-history-public", "J30": "m3-public"}
    expected_profiles = ({profile_overrides.get(task, f"{group}-{task.lower()}-public") for task in tasks}
                         if group != "j36-proof" else set())
    return (includes.profiles(path, test.module, test.runner) == expected_profiles
            and not referenced_by_other_test(root, test, path))


def discover_direct_tests(
    root: Path, paths: list[str], modules: set[str], includes: MavenIncludes,
    renames: dict[str, str], focused: dict[JavaTest, set[str]],
    stage_checks: set[tuple[str, str]], packaged: dict[JavaTest, set[str]],
    stage_tests: dict[JavaTest, set[str]],
) -> set[str]:
    covered = set()
    for path in paths:
        test = discover_test(root, path, modules)
        if not test:
            continue
        if test.runner == "surefire" and referenced_by_other_test(root, test, path):
            continue
        selected = select_test(path, test, includes, {"changed-test"}, focused, stage_checks)
        if test.runner == "failsafe":
            routes = includes.routes(test)
            if ("m5", "J56.2") in routes or ("m5", "J56.3") in routes:
                stage_checks.add(("m5", "J56.3"))
                packaged.setdefault(test, set()).add("changed-packaged-integration-test")
            elif existing_runner_covers_full_suite(path, test, includes, routes):
                if has_exact_stage_route(root, path, test, includes, routes):
                    covered.add(path)
            elif routes and all((group == "m5" and task in {"J50", "J52", "J53", "J54", "J55", "J57"})
                                or group == "j36-proof" for group, task in routes):
                stage_tests.setdefault(test, set()).add("changed-integration-test")
            else:
                focused.setdefault(test, set()).add("changed-integration-test")
        elif selected:
            covered.add(path)

    for old_path, new_path in renames.items():
        old = TEST_PATH.fullmatch(old_path)
        new = TEST_PATH.fullmatch(new_path)
        if new_path not in covered or not old or not new or old["module"] != new["module"]:
            continue
        if not includes.profiles(old_path, old["module"]):
            covered.add(old_path)
    return covered


def plan_entries(tests: dict[JavaTest, set[str]]) -> list[dict[str, str]]:
    return [dict(test._asdict(), reason=", ".join(sorted(reasons)))
            for test, reasons in sorted(tests.items())]


def single_modified_path(root: Path, base: str, path: str) -> bool:
    if not re.fullmatch(r"[0-9a-f]{40,64}", base):
        return False
    diff = subprocess.run(
        ["git", "diff", "--name-status", "--no-renames", "-z", f"{base}..HEAD", "--"],
        cwd=root, capture_output=True, check=False,
    )
    return diff.returncode == 0 and diff.stdout == b"M\0" + os.fsencode(path) + b"\0"


def fixture_consumers(root: Path, path: str, base: str) -> set[JavaTest]:
    """Find all test consumers of an audited fixture at both sides of a modification."""
    if not single_modified_path(root, base, path):
        return set()
    modules = maven_modules(root)
    includes = MavenIncludes(root)
    pending = [path]
    visited = {path}
    suites = set()
    while pending:
        source = pending.pop()
        matches = subprocess.run(
            ["git", "grep", "-l", "-z", "-F", "-w", "-e", Path(source).stem, base, "HEAD", "--",
             ":(glob)**/*.java", ":(glob)**/src/test/resources/**"],
            cwd=root, capture_output=True, check=False,
        )
        if matches.returncode != 0:
            return set()
        for entry in matches.stdout.split(b"\0"):
            if not entry:
                continue
            _, _, consumer = os.fsdecode(entry).partition(":")
            if consumer in visited:
                continue
            visited.add(consumer)
            if not TEST_PATH.fullmatch(consumer):
                return set()
            test = discover_test(root, consumer, modules)
            if test:
                if test.runner != "surefire" or includes.profiles(consumer, test.module, test.runner):
                    return set()
                suites.add(test)
            elif consumer not in SCOPABLE_TEST_FIXTURES:
                return set()
            pending.append(consumer)
    return suites


def plan_tests(root: Path, paths: list[str], base: str, head: str) -> Plan:
    if not (root / "pom.xml").is_file():
        return Plan([], set(), set(), [], [])
    if not any(TEST_PATH.fullmatch(path) for path in paths):
        return Plan([], set(), set(), [], [])

    if len(paths) == 1 and paths[0] in SCOPABLE_TEST_FIXTURES:
        fixture = paths[0]
        suites = fixture_consumers(root, fixture, base)
        if suites:
            tests = {suite: {f"shared-fixture:{fixture}"} for suite in suites}
            return Plan(plan_entries(tests), {fixture}, set(), [], [])

    modules = maven_modules(root)
    includes = MavenIncludes(root)
    removed_test = any(TEST_PATH.fullmatch(path) and not (root / path).is_file() for path in paths)
    renames = renamed_tests(root, base, head) if removed_test else {}
    focused: dict[JavaTest, set[str]] = {}
    packaged: dict[JavaTest, set[str]] = {}
    stage_checks: set[tuple[str, str]] = set()
    stage_tests: dict[JavaTest, set[str]] = {}
    covered = discover_direct_tests(root, paths, modules, includes, renames, focused, stage_checks, packaged, stage_tests)
    return Plan(plan_entries(focused), covered, stage_checks, plan_entries(packaged), plan_entries(stage_tests))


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



def required_runtime_profiles(root: Path, plan: list[dict[str, str]]) -> set[str]:
    includes = MavenIncludes(root)
    profiles = set()
    for entry in plan:
        if entry["runner"] != "failsafe":
            continue
        path = f'{entry["module"]}/src/test/java/{entry["classname"].replace(".", "/")}.java'
        suite = JavaTest(entry["module"], entry["runner"], entry["classname"])
        routes = includes.routes(suite)
        if suite == J57_EXPORT_TEST:
            profiles.add("j57.3-backup-export-it")
        if ("m5", "J56.2") in routes or ("m5", "J56.3") in routes:
            profiles.add("m5-j56.2-public")
    return profiles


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
    profiles = required_runtime_profiles(root, plan)
    if profiles:
        command.append(f"-P{','.join(sorted(profiles))}")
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
