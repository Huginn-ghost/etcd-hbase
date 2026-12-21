#!/usr/bin/env python3
"""Select the local UT evidence for a specialized runner after CI assigns full UT coverage."""

import argparse
from pathlib import Path
import runpy
import re
import xml.etree.ElementTree as ET

from ci_test_index import MAVEN_XML, maven_modules

ROOT = Path(__file__).resolve().parents[2]
WATCH_GO_INTEROP = "io.etcdhbase.server.commit.WatchGoInteropTest"

J05_REQUIRED_UNITS = frozenset({
    "io.etcdhbase.spi.salt.HashSaltStrategyTest",
    "io.etcdhbase.admin.config.InitializationConfigurationLoaderTest",
    "io.etcdhbase.admin.TableGroupPlanFactoryTest",
    "io.etcdhbase.admin.TableGroupInitializerTest",
    "io.etcdhbase.admin.HBaseOperationAwaiterTest",
    "io.etcdhbase.admin.InitializeTablesCommandTest",
})


def profile_only_configures_failsafe(profile: ET.Element) -> bool:
    namespace = "{" + MAVEN_XML["m"] + "}"
    if {node.tag.removeprefix(namespace) for node in profile} - {"id", "properties", "build"}:
        return False
    properties = profile.find("m:properties", MAVEN_XML)
    failsafe_properties = {"j03.skipWire", "m3-j28-history.hbase.failIfNoTests", "m4-j43.hbase.failIfNoTests"}
    if properties is not None and any(
        node.tag.removeprefix(namespace) not in failsafe_properties
        or node.text not in {"true", "false"} or len(node)
        for node in properties
    ):
        return False
    build = profile.find("m:build", MAVEN_XML)
    if build is None:
        return True
    if any(node.tag != namespace + "plugins" for node in build):
        return False
    return all(
        node.tag == namespace + "plugin"
        and node.findtext("m:artifactId", namespaces=MAVEN_XML) == "maven-failsafe-plugin"
        for plugins in build for node in plugins
    )


def equivalent_unit_profiles(root: Path, profiles: set[str]) -> bool:
    # Activating a profile can disable an active-by-default peer in the same POM.
    observed = set()
    for module in ["", *sorted(maven_modules(root))]:
        pom = ET.parse(root / module / "pom.xml")
        declarations = pom.findall("m:profiles/m:profile", MAVEN_XML)
        if any(profile.findtext("m:activation/m:activeByDefault", namespaces=MAVEN_XML) == "true"
               for profile in declarations):
            return False
        for profile in declarations:
            profile_id = profile.findtext("m:id", namespaces=MAVEN_XML)
            if profile_id not in profiles:
                continue
            if not profile_only_configures_failsafe(profile):
                return False
            observed.add(profile_id)
    return observed == profiles


def required_units(root: Path, stage: str, task: str) -> set[str]:
    if stage == "j05":
        return set(J05_REQUIRED_UNITS)
    report = runpy.run_path(str(root / "scripts/verify" / f"{stage}-report.py"))
    if stage == "m3":
        return set(report["RUN_TASKS"][task]["units"] or ())
    registry = report["load_registry"](root / "testkit/cases/m4-cases.json")
    record = next(entry for entry in registry["tasks"] if entry["id"] == task)
    units = {entry["class"] for entry in record["maven_tests"] if entry["kind"] == "surefire"}
    # This suite consumes the per-run M4 artifact directory and trace identity.
    return units | {WATCH_GO_INTEROP}


def select_units(root: Path, stage: str, task: str, profiles: set[str], provider: str) -> list[str]:
    if provider not in {"j09", "shared-unit-tests"}:
        return []
    supported = {
        "j05": {"J05"},
        "m3": {"J28.2", "J30", "J31", "J32", "J33", "J34", "J35"},
        "m4": {"J40", "J41", "J42", "J43", "J44", "J45"},
    }
    if task not in supported.get(stage, set()):
        return []
    if task == "J05":
        expected = {"j05-hbase-local"}
    elif task == "J28.2":
        expected = {"m3-j28-history-public"}
    elif task == "J30":
        expected = {"m3-hbase-local", "m3-init-local", "m3-public"}
    else:
        expected = {f"{stage}-{task.lower()}-public"}
    if profiles != expected or not equivalent_unit_profiles(root, profiles):
        return []
    if provider == "j09" and not equivalent_unit_profiles(root, {"m0-public"}):
        return []
    units = required_units(root, stage, task)
    if task == "J30" and not units:
        # J30's evidence only requires Failsafe. Surefire's exclusion keeps
        # test compilation and Failsafe execution active in the same reactor.
        return ["!*"]
    if not units or not all(re.fullmatch(r"(?:[\w$]+\.)+[\w$]+", suite) for suite in units):
        raise ValueError(f"{stage}/{task} has invalid required unit-test suites")
    return sorted(units)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=("j05", "m3", "m4"))
    parser.add_argument("task")
    parser.add_argument("profiles")
    parser.add_argument("provider")
    args = parser.parse_args()
    print(",".join(select_units(ROOT, args.stage, args.task, set(args.profiles.split(",")), args.provider)))


if __name__ == "__main__":
    main()
