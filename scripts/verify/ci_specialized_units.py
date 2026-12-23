#!/usr/bin/env python3
"""Select the local UT evidence for a specialized runner after CI assigns full UT coverage."""

import argparse
from pathlib import Path
import runpy
import re
import xml.etree.ElementTree as ET

from ci_test_index import MAVEN_XML, maven_modules

ROOT = Path(__file__).resolve().parents[2]

J04_REQUIRED_UNITS = frozenset({
    "io.etcdhbase.hbase.identity.HBaseBackendIdentityProviderTest",
    "io.etcdhbase.hbase.identity.KerberosUserContextTest",
    "io.etcdhbase.hbase.identity.DelegationTokenUserTest",
    "io.etcdhbase.hbase.identity.DigestPasswordUserTest",
    "io.etcdhbase.hbase.identity.HBaseAuthenticationProvidersTest",
    "io.etcdhbase.hbase.identity.HBaseAccessVerifiersTest",
})

J05_REQUIRED_UNITS = frozenset({
    "io.etcdhbase.spi.salt.HashSaltStrategyTest",
    "io.etcdhbase.admin.config.InitializationConfigurationLoaderTest",
    "io.etcdhbase.admin.TableGroupPlanFactoryTest",
    "io.etcdhbase.admin.TableGroupInitializerTest",
    "io.etcdhbase.admin.HBaseOperationAwaiterTest",
    "io.etcdhbase.admin.InitializeTablesCommandTest",
})


J23_REQUIRED_UNITS = frozenset({
    "io.etcdhbase.core.commit.CommitPublisherTest",
    "io.etcdhbase.core.commit.CommitOutcomeResolverTest",
    "io.etcdhbase.server.commit.BoundedPublicationHandoffTest",
    "io.etcdhbase.hbase.codec.CommitDecisionMessagesTest",
})

J24_REQUIRED_UNITS = frozenset({
    "io.etcdhbase.core.commit.CommitFinalizationServiceTest",
    "io.etcdhbase.core.commit.CommitPublisherTest",
    "io.etcdhbase.hbase.storage.HBaseCommitControlStoreCompletionTest",
    "io.etcdhbase.hbase.storage.HBaseMaterializationStoreTest",
})

EARLY_TASK_PROFILES = {
    ("j03", "J03"): {"j03-wire"},
    ("j04", "J04"): {"j04-hbase-local"},
    ("j05", "J05"): {"j05-hbase-local"},
    ("j06", "J06"): {"j03-wire", "j04-hbase-local"},
    ("j08", "J08"): set(),
    ("j23", "J23"): {"j23-review-local"},
    ("j24", "J24"): {"j24-hbase-local"},
}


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
    if stage == "j03":
        return set()
    if stage == "j04":
        return set(J04_REQUIRED_UNITS)
    if stage == "j05":
        return set(J05_REQUIRED_UNITS)
    if stage == "j23":
        return set(J23_REQUIRED_UNITS)
    if stage == "j24":
        return set(J24_REQUIRED_UNITS)
    report = runpy.run_path(str(root / "scripts/verify" / f"{stage}-report.py"))
    if stage in {"j06", "j08"}:
        return set(report["REQUIRED_UNITS"])
    if stage == "m3":
        return set(report["RUN_TASKS"][task]["units"] or ())
    registry = report["load_registry"](root / "testkit/cases/m4-cases.json")
    record = next(entry for entry in registry["tasks"] if entry["id"] == task)
    return {entry["class"] for entry in record["maven_tests"] if entry["kind"] == "surefire"}


def select_units(root: Path, stage: str, task: str, profiles: set[str], provider: str) -> list[str]:
    if provider not in {"j09", "shared-unit-tests"}:
        return []
    supported = {
        "m3": {"J28.2", "J30", "J31", "J32", "J33", "J34", "J35"},
        "m4": {"J40", "J41", "J42", "J43", "J44", "J45"},
    }
    early_profiles = EARLY_TASK_PROFILES.get((stage, task))
    if early_profiles is None and task not in supported.get(stage, set()):
        return []
    if early_profiles is not None:
        expected = early_profiles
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
    if task in {"J03", "J30"} and not units:
        # J03/J30 evidence only requires Failsafe. Surefire's exclusion keeps
        # test compilation and Failsafe execution active in the same reactor.
        return ["!*"]
    if not units or not all(re.fullmatch(r"(?:[\w$]+\.)+[\w$]+", suite) for suite in units):
        raise ValueError(f"{stage}/{task} has invalid required unit-test suites")
    return sorted(units)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=("j03", "j04", "j05", "j06", "j08", "j23", "j24", "m3", "m4"))
    parser.add_argument("task")
    parser.add_argument("profiles")
    parser.add_argument("provider")
    args = parser.parse_args()
    print(",".join(select_units(ROOT, args.stage, args.task, set(args.profiles.split(",")) if args.profiles else set(), args.provider)))


if __name__ == "__main__":
    main()
