#!/usr/bin/env python3
"""Select PR validation groups from the changed component dependency map."""

from __future__ import annotations

import argparse
from collections.abc import Iterable
import hashlib
import html
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import uuid
from xml.etree.ElementTree import ParseError

from ci_focused_tests import (
    J57_EXPORT_TEST, MavenIncludes, discover_test, maven_command, plan_tests, require_reports,
    single_modified_path, valid_plan,
)
from ci_specialized_units import equivalent_unit_profiles
from ci_test_index import maven_modules

import stage_acceptance as STAGE_ACCEPTANCE


ROOT = Path(__file__).resolve().parents[2]
WORKFLOW_GROUPS = (
    "j03", "j04", "j05", "j06", "j07", "j08", "j09", "j10", "j11",
    "j23", "j24", "j36-proof", "m1", "m3", "m4", "m5", "j53-1",
    "j56-kubernetes", "j57-backup",
)
# PR-only checks moved from their workflow event filters. They are independent
# of the 19 validation groups used by stage acceptance.
MAIN_PR_CHECKS = ("j59-1-public-build", "j59-3-e2e")
PR_CHECK_PATHS = {
    "ci-focused-regression": (
        ".github/workflows/ci-focused-regression.yml",
        ".github/workflows/ci.yml",
        "scripts/verify/ci_focused_tests.py",
        "scripts/verify/ci_impact.py",
        "scripts/verify/evidence.py",
    ),
    "j58-5-default-isolation": (
        ".github/workflows/j58-5-default-isolation.yml",
        "docs/spi/j58-extension-compatibility.md",
        "scripts/verify/j58-default-isolation.py",
        "scripts/verify/test_j58_default_isolation.py",
        "pom.xml",
        "**/pom.xml",
        "build/dependency-lock.json",
        "build/maven-settings-public.xml",
        ".mvn/**",
        "config/examples/j06/**",
        "config/examples/m3/**",
        "examples/extensions/minimal-provider/**",
        "mvnw",
        "scripts/dev/**",
        "scripts/verify/j58-example.py",
        "scripts/verify/build_process.py",
        "scripts/verify/evidence.py",
        "scripts/verify/j09-locked.py",
        "scripts/verify/j06-source.py",
        "scripts/verify/maven-lock.py",
        "scripts/verify/maven-reproducible-build.py",
        "scripts/verify/package-runtime.py",
        "scripts/verify/packaged-runtime.py",
        "scripts/verify/runtime_probe.py",
        "scripts/verify/release-readiness.py",
        "scripts/verify/test_maven_lock.py",
        "scripts/verify/test_mvn21_args.sh",
        "protocol/src/**",
        "core/src/**",
        "server/src/**",
        "hbase/src/**",
        "spi/src/**",
        "grpc/src/**",
        "admin/src/**",
        "testkit/src/**",
    ),
}
PR_CHECKS = (*PR_CHECK_PATHS, *MAIN_PR_CHECKS)

STAGE_TASKS = {
    "m3": ["J28.2", "J30", "J31", "J32", "J33", "J34", "J35"],
    "m4": ["J40", "J41", "J42", "J43", "J44", "J45", "J46", "J47"],
    "m5": ["J50", "J51", "J52", "J53", "J54", "J55", "J56", "J56.2", "J56.3", "J57", "J58.4"],
}
M3_SCENARIO_TASKS = {
    "testkit/go/internal/scenario/m3_put.go": (
        "J30", "J31", "J32", "J33", "J34", "J35",
    ),
    "testkit/go/internal/scenario/m3_nested.go": ("J32", "J33"),
    "testkit/go/internal/scenario/m3_delete.go": ("J33", "J34"),
    "testkit/go/internal/scenario/m3_range.go": ("J34", "J35"),
    "testkit/go/internal/scenario/m3_sort.go": ("J35",),
}
M3_SHARED_HELPER_TASKS = {
    "testkit/go/internal/scenario/m3_txn.go": ("J31", "J32", "J33", "J34", "J35"),
}
# Only reviewed integration-test entry points qualify; shared fixtures retain their wider checks.
M5_TEST_TASKS = {
    "server/src/test/java/io/etcdhbase/server/DynamicOwnerForwardingIT.java": ("J54",),
    "server/src/test/java/io/etcdhbase/server/M5AuthProcessIT.java": ("J50",),
    "server/src/test/java/io/etcdhbase/server/membership/DeploymentBindingLifecycleIT.java": (
        "J50", "J54",
    ),
    "hbase/src/test/java/io/etcdhbase/hbase/storage/J52HistoryCollectionIT.java": ("J52",),
    "server/src/test/java/io/etcdhbase/server/J52PhysicalCompactIT.java": ("J52",),
    "hbase/src/test/java/io/etcdhbase/hbase/storage/J54MemberDirectoryStoreIT.java": ("J54",),
    "server/src/test/java/io/etcdhbase/server/commit/J54MemberListAuthorizationIT.java": ("J54",),
    "server/src/test/java/io/etcdhbase/server/J54MemberDirectorySyncIT.java": ("J54",),
    "server/src/test/java/io/etcdhbase/server/membership/J54MemberDirectoryRevocationIT.java": (
        "J54",
    ),
    "server/src/test/java/io/etcdhbase/server/M5MaintenanceAlarmGetIT.java": ("J54",),
    "server/src/test/java/io/etcdhbase/server/commit/M3MaintenanceNoOwnerStatusIT.java": ("J54",),
}
WORKFLOW_TASK_REGISTRY = {
    "j09": ("J09",),
    "j36-proof": ("J36",),
    "m3": tuple(STAGE_TASKS["m3"]),
    "m4": tuple(STAGE_TASKS["m4"]),
    "m5": tuple(STAGE_TASKS["m5"]),
    "j57-backup": ("J57.1",),
}
ALL_MAVEN_MODULES = ["protocol", "spi", "core", "hbase", "grpc", "server", "admin", "testkit"]
GROUP_MODULES = {
    "j03": ("protocol", "grpc", "server", "testkit"),
    "j04": ("hbase", "server"),
    "j05": ("hbase", "server", "admin"),
    "j06": ("grpc", "hbase", "server"),
    "j07": ("protocol", "grpc", "server", "testkit"),
    "j08": ("spi", "core", "hbase", "testkit"),
    "j09": (),
    "j10": ("core", "hbase", "server"),
    "j11": ("core", "hbase", "server"),
    "j23": ("protocol", "grpc", "core", "hbase", "server"),
    "j24": ("protocol", "grpc", "core", "hbase", "server"),
    "j36-proof": ("core", "hbase", "server"),
    "m1": ("core", "hbase", "server"),
    "m3": tuple(ALL_MAVEN_MODULES),
    "m4": tuple(ALL_MAVEN_MODULES),
    "m5": tuple(ALL_MAVEN_MODULES),
    "j53-1": ("core", "hbase", "admin", "server"),
    "j56-kubernetes": (),
    "j57-backup": ("admin",),
}
MAVEN_GROUPS = frozenset(WORKFLOW_GROUPS) - {"j09", "j56-kubernetes"}
PROTOCOL_DEPENDENT_GROUPS = frozenset({"j03", "j04", "j06", "j07", "j23", "j24", "m3", "m4", "m5"})
GO_JAVA_INTEROP_GROUPS = frozenset({"j03", "j06", "j07", "m3", "m4", "m5"})
FULL_PATH_PREFIXES = (
    ".github/workflows/", ".github/actions/", ".mvn/", "build/", "hbase/", "spi/",
)
HIGH_RISK_CORE_PACKAGES = ("bytes", "commit", "kv", "storage")
TASK_WORKFLOW_GROUPS = {".github/workflows/j56-kubernetes.yml": frozenset({"j56-kubernetes"})}
TASK_SCRIPT_GROUPS = {
    "scripts/dev/admin-package.sh": frozenset({"j09", "m3", "j57-backup"}),
    "scripts/dev/admin-command.sh": frozenset({"j09", "m3", "j57-backup"}),
    "scripts/dev/m0-admin.sh": frozenset({"j09"}),
    "scripts/dev/m3-admin.sh": frozenset({"m3"}),
    "scripts/verify/j03.sh": frozenset({"j03"}),
    "scripts/verify/j05.sh": frozenset({"j05"}),
    "scripts/verify/j06-report.py": frozenset({"j06"}),
    "scripts/verify/j06.sh": frozenset({"j06"}),
    "scripts/verify/j07-report.py": frozenset({"j07"}),
    "scripts/verify/j07.sh": frozenset({"j07"}),
    "scripts/verify/j08-report.py": frozenset({"j08"}),
    "scripts/verify/j08.sh": frozenset({"j08"}),
    "scripts/verify/j09-locked.py": frozenset({"m5"}),
    "scripts/verify/m0.py": frozenset({"j09"}),
    "scripts/verify/m0.sh": frozenset({"j09"}),
    "scripts/verify/report-index.py": frozenset({"j09"}),
    "scripts/verify/j10.sh": frozenset({"j10"}),
    "scripts/verify/j11-report.py": frozenset({"j11"}),
    "scripts/verify/j11.sh": frozenset({"j11"}),
    "scripts/verify/j23.sh": frozenset({"j23"}),
    "scripts/verify/j24-report.py": frozenset({"j24"}),
    "scripts/verify/j24.sh": frozenset({"j24"}),
    "scripts/verify/m1-report.py": frozenset({"m1"}),
    "scripts/verify/storage-validation.sh": frozenset({"j11", "m1"}),
    "scripts/verify/m1.sh": frozenset({"m1"}),
    "scripts/verify/test_m1_report.py": frozenset({"m1"}),
    "scripts/verify/m3-report.py": frozenset({"m3"}),
    "scripts/verify/m3.sh": frozenset({"m3"}),
    "scripts/verify/m3-go-tests.sh": frozenset({"m3"}),
    "scripts/verify/test_m3_report.py": frozenset({"m3"}),
    "scripts/verify/m4-report.py": frozenset({"m4"}),
    "scripts/verify/m4.sh": frozenset({"m4"}),
    "scripts/verify/test_m4_report.py": frozenset({"m4"}),
    "scripts/verify/m5-report.py": frozenset({"m5"}),
    "scripts/verify/m5.sh": frozenset({"m5"}),
    "scripts/verify/test_m5_report.py": frozenset({"m5"}),
    "scripts/verify/j36-proof-report.py": frozenset({"j36-proof"}),
    "scripts/verify/j36-proof.sh": frozenset({"j36-proof"}),
    "scripts/verify/j53_1_report.py": frozenset({"j53-1"}),
    "scripts/verify/j53_1.sh": frozenset({"j53-1"}),
    "scripts/verify/j56_kubernetes_chart.py": frozenset({"j56-kubernetes"}),
    "scripts/verify/j56_kubernetes_cluster.py": frozenset({"j56-kubernetes"}),
    "scripts/verify/test_j56_kubernetes_cluster.py": frozenset({"j56-kubernetes"}),
    "scripts/verify/j57-backup.sh": frozenset({"j57-backup"}),
}
WATCH_FRAGMENTER = "server/src/main/java/io/etcdhbase/server/commit/WatchResponseFragmenter.java"
# Digest of the audited Git tree entries and the four CI job definitions.
WATCH_STORAGE_AUDIT = "0d9b90900102ea6e3383933ec721fb87d659f604920ef42232f8339ef0d116dc"
WATCH_STORAGE_GROUPS = frozenset({"j10", "j11", "j24", "m1"})
WATCH_STORAGE_REASON = "watch-fragmenter-hbase-reactor-excluded"
WATCH_RPC_IT = "server/src/test/java/io/etcdhbase/server/M4WatchRpcIT.java"
WATCH_RPC_TASK_UNITS_REASON = "watch-rpc-it-task-units"
WATCH_SCOPED_REASONS = {WATCH_STORAGE_REASON, WATCH_RPC_TASK_UNITS_REASON}
# The omitted runners use hbase -am. Changes to their reactor, build inputs,
# workflow wiring or report scripts invalidate the audit until it is refreshed.
WATCH_STORAGE_INPUTS = (
    "pom.xml", ".mvn", "mvnw", "build", "config", "spi", "core", "hbase", "testkit", "scripts/dev",
    ".github/actions", ".github/workflows/maven-dependencies.yml",
    *(f".github/workflows/{group}.yml" for group in sorted(WATCH_STORAGE_GROUPS)),
    *(f"scripts/verify/{name}" for name in (
        "j10.sh", "j11.sh", "j24.sh", "m1.sh", "storage-validation.sh",
        "ci_specialized_units.py", "ci_test_index.py",
        "j11-report.py", "m1-report.py", "j24-report.py", "evidence.py", "benchmark_evidence.py",
        "j06-source.py", "source-frozen.py", "m0-spi.py", "test_evidence.py",
        "test_j11_report.py", "test_m1_report.py", "test_j24_report.py", "test_benchmark_evidence.py",
    )),
)
J57_1_STANDALONE_COMMAND = "admin/src/main/java/io/etcdhbase/admin/backup/BackupStatusCommand.java"
J57_1_MANIFEST_PATHS = frozenset({
    J57_1_STANDALONE_COMMAND,
    "admin/src/main/java/io/etcdhbase/admin/backup/BackupManifest.java",
    "admin/src/main/java/io/etcdhbase/admin/backup/BackupManifestFileReader.java",
    "admin/src/main/java/io/etcdhbase/admin/backup/BackupManifestJsonReader.java",
    "admin/src/main/java/io/etcdhbase/admin/backup/BackupManifestJsonWriter.java",
    "admin/src/main/java/io/etcdhbase/admin/backup/BackupManifestLimits.java",
    "admin/src/main/java/io/etcdhbase/admin/backup/BackupManifestValidationException.java",
    "admin/src/main/java/io/etcdhbase/admin/backup/BackupManifestValidator.java",
    "admin/src/main/java/io/etcdhbase/admin/backup/BackupPlanCommand.java",
    "admin/src/main/java/io/etcdhbase/admin/backup/VerifiedBackupManifest.java",
    "admin/src/test/java/io/etcdhbase/admin/backup/BackupManifestJsonReaderTest.java",
    "admin/src/test/java/io/etcdhbase/admin/backup/BackupManifestJsonWriterTest.java",
    "admin/src/test/java/io/etcdhbase/admin/backup/BackupPlanCommandTest.java",
    "admin/src/test/java/io/etcdhbase/admin/backup/BackupStatusCommandTest.java",
    "admin/src/test/java/io/etcdhbase/admin/backup/VerifiedBackupManifestTest.java",
})


# The manifest model and plan are shared by the packaged CLI and export/restore.
J57_SHARED_MANIFEST_SOURCES = frozenset(
    path for path in J57_1_MANIFEST_PATHS
    if "/src/main/" in path and path != J57_1_STANDALONE_COMMAND
)


# The Java schema contract runs in server UT. J59.1 independently checks
# the quickstart against the same schema on every PR.
CONFIG_CONSUMER_GROUPS = {
    "config/schema/server.schema.json": frozenset({"j06"}),
}


def all_checks(reason: str, include_docs: bool = False) -> dict[str, object]:
    return {
        "full": True,
        "groups": list(WORKFLOW_GROUPS),
        "tasks": {name: list(tasks) for name, tasks in STAGE_TASKS.items()},
        "modules": list(ALL_MAVEN_MODULES),
        "maven": True,
        "docs": include_docs,
        "reason": reason,
    }


def _normalize_path(path: str) -> str | None:
    normalized = path.replace("\\", "/")
    if normalized.startswith("./"):
        normalized = normalized[2:]
    if not normalized or normalized.startswith("/") or ".." in normalized.split("/"):
        return None
    return normalized


def _requires_full_validation(path: str) -> bool:
    if path in TASK_WORKFLOW_GROUPS or path in M5_TEST_TASKS:
        return False
    if path.startswith(FULL_PATH_PREFIXES):
        return True
    if path == "pom.xml" or path.endswith("/pom.xml"):
        return True
    if path.endswith((".lock", ".lockfile", ".sum")) or path.endswith(("go.mod", "go.sum")):
        return True
    if path.startswith("grpc/src/main/proto/etcdhbase/internal/"):
        return True
    if path.startswith("core/src/") and any(
        f"/io/etcdhbase/core/{package}/" in f"/{path}"
        for package in HIGH_RISK_CORE_PACKAGES
    ):
        return True
    return False


def _groups_for_path(path: str) -> frozenset[str] | None:
    if path in TASK_WORKFLOW_GROUPS:
        return TASK_WORKFLOW_GROUPS[path]
    if path in TASK_SCRIPT_GROUPS:
        return TASK_SCRIPT_GROUPS[path]
    if path in M5_TEST_TASKS:
        return frozenset({"m5"})
    if path in CONFIG_CONSUMER_GROUPS:
        return CONFIG_CONSUMER_GROUPS[path]
    if path.startswith(("protocol/src/", "grpc/src/")):
        return PROTOCOL_DEPENDENT_GROUPS
    if path.startswith("testkit/src/"):
        return frozenset({"j08"})
    if path.startswith("testkit/cases/m5/"):
        return frozenset({"m5"})
    if path in J57_SHARED_MANIFEST_SOURCES:
        return frozenset({"j57-backup", "m5"})
    if path in J57_1_MANIFEST_PATHS:
        return frozenset({"j57-backup"})
    if path.startswith(("deploy/kubernetes/", "testkit/go/cmd/j56k8s/")):
        return frozenset({"j56-kubernetes"})

    core_prefix = "/io/etcdhbase/core/"
    if path.startswith("core/src/") and core_prefix in f"/{path}":
        if f"{core_prefix}lease/" in f"/{path}" or f"{core_prefix}watch/" in f"/{path}":
            return frozenset({"m4"})
        if f"{core_prefix}request/" in f"/{path}":
            return frozenset({"j06", "m4", "m5"})
        if f"{core_prefix}scan/" in f"/{path}":
            return frozenset({"j10", "j11", "m1", "m3", "m4", "m5"})

    if path.startswith((
        "testkit/go/internal/client/",
        "testkit/go/internal/rpctypes/",
        "testkit/go/internal/wire/",
    )):
        return GO_JAVA_INTEROP_GROUPS
    if path.startswith((
        "testkit/go/cmd/m3",
        "testkit/go/internal/compare/m3_",
        "testkit/go/internal/scenario/m3_",
    )):
        return frozenset({"m3"})
    if path.startswith((
        "testkit/go/cmd/m4",
        "testkit/go/internal/compare/m4_",
        "testkit/go/internal/scenario/m4_",
    )):
        return frozenset({"m4"})
    if path.startswith("config/examples/m4/"):
        return frozenset({"m4"})
    return None


def classify_paths(
    changed_paths: Iterable[str], complete: bool = True, *, focused: bool = False,
    stage_checks: Iterable[tuple[str, str]] = (),
) -> dict[str, object]:
    if not complete:
        return all_checks("changed-path-diff-incomplete", include_docs=True)

    paths = []
    for raw_path in changed_paths:
        path = _normalize_path(raw_path)
        if path is None:
            return all_checks("invalid-changed-path", include_docs=True)
        paths.append(path)
    additional_checks: dict[str, set[str]] = {}
    for group, task in stage_checks:
        if group not in WORKFLOW_GROUPS or (group in STAGE_TASKS and task not in STAGE_TASKS[group]):
            return all_checks("unrecognized-indexed-stage-task", include_docs=True)
        additional_checks.setdefault(group, set()).add(task)

    if not paths and not focused and not additional_checks:
        return all_checks("no-changed-paths")

    if any(path in {
        "testkit/cases/m5/J59.json",
        "testkit/cases/m5/J59.4.json",
        "testkit/cases/m5/J59.5.json",
    }
           for path in paths):
        selection = all_checks("unregistered-m5-stage-final-task", include_docs=True)
        selection["stage_valid"] = False
        return selection

    include_docs = any(path.lower().endswith(".md") for path in paths)
    selected_groups = set(additional_checks)
    for path in paths:
        if path.lower().endswith(".md"):
            continue
        if _requires_full_validation(path):
            return all_checks("build-ci-or-high-risk-change", include_docs)
        groups = _groups_for_path(path)
        if groups is None:
            return all_checks("unrecognized-path", include_docs)
        selected_groups.update(groups)

    if not selected_groups and (include_docs or focused):
        return {
            "full": False,
            "groups": [],
            "tasks": {name: [] for name in STAGE_TASKS},
            "modules": [],
            "maven": False,
            "docs": include_docs,
            "reason": "focused-maven-tests" if focused else "documentation-only",
        }
    if not selected_groups:
        return all_checks("no-classifiable-changes", include_docs)

    ordered_groups = [group for group in WORKFLOW_GROUPS if group in selected_groups]
    full = ordered_groups == list(WORKFLOW_GROUPS)
    task_selection = _tasks_for_paths(paths, ordered_groups, additional_checks)
    if full:
        task_selection = {
            stage: list(task_ids) for stage, task_ids in STAGE_TASKS.items()
        }
    return {
        "full": full,
        "groups": ordered_groups,
        "tasks": task_selection,
        "modules": _maven_modules_for_groups(ordered_groups),
        "maven": any(group in MAVEN_GROUPS for group in ordered_groups),
        "docs": include_docs,
        "reason": "dependency-impact-map",
    }


def _task_ids_for_path(path: str, stage: str) -> list[str] | None:
    file_name = Path(path).name
    if stage == "m3":
        if path in M3_SHARED_HELPER_TASKS:
            return list(M3_SHARED_HELPER_TASKS[path])
        if path in M3_SCENARIO_TASKS:
            return list(M3_SCENARIO_TASKS[path])
        if path.startswith("testkit/go/"):
            return None
    if stage == "m4":
        if "/io/etcdhbase/core/lease/" in f"/{path}":
            return list(STAGE_TASKS["m4"])
        if "m4_lease" in file_name:
            return ["J40", "J41", "J42", "J43"]
        if ("/io/etcdhbase/core/watch/" in f"/{path}"
                or "m4_watch" in file_name):
            return ["J44", "J45", "J46", "J47"]
        return None
    if stage == "m5" and path in J57_SHARED_MANIFEST_SOURCES:
        return ["J57"]
    if stage == "m5" and path in M5_TEST_TASKS:
        return list(M5_TEST_TASKS[path])
    if stage == "m5" and path.startswith("testkit/cases/m5/") and file_name.endswith(".json"):
        task = file_name[:-5]
        if task in STAGE_TASKS["m5"]:
            return [task]
    return None


def _tasks_for_paths(
    paths: list[str], groups: list[str], additional_checks: dict[str, set[str]],
) -> dict[str, list[str]]:
    selected = {name: set(additional_checks.get(name, ())) for name in STAGE_TASKS}
    unmapped = {name: False for name in STAGE_TASKS}
    for stage in STAGE_TASKS:
        if stage not in groups:
            continue
        for path in paths:
            if path.lower().endswith(".md"):
                continue
            if stage not in (_groups_for_path(path) or ()):
                continue
            task_ids = _task_ids_for_path(path, stage)
            if task_ids is None:
                unmapped[stage] = True
                continue
            selected[stage].update(task_ids)
    for stage in STAGE_TASKS:
        if stage in groups and (unmapped[stage] or not selected[stage]):
            selected[stage].update(STAGE_TASKS[stage])
    _include_required_m5_tasks(selected["m5"])
    return {
        stage: [task for task in task_list if task in selected[stage]]
        for stage, task_list in STAGE_TASKS.items()
    }


def _include_required_m5_tasks(selected: set[str]) -> None:
    if "J56.2" in selected or "J56.3" in selected:
        selected.add("J56")
    if "J56.3" in selected:
        selected.add("J56.2")


def _maven_modules_for_groups(groups: list[str]) -> list[str]:
    modules = {module for group in groups for module in GROUP_MODULES[group]}
    return [module for module in ALL_MAVEN_MODULES if module in modules]


def git_changed_paths(base_sha: str, head_sha: str, root: Path = ROOT) -> list[str] | None:
    sha_pattern = re.compile(r"[0-9a-f]{40,64}")
    if not sha_pattern.fullmatch(base_sha) or not sha_pattern.fullmatch(head_sha):
        return None
    try:
        result = subprocess.run(
            ["git", "diff", "--name-only", "--no-renames", "-z", f"{base_sha}...{head_sha}"],
            cwd=root,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=False,
        )
    except OSError:
        return None
    if result.returncode != 0:
        return None
    return [os.fsdecode(path) for path in result.stdout.split(b"\0") if path]


def j57_status_units_only(root: Path, base: str, paths: list[str]) -> bool:
    # In J57.1's reactor, upstream dependencies cannot load Admin's classes.
    if paths != [J57_1_STANDALONE_COMMAND]:
        return False
    # Check the actual CI checkout as well as the PR diff. Keep the whole reactor
    # for changes introduced by a stale head, additions, deletions and type changes.
    if not single_modified_path(root, base, J57_1_STANDALONE_COMMAND):
        return False
    direct_test = "admin/src/test/java/io/etcdhbase/admin/backup/BackupStatusCommandTest.java"
    expected = {os.fsencode(f"HEAD:{source}") for source in (J57_1_STANDALONE_COMMAND, direct_test)}
    try:
        consumers = subprocess.run(
            ["git", "grep", "-l", "-z", "-F", "-w", "-e", "BackupStatusCommand",
             "-e", "BackupStatusCommandTest", "HEAD", "--",
             ":(glob)**/*.java", ":(glob)**/src/test/resources/**"],
            cwd=root, capture_output=True, check=True,
        ).stdout
    except (OSError, subprocess.CalledProcessError):
        return False
    return set(consumers.rstrip(b"\0").split(b"\0")) == expected


def j57_units_already_covered(root: Path, selection: dict[str, object]) -> bool:
    if "j57-backup" not in selection["groups"] or "admin" not in selection["modules"]:
        return False
    provider = unit_test_provider(selection["groups"])
    if provider not in {"j09", "shared-unit-tests"}:
        return False
    profiles = {"m0-public"} if provider == "j09" else set()
    try:
        return equivalent_unit_profiles(root, profiles)
    except (OSError, ParseError):
        return False


def _workflow_job_blocks(workflow: str) -> dict[str, str]:
    blocks = re.split(r"(?m)^  ([\w-]+):[ \t]*$", workflow.split("\njobs:\n", 1)[-1])
    return dict(zip(blocks[1::2], blocks[2::2]))


def watch_storage_audit_digest(root: Path) -> str:
    entries = subprocess.check_output(
        ["git", "ls-tree", "-r", "-z", "HEAD", "--", *WATCH_STORAGE_INPUTS], cwd=root,
    )
    workflow = (root / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    jobs = _workflow_job_blocks(workflow)
    definitions = [jobs[group].rstrip() for group in sorted(WATCH_STORAGE_GROUPS)]
    return hashlib.sha256(entries + json.dumps(definitions).encode("utf-8")).hexdigest()


def watch_storage_audit_matches(root: Path) -> bool:
    try:
        return watch_storage_audit_digest(root) == WATCH_STORAGE_AUDIT
    except (KeyError, OSError, subprocess.CalledProcessError):
        return False


def restrict_watch_fragmenter_storage(
    root: Path, base: str, head: str, selection: dict[str, object],
) -> None:
    if (selection["full"] is not True or git_changed_paths(base, head, root) != [WATCH_FRAGMENTER]
            or not single_modified_path(root, base, WATCH_FRAGMENTER) or not watch_storage_audit_matches(root)):
        return
    groups = [group for group in selection["groups"] if group not in WATCH_STORAGE_GROUPS]
    reason = WATCH_STORAGE_REASON
    selection.update(groups=groups, full=False, modules=_maven_modules_for_groups(groups), reason=reason)
    selection["changed_path_decisions"] = [{
        "path": WATCH_FRAGMENTER,
        "reason": reason,
        "checks": [check for group in groups
                   for check in ([f"{group}/{task}" for task in selection["tasks"][group]]
                                 if group in STAGE_TASKS else [group])],
    }]


def select_watch_rpc_task_units(root: Path, base: str, head: str, selection: dict[str, object]) -> None:
    if (selection["groups"] == ["m4"] and selection["tasks"]["m4"] == ["J46", "J47"]
            and not selection.get("focused_tests")
            and git_changed_paths(base, head, root) == [WATCH_RPC_IT]
            and single_modified_path(root, base, WATCH_RPC_IT)):
        selection.update(modules=[], reason=WATCH_RPC_TASK_UNITS_REASON)


def select_pr_checks(base_ref: str, paths: list[str] | None) -> list[str]:
    selected = list(MAIN_PR_CHECKS) if base_ref == "main" else []
    for check, patterns in PR_CHECK_PATHS.items():
        if check == "ci-focused-regression" and base_ref != "main":
            continue
        if paths is None or any(
            path == pattern
            or (pattern.endswith("/**") and path.startswith(pattern[:-2]))
            or (pattern == "**/pom.xml" and path.endswith("/pom.xml"))
            for path in paths for pattern in patterns
        ):
            selected.append(check)
    return selected


def classify_event(
    event_name: str,
    base_sha: str = "",
    head_sha: str = "",
    root: Path = ROOT,
    stage: str = "",
    final_task: str = "",
    candidate_sha: str = "",
) -> dict[str, object]:
    if event_name == "workflow_dispatch" or (event_name == "pull_request" and stage):
        selection = all_checks("stage-candidate", include_docs=True)
        selection.update({
            "stage": stage,
            "final_task": final_task,
            "candidate_sha": candidate_sha,
            "stage_valid": not stage_declaration_error(
                event_name, stage, final_task, candidate_sha, head_sha
            ),
        })
        return selection
    if event_name in {"push", "pull_request"}:
        selection = classify_candidate(base_sha, head_sha, root)
        if event_name == "pull_request":
            restrict_watch_fragmenter_storage(root, base_sha, head_sha, selection)
            select_watch_rpc_task_units(root, base_sha, head_sha, selection)
        if event_name == "pull_request" and selection["groups"] == ["j57-backup"]:
            paths = git_changed_paths(base_sha, head_sha, root)
            if paths and j57_status_units_only(root, base_sha, paths):
                selection["j57_status_units_only"] = True
        if event_name == "pull_request" and j57_units_already_covered(root, selection):
            selection["j57_units_already_covered"] = True
    elif event_name == "merge_group":
        paths = git_changed_paths(base_sha, head_sha, root)
        include_docs = any(path.lower().endswith(".md") for path in paths) if paths is not None else True
        selection = all_checks("merge-group", include_docs=include_docs)
    else:
        selection = all_checks("unsupported-event")
    selection.update({"stage": "", "final_task": "", "candidate_sha": ""})
    selection.setdefault("stage_valid", True)
    return selection


def git_checkout(root: Path) -> str:
    return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip()


def describe_changed_paths(root: Path, paths: list[str], covered: set[str]) -> list[dict[str, object]]:
    includes = MavenIncludes(root) if covered else None
    modules = maven_modules(root) if covered else set()
    decisions = []
    for path in paths:
        if path in covered:
            test = discover_test(root, path, modules)
            routes = sorted(includes.routes(test)) if test and includes else []
            reason = ("registered-integration-test" if routes else
                      "focused-unit-test" if test else "focused-test-source")
            checks = [f"{group}/{task}" if task else group for group, task in routes]
            decisions.append({"path": path, "reason": reason, "checks": checks})
            continue
        path_selection = classify_paths([path])
        checks = [
            check for group in path_selection["groups"]
            for check in (f"{group}/{task}" for task in path_selection["tasks"].get(group, []))
        ]
        checks.extend(group for group in path_selection["groups"] if group not in STAGE_TASKS)
        decisions.append({"path": path, "reason": path_selection["reason"], "checks": checks})
    return decisions


def classify_candidate(base_sha: str, head_sha: str, root: Path) -> dict[str, object]:
    paths = git_changed_paths(base_sha, head_sha, root)
    if paths is None:
        return all_checks("changed-path-diff-incomplete", include_docs=True)
    plan = plan_tests(root, paths, base_sha, head_sha)
    fallback_paths = (path for path in paths if path not in plan.covered)
    selection = classify_paths(fallback_paths, focused=bool(plan.tests), stage_checks=plan.stage_checks)
    config_changes = CONFIG_CONSUMER_GROUPS.keys() & set(paths)
    if config_changes and (len(paths) != 1 or not single_modified_path(root, base_sha, paths[0])):
        selection = all_checks("unverified-config-change", include_docs=selection["docs"])
    selection["changed_path_decisions"] = describe_changed_paths(root, paths, plan.covered)
    selection["packaged_tests"] = plan.packaged_tests
    selection["stage_tests"] = plan.stage_tests
    provider = unit_test_provider(selection["groups"])
    covered_modules = (set(ALL_MAVEN_MODULES) if provider == "j09" else
                       set(selection["modules"]) if provider in {"shared-unit-tests", "j57-backup"} else set())
    tests = [test for test in plan.tests
             if test["runner"] != "surefire" or test["module"] not in covered_modules]
    if J57_SHARED_MANIFEST_SOURCES.intersection(paths) and not any(
        (test["module"], test["runner"], test["classname"]) == J57_EXPORT_TEST for test in tests
    ):
        tests.append(dict(J57_EXPORT_TEST._asdict(), reason="backup-manifest-consumer"))
    if tests:
        selection["focused_tests"] = tests
        selection["focused_checkout"] = git_checkout(root)
        selection["maven"] = True
    return selection


def stage_declaration_error(
    event_name: str,
    stage: str,
    final_task: str,
    candidate_sha: str,
    head_sha: str,
) -> str:
    if event_name not in {"workflow_dispatch", "pull_request"}:
        return "stage declaration is only valid for stage acceptance events"
    try:
        manifest = _load_stage_manifest()
        declaration, blockers = STAGE_ACCEPTANCE.validate_manifest(manifest, stage)
    except (OSError, STAGE_ACCEPTANCE.StageAcceptanceError, json.JSONDecodeError) as error:
        return f"stage manifest is invalid: {error}"
    expected_task = declaration["final_task"]
    if final_task != expected_task:
        return f"{stage} must declare final task {expected_task}"
    if not re.fullmatch(r"[0-9a-f]{40,64}", candidate_sha):
        return "candidate SHA must be a full lowercase Git object ID"
    if candidate_sha != head_sha:
        return "candidate SHA does not match the event checkout"

    runner = declaration["runner"]
    if runner["status"] != "registered":
        return f"{stage} runner is unregistered: {runner['reason']}"
    task_blockers = [reason for reason in blockers if not reason.startswith("runner:")]
    if task_blockers:
        return f"{stage} required task evidence is incomplete: {'; '.join(task_blockers)}"
    for check in runner["checks"]:
        group = check["group"]
        if group not in WORKFLOW_GROUPS:
            return f"{stage} runner check group {group} is not registered"
        missing_tasks = [
            task for task in check["tasks"]
            if task not in WORKFLOW_TASK_REGISTRY.get(group, ())
        ]
        if missing_tasks:
            return f"{stage} runner tasks are not covered by {group}: {', '.join(missing_tasks)}"
    return ""


def _load_stage_manifest() -> dict[str, object]:
    manifest_path = ROOT / "docs/testing/stage-candidates/manifest.json"
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise STAGE_ACCEPTANCE.StageAcceptanceError("cannot read the registered stage manifest") from error
    if not isinstance(manifest, dict):
        raise STAGE_ACCEPTANCE.StageAcceptanceError("registered stage manifest is invalid")
    return manifest


def _stage_declaration(stage: str) -> dict[str, object] | None:
    try:
        manifest = _load_stage_manifest()
        _, _ = STAGE_ACCEPTANCE.validate_manifest(manifest, stage)
        return manifest["stages"][stage]
    except (KeyError, STAGE_ACCEPTANCE.StageAcceptanceError):
        return None


def validate_results(
    plan_result: str,
    selection: dict[str, object],
    statuses: dict[str, str],
    stage_error: str = "",
    event_name: str = "",
) -> list[str]:
    issues = []
    if event_name:
        gate_expected = "success" if event_name == "pull_request" else "skipped"
        gate_actual = statuses.get("stage-candidate-gate", "missing")
        if gate_actual != gate_expected:
            issues.append(
                f"stage-candidate-gate: expected {gate_expected}, received {gate_actual or 'missing'}"
            )
    if plan_result != "success":
        issues.insert(0, f"selection job: expected success, received {plan_result or 'missing'}")
        return issues

    groups = selection.get("groups")
    if not isinstance(groups, list) or any(group not in WORKFLOW_GROUPS for group in groups):
        return ["selection output contains an invalid group list"]
    if len(groups) != len(set(groups)):
        return ["selection output contains duplicate groups"]

    issues.extend(_validate_selection_metadata(selection, groups, stage_error))
    expected_full = groups == list(WORKFLOW_GROUPS)
    issues.extend(_validate_task_selection(selection, groups, expected_full))
    expected_docs = selection.get("docs")
    if not isinstance(expected_docs, bool):
        issues.append("selection docs flag is missing or invalid")

    issues.extend(_validate_result_statuses(groups, selection, statuses))
    if event_name:
        expected = "success" if selection.get("stage") == "M5" else "skipped"
        actual = statuses.get("m5-stage-aggregate", "missing")
        if actual != expected:
            issues.append(f"m5-stage-aggregate: expected {expected}, received {actual or 'missing'}")
    return issues


def _validate_selection_metadata(
    selection: dict[str, object], groups: list[str], stage_error: str
) -> list[str]:
    issues = []
    expected_full = groups == list(WORKFLOW_GROUPS)
    if selection.get("full") is not expected_full:
        issues.append("selection full flag does not match the selected validation groups")
    if selection.get("stage_valid") is not True or stage_error:
        issues.append(stage_error or "stage candidate declaration is invalid")

    tests = selection.get("focused_tests", [])
    expected_maven = any(group in MAVEN_GROUPS for group in groups) or bool(tests)
    if selection.get("maven") is not expected_maven:
        issues.append("selection Maven flag does not match the selected groups")
    task_units_only = selection.get("reason") == WATCH_RPC_TASK_UNITS_REASON
    task_selection = selection.get("tasks")
    if task_units_only and (
        groups != ["m4"] or not isinstance(task_selection, dict)
        or task_selection.get("m4") != ["J46", "J47"]
    ):
        issues.append("Watch RPC task unit tests require both J46 and J47")
    expected_modules = [] if task_units_only else _maven_modules_for_groups(groups)
    if selection.get("modules") != expected_modules:
        issues.append("shared unit-test module selection does not match the validation plan")
    tests = selection.get("focused_tests", [])
    if not valid_plan(tests) or any(test["module"] not in ALL_MAVEN_MODULES for test in tests):
        issues.append("focused test selection is missing, invalid, or duplicated")
    packaged = selection.get("packaged_tests", [])
    if not valid_plan(packaged):
        issues.append("packaged test selection is invalid")
    elif packaged and ("J56.3" not in selection.get("tasks", {}).get("m5", [])
                       or selection.get("workflow_packaged_tests") != packaged):
        issues.append("packaged test selection was not passed to the J56.3 runner")
    stage_tests = selection.get("stage_tests", [])
    if not valid_plan(stage_tests) or (stage_tests and selection.get("workflow_stage_tests") != stage_tests):
        issues.append("stage test selection was not passed to the specialized runner")
    if valid_plan(stage_tests) and stage_tests:
        modules = maven_modules(ROOT)
        includes = MavenIncludes(ROOT)
        selected_tasks = selection.get("tasks", {}).get("m5", [])
        for entry in stage_tests:
            path = f'{entry["module"]}/src/test/java/{entry["classname"].replace(".", "/")}.java'
            test = discover_test(ROOT, path, modules)
            routes = includes.routes(test) if test else set()
            if not any((group == "m5" and group in groups and task in selected_tasks)
                       or (group == "j36-proof" and group in groups) for group, task in routes):
                issues.append(f"stage test has no selected runner: {entry['classname']}")
    expected_checkout = selection.get("focused_checkout", "")
    if tests and (
        not re.fullmatch(r"[0-9a-f]{40,64}", expected_checkout)
        or expected_checkout != selection.get("workflow_checkout", expected_checkout)
    ):
        issues.append("focused test checkout does not match the workflow candidate")
    if (expected_checkout if tests else "") != selection.get("focused_verified_checkout", ""):
        issues.append("focused Maven evidence is missing or belongs to a different checkout")
    return issues


def _validate_task_selection(
    selection: dict[str, object], groups: list[str], expected_full: bool
) -> list[str]:
    task_selection = selection.get("tasks")
    if not isinstance(task_selection, dict):
        return ["selected task map is missing or invalid"]

    issues = []
    workflow_task_inputs = selection.get("workflow_task_inputs")
    if not isinstance(workflow_task_inputs, dict):
        issues.append("reusable workflow task inputs are missing or invalid")
    for stage, task_ids in STAGE_TASKS.items():
        _validate_stage_tasks(
            stage, task_selection, workflow_task_inputs, groups, task_ids, expected_full, issues
        )

    m5_tasks = task_selection.get("m5", [])
    if isinstance(m5_tasks, list):
        expanded_m5_tasks = set(m5_tasks)
        _include_required_m5_tasks(expanded_m5_tasks)
        if expanded_m5_tasks != set(m5_tasks):
            issues.append("M5 task selection omitted a required packaged-task prerequisite")
    return issues


def _validate_stage_tasks(
    stage: str,
    task_selection: dict[str, object],
    workflow_task_inputs: object,
    groups: list[str],
    task_ids: list[str],
    expected_full: bool,
    issues: list[str],
) -> None:
    selected_tasks = task_selection.get(stage)
    invalid = (
        not isinstance(selected_tasks, list)
        or any(task not in task_ids for task in selected_tasks)
        or len(selected_tasks) != len(set(selected_tasks))
    )
    if invalid:
        issues.append(f"{stage} task selection is missing, invalid, or duplicated")
        return
    if (stage in groups) != bool(selected_tasks):
        issues.append(f"{stage} task selection does not match the selected validation group")
    if expected_full and selected_tasks != task_ids:
        issues.append(f"full validation omitted one or more {stage} tasks")
    if (isinstance(workflow_task_inputs, dict)
            and workflow_task_inputs.get(stage) != selected_tasks):
        issues.append(
            f"{stage} reusable workflow task input does not match the selected task map"
        )


def _validate_result_statuses(
    groups: list[str], selection: dict[str, object], statuses: dict[str, str]
) -> list[str]:
    expected_maven = any(group in MAVEN_GROUPS for group in groups) or bool(selection.get("focused_tests"))
    expected_docs = selection.get("docs") is True
    required = {
        "maven-dependencies": expected_maven,
        "shared-unit-tests": (
            planned_unit_test_provider(selection) == "shared-unit-tests"
            or bool(selection.get("focused_tests"))
        ),
        "docs-validation": expected_docs,
    }
    required.update({group: group in groups for group in WORKFLOW_GROUPS})
    issues = []
    if "pr_checks" in selection:
        pr_checks = selection["pr_checks"]
        if not isinstance(pr_checks, list) or any(check not in PR_CHECKS for check in pr_checks):
            issues.append("invalid PR check selection")
        else:
            required.update({check: check in pr_checks for check in PR_CHECKS})
    for check_id, selected in required.items():
        expected = "success" if selected else "skipped"
        actual = statuses.get(check_id, "missing")
        if actual != expected:
            issues.append(f"{check_id}: expected {expected}, received {actual or 'missing'}")
    return issues


def unit_test_provider(groups: list[str]) -> str:
    """Identify which current-run check supplies complete Java unit-test coverage."""
    if "j09" in groups:
        return "j09"
    java_groups = MAVEN_GROUPS.intersection(groups)
    if java_groups == {"j57-backup"}:
        return "j57-backup"
    if java_groups:
        return "shared-unit-tests"
    return "none"


def planned_unit_test_provider(selection: dict[str, object]) -> str:
    if selection.get("reason") == WATCH_RPC_TASK_UNITS_REASON:
        return "m4-watch-tasks"
    return unit_test_provider(selection["groups"])


def _read_bool_environment(name: str) -> bool:
    value = os.environ.get(name)
    if value not in {"true", "false"}:
        raise ValueError(f"{name} must be true or false")
    return value == "true"


def _read_json_environment(name: str) -> object:
    try:
        return json.loads(os.environ.get(name, ""))
    except json.JSONDecodeError:
        return None


def _selection_from_environment() -> dict[str, object]:
    groups = json.loads(os.environ.get("SELECTED_GROUPS", ""))
    return {
        "groups": groups,
        "pr_checks": _read_json_environment("SELECTED_PR_CHECKS"),
        "reason": os.environ.get("SELECTION_REASON", ""),
        "full": _read_bool_environment("RUN_FULL"),
        "tasks": json.loads(os.environ.get("SELECTED_TASKS", "")),
        "modules": json.loads(os.environ.get("MAVEN_MODULES", "")),
        "workflow_task_inputs": {
            stage: _read_json_environment(f"{stage.upper()}_TASKS")
            for stage in STAGE_TASKS
        },
        "maven": _read_bool_environment("RUN_MAVEN"),
        "focused_tests": _read_json_environment("FOCUSED_TESTS"),
        "packaged_tests": _read_json_environment("PACKAGED_TESTS"),
        "stage_tests": _read_json_environment("STAGE_TESTS"),
        "workflow_stage_tests": _read_json_environment("WORKFLOW_STAGE_TESTS"),
        "focused_checkout": os.environ.get("FOCUSED_CHECKOUT", ""),
        "focused_verified_checkout": os.environ.get("FOCUSED_VERIFIED_CHECKOUT", ""),
        "workflow_checkout": os.environ.get("WORKFLOW_CHECKOUT_SHA", ""),
        "workflow_packaged_tests": _read_json_environment("WORKFLOW_PACKAGED_TESTS"),
        "docs": _read_bool_environment("RUN_DOCS"),
        "stage": os.environ.get("STAGE", ""),
        "final_task": os.environ.get("FINAL_TASK", ""),
        "candidate_sha": os.environ.get("CANDIDATE_SHA", ""),
        "stage_valid": _read_bool_environment("STAGE_VALID"),
    }


def _statuses_from_environment() -> dict[str, str]:
    statuses = {
        "maven-dependencies": os.environ.get("MAVEN_RESULT", ""),
        "shared-unit-tests": os.environ.get("SHARED_UNIT_TESTS_RESULT", ""),
        "docs-validation": os.environ.get("DOCS_RESULT", ""),
        "stage-candidate-gate": os.environ.get("STAGE_CANDIDATE_GATE_RESULT", ""),
        "m5-stage-aggregate": os.environ.get("RESULT_M5_STAGE_AGGREGATE", ""),
    }
    for group in (*WORKFLOW_GROUPS, *PR_CHECKS):
        env_name = "RESULT_" + re.sub(r"[^A-Za-z0-9]+", "_", group).upper()
        statuses[group] = os.environ.get(env_name, "")
    return statuses


def _stage_error_from_environment(event_name: str, selection: dict[str, object]) -> str:
    if event_name == "workflow_dispatch":
        return stage_declaration_error(
            event_name,
            str(selection["stage"]),
            str(selection["final_task"]),
            str(selection["candidate_sha"]),
            os.environ.get("HEAD_SHA", ""),
        )
    if event_name == "pull_request" and selection["stage"]:
        return stage_declaration_error(
            event_name, str(selection["stage"]), str(selection["final_task"]),
            str(selection["candidate_sha"]), os.environ.get("HEAD_SHA", ""))
    if any(selection[name] for name in ("stage", "final_task", "candidate_sha")):
        return "non-dispatch event contains a stage candidate declaration"
    return ""


def _write_result_stage_evidence(
    event_name: str, selection: dict[str, object], statuses: dict[str, str], issues: list[str]
) -> None:
    if event_name != "workflow_dispatch" and not (event_name == "pull_request" and selection["stage"]):
        return
    write_stage_evidence(selection, statuses, Path(".artifacts/ci-impact/stage-candidate.json"),
                         status="blocked" if issues else "passed", errors=issues)


def check_results_from_environment() -> int:
    try:
        selection = _selection_from_environment()
    except (json.JSONDecodeError, ValueError) as exc:
        print(f"invalid CI selection output: {exc}", file=sys.stderr)
        return 1

    statuses = _statuses_from_environment()
    event_name = os.environ.get("EVENT_NAME", "")
    stage_error = _stage_error_from_environment(event_name, selection)
    issues = validate_results(os.environ.get("PLAN_RESULT", ""), selection, statuses, stage_error, event_name)
    if selection["reason"] in WATCH_SCOPED_REASONS:
        verified = classify_event(
            event_name, os.environ.get("BASE_SHA", ""), os.environ.get("HEAD_SHA", ""),
            stage=selection["stage"], final_task=selection["final_task"], candidate_sha=selection["candidate_sha"],
        )
        if any(verified[key] != selection[key] for key in ("reason", "groups", "tasks", "modules")):
            issues.append("scoped Watch plan differs from the plan for the actual checkout")
    for check_id, status in statuses.items():
        print(f"{check_id}: {status or 'missing'}")
    if issues:
        for issue in issues:
            print(f"ERROR: {issue}", file=sys.stderr)
        _write_result_stage_evidence(event_name, selection, statuses, issues)
        return 1
    print("all selected validation groups succeeded; unselected groups were skipped")
    _write_result_stage_evidence(event_name, selection, statuses, issues)
    return 0


def write_stage_evidence(
    selection: dict[str, object], statuses: dict[str, str], output_path: Path,
    status: str, errors: list[str],
) -> None:
    stage = str(selection["stage"])
    final_task = str(selection["final_task"])
    candidate_sha = str(selection["candidate_sha"])
    run_id = os.environ.get("GITHUB_RUN_ID", "")
    repository = os.environ.get("GITHUB_REPOSITORY", "")
    server_url = os.environ.get("GITHUB_SERVER_URL", "")
    evidence = {
        "schema": "etcd-hbase-ci-stage-candidate/v1",
        "status": status,
        "summary_errors": errors,
        "stage": stage,
        "final_task": final_task,
        "stage_required_tasks": _stage_required_tasks(stage),
        "candidate_sha": candidate_sha,
        "full": selection["full"],
        "groups": selection["groups"],
        "tasks": selection["tasks"],
        "modules": selection["modules"],
        "unit_test_provider": unit_test_provider(selection["groups"]),
        "focused_tests": selection.get("focused_tests", []),
        "focused_checkout": selection.get("focused_checkout", ""),
        "statuses": statuses,
        "production_only": _stage_production_exceptions(stage),
        "run_id": run_id,
        "run_attempt": os.environ.get("GITHUB_RUN_ATTEMPT", ""),
        "repository": repository,
        "run_url": f"{server_url}/{repository}/actions/runs/{run_id}",
    }
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(evidence, sort_keys=True, indent=2) + "\n", encoding="utf-8")


def _stage_production_exceptions(stage: str) -> list[dict[str, object]]:
    declaration = _stage_declaration(stage)
    if declaration is None:
        return []
    exceptions = declaration.get("production_only", [])
    return exceptions if isinstance(exceptions, list) else []


def _stage_required_tasks(stage: str) -> list[str]:
    declaration = _stage_declaration(stage)
    if declaration is None:
        return []
    required_tasks = declaration.get("required_tasks", [])
    return required_tasks if isinstance(required_tasks, list) else []


def run_shared_unit_tests(modules: list[str]) -> int:
    if not modules or any(module not in ALL_MAVEN_MODULES for module in modules):
        print("shared unit-test module selection is empty or invalid", file=sys.stderr)
        return 2
    command = [
        str(ROOT / "scripts/dev/mvn21.sh"), "-B", "-ntp", "-pl", ",".join(modules),
        "-am", "-DskipITs", "test",
    ]
    try:
        result = subprocess.run(command, cwd=ROOT, check=False)
    except OSError as exc:
        print(f"cannot start shared unit-test command: {exc}", file=sys.stderr)
        return 2
    return result.returncode


def write_github_outputs(selection: dict[str, object], output_path: Path) -> None:
    provider = planned_unit_test_provider(selection)
    values = {
        "groups": json.dumps(selection["groups"], separators=(",", ":")),
        "pr_checks": json.dumps(selection.get("pr_checks", []), separators=(",", ":")),
        "tasks": json.dumps(selection["tasks"], separators=(",", ":")),
        "m3_tasks": json.dumps(selection["tasks"]["m3"], separators=(",", ":")),
        "m4_tasks": json.dumps(selection["tasks"]["m4"], separators=(",", ":")),
        "m5_tasks": json.dumps(selection["tasks"]["m5"], separators=(",", ":")),
        "modules": json.dumps(selection["modules"], separators=(",", ":")),
        "unit_test_provider": provider,
        "expected_shared_unit_result": (
            "success"
            if provider == "shared-unit-tests" or selection.get("focused_tests")
            else "skipped"
        ),
        "focused_tests": json.dumps(selection.get("focused_tests", []), separators=(",", ":")),
        "packaged_tests": json.dumps(selection.get("packaged_tests", []), separators=(",", ":")),
        "stage_tests": json.dumps(selection.get("stage_tests", []), separators=(",", ":")),
        "focused_checkout": str(selection.get("focused_checkout", "")),
        "full": str(selection["full"]).lower(),
        "maven": str(selection["maven"]).lower(),
        "docs": str(selection["docs"]).lower(),
        "reason": str(selection["reason"]),
        "stage": str(selection.get("stage", "")),
        "final_task": str(selection.get("final_task", "")),
        "candidate_sha": str(selection.get("candidate_sha", "")),
        "stage_valid": str(selection.get("stage_valid", True)).lower(),
        "j57_status_units_only": str(selection.get("j57_status_units_only", False)).lower(),
        "j57_units_already_covered": str(selection.get("j57_units_already_covered", False)).lower(),
    }
    with output_path.open("a", encoding="utf-8") as output:
        for name, value in values.items():
            delimiter = f"CI_IMPACT_{uuid.uuid4().hex}"
            while delimiter in value:
                delimiter = f"CI_IMPACT_{uuid.uuid4().hex}"
            output.write(f"{name}<<{delimiter}\n{value}\n{delimiter}\n")

    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary_path:
        groups = ", ".join(selection["groups"]) or "无代码验证组"
        summary = (
            "## CI 影响范围选择\n\n"
            f"- 选择原因：`{selection['reason']}`\n"
            f"- 完整回归：`{str(selection['full']).lower()}`\n"
            f"- 验证组：{groups}\n"
            f"- Maven 公共准备：`{str(selection['maven']).lower()}`\n"
            f"- Java 单测执行安排：`{provider}`\n"
            f"- 文档校验：`{str(selection['docs']).lower()}`\n"
        )
        with Path(summary_path).open("a", encoding="utf-8") as output:
            output.write(summary)
            if selection.get("j57_status_units_only"):
                output.write("- J57.1 定向单测：`BackupStatusCommandTest`\n")
            if selection.get("j57_units_already_covered"):
                output.write(f"- J57.1 单测由 `{provider}` 执行，J57.1 仍验证真实打包 CLI。\n")
            tests = selection.get("focused_tests", [])
            if tests:
                output.write(f"- 定向测试 checkout：`{selection['focused_checkout']}`\n\n")
                for test in tests:
                    output.write(
                        f"- `{test['module']}` · `{test['runner']}` · "
                        f"`{test['classname']}` · {test['reason']}\n"
                    )


            decisions = selection.get("changed_path_decisions", [])
            if decisions:
                output.write("\n### 文件触发依据\n\n")
                for decision in decisions[:200]:
                    path = html.escape(json.dumps(decision["path"], ensure_ascii=True))
                    checks = ", ".join(decision["checks"]) or "见本轮定向计划"
                    output.write(f'- <code>{path}</code> · {decision["reason"]} · {checks}\n')
                if len(decisions) > 200:
                    output.write("\n完整文件清单可通过选择器的 `--print-selection` 查看。\n")


def run_focused_tests(base: str, head: str, output_path: Path) -> int:
    try:
        selection = classify_candidate(base, head, ROOT)
        tests = selection.get("focused_tests", [])
        checkout = selection.get("focused_checkout", "")
        if not tests or not valid_plan(tests):
            raise ValueError("focused Maven test plan is empty or invalid")
        if tests != json.loads(os.environ.get("FOCUSED_TESTS", "")):
            raise ValueError("focused tests differ from the planned tests")
        if checkout != os.environ.get("FOCUSED_CHECKOUT"):
            raise ValueError("focused Maven checkout differs from the planned checkout")

        subprocess.run(["git", "diff", "--quiet", "HEAD", "--"], cwd=ROOT, check=True)
        subprocess.run(maven_command(ROOT, tests), cwd=ROOT, check=True)
        subprocess.run(["git", "diff", "--quiet", checkout, "--"], cwd=ROOT, check=True)
        if git_checkout(ROOT) != checkout:
            raise ValueError("focused Maven checkout changed during verification")
        require_reports(ROOT, tests)
    except (OSError, ValueError, subprocess.CalledProcessError) as exc:
        print(f"focused Maven validation failed: {exc}", file=sys.stderr)
        return 1

    with output_path.open("a", encoding="utf-8") as output:
        output.write(f"verified_checkout={checkout}\n")
    print(f"verified {len(tests)} selected Maven suites at {checkout}")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--event", help="GitHub event name")
    parser.add_argument("--base-ref", default="main", help="target branch for pull_request")
    parser.add_argument("--base", default="", help="base commit SHA for pull_request")
    parser.add_argument("--head", default="", help="head commit SHA for pull_request")
    parser.add_argument("--stage", default="", help="stage name for workflow_dispatch")
    parser.add_argument("--final-task", default="", help="stage final task declaration")
    parser.add_argument("--candidate-sha", default="", help="full candidate commit SHA")
    parser.add_argument("--modules-json", default="", help="shared unit-test modules from CI selection")
    parser.add_argument("--output", type=Path, help="GITHUB_OUTPUT path")
    parser.add_argument("--print-selection", action="store_true",
                        help="print the selection without writing GitHub outputs")
    parser.add_argument("--check-results", action="store_true", help="validate workflow job results")
    parser.add_argument("--run-shared-unit-tests", action="store_true",
                        help="run shared unit tests for the selected validation groups")
    parser.add_argument("--run-focused-tests", action="store_true",
                        help="run and verify the exact Maven suites selected for the candidate")
    arguments = parser.parse_args()

    if arguments.run_focused_tests:
        if not arguments.output:
            parser.error("--output is required with --run-focused-tests")
        return run_focused_tests(arguments.base, arguments.head, arguments.output)
    if arguments.check_results:
        return check_results_from_environment()
    if arguments.run_shared_unit_tests:
        if not arguments.event:
            parser.error("--event is required with --run-shared-unit-tests")
        selection = classify_event(
            arguments.event, arguments.base, arguments.head,
            stage=arguments.stage, final_task=arguments.final_task,
            candidate_sha=arguments.candidate_sha,
        )
        if not selection["maven"]:
            print("no Maven validation groups are selected")
            return 0
        if arguments.modules_json:
            try:
                supplied_modules = json.loads(arguments.modules_json)
            except json.JSONDecodeError as exc:
                print(f"invalid shared unit-test module selection: {exc}", file=sys.stderr)
                return 2
            if supplied_modules != selection["modules"]:
                print("shared unit-test modules differ from the changed-path selection", file=sys.stderr)
                return 2
        return run_shared_unit_tests(selection["modules"])
    if not arguments.event or (not arguments.print_selection and not arguments.output):
        parser.error("--event and --output are required unless printing or checking results")

    if arguments.event == "pull_request" and arguments.base_ref != "main":
        selection = {
            "full": False,
            "groups": [],
            "tasks": {name: [] for name in STAGE_TASKS},
            "modules": [],
            "maven": False,
            "docs": False,
            "reason": "non-main-pull-request",
        }
    else:
        selection = classify_event(
            arguments.event,
            arguments.base,
            arguments.head,
            stage=arguments.stage,
            final_task=arguments.final_task,
            candidate_sha=arguments.candidate_sha,
        )
    if arguments.event == "pull_request":
        selection["pr_checks"] = select_pr_checks(
            arguments.base_ref, git_changed_paths(arguments.base, arguments.head)
        )
    if arguments.print_selection:
        print(json.dumps(selection, ensure_ascii=True, sort_keys=True))
        return 0
    write_github_outputs(selection, arguments.output)
    print(json.dumps(selection, ensure_ascii=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
