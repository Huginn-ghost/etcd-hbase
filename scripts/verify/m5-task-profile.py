#!/usr/bin/env python3
"""Produce aggregate evidence by running the committed public task checks."""

import argparse
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys

from m5_profile_registry import (
    CACHE_SUITE, CACHE_TEST, DEVELOPMENT_SUITE, DEVELOPMENT_TEST, PROVIDER_SUITE,
    RUNTIME_TASKS, maven_suites, profile_suites,
)


ROOT = Path(__file__).resolve().parents[2]


def identity():
    fields = {
        "task": "M5_TASK_ID", "profile": "M5_PROFILE_ID", "run_id": "M5_RUN_ID",
        "source_commit": "M5_SOURCE_COMMIT", "selector": "M5_SELECTOR",
    }
    values = {field: os.environ[variable] for field, variable in fields.items()}
    if any(not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", value)
           for value in values.values()):
        raise ValueError("invalid M5 profile identity")
    return values


def run_public_task(task, root, binding, environment, package=None):
    command = [
        str(ROOT / "scripts/verify/m5.sh"), "--scope", "public", "--task", task,
        "--artifact-root", str(root),
    ]
    if package is not None:
        command.extend(["--j56-package-root", str(package)])
    subprocess.run(command, cwd=ROOT, env=environment, check=True)
    run = json.loads((root / "run.json").read_bytes())
    source = run["source"]
    if (run["task"] != task or run["status"] != "passed"
            or source["head"] != binding["source_commit"] or source["tree"] != os.environ["M5_SOURCE_TREE"]
            or not source["working_tree_clean"]):
        raise ValueError(f"{task} public verification did not pass for this candidate")
    if task != "J56" and run["test_counts"]["tests"] <= 0:
        raise ValueError(f"{task} public verification executed no tests")


def copy_report(source, destination):
    destination.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(source, destination)


def produce_maven(root, binding, environment):
    task = binding["task"]
    task_root = root / "public-task"
    run_public_task(task, task_root, binding, environment)
    for suite in maven_suites(ROOT, task):
        path = suite["path"]
        copy_report(task_root / path, root / path)


def produce_cache_rotation(root, _binding, environment):
    subprocess.run([
        str(ROOT / "scripts/dev/mvn21.sh"), "-B", "-ntp", "-pl", "server", "-am", "clean", "verify",
        "-Pm5-j51-public", "-Dtest=NoUnitTestsInJ51CacheProfile",
        "-Dsurefire.failIfNoSpecifiedTests=false", "-Dfailsafe.failIfNoSpecifiedTests=false",
        f"-Dit.test={CACHE_SUITE}#{CACHE_TEST}",
    ], cwd=ROOT, env=environment, check=True)
    relative = f"TEST-{CACHE_SUITE}.xml"
    copy_report(ROOT / "server/target/failsafe-reports" / relative, root / "reports" / relative)


def produce_development_quickstart(root, environment):
    binary = root / "etcdctl"
    subprocess.run([
        str(ROOT / "scripts/dev/go-j03.sh"), "-C", "testkit/etcdctl", "build",
        "-o", str(binary), "go.etcd.io/etcd/etcdctl/v3",
    ], cwd=ROOT, env=environment, check=True)
    subprocess.run([
        str(ROOT / "scripts/dev/mvn21.sh"), "-B", "-ntp", "-pl", "server", "-am", "clean", "verify",
        "-Pm5-j51-public", "-Dtest=NoUnitTestsForDevelopmentQuickstart",
        "-Dsurefire.failIfNoSpecifiedTests=false", "-Dfailsafe.failIfNoSpecifiedTests=false",
        f"-Dit.test={DEVELOPMENT_SUITE}#{DEVELOPMENT_TEST}",
    ], cwd=ROOT, env={**environment, "ETCDCTL_BIN": str(binary)}, check=True)
    relative = f"TEST-{DEVELOPMENT_SUITE}.xml"
    copy_report(ROOT / "server/target/failsafe-reports" / relative, root / "development" / relative)


def produce_runtime(root, binding, environment):
    package = root / "runtime-package"
    run_public_task("J56", package, binding, environment)
    for task in RUNTIME_TASKS:
        task_root = root / f"public-{task.lower()}"
        run_public_task(task, task_root, binding, environment, package=package)
        for suite in maven_suites(ROOT, task):
            path = suite["path"]
            copy_report(task_root / path, root / task / path)
    produce_development_quickstart(root, environment)


def produce_provider(root, _binding, environment):
    run_root = root / "provider-isolation"
    subprocess.run([
        sys.executable, str(ROOT / "scripts/verify/j58-default-isolation.py"),
        "--mode", "full", "--artifact-root", str(run_root),
    ], cwd=ROOT, env=environment, check=True)
    relative = f"TEST-{PROVIDER_SUITE}.xml"
    copy_report(
        ROOT / "examples/extensions/minimal-provider/consumer/target/surefire-reports" / relative,
        root / "reports" / relative,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    producers = {
        "public-maven-task": produce_maven,
        "public-cache-rotation": produce_cache_rotation,
        "public-packaged-runtime": produce_runtime,
        "public-provider": produce_provider,
    }
    parser.add_argument("source", choices=producers)
    args = parser.parse_args()
    binding = identity()
    task = binding["task"]
    profile_root = Path(os.environ["M5_PROFILE_ROOT"])
    profile_suites(ROOT, task, args.source)
    registry = json.loads((ROOT / "testkit/cases/m5-cases.json").read_bytes())
    declaration = next(item for item in registry["tasks"] if item["id"] == task)
    profile = next(item for item in declaration["profiles"] if item["id"] == binding["profile"])
    if profile.get("source") != args.source or profile["selector"] != binding["selector"]:
        raise ValueError("M5 producer must match the committed profile")
    properties = {
        "m5.run.id": binding["run_id"], "m5.source.commit": binding["source_commit"],
        "m5.task.id": task, "m5.profile.id": binding["profile"], "m5.selector": binding["selector"],
    }
    environment = os.environ.copy()
    options = " ".join(f"-D{name}={value}" for name, value in properties.items())
    environment["JAVA_TOOL_OPTIONS"] = f"{environment.get('JAVA_TOOL_OPTIONS', '')} {options}"
    producers[args.source](profile_root, binding, environment)
    result = {
        "schema": "etcd-hbase-m5-result/v1", **binding, "status": "passed",
        "requirements": profile["requirements"],
    }
    (profile_root / "result.json").write_text(json.dumps(result, sort_keys=True) + "\n")


if __name__ == "__main__":
    main()
