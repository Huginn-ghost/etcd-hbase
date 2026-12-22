#!/usr/bin/env python3
"""Produce aggregate evidence using the existing public M5 task runner."""

import json
import os
from pathlib import Path
import re
import shutil
import subprocess

from m5_profile_registry import maven_suites


ROOT = Path(__file__).resolve().parents[2]


def identity():
    fields = {
        "task": "M5_TASK_ID", "profile": "M5_PROFILE_ID", "run_id": "M5_RUN_ID",
        "source_commit": "M5_SOURCE_COMMIT", "selector": "M5_SELECTOR",
    }
    values = {field: os.environ[variable] for field, variable in fields.items()}
    if any(not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", value)
           for value in values.values()):
        raise ValueError("invalid M5 Maven profile identity")
    return values


def verify_task_evidence(task_root, binding, tree):
    run = json.loads((task_root / "run.json").read_bytes())
    source = run["source"]
    if (run["task"] != binding["task"] or run["status"] != "passed"
            or source["head"] != binding["source_commit"] or source["tree"] != tree
            or not source["working_tree_clean"] or run["test_counts"]["tests"] <= 0):
        raise ValueError("public M5 task did not produce passing evidence for this candidate")


def main():
    binding = identity()
    task = binding["task"]
    profile_root = Path(os.environ["M5_PROFILE_ROOT"])
    suites = maven_suites(ROOT, task)
    registry = json.loads((ROOT / "testkit/cases/m5-cases.json").read_bytes())
    declaration = next(item for item in registry["tasks"] if item["id"] == task)
    profile = next(item for item in declaration["profiles"] if item["id"] == binding["profile"])
    if profile.get("source") != "public-maven-task" or profile["selector"] != binding["selector"]:
        raise ValueError("M5 Maven producer must match the committed profile")
    properties = {
        "m5.run.id": binding["run_id"], "m5.source.commit": binding["source_commit"],
        "m5.task.id": task, "m5.profile.id": binding["profile"], "m5.selector": binding["selector"],
    }
    environment = os.environ.copy()
    options = " ".join(f"-D{name}={value}" for name, value in properties.items())
    environment["JAVA_TOOL_OPTIONS"] = f"{environment.get('JAVA_TOOL_OPTIONS', '')} {options}"
    task_root = profile_root / "public-task"
    subprocess.run([
        str(ROOT / "scripts/verify/m5.sh"), "--scope", "public", "--task", task,
        "--artifact-root", str(task_root),
    ], cwd=ROOT, env=environment, check=True)
    verify_task_evidence(task_root, binding, os.environ["M5_SOURCE_TREE"])
    for suite in suites:
        relative = suite["path"]
        destination = profile_root / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(task_root / relative, destination)
    result = {
        "schema": "etcd-hbase-m5-result/v1", **binding, "status": "passed",
        "requirements": profile["requirements"],
    }
    (profile_root / "result.json").write_text(json.dumps(result, sort_keys=True) + "\n")


if __name__ == "__main__":
    main()
