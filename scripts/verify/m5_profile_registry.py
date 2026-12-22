"""Resolve aggregate Maven profiles from the existing public task selectors."""

import json
from pathlib import Path


MAVEN_PRODUCER = "scripts/verify/m5-maven-profile.py"
MAVEN_TASKS = frozenset({"J50", "J51", "J52", "J53", "J54", "J55", "J57"})


def maven_selector_path(task):
    if task not in MAVEN_TASKS:
        raise ValueError(f"{task} has no aggregate Maven producer")
    return "scripts/verify/j57-task.json" if task == "J57" else f"testkit/cases/m5/{task}.json"



def profile_selector_path(task_id, profile):
    if (profile["producer"] or {}).get("path") == MAVEN_PRODUCER:
        return maven_selector_path(task_id)
    return f"testkit/cases/m5-stage-selectors/{task_id}.json"


def task_selector_path(registry, task_id):
    task = next(item for item in registry["tasks"] if item["id"] == task_id)
    if not task["profiles"]:
        return f"testkit/cases/m5-stage-selectors/{task_id}.json"
    paths = {profile_selector_path(task_id, profile) for profile in task["profiles"]}
    if len(paths) != 1:
        raise ValueError(f"{task_id} aggregate profiles must share one selector source")
    return paths.pop()


def maven_suites(root, task):
    source = json.loads((Path(root) / maven_selector_path(task)).read_bytes())
    if (source.get("schema") != "etcd-hbase-m5-task/v1" or source.get("task") != task
            or source.get("status") != "executable" or source.get("scope") != "public"):
        raise ValueError(f"{task} public Maven selector is invalid")
    return [
        {
            "name": entry["class"],
            "path": f"reports/{entry['module']}/{entry['kind']}/TEST-{entry['class']}.xml",
            "tests": entry["methods"],
        }
        for entry in source["tests"]
    ]


def expand_maven_profiles(root, registry):
    for task in registry["tasks"]:
        profiles = task["profiles"]
        for index, profile in enumerate(profiles):
            if profile.get("source") != "public-maven-task":
                continue
            if set(profile) != {"source", "id", "selector", "requirements"}:
                raise ValueError("aggregate Maven profile contains unsupported fields")
            profiles[index] = {
                "id": profile["id"], "selector": profile["selector"],
                "requirements": profile["requirements"],
                "producer": {"path": MAVEN_PRODUCER, "args": [], "timeout_seconds": 5400},
                "suites": maven_suites(root, task["id"]),
                "artifacts": [{"path": "result.json", "kind": "m5-result"}],
                "image": None,
            }
    return registry
