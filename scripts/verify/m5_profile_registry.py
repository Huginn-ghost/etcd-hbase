"""Resolve aggregate profiles from the existing public task selectors."""

import json
from pathlib import Path


PROFILE_PRODUCER = "scripts/verify/m5-task-profile.py"
MAVEN_TASKS = frozenset({"J50", "J51", "J52", "J53", "J54", "J55", "J57"})
RUNTIME_TASKS = ("J56.2", "J56.3")
CACHE_SUITE = "io.etcdhbase.server.M5AuthenticateGatewayProcessIT"
CACHE_TEST = "warmedCachesOnBothRuntimesRejectThePreviousCredentialGeneration"
DEVELOPMENT_SUITE = "io.etcdhbase.server.J59DevelopmentQuickstartEvidence"
DEVELOPMENT_TEST = "developmentQuickstartInitializesAndServesPinnedEtcdctlPutAndGet"
PROVIDER_SUITE = "io.etcdhbase.example.minimal.MinimalProviderTckTest"
PROVIDER_TEST = "packagedProviderLoadsInForkedJvmAndPassesTckWithSecureHBase"


def public_task_path(task):
    return "scripts/verify/j57-task.json" if task == "J57" else f"testkit/cases/m5/{task}.json"


def profile_selector_path(task_id, profile):
    if (profile["producer"] or {}).get("args") in (["public-maven-task"], ["public-cache-rotation"]):
        if task_id not in MAVEN_TASKS:
            raise ValueError(f"{task_id} has no aggregate Maven producer")
        return public_task_path(task_id)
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
    selector = Path(root)
    for component in Path(public_task_path(task)).parts:
        selector = selector / component
        if selector.is_symlink():
            raise ValueError(f"{task} public Maven selector is linked")
    source = json.loads(selector.read_bytes())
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


def runtime_suites(root):
    return [
        {**suite, "name": f"{task}/{suite['name']}", "report_name": suite["name"],
         "path": f"{task}/{suite['path']}"}
        for task in RUNTIME_TASKS for suite in maven_suites(root, task)
    ] + [{
        "name": DEVELOPMENT_SUITE, "path": f"development/TEST-{DEVELOPMENT_SUITE}.xml",
        "tests": [DEVELOPMENT_TEST],
    }]


def provider_suites():
    return [{
        "name": PROVIDER_SUITE, "path": f"reports/TEST-{PROVIDER_SUITE}.xml",
        "tests": [PROVIDER_TEST],
    }]


def profile_suites(root, task, source):
    if source == "public-maven-task" and task in MAVEN_TASKS:
        return maven_suites(root, task)
    if source == "public-cache-rotation" and task == "J51":
        return [{
            "name": CACHE_SUITE, "path": f"reports/TEST-{CACHE_SUITE}.xml",
            "tests": [CACHE_TEST],
        }]
    if source == "public-packaged-runtime" and task == "J56":
        return runtime_suites(root)
    if source == "public-provider" and task == "J58":
        return provider_suites()
    raise ValueError(f"{task} has an unsupported aggregate profile source: {source}")


def expand_public_profiles(root, registry):
    for task in registry["tasks"]:
        profiles = task["profiles"]
        for index, profile in enumerate(profiles):
            if "source" not in profile:
                continue
            if set(profile) != {"source", "id", "selector", "requirements"}:
                raise ValueError("public task profile contains unsupported fields")
            source = profile["source"]
            profiles[index] = {
                "id": profile["id"], "selector": profile["selector"],
                "requirements": profile["requirements"],
                "producer": {"path": PROFILE_PRODUCER, "args": [source], "timeout_seconds": 10800},
                "suites": profile_suites(root, task["id"], source),
                "artifacts": [{"path": "result.json", "kind": "m5-result"}],
                "image": None,
            }
    return registry
