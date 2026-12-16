"""Read existing stage evidence requirements to route indexed integration suites."""

from __future__ import annotations

from collections import defaultdict
import json
from pathlib import Path
import runpy


def load_json(path: Path) -> dict:
    with path.open(encoding="utf-8") as stream:
        return json.load(stream)


def add_json_suites(
    routes: dict[str, set[tuple[str, str]]], tasks: list[dict], group: str, key: str,
) -> None:
    for task in tasks:
        for suite in task.get(key, ()):
            if suite["kind"] == "failsafe":
                routes[suite["class"]].add((group, task.get("task", task.get("id"))))


def integration_routes(root: Path) -> dict[str, set[tuple[str, str]]]:
    routes = defaultdict(set)
    cases = root / "testkit/cases"
    m4 = cases / "m4-cases.json"
    if m4.is_file():
        add_json_suites(routes, load_json(m4)["tasks"], "m4", "maven_tests")
    m5 = [load_json(path) for path in sorted((cases / "m5").glob("J*.json"))]
    add_json_suites(routes, [task for task in m5 if task.get("status") == "executable"], "m5", "tests")
    checks = root / "scripts/verify"
    m3 = checks / "m3-report.py"
    if m3.is_file():
        for task, requirements in runpy.run_path(str(m3))["RUN_TASKS"].items():
            for suite in requirements["integration"]:
                routes[suite].add(("m3", task))
    j36 = checks / "j36-proof-report.py"
    if j36.is_file():
        for suite in runpy.run_path(str(j36))["INTEGRATION"]:
            routes[suite].add(("j36-proof", ""))
    return routes
