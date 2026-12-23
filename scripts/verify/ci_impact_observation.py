#!/usr/bin/env python3
"""Show the active PR plan and dependency-index candidates without changing CI gates."""

from __future__ import annotations

import argparse
from collections import defaultdict
import json
from pathlib import Path
import re
import subprocess

from ci_focused_tests import TEST_PATH, discover_test, maven_modules
from ci_impact import ROOT, classify_event, classify_paths, git_changed_paths, git_checkout
from ci_stage_runners import integration_routes
from ci_test_index import MAX_INDEX_BYTES, SCHEMA


PRODUCTION_JAVA = re.compile(r"[a-z][a-z0-9-]*/src/main/java/[\w$/]+\.java")


def read_index(path: Path | None, expected_sha: str) -> tuple[dict[str, list[str]], str]:
    if path is None:
        return {}, "not-supplied"
    try:
        with path.open("rb") as stream:
            contents = stream.read(MAX_INDEX_BYTES + 1)
        if len(contents) > MAX_INDEX_BYTES:
            return {}, "too-large"
        index = json.loads(contents)
    except (OSError, ValueError):
        return {}, "unreadable"
    if (not isinstance(index, dict) or index.get("schema") != SCHEMA
            or index.get("kind") != "dependencies" or index.get("checkout") != expected_sha):
        return {}, "wrong-version-or-checkout"
    sources = index.get("sources")
    if not isinstance(sources, dict) or not all(
        (PRODUCTION_JAVA.fullmatch(source) or TEST_PATH.fullmatch(source)) and isinstance(tests, list)
        and all(isinstance(test, str) and TEST_PATH.fullmatch(test) for test in tests)
        for source, tests in sources.items()
    ):
        return {}, "invalid-map"
    return sources, "loaded"


def explain_paths(root: Path, paths: list[str], base_index: dict, checkout_index: dict) -> dict:
    modules = maven_modules(root)
    indexed_tests = defaultdict(set)
    changed_paths = []
    unindexed_paths = []
    missing_tests = set()
    for path in paths:
        active = classify_paths([path])
        changed_paths.append({
            "path": path,
            "path_rule": active["reason"],
            "path_rule_groups": active["groups"],
        })
        if not (PRODUCTION_JAVA.fullmatch(path) or TEST_PATH.fullmatch(path)):
            continue
        if not base_index.get(path) or not checkout_index.get(path):
            unindexed_paths.append(path)
        for test_path in set(base_index.get(path, ())) | set(checkout_index.get(path, ())):
            indexed_tests[test_path].add(path)

    tests = []
    registered_routes = integration_routes(root) if indexed_tests else {}
    for test_path, affected_sources in sorted(indexed_tests.items()):
        test = discover_test(root, test_path, modules)
        if test is None:
            missing_tests.add(test_path)
            continue
        routes = registered_routes.get(test.classname, ()) if test.runner == "failsafe" else ()
        tests.append({
            **test._asdict(),
            "sources": sorted(affected_sources),
            "registered_tasks": [
                {"group": group, "task": task} for group, task in sorted(routes)
            ],
        })
    return {
        "changed_paths": changed_paths,
        "indexed_candidates": tests,
        "empty_or_missing_index_paths": unindexed_paths,
        "unresolved_test_paths": sorted(missing_tests),
    }


def observe(root: Path, base: str, head: str, base_path: Path | None,
            checkout_path: Path | None) -> dict:
    paths = git_changed_paths(base, head, root)
    checkout = git_checkout(root)
    active = classify_event("pull_request", base, head, root)
    if paths is None:
        return {"active_plan": active, "checkout": checkout, "observation": "incomplete-git-diff"}
    merge_base = subprocess.check_output(
        ["git", "merge-base", base, head], cwd=root, text=True,
    ).strip()
    base_index, base_status = read_index(base_path, merge_base)
    checkout_index, checkout_status = read_index(checkout_path, checkout)
    return {
        "checkout": checkout,
        "merge_base": merge_base,
        "index_status": {"merge_base": base_status, "checkout": checkout_status},
        "active_plan": active,
        **explain_paths(root, paths, base_index, checkout_index),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", required=True)
    parser.add_argument("--head", required=True)
    parser.add_argument("--base-index", type=Path)
    parser.add_argument("--checkout-index", type=Path)
    args = parser.parse_args()
    print(json.dumps(observe(ROOT, args.base, args.head, args.base_index, args.checkout_index),
                     indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
