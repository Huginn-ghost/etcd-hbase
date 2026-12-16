#!/usr/bin/env python3
"""Validate and select complete changed suites for an existing stage runner."""

import argparse
import json
import os
from pathlib import Path
import sys

from ci_focused_tests import MavenIncludes, discover_test, maven_modules, require_reports, valid_plan

ROOT = Path(__file__).resolve().parents[2]


def select_stage_tests(root: Path, plan: object, group: str, task: str) -> list[dict[str, str]]:
    if not valid_plan(plan):
        raise ValueError("stage test plan is invalid")
    modules = maven_modules(root)
    includes = MavenIncludes(root)
    selected = []
    for entry in plan:
        path = f'{entry["module"]}/src/test/java/{entry["classname"].replace(".", "/")}.java'
        test = discover_test(root, path, modules)
        if not test or test.runner != "failsafe":
            raise ValueError(f"stage test source is missing or invalid: {path}")
        if (group, task) in includes.routes(test):
            selected.append(entry)
    return selected


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("selectors", "verify"))
    parser.add_argument("group")
    parser.add_argument("task")
    args = parser.parse_args()
    try:
        tests = select_stage_tests(ROOT, json.loads(os.environ.get("STAGE_TESTS", "[]")),
                                   args.group, args.task)
        if args.action == "selectors":
            print(",".join(test["classname"] for test in tests))
        elif tests:
            require_reports(ROOT, tests)
    except (KeyError, ValueError, OSError) as error:
        print(f"stage test validation failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
