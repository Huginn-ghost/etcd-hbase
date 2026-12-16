#!/usr/bin/env python3
"""Validate additional full integration suites for the existing J56.3 runner."""

import argparse
import json
import os
from pathlib import Path
import sys

from ci_focused_tests import discover_test, maven_modules, require_reports, required_runtime_profiles, valid_plan


ROOT = Path(__file__).resolve().parents[2]


def planned_tests() -> list[dict[str, str]]:
    plan = json.loads(os.environ.get("PACKAGED_TESTS", "[]"))
    if not valid_plan(plan):
        raise ValueError("packaged test plan is invalid")
    modules = maven_modules(ROOT)
    for entry in plan:
        path = f'{entry["module"]}/src/test/java/{entry["classname"].replace(".", "/")}.java'
        test = discover_test(ROOT, path, modules)
        if not test or test.runner != "failsafe":
            raise ValueError(f"packaged test source is missing or invalid: {path}")
        if required_runtime_profiles(ROOT, [entry]) != {"m5-j56.2-public"}:
            raise ValueError(f"no J56 package contract for {entry['classname']}")
    return plan


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("selectors", "verify"))
    args = parser.parse_args()
    try:
        plan = planned_tests()
        if args.action == "selectors":
            print(",".join(entry["classname"] for entry in plan))
        elif plan:
            require_reports(ROOT, plan)
    except (KeyError, ValueError, OSError) as error:
        print(f"packaged test validation failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
