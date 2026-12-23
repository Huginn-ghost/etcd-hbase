#!/usr/bin/env python3
"""Run the actual lightweight verification gates used by public M0 builds."""
import argparse
import json
from pathlib import Path
import subprocess
import sys
from build_process import run_logged

ROOT = Path(__file__).resolve().parents[2]
TESTS = ("test_maven_lock.py", "test_j06_source.py", "test_j06_report.py", "test_evidence.py",
         "test_j25_report.py", "test_j26_report.py",
         "test_go_module_lock.py", "test_api_matrix.py", "test_m0_spi.py", "test_delivery.py",
         "test_m0_delivery.py")
M6_BASE_TESTS = ("m6/test_m6_common.py", "m6/test_m6_fault_proxy.py")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    arguments = parser.parse_args()
    arguments.output.mkdir(parents=True, exist_ok=False)
    m6_tests = {
        f"m6/{test.name}" for test in (ROOT / "scripts/verify/m6").glob("test_j6*.py")
    }
    suites = (*TESTS, *M6_BASE_TESTS, *sorted(m6_tests))
    for name in suites:
        log = arguments.output / (name + ".log")
        log.parent.mkdir(parents=True, exist_ok=True)
        if name.startswith("m6/"):
            command = [sys.executable, "-B", "-m", "unittest", f"scripts/verify/{name}"]
            timeout = 240
        else:
            command = [sys.executable, str(ROOT / "scripts/verify" / name)]
            timeout = 60
        if run_logged(command, log, ROOT, timeout=timeout):
            print(log.read_text(), file=sys.stderr)
            raise ValueError("a public verification guard failed")
    (arguments.output / "summary.json").write_text(json.dumps({"passed_suites": list(suites), "failed": 0}, indent=2) + "\n")
    print(f"public lightweight checks passed: {len(suites)} suites")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, subprocess.SubprocessError):
        raise SystemExit("public verification guard failed") from None
