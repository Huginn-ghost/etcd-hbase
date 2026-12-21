#!/usr/bin/env python3
"""Test one clean build and compare every JAR against a second clean build."""
from __future__ import annotations
import argparse
import datetime
import hashlib
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time
import uuid
import xml.etree.ElementTree as ET
from evidence import (
    ARTIFACT_ONLY_SKIP_ARGUMENTS,
    M0_JAVA_MODULES as MODULES,
    M0_REQUIRED_CASES,
    M0_REQUIRED_SUITES as REQUIRED,
    java_reports,
    require_no_java_test_execution,
    require_unchanged_source,
)
from build_process import run_logged

ROOT = Path(__file__).resolve().parents[2]
MAVEN_WRAPPER_STARTUP_ATTEMPTS = 4
TRANSIENT_WRAPPER_HTTP_FAILURE = re.compile(
    r"Server returned HTTP response code: (?:408|425|429|500|502|503|504)\b"
)


def packaged_jars(root=ROOT):
    namespace = {"m": "http://maven.apache.org/POM/4.0.0"}
    parent = ET.parse(root / "pom.xml").getroot()
    version = parent.findtext("m:version", "", namespace)
    if not re.fullmatch(r"[A-Za-z0-9_.+-]+", version):
        raise ValueError("project version cannot identify packaged JARs")
    expected = {f"{module}/target/{module}-{version}.jar" for module in MODULES}
    expected.add(f"hbase/target/hbase-{version}-tests.jar")
    actual = {str(path.relative_to(root)) for module in MODULES for path in (root / module / "target").glob("*.jar")}
    if actual != expected:
        raise ValueError("packaged JAR inventory is incomplete or contains unexpected outputs")
    return {path: hashlib.sha256((root / path).read_bytes()).hexdigest() for path in sorted(expected)}


def compare_jars(first, second):
    if not first or first != second:
        raise ValueError("clean build JAR inventories or SHA-256 values differ")


def maven_command(profiles, phase, artifact_only=False):
    command = [str(ROOT / "scripts/dev/mvn21.sh"), "-B", "-ntp", "-U", "-P" + ",".join(profiles),
               "clean", phase]
    if artifact_only:
        command[-2:-2] = ARTIFACT_ONLY_SKIP_ARGUMENTS
    return command


def _is_artifact_only_command(command):
    try:
        clean_index = command.index("clean")
    except (AttributeError, ValueError):
        return False
    return all(command.count(argument) == 1 and command.index(argument) < clean_index
               for argument in ARTIFACT_ONLY_SKIP_ARGUMENTS)


def prepare_maven_wrapper(output):
    """Warm the pinned Maven distribution, retrying only transient wrapper downloads."""
    command = [str(ROOT / "scripts/dev/mvn21.sh"), "--version"]
    for attempt in range(1, MAVEN_WRAPPER_STARTUP_ATTEMPTS + 1):
        log = output / f"maven-wrapper-startup-{attempt}.log"
        code = run_logged(command, log, ROOT, timeout=180)
        if code == 0:
            print(f"pinned Maven Wrapper ready after {attempt} attempt(s)", flush=True)
            return

        details = log.read_text(errors="replace")
        if attempt == MAVEN_WRAPPER_STARTUP_ATTEMPTS or not TRANSIENT_WRAPPER_HTTP_FAILURE.search(details):
            print(details, file=sys.stderr, end="" if details.endswith("\n") else "\n")
            raise ValueError(f"pinned Maven Wrapper startup failed on attempt {attempt}")

        delay = min(2 ** attempt, 8)
        print(
            f"transient HTTP failure while downloading pinned Maven; "
            f"retrying Wrapper startup in {delay}s ({attempt}/{MAVEN_WRAPPER_STARTUP_ATTEMPTS})",
            flush=True,
        )
        time.sleep(delay)


def build_once(output, run, command, source, artifact_only=False, timeout=None):
    if artifact_only and not _is_artifact_only_command(command):
        raise ValueError("artifact-only Maven build must skip Surefire and Failsafe execution")
    directory = output / f"run-{run}"
    directory.mkdir()
    if timeout is None:
        code = run_logged(command, directory / "maven.log", ROOT)
    else:
        code = run_logged(command, directory / "maven.log", ROOT, timeout=timeout)
    if code:
        print("\n".join((directory / "maven.log").read_text().splitlines()[-70:]), file=sys.stderr)
        raise ValueError(f"clean Maven build {run} failed")
    require_unchanged_source(ROOT, source)
    if artifact_only:
        require_no_java_test_execution(ROOT, directory / "maven.log", MODULES)
    jars = packaged_jars()
    if artifact_only:
        summary = {"run": run, "jars": jars, "test_execution": "not-run",
                   "test_report_files": [], "test_summary_lines": 0}
    else:
        paths, suites = java_reports(ROOT, REQUIRED, MODULES, required_cases=M0_REQUIRED_CASES)
        for path in paths:
            destination = directory / "reports" / path.relative_to(ROOT)
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(path, destination)
        summary = {"run": run, "jars": jars, "test_execution": "passed",
                   "tests": sum(suite["tests"] for suite in suites.values()),
                   "failures": 0, "errors": 0, "skipped": 0, "suites": suites}
    (directory / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    if artifact_only:
        print(f"clean artifact build {run}/2 passed: {len(jars)} JARs; tests not run", flush=True)
    else:
        print(f"clean build {run}/2 passed: {summary['tests']} Java tests, {len(jars)} JARs", flush=True)
    return summary


def build_pair(output, profiles, phase, source, artifact_only=False, timeout=None):
    command = maven_command(profiles, phase, artifact_only=artifact_only)
    timeout_argument = {} if timeout is None else {"timeout": timeout}
    first = build_once(output, 1, command, source,
        artifact_only=artifact_only, **timeout_argument)
    comparison = maven_command(profiles, phase, artifact_only=True)
    second = build_once(output, 2, comparison, source,
        artifact_only=True, **timeout_argument)
    compare_jars(first["jars"], second["jars"])
    if artifact_only:
        return dict(source, phase="J09-artifact-only", command=command[1:], jars=second["jars"],
                    builds=[{key: item[key] for key in (
                        "run", "test_execution", "test_report_files", "test_summary_lines")}
                        for item in (first, second)],
                    artifact_only=True, test_execution="not-run", identical_jars=True)
    tested = {key: first[key] for key in (
        "run", "test_execution", "tests", "failures", "errors", "skipped")}
    untested = {key: second[key] for key in (
        "run", "test_execution", "test_report_files", "test_summary_lines")}
    return dict(source, phase="J09-tested-build-pair", command=command[1:],
                comparison_command=comparison[1:], jars=second["jars"],
                builds=[tested, untested], identical_jars=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--profile", action="append", default=[])
    parser.add_argument("--phase", choices=("verify", "install"), default="verify")
    parser.add_argument("--artifact-only", action="store_true",
                        help="build twice and compare JARs without running or reporting tests")
    args = parser.parse_args()
    if any(not re.fullmatch(r"[A-Za-z0-9_-]+", profile) for profile in args.profile):
        raise ValueError("invalid Maven profile")
    output = args.output or ROOT / ".artifacts/m0/reproducible" / str(uuid.uuid4())
    output = output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    subprocess.run([sys.executable, str(ROOT / "scripts/verify/j06-source.py"), str(output)], check=True)
    source = json.loads((output / "source.json").read_text())
    require_unchanged_source(ROOT, source)
    source["source_tree"] = subprocess.check_output(["git", "rev-parse", "HEAD^{tree}"], cwd=ROOT, text=True).strip()
    # The tested build includes the complete m0-public unit and integration suites.
    profiles = args.profile or ["m0-public"]
    prepare_maven_wrapper(output)
    # Full public integration suites can legitimately exceed the generic 20-minute build budget.
    summary = build_pair(output, profiles, args.phase, source,
        artifact_only=args.artifact_only, timeout=7200)
    summary["ended_at"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
    (output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(f"reproducibility passed: {len(summary['jars'])} JARs have identical SHA-256; {output}")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, KeyError, ET.ParseError, subprocess.CalledProcessError) as error:
        raise SystemExit(f"reproducibility verification failed: {type(error).__name__}") from None
