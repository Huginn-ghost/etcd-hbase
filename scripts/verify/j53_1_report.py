#!/usr/bin/env python3
"""Validate the current J53.1 server and HBase Maven test reports."""

from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path
import sys
import xml.etree.ElementTree as ET


ROOT = Path(__file__).resolve().parents[2]
MAX_REPORT_BYTES = 16 * 1024 * 1024


@dataclass(frozen=True)
class RequiredReport:
    path: str
    test_class: str
    methods: frozenset[str]


@dataclass(frozen=True)
class ReportEvidence:
    path: str
    test_class: str
    tests: int
    methods: frozenset[str]


REQUIRED_REPORTS = (
    RequiredReport(
        "server/target/surefire-reports/TEST-io.etcdhbase.server.commit.PreparationGcCycleTest.xml",
        "io.etcdhbase.server.commit.PreparationGcCycleTest",
        frozenset({
            "missingOwnerDoesNotStartOnlineGcWork",
            "unavailableAdmissionYieldsAndRecordsBacklogWithoutStartingStorageWork",
            "everyOnlineShardIsFencedBeforeItsOnlineCollectionPage",
            "scanningUsesTheOnlineClosureAndAdvancesItsOnlineCheckpoint",
            "completedOnlineSweepIsRevisitedEvenWhenCompactBoundsAreUnchanged",
            "onlineDomainSequenceAdvancesIndependentlyOfCompactCompletionDomains",
            "partialOnlineShardGetsABoundedPageBurstBeforeRotating",
            "proofContinuationYieldsToOtherShardsAndResumesAfterRotation",
            "ownerChangeDuringDrainCannotAdvanceTheOnlineCheckpoint",
            "changedDurableOwnerPreventsCheckpointAdvanceEvenWhenLocalTokenIsUnchanged",
        }),
    ),
    RequiredReport(
        "server/target/surefire-reports/TEST-io.etcdhbase.server.commit.GcCycleDispatcherTest.xml",
        "io.etcdhbase.server.commit.GcCycleDispatcherTest",
        frozenset({
            "prioritizesPhysicalProgressAndStillSchedulesOnlineGcWhenPhysicalBacklogs",
        }),
    ),
    RequiredReport(
        "hbase/target/failsafe-reports/TEST-io.etcdhbase.hbase.storage.HBaseSystemRecordClosureIT.xml",
        "io.etcdhbase.hbase.storage.HBaseSystemRecordClosureIT",
        frozenset({
            "unselectedSealedGraphResumesAndRetainsMissingChildren",
            "closedLegacyInvocationReprovesItsPreparationBeforeRetirement",
            "onlineClosureReclaimsLargeResultPagesAfterWindowAndKeepsInvocationFence",
        }),
    ),
    RequiredReport(
        "hbase/target/failsafe-reports/TEST-io.etcdhbase.hbase.storage.HBaseSystemRecordRetirementIT.xml",
        "io.etcdhbase.hbase.storage.HBaseSystemRecordRetirementIT",
        frozenset({
            "onlineCheckpointRecoversUnknownAckAndFencesTheOldWorkerOnTakeover",
            "lostRetirementAcknowledgementRequiresMatchingStrongTombstoneReadback",
        }),
    ),
)


class ReportError(Exception):
    """A required J53.1 test report is missing or does not prove execution."""


def _read_suite(report_path: Path, expected_class: str) -> tuple[int, frozenset[str]]:
    if report_path.is_symlink() or not report_path.is_file():
        raise ReportError(f"required Maven test report is missing or unsafe: {report_path.name}")
    if report_path.stat().st_size > MAX_REPORT_BYTES:
        raise ReportError(f"Maven test report exceeds the size limit: {report_path.name}")
    try:
        root = ET.parse(report_path).getroot()
    except (ET.ParseError, OSError) as error:
        raise ReportError(f"Maven test report is invalid: {report_path.name}") from error

    if root.tag == "testsuite":
        suites = [root]
    elif root.tag == "testsuites":
        suites = root.findall("testsuite")
    else:
        suites = []
    if len(suites) != 1:
        raise ReportError(f"Maven test report must contain one test suite: {report_path.name}")

    suite = suites[0]
    cases = suite.findall("testcase")
    try:
        counters = {
            name: int(suite.attrib.get(name, "0"))
            for name in ("tests", "failures", "errors", "skipped")
        }
    except ValueError as error:
        raise ReportError(f"Maven test report has invalid counters: {report_path.name}") from error
    if any(value < 0 for value in counters.values()):
        raise ReportError(f"Maven test report has negative counters: {report_path.name}")
    if counters["tests"] <= 0 or counters["tests"] != len(cases):
        raise ReportError(f"Maven test report has no complete testcase list: {report_path.name}")

    actual = {"failures": 0, "errors": 0, "skipped": 0}
    method_names: list[str] = []
    for case in cases:
        if case.attrib.get("classname") != expected_class:
            raise ReportError(f"Maven test report contains a foreign test class: {report_path.name}")
        method_name = case.attrib.get("name", "")
        if not method_name:
            raise ReportError(f"Maven test report contains an unnamed testcase: {report_path.name}")
        method_names.append(method_name.removesuffix("()"))
        for result, element in (("failures", "failure"), ("errors", "error"), ("skipped", "skipped")):
            actual[result] += len(case.findall(element))

    if counters["failures"] != actual["failures"]:
        raise ReportError(f"Maven test failure counter does not match its cases: {report_path.name}")
    if counters["errors"] != actual["errors"]:
        raise ReportError(f"Maven test error counter does not match its cases: {report_path.name}")
    if counters["skipped"] != actual["skipped"]:
        raise ReportError(f"Maven test skipped counter does not match its cases: {report_path.name}")
    if any(counters[result] for result in actual):
        raise ReportError(f"Maven test report contains failures, errors, or skipped tests: {report_path.name}")

    return counters["tests"], frozenset(method_names)


def verify_reports(repo_root: Path = ROOT) -> tuple[ReportEvidence, ...]:
    evidence = []
    for required in REQUIRED_REPORTS:
        report_path = repo_root / required.path
        tests, methods = _read_suite(report_path, required.test_class)
        missing = sorted(required.methods - methods)
        if missing:
            raise ReportError(
                f"required Maven test methods did not execute in {required.test_class}: {', '.join(missing)}"
            )
        evidence.append(ReportEvidence(required.path, required.test_class, tests, methods))
    return tuple(evidence)


def main() -> int:
    try:
        evidence = verify_reports()
    except ReportError as error:
        print(f"J53.1 report validation failed: {error}", file=sys.stderr)
        return 1

    total_tests = sum(report.tests for report in evidence)
    required_methods = sum(len(report.methods) for report in REQUIRED_REPORTS)
    print(
        "J53.1 reports verified: "
        f"{total_tests} tests, {required_methods} required methods, "
        "failures=0 errors=0 skipped=0"
    )
    for report in evidence:
        print(f"  {report.test_class}: {report.tests} tests")

    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary_path:
        lines = [
            "## J53.1 GC and closure verification",
            "",
            f"- Maven tests: `{total_tests}`",
            f"- Required methods: `{required_methods}`",
            "- Failures / errors / skipped: `0 / 0 / 0`",
            "",
        ]
        lines.extend(f"- `{report.test_class}`: `{report.tests}` tests" for report in evidence)
        Path(summary_path).open("a", encoding="utf-8").write("\n".join(lines) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
