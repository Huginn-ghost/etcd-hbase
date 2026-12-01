#!/usr/bin/env python3
"""Test that the J53.1 gate rejects missing, skipped, and incomplete evidence."""

from __future__ import annotations

import importlib.util
from pathlib import Path
import sys
import tempfile
import unittest
import xml.etree.ElementTree as ET


sys.dont_write_bytecode = True
ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location("j53_1_report", ROOT / "scripts/verify/j53_1_report.py")
J53_REPORT = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = J53_REPORT
SPEC.loader.exec_module(J53_REPORT)


def _write_reports(root: Path) -> None:
    for required in J53_REPORT.REQUIRED_REPORTS:
        path = root / required.path
        path.parent.mkdir(parents=True, exist_ok=True)
        cases = "".join(
            f'<testcase classname="{required.test_class}" name="{method}" />'
            for method in sorted(required.methods)
        )
        content = (
            f'<testsuite tests="{len(required.methods)}" failures="0" errors="0" skipped="0">'
            f"{cases}</testsuite>"
        )
        path.write_text(content, encoding="utf-8")


class J53ReportValidationTest(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.root = Path(self.directory.name)
        _write_reports(self.root)

    def tearDown(self) -> None:
        self.directory.cleanup()

    def test_requires_all_gc_scheduling_and_hbase_closure_and_retirement_reports(self) -> None:
        reports = J53_REPORT.verify_reports(self.root)
        self.assertEqual(4, len(reports))
        self.assertEqual(15, sum(report.tests for report in reports))

    def test_missing_report_fails_closed(self) -> None:
        required = J53_REPORT.REQUIRED_REPORTS[-1]
        (self.root / required.path).unlink()
        with self.assertRaisesRegex(J53_REPORT.ReportError, "missing or unsafe"):
            J53_REPORT.verify_reports(self.root)

    def test_missing_required_test_method_fails_closed(self) -> None:
        required = J53_REPORT.REQUIRED_REPORTS[0]
        report_path = self.root / required.path
        root = ET.parse(report_path).getroot()
        root.remove(root.find("testcase"))
        root.set("tests", str(int(root.attrib["tests"]) - 1))
        ET.ElementTree(root).write(report_path, encoding="utf-8", xml_declaration=True)
        with self.assertRaisesRegex(J53_REPORT.ReportError, "required Maven test methods did not execute"):
            J53_REPORT.verify_reports(self.root)

    def test_skipped_required_test_fails_even_when_other_methods_pass(self) -> None:
        required = J53_REPORT.REQUIRED_REPORTS[-1]
        report_path = self.root / required.path
        root = ET.parse(report_path).getroot()
        root.set("skipped", "1")
        ET.SubElement(root.find("testcase"), "skipped")
        ET.ElementTree(root).write(report_path, encoding="utf-8", xml_declaration=True)
        with self.assertRaisesRegex(J53_REPORT.ReportError, "failures, errors, or skipped"):
            J53_REPORT.verify_reports(self.root)

    def test_failure_and_error_testcases_fail_when_report_counts_match(self) -> None:
        for result_tag in ("failure", "error"):
            with self.subTest(result_tag=result_tag):
                _write_reports(self.root)
                required = J53_REPORT.REQUIRED_REPORTS[0]
                report_path = self.root / required.path
                root = ET.parse(report_path).getroot()
                root.set("failures" if result_tag == "failure" else "errors", "1")
                ET.SubElement(root.find("testcase"), result_tag)
                ET.ElementTree(root).write(report_path, encoding="utf-8", xml_declaration=True)
                with self.assertRaisesRegex(J53_REPORT.ReportError, "failures, errors, or skipped"):
                    J53_REPORT.verify_reports(self.root)

    def test_report_counter_must_match_its_testcases(self) -> None:
        required = J53_REPORT.REQUIRED_REPORTS[0]
        report_path = self.root / required.path
        root = ET.parse(report_path).getroot()
        root.set("failures", "1")
        ET.ElementTree(root).write(report_path, encoding="utf-8", xml_declaration=True)
        with self.assertRaisesRegex(J53_REPORT.ReportError, "counter does not match"):
            J53_REPORT.verify_reports(self.root)

    def test_report_cannot_claim_a_different_test_class(self) -> None:
        required = J53_REPORT.REQUIRED_REPORTS[0]
        report_path = self.root / required.path
        root = ET.parse(report_path).getroot()
        root.find("testcase").set("classname", "unexpected.TestClass")
        ET.ElementTree(root).write(report_path, encoding="utf-8", xml_declaration=True)
        with self.assertRaisesRegex(J53_REPORT.ReportError, "foreign test class"):
            J53_REPORT.verify_reports(self.root)


if __name__ == "__main__":
    unittest.main(verbosity=2)
