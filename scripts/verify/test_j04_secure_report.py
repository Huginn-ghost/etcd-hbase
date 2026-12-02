"""Regression checks for J04's secure MiniCluster report gate."""
from pathlib import Path
import tempfile
import unittest
import xml.etree.ElementTree as ET

from j04_secure_report import REQUIRED_CASES, SECURE_SUITE, validate_secure_report


class SecureReportTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.path = self.root / "hbase/target/failsafe-reports" / f"TEST-{SECURE_SUITE}.xml"
        self.path.parent.mkdir(parents=True)
        self.suite = ET.Element("testsuite", name=SECURE_SUITE, tests=str(len(REQUIRED_CASES)),
                                failures="0", errors="0", skipped="0")
        for name in sorted(REQUIRED_CASES):
            ET.SubElement(self.suite, "testcase", name=name)

    def validate(self):
        ET.ElementTree(self.suite).write(self.path)
        validate_secure_report(self.root)

    def test_required_cases_and_extra_passing_case(self):
        self.validate()
        ET.SubElement(self.suite, "testcase", name="additionalScenario")
        self.suite.set("tests", str(len(REQUIRED_CASES) + 1))
        self.validate()

    def test_each_new_required_case_is_necessary(self):
        for name in ("discoveredClusterIdSupportsServerIssuedDelegationToken",
                     "discoveredClusterIdSupportsCustomPasswordDigestExtension",
                     "missingClusterIdZnodeFailsClosedBeforeBackendAuthentication"):
            with self.subTest(name=name):
                case = next(case for case in self.suite.findall("testcase") if case.get("name") == name)
                self.suite.remove(case)
                self.suite.set("tests", str(len(REQUIRED_CASES) - 1))
                with self.assertRaises(ValueError):
                    self.validate()
                self.suite.append(case)
                self.suite.set("tests", str(len(REQUIRED_CASES)))

    def test_failed_skipped_and_inconsistent_reports_are_rejected(self):
        case = self.suite.find("testcase")
        for tag in ("failure", "error", "skipped"):
            with self.subTest(tag=tag):
                child = ET.SubElement(case, tag)
                with self.assertRaises(ValueError):
                    self.validate()
                case.remove(child)
        for counter in ("failures", "errors", "skipped"):
            with self.subTest(counter=counter):
                self.suite.set(counter, "1")
                with self.assertRaises(ValueError):
                    self.validate()
                self.suite.set(counter, "0")
        self.suite.set("tests", str(len(REQUIRED_CASES) + 1))
        with self.assertRaises(ValueError):
            self.validate()


if __name__ == "__main__":
    unittest.main()
