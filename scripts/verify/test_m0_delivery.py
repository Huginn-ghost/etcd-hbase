#!/usr/bin/env python3
"""Reject missing, skipped, contradictory or tampered aggregate delivery evidence."""
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
import xml.etree.ElementTree as ET
from m0_evidence import STEPS, index_files, validate_reproducible, validate_steps, verify_index, write_index
from evidence import (
    ARTIFACT_ONLY_SKIP_ARGUMENTS,
    M0_JAVA_MODULES,
    M0_REQUIRED_CASES,
    M0_REQUIRED_SUITES,
)


class AggregateEvidenceTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)

    def test_step_ledger_cannot_convert_missing_or_skipped_checks_into_passes(self):
        steps = [{"id": name, "status": "passed", "exit_code": 0} for name in STEPS]
        validate_steps(steps)
        image = next(item for item in steps if item["id"] == "runtime-image")
        image.update(status="unavailable", exit_code=2)
        validate_steps(steps)
        for invalid in (steps[:-1], [dict(item, status="skipped") for item in steps],
                        [dict(item, exit_code=0) if item["id"] == "runtime-image" else item for item in steps]):
            with self.assertRaises(ValueError):
                validate_steps(invalid)

    def build_reports(self):
        builds = []
        jars = {f"{name}/target/{name}-fixture.jar": "a" * 64 for name in M0_JAVA_MODULES}
        jars["hbase/target/hbase-fixture-tests.jar"] = "b" * 64
        for run in (1, 2):
            directory = self.root / f"reproducible/run-{run}"
            directory.mkdir(parents=True)
            if run == 2:
                summary = {"run": run, "test_execution": "not-run", "test_report_files": [],
                           "test_summary_lines": 0, "jars": jars}
                (directory / "summary.json").write_text(json.dumps(summary))
                (directory / "maven.log").write_text("[INFO] BUILD SUCCESS\n")
                builds.append({key: value for key, value in summary.items() if key != "jars"})
                continue
            suites = {}
            for name in M0_REQUIRED_SUITES:
                module = name.split(".")[2]
                kind = "failsafe-reports" if name.endswith("IT") else "surefire-reports"
                path = directory / f"reports/{module}/target/{kind}/TEST-{name}.xml"
                path.parent.mkdir(parents=True, exist_ok=True)
                cases = M0_REQUIRED_CASES.get(name, {"contract"})
                counts = {"tests": len(cases), "failures": 0, "errors": 0, "skipped": 0}
                suite = ET.Element("testsuite", name=name, **{key: str(value) for key, value in counts.items()})
                for case in cases:
                    ET.SubElement(suite, "testcase", name=case)
                ET.ElementTree(suite).write(path)
                suites[name] = counts
            summary = {"run": run, "test_execution": "passed", "tests": sum(value["tests"] for value in suites.values()),
                       "failures": 0, "errors": 0, "skipped": 0, "suites": suites, "jars": jars}
            (directory / "summary.json").write_text(json.dumps(summary))
            builds.append({key: summary[key] for key in (
                "run", "test_execution", "tests", "failures", "errors", "skipped")})
        summary = {"phase": "J09-tested-build-pair", "checkout": "fixture",
                   "tracked_dirty": False, "identical_jars": True,
                   "command": ["-B", "-ntp", "-U", "-Pm0-public", "clean", "install"], "builds": builds, "jars": jars}
        summary["comparison_command"] = (summary["command"][:4]
                                         + list(ARTIFACT_ONLY_SKIP_ARGUMENTS) + ["clean", "install"])
        (self.root / "reproducible/summary.json").write_text(json.dumps(summary))

    def test_generated_build_commands_match_the_evidence_validator(self):
        self.build_reports()
        path = self.root / "reproducible/summary.json"
        summary = json.loads(path.read_text())
        spec = importlib.util.spec_from_file_location(
            "maven_reproducible", Path(__file__).with_name("maven-reproducible-build.py"))
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        summary["command"] = module.maven_command(["m0-public"], "install")[1:]
        summary["comparison_command"] = module.maven_command(
            ["m0-public"], "install", artifact_only=True)[1:]
        path.write_text(json.dumps(summary))
        validate_reproducible(self.root, {"checkout": "fixture"})
        for key in ("command", "comparison_command"):
            altered = dict(summary, **{key: [value for value in summary[key] if value != "-U"]})
            path.write_text(json.dumps(altered))
            with self.subTest(key=key), self.assertRaises(ValueError):
                validate_reproducible(self.root, {"checkout": "fixture"})

    def test_build_summary_needs_actual_xml_and_identical_artifact_inventories(self):
        self.build_reports()
        source = {"checkout": "fixture"}
        validate_reproducible(self.root, source)
        report = next((self.root / "reproducible/run-1/reports").rglob("TEST-*.xml"))
        original = report.read_bytes()
        suite = ET.fromstring(original)
        ET.SubElement(suite.find("testcase"), "skipped")
        ET.ElementTree(suite).write(report)
        with self.assertRaises(ValueError):
            validate_reproducible(self.root, source)
        report.write_bytes(original)
        summary_path = self.root / "reproducible/run-2/summary.json"
        original_summary = summary_path.read_text()
        summary = json.loads(original_summary)
        summary["jars"][next(iter(summary["jars"]))] = "changed"
        summary_path.write_text(json.dumps(summary))
        with self.assertRaises(ValueError):
            validate_reproducible(self.root, source)
        summary_path.write_text(original_summary)
        report.unlink()
        with self.assertRaises(ValueError):
            validate_reproducible(self.root, source)

    def test_comparison_cannot_claim_tests_or_contain_copied_reports(self):
        self.build_reports()
        path = self.root / "reproducible/run-2/summary.json"
        original = path.read_text()
        record = json.loads(original)
        record.update(test_execution="passed", tests=1)
        path.write_text(json.dumps(record))
        with self.assertRaisesRegex(ValueError, "must not claim test execution"):
            validate_reproducible(self.root, {"checkout": "fixture"})
        path.write_text(original)
        reports = self.root / "reproducible/run-2/reports"
        reports.mkdir()
        (reports / "TEST-copied.xml").write_text("<testsuite/>")
        with self.assertRaisesRegex(ValueError, "must not contain copied test reports"):
            validate_reproducible(self.root, {"checkout": "fixture"})

    def test_comparison_execution_log_cannot_be_relabelled_as_untested(self):
        self.build_reports()
        log = self.root / "reproducible/run-2/maven.log"
        log.write_text("[INFO] Tests run: 1, Failures: 0, Errors: 0, Skipped: 0\n")
        with self.assertRaisesRegex(ValueError, "executed tests"):
            validate_reproducible(self.root, {"checkout": "fixture"})

    def test_missing_comparison_skip_controls_and_changed_source_are_rejected(self):
        self.build_reports()
        path = self.root / "reproducible/summary.json"
        original = json.loads(path.read_text())
        for missing in ARTIFACT_ONLY_SKIP_ARGUMENTS:
            summary = dict(original, comparison_command=[
                value for value in original["comparison_command"] if value != missing])
            path.write_text(json.dumps(summary))
            with self.subTest(missing=missing), self.assertRaises(ValueError):
                validate_reproducible(self.root, {"checkout": "fixture"})
        path.write_text(json.dumps(original))
        with self.assertRaises(ValueError):
            validate_reproducible(self.root, {"checkout": "another-candidate"})

    def test_required_cases_cannot_disappear_or_be_replaced(self):
        self.build_reports()
        source = {"checkout": "fixture"}
        for name in M0_REQUIRED_CASES:
            with self.subTest(suite=name):
                module = name.split(".")[2]
                kind = "failsafe-reports" if name.endswith("IT") else "surefire-reports"
                report = (self.root / f"reproducible/run-1/reports/{module}/target"
                          / f"{kind}/TEST-{name}.xml")
                original = report.read_bytes()
                suite = ET.fromstring(original)
                suite.find("testcase").set("name", "unrelatedPassingCase")
                ET.ElementTree(suite).write(report)
                with self.assertRaisesRegex(ValueError, "required Java testcase"):
                    validate_reproducible(self.root, source)
                report.unlink()
                with self.assertRaisesRegex(ValueError, "required Java suite"):
                    validate_reproducible(self.root, source)
                report.write_bytes(original)
        validate_reproducible(self.root, source)

    def test_each_tck_cleanup_regression_is_required(self):
        self.build_reports()
        name = "io.etcdhbase.testkit.identity.IdentityProviderTckTest"
        report = (self.root / f"reproducible/run-1/reports/testkit/target/surefire-reports/TEST-{name}.xml")
        original = report.read_bytes()
        for case in M0_REQUIRED_CASES[name]:
            suite = ET.fromstring(original)
            next(item for item in suite.findall("testcase") if item.get("name") == case).set("name", "missingCase")
            ET.ElementTree(suite).write(report)
            with self.subTest(case=case), self.assertRaisesRegex(ValueError, "required Java testcase"):
                validate_reproducible(self.root, {"checkout": "fixture"})
        report.write_bytes(original)

    def test_index_rejects_tampered_unindexed_and_symlinked_files(self):
        (self.root / "summary.json").write_text('{"status":"failed"}')
        payload = self.root / "evidence.log"
        payload.write_text("original")
        before = write_index(self.root)["files"]
        payload.write_text("changed")
        self.assertNotEqual(before, index_files(self.root))
        with self.assertRaises(ValueError):
            verify_index(self.root)
        (self.root / "outside-link").symlink_to(payload)
        with self.assertRaises(ValueError):
            write_index(self.root)


if __name__ == "__main__":
    unittest.main()
