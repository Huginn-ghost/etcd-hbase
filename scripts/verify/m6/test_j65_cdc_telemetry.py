from __future__ import annotations

import copy
import os
import unittest
from argparse import Namespace
from unittest.mock import patch

from scripts.verify.m6.common import M6VerificationError, read_json_safely
from scripts.verify.m6.j65_cdc_telemetry import (
    CDC_SCOPE_BY_MODE,
    DEFAULT_CASE,
    DEFAULT_MANIFEST,
    _evidence,
    _parse_driver_result,
    _validate_case,
    _validate_live_arguments,
    validate_j65_evidence,
)
from scripts.verify.m6.audit_client import empty_range_audit


class J65CdcTelemetryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.case = read_json_safely(DEFAULT_CASE)
        self.manifest = read_json_safely(DEFAULT_MANIFEST)
        self.manifest_bytes = DEFAULT_MANIFEST.read_bytes()

    def test_case_declares_full_protocol_and_single_cluster_boundaries(self) -> None:
        checked = _validate_case(self.case)
        self.assertEqual(2, len(checked["scenario_ids"]))
        self.assertIn("dual-cluster CDC data replication", checked["not_covered"])
        self.assertIn("HBase backend read fault injection", checked["not_covered"])
        self.assertIn("Milvus replicate_meta CDC consumer execution", checked["not_covered"])
        self.assertIn("Milvus CDC controller execution", checked["not_covered"])
        self.assertIn(
            "Milvus Telemetry manager loadCache consumer logging and retained-cache behavior",
            checked["not_covered"],
        )

    def test_case_rejects_missing_cdc_or_telemetry_checks(self) -> None:
        incomplete = copy.deepcopy(self.case)
        incomplete["cdc_protocol"].pop()
        with self.assertRaises(M6VerificationError):
            _validate_case(incomplete)
        incomplete = copy.deepcopy(self.case)
        incomplete["telemetry_checks"].remove("special-bytes-00-ff")
        with self.assertRaises(M6VerificationError):
            _validate_case(incomplete)

    def test_offline_evidence_is_explicitly_not_l3(self) -> None:
        evidence = _evidence(
            self.case, self.manifest_bytes, self.manifest["source_commit"],
            "offline-unit", None, self.manifest,
        )
        self.assertEqual("offline-preflight", evidence["cdc_execution_scope"])
        self.assertEqual(CDC_SCOPE_BY_MODE["offline-unit"], evidence["cdc_execution_scope"])
        self.assertEqual("offline-unit", evidence["execution_mode"])
        self.assertFalse(evidence["cleanup"]["table_group_isolated"])
        self.assertTrue(all("no etcd service" in item["notes"] for item in evidence["scenarios"]))

    def test_evidence_rejects_missing_or_overstated_cdc_scope(self) -> None:
        valid = _evidence(
            self.case, self.manifest_bytes, self.manifest["source_commit"],
            "offline-unit", None, self.manifest,
        )
        for scope in (None, "dual-cluster-full-replication", "single-cluster-etcd-protocol-driver"):
            with self.subTest(scope=scope):
                candidate = copy.deepcopy(valid)
                if scope is None:
                    del candidate["cdc_execution_scope"]
                else:
                    candidate["cdc_execution_scope"] = scope
                with self.assertRaises(M6VerificationError):
                    validate_j65_evidence(candidate, required_scenarios=tuple(self.case["scenario_ids"]))
        incomplete = copy.deepcopy(valid)
        incomplete["not_covered"].remove("dual-cluster CDC data replication")
        with self.assertRaises(M6VerificationError):
            validate_j65_evidence(incomplete, required_scenarios=tuple(self.case["scenario_ids"]))

    def test_live_mode_is_labeled_as_protocol_driver_with_consumer_gaps(self) -> None:
        self.assertEqual(
            "single-cluster-etcd-protocol-driver",
            CDC_SCOPE_BY_MODE["live-protocol"],
        )
        self.assertIn("Milvus replicate_meta CDC consumer execution", self.case["not_covered"])
        self.assertIn("Milvus CDC controller execution", self.case["not_covered"])

    def test_live_driver_receives_environment_names_not_secret_values(self) -> None:
        arguments = Namespace(
            evidence_dir="evidence", timeout_seconds=120, endpoint_env="J65_TEST_ENDPOINTS",
            username_env="J65_TEST_USERNAME", password_env="J65_TEST_PASSWORD",
            ca_env=None, cert_env=None, key_env=None, cdc_prefix="milvus-m6/cdc/replicate-meta/",
            root_path="milvus-m6",
        )
        environment = {
            "J65_TEST_ENDPOINTS": "127.0.0.1:2379",
            "J65_TEST_USERNAME": "test-user",
            "J65_TEST_PASSWORD": "test-secret-value",
        }
        with patch.dict(os.environ, environment, clear=False):
            command = _validate_live_arguments(arguments, self.manifest)
        self.assertIn("J65_TEST_PASSWORD", command)
        self.assertNotIn("test-secret-value", command)

    def test_driver_result_rejects_missing_scenario_and_cleanup_failure(self) -> None:
        result = {
            "status": "passed",
            "scenarios": [
                {"id": item, "status": "passed", "duration_ms": 1, "notes": ""}
                for item in self.case["scenario_ids"]
            ],
            "r10_range_audit": empty_range_audit(),
            "cleanup": {"temporary_keys_removed": True},
        }
        self.assertEqual(result, _parse_driver_result(result, self.case))
        incomplete = copy.deepcopy(result)
        incomplete["scenarios"].pop()
        with self.assertRaises(M6VerificationError):
            _parse_driver_result(incomplete, self.case)
        cleanup_failed = copy.deepcopy(result)
        cleanup_failed["cleanup"]["temporary_keys_removed"] = False
        with self.assertRaisesRegex(M6VerificationError, "status does not match"):
            _parse_driver_result(cleanup_failed, self.case)
        cleanup_failed["status"] = "failed"
        self.assertEqual(cleanup_failed, _parse_driver_result(cleanup_failed, self.case))


if __name__ == "__main__":
    unittest.main()
