import unittest

from scripts.verify.m6.audit_client import ERROR_CHAIN_FIELDS
from scripts.verify.m6.common import M6VerificationError
from scripts.verify.m6.j63_config_baseline import FAULTS, ROLES, validate_observations


class ConfigBaselineTest(unittest.TestCase):
    def setUp(self):
        self.manifest = {"source_commit": "a" * 40, "etcd_hbase": {"read_cache_enabled": False}}
        self.digest = "b" * 64
        self.observation = {
            "schema": "m6-j63.1-observation/v1", "source_commit": "a" * 40, "manifest_sha256": self.digest,
            "polls": [{"component": role, "interval_ms": 5000, "serializable": True, "config_applied": True}
                      for role in ROLES],
            "refreshes": [{"operation": ("create", "update", "delete")[i % 3],
                           "commit_revision": i, "read_revision": i,
                           "writer": "replica-a", "reader": "replica-b", "serializable": False,
                           "expected_value_visible": True} for i in range(1, 21)],
            "faults": [{"kind": kind, "error_chain": {**dict.fromkeys(ERROR_CHAIN_FIELDS, "observed"),
                                                      "grpc_code": sorted(codes)[0]},
                        "previous_config_retained": True, "next_poll_applied": True}
                       for kind, codes in FAULTS.items()],
            "metrics": {"process_count": 5, "config_count": 10, "response_bytes": 1024,
                        "hbase_logical_scans": 5, "hbase_physical_scans": 4,
                        "range_qps": 1, "p50_ms": 10, "p95_ms": 15, "p99_ms": 20},
        }

    def validate(self):
        return validate_observations(self.observation, self.manifest, self.digest, 5)

    def test_exports_no_cache_baseline(self):
        baseline = self.validate()
        self.assertFalse(baseline["read_cache_enabled"])
        self.assertEqual(4, baseline["hbase_physical_scans"])

    def test_requires_physical_scan_count(self):
        del self.observation["metrics"]["hbase_physical_scans"]
        with self.assertRaisesRegex(M6VerificationError, "metrics are incomplete"):
            self.validate()

    def test_rejects_negative_physical_scan_count(self):
        self.observation["metrics"]["hbase_physical_scans"] = -1
        with self.assertRaisesRegex(M6VerificationError, "baseline metrics are invalid"):
            self.validate()

    def test_rejects_stale_read(self):
        self.observation["refreshes"][1]["read_revision"] = 1
        with self.assertRaisesRegex(M6VerificationError, "cross-replica"):
            self.validate()

    def test_rejects_same_replica(self):
        self.observation["refreshes"][0]["reader"] = "replica-a"
        with self.assertRaisesRegex(M6VerificationError, "cross-replica"):
            self.validate()

    def test_rejects_reset_after_failed_poll(self):
        self.observation["faults"][0]["previous_config_retained"] = False
        with self.assertRaisesRegex(M6VerificationError, "fault handling"):
            self.validate()

    def test_rejects_wrong_manifest(self):
        self.observation["manifest_sha256"] = "c" * 64
        with self.assertRaisesRegex(M6VerificationError, "identity"):
            self.validate()


if __name__ == "__main__":
    unittest.main()
