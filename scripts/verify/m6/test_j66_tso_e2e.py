import copy
import json
from pathlib import Path
import subprocess
import sys
import unittest

from .common import M6VerificationError, read_json_safely
from .j66_tso_e2e import CASE_PATH, EVENT_CODES, EXPECTED_COMMIT, validate_observations
from .test_m6_common import make_manifest


class ObservationReviewTest(unittest.TestCase):
    def setUp(self):
        self.manifest = make_manifest()
        self.manifest["milvus"]["source_commit"] = EXPECTED_COMMIT
        self.digest = "a" * 64
        self.bundle = {
            "schema": "c26-observations/v1",
            "manifest_sha256": self.digest,
            "milvus_image_digest": self.manifest["milvus"]["image_digest"],
            "records": [],
        }
        case = read_json_safely(CASE_PATH)
        for consumer in case["consumers"]:
            for scenario in case["scenarios"]:
                self.bundle["records"].append(self.record(consumer, scenario))

    def record(self, consumer, scenario):
        name = scenario["id"]
        probe = {"schema": "c26-go-range/v1", "cluster_id": "42", "count": int(scenario["preexisting_key"])}
        record = {"consumer": consumer, "scenario_id": name, "control_read": probe}
        if name == "first-start":
            record["consumer_observation"] = {
                "last_allocated_before_restart": 90, "persisted_high_water_before_restart": 1000,
                "first_allocated_after_restart": 101, "persisted_high_water_after_restart": 2000,
            }
            return record
        code = sorted(EVENT_CODES[name])[0]
        sentinel = "etcd/PermissionDenied" if code == "PermissionDenied" else "unclassified"
        record["fault_read"] = {"schema": "c26-go-range/v1", "error": {
            "consumer_kind": "grpc-status" if sentinel == "unclassified" else "etcd-client-error",
            "grpc_code": code, "semantic_kind": sentinel,
        }}
        record["error_chain"] = {
            "fault_injected": name, "hbase_cause": "backend read failed", "service_category": "observed",
            "grpc_code": code, "grpc_description": "sanitized error", "client_sentinel": sentinel,
            "consumer_component": consumer, "consumer_outcome": "recorded original consumer behavior",
        }
        if name == "read-failure-write-available":
            record["consumer_observation"] = {
                "write_path_available": True, "high_water_write_attempts": 1,
                "persisted_high_water_before_fault": 100, "persisted_high_water_after_fault": 99,
            }
        return record

    def review(self):
        return validate_observations(self.bundle, self.manifest, self.digest)

    def test_complete_observations_report_rollback_and_leave_risk_open(self):
        result = self.review()
        self.assertEqual("complete", result["status"])
        self.assertEqual("open", result["r08_status"])
        self.assertEqual(16, len(result["results"]))
        self.assertEqual(2, sum(item.get("high_water_decreased", False) for item in result["results"]))

    def test_missing_global_id_reports_partial(self):
        self.bundle["records"] = self.bundle["records"][:8]
        result = self.review()
        self.assertEqual("partial", result["status"])
        self.assertIn("global_id/first-start", result["missing"])

    def test_no_arguments_keeps_upstream_ownership_pending(self):
        completed = subprocess.run(
            [sys.executable, "-B", "-m", "scripts.verify.m6.j66_tso_e2e"],
            cwd=Path(__file__).resolve().parents[3],
            capture_output=True,
            check=False,
            text=True,
        )
        self.assertEqual(2, completed.returncode, completed.stderr)
        result = json.loads(completed.stdout)
        self.assertEqual("blocked", result["status"])
        self.assertEqual("open", result["r08_status"])

    def test_duplicate_and_wrong_cluster_are_rejected(self):
        record = self.bundle["records"][0]
        self.bundle["records"].append(copy.deepcopy(record))
        with self.assertRaisesRegex(M6VerificationError, "repeated"):
            self.review()
        self.bundle["records"].pop()
        record["control_read"]["cluster_id"] = "99"
        with self.assertRaisesRegex(M6VerificationError, "count and cluster"):
            self.review()

    def test_read_error_cannot_be_a_successful_empty_reply(self):
        self.bundle["records"][1]["fault_read"] = copy.deepcopy(self.bundle["records"][0]["control_read"])
        with self.assertRaisesRegex(M6VerificationError, "no success response"):
            self.review()

    def test_local_deadline_cannot_stand_in_for_remote_timeout(self):
        self.bundle["records"][3]["fault_read"]["error"]["consumer_kind"] = "context-deadline"
        with self.assertRaisesRegex(M6VerificationError, "does not prove a remote failure"):
            self.review()

    def test_rejects_mismatched_error_chain(self):
        self.bundle["records"][1]["error_chain"]["grpc_code"] = "Unauthenticated"
        with self.assertRaisesRegex(M6VerificationError, "observations disagree"):
            self.review()

    def test_rejects_fault_label_from_another_scenario(self):
        record = self.bundle["records"][1]
        record["error_chain"]["fault_injected"] = "authorization"
        with self.assertRaisesRegex(M6VerificationError, "fault does not match the C26 scenario"):
            self.review()

    def test_rejects_impossible_remote_error_identities_even_when_chain_agrees(self):
        for index, identity in (
            (1, "etcd/KeyNotFound"), (3, "grpc/context-deadline-exceeded"), (6, "unclassified"),
        ):
            with self.subTest(identity=identity):
                bundle = copy.deepcopy(self.bundle)
                record = bundle["records"][index]
                record["fault_read"]["error"]["semantic_kind"] = identity
                record["error_chain"]["client_sentinel"] = identity
                with self.assertRaisesRegex(M6VerificationError, "identity does not match the remote status"):
                    validate_observations(bundle, self.manifest, self.digest)

    def test_accepts_canonical_remote_identities(self):
        for index, identity in (
            (1, "etcd/NoLeader"), (3, "etcd/DeadlineExceeded"), (5, "etcd/InvalidAuthToken"),
        ):
            record = self.bundle["records"][index]
            record["fault_read"]["error"]["semantic_kind"] = identity
            record["fault_read"]["error"]["consumer_kind"] = "etcd-client-error"
            record["error_chain"]["client_sentinel"] = identity
        self.assertEqual("complete", self.review()["status"])

    def test_transient_failure_requires_write_availability(self):
        self.bundle["records"][7]["consumer_observation"]["write_path_available"] = False
        with self.assertRaisesRegex(M6VerificationError, "writes could still proceed"):
            self.review()

    def test_manifest_image_and_patch_are_checked(self):
        self.bundle["milvus_image_digest"] = "sha256:" + "3" * 64
        with self.assertRaisesRegex(M6VerificationError, "manifest and Milvus image"):
            self.review()
        self.manifest["milvus"]["tso_patch_applied"] = True
        with self.assertRaisesRegex(M6VerificationError, "unpatched"):
            self.review()

    def test_normal_restart_requires_monotonic_allocated_and_persisted_values(self):
        observation = self.bundle["records"][0]["consumer_observation"]
        observation["first_allocated_after_restart"] = observation["last_allocated_before_restart"]
        with self.assertRaisesRegex(M6VerificationError, "normal restart"):
            self.review()
