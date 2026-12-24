from __future__ import annotations

import copy
import hashlib
import io
import json
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

from scripts.verify.m6.audit_client import empty_range_audit
from scripts.verify.m6.common import M6VerificationError, read_json_safely
from scripts.verify.m6.j61_catalog import (
    CATALOG_TASKS,
    DEFAULT_CASE,
    DEFAULT_MANIFEST,
    compare_recovery_snapshots,
    gc_confirm,
    main,
    r10_counter_delta,
    validate_case,
    validate_catalog_tables,
    validate_r10_consumer_errors,
    verify_walk_pages,
)

SOURCE_COMMIT = "a" * 40


def catalog_case() -> dict:
    return validate_case(read_json_safely(DEFAULT_CASE))


def coverage_table(task: str, operations: list[str]) -> dict:
    return {
        "schema": "m6-catalog-coverage/v1",
        "task": task,
        "source_commit": SOURCE_COMMIT,
        "coverage": [
            {"operation": operation, "case_id": f"{task}-offline-contract", "status": "passed"}
            for operation in operations
        ],
        "not_covered": ["live L3 behavior"],
    }


def complete_tables(case: dict | None = None) -> dict:
    checked_case = case or catalog_case()
    return {
        task: coverage_table(task, checked_case["catalog_tables"][task]["required_operations"])
        for task in CATALOG_TASKS
    }


def snapshot() -> dict:
    return {
        "collections": ["100", "200"],
        "partitions": ["100/default", "200/default"],
        "segments": {"segment-a": 120, "segment-b": 80},
        "index_status": {"100/vector-index": "Finished"},
        "replica_target_distribution": [
            {"replica_id": "replica-a", "channels": ["channel-1"], "segments": ["segment-a"]},
        ],
    }


class J61CatalogTests(unittest.TestCase):
    def test_cli_hashes_the_manifest_bytes_used_by_shared_validation(self) -> None:
        raw = DEFAULT_MANIFEST.read_bytes()
        with tempfile.TemporaryDirectory() as temporary_directory:
            manifest_path = Path(temporary_directory) / "manifest.json"
            manifest_path.write_bytes(raw)
            output = io.StringIO()
            with redirect_stdout(output):
                self.assertEqual(0, main(["--manifest", str(manifest_path)]))
        evidence = json.loads(output.getvalue())
        self.assertEqual(hashlib.sha256(raw).hexdigest(), evidence["manifest_sha256"])

    def test_cli_uses_shared_duplicate_key_rejection(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            manifest_path = Path(temporary_directory) / "manifest.json"
            manifest_path.write_text('{"source_commit":"a","source_commit":"b"}', encoding="utf-8")
            error_output = io.StringIO()
            with redirect_stdout(io.StringIO()), redirect_stderr(error_output):
                self.assertEqual(1, main(["--manifest", str(manifest_path)]))
        self.assertIn("input is not valid UTF-8 JSON", error_output.getvalue())

    def test_case_declares_three_independent_complete_catalogs(self) -> None:
        case = catalog_case()
        self.assertEqual(set(CATALOG_TASKS), set(case["catalog_tables"]))
        self.assertEqual(3, len(case["scenario_ids"]))

    def test_case_cannot_remove_a_required_operation_to_weaken_coverage(self) -> None:
        case = copy.deepcopy(catalog_case())
        case["catalog_tables"]["J61.2"]["required_operations"].pop()
        with self.assertRaisesRegex(M6VerificationError, "declaration is incomplete"):
            validate_case(case)

    def test_missing_catalog_table_is_rejected(self) -> None:
        tables = complete_tables()
        del tables["J61.2"]
        with self.assertRaisesRegex(M6VerificationError, "three independent"):
            validate_catalog_tables(tables, case=catalog_case(), source_commit=SOURCE_COMMIT)

    def test_missing_required_catalog_operation_is_rejected(self) -> None:
        case = catalog_case()
        tables = complete_tables(case)
        tables["J61.1"]["coverage"].pop()
        with self.assertRaisesRegex(M6VerificationError, "required catalog operation"):
            validate_catalog_tables(tables, case=case, source_commit=SOURCE_COMMIT)

    def test_failed_or_not_covered_operation_is_rejected(self) -> None:
        tables = complete_tables()
        tables["J61.3"]["coverage"][0]["status"] = "not-covered"
        with self.assertRaisesRegex(M6VerificationError, "incomplete or not passed"):
            validate_catalog_tables(tables, case=catalog_case(), source_commit=SOURCE_COMMIT)

    def test_catalogs_must_bind_to_same_source_commit(self) -> None:
        tables = complete_tables()
        tables["J61.2"]["source_commit"] = "b" * 40
        with self.assertRaisesRegex(M6VerificationError, "source commit"):
            validate_catalog_tables(tables, case=catalog_case(), source_commit=SOURCE_COMMIT)

    def test_recovery_snapshot_matches_when_unordered_sets_are_equivalent(self) -> None:
        before = snapshot()
        after = copy.deepcopy(before)
        after["collections"].reverse()
        after["replica_target_distribution"].reverse()
        self.assertEqual(before["segments"], compare_recovery_snapshots(before, after)["segments"])

    def test_recovery_rejects_segment_count_or_target_distribution_drift(self) -> None:
        before = snapshot()
        changed_segments = copy.deepcopy(before)
        del changed_segments["segments"]["segment-b"]
        changed_target = copy.deepcopy(before)
        changed_target["replica_target_distribution"][0]["channels"] = ["channel-2"]
        for after in (changed_segments, changed_target):
            with self.subTest(after=after), self.assertRaisesRegex(M6VerificationError, "changed the catalog"):
                compare_recovery_snapshots(before, after)

    def test_walk_with_prefix_accepts_exact_page_boundary_continuation(self) -> None:
        pages = [
            {"keys": [b"p/a", b"p/b"], "more": True, "next_start": b"p/b\x00"},
            {"keys": [b"p/c"], "more": False, "next_start": None},
        ]
        keys = verify_walk_pages(pages, prefix=b"p/", expected_keys=[b"p/a", b"p/b", b"p/c"])
        self.assertEqual([b"p/a", b"p/b", b"p/c"], keys)

    def test_walk_with_prefix_requires_an_observed_terminal_page_for_empty_scan(self) -> None:
        with self.assertRaisesRegex(M6VerificationError, "no pages"):
            verify_walk_pages([], prefix=b"p/", expected_keys=[])
        pages = [{"keys": [], "more": False, "next_start": None}]
        self.assertEqual([], verify_walk_pages(pages, prefix=b"p/", expected_keys=[]))

    def test_walk_with_prefix_rejects_lost_or_repeated_keys(self) -> None:
        valid = [
            {"keys": [b"p/a", b"p/b"], "more": True, "next_start": b"p/b\x00"},
            {"keys": [b"p/c"], "more": False, "next_start": None},
        ]
        with self.assertRaisesRegex(M6VerificationError, "lost or repeated"):
            verify_walk_pages(valid, prefix=b"p/", expected_keys=[b"p/a", b"p/b", b"p/c", b"p/d"])
        repeated = [
            valid[0],
            {"keys": [b"p/b", b"p/c"], "more": False, "next_start": None},
        ]
        with self.assertRaisesRegex(M6VerificationError, "duplicate or unordered"):
            verify_walk_pages(repeated, prefix=b"p/")

    def test_walk_with_prefix_rejects_wrong_last_key_plus_zero_boundary(self) -> None:
        pages = [
            {"keys": [b"p/a"], "more": True, "next_start": b"p/a"},
            {"keys": [b"p/b"], "more": False, "next_start": None},
        ]
        with self.assertRaisesRegex(M6VerificationError, "continuation"):
            verify_walk_pages(pages, prefix=b"p/")

    def test_gc_confirm_returns_false_when_backend_errors(self) -> None:
        def failed_prefix_read():
            raise OSError("backend unavailable")

        self.assertFalse(gc_confirm(failed_prefix_read))

    def test_gc_confirm_rejects_stop_iteration_before_an_iterator_is_obtained(self) -> None:
        def failed_prefix_read():
            raise StopIteration

        class FailedIterable:
            def __iter__(self):
                raise StopIteration

        self.assertFalse(gc_confirm(failed_prefix_read))
        self.assertFalse(gc_confirm(FailedIterable))
        self.assertFalse(gc_confirm(lambda: None))

    def test_gc_confirm_only_returns_true_for_a_successful_empty_read(self) -> None:
        self.assertTrue(gc_confirm(lambda: []))
        self.assertFalse(gc_confirm(lambda: [(b"collection/partition/item", b"value")]))

    def test_r10_nonzero_other_count_blocks_and_zero_delta_passes(self) -> None:
        before = empty_range_audit()
        after = dict(before)
        after["limited_range"] = 2
        delta = r10_counter_delta(before, after)
        self.assertEqual(2, delta["limited_range"])
        after["range_count_only_other_rejected"] = 1
        with self.assertRaisesRegex(M6VerificationError, "unexpected total-count"):
            r10_counter_delta(before, after)

    def test_r10_dependency_flag_and_revision_filtered_consumer_error_block(self) -> None:
        before = empty_range_audit()
        after = dict(before)
        after["unexpected_total_count_dependency_detected"] = True
        with self.assertRaisesRegex(M6VerificationError, "unexpected total-count"):
            r10_counter_delta(before, after)
        with self.assertRaisesRegex(M6VerificationError, "revision-filtered"):
            validate_r10_consumer_errors(1)
        validate_r10_consumer_errors(0)


if __name__ == "__main__":
    unittest.main()
