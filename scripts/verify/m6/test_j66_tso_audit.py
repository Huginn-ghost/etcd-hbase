from __future__ import annotations

import os
import subprocess
import tempfile
import unittest
from pathlib import Path

from scripts.verify.m6 import j66_tso_audit as audit


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
PATCH_PATH = REPOSITORY_ROOT / "patches" / "milvus-v3.0.1" / "0001-tso-do-not-swallow-load-errors.patch"


GO_TEST = """package tsofixture

import (
    "errors"
    "testing"
)

var ErrUnavailable = errors.New("UNAVAILABLE")
var ErrDeadlineExceeded = errors.New("DEADLINE_EXCEEDED")
var ErrUnauthenticated = errors.New("UNAUTHENTICATED")
var ErrPermissionDenied = errors.New("PERMISSION_DENIED")
var ErrCanceled = errors.New("CANCELED")

func TestOnlyMissingKeyCanInitialize(t *testing.T) {
    if err := InitTimestamp(ErrIoKeyNotFound); err != nil {
        t.Fatalf("missing key should initialize as empty: %v", err)
    }
    backendErrors := []error{
        ErrUnavailable,
        ErrDeadlineExceeded,
        ErrUnauthenticated,
        ErrPermissionDenied,
        ErrCanceled,
    }
    for _, backendErr := range backendErrors {
        if err := InitTimestamp(backendErr); !errors.Is(err, backendErr) {
            t.Errorf("backend error %v must propagate, got %v", backendErr, err)
        }
    }
}
"""

BEFORE_PATCH = """package tsofixture

func loadTimestamp(err error) (int, error) {
    if err != nil {
        return 0, nil
    }
    return 1, nil
}

func InitTimestamp(loadErr error) error {
    _, err := loadTimestamp(loadErr)
    return err
}
"""

AFTER_PATCH = """package tsofixture

import (
    "errors"
    "fmt"
)

func loadTimestamp(err error) (int, error) {
    if err != nil {
        if errors.Is(err, ErrIoKeyNotFound) {
            return 0, nil
        }
        return 0, fmt.Errorf("load persisted TSO timestamp: %w", err)
    }
    return 1, nil
}

func InitTimestamp(loadErr error) error {
    _, err := loadTimestamp(loadErr)
    return err
}
"""


class J66TsoAuditTests(unittest.TestCase):
    def test_source_absence_is_reported_without_claiming_audit(self) -> None:
        report = audit.build_report(None, audit.DEFAULT_BASELINE)

        self.assertEqual("not_run", report["source_audit"]["status"])
        self.assertEqual(6, len(report["findings"]))
        self.assertFalse(report["r08_disposition"]["approved"])
        self.assertFalse(report["r08_disposition"]["r08_closed"])

    def test_fixed_targets_have_baseline_digests_but_allocator_does_not(self) -> None:
        baseline = audit.load_baseline(audit.DEFAULT_BASELINE)
        digests = baseline["sources"]["milvus"]["files"]

        for relative_path in audit.BASELINE_TARGETS:
            self.assertIn(relative_path, digests)
        self.assertFalse(any(path.startswith("internal/allocator/") for path in digests))

    def test_error_classifier_detects_swallow_before_and_boundary_after(self) -> None:
        before = audit.analyze_error_handling(BEFORE_PATCH)
        after = audit.analyze_error_handling(AFTER_PATCH)

        self.assertTrue(before["swallows_backend_error"])
        self.assertFalse(before["distinguishes_key_not_found_from_io_error"])
        self.assertFalse(after["swallows_backend_error"])
        self.assertTrue(after["distinguishes_key_not_found_from_io_error"])
        separate_branches = audit.analyze_error_handling(
            """func load(err error, backendErr error) (int, error) {
    if err != nil {
        if errors.Is(err, merr.ErrIoKeyNotFound) { return 0, nil }
    }
    if backendErr != nil { return 0, backendErr }
    return 1, nil
}
"""
        )
        self.assertFalse(separate_branches["distinguishes_key_not_found_from_io_error"])

    def test_go_comments_and_literals_do_not_create_error_findings(self) -> None:
        source = '''/* comment with braces {
   and a second line }
*/
func loadTimestamp(err error) (int, error) {
    // if err != nil { return 0, nil }
    note := `if err != nil { return 0, nil }`
    _ = note
    if err != nil {
        return 0, err
    }
    return 1, nil
}
'''

        self.assertEqual(["loadTimestamp"], [name for name, _ in audit._function_blocks(source)])
        result = audit.analyze_error_handling(source)

        self.assertFalse(result["swallows_backend_error"])

    def test_go_fixture_fails_before_and_passes_after_minimal_fix(self) -> None:
        with tempfile.TemporaryDirectory(prefix="j66-tso-fixture-") as temporary_directory:
            fixture = Path(temporary_directory)
            temporary_build = fixture / "go-tmp"
            go_cache = fixture / "go-cache"
            temporary_build.mkdir()
            go_cache.mkdir()
            environment = os.environ | {"GOTMPDIR": str(temporary_build), "GOCACHE": str(go_cache)}
            (fixture / "go.mod").write_text("module example.test/tsofixture\n\ngo 1.21\n", encoding="utf-8")
            (fixture / "tso.go").write_text(
                BEFORE_PATCH.replace("package tsofixture", "package tsofixture\n\nimport \"errors\"\n\nvar ErrIoKeyNotFound = errors.New(\"key not found\")"),
                encoding="utf-8",
            )
            (fixture / "tso_test.go").write_text(GO_TEST, encoding="utf-8")

            before = subprocess.run(
                ["go", "test", "-count=1", "./..."],
                cwd=fixture,
                env=environment,
                check=False,
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(0, before.returncode, before.stdout + before.stderr)
            self.assertIn("must propagate", before.stdout + before.stderr)

            (fixture / "tso.go").write_text(
                AFTER_PATCH.replace(
                    ")\n\nfunc loadTimestamp",
                    ")\n\nvar ErrIoKeyNotFound = errors.New(\"key not found\")\n\nfunc loadTimestamp",
                    1,
                ),
                encoding="utf-8",
            )
            after = subprocess.run(
                ["go", "test", "-count=1", "./..."],
                cwd=fixture,
                env=environment,
                check=False,
                capture_output=True,
                text=True,
            )
            self.assertEqual(0, after.returncode, after.stdout + after.stderr)

    def test_patch_draft_propagates_all_non_not_found_errors(self) -> None:
        patch_text = PATCH_PATH.read_text(encoding="utf-8")

        self.assertIn("errors.Is(err, merr.ErrIoKeyNotFound)", patch_text)
        self.assertIn("return typeutil.ZeroTime, err", patch_text)
        self.assertRegex(patch_text, r"(?m)^@@ -\d+,\d+ \+\d+,\d+ @@")
        self.assertNotRegex(patch_text, r"(?m)^@@\s*$")
        for status in ("UNAVAILABLE", "DEADLINE_EXCEEDED", "UNAUTHENTICATED", "PERMISSION_DENIED", "CANCELED"):
            self.assertIn(status, patch_text)


if __name__ == "__main__":
    unittest.main()
