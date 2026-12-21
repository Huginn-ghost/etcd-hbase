#!/usr/bin/env python3
"""Exercise source manifests in Git checkouts with no origin/main reference."""
import importlib.util
from pathlib import Path
import subprocess
import tempfile
import unittest

spec = importlib.util.spec_from_file_location("j06_source", Path(__file__).with_name("j06-source.py"))
source = importlib.util.module_from_spec(spec)
spec.loader.exec_module(source)


class SourceManifestTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.git("init", "-q")
        self.git("config", "user.name", "fixture")
        self.git("config", "user.email", "fixture@example.invalid")
        (self.root / "file").write_text("public fixture")
        self.git("add", "file")
        self.git("-c", "user.name=fixture", "-c", "user.email=fixture@example.invalid", "commit", "-qm", "fixture")
        self.head = self.git("rev-parse", "HEAD")

    def git(self, *arguments):
        return subprocess.check_output(["git", "-C", str(self.root), *arguments], text=True).strip()

    def test_missing_remote_reference_does_not_block_ci_or_invent_a_base(self):
        metadata = source.capture(self.root)
        self.assertEqual(self.head, metadata["checkout"])
        self.assertIsNone(metadata["base"])
        self.assertFalse(metadata["tracked_dirty"])
        metadata = source.capture(self.root, {"after": self.head})
        self.assertEqual("ci-non-pr", metadata["checkout_kind"])
        self.assertIsNone(metadata["base"])

    def test_pull_request_event_keeps_head_and_target_distinct(self):
        event = {"pull_request": {"base": {"sha": "a" * 40}, "head": {"sha": self.head}}}
        metadata = source.capture(self.root, event)
        self.assertEqual(self.head, metadata["pr_head"])
        self.assertEqual("a" * 40, metadata["base"])
        self.assertEqual("pr-head", metadata["checkout_kind"])
        event["pull_request"]["head"]["sha"] = "b" * 40
        with self.assertRaises(ValueError):
            source.capture(self.root, event)

    def test_pull_request_merge_accepts_a_target_branch_that_has_advanced(self):
        event_base = self.head
        self.git("switch", "-q", "-c", "feature")
        (self.root / "feature").write_text("feature")
        self.git("add", "feature")
        self.git("-c", "user.name=fixture", "-c", "user.email=fixture@example.invalid",
                 "commit", "-qm", "feature")
        head = self.git("rev-parse", "HEAD")
        self.git("switch", "-q", "--detach", event_base)
        (self.root / "main").write_text("main")
        self.git("add", "main")
        self.git("-c", "user.name=fixture", "-c", "user.email=fixture@example.invalid",
                 "commit", "-qm", "main")
        integration_base = self.git("rev-parse", "HEAD")
        self.git("merge", "--no-ff", "--no-edit", "-q", "feature")
        merge = self.git("rev-parse", "HEAD")
        event = {"pull_request": {"base": {"sha": event_base}, "head": {"sha": head}}}
        metadata = source.capture(self.root, event)
        self.assertEqual(merge, metadata["checkout"])
        self.assertEqual([integration_base, head], metadata["parents"])
        self.assertEqual("pr-merge", metadata["checkout_kind"])

    def test_pull_request_merge_rejects_an_unrelated_integration_base(self):
        self.git("switch", "-q", "-c", "feature")
        (self.root / "feature").write_text("feature")
        self.git("add", "feature")
        self.git("-c", "user.name=fixture", "-c", "user.email=fixture@example.invalid",
                 "commit", "-qm", "feature")
        head = self.git("rev-parse", "HEAD")
        self.git("switch", "-q", "--orphan", "unrelated")
        for path in self.root.iterdir():
            if path.name != ".git":
                path.unlink()
        (self.root / "unrelated").write_text("unrelated")
        self.git("add", "unrelated")
        self.git("-c", "user.name=fixture", "-c", "user.email=fixture@example.invalid",
                 "commit", "-qm", "unrelated")
        unrelated_base = self.git("rev-parse", "HEAD")
        self.git("merge", "--allow-unrelated-histories", "--no-ff", "--no-edit", "-q", "feature")
        event = {"pull_request": {"base": {"sha": self.head}, "head": {"sha": head}}}
        with self.assertRaisesRegex(ValueError, "does not follow the event base"):
            source.capture(self.root, event)
        self.assertNotEqual(unrelated_base, self.head)

    def test_merge_allows_only_first_parent_on_current_main_when_event_base_is_unavailable(self):
        self.git("switch", "-q", "-c", "feature")
        (self.root / "feature").write_text("feature")
        self.git("add", "feature")
        self.git("commit", "-qm", "feature")
        head = self.git("rev-parse", "HEAD")
        self.git("switch", "-q", "--detach", self.head)
        (self.root / "main").write_text("main")
        self.git("add", "main")
        self.git("commit", "-qm", "main")
        integration_base = self.git("rev-parse", "HEAD")
        self.git("merge", "--no-ff", "--no-edit", "-q", "feature")
        merge = self.git("rev-parse", "HEAD")
        remote_directory = tempfile.TemporaryDirectory()
        self.addCleanup(remote_directory.cleanup)
        remote_path = Path(remote_directory.name) / "remote.git"
        subprocess.run(["git", "init", "--bare", "-q", remote_path], check=True)
        self.git("remote", "add", "origin", remote_path)
        self.git("push", "-q", "origin", f"{integration_base}:refs/heads/main")
        self.git("update-ref", "-d", "refs/remotes/origin/main")
        event_base = self.head
        object_path = self.root / ".git" / "objects" / event_base[:2] / event_base[2:]
        self.assertTrue(object_path.is_file())
        object_path.unlink()
        self.assert_not_git_object(event_base)
        self.assertFalse((self.root / ".git/refs/remotes/origin/main").exists())
        event = {"pull_request": {
            "base": {"sha": event_base, "ref": "main"},
            "head": {"sha": head},
        }}
        metadata = source.capture(self.root, event)
        self.assertEqual(merge, metadata["checkout"])
        self.assertEqual("pr-merge", metadata["checkout_kind"])

        clean = Path(self.directory.name) / "clean-source"
        subprocess.run(
            ["git", "clone", "--shared", "--quiet", "--no-checkout",
             str(self.root), str(clean)],
            check=True,
        )
        subprocess.run(["git", "-C", str(clean), "checkout", "--quiet", "--detach", merge], check=True)
        self.assertFalse((clean / ".git/refs/remotes/origin/main").exists())
        self.assertEqual("pr-merge", source.capture(clean, event)["checkout_kind"])

    def test_commit_message_text_cannot_add_fake_parent_headers(self):
        self.git("-c", "user.name=fixture", "-c", "user.email=fixture@example.invalid", "commit", "--allow-empty", "-qm", "fixture\n\nparent " + "c" * 40)
        metadata = source.capture(self.root)
        self.assertEqual([self.head], metadata["parents"])

    def test_malformed_revision_is_rejected(self):
        with self.assertRaises(ValueError):
            source.capture(self.root, {"pull_request": {"base": {"sha": "untrusted-value"}, "head": {"sha": self.head}}})

    def assert_not_git_object(self, revision):
        result = subprocess.run(
            ["git", "-C", str(self.root), "cat-file", "-e", f"{revision}^{{commit}}"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        self.assertNotEqual(0, result.returncode)


if __name__ == "__main__":
    unittest.main()
