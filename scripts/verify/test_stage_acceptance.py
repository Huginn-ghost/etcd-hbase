#!/usr/bin/env python3
"""Target stage manifests, candidate records, event gates, and reconcile isolation."""

from __future__ import annotations

import copy
import hashlib
import importlib.util
import json
import shlex
from pathlib import Path
import subprocess
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location(
    "stage_acceptance", ROOT / "scripts/verify/stage_acceptance.py"
)
STAGE_ACCEPTANCE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(STAGE_ACCEPTANCE)


def complete_manifest(stage: str = "M9") -> dict:
    final_task = "J99"
    return {
        "schema": STAGE_ACCEPTANCE.MANIFEST_SCHEMA,
        "stages": {
            stage: {
                "stage": stage,
                "final_task": final_task,
                "acceptance_status": "not_signed",
                "required_tasks": [final_task],
                "tasks": [
                    {"id": final_task, "status": "registered", "pull_requests": [19]},
                ],
                "runner": {
                    "status": "registered",
                    "checks": [{"group": "test-group", "tasks": [final_task]}],
                    "required_tasks": [final_task],
                    "entries": ["scripts/verify/m4.sh"],
                },
                "production_only": [],
            },
        },
    }


def candidate_for(manifest: dict, stage: str = "M9", base_sha: str = "a" * 40):
    declaration, blockers = STAGE_ACCEPTANCE.validate_manifest(manifest, stage)
    if blockers:
        raise AssertionError(blockers)
    manifest_bytes = json.dumps(
        manifest, ensure_ascii=False, sort_keys=True
    ).encode("utf-8")
    merged = [
        {
            "number": number,
            "merge_commit": "b" * 40,
            "head_sha": "c" * 40,
            "tasks": task_ids,
            "url": f"https://example.invalid/pull/{number}",
        }
        for number, task_ids in STAGE_ACCEPTANCE._task_pull_requests(declaration).items()
    ]
    candidate = STAGE_ACCEPTANCE.build_candidate(
        stage,
        declaration,
        hashlib.sha256(manifest_bytes).hexdigest(),
        base_sha,
        merged,
    )
    return candidate, manifest_bytes


def production_manifest() -> dict:
    manifest = complete_manifest()
    declaration = manifest["stages"]["M9"]
    declaration["required_tasks"] = ["J99"]
    declaration["tasks"] = [
        {"id": "J99", "status": "aggregate", "pull_requests": [], "subtasks": ["J99.1"]},
        {"id": "J99.1", "status": "production_only", "pull_requests": []},
    ]
    declaration["production_only"] = [{
        "id": "J99.1-request-distribution",
        "owner": "J99.1",
        "reason_code": STAGE_ACCEPTANCE.PRODUCTION_ONLY_REASON,
        "reason": "需要真实目标环境流量；隔离环境无法复现。",
    }]
    return manifest


class ManifestValidationTest(unittest.TestCase):
    def test_manifest_registers_all_stages_and_keeps_unverified_stages_blocked(self):
        path = ROOT / "docs/testing/stage-candidates/manifest.json"
        manifest = json.loads(path.read_text(encoding="utf-8"))
        self.assertEqual([f"M{number}" for number in range(9)],
                         STAGE_ACCEPTANCE.registered_stages(manifest))
        stages = STAGE_ACCEPTANCE.registered_stages(manifest)
        self.assertEqual(len(stages), len({STAGE_ACCEPTANCE.candidate_path(stage) for stage in stages}))
        self.assertEqual(len(stages), len({STAGE_ACCEPTANCE.candidate_branch(stage) for stage in stages}))

        for stage in ("M0", "M4"):
            with self.subTest(stage=stage):
                _, blockers = STAGE_ACCEPTANCE.validate_manifest(manifest, stage)
                self.assertEqual([], blockers)

        _, m5_blockers = STAGE_ACCEPTANCE.validate_manifest(manifest, "M5")
        self.assertEqual(
            ["J51.3: task/PR mapping not registered"],
            [blocker for blocker in m5_blockers if not blocker.startswith("runner:")],
        )
        self.assertTrue(any(blocker.startswith("runner:") for blocker in m5_blockers))
        _, m6_blockers = STAGE_ACCEPTANCE.validate_manifest(manifest, "M6")
        self.assertTrue(any("runner:" in blocker for blocker in m6_blockers))

    def test_cross_stage_attribution_and_production_exceptions_remain_explicit(self):
        manifest = json.loads(
            (ROOT / "docs/testing/stage-candidates/manifest.json").read_text(encoding="utf-8")
        )
        m2 = manifest["stages"]["M2"]
        self.assertEqual("M3", next(task for task in m2["tasks"] if task["id"] == "J28.2")["attribution"])
        self.assertEqual("M4", next(task for task in m2["tasks"] if task["id"] == "J29.4")["attribution"])
        self.assertEqual([], manifest["stages"]["M5"]["production_only"])

        m7, blockers = STAGE_ACCEPTANCE.validate_manifest(manifest, "M7")
        self.assertTrue(blockers)
        self.assertEqual({"J71.1", "J75"},
                         {item["owner"] for item in m7["production_only"]})
        self.assertFalse(any("J71.1:" in blocker or "J75:" in blocker for blocker in blockers))
        for runnable_task in ("J71.2", "J75.1", "J75.2"):
            self.assertTrue(any(runnable_task in blocker for blocker in blockers))

    def test_future_registered_stage_does_not_need_a_code_constant(self):
        manifest = complete_manifest()
        declaration, blockers = STAGE_ACCEPTANCE.validate_manifest(manifest, "M9")
        self.assertEqual("J99", declaration["final_task"])
        self.assertEqual([], blockers)
        self.assertEqual("codex/stage-acceptance-m9", STAGE_ACCEPTANCE.candidate_branch("M9"))
        self.assertEqual("docs/testing/stage-candidates/M9.json",
                         STAGE_ACCEPTANCE.candidate_path("M9"))

    def test_unregistered_task_blocks_and_aggregate_cycle_is_rejected(self):
        manifest = complete_manifest()
        manifest["stages"]["M9"]["tasks"][0] = {
            "id": "J99", "status": "unregistered", "pull_requests": []
        }
        _, blockers = STAGE_ACCEPTANCE.validate_manifest(manifest, "M9")
        self.assertEqual(["J99: task/PR mapping not registered"], blockers)

        declaration = manifest["stages"]["M9"]
        declaration["tasks"] = [
            {"id": "J99", "status": "aggregate", "pull_requests": [], "subtasks": ["J99.1"]},
            {"id": "J99.1", "status": "aggregate", "pull_requests": [], "subtasks": ["J99"]},
        ]
        declaration["runner"]["required_tasks"] = ["J99"]
        declaration["runner"]["checks"] = [{"group": "test-group", "tasks": ["J99"]}]
        with self.assertRaisesRegex(STAGE_ACCEPTANCE.StageAcceptanceError, "cycle"):
            STAGE_ACCEPTANCE.validate_manifest(manifest, "M9")

    def test_production_skip_requires_one_reachable_production_task_per_exception(self):
        manifest = production_manifest()
        _, blockers = STAGE_ACCEPTANCE.validate_manifest(manifest, "M9")
        self.assertEqual([], blockers)
        manifest["stages"]["M9"]["production_only"][0]["owner"] = "J99.2"
        with self.assertRaisesRegex(STAGE_ACCEPTANCE.StageAcceptanceError, "owners"):
            STAGE_ACCEPTANCE.validate_manifest(manifest, "M9")

    def test_manifest_rejects_invalid_stage_header_task_and_runner_fields(self):
        invalid_declarations = (
            (
                "acceptance_status",
                "signed",
                "acceptance status",
            ),
            (
                "required_tasks",
                [],
                "required task list",
            ),
            (
                "runner",
                {"entries": ["../outside.sh"]},
                "entry path",
            ),
        )
        for field, replacement, error_pattern in invalid_declarations:
            with self.subTest(field=field):
                manifest = complete_manifest()
                declaration = manifest["stages"]["M9"]
                if field == "runner":
                    declaration["runner"].update(replacement)
                else:
                    declaration[field] = replacement
                with self.assertRaisesRegex(
                    STAGE_ACCEPTANCE.StageAcceptanceError, error_pattern
                ):
                    STAGE_ACCEPTANCE.validate_manifest(manifest, "M9")

        manifest = complete_manifest()
        manifest["stages"]["M9"]["tasks"][0]["status"] = "aggregate"
        with self.assertRaisesRegex(
            STAGE_ACCEPTANCE.StageAcceptanceError, "has no subtasks|subtasks"
        ):
            STAGE_ACCEPTANCE.validate_manifest(manifest, "M9")

        manifest = complete_manifest()
        declaration = manifest["stages"]["M9"]
        declaration.pop("final_task")
        declaration.pop("tasks")
        with self.assertRaisesRegex(
            STAGE_ACCEPTANCE.StageAcceptanceError, "final task is missing"
        ):
            STAGE_ACCEPTANCE.validate_manifest(manifest, "M9")


class CandidateEvidenceTest(unittest.TestCase):
    def setUp(self):
        self.manifest = complete_manifest()
        self.candidate, self.manifest_bytes = candidate_for(self.manifest)
        self.base_sha = "a" * 40

    def test_candidate_accepts_current_manifest_and_merged_ancestor(self):
        errors = STAGE_ACCEPTANCE.validate_candidate(
            self.manifest,
            self.candidate,
            self.manifest_bytes,
            "M9",
            self.base_sha,
            lambda merge_sha, base_sha: merge_sha == "b" * 40 and base_sha == self.base_sha,
        )
        self.assertEqual([], errors)

    def test_replayed_source_requires_both_registered_shas_and_main_ancestry(self):
        original_sha, replay_sha = "b" * 40, "e" * 40
        declaration = self.manifest["stages"]["M9"]
        declaration["source_replays"] = [{
            "number": 19, "merge_commit": original_sha, "main_commit": replay_sha,
            "reason": "Reapplied after main was rebuilt",
        }]
        candidate, raw_manifest = candidate_for(self.manifest)
        source = candidate["merged_pull_requests"][0]
        merged = {
            "number": 19, "state": "MERGED", "baseRefName": "main",
            "mergedAt": "2026-12-21T00:00:00Z", "mergeCommit": {"oid": original_sha},
            "headRefOid": source["head_sha"], "url": source["url"],
        }

        def is_ancestor(sha, base):
            return (sha, base) == (replay_sha, self.base_sha)

        replay = declaration["source_replays"][0]
        with patch.object(STAGE_ACCEPTANCE, "_is_ancestor",
                          side_effect=lambda sha, base, root: is_ancestor(sha, base)):
            record, error = STAGE_ACCEPTANCE._check_pr(19, ["J99"], merged, self.base_sha, ROOT, replay)
            self.assertIsNone(error)
            self.assertEqual(original_sha, record["merge_commit"])
            self.assertEqual(replay_sha, record["main_commit"])
            merged["mergeCommit"]["oid"] = "f" * 40
            _, error = STAGE_ACCEPTANCE._check_pr(19, ["J99"], merged, self.base_sha, ROOT, replay)
            self.assertIn("original merge SHA does not match", error)

        candidate["merged_pull_requests"] = [record]
        self.assertEqual([], STAGE_ACCEPTANCE.validate_candidate(
            self.manifest, candidate, raw_manifest, "M9", self.base_sha, is_ancestor,
        ))
        self.assertIn("candidate PR #19 is not merged into the current base",
                      STAGE_ACCEPTANCE.validate_candidate(
                          self.manifest, candidate, raw_manifest, "M9", self.base_sha, lambda *_: False,
                      ))
        record["main_commit"] = "f" * 40
        self.assertIn("candidate PR #19 does not match its registered replay",
                      STAGE_ACCEPTANCE.validate_candidate(
                          self.manifest, candidate, raw_manifest, "M9", self.base_sha, lambda *_: True,
                      ))

    def test_candidate_rejects_stale_base_mapping_or_non_ancestor_merge(self):
        self.candidate["task_registrations"][0]["pull_requests"] = [20]
        errors = STAGE_ACCEPTANCE.validate_candidate(
            self.manifest, self.candidate, self.manifest_bytes, "M9", "d" * 40,
            lambda merge_sha, base_sha: False,
        )
        self.assertIn("candidate base SHA is stale", errors)
        self.assertIn("candidate task registrations do not match the manifest", errors)
        self.assertIn("candidate PR #19 is not merged into the current base", errors)

    def test_candidate_binds_production_only_skip_to_manifest(self):
        manifest = production_manifest()
        candidate, manifest_bytes = candidate_for(manifest)
        self.assertEqual(["J99.1"], [item["owner"] for item in candidate["production_only"]])
        candidate["production_only"] = []
        errors = STAGE_ACCEPTANCE.validate_candidate(
            manifest, candidate, manifest_bytes, "M9", self.base_sha,
            lambda merge_sha, base_sha: True,
        )
        self.assertIn("candidate production-only exceptions do not match the manifest", errors)

    def test_candidate_event_accepts_one_generated_record_for_the_current_stage(self):
        candidate = self.candidate
        head_sha = "e" * 40
        event = {
            "repository": {"full_name": STAGE_ACCEPTANCE.UPSTREAM_REPOSITORY},
            "pull_request": {
                "base": {
                    "ref": "main", "sha": self.base_sha,
                    "repo": {"full_name": STAGE_ACCEPTANCE.UPSTREAM_REPOSITORY},
                },
                "head": {
                    "ref": STAGE_ACCEPTANCE.candidate_branch("M9"), "sha": head_sha,
                    "repo": {"full_name": STAGE_ACCEPTANCE.FORK_REPOSITORY},
                },
            },
        }
        candidate_bytes = json.dumps(candidate, sort_keys=True).encode("utf-8")
        with (patch.object(STAGE_ACCEPTANCE, "_changed_paths", return_value=[
                    STAGE_ACCEPTANCE.candidate_path("M9")]),
              patch.object(STAGE_ACCEPTANCE, "_run", return_value=self.base_sha),
              patch.object(STAGE_ACCEPTANCE, "_run_bytes", side_effect=[
                  self.manifest_bytes, candidate_bytes,
              ]),
              patch.object(STAGE_ACCEPTANCE, "_is_ancestor", return_value=True)):
            result = STAGE_ACCEPTANCE.validate_pull_request(
                event, STAGE_ACCEPTANCE.UPSTREAM_REPOSITORY, self.base_sha, head_sha, ROOT
            )
        self.assertTrue(result["candidate"])
        self.assertEqual("M9", result["stage"])
        self.assertEqual(head_sha, result["candidate_sha"])

    def test_candidate_event_rejects_extra_paths_wrong_branch_and_moved_base(self):
        event = {
            "repository": {"full_name": STAGE_ACCEPTANCE.UPSTREAM_REPOSITORY},
            "pull_request": {
                "base": {
                    "ref": "main", "sha": self.base_sha,
                    "repo": {"full_name": STAGE_ACCEPTANCE.UPSTREAM_REPOSITORY},
                },
                "head": {
                    "ref": STAGE_ACCEPTANCE.candidate_branch("M9"), "sha": "e" * 40,
                    "repo": {"full_name": STAGE_ACCEPTANCE.FORK_REPOSITORY},
                },
            },
        }
        with patch.object(STAGE_ACCEPTANCE, "_changed_paths", return_value=[
            STAGE_ACCEPTANCE.candidate_path("M9"), "README.md",
        ]):
            with self.assertRaisesRegex(STAGE_ACCEPTANCE.StageAcceptanceError, "only one generated"):
                STAGE_ACCEPTANCE.validate_pull_request(
                    event, STAGE_ACCEPTANCE.UPSTREAM_REPOSITORY, self.base_sha, "e" * 40, ROOT
                )

        with patch.object(STAGE_ACCEPTANCE, "_changed_paths", return_value=[
            STAGE_ACCEPTANCE.candidate_path("M9"),
        ]):
            event["pull_request"]["head"]["ref"] = "codex/unrelated"
            with self.assertRaisesRegex(STAGE_ACCEPTANCE.StageAcceptanceError, "fork, branch"):
                STAGE_ACCEPTANCE.validate_pull_request(
                    event, STAGE_ACCEPTANCE.UPSTREAM_REPOSITORY, self.base_sha, "e" * 40, ROOT
                )

            event["pull_request"]["head"]["ref"] = STAGE_ACCEPTANCE.candidate_branch("M9")
            with patch.object(STAGE_ACCEPTANCE, "_run", return_value="f" * 40):
                with self.assertRaisesRegex(STAGE_ACCEPTANCE.StageAcceptanceError, "main moved"):
                    STAGE_ACCEPTANCE.validate_pull_request(
                        event, STAGE_ACCEPTANCE.UPSTREAM_REPOSITORY,
                        self.base_sha, "e" * 40, ROOT,
                    )

    def test_candidate_manifest_hash_uses_exact_file_bytes(self):
        changed_bytes = self.manifest_bytes + b"\n"
        errors = STAGE_ACCEPTANCE.validate_candidate(
            self.manifest, self.candidate, changed_bytes, "M9", self.base_sha,
            lambda merge_sha, base_sha: True,
        )
        self.assertIn("candidate manifest digest is stale", errors)

    def test_candidate_rejects_metadata_index_and_source_identity_errors(self):
        candidate = copy.deepcopy(self.candidate)
        candidate["unexpected"] = True
        candidate["merged_pull_requests"].append({
            "number": "19",
            "merge_commit": "b" * 40,
            "head_sha": "c" * 40,
            "tasks": ["J99"],
            "url": "https://example.invalid/pull/19",
        })
        candidate["merged_pull_requests"][0]["head_sha"] = "short"
        errors = STAGE_ACCEPTANCE.validate_candidate(
            self.manifest, candidate, self.manifest_bytes, "M9", self.base_sha,
            lambda merge_sha, base_sha: False,
        )
        self.assertIn("candidate fields do not match the registered schema", errors)
        self.assertIn("candidate pull request data is malformed", errors)
        self.assertIn("candidate PR #19 has no full head SHA", errors)
        self.assertIn("candidate PR #19 is not merged into the current base", errors)

        candidate = copy.deepcopy(self.candidate)
        candidate["merged_pull_requests"] = {}
        candidate["production_only"] = []
        errors = STAGE_ACCEPTANCE.validate_candidate(
            self.manifest, candidate, self.manifest_bytes, "M9", self.base_sha,
            lambda merge_sha, base_sha: self.fail("invalid PR index must stop ancestry checks"),
        )
        self.assertEqual(errors[-1], "candidate merged pull requests are invalid")
        self.assertNotIn(
            "candidate production-only exceptions do not match the manifest", errors
        )


class ReconcileTest(unittest.TestCase):
    def test_all_mode_isolates_stage_failure_and_reads_one_manifest_snapshot(self):
        manifest = {
            "schema": STAGE_ACCEPTANCE.MANIFEST_SCHEMA,
            "stages": {"M9": {}, "M10": {}},
        }
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            arguments = SimpleNamespace(
                repo=STAGE_ACCEPTANCE.UPSTREAM_REPOSITORY,
                fork=STAGE_ACCEPTANCE.FORK_REPOSITORY,
                gh=root / "gh", stage="all", apply=False, create_only=False,
            )
            arguments.gh.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            arguments.gh.chmod(0o755)

            def reconcile_one(gh, repo, fork, stage, **kwargs):
                if stage == "M9":
                    raise STAGE_ACCEPTANCE.StageAcceptanceError("source PR lookup failed")
                return {"stage": stage, "status": "ready", "reason": []}

            with (patch.object(STAGE_ACCEPTANCE, "_preflight_identity") as identity,
                  patch.object(STAGE_ACCEPTANCE, "_source_pr_index", return_value={}) as sources,
                  patch.object(STAGE_ACCEPTANCE, "_load_main_manifest", return_value=(
                      root, "a" * 40, b"manifest", manifest,
                  )) as load_manifest,
                  patch.object(STAGE_ACCEPTANCE, "_reconcile_stage", side_effect=reconcile_one)):
                exit_code, result = STAGE_ACCEPTANCE.reconcile(arguments)

        identity.assert_called_once()
        sources.assert_called_once()
        load_manifest.assert_called_once_with(STAGE_ACCEPTANCE.UPSTREAM_REPOSITORY)
        self.assertEqual(1, exit_code)
        self.assertEqual("partial", result["status"])
        self.assertEqual(["M9", "M10"], [item["stage"] for item in result["stages"]])
        self.assertEqual("error", result["stages"][0]["status"])
        self.assertEqual("ready", result["stages"][1]["status"])

    def test_candidate_lookup_is_scoped_to_the_publisher_fork_and_includes_closed_prs(self):
        upstream = STAGE_ACCEPTANCE.UPSTREAM_REPOSITORY
        fork = STAGE_ACCEPTANCE.FORK_REPOSITORY
        closed = {
            "number": 19, "state": "closed", "merged_at": "2026-12-21T00:00:00Z",
            "html_url": f"https://github.com/{upstream}/pull/19", "head": {"sha": "a" * 40},
        }
        with patch.object(STAGE_ACCEPTANCE, "_run", return_value=json.dumps([[], [closed]])) as run:
            actual = STAGE_ACCEPTANCE._find_stage_pull_request("/usr/bin/gh", upstream, fork, "M9")
        self.assertEqual({"number": 19, "state": "MERGED", "url": closed["html_url"],
                          "headRefOid": "a" * 40}, actual)
        run.assert_called_once_with([
            "/usr/bin/gh", "api", "--method", "GET", "--paginate", "--slurp",
            f"repos/{upstream}/pulls", "-f", "state=all", "-f", "base=main",
            "-f", "per_page=100", "-f", "head=Huginn-ghost:codex/stage-acceptance-m9",
        ])

    def test_create_only_publishes_ready_stage_once_and_leaves_open_candidate_untouched(self):
        manifest = complete_manifest()
        existing = {"number": 20, "state": "OPEN", "headRefOid": "b" * 40}
        new_pr = {"status": "created", "pull_request": 20, "head": "b" * 40}
        arguments = (
            "/usr/bin/gh", STAGE_ACCEPTANCE.UPSTREAM_REPOSITORY, STAGE_ACCEPTANCE.FORK_REPOSITORY,
            "M9", "a" * 40, json.dumps(manifest).encode(), manifest, ROOT,
        )
        with (patch.object(STAGE_ACCEPTANCE, "_find_stage_pull_request", side_effect=[None, existing]),
              patch.object(STAGE_ACCEPTANCE, "_runner_tree_blockers", return_value=[]),
              patch.object(STAGE_ACCEPTANCE, "_check_pr", return_value=({"number": 19}, None)) as check_pr,
              patch.object(STAGE_ACCEPTANCE, "_publish_candidate", return_value=new_pr) as publish):
            created = STAGE_ACCEPTANCE._reconcile_stage(*arguments, apply=True, create_only=True, source_prs={19: {}})
            opened = STAGE_ACCEPTANCE._reconcile_stage(*arguments, apply=True, create_only=True, source_prs={19: {}})
        self.assertEqual("created", created["status"])
        self.assertEqual("open", opened["status"])
        self.assertEqual(existing, opened["known_pr"])
        publish.assert_called_once()
        check_pr.assert_called_once()

    def test_missing_source_pr_leaves_stage_waiting_without_publishing(self):
        manifest = complete_manifest()
        with (patch.object(STAGE_ACCEPTANCE, "_find_stage_pull_request", return_value=None),
              patch.object(STAGE_ACCEPTANCE, "_runner_tree_blockers", return_value=[]),
              patch.object(STAGE_ACCEPTANCE, "_publish_candidate") as publish):
            result = STAGE_ACCEPTANCE._reconcile_stage(
                "/usr/bin/gh", STAGE_ACCEPTANCE.UPSTREAM_REPOSITORY,
                STAGE_ACCEPTANCE.FORK_REPOSITORY, "M9", "a" * 40,
                json.dumps(manifest).encode(), manifest, ROOT,
                apply=True, create_only=True, source_prs={},
            )
        self.assertEqual("waiting_prerequisites", result["status"])
        self.assertEqual(["PR #19: source PR unavailable on upstream main"], result["reason"])
        publish.assert_not_called()

    def test_commit_candidate_reuses_exact_remote_record_and_protects_branch_lease(self):
        with tempfile.TemporaryDirectory(prefix="stage-candidate-idempotency-") as temporary:
            root = Path(temporary)
            upstream = root / "upstream"
            fork = root / "fork.git"
            git_root = root / "reconcile"
            push_log = root / "pushes.log"
            self._init_upstream(upstream)
            self._init_bare(fork)
            self._install_push_counter(fork, push_log)

            manifest = complete_manifest()
            manifest_bytes = json.dumps(
                manifest, ensure_ascii=False, sort_keys=True
            ).encode("utf-8")
            (upstream / STAGE_ACCEPTANCE.MANIFEST_PATH).parent.mkdir(parents=True, exist_ok=True)
            (upstream / STAGE_ACCEPTANCE.MANIFEST_PATH).write_bytes(manifest_bytes)
            runner_entry = upstream / "scripts/verify/m4.sh"
            runner_entry.parent.mkdir(parents=True, exist_ok=True)
            runner_entry.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            self._git(upstream, "add", "--all")
            self._git(upstream, "commit", "--quiet", "-m", "register stage")
            (upstream / "source-pr.txt").write_text("merged source PR\n", encoding="utf-8")
            self._git(upstream, "add", "source-pr.txt")
            self._git(upstream, "commit", "--quiet", "-m", "merge source PR")
            base_sha = self._git(upstream, "rev-parse", "HEAD")

            self._git(git_root, "init", "--quiet")
            self._git(git_root, "remote", "add", "upstream", str(upstream))
            self._git(git_root, "fetch", "--quiet", "upstream", "main")
            self._git(git_root, "checkout", "--quiet", "--detach", base_sha)
            declaration, blockers = STAGE_ACCEPTANCE.validate_manifest(manifest, "M9")
            self.assertEqual([], blockers)
            candidate = STAGE_ACCEPTANCE.build_candidate(
                "M9",
                declaration,
                hashlib.sha256(manifest_bytes).hexdigest(),
                base_sha,
                [{
                    "number": 19,
                    "merge_commit": base_sha,
                    "head_sha": base_sha,
                    "tasks": ["J99"],
                    "url": "https://example.invalid/pull/19",
                }],
            )
            branch = STAGE_ACCEPTANCE.candidate_branch("M9")

            first_sha, _ = STAGE_ACCEPTANCE._commit_candidate(
                "test/fork", "M9", base_sha, candidate, git_root, str(fork)
            )
            first_push_count = self._push_count(push_log)
            second_sha, old_remote_sha = STAGE_ACCEPTANCE._commit_candidate(
                "test/fork", "M9", base_sha, candidate, git_root, str(fork)
            )
            self.assertEqual(first_sha, second_sha)
            self.assertEqual(first_sha, old_remote_sha)
            self.assertEqual(first_push_count, self._push_count(push_log))

            changed_candidate = copy.deepcopy(candidate)
            changed_candidate["merged_pull_requests"][0]["head_sha"] = "d" * 40
            changed_content_sha, expected_remote_sha = STAGE_ACCEPTANCE._commit_candidate(
                "test/fork", "M9", base_sha, changed_candidate, git_root, str(fork)
            )
            self.assertNotEqual(first_sha, changed_content_sha)
            self.assertEqual(first_sha, expected_remote_sha)
            content_push_count = self._push_count(push_log)
            self.assertEqual(first_push_count + 1, content_push_count)

            (upstream / "main-advance.txt").write_text("advanced main\n", encoding="utf-8")
            self._git(upstream, "add", "main-advance.txt")
            self._git(upstream, "commit", "--quiet", "-m", "advance main")
            advanced_sha = self._git(upstream, "rev-parse", "HEAD")
            self._git(git_root, "fetch", "--quiet", "upstream", "main")
            advanced_candidate = STAGE_ACCEPTANCE.build_candidate(
                "M9",
                declaration,
                hashlib.sha256(manifest_bytes).hexdigest(),
                advanced_sha,
                changed_candidate["merged_pull_requests"],
            )
            updated_sha, prior_remote_sha = STAGE_ACCEPTANCE._commit_candidate(
                "test/fork", "M9", advanced_sha, advanced_candidate, git_root, str(fork)
            )
            self.assertNotEqual(first_sha, updated_sha)
            self.assertEqual(changed_content_sha, prior_remote_sha)
            self.assertEqual(
                advanced_sha,
                self._git(git_root, "rev-parse", f"{updated_sha}^"),
            )

            edit_root = root / "unexpected-edit"
            self._git(root, "clone", "--quiet", "--branch", branch, str(fork), str(edit_root))
            self._git(edit_root, "config", "user.name", "Unexpected editor")
            self._git(edit_root, "config", "user.email", "editor@example.invalid")
            (edit_root / "unexpected.txt").write_text("manual edit\n", encoding="utf-8")
            self._git(edit_root, "add", "unexpected.txt")
            self._git(edit_root, "commit", "--quiet", "-m", "unexpected branch edit")
            self._git(edit_root, "push", "--quiet", "origin", branch)
            unexpected_sha = self._git(
                root, "--git-dir", str(fork), "rev-parse", f"refs/heads/{branch}"
            )
            unexpected_push_count = self._push_count(push_log)

            with self.assertRaisesRegex(STAGE_ACCEPTANCE.StageAcceptanceError, "not based on an ancestor"):
                STAGE_ACCEPTANCE._commit_candidate(
                    "test/fork", "M9", advanced_sha, advanced_candidate, git_root, str(fork)
                )
            self.assertEqual(unexpected_sha, self._git(
                root, "--git-dir", str(fork), "rev-parse", f"refs/heads/{branch}"
            ))
            self.assertEqual(unexpected_push_count, self._push_count(push_log))

    def _init_upstream(self, repository: Path) -> None:
        self._git(repository, "init", "--quiet")
        self._git(repository, "config", "user.name", "Stage acceptance test")
        self._git(repository, "config", "user.email", "stage-test@example.invalid")
        self._git(repository, "checkout", "--quiet", "-b", "main")

    def _init_bare(self, repository: Path) -> None:
        self._git(repository.parent, "init", "--quiet", "--bare", str(repository))

    def _install_push_counter(self, repository: Path, push_log: Path) -> None:
        hook = repository / "hooks/pre-receive"
        hook.write_text(
            "#!/bin/sh\ncat >/dev/null\nprintf 'push\\n' >> " + shlex.quote(str(push_log)) + "\n",
            encoding="utf-8",
        )
        hook.chmod(0o755)

    def _push_count(self, push_log: Path) -> int:
        if not push_log.exists():
            return 0
        return len(push_log.read_text(encoding="utf-8").splitlines())

    def _git(self, cwd: Path, *arguments: str) -> str:
        if arguments[0] == "init" and not cwd.exists():
            cwd.mkdir(parents=True)
        result = subprocess.run(
            ["git", *arguments], cwd=cwd, check=False, capture_output=True, text=True
        )
        if result.returncode != 0:
            raise AssertionError(result.stderr.strip())
        return result.stdout.strip()

    def test_closed_or_merged_candidate_pull_request_is_never_reopened(self):
        self.assertEqual("unchanged", STAGE_ACCEPTANCE._pull_request_action("OPEN", "same", "same"))
        self.assertEqual("updated", STAGE_ACCEPTANCE._pull_request_action("OPEN", "old", "new"))
        self.assertEqual("closed", STAGE_ACCEPTANCE._pull_request_action("CLOSED"))
        self.assertEqual("already_merged", STAGE_ACCEPTANCE._pull_request_action("MERGED"))
        self.assertEqual("create", STAGE_ACCEPTANCE._pull_request_action(None, "", "new"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
