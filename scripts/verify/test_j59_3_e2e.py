"""Fail-closed controls for J59.3 artifact and scenario evidence validation."""

from __future__ import annotations

import errno
import hashlib
import json
import os
from contextlib import ExitStack
from pathlib import Path
import re
import runpy
import signal
import stat
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.error
import xml.etree.ElementTree as ET
import zipfile
from unittest import mock

import j59_3_e2e as verify


TEST_REPOSITORY = "Reidddddd/etcd-hbase"
TEST_J591_HEAD = "1" * 40
TEST_J592_HEAD = "2" * 40
TEST_BASE_SHA = "3" * 40
TEST_SOURCE_TREE = "4" * 40
TEST_CANDIDATE_SHA = "f" * 40
TEST_CANDIDATE_TREE = "e" * 40
TEST_J59_PREFIX = "5" * 40
TEST_ARCHIVE_DIGEST = "a" * 64


class ArtifactBindingTest(unittest.TestCase):
    def test_source_descriptor_accepts_a_new_verified_build_and_rejects_bad_identity(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "j59-3-source.json"
            value = verify._source_descriptor_value(_expected_source())
            path.write_text(json.dumps(value), encoding="utf-8")
            parsed = verify.parse_source_descriptor(path, TEST_CANDIDATE_SHA)
            self.assertEqual(70001, parsed.run_id)
            self.assertEqual(TEST_ARCHIVE_DIGEST, parsed.artifact_digest)
            for changed in (
                {**value, "candidate_head": "0" * 40},
                {
                    **value, "run_id": 70002,
                    "artifact_name": "j59-1-public-build-70002-3",
                    "check_run_id": "invalid",
                },
                {**value, "artifact_digest": "0" * 64, "run_id": "invalid"},
                {**value, "j59_build_head": TEST_J591_HEAD},
                {**value, "unexpected": "not allowed"},
            ):
                with self.subTest(changed=changed):
                    path.write_text(json.dumps(changed), encoding="utf-8")
                    with self.assertRaises(verify.E2EError):
                        verify.parse_source_descriptor(path, TEST_CANDIDATE_SHA)

    def test_source_failure_descriptor_is_for_diagnostics_but_never_trusted(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "j59-3-source.json"
            verify._write_source_failure(
                path, TEST_CANDIDATE_SHA, verify.E2EError("source unavailable"),
            )
            value = json.loads(path.read_text())
            self.assertEqual("failed", value["status"])
            self.assertEqual("source-verification", value["failure_class"])
            with self.assertRaisesRegex(verify.E2EError, "expected source is unavailable"):
                verify.parse_source_descriptor(path, TEST_CANDIDATE_SHA)

    def test_saved_artifact_rejects_a_different_expected_run_or_digest(self):
        source = _trusted_source()
        expected = _expected_source()
        artifact = {
            "id": expected.artifact_id,
            "name": expected.artifact_name,
            "run_id": expected.run_id,
            "expired": False,
            "digest": f"sha256:{expected.artifact_digest}",
            "workflow_run": {"id": expected.run_id, "head_sha": expected.j59_build_head},
            "archive_download_url": (
                f"https://api.github.com/repos/{source.repository}/actions/artifacts/"
                f"{expected.artifact_id}/zip"
            ),
        }
        run = {
            "id": expected.run_id,
            "head_sha": expected.j59_build_head,
            "head_branch": "main",
            "path": verify.J591_WORKFLOW_PATH,
            "event": "push",
            "run_attempt": expected.run_attempt,
            "status": "completed",
            "conclusion": "success",
            "pull_requests": [],
        }
        check = {
            "id": expected.check_run_id,
            "name": verify.J591_CHECK_NAME,
            "head_sha": expected.j59_build_head,
            "status": "completed",
            "conclusion": "success",
            "details_url": (
                f"https://github.com/{source.repository}/actions/runs/{expected.run_id}"
                f"/job/{expected.job_id}"
            ),
        }

        def api_response(url, _token):
            if url.endswith("/actions/runs/70002"):
                raise verify.E2EError("expected workflow run is unavailable")
            if url.endswith(f"/actions/runs/{expected.run_id}"):
                return run
            if url.endswith(f"/actions/runs/{expected.run_id}/attempts/"
                            f"{expected.run_attempt}/jobs?per_page=100"):
                return {"jobs": [{
                    "id": expected.job_id, "name": verify.J591_CHECK_NAME,
                    "status": "completed", "conclusion": "success",
                }]}
            if url.endswith(f"/check-runs/{expected.check_run_id}"):
                self.assertEqual("read-token", _token)
                return check
            if url.endswith(f"/actions/runs/{expected.run_id}/artifacts?per_page=100"):
                return {"artifacts": [artifact]}
            self.fail(f"unexpected GitHub API request: {url}")

        with mock.patch.object(verify, "_api_json", side_effect=api_response):
            self.assertEqual(
                expected.artifact_id,
                verify._find_verified_artifact(expected, source, "read-token").artifact_id,
            )
        for changed in (
            {**expected.__dict__, "run_id": 70002},
            {
                **expected.__dict__, "artifact_digest": "0" * 64,
                "artifact_id": expected.artifact_id + 1,
            },
            {**expected.__dict__, "job_id": 90002},
        ):
            with self.subTest(changed=changed):
                with mock.patch.object(verify, "_api_json", side_effect=api_response):
                    with self.assertRaises(verify.E2EError):
                        verify._find_verified_artifact(
                            verify.ExpectedSource(**changed), source, "read-token",
                        )

    def test_public_metadata_requests_do_not_send_the_workflow_token(self):
        response = mock.MagicMock()
        response.__enter__.return_value.read.return_value = b"{}"
        opener = mock.Mock()
        opener.open.return_value = response

        with mock.patch.object(verify, "_secure_opener", return_value=opener):
            verify._api_value("https://api.github.com/repos/Reidddddd/etcd-hbase/pulls/93", None)
            anonymous_request = opener.open.call_args.args[0]
            self.assertIsNone(anonymous_request.get_header("Authorization"))

            verify._api_value(
                "https://api.github.com/repos/Reidddddd/etcd-hbase/actions/runs/70001",
                "read-token",
            )
            authenticated_request = opener.open.call_args.args[0]
            self.assertEqual("Bearer read-token", authenticated_request.get_header("Authorization"))

    def test_public_metadata_retries_only_transient_github_failures(self):
        response = mock.MagicMock()
        response.__enter__.return_value.read.return_value = b'{"id": 1}'
        opener = mock.Mock()
        opener.open.side_effect = [
            urllib.error.HTTPError(
                "https://api.github.com/repos/Reidddddd/etcd-hbase",
                429,
                "rate limited",
                {"Retry-After": "0"},
                None,
            ),
            response,
        ]
        with mock.patch.object(verify, "_secure_opener", return_value=opener), \
                mock.patch.object(verify.time, "sleep") as sleep:
            self.assertEqual(
                {"id": 1},
                verify._api_value(
                    "https://api.github.com/repos/Reidddddd/etcd-hbase",
                    "read-token",
                ),
            )
        self.assertEqual(2, opener.open.call_count)
        sleep.assert_called_once_with(2)

    def test_new_main_run_attempt_is_bound_to_the_verified_build_head(self):
        source = _trusted_source()
        run = {
            "id": 70001,
            "head_sha": TEST_J59_PREFIX,
            "path": verify.J591_WORKFLOW_PATH,
            "event": "push",
            "head_branch": "main",
            "run_attempt": 3,
            "status": "completed",
            "conclusion": "success",
            "pull_requests": [],
        }
        self.assertEqual(
            TEST_J59_PREFIX,
            verify.validate_run(
                run, run_id=70001, attempt=3, source=source.j591,
                build_head=TEST_J59_PREFIX,
            ),
        )
        for changed in (
            {**run, "id": 70002},
            {**run, "head_sha": "0" * 40},
            {**run, "conclusion": "failure"},
            {**run, "run_attempt": 2},
            {**run, "path": "another-workflow.yml"},
            {**run, "head_branch": "codex/not-main"},
        ):
            with self.subTest(changed=changed), self.assertRaises(verify.E2EError):
                verify.validate_run(
                    changed, run_id=70001, attempt=3, source=source.j591,
                    build_head=TEST_J59_PREFIX,
                )

    def test_new_artifact_attempt_requires_its_run_head_name_and_digest(self):
        source = _trusted_source()
        artifact = {
            "id": 12,
            "name": "j59-1-public-build-70001-3",
            "run_id": 70001,
            "expired": False,
            "digest": f"sha256:{TEST_ARCHIVE_DIGEST}",
            "workflow_run": {"id": 70001, "head_sha": source.j591.head_sha},
        }
        self.assertEqual(
            (12, TEST_ARCHIVE_DIGEST),
            verify.validate_artifact_metadata(
                artifact, run_id=70001, head_sha=source.j591.head_sha,
                name="j59-1-public-build-70001-3",
            ),
        )
        for changed in (
            {**artifact, "name": "same-label-different-artifact"},
            {**artifact, "run_id": 70002},
            {**artifact, "workflow_run": {"id": 70002, "head_sha": source.j591.head_sha}},
            {**artifact, "digest": "sha256:not-a-digest"},
            {**artifact, "digest": 123},
            {**artifact, "expired": True},
            {**artifact, "workflow_run": {"id": 70001, "head_sha": "0" * 40}},
        ):
            with self.subTest(changed=changed), self.assertRaises(verify.E2EError):
                verify.validate_artifact_metadata(
                    changed, run_id=70001, head_sha=source.j591.head_sha,
                    name="j59-1-public-build-70001-3",
                )

    def test_archive_bytes_are_bound_to_the_pinned_digest(self):
        with tempfile.TemporaryDirectory() as temporary:
            archive = Path(temporary) / "artifact.zip"
            archive.write_bytes(b"pinned archive bytes")
            digest = hashlib.sha256(archive.read_bytes()).hexdigest()
            verify.verify_archive_digest(archive, digest)
            with self.assertRaises(verify.E2EError):
                verify.verify_archive_digest(archive, "0" * 64)

    def test_current_successful_job_selects_its_new_run_attempt_artifact(self):
        source = _trusted_source()
        expected = _expected_source()
        run_id, attempt, job_id, artifact_id = (
            expected.run_id, expected.run_attempt, expected.job_id, expected.artifact_id,
        )
        check_run = {
            "id": expected.check_run_id,
            "name": verify.J591_CHECK_NAME,
            "head_sha": expected.j59_build_head,
            "status": "completed",
            "conclusion": "success",
            "app": {"slug": "github-actions"},
            "details_url": (
                f"https://github.com/{source.repository}/actions/runs/{expected.run_id}"
                f"/job/{expected.job_id}"
            ),
        }
        run = {
            "id": run_id,
            "head_sha": expected.j59_build_head,
            "path": verify.J591_WORKFLOW_PATH,
            "event": "push",
            "head_branch": "main",
            "run_attempt": attempt,
            "status": "completed",
            "conclusion": "success",
            "pull_requests": [],
        }
        artifact = {
            "id": expected.artifact_id,
            "name": expected.artifact_name,
            "run_id": expected.run_id,
            "expired": False,
            "digest": f"sha256:{expected.artifact_digest}",
            "workflow_run": {"id": expected.run_id, "head_sha": expected.j59_build_head},
            "archive_download_url": (
                f"https://api.github.com/repos/{source.repository}/actions/artifacts/"
                f"{expected.artifact_id}/zip"
            ),
        }

        def api_response(url, _token):
            if url.endswith(f"/actions/runs/{run_id}"):
                return run
            if url.endswith(f"/actions/runs/{run_id}/attempts/{attempt}/jobs?per_page=100"):
                return {"jobs": [{"id": job_id, "name": verify.J591_CHECK_NAME,
                                  "status": "completed", "conclusion": "success"}]}
            if url.endswith(f"/actions/runs/{run_id}/artifacts?per_page=100"):
                return {"artifacts": [artifact]}
            if url.endswith(f"/check-runs/{expected.check_run_id}"):
                return check_run
            self.fail(f"unexpected GitHub API request: {url}")

        with mock.patch.object(verify, "_api_json", side_effect=api_response):
            selected = verify._find_verified_artifact(expected, source, "read-token")

        self.assertEqual(run_id, selected.run_id)
        self.assertEqual(attempt, selected.run_attempt)
        self.assertEqual(artifact_id, selected.artifact_id)
        self.assertEqual(expected.artifact_digest, selected.artifact_digest)

    def test_saved_artifact_rejects_a_cross_candidate_provenance(self):
        source = _trusted_source()
        package = {
            "package_files": {"runtime/etcd-hbase": "a" * 64},
            "jars": {"server.jar": "b" * 64},
            "j591_image_id": "sha256:" + "c" * 64,
            "source_checkout": TEST_J591_HEAD,
            "source_tree": TEST_SOURCE_TREE,
            "build_base_sha": TEST_BASE_SHA,
        }
        artifact = _test_artifact()
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary)
            archive = output / "j59-1-artifact.zip"
            with zipfile.ZipFile(archive, "w") as bundle:
                bundle.writestr("public-build/runtime/runtime-dependencies.json", "{}")
            artifact = verify.VerifiedArtifact(
                source, artifact.run_id, artifact.run_attempt, artifact.run_event,
                artifact.run_head_sha, artifact.run_tree_sha, artifact.run_base_sha,
                artifact.artifact_id, artifact.artifact_name, hashlib.sha256(
                    archive.read_bytes()
                ).hexdigest(), artifact.archive_url,
            )
            provenance = {
                **artifact.report_identity(TEST_CANDIDATE_SHA, TEST_CANDIDATE_TREE),
                "workflow_run_base_sha": TEST_BASE_SHA,
                "runtime_root": "artifact/public-build",
                "runtime_package": package,
                "status": "provenance-verified",
            }
            provenance["candidate_sha"] = "0" * 40
            with (
                mock.patch.object(verify, "_resolve_trusted_source",
                                  return_value=(source, TEST_CANDIDATE_TREE)),
                mock.patch.object(verify, "_find_verified_artifact", return_value=artifact),
                mock.patch.object(verify, "validate_runtime_package", return_value=package),
            ):
                with self.assertRaisesRegex(verify.E2EError, "current GitHub candidate_sha"):
                    verify.verify_saved_artifact(
                        source.repository, output, "read-token", TEST_CANDIDATE_SHA,
                        provenance, Path("."),
                    )

    def test_candidate_tree_is_validated_for_the_actual_merge_checkout(self):
        with (
            mock.patch.object(
                verify, "_git_output",
                side_effect=lambda args, _root: TEST_CANDIDATE_SHA
                if args[:2] == ["rev-parse", "HEAD"] else TEST_CANDIDATE_TREE,
            ),
        ):
            self.assertEqual(
                TEST_CANDIDATE_TREE,
                verify.candidate_tree_sha(TEST_CANDIDATE_SHA, Path(".")),
            )

    def test_candidate_sha_must_match_the_checkout_or_a_merge_parent(self):
        checkout_sha = "a" * 40
        candidate_sha = "b" * 40
        tree_sha = "c" * 40
        with mock.patch.object(
            verify, "_git_output",
            side_effect=lambda args, _root: checkout_sha
            if args[:2] == ["rev-parse", "HEAD"] else tree_sha,
        ):
            with self.assertRaisesRegex(
                verify.E2EError, "candidate SHA does not match the checked out candidate",
            ):
                verify.candidate_tree_sha(candidate_sha, Path("."))
            with mock.patch.object(
                verify, "_api_json",
                return_value={"parents": [{"sha": candidate_sha}, {"sha": TEST_BASE_SHA}]},
            ):
                self.assertEqual(
                    tree_sha,
                    verify.candidate_tree_sha(
                        candidate_sha, Path("."), repository=TEST_REPOSITORY,
                    ),
                )
            with mock.patch.object(
                verify, "_api_json",
                return_value={"parents": [{"sha": TEST_BASE_SHA}, {"sha": TEST_J59_PREFIX}]},
            ):
                with self.assertRaisesRegex(
                    verify.E2EError, "candidate SHA does not match the checked out candidate",
                ):
                    verify.candidate_tree_sha(
                        candidate_sha, Path("."), repository=TEST_REPOSITORY,
                    )

    def test_resolved_source_accepts_a_merge_checkout_with_verified_ancestry(self):
        expected = _expected_source()
        source = _trusted_source()
        with (
            mock.patch.object(verify, "_resolve_pull_request", return_value=source.j591),
            mock.patch.object(verify, "_resolve_merged_pull_request", return_value=source.j592),
            mock.patch.object(verify, "_github_commit_tree", return_value=TEST_SOURCE_TREE),
            mock.patch.object(verify, "_git_tree_sha", return_value=TEST_SOURCE_TREE),
            mock.patch.object(verify, "_git_output", return_value=""),
            mock.patch.object(verify, "candidate_tree_sha", return_value=TEST_CANDIDATE_TREE),
        ):
            resolved, tree = verify._resolve_trusted_source(
                expected, TEST_CANDIDATE_SHA, Path("."), "read-token",
            )
        self.assertEqual(source, resolved)
        self.assertEqual(TEST_CANDIDATE_TREE, tree)

class RuntimePackageTest(unittest.TestCase):
    def test_package_requires_exact_jar_digests_and_image_evidence(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            runtime = root / "runtime"
            (runtime / "lib").mkdir(parents=True)
            (root / "runtime-image").mkdir()
            jar_records = []
            for module in ("protocol", "spi", "core", "hbase", "grpc", "admin", "server"):
                name = f"{module}-0.1.0-SNAPSHOT.jar"
                contents = f"{module}-jar".encode()
                (runtime / "lib" / name).write_bytes(contents)
                jar_records.append({"file": name, "sha256": hashlib.sha256(contents).hexdigest()})
            source = _write_build_summary(root)
            (runtime / "runtime-dependencies.json").write_text(json.dumps({
                "source_checkout": source["checkout"],
                "source_tree": source["source_tree"],
                "project_modules": ["admin", "core", "grpc", "hbase", "protocol", "server", "spi"],
                "classpath_order": jar_records,
            }))
            (runtime / "classpath.txt").write_text(
                ":".join(f"lib/{item['file']}" for item in jar_records)
            )
            (runtime / "etcd-hbase").write_text("runtime")
            (runtime / "container.json").write_text("runtime")
            (root / "runtime-image" / "summary.json").write_text(json.dumps({
                "status": "passed", "image_test_passed": True,
                "image_id": "sha256:" + "a" * 64,
            }))
            result = verify.validate_runtime_package(root, _trusted_source(), TEST_BASE_SHA)
            self.assertEqual(7, len(result["jars"]))
            (runtime / "lib" / "protocol-0.1.0-SNAPSHOT.jar").write_bytes(b"changed")
            with self.assertRaises(verify.E2EError):
                verify.validate_runtime_package(root, _trusted_source(), TEST_BASE_SHA)

    def test_package_accepts_pinned_pull_request_merge_checkout(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = _runtime_package(Path(temporary))
            source = _write_build_summary(root, checkout="f" * 40, checkout_kind="pr-merge")
            manifest_path = root / "runtime" / "runtime-dependencies.json"
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            manifest.update({"source_checkout": source["checkout"], "source_tree": source["source_tree"]})
            manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
            result = verify.validate_runtime_package(root, _trusted_source(), TEST_BASE_SHA)
            self.assertEqual(7, len(result["jars"]))
            manifest.update({"source_checkout": "0" * 40, "source_tree": "0" * 40})
            manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
            with self.assertRaises(verify.E2EError):
                verify.validate_runtime_package(root, _trusted_source(), TEST_BASE_SHA)

    def test_package_accepts_a_main_build_only_for_the_verified_main_run(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = _runtime_package(Path(temporary))
            summary_path = root / "reproducible" / "summary.json"
            summary = json.loads(summary_path.read_text(encoding="utf-8"))
            summary.update({
                "checkout": TEST_J59_PREFIX,
                "head": TEST_J59_PREFIX,
                "source_tree": TEST_SOURCE_TREE,
                "pr_head": TEST_J59_PREFIX,
                "base": None,
                "parents": ["6" * 40],
                "checkout_kind": "ci-non-pr",
            })
            summary_path.write_text(json.dumps(summary), encoding="utf-8")
            manifest_path = root / "runtime" / "runtime-dependencies.json"
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            manifest.update({"source_checkout": TEST_J59_PREFIX, "source_tree": TEST_SOURCE_TREE})
            manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
            verify.validate_runtime_package(
                root, _trusted_source(), TEST_J59_PREFIX, "push",
            )
            with self.assertRaises(verify.E2EError):
                verify.validate_runtime_package(
                    root, _trusted_source(), TEST_J59_PREFIX, "pull_request",
                )
            source = _write_build_summary(root)
            manifest.update({"source_checkout": source["checkout"], "source_tree": source["source_tree"]})
            manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
            source["pr_head"] = "0" * 40
            (root / "reproducible" / "summary.json").write_text(json.dumps(source), encoding="utf-8")
            with self.assertRaises(verify.E2EError):
                verify.validate_runtime_package(root, _trusted_source(), TEST_BASE_SHA)

    def test_package_rejects_unpacked_classpath_entries(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = _runtime_package(Path(temporary))
            classpath = root / "runtime" / "classpath.txt"
            classpath.write_text(classpath.read_text() + ":server/target/classes")
            with self.assertRaisesRegex(verify.E2EError, "unpacked classes"):
                verify.validate_runtime_package(root, _trusted_source(), TEST_BASE_SHA)


class ScenarioReportTest(unittest.TestCase):
    def test_client_failure_diagnostic_is_a_fixed_operation_and_grpc_code(self):
        report = _failure_report("f" * 40, "image-client-initial", "fixture")
        for diagnostic in (
            "lease-grant-register.register-put.permission-denied",
            "lease-expiry.expiry-timeout.unknown",
            "lease-keepalive.keepalive-close.unknown",
            "watch.watch-create.deadline-exceeded",
            "watch.watch-put.permission-denied",
            "watch.watch-response.unavailable",
            "watch.watch-close.canceled",
        ):
            with self.subTest(diagnostic=diagnostic):
                report["failure_detail"] = "j59-3-fixture:client.scenario." + diagnostic
                with self.assertRaisesRegex(verify.E2EError, re.escape(diagnostic)):
                    verify.validate_report(report, "f" * 40, _provenance())

        report["failure_detail"] = (
            "j59-3-fixture:client.scenario.lease-grant-register."
            "register-put.permission-denied"
        )
        invalid = {**report, "failure_detail": (
            "j59-3-fixture:client.scenario.lease-grant-register."
            "register-put.permission-denied.example.test"
        )}
        with self.assertRaisesRegex(verify.E2EError, "unapproved values"):
            verify.validate_report(invalid, "f" * 40, _provenance())

        resource_report = _failure_report(
            "f" * 40,
            "image-client-initial",
            "fixture",
            failure_detail=(
                "j59-3-fixture:client.scenario."
                "lease-grant-register.grant.resourceexhausted"
            ),
            failure_package_category="package.resource-exhausted",
            failure_package_resource="grpc-request-bytes-limit",
        )
        with self.assertRaisesRegex(verify.E2EError, "resourceexhausted"):
            verify.validate_report(resource_report, "f" * 40, _provenance())
        self.assertEqual(
            "grpc-request-bytes-limit",
            resource_report["failure_package_resource"],
        )

        with tempfile.TemporaryDirectory() as temporary:
            result = Path(temporary) / "scenario.json"
            result.write_text(json.dumps({
                "client_version": verify.ETCD_CLIENT_VERSION,
                "endpoint": _endpoints()[0],
                "scenarios": [{
                    "name": "lease-grant-register",
                    "status": "failed",
                    "failure": "grant.deadline-exceeded",
                }],
            }), encoding="utf-8")
            self.assertEqual(
                "lease-grant-register.grant.deadline-exceeded",
                verify._failed_client_scenario(result),
            )
            value = json.loads(result.read_text(encoding="utf-8"))
            value["scenarios"][0]["failure"] = "grant.raw host/path"
            result.write_text(json.dumps(value), encoding="utf-8")
            self.assertEqual("lease-grant-register", verify._failed_client_scenario(result))
        self.assertEqual(
            "lease-grant-register.grant.deadline-exceeded",
            verify._client_failure_from_stderr(
                b"J59.3 client scenario failed "
                b"[lease-grant-register.grant.deadline-exceeded]\n"
            ),
        )
        self.assertIsNone(verify._client_failure_from_stderr(
            b"J59.3 client scenario failed [lease-grant-register.grant.raw host]\n"
        ))

    def test_required_scenarios_must_pass_for_package_and_image_on_both_instances(self):
        evidence = _complete_evidence()
        verify.validate_scenario_evidence(
            evidence, endpoints=_endpoints(), image_digest="sha256:" + "d" * 64,
        )

    def test_scenarios_fail_closed_on_skip_missing_report_or_cross_head_image(self):
        evidence = _complete_evidence()
        evidence["runs"][0]["scenarios"][0]["status"] = "skipped"
        with self.assertRaises(verify.E2EError):
            verify.validate_scenario_evidence(
                evidence, endpoints=_endpoints(), image_digest="sha256:" + "d" * 64,
            )
        evidence = _complete_evidence()
        evidence["runs"].remove(next(
            run for run in evidence["runs"]
            if run["target"] == "package" and run["phase"] == "initial"
            and run["endpoint"] == _endpoints()[1]
        ))
        with self.assertRaisesRegex(verify.E2EError, "missing a package/image"):
            verify.validate_scenario_evidence(
                evidence, endpoints=_endpoints(), image_digest="sha256:" + "d" * 64,
            )
        evidence = _complete_evidence()
        with self.assertRaises(verify.E2EError):
            verify.validate_scenario_evidence(
                evidence, endpoints=_endpoints(), image_digest="sha256:" + "e" * 64,
            )

    def test_report_endpoint_rejects_embedded_credentials_and_extra_url_parts(self):
        for endpoint in (
            "https://user:password@127.0.0.1:23791",
            "https://127.0.0.1:23791/private",
            "https://127.0.0.1:23791?token=hidden",
        ):
            with self.subTest(endpoint=endpoint):
                self.assertFalse(verify._loopback_endpoint(endpoint))

    def test_table_initialization_substeps_are_allowlisted_but_still_fail_closed(self):
        stages = (
            "table-initialization-readiness", "table-initialization-classpath",
            "table-initialization-command-prepare", "table-initialization-command-execution",
            "table-initialization-completion",
            "table-initialization-inventory",
        )
        for stage in stages:
            with self.subTest(stage=stage):
                report = _failure_report("f" * 40, stage, "io")
                with self.assertRaisesRegex(
                        verify.E2EError, f"failed at {stage} \\(io\\)"):
                    verify.validate_report(report, "f" * 40, _provenance())

    def test_scenario_evidence_rejects_duplicate_target_endpoint_records(self):
        evidence = _complete_evidence()
        evidence["runs"].append({**dict(evidence["runs"][0]), "phase": "initial"})
        with self.assertRaisesRegex(verify.E2EError, "duplicated"):
            verify.validate_scenario_evidence(
                evidence, endpoints=_endpoints(), image_digest="sha256:" + "d" * 64,
            )

    def test_scenario_evidence_requires_rebuild_round_and_rejects_missing_or_duplicate(self):
        evidence = _complete_evidence()
        verify.validate_scenario_evidence(
            evidence, endpoints=_endpoints(), image_digest="sha256:" + "d" * 64,
        )

        missing = _complete_evidence()
        missing["runs"] = [
            run for run in missing["runs"]
            if not (run["target"] == "package" and run["phase"] == "rebuild")
        ]
        with self.assertRaisesRegex(verify.E2EError, "required rebuild"):
            verify.validate_scenario_evidence(
                missing, endpoints=_endpoints(), image_digest="sha256:" + "d" * 64,
            )

        duplicate = _complete_evidence()
        duplicate["runs"].append(dict(next(
            run for run in duplicate["runs"] if run["phase"] == "rebuild"
        )))
        with self.assertRaisesRegex(verify.E2EError, "duplicated"):
            verify.validate_scenario_evidence(
                duplicate, endpoints=_endpoints(), image_digest="sha256:" + "d" * 64,
            )

        wrong_endpoint = _complete_evidence()
        wrong_endpoint["rebuild_evidence"]["image_endpoint"] = _endpoints()[1]
        with self.assertRaisesRegex(verify.E2EError, "rebuild endpoints"):
            verify.validate_scenario_evidence(
                wrong_endpoint, endpoints=_endpoints(), image_digest="sha256:" + "d" * 64,
            )

    def test_report_rejects_old_candidate_head_and_zero_scenarios(self):
        report = _candidate_report()
        provenance = _provenance()
        verify.validate_report(report, "f" * 40, provenance)
        stale = {**report, "candidate_sha": "0" * 40}
        with self.assertRaisesRegex(verify.E2EError, "stale candidate_sha"):
            verify.validate_report(stale, "f" * 40, provenance)
        empty = _candidate_report()
        empty["runs"] = []
        with self.assertRaises(verify.E2EError):
            verify.validate_report(empty, "f" * 40, provenance)
        missing_lifecycle = _candidate_report()
        missing_lifecycle["lifecycle"] = []
        with self.assertRaisesRegex(verify.E2EError, "omits a required service lifecycle"):
            verify.validate_report(missing_lifecycle, "f" * 40, provenance)
        unverified = _provenance()
        unverified["status"] = "provenance-verified-by-caller"
        with self.assertRaisesRegex(verify.E2EError, "not produced by the artifact verifier"):
            verify.validate_report(_candidate_report(), "f" * 40, unverified)
        unexpected = _candidate_report()
        unexpected["password"] = "must never be accepted"
        with self.assertRaisesRegex(verify.E2EError, "unapproved evidence fields"):
            verify.validate_report(unexpected, "f" * 40, provenance)

    def test_failure_report_preserves_verified_dynamic_source_identity(self):
        report = _failure_report(
            "f" * 40, "table-initialization-command-execution", "java-no-such-field",
            "jackson:EnumDeserializer#createContextual.READ_UNKNOWN_ENUM_VALUES_USING_DEFAULT_VALUE",
        )
        self.assertEqual(verify.J591_PR, report["j591_pr"])
        self.assertEqual(TEST_J591_HEAD, report["j591_head"])
        self.assertEqual(70001, report["workflow_run_id"])
        self.assertEqual(3, report["workflow_run_attempt"])
        self.assertEqual("failed", report["status"])
        self.assertEqual("table-initialization-command-execution", report["failure_stage"])
        self.assertEqual("java-no-such-field", report["failure_class"])
        self.assertEqual(
            "jackson:EnumDeserializer#createContextual.READ_UNKNOWN_ENUM_VALUES_USING_DEFAULT_VALUE",
            report["failure_detail"],
        )
        with self.assertRaisesRegex(
                verify.E2EError,
                r"failed at table-initialization-command-execution \(java-no-such-field\)"
                r" \[jackson:EnumDeserializer#createContextual\."
                r"READ_UNKNOWN_ENUM_VALUES_USING_DEFAULT_VALUE\]"):
            verify.validate_report(report, "f" * 40, _provenance())
        unsafe = {**report, "failure_class": "token=/private/secret"}
        with self.assertRaisesRegex(verify.E2EError, "unapproved values"):
            verify.validate_report(unsafe, "f" * 40, _provenance())
        unsafe_detail = {**report, "failure_detail": "jackson:Permission#token=/private/keytab"}
        with self.assertRaisesRegex(verify.E2EError, "unapproved values"):
            verify.validate_report(unsafe_detail, "f" * 40, _provenance())

    def test_timeout_report_allows_only_an_allowlisted_stage(self):
        details = (
            "tableGroupTableCreation",
            "tableGroupMetadataInitialization",
            "tableGroupCreateTable",
            "tableGroupGetDescriptor",
            "tableGroupGetRegions",
            "tableGroupCheckEmpty",
        )
        for stage in details:
            detail = f"j59-3-fixture:InitializeFixture#await.timeout.{stage}"
            report = _failure_report(
                "f" * 40, "table-initialization-command-execution", "java-timeout", detail,
            )
            self.assertEqual("failed", report["status"])
            self.assertEqual("unknown", report["failure_cause_category"])
            if detail == verify.TABLE_GROUP_CREATE_TIMEOUT_DETAIL:
                self.assertEqual("unknown", report["failure_hbase_state"])
            else:
                self.assertNotIn("failure_hbase_state", report)
            with self.subTest(stage=stage), self.assertRaisesRegex(
                    verify.E2EError,
                    r"failed at table-initialization-command-execution \(java-timeout\) \["
                    + re.escape(detail) + r"\] \[cause=unknown\]"):
                verify.validate_report(report, "f" * 40, _provenance())

        report = _failure_report(
            "f" * 40,
            "table-initialization-command-execution",
            "java-timeout",
            "j59-3-fixture:InitializeFixture#await.timeout.tableGroupCreateTable",
        )
        unsafe = {
            key: value for key, value in report.items()
            if key != "failure_hbase_state"
        }
        unsafe["failure_detail"] = "j59-3-fixture:InitializeFixture#secret=/private/keytab"
        with self.assertRaisesRegex(verify.E2EError, "unapproved values"):
            verify.validate_report(unsafe, "f" * 40, _provenance())
        wrong_shape = {
            **report,
            "failure_detail": "j59-3-fixture:InitializeFixture#await.identity.tableGroupCreateTable",
        }
        with self.assertRaisesRegex(verify.E2EError, "missing or unapproved fields"):
            verify.validate_report(wrong_shape, "f" * 40, _provenance())
        wrong_class = {
            key: value for key, value in report.items()
            if key != "failure_cause_category"
        }
        wrong_class["failure_class"] = "java-no-such-field"
        with self.assertRaisesRegex(verify.E2EError, "unapproved fields"):
            verify.validate_report(wrong_class, "f" * 40, _provenance())

    def test_timeout_report_requires_allowlisted_cause_category(self):
        category = "hbase-regionserver-unavailable"
        report = _failure_report(
            "f" * 40, "table-initialization-command-execution", "java-timeout",
            failure_cause_category=category,
            failure_java_exception="org.apache.hadoop.hbase.NotServingRegionException",
        )
        self.assertEqual(category, report["failure_cause_category"])
        self.assertEqual(
            "org.apache.hadoop.hbase.NotServingRegionException",
            report["failure_java_exception"],
        )
        with self.assertRaisesRegex(
                verify.E2EError,
                r"\[cause=hbase-regionserver-unavailable\] "
                r"\[exception=org\.apache\.hadoop\.hbase\.NotServingRegionException\]"
        ):
            verify.validate_report(report, "f" * 40, _provenance())

        unsafe = {**report, "failure_cause_category": "principal=/private/keytab"}
        with self.assertRaisesRegex(verify.E2EError, "unapproved values"):
            verify.validate_report(unsafe, "f" * 40, _provenance())

        sanitized = _failure_report(
            "f" * 40, "table-initialization-command-execution", "java-timeout",
            failure_cause_category="principal=/private/keytab",
            failure_java_exception="org.example.SecretException",
        )
        self.assertEqual("unknown", sanitized["failure_cause_category"])
        self.assertNotIn("principal", json.dumps(sanitized))
        self.assertNotIn("failure_java_exception", sanitized)

        unsafe_exception = {
            **report,
            "failure_java_exception": "org.example.SecretException",
        }
        with self.assertRaisesRegex(verify.E2EError, "unapproved values"):
            verify.validate_report(unsafe_exception, "f" * 40, _provenance())

    def test_timeout_report_exposes_only_an_allowlisted_missing_java_class(self):
        exception_class = "java.lang.NoClassDefFoundError"
        missing_class = "org.apache.hadoop.hbase.client.MissingClientClass"
        report = _failure_report(
            "f" * 40,
            "table-initialization-command-execution",
            "java-timeout",
            failure_java_exception=exception_class,
            failure_missing_java_class=missing_class,
        )
        self.assertEqual("failed", report["status"])
        self.assertEqual(exception_class, report["failure_java_exception"])
        self.assertEqual(missing_class, report["failure_missing_java_class"])
        with self.assertRaisesRegex(
                verify.E2EError,
                r"\[exception=java\.lang\.NoClassDefFoundError\] "
                r"\[missing-class=org\.apache\.hadoop\.hbase\.client\.MissingClientClass\]"
        ):
            verify.validate_report(report, "f" * 40, _provenance())

        unsafe = {**report, "failure_missing_java_class": "private.package.Secret"}
        with self.assertRaisesRegex(verify.E2EError, "unapproved values"):
            verify.validate_report(unsafe, "f" * 40, _provenance())

        sanitized = _failure_report(
            "f" * 40,
            "table-initialization-command-execution",
            "java-timeout",
            failure_java_exception=exception_class,
            failure_missing_java_class="private=/secret/path",
        )
        self.assertNotIn("failure_missing_java_class", sanitized)
        self.assertNotIn("/secret/path", json.dumps(sanitized))

        wrong_exception = _failure_report(
            "f" * 40,
            "table-initialization-command-execution",
            "java-timeout",
            failure_java_exception="java.lang.IllegalStateException",
            failure_missing_java_class=missing_class,
        )
        self.assertNotIn("failure_missing_java_class", wrong_exception)

    def test_timeout_report_requires_allowlisted_hbase_state_snapshot(self):
        state = "one-live-regionserver-no-hosted-regions"
        report = _failure_report(
            "f" * 40,
            "table-initialization-command-execution",
            "java-timeout",
            verify.TABLE_GROUP_CREATE_TIMEOUT_DETAIL,
            failure_hbase_state=state,
        )
        self.assertEqual(state, report["failure_hbase_state"])
        with self.assertRaisesRegex(verify.E2EError, r"\[hbase-state=one-live-regionserver-no-hosted-regions\]"):
            verify.validate_report(report, "f" * 40, _provenance())

        unsafe = {**report, "failure_hbase_state": "server=10.0.0.1"}
        with self.assertRaisesRegex(verify.E2EError, "unapproved values"):
            verify.validate_report(unsafe, "f" * 40, _provenance())

        sanitized = _failure_report(
            "f" * 40,
            "table-initialization-command-execution",
            "java-timeout",
            verify.TABLE_GROUP_CREATE_TIMEOUT_DETAIL,
            failure_hbase_state="server=10.0.0.1",
        )
        self.assertEqual("unknown", sanitized["failure_hbase_state"])
        self.assertNotIn("10.0.0.1", json.dumps(sanitized))

        for no_live_state in (
            "no-live-regionservers-dead-entry",
            "no-live-regionservers-no-dead-entry",
        ):
            with self.subTest(state=no_live_state):
                report = _failure_report(
                    "f" * 40,
                    "table-initialization-command-execution",
                    "java-timeout",
                    verify.TABLE_GROUP_CREATE_TIMEOUT_DETAIL,
                    failure_hbase_state=no_live_state,
                )
                self.assertEqual(no_live_state, report["failure_hbase_state"])
                with self.assertRaisesRegex(verify.E2EError, r"\[hbase-state=" + no_live_state + r"\]"):
                    verify.validate_report(report, "f" * 40, _provenance())

    def test_report_validation_cli_rechecks_the_current_artifact_identity(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            report = directory / "report.json"
            provenance = directory / "provenance.json"
            source = directory / "j59-3-source.json"
            report.write_text(json.dumps(_candidate_report()), encoding="utf-8")
            provenance.write_text(json.dumps(_provenance()), encoding="utf-8")
            source.write_text(
                json.dumps(verify._source_descriptor_value(_expected_source())),
                encoding="utf-8",
            )
            with mock.patch.dict(os.environ, {"GH_TOKEN": "read-token"}):
                with mock.patch.object(
                    verify, "verify_saved_artifact", return_value=_test_artifact().report_identity(
                        TEST_CANDIDATE_SHA, TEST_CANDIDATE_TREE,
                    ),
                ) as verify_artifact:
                    result = verify.main([
                        "validate-report", "--report", str(report),
                        "--provenance", str(provenance), "--workspace", str(directory),
                        "--source", str(source),
                        "--candidate-sha", TEST_CANDIDATE_SHA,
                    ])
            self.assertEqual(0, result)
            parsed_source = verify.parse_source_descriptor(source, TEST_CANDIDATE_SHA)
            verify_artifact.assert_called_once_with(
                parsed_source, directory, "read-token", TEST_CANDIDATE_SHA,
                _provenance(), Path(verify.__file__).resolve().parents[2],
            )


class RuntimeFixtureSetupTest(unittest.TestCase):
    def _load_runner(self):
        original_path = sys.path[:]
        try:
            return runpy.run_path(str(Path(__file__).parent / "j59-3-e2e" / "run.py"))
        finally:
            sys.path[:] = original_path

    def test_fixture_pins_legacy_protobuf_for_the_isolated_hbase_server(self):
        namespace = {"m": "http://maven.apache.org/POM/4.0.0"}
        repo = Path(__file__).resolve().parents[2]
        fixture_pom = ET.parse(repo / "scripts/verify/j59-3-e2e/pom.xml").getroot()
        fixture_protobuf = [
            dependency.findtext("m:version", namespaces=namespace)
            for dependency in fixture_pom.findall("m:dependencies/m:dependency", namespace)
            if dependency.findtext("m:groupId", namespaces=namespace) == "com.google.protobuf"
            and dependency.findtext("m:artifactId", namespaces=namespace) == "protobuf-java"
        ]
        hbase_pom = ET.parse(repo / "hbase/pom.xml").getroot()
        server_protobuf = hbase_pom.find(
            ".//m:execution[m:id='stage-hbase-server-protobuf']"
            "/m:configuration/m:artifactItems/m:artifactItem/m:version",
            namespace,
        )
        app_pom = ET.parse(repo / "pom.xml").getroot()
        app_protobuf = app_pom.findtext(
            "m:properties/m:protobuf.version", namespaces=namespace,
        )

        self.assertEqual(["2.5.0"], fixture_protobuf)
        self.assertIsNotNone(server_protobuf)
        self.assertEqual(server_protobuf.text, fixture_protobuf[0])
        self.assertEqual("4.36.2", app_protobuf)

    def test_client_failure_detail_reaches_the_fixture_boundary(self):
        runner = self._load_runner()
        fixture_type = runner["SecureRuntimeFixture"]
        fixture = fixture_type.__new__(fixture_type)
        with tempfile.TemporaryDirectory() as temporary:
            fixture.workspace = Path(temporary)
            fixture.client_principal = "fixture-user"
            fixture.client_password = "fixture-password"
            fixture.run_records = []
            fixture.client_cleanup_ok = True
            fixture.services = {}
            fixture._ca_file = lambda: Path("fixture-ca")
            fake_verify = mock.Mock(
                E2EError=verify.E2EError,
                REQUIRED_SCENARIOS=verify.REQUIRED_SCENARIOS,
                run_client=mock.Mock(side_effect=verify.E2EError(
                    "one or more pinned Go client scenarios failed: "
                    "lease-grant-register.register-put.permission-denied"
                )),
            )
            with mock.patch.dict(
                fixture_type._record_client_runs.__globals__,
                {"verify": fake_verify},
            ):
                with self.assertRaises(runner["FixtureStageError"]) as raised:
                    fixture._record_client_runs("image", (_endpoints()[0],), phase="initial")
        self.assertEqual(
            "j59-3-fixture:client.scenario."
            "lease-grant-register.register-put.permission-denied",
            raised.exception.failure_detail,
        )

    def test_runner_inputs_are_loaded_before_fixture_or_report_steps(self):
        runner = self._load_runner()
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            runtime_root = directory / "artifact"
            runtime = runtime_root / "runtime"
            runtime.mkdir(parents=True)
            (runtime / "etcd-hbase").write_text("runtime", encoding="utf-8")
            with mock.patch.dict(
                runner["_load_runner_inputs"].__globals__,
                {"_verified_runtime_root": lambda _output: runtime_root},
            ):
                inputs = runner["_load_runner_inputs"](
                    mock.Mock(workspace=directory, candidate_sha="f" * 40),
                )
            self.assertEqual(directory.resolve(), inputs.workspace)
            self.assertEqual(runtime_root, inputs.runtime_root)

    def test_runner_success_and_failure_reporting_are_separate_steps(self):
        runner = self._load_runner()
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            success = directory / "success.json"
            runner["_write_success_report"](success, {"status": "passed"})
            self.assertEqual({"status": "passed"}, json.loads(success.read_text()))
            failure = runner["FixtureExecutionFailure"](
                "table-initialization-command-execution",
                runner["FixtureCommandExitError"]("private", "command-exit"),
            )
            report = directory / "failure.json"
            runtime_globals = runner["main"].__globals__
            with mock.patch.dict(
                runtime_globals,
                {
                    "_load_runner_inputs": lambda _args: runner["RunnerInputs"](
                        directory, "f" * 40, runtime_root,
                    ),
                    "_execute_fixture": mock.Mock(side_effect=failure),
                },
            ):
                result = runner["main"]([
                    "--workspace", str(directory), "--report", str(report),
                    "--candidate-sha", "f" * 40,
                ])
            self.assertEqual(2, result)
            self.assertEqual("failed", json.loads(report.read_text())["status"])

    def test_container_stop_state_requires_successful_exit_without_error_or_oom(self):
        runner = self._load_runner()
        stopped = runner["_container_stopped_cleanly"]
        for exit_code in (0, 143):
            with self.subTest(exit_code=exit_code):
                self.assertTrue(stopped(json.dumps({
                    "ExitCode": exit_code, "OOMKilled": False, "Error": "",
                })))
        for state in (
            {"ExitCode": 1, "OOMKilled": False, "Error": ""},
            {"ExitCode": 0, "OOMKilled": True, "Error": ""},
            {"ExitCode": 0, "OOMKilled": False, "Error": "private"},
            [],
        ):
            with self.subTest(state=state):
                self.assertFalse(stopped(json.dumps(state)))
        self.assertFalse(stopped("not-json"))

    def test_tls_waits_for_data_readiness_before_returning(self):
        runner = self._load_runner()
        fixture_type = runner["SecureRuntimeFixture"]
        fixture = fixture_type.__new__(fixture_type)
        with tempfile.TemporaryDirectory() as temporary:
            fixture.logs = Path(temporary)
            fixture._ca_file = lambda: Path(temporary) / "ca.crt"
            log = fixture.logs / "package-23791.log"
            log.write_text(
                "listeners=2 data_readiness=UNIMPLEMENTED\n"
                + ("private log padding\n" * 200_000),
                encoding="ascii",
            )
            readiness = mock.Mock(side_effect=[
                False, True,
            ])
            with mock.patch.dict(
                fixture_type._wait_for_tls.__globals__,
                {"_port_accepts_tls": mock.Mock(return_value=True),
                 "_log_has_data_readiness": readiness},
            ), mock.patch.dict(fixture_type._await_data_readiness.__globals__,
                               {"time.sleep": mock.Mock()}):
                fixture._wait_for_tls("https://127.0.0.1:23791", mock.Mock(poll=mock.Mock(return_value=None)))
        self.assertEqual(2, readiness.call_count)

    def test_data_readiness_marker_is_required_after_tls(self):
        runner = self._load_runner()
        fixture_type = runner["SecureRuntimeFixture"]
        fixture = fixture_type.__new__(fixture_type)
        with tempfile.TemporaryDirectory() as temporary:
            fixture.logs = Path(temporary)
            fixture._ca_file = lambda: Path(temporary) / "ca.crt"
            log = fixture.logs / "package-23791.log"
            log.write_text("listeners=2 data_readiness=READY\n", encoding="ascii")
            process = mock.Mock(poll=mock.Mock(return_value=None))
            with mock.patch.dict(
                fixture_type._wait_for_tls.__globals__,
                {"_port_accepts_tls": mock.Mock(return_value=True)},
            ):
                fixture._wait_for_tls(
                    "https://127.0.0.1:23791", process,
                    log_offset=0,
                )

    def test_rebuilt_package_ignores_ready_marker_from_its_previous_process(self):
        runner = self._load_runner()
        function = runner["_log_has_data_readiness"]
        with tempfile.TemporaryDirectory() as temporary:
            log = Path(temporary) / "package-23791.log"
            log.write_text(
                "first process data_readiness=READY\n"
                "second process data_readiness=UNIMPLEMENTED\n",
                encoding="ascii",
            )
            offset = log.stat().st_size
            self.assertFalse(function(log, offset))
            with log.open("ab") as stream:
                stream.write(b"second process data_readiness=READY\n")
            self.assertTrue(function(log, offset))

    def test_first_package_log_reads_ready_beyond_one_chunk(self):
        runner = self._load_runner()
        function = runner["_log_has_data_readiness"]
        with tempfile.TemporaryDirectory() as temporary:
            log = Path(temporary) / "package-23791.log"
            log.write_bytes(b"private padding\n" * 10_000 + b"data_readiness=READY\n")
            self.assertTrue(function(log, 0))

    def test_package_instances_have_one_owned_start_per_endpoint(self):
        runner = self._load_runner()
        fixture = runner["SecureRuntimeFixture"].__new__(runner["SecureRuntimeFixture"])
        fixture.services = {}
        fixture.rebuild_evidence = runner["RebuildEvidence"]()
        fixture._record_client_runs = mock.Mock()
        fixture._stop_package = mock.Mock()
        with mock.patch.object(fixture, "_start_package_once") as start, \
                mock.patch.dict(fixture._exercise_package_instances.__globals__,
                                {"time": mock.Mock()}):
            fixture._exercise_package_instances()
        self.assertEqual(
            [mock.call("https://127.0.0.1:23791"),
             mock.call("https://127.0.0.1:23792"),
             mock.call("https://127.0.0.1:23791")],
            start.call_args_list,
        )

    def test_package_readiness_marker_can_span_two_read_windows(self):
        runner = self._load_runner()
        function = runner["_log_has_data_readiness"]
        maximum = runner["MAX_COMMAND_DIAGNOSTIC_BYTES"]
        with tempfile.TemporaryDirectory() as temporary:
            log = Path(temporary) / "package-23791.log"
            marker = b"data_readiness=READY"
            log.write_bytes(b"x" * (maximum - 5) + marker + b"\n")
            self.assertTrue(function(log, 0))

    def test_package_exit_diagnostics_are_bounded_to_the_current_process(self):
        runner = self._load_runner()
        function = runner["_package_log_diagnostics"]
        with tempfile.TemporaryDirectory() as temporary:
            log = Path(temporary) / "package-23791.log"
            padding = b"private package output\n" * 5_000
            log.write_bytes(
                b"previous process java.lang.ClassNotFoundException\n"
                + padding +
                b"current process java.lang.NoClassDefFoundError: io/etcdhbase/Missing\n"
                b"sensitive=/private/backend token=secret\n"
            )
            offset = len(b"previous process java.lang.ClassNotFoundException\n")
            diagnostics = function(log, offset)
            self.assertEqual(
                ("package.missing-class", "io.etcdhbase.Missing"),
                (diagnostics.category, diagnostics.missing_class),
            )
            self.assertEqual(
                "package.unknown", function(log, log.stat().st_size + 1).category,
            )

    def test_package_permission_failure_exposes_only_a_fixed_resource(self):
        runner = self._load_runner()
        with tempfile.TemporaryDirectory() as temporary:
            log = Path(temporary) / "package-23791.log"
            log.write_text(
                "java.util.concurrent.ExecutionException\n"
                "org.apache.hadoop.hbase.security.AccessDeniedException: "
                "Insufficient permissions (action=READ, "
                "table=j59e2e_demo:auth-control)\n",
                encoding="ascii",
            )
            diagnostics = runner["_package_log_diagnostics"](log, 0)
            self.assertEqual("unknown", diagnostics.resource)
            self.assertEqual(
                "org.apache.hadoop.hbase.security.AccessDeniedException",
                diagnostics.exception_class,
            )
            self.assertEqual(
                ("READ", "auth-control"),
                (diagnostics.hbase_action, diagnostics.hbase_table),
            )

    def test_package_linkage_error_exposes_only_class_and_member(self):
        runner = self._load_runner()
        with tempfile.TemporaryDirectory() as temporary:
            log = Path(temporary) / "package-23791.log"
            log.write_text(
                "java.lang.Object[]\n"
                "java.lang.NoSuchMethodError: "
                "org.etcdhbase.runtime.Service.run(Ljava/lang/String;)V\n",
                encoding="ascii",
            )
            diagnostics = runner["_package_log_diagnostics"](log, 0)
            self.assertEqual(
                "org.etcdhbase.runtime.Service#run",
                diagnostics.linkage_member,
            )
            self.assertNotIn(
                "Service.run(Ljava/lang/String;)V",
                repr(diagnostics),
            )

    def test_package_io_error_exposes_only_a_fixed_subcategory(self):
        runner = self._load_runner()
        with tempfile.TemporaryDirectory() as temporary:
            log = Path(temporary) / "package-23791.log"
            log.write_text(
                "java.io.IOException: Connection refused private-host\n",
                encoding="ascii",
            )
            diagnostics = runner["_package_log_diagnostics"](log, 0)
            self.assertEqual(
                ("package.io", "connection-refused"),
                (diagnostics.category, diagnostics.io_category),
            )
            self.assertNotIn("private-host", repr(diagnostics))

    def test_package_exit_report_exposes_only_a_fixed_category(self):
        report = _failure_report(
            "f" * 40, "package-runtime", "fixture",
            "j59-3-fixture:package.tls-exited",
            failure_package_category="package.permission",
            failure_package_exit_code=2,
            failure_package_resource="unknown",
            failure_package_exception_class=(
                "org.apache.hadoop.hbase.security.AccessDeniedException"
            ),
            failure_package_hbase_action="READ",
            failure_package_hbase_table="auth-control",
            cleanup_detail="j59-3-fixture:cleanup.services",
        )
        self.assertEqual("package.permission", report["failure_package_category"])
        self.assertEqual(2, report["failure_package_exit_code"])
        self.assertEqual("unknown", report["failure_package_resource"])
        self.assertEqual(
            "org.apache.hadoop.hbase.security.AccessDeniedException",
            report["failure_package_exception_class"],
        )
        self.assertEqual("READ", report["failure_package_hbase_action"])
        self.assertEqual("auth-control", report["failure_package_hbase_table"])
        with self.assertRaisesRegex(
                verify.E2EError,
                "package.permission.*package-exit=2.*AccessDeniedException.*READ:auth-control"):
            verify.validate_report(report, "f" * 40, _provenance())
        unsafe = {**report, "failure_package_category": "private.backend.host"}
        with self.assertRaisesRegex(verify.E2EError, "unapproved"):
            verify.validate_report(unsafe, "f" * 40, _provenance())
        unsafe = {**report, "failure_package_exit_code": 999}
        with self.assertRaisesRegex(verify.E2EError, "unapproved"):
            verify.validate_report(unsafe, "f" * 40, _provenance())
        unsafe = {**report, "failure_package_resource": "private.backend.Key"}
        with self.assertRaisesRegex(verify.E2EError, "unapproved"):
            verify.validate_report(unsafe, "f" * 40, _provenance())
        unsafe = {**report, "failure_package_exception_class": "private.backend.Key"}
        with self.assertRaisesRegex(verify.E2EError, "unapproved"):
            verify.validate_report(unsafe, "f" * 40, _provenance())
        unsafe = {**report, "failure_package_io_detail": "private-host:2181"}
        with self.assertRaisesRegex(verify.E2EError, "unapproved fields"):
            verify.validate_report(unsafe, "f" * 40, _provenance())

    def test_container_readiness_reads_only_the_bounded_private_log_tail(self):
        runner = self._load_runner()
        function = runner["_container_log_has_data_readiness"]
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "docker.log"
            output.write_bytes(b"padding\n" * 10_000 + b"data_readiness=READY\n")

            def run_to_stream(command, cwd, stream, **kwargs):
                stream.write(output.read_bytes())
                return mock.Mock(returncode=0)

            with mock.patch.object(
                function.__globals__["build_process"], "run_to_stream",
                side_effect=run_to_stream,
            ) as run:
                self.assertTrue(function("private-container"))
            self.assertEqual(
                ["docker", "logs", "--tail", "1000", "private-container"],
                run.call_args.args[0],
            )

    def test_cleanup_attempts_every_owned_release_and_returns_its_first_failure(self):
        runner = self._load_runner()
        fixture = runner["SecureRuntimeFixture"].__new__(runner["SecureRuntimeFixture"])
        fixture.failure_stage = "package-runtime"
        calls = []

        def operation(name, *, fail=False):
            def run():
                calls.append(name)
                if fail:
                    raise runner["FixtureError"]("private cleanup")
            return run

        fixture._stop_all_services = operation("services")
        fixture._stop_hbase = operation("hbase", fail=True)
        fixture._remove_image = operation("image")
        fixture._remove_host_secret_link = operation("link")
        fixture._restore_image_secret_ownership = operation("ownership")
        captured = fixture._cleanup_owned_resources()
        self.assertEqual(["services", "hbase", "image", "link", "ownership"], calls)
        self.assertEqual("package-runtime", fixture.failure_stage)
        self.assertEqual("j59-3-fixture:cleanup.hbase", captured.failure_detail)

    def test_cleanup_result_is_returned_without_selecting_failure_stage(self):
        runner = self._load_runner()
        fixture = runner["SecureRuntimeFixture"].__new__(runner["SecureRuntimeFixture"])
        fixture.failure_stage = "fixture-initialization"
        fixture._stop_all_services = mock.Mock(
            side_effect=runner["FixtureError"]("private cleanup"),
        )
        fixture._stop_hbase = mock.Mock()
        fixture._remove_image = mock.Mock()
        fixture._remove_host_secret_link = mock.Mock()
        fixture._restore_image_secret_ownership = mock.Mock()

        self.assertIsNotNone(fixture._cleanup_owned_resources())

    def test_cleanup_failure_reports_only_an_allowlisted_operation(self):
        runner = self._load_runner()
        failure = runner["FixtureCleanupError"]("secret-ownership")
        detail = runner["_safe_failure_detail"](failure)
        self.assertEqual("j59-3-fixture:cleanup.secret-ownership", detail)
        report = _failure_report(
            "f" * 40, "cleanup", "fixture", detail,
        )
        with self.assertRaisesRegex(
            verify.E2EError,
            r"cleanup \(fixture\) \[j59-3-fixture:cleanup\.secret-ownership\]",
        ):
            verify.validate_report(report, "f" * 40, _provenance())

        unsafe = {**report, "failure_detail": "j59-3-fixture:cleanup.token=/private"}
        with self.assertRaisesRegex(verify.E2EError, "unapproved values"):
            verify.validate_report(unsafe, "f" * 40, _provenance())

    def test_package_readiness_failure_preserves_a_distinct_safe_stage(self):
        runner = self._load_runner()
        failure = runner["FixtureStageError"](
            "private package failure",
            "j59-3-fixture:package.readiness-timeout",
        )
        detail = runner["_safe_failure_detail"](failure)
        self.assertEqual("j59-3-fixture:package.readiness-timeout", detail)
        report = _failure_report(
            "f" * 40, "package-runtime", "fixture", detail,
        )
        with self.assertRaisesRegex(
            verify.E2EError,
            r"package-runtime \(fixture\) \[j59-3-fixture:package\.readiness-timeout\]",
        ):
            verify.validate_report(report, "f" * 40, _provenance())
        self.assertNotIn("private", json.dumps(report))

    def test_failed_container_start_keeps_only_a_container_docker_actually_created(self):
        runner = self._load_runner()
        fixture_type = runner["SecureRuntimeFixture"]
        fixture = fixture_type.__new__(fixture_type)
        fixture.containers = {"created", "not-created"}

        def inspect(command, **_kwargs):
            if command[-1] == "created":
                return mock.Mock(returncode=0, stderr=b"")
            return mock.Mock(returncode=1, stderr=b"Error: No such container: not-created")

        runtime_globals = fixture_type._adopt_container_after_failed_start.__globals__
        with mock.patch.dict(runtime_globals, {"subprocess": mock.Mock()}):
            runtime_globals["subprocess"].run = mock.Mock(side_effect=inspect)
            fixture._adopt_container_after_failed_start("created")
            fixture._adopt_container_after_failed_start("not-created")

        self.assertEqual({"created"}, fixture.containers)

    def test_failed_container_inspect_keeps_ownership_when_absence_is_unknown(self):
        runner = self._load_runner()
        fixture_type = runner["SecureRuntimeFixture"]
        fixture = fixture_type.__new__(fixture_type)
        fixture.containers = {"unresolved"}
        result = mock.Mock(returncode=1, stderr=b"Cannot connect to the Docker daemon")
        with mock.patch.object(
            fixture_type._adopt_container_after_failed_start.__globals__["subprocess"],
            "run", return_value=result,
        ):
            fixture._adopt_container_after_failed_start("unresolved")
        self.assertEqual({"unresolved"}, fixture.containers)

    def test_container_removal_attempts_every_container_after_a_timeout(self):
        runner = self._load_runner()
        fixture_type = runner["SecureRuntimeFixture"]
        fixture = fixture_type.__new__(fixture_type)
        fixture.services = {}
        fixture.containers = {"first", "second"}
        attempted = []

        def remove(name):
            attempted.append(name)
            if name == "first":
                raise runner["FixtureError"]("private timeout")
            fixture.containers.discard(name)

        fixture._remove_container = mock.Mock(side_effect=remove)
        cleanup = fixture._cleanup_owned_resources()

        self.assertEqual({"first", "second"}, set(attempted))
        self.assertIn("first", fixture.containers)
        self.assertEqual("j59-3-fixture:cleanup.services", cleanup.failure_detail)

    def test_container_removal_keeps_ownership_when_absence_is_unknown(self):
        runner = self._load_runner()
        fixture_type = runner["SecureRuntimeFixture"]
        fixture = fixture_type.__new__(fixture_type)
        fixture.containers = {"unresolved"}
        responses = (
            mock.Mock(returncode=1, stderr=b"daemon unavailable"),
            mock.Mock(returncode=1, stderr=b"daemon unavailable"),
        )
        with mock.patch.object(
            fixture_type._remove_container.__globals__["subprocess"],
            "run", side_effect=responses,
        ):
            with self.assertRaises(runner["FixtureError"]):
                fixture._remove_container("unresolved")
        self.assertEqual({"unresolved"}, fixture.containers)

    def test_container_removal_releases_ownership_only_after_confirmed_absence(self):
        runner = self._load_runner()
        fixture_type = runner["SecureRuntimeFixture"]
        fixture = fixture_type.__new__(fixture_type)
        fixture.containers = {"removed"}
        responses = (
            mock.Mock(returncode=1, stderr=b"removal interrupted"),
            mock.Mock(returncode=1, stderr=b"Error: No such container: removed"),
        )
        with mock.patch.object(
            fixture_type._remove_container.__globals__["subprocess"],
            "run", side_effect=responses,
        ):
            fixture._remove_container("removed")
        self.assertEqual(set(), fixture.containers)

    def test_owned_command_timeout_terminates_its_child_process_group(self):
        runner = self._load_runner()
        fixture_type = runner["SecureRuntimeFixture"]
        fixture = fixture_type.__new__(fixture_type)
        with tempfile.TemporaryDirectory() as temporary:
            pid_path = Path(temporary) / "child.pid"
            owner = """
import subprocess
import sys
import time
from pathlib import Path
child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
Path(sys.argv[1]).write_text(str(child.pid))
time.sleep(60)
"""
            with self.assertRaises(runner["FixtureCommandTimeoutError"]):
                fixture._run_private(
                    [sys.executable, "-c", owner, str(pid_path)],
                    "private owned command",
                    timeout=1,
                )
            child_pid = int(pid_path.read_text())
            deadline = time.monotonic() + 5
            while True:
                state = subprocess.run(
                    ["ps", "-p", str(child_pid), "-o", "stat="],
                    capture_output=True, text=True, check=False,
                ).stdout.strip()
                if not state or state.startswith("Z"):
                    break
                if time.monotonic() >= deadline:
                    self.fail("owned command descendant survived timeout cleanup")
                time.sleep(0.05)

    def test_owned_command_nonzero_exit_terminates_descendants(self):
        runner = self._load_runner()
        fixture_type = runner["SecureRuntimeFixture"]
        fixture = fixture_type.__new__(fixture_type)
        with tempfile.TemporaryDirectory() as temporary:
            pid_path = Path(temporary) / "child.pid"
            owner = """
import subprocess
import sys
import time
from pathlib import Path
child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
Path(sys.argv[1]).write_text(str(child.pid))
raise SystemExit(7)
"""
            with self.assertRaises(runner["FixtureCommandExitError"]):
                fixture._run_private(
                    [sys.executable, "-c", owner, str(pid_path)],
                    "private failed command",
                    timeout=5,
                )
            child_pid = int(pid_path.read_text())
            deadline = time.monotonic() + 5
            while True:
                state = subprocess.run(
                    ["ps", "-p", str(child_pid), "-o", "stat="],
                    capture_output=True, text=True, check=False,
                ).stdout.strip()
                if not state or state.startswith("Z"):
                    break
                if time.monotonic() >= deadline:
                    self.fail("descendant survived nonzero owned-command exit")
                time.sleep(0.05)

    def test_package_launch_records_its_log_offset_before_starting(self):
        runner = self._load_runner()
        fixture_type = runner["SecureRuntimeFixture"]
        fixture = fixture_type.__new__(fixture_type)
        with tempfile.TemporaryDirectory() as temporary:
            fixture.logs = Path(temporary)
            fixture.runtime_root = Path(temporary)
            fixture.package_secrets = Path(temporary)
            fixture.config_dir = Path(temporary)
            fixture.services = {}
            endpoint = "https://127.0.0.1:23791"
            log_path = fixture.logs / "package-23791.log"
            log_path.write_text("old data_readiness=READY\n", encoding="ascii")
            expected_offset = log_path.stat().st_size
            process = mock.Mock()
            log = mock.Mock()
            fixture._start_process = mock.Mock(return_value=process)
            fixture._wait_for_tls = mock.Mock()
            runtime_globals = fixture_type._start_package_once.__globals__
            original_open = fixture_type._start_package_once.__globals__["Path"].open
            original_offset = fixture_type._start_package_once.__globals__["_private_log_offset"]
            def open_log(path, mode):
                if mode == "rb":
                    return original_open(path, mode)
                self.assertEqual(log_path, path)
                self.assertEqual("ab", mode)
                return log
            def offset(stream):
                self.assertIs(stream, log)
                return expected_offset
            fixture_type._start_package_once.__globals__["Path"].open = open_log
            fixture_type._start_package_once.__globals__["_private_log_offset"] = offset
            try:
                fixture._start_package_once(endpoint)
            finally:
                fixture_type._start_package_once.__globals__["Path"].open = original_open
                fixture_type._start_package_once.__globals__["_private_log_offset"] = \
                    original_offset
            self.assertEqual(
                expected_offset, fixture.services[endpoint].log_offset,
            )
            fixture._wait_for_tls.assert_called_once_with(
                endpoint, process, log_offset=expected_offset,
            )
            environment = fixture._start_process.call_args.args[2]
            self.assertIn(
                "-Dzookeeper.registry.async.get.timeout=30000",
                environment["JAVA_TOOL_OPTIONS"],
            )
            self.assertIn("-Detcdhbase.m4.debug.failures=true", environment["JAVA_TOOL_OPTIONS"])
            self.assertIn("-Xlog:exceptions=info", environment["JAVA_TOOL_OPTIONS"])
            for option in (
                "--add-exports=java.base/jdk.internal.misc=ALL-UNNAMED",
                "--add-opens=java.base/java.nio=ALL-UNNAMED",
                "--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED",
            ):
                self.assertIn(option, environment["JAVA_TOOL_OPTIONS"])

    def test_image_launch_applies_java21_hbase_module_contract(self):
        runner = self._load_runner()
        fixture_type = runner["SecureRuntimeFixture"]
        fixture = fixture_type.__new__(fixture_type)
        fixture.containers = set()
        fixture.image_id = "sha256:" + "a" * 64
        fixture.image_secrets = Path("/fixture/secrets")
        fixture._run_output = mock.Mock(return_value="")
        fixture._wait_for_tls = mock.Mock()

        fixture._start_image(1, "https://127.0.0.1:23791")

        command = fixture._run_output.call_args.args[0]
        java_options = command[command.index("--env") + 1]
        self.assertTrue(java_options.startswith("JAVA_TOOL_OPTIONS="))
        for option in (
            "-Djava.security.krb5.conf=/run/secrets/etcd-hbase/krb5.conf",
            "-Dzookeeper.registry.async.get.timeout=30000",
            "-Detcdhbase.m4.debug.failures=true",
            "-Xlog:exceptions=info",
            "--add-exports=java.base/jdk.internal.misc=ALL-UNNAMED",
            "--add-opens=java.base/java.nio=ALL-UNNAMED",
            "--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED",
        ):
            self.assertIn(option, java_options)

    def test_activation_configures_distinct_authenticated_owner_peers(self):
        runner = self._load_runner()
        fixture = runner["SecureRuntimeFixture"].__new__(runner["SecureRuntimeFixture"])

        first = fixture._activation(1)
        second = fixture._activation(2)
        image_first = fixture._activation(3)

        self.assertEqual("j59-owner-1", first["owner_instance_id"])
        self.assertEqual("j59-owner-2", second["owner_instance_id"])
        self.assertTrue(first["m4_lease_api_enabled"])
        self.assertEqual(23891, first["owner_forwarding"]["port"])
        self.assertEqual(23892, second["owner_forwarding"]["port"])
        self.assertEqual(
            "j59-owner-2",
            second["owner_forwarding"]["peers"][1]["peer_identity"],
        )
        self.assertEqual(
            ["1", "2"],
            [peer["member_id"] for peer in first["owner_forwarding"]["peers"]],
        )
        self.assertEqual(
            ["3", "4"],
            [peer["member_id"] for peer in image_first["owner_forwarding"]["peers"]],
        )
        fixture.cluster_id = "1881a572-8eb0-4b24-a953-2607b0e3333f"
        fixture.client_principal = "client@EXAMPLE.COM"
        values = {
            "hbase_quorum": "127.0.0.1",
            "hbase_client_port": "16000",
            "auth_control_principal": "control@EXAMPLE.COM",
            "background_principal": "background@EXAMPLE.COM",
        }
        initialization = fixture._secure_initialization(values, "j59_test")
        runtime = fixture._server_config(
            values, "https://127.0.0.1:23791", "j59_test", "j59-test",
        )
        for configuration in (initialization, runtime):
            self.assertNotIn(
                "COMPACTION",
                configuration["table_groups"][0]["system_table"]["record_categories"],
            )
            self.assertEqual(2, configuration["salt_profiles"][0]["bucket_count"])
            self.assertEqual(["0001"], configuration["salt_profiles"][0]["split_keys_hex"])
            self.assertEqual(["0001"], configuration["table_groups"][0]["system_table"]["split_keys_hex"])
            for candidate in configuration["table_groups"][0]["history_candidates"]:
                for table in candidate["tables"]:
                    self.assertEqual(["0001"], table["split_keys_hex"])
            self.assertEqual(
                configuration["salt_profiles"][0]["id"],
                configuration["table_groups"][0]["salt_profile_id"],
            )
            authentication = configuration.get("authentication")
            if authentication is not None:
                self.assertEqual(64, authentication["session_slots"])
                self.assertEqual(64, authentication["maximum_identity_containers"])
                self.assertEqual(
                    configuration["salt_profiles"][0]["id"],
                    authentication["auth_control"]["salt_profile_id"],
                )
            resources = configuration.get("resources")
            if resources is not None:
                self.assertEqual(64, resources["max_concurrent_requests"])
                self.assertEqual(32, resources["max_scanners_per_table"])

    def test_package_stop_settles_an_exited_leader_before_releasing_ownership(self):
        runner = self._load_runner()
        fixture = runner["SecureRuntimeFixture"].__new__(runner["SecureRuntimeFixture"])
        process = mock.Mock()
        process.poll.return_value = 0
        process.wait.return_value = 0
        process.returncode = 0
        log = mock.Mock()
        with mock.patch.object(
            fixture._stop_process.__globals__["build_process"],
            "stop_group",
        ) as stop:
            fixture._stop_process(
                process, log, "published package cleanup",
                label_suffix="package-23791", require_graceful=False,
            )
        stop.assert_called_once_with(process, grace=45)
        log.close.assert_called_once_with()

    def test_sigterm_handler_is_installed_and_restored_around_execution(self):
        runner = self._load_runner()
        fixture = runner["SecureRuntimeFixture"].__new__(runner["SecureRuntimeFixture"])
        fixture.failure_stage = "fixture-initialization"
        fixture._prepare_paths = mock.Mock(side_effect=runner["FixtureError"]("private"))
        fixture._stop_all_services = mock.Mock()
        fixture._stop_hbase = mock.Mock()
        fixture._remove_image = mock.Mock()
        fixture._remove_host_secret_link = mock.Mock()
        fixture._restore_image_secret_ownership = mock.Mock()
        observed = []

        fixture._prepare_paths.side_effect = lambda: (
            observed.append(signal.getsignal(signal.SIGTERM)),
            (_ for _ in ()).throw(runner["FixtureError"]("private")),
        )
        with self.assertRaises(runner["FixtureFailure"]):
            fixture.execute()
        self.assertNotEqual(signal.SIG_DFL, observed[0])
        self.assertEqual("fixture-paths", fixture.failure_stage)

    def test_fixture_dependency_resolution_requests_private_maven_classification(self):
        runner = self._load_runner()
        fixture = runner["SecureRuntimeFixture"].__new__(runner["SecureRuntimeFixture"])

        with tempfile.TemporaryDirectory() as temporary:
            fixture.workspace = Path(temporary)

            def write_classpath(command, _label, **_kwargs):
                output_argument = next(
                    argument for argument in command
                    if argument.startswith("-Dmdep.outputFile=")
                )
                classpath_file = Path(output_argument.split("=", maxsplit=1)[1])
                classpath_file.write_text("fixture-dependency.jar", encoding="utf-8")

            with mock.patch.object(fixture, "_run_private", side_effect=write_classpath) as run_private:
                fixture._resolve_fixture_dependencies()

        self.assertEqual("fixture-dependency.jar", fixture.fixture_classpath)
        self.assertEqual(1, run_private.call_count)
        self.assertTrue(run_private.call_args.kwargs["classify_maven"])

    def test_fixture_dependency_resolution_retries_only_transient_maven_failures(self):
        runner = self._load_runner()
        fixture = runner["SecureRuntimeFixture"].__new__(runner["SecureRuntimeFixture"])

        with tempfile.TemporaryDirectory() as temporary:
            fixture.workspace = Path(temporary)

            def write_classpath(command, _label, **_kwargs):
                output_argument = next(
                    argument for argument in command
                    if argument.startswith("-Dmdep.outputFile=")
                )
                Path(output_argument.split("=", maxsplit=1)[1]).write_text(
                    "fixture-dependency.jar",
                    encoding="utf-8",
                )

            rate_limited = runner["FixtureCommandExitError"](
                "private",
                failure_command_category="maven-central-rate-limited",
            )
            calls = 0

            def retry_then_write(command, label, **kwargs):
                nonlocal calls
                calls += 1
                if calls == 1:
                    raise rate_limited
                write_classpath(command, label, **kwargs)

            with mock.patch.dict(
                fixture._resolve_fixture_dependencies.__globals__,
                {"FIXTURE_MAVEN_RETRY_DELAYS_SECONDS": (0, 0)},
            ), mock.patch.object(
                fixture,
                "_run_private",
                side_effect=retry_then_write,
            ) as run_private:
                fixture._resolve_fixture_dependencies()

            self.assertEqual(2, run_private.call_count)
            self.assertEqual("fixture-dependency.jar", fixture.fixture_classpath)

            rejected = runner["FixtureCommandExitError"](
                "private",
                failure_command_category="maven-checksum-mismatch",
            )
            with mock.patch.object(fixture, "_run_private", side_effect=rejected) as run_private:
                with self.assertRaisesRegex(runner["FixtureCommandExitError"], "private"):
                    fixture._resolve_fixture_dependencies()
            self.assertEqual(1, run_private.call_count)

    def test_resource_rejection_reason_is_a_fixed_package_diagnostic(self):
        runner = self._load_runner()
        content = (
            b"resource_rejection method_class=GRANT trace_id=redacted "
            b"reason=GRPC_REQUEST_BYTES_LIMIT resource_scope=RPC dimension=REQUEST_BYTES "
            b"used=1 capacity=0 attempted=2\n"
        )
        self.assertEqual("package.resource-exhausted", runner["_package_failure_category"](content))
        self.assertEqual("grpc-request-bytes-limit", runner["_package_resource"](content))
        self.assertIn(
            runner["_package_resource"](content),
            verify.SAFE_PACKAGE_RESOURCES,
        )
        self.assertEqual(
            "lease-grant-id-space-exhausted",
            runner["_package_resource"](
                b"[M4 diagnostic] lease_grant_failure=ID_SPACE_EXHAUSTED\n"
            ),
        )
        self.assertEqual(
            "lease-grant-backend-resource-limit",
            runner["_package_resource"](
                b"[M4 diagnostic] lease_grant_failure=RESOURCE_LIMIT\n"
            ),
        )
        self.assertEqual(
            "lease-grant-gateway-admission-backend-resource-limit",
            runner["_package_resource"](
                b"[M4 diagnostic] lease_gateway_failure=admission.RESOURCE_LIMIT\n"
            ),
        )

    def test_auth_registry_command_requests_private_failure_classification(self):
        runner = self._load_runner()
        fixture_type = runner["SecureRuntimeFixture"]
        fixture = fixture_type.__new__(fixture_type)
        fixture.logs = Path("fixture-logs")
        fixture.package_secrets = Path("fixture-secrets")
        fixture.config_dir = Path("fixture-config")
        with mock.patch.object(fixture, "_artifact_classpath", return_value="published.jar"):
            with mock.patch.object(fixture, "_run_private") as run_private:
                with mock.patch.dict(
                    fixture_type._run_private.__globals__,
                    {"_private_log_offset": mock.Mock(return_value=0)},
                ):
                    fixture._initialize_auth_registry()

        self.assertEqual(1, run_private.call_count)
        self.assertTrue(run_private.call_args.kwargs["classify_auth_registry"])

    def test_private_logs_are_created_after_the_workspace(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            runtime_root = root / "artifact"
            runtime = runtime_root / "runtime"
            runtime.mkdir(parents=True)
            (runtime / "etcd-hbase").write_text("runtime", encoding="utf-8")
            workspace = root / "run"
            runner = self._load_runner()
            fixture = runner["SecureRuntimeFixture"](
                workspace, runtime_root, "f" * 40, root / "provenance.json",
            )
            self.assertFalse(workspace.exists())
            fixture._prepare_paths()
            self.assertEqual(0o700, stat.S_IMODE(fixture.logs.stat().st_mode))

    def test_fixture_compilation_reports_the_failing_substep(self):
        runner = self._load_runner()
        fixture_type = runner["SecureRuntimeFixture"]
        fixture = fixture_type.__new__(fixture_type)
        fixture.fixture_classpath = "fixture-classpath"
        fixture.helper_classes = Path("fixture-classes")
        observed_stages = []
        commands = []

        def record_command(command, *_args, **_kwargs):
            observed_stages.append(fixture.failure_stage)
            commands.append(command)

        def record_artifact_classpath():
            observed_stages.append(fixture.failure_stage)
            return "published-artifact-classpath"

        with mock.patch.object(fixture, "_run_private", side_effect=record_command), \
                mock.patch.object(
                    fixture, "_artifact_classpath", side_effect=record_artifact_classpath,
                ):
            fixture._compile_fixtures()

        self.assertEqual([
            "secure-hbase-fixture-compile",
            "published-runtime-classpath",
            "published-runtime-fixture-compile",
        ], observed_stages)
        fixture_compile = commands[0]
        fixture_classpath_index = fixture_compile.index("-cp") + 1
        self.assertEqual("fixture-classpath", fixture_compile[fixture_classpath_index])
        compile_command = commands[-1]
        classpath_index = compile_command.index("-cp") + 1
        self.assertEqual(
            os.pathsep.join(("published-artifact-classpath", "fixture-classpath")),
            compile_command[classpath_index],
        )

    def test_table_initialization_reports_readiness_io_substep(self):
        runner = self._load_runner()
        fixture_type = runner["SecureRuntimeFixture"]
        fixture = fixture_type.__new__(fixture_type)
        fixture.workspace = Path("unused")
        fixture.fixture_ready = Path("private-readiness")
        runtime_globals = fixture_type._initialize_real_tables.__globals__
        patch_readiness = mock.patch.dict(
            runtime_globals,
            {"_read_properties": mock.Mock(side_effect=OSError("private"))},
        )
        with patch_readiness:
            with self.assertRaises(OSError):
                fixture._initialize_real_tables()

        self.assertEqual("table-initialization-readiness", fixture.failure_stage)

    def test_table_initialization_reports_classpath_io_substep(self):
        runner = self._load_runner()
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = self._table_initialization_fixture(runner, root)
            values = self._table_initialization_values(root)
            runtime_globals = runner["SecureRuntimeFixture"]._initialize_real_tables.__globals__
            patch_readiness = mock.patch.dict(
                runtime_globals, {"_read_properties": mock.Mock(return_value=values)},
            )
            with patch_readiness, \
                    mock.patch.object(fixture, "_artifact_classpath", side_effect=OSError("private")):
                with self.assertRaises(OSError):
                    fixture._initialize_real_tables()

        self.assertEqual("table-initialization-classpath", fixture.failure_stage)

    def test_table_initialization_reports_command_substep(self):
        runner = self._load_runner()
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = self._table_initialization_fixture(runner, root)
            values = self._table_initialization_values(root)
            command_failure = runner["FixtureCommandStartError"]("private")
            runtime_globals = runner["SecureRuntimeFixture"]._initialize_real_tables.__globals__
            patch_readiness = mock.patch.dict(
                runtime_globals, {"_read_properties": mock.Mock(return_value=values)},
            )
            with patch_readiness, \
                    mock.patch.object(fixture, "_artifact_classpath", return_value="artifact-classpath"), \
                    mock.patch.object(fixture, "_run_private", side_effect=command_failure):
                with self.assertRaises(runner["FixtureCommandStartError"]):
                    fixture._initialize_real_tables()

        self.assertEqual("table-initialization-command-execution", fixture.failure_stage)

    def test_table_initialization_reports_command_preparation_substep(self):
        runner = self._load_runner()
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = self._table_initialization_fixture(runner, root)
            values = self._table_initialization_values(root)
            runtime_globals = runner["SecureRuntimeFixture"]._initialize_real_tables.__globals__
            patch_inputs = mock.patch.dict(
                runtime_globals, {"_read_properties": mock.Mock(return_value=values)},
            )
            patch_required = mock.patch.dict(
                runtime_globals,
                {"_required": mock.Mock(side_effect=[
                    values["hbase_site"], values["admin_keytab"], OSError("private"),
                ])},
            )
            patch_classpath = mock.patch.object(
                fixture, "_artifact_classpath", return_value="artifact-classpath",
            )
            with patch_inputs, patch_required, patch_classpath:
                with self.assertRaises(OSError):
                    fixture._initialize_real_tables()

        self.assertEqual("table-initialization-command-prepare", fixture.failure_stage)

    def test_table_initialization_reports_completion_substep(self):
        runner = self._load_runner()
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = self._table_initialization_fixture(runner, root)
            values = self._table_initialization_values(root)
            runtime_globals = runner["SecureRuntimeFixture"]._initialize_real_tables.__globals__
            patch_readiness = mock.patch.dict(
                runtime_globals, {"_read_properties": mock.Mock(return_value=values)},
            )
            with patch_readiness, \
                    mock.patch.object(fixture, "_artifact_classpath", return_value="artifact-classpath"), \
                    mock.patch.object(fixture, "_run_private"):
                with self.assertRaisesRegex(runner["FixtureError"], "did not complete"):
                    fixture._initialize_real_tables()

        self.assertEqual("table-initialization-completion", fixture.failure_stage)

    def test_table_initialization_reports_inventory_io_substep(self):
        runner = self._load_runner()
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = self._table_initialization_fixture(runner, root)
            values = self._table_initialization_values(root)
            completion = fixture.workspace / "tables-initialized"

            def create_completion(*_args, **_kwargs):
                completion.write_text("123", encoding="ascii")

            runtime_globals = runner["SecureRuntimeFixture"]._initialize_real_tables.__globals__
            patches = (
                mock.patch.dict(
                    runtime_globals, {"_read_properties": mock.Mock(return_value=values)},
                ),
                mock.patch.object(fixture, "_artifact_classpath", return_value="artifact-classpath"),
                mock.patch.object(fixture, "_run_private", side_effect=create_completion),
                mock.patch.dict(
                    runtime_globals, {"_write_json": mock.Mock(side_effect=OSError("private"))},
                ),
            )
            with patches[0], patches[1], patches[2], patches[3]:
                with self.assertRaises(OSError):
                    fixture._initialize_real_tables()

        self.assertEqual("table-initialization-inventory", fixture.failure_stage)

    def _table_initialization_fixture(self, runner, root):
        fixture_type = runner["SecureRuntimeFixture"]
        fixture = fixture_type.__new__(fixture_type)
        fixture.workspace = root / "workspace"
        fixture.workspace.mkdir(parents=True, exist_ok=True)
        fixture.logs = root / "private-logs"
        fixture.logs.mkdir(parents=True, exist_ok=True)
        fixture.config_dir = root / "configs"
        fixture.config_dir.mkdir(parents=True, exist_ok=True)
        fixture.fixture_ready = root / "ready.properties"
        fixture.helper_classes = root / "classes"
        fixture.fixture_classpath = "fixture-classpath"
        fixture.hbase_diagnostic_offset = None
        fixture.client_principal = "client@EXAMPLE"
        fixture.trust_domain = "example"
        return fixture

    def _table_initialization_values(self, root):
        return {
            "hbase_site": str(root / "hbase-site.xml"),
            "admin_keytab": str(root / "admin.keytab"),
            "admin_principal": "admin@EXAMPLE",
            "service_principal": "service@EXAMPLE",
            "auth_control_principal": "auth-control@EXAMPLE",
            "background_principal": "background@EXAMPLE",
            "krb5_conf": str(root / "krb5.conf"),
        }

    def test_private_command_errors_use_allowlisted_categories_and_redacted_reports(self):
        runner = self._load_runner()
        fixture_type = runner["SecureRuntimeFixture"]
        fixture = fixture_type.__new__(fixture_type)
        cases = (
            (mock.patch.object(fixture_type._run_private.__globals__["build_process"],
                               "run_captured", side_effect=OSError("diagnostic-message-marker")),
             "command-start", False),
            (mock.patch.object(
                fixture_type._run_private.__globals__["build_process"], "run_captured",
                side_effect=subprocess.TimeoutExpired(["javac", "diagnostic-path-marker"], 1),
            ), "command-timeout", False),
            (mock.patch.object(
                fixture_type._run_private.__globals__["build_process"], "run_captured",
                side_effect=subprocess.SubprocessError("diagnostic-message-marker"),
            ),
             "command-error", False),
            (mock.patch.object(
                fixture_type._run_private.__globals__["build_process"], "run_captured",
                return_value=subprocess.CompletedProcess(["javac"], 1),
            ), "command-exit", False),
            (mock.patch.object(
                fixture_type._run_private.__globals__["build_process"], "run_captured",
                return_value=subprocess.CompletedProcess(
                    ["javac"], 1,
                    stderr="SecureMiniCluster.java:1: compiler.err.doesnt.exist: diagnostic-type-marker",
                ),
            ), "javac-missing-type", True),
            (mock.patch.object(
                fixture_type._run_private.__globals__["build_process"], "run_captured",
                return_value=subprocess.CompletedProcess(
                    ["javac"], 1, stderr="unrecognized diagnostic text marker",
                ),
            ), "javac-error", True),
        )
        for command_patch, expected_class, classify_javac in cases:
            with self.subTest(failure_class=expected_class):
                self._assert_private_command_failure(
                    runner, fixture, command_patch, expected_class, classify_javac,
                )

    def test_javac_failure_survives_a_group_cleanup_failure_to_the_safe_report(self):
        runner = self._load_runner()
        fixture_type = runner["SecureRuntimeFixture"]
        fixture = fixture_type.__new__(fixture_type)
        cleanup = PermissionError(errno.EPERM, "private cleanup")
        process = mock.Mock()
        process.wait.return_value = 1

        def start(command, **kwargs):
            kwargs["stderr"].write(
                b"SecureMiniCluster.java:1: compiler.err.doesnt.exist: diagnostic\n",
            )
            return process

        build_process = fixture_type._run_private.__globals__["build_process"]
        with mock.patch.object(build_process.subprocess, "Popen", side_effect=start), \
                mock.patch.object(build_process, "stop_group", side_effect=cleanup):
            with self.assertRaises(runner["FixtureCommandExitError"]) as captured:
                fixture._run_private(
                    ["javac", "diagnostic-argument-marker"], "fixture command",
                    timeout=1, classify_javac=True,
                )

        self.assertEqual("javac-missing-type", captured.exception.failure_class)
        self.assertIs(cleanup, captured.exception.__cause__)
        report = _failure_report(
            "f" * 40, "secure-hbase-fixture-compile", captured.exception.failure_class,
        )
        self.assertNotIn("diagnostic-argument-marker", json.dumps(report))
        with self.assertRaisesRegex(
                verify.E2EError, "secure-hbase-fixture-compile \\(javac-missing-type\\)"):
            verify.validate_report(report, "f" * 40, _provenance())

    def test_maven_failure_survives_a_stream_cleanup_failure_to_the_safe_report(self):
        runner = self._load_runner()
        fixture_type = runner["SecureRuntimeFixture"]
        fixture = fixture_type.__new__(fixture_type)
        cleanup = PermissionError(errno.EPERM, "private cleanup")
        private_output = b"Could not transfer artifact private.group:artifact; status code: 429\n"

        def fail(command, cwd, output, **kwargs):
            output.write(private_output)
            failure = subprocess.CalledProcessError(1, command)
            failure.__cause__ = cleanup
            raise failure

        build_process = fixture_type._run_private.__globals__["build_process"]
        with mock.patch.object(build_process, "run_to_stream", side_effect=fail):
            with self.assertRaises(runner["FixtureCommandExitError"]) as captured:
                fixture._run_private(
                    ["mvnw", "dependency:build-classpath"], "fixture dependencies",
                    timeout=1, classify_maven=True,
                )

        self.assertEqual(
            "maven-central-rate-limited", captured.exception.failure_command_category,
        )
        self.assertIs(cleanup, captured.exception.__cause__)
        report = _failure_report(
            "f" * 40, "fixture-dependencies", captured.exception.failure_class,
            failure_command_category=captured.exception.failure_command_category,
        )
        self.assertNotIn("private.group", json.dumps(report))
        with self.assertRaisesRegex(
                verify.E2EError, "maven-central-rate-limited"):
            verify.validate_report(report, "f" * 40, _provenance())

    def test_fixture_dependency_failure_exposes_only_a_maven_category(self):
        runner = self._load_runner()
        fixture_type = runner["SecureRuntimeFixture"]
        fixture = fixture_type.__new__(fixture_type)
        secret_diagnostic = (
            "Could not transfer artifact private.group:private-artifact:1.0; "
            "status code: 429; token=private-marker"
        )

        def fail_with_private_output(command, **kwargs):
            return subprocess.CompletedProcess(command, 1)

        def fail_with_private_diagnostic(command, cwd, output, **kwargs):
            output.write(secret_diagnostic.encode("utf-8"))
            return subprocess.CompletedProcess(command, 1)

        with mock.patch.object(
            fixture_type._run_private.__globals__["build_process"],
            "run_to_stream", side_effect=fail_with_private_diagnostic,
        ):
            with self.assertRaises(runner["FixtureCommandExitError"]) as captured:
                fixture._run_private(
                    ["mvnw", "dependency:build-classpath"],
                    "HBase fixture dependency resolution", timeout=900,
                    classify_maven=True,
                )

        self.assertEqual(
            "maven-central-rate-limited", captured.exception.failure_command_category,
        )
        self.assertEqual("command-exit", captured.exception.failure_class)
        report = _failure_report(
            "f" * 40, "fixture-dependencies", "command-exit",
            failure_command_category=captured.exception.failure_command_category,
        )
        report_text = json.dumps(report)
        self.assertIn('"failure_command_category": "maven-central-rate-limited"', report_text)
        self.assertNotIn("private.group", report_text)
        self.assertNotIn("private-artifact", report_text)
        self.assertNotIn("token=private-marker", report_text)
        with self.assertRaisesRegex(verify.E2EError, "maven-central-rate-limited") as failure:
            verify.validate_report(report, "f" * 40, _provenance())
        self.assertNotIn("private.group", str(failure.exception))
        self.assertNotIn("token=private-marker", str(failure.exception))

    def test_maven_failure_classifier_uses_only_fixed_categories(self):
        runner = self._load_runner()
        cases = (
            ("status code: 429", "maven-central-rate-limited"),
            ("Checksum validation failed for private/artifact", "maven-checksum-mismatch"),
            ("SHA-256 mismatch for private/artifact", "maven-checksum-mismatch"),
            ("maven-lock: private coordinate is unapproved", "maven-lock-rejected"),
            ("Non-parseable POM private/pom.xml", "maven-model-invalid"),
            ("No plugin found for prefix dependency", "maven-plugin-resolution"),
            ("Could not find artifact private:artifact:1", "maven-artifact-not-found"),
            ("Could not transfer artifact private:artifact:1", "maven-transfer-failure"),
            ("Non-resolvable import POM private:artifact", "maven-dependency-resolution"),
            ("Dependency convergence error private:artifact", "maven-dependency-conflict"),
            ("BUILD FAILURE private/path token=marker", "maven-build-failure"),
            ("unrecognized private diagnostic token=marker", "unknown"),
        )
        for diagnostics, expected_category in cases:
            with self.subTest(category=expected_category):
                self.assertEqual(
                    expected_category, runner["_maven_failure_category"](diagnostics),
                )

        report = _failure_report(
            "f" * 40, "fixture-dependencies", "command-exit",
            failure_command_category="repository=https://private.invalid/token",
        )
        self.assertEqual("unknown", report["failure_command_category"])
        unsafe_report = {
            **report,
            "failure_command_category": "repository=https://private.invalid/token",
        }
        with self.assertRaisesRegex(verify.E2EError, "unapproved values") as failure:
            verify.validate_report(unsafe_report, "f" * 40, _provenance())
        self.assertNotIn("private.invalid", str(failure.exception))

        wrong_stage = {**report, "failure_stage": "image-runtime"}
        with self.assertRaisesRegex(verify.E2EError, "unapproved fields"):
            verify.validate_report(wrong_stage, "f" * 40, _provenance())

        malformed_stage = {**report, "failure_stage": ["auth-registry"]}
        with self.assertRaisesRegex(verify.E2EError, "unapproved fields"):
            verify.validate_report(malformed_stage, "f" * 40, _provenance())

    def test_auth_registry_failure_classifier_uses_only_fixed_messages(self):
        runner = self._load_runner()
        cases = (
            ("auth-registry conflict: inspect status before retry", "auth-registry-conflict"),
            ("auth-registry write outcome may be unknown; inspect status before retry",
             "auth-registry-write-outcome-unknown"),
            ("auth-registry input or backend unavailable",
             "auth-registry-input-or-backend-unavailable"),
            ("private message with token=marker", "unknown"),
        )
        for diagnostics, expected_category in cases:
            with self.subTest(category=expected_category):
                self.assertEqual(
                    expected_category,
                    runner["_auth_registry_failure_category"](diagnostics),
                )

        self.assertEqual(
            "auth-registry-hbase-permission-denied",
            runner["_auth_registry_hbase_failure_category"](
                "auth-registry-backend-unavailable", "hbase-permission-denied",
            ),
        )
        self.assertEqual(
            "auth-registry-backend-unavailable",
            runner["_auth_registry_hbase_failure_category"](
                "auth-registry-backend-unavailable", "unknown",
            ),
        )
        self.assertEqual(
            "auth-registry-conflict",
            runner["_auth_registry_hbase_failure_category"](
                "auth-registry-conflict", "hbase-permission-denied",
            ),
        )

        report = _failure_report(
            "f" * 40, "auth-registry", "command-exit",
            failure_command_category="auth-registry-hbase-permission-denied",
        )
        plan_report = _failure_report(
            "f" * 40, "auth-registry", "command-exit",
            failure_command_category="auth-registry-plan-failed",
        )
        self.assertEqual(
            "auth-registry-hbase-permission-denied", report["failure_command_category"],
        )
        self.assertEqual("auth-registry-plan-failed", plan_report["failure_command_category"])
        self.assertNotIn("private", json.dumps(report))
        with self.assertRaisesRegex(
            verify.E2EError, "auth-registry-plan-failed",
        ) as plan_failure:
            verify.validate_report(plan_report, "f" * 40, _provenance())
        self.assertNotIn("private", str(plan_failure.exception))
        with self.assertRaisesRegex(
            verify.E2EError, "auth-registry-hbase-permission-denied",
        ) as failure:
            verify.validate_report(report, "f" * 40, _provenance())
        self.assertNotIn("private", str(failure.exception))

        wrong_stage = {**report, "failure_stage": "image-runtime"}
        with self.assertRaisesRegex(verify.E2EError, "unapproved fields"):
            verify.validate_report(wrong_stage, "f" * 40, _provenance())

        wrong_category = _failure_report(
            "f" * 40, "auth-registry", "command-exit",
            failure_command_category="maven-build-failure",
        )
        self.assertEqual("unknown", wrong_category["failure_command_category"])

    def test_auth_registry_failure_uses_only_new_hbase_log_category(self):
        runner = self._load_runner()
        fixture_type = runner["SecureRuntimeFixture"]
        fixture = fixture_type.__new__(fixture_type)
        fixture.logs = Path("fixture-logs")
        fixture.package_secrets = Path("fixture-secrets")
        fixture.config_dir = Path("fixture-config")
        fixture.fixture_log = mock.Mock()
        failure = runner["FixtureCommandExitError"](
            "private command failure", failure_command_category=(
                "auth-registry-input-or-backend-unavailable"
            ),
        )
        plan_command_succeeded = None
        offset_reader = mock.Mock(return_value=32)
        hbase_classifier = mock.Mock(return_value="hbase-permission-denied")
        run_private = mock.Mock(side_effect=[failure, plan_command_succeeded])

        with ExitStack() as patches:
            patches.enter_context(mock.patch.object(
                fixture, "_artifact_classpath", return_value="published.jar",
            ))
            patches.enter_context(mock.patch.object(fixture, "_run_private", run_private))
            patches.enter_context(mock.patch.dict(fixture_type._run_private.__globals__, {
                "_private_log_offset": offset_reader,
                "_hbase_log_failure_category": hbase_classifier,
            }))
            with self.assertRaises(runner["FixtureCommandExitError"]) as captured:
                fixture._initialize_auth_registry()

        offset_reader.assert_called_once_with(fixture.fixture_log)
        hbase_classifier.assert_called_once_with(
            fixture.logs / "secure-hbase-fixture.log", 32,
        )
        self.assertEqual(2, run_private.call_count)
        self.assertEqual("initialize", run_private.call_args_list[0].args[0][4])
        self.assertEqual("plan", run_private.call_args_list[1].args[0][4])
        self.assertEqual(
            "auth-registry-hbase-permission-denied",
            captured.exception.failure_command_category,
        )

    def test_auth_registry_read_only_plan_failure_classifies_original_failure(self):
        runner = self._load_runner()
        fixture = runner["SecureRuntimeFixture"].__new__(runner["SecureRuntimeFixture"])
        plan_failure = runner["FixtureCommandExitError"]("private plan failure")
        initialization_failure = runner["FixtureCommandExitError"](
            "private init failure",
            failure_command_category="auth-registry-input-or-backend-unavailable",
        )
        with mock.patch.object(fixture, "_run_private", side_effect=plan_failure):
            fixture._classify_auth_registry_failure(
                initialization_failure,
                ["java", "-cp", "published", "AuthRegistryAdminCommand", "plan"],
                Path("krb5.conf"), Path("hbase.log"), None,
            )

        self.assertEqual(
            "auth-registry-plan-failed", initialization_failure.failure_command_category,
        )
        self.assertIsNone(plan_failure.failure_command_category)

    def test_auth_control_fixture_grants_only_its_required_table_actions(self):
        root = Path(__file__).resolve().parents[2]
        source = (root / "scripts" / "verify" / "j59-3-e2e" / "InitializeFixture.java")
        content = source.read_text(encoding="utf-8")
        control_grant = re.search(
            r"grant\(admin,\s*control,\s*shortPrincipal\(authControlPrincipal\),"
            r"(?P<actions>.*?)\);",
            content,
            re.DOTALL,
        )
        self.assertIsNotNone(control_grant)
        actions = set(re.findall(
            r"Permission\.Action\.([A-Z]+)", control_grant.group("actions"),
        ))
        self.assertEqual({"READ", "WRITE", "EXEC", "CREATE", "ADMIN"}, actions)

    def test_runtime_identities_can_upgrade_only_planned_table_descriptors(self):
        root = Path(__file__).resolve().parents[2]
        source = (root / "scripts" / "verify" / "j59-3-e2e" / "InitializeFixture.java")
        content = source.read_text(encoding="utf-8")
        table_loop = re.search(
            r"for \(var schema : plan\.source\(\)\.tables\(\)\) \{(?P<loop>.*?)"
            r"\}\s*var control =",
            content,
            re.DOTALL,
        )
        self.assertIsNotNone(table_loop)
        for principal in ("servicePrincipal", "backgroundPrincipal"):
            grant = re.search(
                r"grant\(admin, table, shortPrincipal\(" + principal + r"\),"
                r"(?P<actions>.*?)\);",
                table_loop.group("loop"),
                re.DOTALL,
            )
            self.assertIsNotNone(grant)
            self.assertEqual(
                {"READ", "WRITE", "CREATE", "ADMIN"},
                set(re.findall(
                    r"Permission\.Action\.([A-Z]+)", grant.group("actions"),
                )),
            )

    def test_auth_registry_command_failure_never_exposes_private_output(self):
        runner = self._load_runner()
        fixture_type = runner["SecureRuntimeFixture"]
        fixture = fixture_type.__new__(fixture_type)
        private_output = (
            "auth-registry write outcome may be unknown; inspect status before retry\n"
            "path=/private/config token=private-marker"
        )

        def fail_with_private_diagnostic(command, cwd, output, **kwargs):
            output.write(private_output.encode("utf-8"))
            return subprocess.CompletedProcess(command, 2)

        with mock.patch.object(
            fixture_type._run_private.__globals__["build_process"],
            "run_to_stream", side_effect=fail_with_private_diagnostic,
        ):
            with self.assertRaises(runner["FixtureCommandExitError"]) as captured:
                fixture._run_private(
                    ["java", "AuthRegistryAdminCommand"],
                    "published runtime authentication registry initialization",
                    timeout=180, classify_auth_registry=True,
                )

        self.assertEqual(
            "auth-registry-write-outcome-unknown",
            captured.exception.failure_command_category,
        )
        self.assertNotIn("private-marker", str(captured.exception))
        report = _failure_report(
            "f" * 40, "auth-registry", "command-exit",
            failure_command_category=captured.exception.failure_command_category,
        )
        self.assertNotIn("private-marker", json.dumps(report))
        with self.assertRaisesRegex(
            verify.E2EError, "auth-registry-write-outcome-unknown",
        ) as failure:
            verify.validate_report(report, "f" * 40, _provenance())
        self.assertNotIn("private-marker", str(failure.exception))

    def test_private_command_environment_io_uses_a_command_category(self):
        runner = self._load_runner()
        fixture_type = runner["SecureRuntimeFixture"]
        fixture = fixture_type.__new__(fixture_type)

        class BrokenEnvironment:
            def __iter__(self):
                raise OSError("private")

        environment_patch = mock.patch.object(
            fixture_type._run_private.__globals__["os"], "environ", BrokenEnvironment(),
        )
        run_patch = mock.patch.object(
            fixture_type._run_private.__globals__["build_process"], "run_captured",
        )
        with environment_patch, run_patch as run_command:
            with self.assertRaises(runner["FixtureCommandError"]) as captured:
                fixture._run_private(["java"], "private command", timeout=1)

        run_command.assert_not_called()
        self.assertEqual("command-error", runner["_failure_class"](captured.exception))
        report = _failure_report(
            "f" * 40, "table-initialization-command-execution", "command-error",
        )
        self.assertNotIn("private", json.dumps(report))
        with self.assertRaisesRegex(
                verify.E2EError, "failed at table-initialization-command-execution"):
            verify.validate_report(report, "f" * 40, _provenance())

    def test_private_command_result_io_uses_a_command_category(self):
        runner = self._load_runner()
        fixture_type = runner["SecureRuntimeFixture"]
        fixture = fixture_type.__new__(fixture_type)

        class BrokenResult:
            @property
            def returncode(self):
                raise OSError("private")

        run_patch = mock.patch.object(
            fixture_type._run_private.__globals__["build_process"], "run_captured",
            return_value=BrokenResult(),
        )
        with run_patch:
            with self.assertRaises(runner["FixtureCommandError"]) as captured:
                fixture._run_private(["java"], "private command", timeout=1)

        self.assertEqual("command-error", runner["_failure_class"](captured.exception))
        report = _failure_report(
            "f" * 40, "table-initialization-command-execution", "command-error",
        )
        self.assertNotIn("private", json.dumps(report))
        with self.assertRaisesRegex(
                verify.E2EError, "failed at table-initialization-command-execution"):
            verify.validate_report(report, "f" * 40, _provenance())

    def test_os_error_reports_allowlisted_errno_categories_without_details(self):
        runner = self._load_runner()
        failure = PermissionError(errno.EACCES, "private", "/private/keytab")
        failure_class = runner["_failure_class"](failure)
        self.assertEqual("io-permission", failure_class)
        self.assertEqual("io-other", runner["_failure_class"](OSError(9999, "private")))

        report = _failure_report(
            "f" * 40, "table-initialization-command-execution", failure_class,
        )
        report_text = json.dumps(report)
        self.assertNotIn("private", report_text)
        self.assertNotIn("/private/keytab", report_text)
        with self.assertRaisesRegex(
                verify.E2EError, r"failed at table-initialization-command-execution \(io-permission\)"):
            verify.validate_report(report, "f" * 40, _provenance())

    def _assert_safe_failure_report(self, report, expected_pattern):
        self.assertEqual("failed", report["status"])
        report_text = json.dumps(report)
        self.assertNotIn("credential", report_text)
        self.assertNotIn("/private/keytab", report_text)
        with self.assertRaisesRegex(verify.E2EError, expected_pattern):
            verify.validate_report(report, "f" * 40, _provenance())

    def test_fixture_failure_marker_is_allowlisted_and_report_stays_failed(self):
        runner = self._load_runner()
        with tempfile.TemporaryDirectory() as temporary:
            marker = Path(temporary) / "failure-class"
            marker.write_text(
                "java-no-such-field\njackson:EnumDeserializer#createContextual."
                "READ_UNKNOWN_ENUM_VALUES_USING_DEFAULT_VALUE\n", encoding="ascii",
            )
            failure_class, failure_detail, hbase_state = runner["_fixture_failure_marker_info"](marker)
            self.assertEqual("java-no-such-field", failure_class)
            self.assertIsNone(hbase_state)
            self.assertEqual(
                "jackson:EnumDeserializer#createContextual.READ_UNKNOWN_ENUM_VALUES_USING_DEFAULT_VALUE",
                failure_detail,
            )
            exit_failure = runner["FixtureCommandExitError"](
                "fixture command failed", failure_class, failure_detail,
            )
            self.assertEqual(
                "jackson:EnumDeserializer#createContextual.READ_UNKNOWN_ENUM_VALUES_USING_DEFAULT_VALUE",
                runner["_safe_failure_detail"](exit_failure),
            )
            report = _failure_report("f" * 40, "table-initialization-command-execution",
                                           failure_class, failure_detail)
            self._assert_safe_failure_report(report, "java-no-such-field")

    def test_fixture_failure_marker_rejects_unsafe_values(self):
        runner = self._load_runner()
        with tempfile.TemporaryDirectory() as temporary:
            marker = Path(temporary) / "failure-class"
            marker.write_text("credential=/private/keytab", encoding="ascii")
            fallback_class, fallback_detail, fallback_state = runner["_fixture_failure_marker_info"](marker)
            self.assertEqual("command-exit", fallback_class)
            self.assertIsNone(fallback_detail)
            self.assertIsNone(fallback_state)
            unsafe_failure = runner["FixtureCommandExitError"](
                "fixture command failed", "java-no-such-field", "credential=/private/keytab",
            )
            self.assertIsNone(runner["_safe_failure_detail"](unsafe_failure))

    def test_fixture_failure_marker_rejects_unsafe_timeout_state(self):
        runner = self._load_runner()
        with tempfile.TemporaryDirectory() as temporary:
            marker = Path(temporary) / "failure-class"
            marker.write_text(
                "java-timeout\n"
                + verify.TABLE_GROUP_CREATE_TIMEOUT_DETAIL
                + "\nserver=10.0.0.1\n",
                encoding="ascii",
            )
            self.assertEqual(
                ("command-exit", None, None), runner["_fixture_failure_marker_info"](marker),
            )
            marker.write_text(
                "java-timeout\n"
                "j59-3-fixture:InitializeFixture#await.timeout.tableIdentityActivation\n"
                "one-live-regionserver-no-hosted-regions\n",
                encoding="ascii",
            )
            self.assertEqual(
                ("command-exit", None, None), runner["_fixture_failure_marker_info"](marker),
            )

    def test_fixture_timeout_marker_allows_only_bounded_states(self):
        runner = self._load_runner()
        with tempfile.TemporaryDirectory() as temporary:
            marker = Path(temporary) / "failure-class"
            marker.write_text(
                "java-timeout\n"
                "j59-3-fixture:InitializeFixture#await.timeout.tableIdentityActivation\n",
                encoding="ascii",
            )
            timeout_class, timeout_detail, timeout_state = runner["_fixture_failure_marker_info"](marker)
            self.assertEqual("java-timeout", timeout_class)
            self.assertIsNone(timeout_state)
            self.assertEqual(
                "j59-3-fixture:InitializeFixture#await.timeout.tableIdentityActivation",
                timeout_detail,
            )
            timeout_failure = runner["FixtureCommandExitError"](
                "fixture command failed", timeout_class, timeout_detail,
            )
            self.assertEqual(timeout_detail, runner["_safe_failure_detail"](timeout_failure))

            marker.write_text(
                "java-timeout\n"
                + verify.TABLE_GROUP_CREATE_TIMEOUT_DETAIL
                + "\nno-live-regionservers-dead-entry\n",
                encoding="ascii",
            )
            timeout_class, timeout_detail, timeout_state = runner["_fixture_failure_marker_info"](marker)
            self.assertEqual("java-timeout", timeout_class)
            self.assertEqual(verify.TABLE_GROUP_CREATE_TIMEOUT_DETAIL, timeout_detail)
            self.assertEqual("no-live-regionservers-dead-entry", timeout_state)
            state_failure = runner["FixtureCommandExitError"](
                "fixture command failed",
                timeout_class,
                timeout_detail,
                failure_hbase_state=timeout_state,
            )
            self.assertEqual(
                timeout_state, runner["_safe_failure_hbase_state"](state_failure),
            )
            state_failure.failure_hbase_state = "server=10.0.0.1"
            self.assertEqual("unknown", runner["_safe_failure_hbase_state"](state_failure))

            marker.write_text(
                "java-timeout\n"
                "j59-3-fixture:InitializeFixture#await.unbounded.tableIdentityActivation\n",
                encoding="ascii",
            )
            self.assertEqual(
                ("command-exit", None, None), runner["_fixture_failure_marker_info"](marker),
            )

            marker.write_text("java-timeout\n", encoding="ascii")
            self.assertEqual(
                ("java-timeout", None, None), runner["_fixture_failure_marker_info"](marker),
            )

    def test_fixture_failure_marker_rejects_unsafe_paths(self):
        runner = self._load_runner()
        with tempfile.TemporaryDirectory() as temporary:
            marker = Path(temporary) / "failure-class"
            marker.write_text(
                "java-no-such-field\nClass org.apache.hadoop.hbase.Permission field at "
                "/private/keytab",
                encoding="ascii",
            )
            fallback_class, fallback_detail, fallback_state = runner["_fixture_failure_marker_info"](marker)
            self.assertEqual("command-exit", fallback_class)
            self.assertIsNone(fallback_detail)
            self.assertIsNone(fallback_state)
            fallback_report = _failure_report(
                "f" * 40, "table-initialization-command-execution", fallback_class,
            )
            fallback_text = json.dumps(fallback_report)
            self.assertNotIn("credential", fallback_text)
            self.assertNotIn("/private/keytab", fallback_text)
            with self.assertRaisesRegex(verify.E2EError, "command-exit"):
                verify.validate_report(fallback_report, "f" * 40, _provenance())

    def test_hbase_failure_log_exposes_only_allowlisted_categories(self):
        runner = self._load_runner()
        classify = runner["_hbase_log_failure_category"]
        cases = (
            ("MasterNotRunningException", "hbase-master-unavailable"),
            ("NotServingRegionException", "hbase-regionserver-unavailable"),
            (
                "***** ABORTING region server server-name: private reason *****",
                "hbase-regionserver-aborted",
            ),
            ("RetriesExhaustedException", "hbase-rpc-timeout"),
            ("AccessDeniedException", "hbase-permission-denied"),
            ("TableExistsException", "hbase-table-state"),
            ("KeeperException", "zookeeper-unavailable"),
            ("OutOfMemoryError", "jvm-resource-exhausted"),
            ("IOException", "hbase-io"),
        )
        with tempfile.TemporaryDirectory() as temporary:
            log = Path(temporary) / "private-hbase.log"
            for exception_name, expected_category in cases:
                log.write_text(
                    f"ERROR private-table: org.example.{exception_name}: private-detail\n",
                    encoding="utf-8",
                )
                category = classify(log, 0)
                self.assertEqual(expected_category, category)
                self.assertNotIn("private-table", category)
                self.assertNotIn("private-detail", category)

    def test_hbase_abort_log_exposes_only_allowlisted_java_exception(self):
        runner = self._load_runner()
        classify = runner["_hbase_log_failure_category"]
        with tempfile.TemporaryDirectory() as temporary:
            log = Path(temporary) / "private-hbase.log"
            abort_log = (
                "ERROR ***** ABORTING region server server-name: private reason *****\n"
                "java.lang.IllegalStateException: private stack message\n"
            )
            log.write_text(abort_log, encoding="utf-8")
            category, exception_class, _ = (
                runner["_hbase_log_failure_diagnostics"](log, 0)
            )
            report = _failure_report(
                "f" * 40,
                "table-initialization-command-execution",
                "java-timeout",
                verify.TABLE_GROUP_CREATE_TIMEOUT_DETAIL,
                failure_cause_category=category,
                failure_hbase_state="no-live-regionservers-dead-entry",
                failure_java_exception=exception_class,
            )
            safe_report = json.dumps(report)
            self.assertEqual("hbase-regionserver-aborted", category)
            self.assertEqual("java.lang.IllegalStateException", exception_class)
            self.assertIn("java.lang.IllegalStateException", safe_report)
            self.assertNotIn("server-name", safe_report)
            self.assertNotIn("private reason", safe_report)
            self.assertNotIn("private stack message", safe_report)
            with self.assertRaisesRegex(
                    verify.E2EError,
                    r"\[cause=hbase-regionserver-aborted\] "
                    r"\[hbase-state=no-live-regionservers-dead-entry\] "
                    r"\[exception=java\.lang\.IllegalStateException\]"
            ):
                verify.validate_report(report, "f" * 40, _provenance())

    def test_hbase_log_rejects_unbounded_abort_diagnostics(self):
        runner = self._load_runner()
        with tempfile.TemporaryDirectory() as temporary:
            log = Path(temporary) / "private-hbase.log"
            log.write_text(
                "***** ABORTING region server server-name: private reason *****\n"
                "java.lang.NoClassDefFoundError: private=/secret/path\n",
                encoding="utf-8",
            )
            _, _, missing_class = runner["_hbase_log_failure_diagnostics"](log, 0)
            self.assertIsNone(missing_class)

    def test_hbase_abort_log_preserves_only_allowlisted_missing_class(self):
        runner = self._load_runner()
        with tempfile.TemporaryDirectory() as temporary:
            log = Path(temporary) / "private-hbase.log"
            abort_log = (
                "ERROR ***** ABORTING region server server-name: private reason *****\n"
                "java.lang.NoClassDefFoundError: "
                "org/apache/hadoop/hbase/client/MissingClientClass\n"
                "    at private.Stack.frame(Stack.java:123)\n"
            )
            log.write_text(abort_log, encoding="utf-8")
            category, exception_class, missing_class = (
                runner["_hbase_log_failure_diagnostics"](log, 0)
            )
            report = _failure_report(
                "f" * 40,
                "table-initialization-command-execution",
                "java-timeout",
                verify.TABLE_GROUP_CREATE_TIMEOUT_DETAIL,
                failure_cause_category=category,
                failure_hbase_state="no-live-regionservers-dead-entry",
                failure_java_exception=exception_class,
                failure_missing_java_class=missing_class,
            )
            safe_report = json.dumps(report)
            self.assertEqual("java.lang.NoClassDefFoundError", exception_class)
            self.assertEqual(
                "org.apache.hadoop.hbase.client.MissingClientClass", missing_class,
            )
            self.assertIn("MissingClientClass", safe_report)
            self.assertNotIn("server-name", safe_report)
            self.assertNotIn("private reason", safe_report)
            self.assertNotIn("private.Stack.frame", safe_report)
            with self.assertRaisesRegex(
                    verify.E2EError,
                    r"\[exception=java\.lang\.NoClassDefFoundError\] "
                    r"\[missing-class=org\.apache\.hadoop\.hbase\.client\.MissingClientClass\]"
            ):
                verify.validate_report(report, "f" * 40, _provenance())

    def test_hbase_log_window_and_unknown_categories(self):
        runner = self._load_runner()
        classify = runner["_hbase_log_failure_category"]
        with tempfile.TemporaryDirectory() as temporary:
            log = Path(temporary) / "private-hbase.log"
            log.write_text("ERROR MasterNotRunningException\n", encoding="utf-8")
            start_offset = log.stat().st_size
            log.write_text(
                log.read_text(encoding="utf-8") + "ERROR RetriesExhaustedException\n",
                encoding="utf-8",
            )
            self.assertEqual("hbase-rpc-timeout", classify(log, start_offset))

            log.write_text("ERROR private-detail\n", encoding="utf-8")
            self.assertEqual("unknown", classify(log, 0))
            self.assertEqual("unknown", classify(log, None))

    def test_hbase_failure_cause_category_rejects_unsafe_values(self):
        runner = self._load_runner()
        timeout_failure = runner["FixtureCommandExitError"](
            "private command failure",
            "java-timeout",
            failure_cause_category="hbase-rpc-timeout",
        )
        self.assertEqual("hbase-rpc-timeout", runner["_safe_failure_cause_category"](timeout_failure))
        timeout_failure.failure_cause_category = "secret=/private/keytab"
        self.assertEqual("unknown", runner["_safe_failure_cause_category"](timeout_failure))

    def test_table_initialization_attaches_only_safe_hbase_diagnostics(self):
        runner = self._load_runner()
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = self._table_initialization_fixture(runner, root)
            fixture.hbase_diagnostic_offset = 31
            values = self._table_initialization_values(root)
            runtime_globals = runner["SecureRuntimeFixture"]._initialize_real_tables.__globals__
            timeout = runner["FixtureCommandExitError"](
                "private exception message",
                "java-timeout",
                "j59-3-fixture:InitializeFixture#await.timeout.tableGroupCreateTable",
            )
            patch_readiness = mock.patch.dict(
                runtime_globals, {"_read_properties": mock.Mock(return_value=values)},
            )
            patch_classpath = mock.patch.object(
                fixture, "_artifact_classpath", return_value="artifact-classpath",
            )
            diagnostics = mock.Mock(return_value=(
                "hbase-rpc-timeout", "java.lang.NoClassDefFoundError",
                "org.apache.hadoop.hbase.client.MissingClientClass",
            ))
            patch_classifier = mock.patch.dict(
                runtime_globals, {"_hbase_log_failure_diagnostics": diagnostics},
            )
            with patch_readiness, patch_classpath, patch_classifier, \
                    mock.patch.object(fixture, "_run_private", side_effect=timeout):
                with self.assertRaises(runner["FixtureCommandExitError"]) as captured:
                    fixture._initialize_real_tables()

        self.assertEqual("hbase-rpc-timeout", captured.exception.failure_cause_category)
        self.assertEqual(
            "java.lang.NoClassDefFoundError", captured.exception.failure_java_exception,
        )
        self.assertEqual(
            "org.apache.hadoop.hbase.client.MissingClientClass",
            captured.exception.failure_missing_java_class,
        )
        diagnostics.assert_called_once_with(fixture.logs / "secure-hbase-fixture.log", 31)
        safe_report = _failure_report(
            "f" * 40,
            fixture.failure_stage,
            captured.exception.failure_class,
            captured.exception.failure_detail,
            runner["_safe_failure_cause_category"](captured.exception),
            failure_java_exception=runner["_safe_failure_java_exception"](captured.exception),
            failure_missing_java_class=runner["_safe_failure_missing_java_class"](
                captured.exception,
            ),
        )
        self.assertNotIn("private exception message", json.dumps(safe_report))

    def test_hbase_diagnostic_window_starts_when_fixture_becomes_ready(self):
        runner = self._load_runner()
        fixture_type = runner["SecureRuntimeFixture"]
        fixture = fixture_type.__new__(fixture_type)
        startup_log = b"ERROR private startup detail\n"
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture.logs = root / "private-logs"
            fixture.logs.mkdir()
            fixture.fixture_root = root / "fixture"
            fixture.fixture_root.mkdir()
            fixture.helper_classes = root / "classes"
            fixture.fixture_classpath = "fixture-classpath"
            ready = fixture.fixture_root / "ready.properties"
            ready.write_text("ready=true\n", encoding="ascii")
            launched_commands = []

            def start_fixture(command, **kwargs):
                launched_commands.append(command)
                kwargs["stdout"].write(startup_log)
                kwargs["stdout"].flush()
                return mock.Mock()

            try:
                with mock.patch.object(
                    fixture_type._start_hbase.__globals__["subprocess"],
                    "Popen",
                    side_effect=start_fixture,
                ):
                    fixture._start_hbase()
                classpath_index = launched_commands[0].index("-cp") + 1
                self.assertEqual(
                    os.pathsep.join((str(fixture.helper_classes), "fixture-classpath")),
                    launched_commands[0][classpath_index],
                )
                self.assertEqual(len(startup_log), fixture.hbase_diagnostic_offset)
            finally:
                fixture._close_fixture_log()

    def test_private_java_command_uses_only_a_valid_failure_marker(self):
        runner = self._load_runner()
        fixture_type = runner["SecureRuntimeFixture"]
        fixture = fixture_type.__new__(fixture_type)
        with tempfile.TemporaryDirectory() as temporary:
            marker = Path(temporary) / "failure-class"
            marker.write_text("java-authentication\n", encoding="ascii")
            run_patch = mock.patch.object(
                fixture_type._run_private.__globals__["build_process"], "run_captured",
                return_value=mock.Mock(returncode=1),
            )
            with run_patch:
                with self.assertRaises(runner["FixtureCommandExitError"]) as captured:
                    fixture._run_private(
                        ["java"], "secure HBase table initialization", timeout=1,
                        failure_marker=marker,
                    )

        self.assertEqual("java-authentication", captured.exception.failure_class)
        self.assertEqual("java-authentication", runner["_failure_class"](captured.exception))

    def test_table_initialization_passes_private_failure_marker_to_fixture(self):
        runner = self._load_runner()
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = self._table_initialization_fixture(runner, root)
            values = self._table_initialization_values(root)
            runtime_globals = runner["SecureRuntimeFixture"]._initialize_real_tables.__globals__
            patch_readiness = mock.patch.dict(
                runtime_globals, {"_read_properties": mock.Mock(return_value=values)},
            )
            patch_classpath = mock.patch.object(
                fixture, "_artifact_classpath", return_value="artifact-classpath",
            )
            run_patch = mock.patch.object(
                fixture, "_run_private", side_effect=runner["FixtureCommandStartError"]("private"),
            )
            with patch_readiness, patch_classpath, run_patch as run_private:
                with self.assertRaises(runner["FixtureCommandStartError"]):
                    fixture._initialize_real_tables()

        command, label = run_private.call_args.args[:2]
        marker = fixture.workspace / "table-initialization.failure-class"
        self.assertEqual("secure HBase table initialization", label)
        classpath_index = command.index("-cp") + 1
        self.assertEqual(
            os.pathsep.join((str(fixture.helper_classes), "artifact-classpath",
                             fixture.fixture_classpath)),
            command[classpath_index],
        )
        self.assertEqual(str(marker), command[-1])
        self.assertEqual(marker, run_private.call_args.kwargs["failure_marker"])

    def test_execute_restores_secret_ownership_when_a_fixture_step_fails(self):
        runner = self._load_runner()
        fixture = runner["SecureRuntimeFixture"].__new__(runner["SecureRuntimeFixture"])
        fixture.failure_stage = "fixture-initialization"
        fixture._prepare_paths = mock.Mock(side_effect=runner["FixtureError"]("private"))
        fixture._stop_all_services = mock.Mock()
        fixture._stop_hbase = mock.Mock()
        fixture._remove_image = mock.Mock()
        fixture._remove_host_secret_link = mock.Mock()
        fixture._restore_image_secret_ownership = mock.Mock()

        with self.assertRaises(runner["FixtureFailure"]) as captured:
            fixture.execute()

        self.assertIsInstance(captured.exception.error, runner["FixtureError"])
        self.assertEqual("fixture-paths", captured.exception.stage)
        fixture._stop_all_services.assert_called_once_with()
        fixture._stop_hbase.assert_called_once_with()
        fixture._remove_image.assert_called_once_with()
        fixture._remove_host_secret_link.assert_called_once_with()
        fixture._restore_image_secret_ownership.assert_called_once_with()
        self.assertEqual("fixture-paths", fixture.failure_stage)

    def test_package_stop_retains_ownership_until_the_group_settles(self):
        runner = self._load_runner()
        fixture_type = runner["SecureRuntimeFixture"]
        fixture = fixture_type.__new__(fixture_type)
        endpoint = "https://127.0.0.1:23791"
        service = runner["RunningService"](
            "package-23791", endpoint, mock.Mock(), mock.Mock(), 0,
        )
        fixture.services = {endpoint: service}
        fixture._stop_process = mock.Mock(
            side_effect=runner["FixtureError"]("group did not settle"),
        )

        with self.assertRaises(runner["FixtureError"]):
            fixture._stop_package(endpoint)

        self.assertIn(endpoint, fixture.services)
        fixture._stop_process.assert_called_once()

    def test_exited_hbase_leader_still_terminates_its_owned_group(self):
        runner = self._load_runner()
        fixture_type = runner["SecureRuntimeFixture"]
        fixture = fixture_type.__new__(fixture_type)
        fixture.fixture_process = mock.Mock(stdin=None)
        fixture.fixture_process.poll.return_value = 0
        fixture.fixture_log = mock.Mock()
        runtime_globals = fixture_type._stop_hbase.__globals__
        terminate = mock.Mock()
        original = runtime_globals["_terminate_fixture_process"]
        runtime_globals["_terminate_fixture_process"] = terminate
        try:
            with self.assertRaises(runner["FixtureError"]):
                fixture._stop_hbase()
        finally:
            runtime_globals["_terminate_fixture_process"] = original
        terminate.assert_called_once_with(fixture.fixture_process)

    def test_business_failure_and_cleanup_failure_preserve_the_business_exception(self):
        runner = self._load_runner()
        fixture = runner["SecureRuntimeFixture"].__new__(runner["SecureRuntimeFixture"])
        fixture._prepare_paths = mock.Mock(side_effect=runner["FixtureStageError"](
            "private package failure",
            "j59-3-fixture:package.readiness-exited",
        ))
        fixture._stop_all_services = mock.Mock(
            side_effect=runner["FixtureError"]("private cleanup"),
        )
        fixture._stop_hbase = mock.Mock()
        fixture._remove_image = mock.Mock()
        fixture._remove_host_secret_link = mock.Mock()
        fixture._restore_image_secret_ownership = mock.Mock()

        with self.assertRaises(runner["FixtureFailure"]) as captured:
            fixture.execute()

        self.assertEqual("fixture-paths", captured.exception.stage)
        self.assertIsInstance(captured.exception.error, runner["FixtureStageError"])
        self.assertEqual(
            "j59-3-fixture:package.readiness-exited",
            runner["_safe_failure_detail"](captured.exception.error),
        )
        self.assertEqual(
            "j59-3-fixture:cleanup.services",
            captured.exception.cleanup_detail,
        )
        report = _failure_report(
            "f" * 40, "package-runtime", "fixture",
            "j59-3-fixture:package.readiness-exited",
            cleanup_detail="j59-3-fixture:cleanup.services",
        )
        self.assertEqual(
            "j59-3-fixture:cleanup.services", report["cleanup_detail"],
        )
        unsafe = {**report, "cleanup_detail": "j59-3-fixture:cleanup.token=/private"}
        with self.assertRaisesRegex(verify.E2EError, "unapproved fields"):
            verify.validate_report(unsafe, "f" * 40, _provenance())
        fixture._stop_hbase.assert_called_once_with()
        fixture._remove_image.assert_called_once_with()
        fixture._remove_host_secret_link.assert_called_once_with()
        fixture._restore_image_secret_ownership.assert_called_once_with()

    def test_successful_execution_raises_cleanup_failure_after_all_releases(self):
        runner = self._load_runner()
        fixture = runner["SecureRuntimeFixture"].__new__(runner["SecureRuntimeFixture"])
        fixture.failure_stage = "fixture-initialization"
        fixture._prepare_paths = mock.Mock()
        fixture._resolve_fixture_dependencies = mock.Mock()
        fixture._compile_fixtures = mock.Mock()
        fixture._start_hbase = mock.Mock()
        fixture._prepare_configs_and_secrets = mock.Mock()
        fixture._initialize_real_tables = mock.Mock()
        fixture._initialize_auth_registry = mock.Mock()
        fixture._exercise_package_instances = mock.Mock()
        fixture._build_runtime_image = mock.Mock()
        fixture._exercise_image_instances = mock.Mock()
        fixture._stop_hbase = mock.Mock()
        fixture._build_report = mock.Mock(return_value={"status": "passed"})

        def fail_cleanup():
            if not hasattr(fixture, "_cleanup_calls"):
                fixture._cleanup_calls = 0
            fixture._cleanup_calls += 1
            if fixture._cleanup_calls == 1:
                return runner["FixtureCleanupError"]("services")
            raise AssertionError("cleanup was retried")

        fixture._cleanup_owned_resources = mock.Mock(side_effect=fail_cleanup)

        with self.assertRaises(runner["FixtureCleanupError"]) as captured:
            fixture.execute()

        self.assertEqual("j59-3-fixture:cleanup.services", captured.exception.failure_detail)
        self.assertEqual(1, fixture._cleanup_owned_resources.call_count)
        self.assertEqual("cleanup", fixture.failure_stage)

    def test_runner_report_keeps_business_failure_and_adds_cleanup_diagnostic(self):
        runner = self._load_runner()
        business = runner["FixtureStageError"](
            "private package failure",
            "j59-3-fixture:package.readiness-exited",
        )
        failure = runner["FixtureExecutionFailure"](
            "package-runtime", business, "j59-3-fixture:cleanup.services",
        )
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            report = directory / "failure.json"
            runtime_globals = runner["main"].__globals__
            with mock.patch.dict(runtime_globals, {
                "_load_runner_inputs": lambda _args: runner["RunnerInputs"](
                    directory, "f" * 40, directory / "runtime",
                ),
                "_execute_fixture": mock.Mock(side_effect=failure),
            }):
                self.assertEqual(2, runner["main"]([
                    "--workspace", str(directory), "--report", str(report),
                    "--candidate-sha", "f" * 40,
                ]))
            value = json.loads(report.read_text())
        self.assertEqual("package-runtime", value["failure_stage"])
        self.assertEqual(
            "j59-3-fixture:package.readiness-exited", value["failure_detail"],
        )
        self.assertEqual(
            "j59-3-fixture:cleanup.services", value["cleanup_detail"],
        )

    def test_secret_ownership_restore_makes_nested_directories_removable(self):
        runner = self._load_runner()
        fixture_type = runner["SecureRuntimeFixture"]
        with tempfile.TemporaryDirectory() as temporary:
            image_secrets = Path(temporary) / "image-secrets"
            tls_secrets = image_secrets / "tls"
            tls_secrets.mkdir(parents=True)
            private_key = tls_secrets / "server.key"
            private_key.write_text("temporary", encoding="ascii")
            image_secrets.chmod(0o755)
            tls_secrets.chmod(0o755)
            private_key.chmod(0o600)
            fixture = fixture_type.__new__(fixture_type)
            fixture.image_secrets = image_secrets
            fixture.image_secret_owner_changed = True

            with mock.patch.object(fixture, "_run_private") as run_private:
                fixture._restore_image_secret_ownership()

            run_private.assert_called_once_with(
                ["sudo", "chown", "-R", f"{os.getuid()}:{os.getgid()}", str(image_secrets)],
                "temporary image secret ownership cleanup", timeout=30,
            )
            self.assertEqual(0o700, stat.S_IMODE(image_secrets.stat().st_mode))
            self.assertEqual(0o700, stat.S_IMODE(tls_secrets.stat().st_mode))
            self.assertEqual(0o600, stat.S_IMODE(private_key.stat().st_mode))
            self.assertFalse(fixture.image_secret_owner_changed)

    def _assert_private_command_failure(
            self, runner, fixture, command_patch, expected_class, classify_javac):
        with command_patch:
            with self.assertRaises(runner["FixtureError"]) as captured:
                fixture._run_private(
                    ["javac", "diagnostic-argument-marker"], "fixture command", timeout=1,
                    classify_javac=classify_javac,
                )

        self.assertEqual(expected_class, runner["_failure_class"](captured.exception))
        report = _failure_report(
            "f" * 40, "secure-hbase-fixture-compile", expected_class,
        )
        report_text = json.dumps(report)
        self.assertNotIn("diagnostic-message-marker", report_text)
        self.assertNotIn("diagnostic-path-marker", report_text)
        self.assertNotIn("diagnostic-argument-marker", report_text)
        self.assertNotIn("diagnostic-type-marker", report_text)
        self.assertNotIn("compiler.err.doesnt.exist", report_text)
        self.assertNotIn("SecureMiniCluster.java", report_text)
        with self.assertRaisesRegex(
                verify.E2EError,
                f"failed at secure-hbase-fixture-compile \\({expected_class}\\)"):
            verify.validate_report(report, "f" * 40, _provenance())


class WorkflowContractTest(unittest.TestCase):
    def test_workflow_is_independent_read_only_and_does_not_fake_an_after_ci_gate(self):
        root = Path(__file__).resolve().parents[2]
        workflow = (root / ".github" / "workflows" / "j59-3-e2e.yml").read_text(encoding="utf-8")
        self.assertIn("actions: read", workflow)
        self.assertNotIn("actions: write", workflow)
        self.assertIn(
            "\npermissions:\n  contents: read\n  actions: read\n  checks: read\n"
            "  pull-requests: read\n",
            workflow,
        )
        self.assertNotIn("checks: write", workflow)
        self.assertNotIn("pull-requests: write", workflow)
        self.assertNotIn("after_ci", workflow)
        self.assertNotIn("cache: maven", workflow)
        self.assertNotIn("distribution: jdkfile", workflow.split("\n  m5-profile:")[0])
        self.assertIn("ETCD_HBASE_JDK21_HOME=%s", workflow)
        self.assertIn("JAVA_HOME=%s", workflow)
        self.assertIn("${GITHUB_PATH}", workflow)
        self.assertIn("actions/upload-artifact@ea165f8d65b6e75b540449e92b4886f43607fa02", workflow)
        self.assertIn("j59_3_e2e.py fetch", workflow)
        self.assertIn("j59_3_e2e.py resolve-source", workflow)
        self.assertIn("--source", workflow)
        self.assertIn("j59_3_e2e.py failure-report", workflow)
        self.assertIn("--workspace", workflow)
        verifier = (root / "scripts" / "verify" / "j59_3_e2e.py").read_text(encoding="utf-8")
        self.assertIn("/pulls/{number}", verifier)
        self.assertIn('"j59_build_head"', verifier)
        self.assertIn('"run_event"', verifier)
        self.assertIn("/check-runs", verifier)
        self.assertNotIn("48540973738", verifier)

def _runtime_package(root: Path) -> Path:
    runtime = root / "runtime"
    (runtime / "lib").mkdir(parents=True)
    (root / "runtime-image").mkdir()
    records = []
    for module in ("protocol", "spi", "core", "hbase", "grpc", "admin", "server"):
        contents = (module + " jar").encode()
        filename = module + "-0.1.0-SNAPSHOT.jar"
        (runtime / "lib" / filename).write_bytes(contents)
        records.append({"file": filename, "sha256": hashlib.sha256(contents).hexdigest()})
    source = _write_build_summary(root)
    (runtime / "runtime-dependencies.json").write_text(json.dumps({
        "source_checkout": source["checkout"],
        "source_tree": source["source_tree"],
        "project_modules": ["admin", "core", "grpc", "hbase", "protocol", "server", "spi"],
        "classpath_order": records,
    }))
    for filename in verify.REQUIRED_RUNTIME_FILES:
        path = runtime / filename
        if filename == "classpath.txt":
            path.write_text(":".join("lib/" + item["file"] for item in records))
        elif filename == "runtime-dependencies.json":
            continue
        else:
            path.write_text("runtime")
    (root / "runtime-image" / "summary.json").write_text(json.dumps({
        "status": "passed", "image_test_passed": True,
        "image_id": "sha256:" + "a" * 64,
    }))
    return root


def _write_build_summary(root: Path, *, checkout: str = TEST_J591_HEAD,
                          checkout_kind: str = "pr-head") -> dict[str, object]:
    source_tree = TEST_SOURCE_TREE
    base = TEST_BASE_SHA
    parents = [base, TEST_J591_HEAD] if checkout_kind == "pr-merge" else [base]
    summary = {
        "phase": "J09-reproducible",
        "checkout": checkout,
        "head": checkout,
        "source_tree": source_tree,
        "pr_head": TEST_J591_HEAD,
        "base": base,
        "checkout_kind": checkout_kind,
        "parents": parents,
        "tracked_dirty": False,
        "identical_jars": True,
    }
    directory = root / "reproducible"
    directory.mkdir(exist_ok=True)
    (directory / "summary.json").write_text(json.dumps(summary), encoding="utf-8")
    return summary


def _complete_evidence() -> dict[str, object]:
    runs = []
    for target in ("package", "image"):
        for endpoint in _endpoints():
            scenarios = [{"name": name, "status": "passed"} for name in verify.REQUIRED_SCENARIOS]
            runs.append({
                "target": target, "endpoint": endpoint, "phase": "initial",
                "scenarios": scenarios,
            })
        scenarios = [{"name": name, "status": "passed"} for name in verify.REQUIRED_SCENARIOS]
        runs.append({
            "target": target, "endpoint": _endpoints()[0], "phase": "rebuild",
            "scenarios": scenarios,
        })
    return {
        "client_version": verify.ETCD_CLIENT_VERSION,
        "image_digest": "sha256:" + "d" * 64,
        "runs": runs,
        "rebuild_evidence": {
            "package_endpoint": _endpoints()[0],
            "image_endpoint": _endpoints()[0],
        },
    }


def _candidate_report() -> dict[str, object]:
    return {
        **_complete_evidence(),
        **_test_artifact().report_identity(TEST_CANDIDATE_SHA, TEST_CANDIDATE_TREE),
        "status": "passed",
        "endpoints": list(_endpoints()),
        "runtime_package": _provenance()["runtime_package"],
        "lifecycle": [{"name": name, "status": "passed"}
                      for name in verify.REQUIRED_LIFECYCLE_SCENARIOS],
    }


def _endpoints() -> tuple[str, str]:
    return "https://127.0.0.1:23791", "https://127.0.0.1:23792"


def _provenance() -> dict[str, object]:
    return {
        **_test_artifact().report_identity(TEST_CANDIDATE_SHA, TEST_CANDIDATE_TREE),
        "workflow_run_base_sha": TEST_BASE_SHA,
        "runtime_root": "artifact/public-build",
        "runtime_package": {
            "package_files": {"runtime/etcd-hbase": "a" * 64},
            "jars": {"server-0.1.0.jar": "b" * 64},
            "j591_image_id": "sha256:" + "a" * 64,
            "source_checkout": TEST_J591_HEAD,
            "source_tree": TEST_SOURCE_TREE,
            "build_base_sha": TEST_BASE_SHA,
        },
        "status": "provenance-verified",
    }


def _trusted_source() -> verify.TrustedSource:
    return verify.TrustedSource(
        TEST_REPOSITORY,
        verify.PullRequestSource(
            verify.J591_PR, TEST_J591_HEAD, "codex/j59.1", "Huginn-ghost/etcd-hbase",
            TEST_BASE_SHA,
        ),
        verify.PullRequestSource(
            verify.J592_PR, TEST_J592_HEAD, "codex/j59.2", TEST_REPOSITORY, TEST_BASE_SHA,
        ),
    )


def _expected_source() -> verify.ExpectedSource:
    return verify.ExpectedSource(
        repository=TEST_REPOSITORY,
        j591=_trusted_source().j591,
        j591_tree=TEST_SOURCE_TREE,
        j592=_trusted_source().j592,
        j592_tree=TEST_SOURCE_TREE,
        j59_build_head=TEST_J59_PREFIX,
        j59_build_tree=TEST_SOURCE_TREE,
        candidate_head=TEST_CANDIDATE_SHA,
        workflow_path=verify.J591_WORKFLOW_PATH,
        check_name=verify.J591_CHECK_NAME,
        run_id=70001,
        run_attempt=3,
        run_event="pull_request",
        check_run_id=80001,
        job_id=90001,
        artifact_id=12,
        artifact_name="j59-1-public-build-70001-3",
        artifact_digest=TEST_ARCHIVE_DIGEST,
    )


def _test_artifact() -> verify.VerifiedArtifact:
    return verify.VerifiedArtifact(
        _trusted_source(), 70001, 3, "pull_request", TEST_J591_HEAD,
        TEST_SOURCE_TREE, TEST_BASE_SHA, 12,
        "j59-1-public-build-70001-3", TEST_ARCHIVE_DIGEST,
        "https://api.github.com/repos/Reidddddd/etcd-hbase/actions/artifacts/12/zip",
    )


def _failure_report(*args, **kwargs):
    kwargs["verified_identity"] = _provenance()
    return verify.failure_report(*args, **kwargs)


if __name__ == "__main__":
    unittest.main()
