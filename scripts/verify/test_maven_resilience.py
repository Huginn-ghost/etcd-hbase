#!/usr/bin/env python3
"""Exercise Maven Resolver and Wrapper resilience to transient and permanent HTTP failures."""
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import importlib.util
import io
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
import unittest
import zipfile
from contextlib import redirect_stderr, redirect_stdout
from types import SimpleNamespace
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlsplit
from urllib.request import Request
from unittest.mock import patch

sys.dont_write_bytecode = True
ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location("public_build_policy", ROOT / "scripts/verify/public-build-policy.py")
POLICY = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(POLICY)
PREP_SPEC = importlib.util.spec_from_file_location(
    "maven_preparation", ROOT / "scripts/dev/prepare-maven-dependencies.py")
PREPARATION = importlib.util.module_from_spec(PREP_SPEC)
PREP_SPEC.loader.exec_module(PREPARATION)
BUNDLE_SPEC = importlib.util.spec_from_file_location(
    "maven_dependencies_bundle", ROOT / "scripts/dev/maven-dependencies-bundle.py")
BUNDLE = importlib.util.module_from_spec(BUNDLE_SPEC)
BUNDLE_SPEC.loader.exec_module(BUNDLE)
REPRO_SPEC = importlib.util.spec_from_file_location(
    "maven_reproducible_build", ROOT / "scripts/verify/maven-reproducible-build.py")
REPRO = importlib.util.module_from_spec(REPRO_SPEC)
REPRO_SPEC.loader.exec_module(REPRO)
SEED_SPEC = importlib.util.spec_from_file_location(
    "j09_maven_seed", ROOT / "scripts/dev/seed-j09-maven-cache.py")
SEED = importlib.util.module_from_spec(SEED_SPEC)
SEED_SPEC.loader.exec_module(SEED)

PARENT = b"""<project xmlns="http://maven.apache.org/POM/4.0.0">
  <modelVersion>4.0.0</modelVersion><groupId>resilience.fixture</groupId>
  <artifactId>parent</artifactId><version>1</version><packaging>pom</packaging>
</project>"""


def workflow_step(content, step_id, indent):
    marker = " " * (indent + 2) + f"id: {step_id}\n"
    return content.split(marker, 1)[1].split("\n" + " " * indent + "- name:", 1)[0]


class MavenBundleIntegrityTest(unittest.TestCase):
    def create_bundle_inputs(self, root):
        repository = root / "repository"
        wrapper_directory = root / "wrapper-dists"
        files = {
            "org/example/dependency/1/dependency-1.pom": b"<project/>\n",
            "org/example/dependency/1/dependency-1.jar": b"public jar bytes",
            "org/example/dependency/1/maven-metadata-central.xml": b"ignored metadata",
            "org/example/dependency/1/dependency-1.pom.lastUpdated": b"ignored failure state",
            "org/example/dependency/1-SNAPSHOT/dependency-1-SNAPSHOT.jar": b"ignored snapshot",
            "io/etcdhbase/core/1/core-1.jar": b"ignored reactor artifact",
        }
        for relative_path, content in files.items():
            target = repository / relative_path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(content)
        archive_name = "apache-maven-fixture-bin.zip"
        archive = wrapper_directory / Path(archive_name).stem / "4200fbc6" / archive_name
        archive.parent.mkdir(parents=True)
        archive.write_bytes(b"fixture wrapper distribution")
        patcher = patch.object(BUNDLE, "wrapper_pin", return_value=(archive_name, BUNDLE.sha256_file(archive)))
        patcher.start()
        self.addCleanup(patcher.stop)
        return repository, wrapper_directory

    @staticmethod
    def producer():
        return {
            "repository": BUNDLE.TRUSTED_REPOSITORY,
            "ref": "refs/heads/main",
            "run_id": "4242",
            "workflow": "CI · 主干 Maven 依赖缓存预热",
            "event": "schedule",
            "head_sha": "a" * 40,
            "runner_os": "Linux",
            "runner_arch": "X64",
        }

    def test_bundle_round_trip_keeps_public_files_and_pinned_wrapper_zip(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            repository, wrapper = self.create_bundle_inputs(root)
            output = root / "maven-bundle.tar.gz"
            fingerprint = "a" * 64
            BUNDLE.pack_bundle(repository, wrapper, fingerprint, output, self.producer())
            restored_repository = root / "restored-repository"
            restored_wrapper = root / "restored-wrapper"
            BUNDLE.verify_bundle(output, restored_repository, restored_wrapper,
                                 fingerprint, "Linux", "X64")

            self.assertEqual(
                b"public jar bytes",
                (restored_repository / "org/example/dependency/1/dependency-1.jar").read_bytes(),
            )
            self.assertFalse((restored_repository / "io/etcdhbase").exists())
            self.assertFalse((restored_repository / "org/example/dependency/1-SNAPSHOT").exists())
            self.assertFalse((restored_repository / "org/example/dependency/1/dependency-1.pom.lastUpdated").exists())
            archives = list(restored_wrapper.rglob("*.zip"))
            self.assertEqual(1, len(archives))
            self.assertEqual(b"fixture wrapper distribution", archives[0].read_bytes())
            archives[0].write_bytes(b"wrong distribution")
            self.assertFalse(BUNDLE.wrapper_distribution_ready(restored_wrapper))

    def test_bundle_rejects_wrong_fingerprint_and_unsafe_archive_path(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            repository, wrapper = self.create_bundle_inputs(root)
            bundle = root / "maven-bundle.tar.gz"
            BUNDLE.pack_bundle(repository, wrapper, "b" * 64, bundle, self.producer())
            with self.assertRaisesRegex(BUNDLE.BundleError, "dependency identity"):
                BUNDLE.verify_bundle(bundle, root / "target", root / "target-wrapper",
                                     "c" * 64, "Linux", "X64")

        unsafe_manifest = {
            "schemaVersion": 1,
            "fingerprint": "d" * 64,
            "repository": BUNDLE.TRUSTED_REPOSITORY,
            "jdkMajor": 21,
            "runnerOs": "Linux",
            "runnerArch": "X64",
            "wrapperPropertiesSha256": BUNDLE.sha256_file(ROOT / ".mvn/wrapper/maven-wrapper.properties"),
            "producer": {},
            "files": [{
                "root": "repository", "path": "../escape.jar", "size": 1,
                "mode": 0o644, "sha256": "e" * 64,
            }],
        }
        with self.assertRaisesRegex(BUNDLE.BundleError, "unsafe"):
            BUNDLE.validate_manifest(unsafe_manifest, "d" * 64,
                                     {"runner_os": "Linux", "runner_arch": "X64"})

    def test_bundle_publication_rejects_a_fork_producer(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            repository, wrapper = self.create_bundle_inputs(root)
            producer = self.producer() | {"repository": "someone/etcd-hbase"}
            with self.assertRaisesRegex(BUNDLE.BundleError, "Only the upstream main"):
                BUNDLE.pack_bundle(repository, wrapper, "f" * 64, root / "bundle.tar.gz", producer)

    def test_candidate_prefetch_rejects_invalid_fingerprint_before_maven_download(self):
        result = subprocess.run(
            [sys.executable, "-B", str(ROOT / "scripts/dev/maven-dependencies-bundle.py"),
             "prefetch-candidate", "--fingerprint", "invalid", "--coordinates", "org.example:dependency:1"],
            cwd=ROOT, capture_output=True, text=True, check=False,
        )
        self.assertNotEqual(0, result.returncode)
        self.assertIn("full lowercase SHA-256", result.stderr)

    def test_candidate_workflow_passes_java_home_to_the_real_launcher(self):
        workflow = (ROOT / POLICY.MAVEN_PREPARATION).read_text()
        step = workflow_step(workflow, "bundle", indent=6)
        run = textwrap.dedent(step.split("        run: |\n", 1)[1])
        prefetch = run.split('bundle_directory=', 1)[0]
        coordinate = "org.example:dependency:1"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for relative_path in (
                "scripts/dev/maven-dependencies-bundle.py",
                "scripts/dev/mvn21.sh",
                "scripts/dev/maven-repository.sh",
            ):
                copied = root / relative_path
                copied.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(ROOT / relative_path, copied)
            (root / "scripts/verify").mkdir()
            for relative_path in (
                "scripts/verify/maven-lock.py",
                "scripts/dev/configure-toolchain.py",
                "scripts/verify/test_maven_lock.py",
                "scripts/verify/test_mvn21_args.sh",
            ):
                stub = root / relative_path
                stub.write_text("#!/bin/sh\n")
                stub.chmod(0o755)
            wrapper = root / "mvnw"
            wrapper.write_text('#!/bin/sh\nprintf "%s\\n" "$JAVA_HOME" "$@" > "$LAUNCH_LOG"\n')
            wrapper.chmod(0o755)
            java_home = (root / "jdk21").resolve()
            java_home.mkdir()
            log = root / "launcher.log"
            env = dict(os.environ, JAVA_HOME=str(java_home), LAUNCH_LOG=str(log),
                       CANDIDATE_COORDINATES=coordinate, CANDIDATE_FINGERPRINT="a" * 64,
                       CURRENT_FINGERPRINT="b" * 64)
            env.pop("ETCD_HBASE_JDK21_HOME", None)
            if "          ETCD_HBASE_JDK21_HOME: ${{ env.JAVA_HOME }}\n" in step:
                env["ETCD_HBASE_JDK21_HOME"] = env["JAVA_HOME"]
            result = subprocess.run(["bash", "-e", "-c", prefetch], cwd=root, env=env,
                                    capture_output=True, text=True, check=False)
            self.assertEqual(0, result.returncode, result.stderr)
            launcher_output = log.read_text().splitlines()
            self.assertEqual(str(java_home), launcher_output[0])
            self.assertIn(f"-Dartifact={coordinate}", launcher_output)

    def test_verified_action_recovers_a_trusted_artifact_on_cache_miss(self):
        action = (ROOT / ".github/actions/restore-maven-cache/action.yml").read_text()
        step = workflow_step(action, "ready", indent=4)
        run = textwrap.dedent(step.split("      run: |\n", 1)[1])
        fingerprint = "a" * 64
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            repository, wrapper = self.create_bundle_inputs(root)
            producer = self.producer()
            bundle = root / "maven-bundle.tar.gz"
            BUNDLE.pack_bundle(repository, wrapper, fingerprint, bundle, producer)
            artifact = root / "artifact.zip"
            with zipfile.ZipFile(artifact, "w") as archive:
                archive.write(bundle, bundle.name)
            dev = root / "scripts/dev"
            dev.mkdir(parents=True)
            cli = dev / "maven-dependencies-bundle.py"
            cli.write_text(textwrap.dedent(f"""\
                import importlib.util
                import json
                import os
                from pathlib import Path
                from unittest.mock import patch

                spec = importlib.util.spec_from_file_location("bundle", {BUNDLE_SPEC.origin!r})
                bundle = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(bundle)
                client = bundle.ArtifactClient(bundle.TRUSTED_REPOSITORY, "fixture", "https://api.github.com")
                producer = {producer!r}
                run = dict(id=int(producer["run_id"]), name=producer["workflow"], event=producer["event"],
                           head_sha=producer["head_sha"], workflow_id=42, status="completed",
                           conclusion="success", head_branch="main",
                           head_repository={{"full_name": bundle.TRUSTED_REPOSITORY}})
                archive = Path({str(artifact)!r})
                digest = "sha256:" + bundle.sha256_file(archive)
                name = bundle.artifact_name("Linux", "X64", os.environ["MAVEN_FINGERPRINT"])
                artifact_info = dict(
                    id=1, name=name, digest=digest, expired=False,
                    workflow_run=dict(id=run["id"], head_branch="main", repository_id=1, head_repository_id=1),
                )

                def request(url, _accept, destination=None):
                    if url.endswith("/actions/workflows/maven-cache-warm.yml"):
                        return json.dumps({{"id": 42}}).encode(), {{}}
                    if f"/actions/artifacts?name={{name}}&" in url:
                        return json.dumps({{"artifacts": [artifact_info]}}).encode(), {{}}
                    if url.endswith(f"/actions/runs/{{run['id']}}"):
                        return json.dumps(run).encode(), {{}}
                    if url.endswith("/actions/artifacts/1/zip"):
                        destination.write_bytes(archive.read_bytes())
                        return None, {{}}
                    raise AssertionError(url)

                with patch.object(bundle, "ArtifactClient", return_value=client), \\
                     patch.object(client, "_open", side_effect=request), \\
                     patch.object(bundle, "wrapper_pin", return_value={BUNDLE.wrapper_pin()!r}), \\
                     patch.object(bundle, "repository_ready", side_effect=AssertionError("non-exact cache")), \\
                     patch.object(bundle, "prepare_online", side_effect=AssertionError("online preparation")), \\
                     patch.object(bundle.LOCK, "verify_artifacts"):
                    bundle.main()
                """))
            offline_check = dev / "ensure-maven-dependencies.sh"
            offline_check.write_text(textwrap.dedent("""\
                #!/bin/sh
                set -e
                test "$1" = --check-only
                test -f "$HOME/.m2/repository/org/example/dependency/1/dependency-1.jar"
                test -n "$(find "$HOME/.m2/wrapper/dists" -name '*.zip' -print)"
                touch "$HOME/offline-check-ran"
                """))
            offline_check.chmod(0o755)
            env = dict(os.environ, HOME=str(root), GITHUB_OUTPUT=str(root / "outputs"),
                       CACHE_MODE="verified", CACHE_HIT="false", MATCHED_KEY="", EXPECTED_KEY="producer",
                       MAVEN_FINGERPRINT=fingerprint, UPSTREAM_BASE="", GH_TOKEN="fixture",
                       RUNNER_OS="Linux", RUNNER_ARCH="X64")
            env.pop("ETCD_HBASE_MAVEN_REPOSITORY", None)
            result = subprocess.run(["bash", "-e", "-c", run], cwd=root, env=env,
                                    capture_output=True, text=True, check=False)
            self.assertEqual(0, result.returncode, result.stderr)
            self.assertEqual("source=artifact\n", (root / "outputs").read_text())
            self.assertTrue((root / "offline-check-ran").exists())


class MavenArtifactTrustTest(unittest.TestCase):
    def test_only_a_confirmed_pre_rollout_base_allows_online_preparation(self):
        client = BUNDLE.ArtifactClient(BUNDLE.TRUSTED_REPOSITORY, "test-token", "https://api.github.com")
        base = "a" * 40
        with patch.dict(os.environ, {"GITHUB_REPOSITORY": BUNDLE.TRUSTED_REPOSITORY,
                                     "GITHUB_REF": "refs/pull/158/merge", "GH_TOKEN": "test-token"}), \
             patch.object(BUNDLE, "wrapper_distribution_ready", return_value=False), \
             patch.object(BUNDLE, "ArtifactClient", return_value=client), \
             patch.object(BUNDLE, "prepare_online") as online:
            def missing_marker(path):
                if "/git/commits/" in path:
                    return {"sha": base}
                try:
                    raise BUNDLE.HTTPError(path, 404, "Not Found", {}, None)
                except BUNDLE.HTTPError as error:
                    raise BUNDLE.BundleError("GitHub artifact API returned HTTP 404") from error

            with patch.object(client, "json", side_effect=missing_marker) as api:
                BUNDLE.restore_bundle("repo", "wrapper", "b" * 64, "Linux", "X64",
                                      purpose="prepare", base=base)
            online.assert_called_once_with("repo")
            self.assertIn(f"/git/commits/{base}", api.call_args.args[0])

            online.reset_mock()
            marker = {"type": "file", "path": "scripts/dev/maven-dependencies-bundle.py"}
            with patch.object(client, "json", return_value=marker), \
                 patch.object(client, "trusted_artifact", side_effect=BUNDLE.BundleError("bundle expired")):
                with self.assertRaisesRegex(BUNDLE.BundleError, "bundle expired"):
                    BUNDLE.restore_bundle("repo", "wrapper", "b" * 64, "Linux", "X64",
                                          purpose="prepare", base=base)
            online.assert_not_called()

    class FakeClient(BUNDLE.ArtifactClient):
        def __init__(self):
            super().__init__(BUNDLE.TRUSTED_REPOSITORY, "test-token", "https://api.github.com")
            self.runs = {
                10: {"workflow_id": 99, "status": "completed", "conclusion": "success",
                     "head_branch": "main", "event": "push",
                     "head_repository": {"full_name": BUNDLE.TRUSTED_REPOSITORY}},
                11: {"workflow_id": 42, "status": "completed", "conclusion": "success",
                     "head_branch": "main", "event": "push",
                     "head_repository": {"full_name": BUNDLE.TRUSTED_REPOSITORY}},
                12: {"workflow_id": 42, "status": "completed", "conclusion": "success",
                     "head_branch": "main", "event": "pull_request",
                     "head_repository": {"full_name": BUNDLE.TRUSTED_REPOSITORY}},
            }

            self.pages = [[
                self.artifact(4, 11, head_repository_id=2),
                self.artifact(5, 11, expired=True),
                self.artifact(6, 10),
                self.artifact(7, 11),
                self.artifact(8, 12),
            ]]
            self.pages_requested = []
            self.runs_requested = []

        @staticmethod
        def artifact(artifact_id, run_id, *, expired=False, head_repository_id=1):
            return {
                "id": artifact_id, "name": "bundle", "expired": expired,
                "created_at": f"2026-01-{31 - artifact_id:02d}",
                "workflow_run": {"id": run_id, "head_branch": "main", "repository_id": 1,
                                 "head_repository_id": head_repository_id},
            }

        def _open(self, url, _accept, output=None):
            request = urlsplit(url)
            headers = {}
            if request.path.endswith("/actions/workflows/maven-cache-warm.yml"):
                payload = {"id": 42}
            elif request.path.endswith("/actions/artifacts"):
                page = int(parse_qs(request.query).get("page", ["1"])[0])
                self.pages_requested.append(page)
                payload = {"artifacts": self.pages[page - 1]}
                if page < len(self.pages):
                    headers["Link"] = f'<https://api.github.com/actions/artifacts?page={page + 1}>; rel="next"'
            else:
                run_id = int(request.path.rsplit("/", 1)[1])
                self.runs_requested.append(run_id)
                payload = self.runs[run_id]
            return json.dumps(payload).encode(), headers

    def test_only_successful_main_runs_from_the_locked_workflow_are_trusted(self):
        client = self.FakeClient()
        client.pages[0][-1]["created_at"] = "2026-01-28T12:30:00Z"
        artifact, run, workflow_id = client.trusted_artifact("bundle")
        self.assertEqual(7, artifact["id"])
        self.assertEqual("main", run["head_branch"])
        self.assertEqual(42, workflow_id)
        self.assertEqual([12, 10, 11], client.runs_requested)

    def test_finds_a_successful_run_after_five_unusable_candidates(self):
        for next_page in (False, True):
            with self.subTest(next_page=next_page):
                client = self.FakeClient()
                for run_id, status, conclusion in (
                    (13, "in_progress", None), (14, "completed", "failure"),
                    (15, "completed", "cancelled"), (16, "queued", None),
                    (17, "completed", "failure"),
                ):
                    client.runs[run_id] = dict(client.runs[11], status=status, conclusion=conclusion)
                unusable = [client.artifact(run_id - 12, run_id) for run_id in range(13, 18)]
                trusted = client.artifact(7, 11)
                client.pages = [unusable, [trusted]] if next_page else [unusable + [trusted]]
                artifact, _run, _workflow_id = client.trusted_artifact("bundle")
                self.assertEqual(7, artifact["id"])
                self.assertEqual([13, 14, 15, 16, 17, 11], client.runs_requested)
                self.assertEqual([1, 2] if next_page else [1], client.pages_requested)

    def test_missing_or_untrusted_bundle_fails_closed(self):
        client = self.FakeClient()
        with self.assertRaisesRegex(BUNDLE.BundleError, "No unexpired Maven bundle"):
            client.trusted_artifact("missing-fingerprint")

    def test_search_limits_report_an_incomplete_search(self):
        client = self.FakeClient()
        client.pages = [[], [client.artifact(7, 11)]]
        with patch.object(BUNDLE, "MAX_ARTIFACT_SEARCH_PAGES", 1), \
             self.assertRaisesRegex(BUNDLE.BundleError, "search incomplete: artifact page limit"):
            client.trusted_artifact("bundle")
        self.assertEqual([1], client.pages_requested)

        client = self.FakeClient()
        client.pages = [[client.artifact(6, 10)], [client.artifact(7, 11)]]
        with patch.object(BUNDLE, "MAX_ARTIFACT_RUN_CHECKS", 1), \
             self.assertRaisesRegex(BUNDLE.BundleError, "search incomplete: producer run check limit"):
            client.trusted_artifact("bundle")
        self.assertEqual([1, 2], client.pages_requested)
        self.assertEqual([10], client.runs_requested)

    def test_artifact_download_digest_is_checked_before_unzipping(self):
        with tempfile.TemporaryDirectory() as directory:
            artifact_path = Path(directory) / "bundle.zip"
            archive_bytes = io.BytesIO()
            with zipfile.ZipFile(archive_bytes, "w") as archive:
                archive.writestr("maven-bundle.tar.gz", b"bundle bytes")
            content = archive_bytes.getvalue()
            client = self.FakeClient()

            def write_archive(_url, _accept, output):
                output.write_bytes(content)
                return None, {}

            with patch.object(client, "_open", side_effect=write_archive):
                client.download_artifact(
                    {"id": 44, "digest": "sha256:" + hashlib.sha256(content).hexdigest()},
                    artifact_path,
                )
            self.assertEqual(content, artifact_path.read_bytes())
            with patch.object(client, "_open", side_effect=write_archive):
                with self.assertRaisesRegex(BUNDLE.BundleError, "digest"):
                    client.download_artifact({"id": 44, "digest": "sha256:" + "0" * 64}, artifact_path)

    def test_artifact_api_retries_transient_failures_to_the_fixed_bound(self):
        class FakeResponse(io.BytesIO):
            def __init__(self, content):
                super().__init__(content)
                self.headers = {"Content-Length": str(len(content))}

        class FakeOpener:
            def __init__(self, outcomes):
                self.outcomes = iter(outcomes)
                self.calls = 0

            def open(self, _request, timeout):
                self.calls += 1
                self.last_timeout = timeout
                outcome = next(self.outcomes)
                if isinstance(outcome, BaseException):
                    raise outcome
                return outcome

        def rate_limited():
            return HTTPError("https://api.github.com", 429, "limited", {}, io.BytesIO())

        delays = []
        recovered = BUNDLE.ArtifactClient(BUNDLE.TRUSTED_REPOSITORY, "test-token", "https://api.github.com")
        recovered._sleep = delays.append
        recovered._opener = FakeOpener([rate_limited(), rate_limited(), FakeResponse(b"ok")])
        content, _headers = recovered._open("https://api.github.com/test", "application/json")
        self.assertEqual(b"ok", content)
        self.assertEqual([1, 2], delays)
        self.assertEqual(3, recovered._opener.calls)
        self.assertEqual(30, recovered._opener.last_timeout)

        delays.clear()
        blocked = BUNDLE.ArtifactClient(BUNDLE.TRUSTED_REPOSITORY, "test-token", "https://api.github.com")
        blocked._sleep = delays.append
        blocked._opener = FakeOpener([rate_limited(), rate_limited(), rate_limited()])
        with self.assertRaisesRegex(BUNDLE.BundleError, "HTTP 429"):
            blocked._open("https://api.github.com/test", "application/json")
        self.assertEqual([1, 2], delays)
        self.assertEqual(3, blocked._opener.calls)

    def test_artifact_api_drops_authorization_on_untrusted_redirects(self):
        handler = BUNDLE.SafeRedirectHandler()
        request = Request("https://api.github.com/repos/example", headers={
            "Authorization": "Bearer test-token",
        })
        same_host = handler.redirect_request(
            request, None, 302, "Found", {}, "https://api.github.com/repos/example/next"
        )
        cross_host = handler.redirect_request(
            request, None, 302, "Found", {}, "https://objects.githubusercontent.com/archive"
        )
        downgrade = handler.redirect_request(
            request, None, 302, "Found", {}, "http://api.github.com/repos/example/next"
        )
        self.assertEqual("Bearer test-token", same_host.get_header("Authorization"))
        self.assertIsNone(cross_host.get_header("Authorization"))
        self.assertIsNone(downgrade.get_header("Authorization"))


class MavenCachePolicyTest(unittest.TestCase):
    def run_snapshot_key_step(self, scope, fingerprint, architecture, run_id, run_attempt):
        workflow = (ROOT / POLICY.MAVEN_PREPARATION).read_text()
        section = workflow.partition("      - name: 生成不可变 Maven 快照 key\n")[2]
        step = section.partition("      - name: 恢复 Maven Wrapper 发行包缓存\n")[0]
        script = textwrap.dedent(step.partition("        run: |\n")[2])
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "github-output"
            environment = dict(
                os.environ,
                CACHE_SCOPE=scope,
                CACHE_FINGERPRINT=fingerprint,
                RUNNER_OS="Linux",
                RUNNER_ARCH=architecture,
                GITHUB_RUN_ID=str(run_id),
                GITHUB_RUN_ATTEMPT=str(run_attempt),
                GITHUB_OUTPUT=str(output),
            )
            subprocess.run(["bash", "-euo", "pipefail", "-c", script],
                           env=environment, check=True, capture_output=True, text=True)
            return dict(line.split("=", 1) for line in output.read_text().splitlines())

    def test_snapshot_key_step_reuses_exact_keys_and_isolates_repairs(self):
        first = self.run_snapshot_key_step("main", "abc123", "X64", 101, 1)
        repeated = self.run_snapshot_key_step("main", "abc123", "X64", 102, 2)
        changed_fingerprint = self.run_snapshot_key_step("main", "def456", "X64", 101, 1)
        changed_architecture = self.run_snapshot_key_step("main", "abc123", "ARM64", 101, 1)
        changed_scope = self.run_snapshot_key_step("pr-42", "abc123", "X64", 101, 1)

        self.assertEqual("abc123", first["fingerprint"])
        self.assertEqual("maven-v1-Linux-X64-main-abc123", first["key"])
        self.assertEqual(first["key"], repeated["key"])
        self.assertNotEqual(first["key"], changed_fingerprint["key"])
        self.assertNotEqual(first["key"], changed_architecture["key"])
        self.assertNotEqual(first["key"], changed_scope["key"])
        self.assertEqual("maven-v1-Linux-X64-main-abc123-repair-101-1", first["repair_key"])
        self.assertEqual("maven-v1-Linux-X64-main-abc123-repair-102-2", repeated["repair_key"])
        self.assertNotEqual(first["repair_key"], repeated["repair_key"])

    def test_producer_fallback_prefers_same_fingerprint_before_a_newer_compatible_cache(self):
        content = (ROOT / POLICY.MAVEN_PREPARATION).read_text()
        prefix = ("maven-v1-${{ runner.os }}-${{ runner.arch }}-main-"
                  "${{ steps.snapshot-key.outputs.fingerprint }}")
        self.assertIn(prefix + "\n", content)
        self.assertNotIn(prefix + "-\n", content)

        same_fingerprint = "maven-v1-Linux-X64-main-abc123"
        compatible = "maven-v1-Linux-X64-main-"
        normal_same = (10, same_fingerprint)
        newer_different = (30, "maven-v1-Linux-X64-main-def456")
        self.assertEqual(
            normal_same[1],
            self.select_newest_prefix(
                (same_fingerprint, compatible), (normal_same, newer_different)
            )[1],
        )
        repaired_same = (20, same_fingerprint + "-repair-101-1")
        self.assertEqual(
            repaired_same[1],
            self.select_newest_prefix(
                (same_fingerprint, compatible), (newer_different, repaired_same)
            )[1],
        )

    @staticmethod
    def select_newest_prefix(restore_keys, caches):
        for restore_key in restore_keys:
            matches = [cache for cache in caches if cache[1].startswith(restore_key)]
            if matches:
                return max(matches)
        return None

    def test_independent_consumers_request_stable_exact_main_key(self):
        workflows = (
            ".github/workflows/j09.yml",
            ".github/workflows/ci-focused-regression.yml",
            ".github/workflows/java-test-index.yml",
        )
        for workflow in workflows:
            path = Path(workflow)
            content = (ROOT / path).read_text()
            with self.subTest(workflow=workflow):
                POLICY.maven_cache_policy(path, content)
                job = next(block for block in POLICY.workflow_job_blocks(content).values()
                           if POLICY.MAVEN_RESTORE_ACTION in block)
                key = next(line.strip() for line in job.splitlines() if line.strip().startswith("key: "))
                self.assertNotIn("github.run_id", key)
                self.assertNotIn("github.run_attempt", key)
                self.assertIn("          mode: seed\n", job)
                self.assertIn("--check-only", job)

    def test_restore_action_keeps_maven_and_wrapper_caches_separate_and_read_only(self):
        path = ROOT / ".github/actions/restore-maven-cache/action.yml"
        content = path.read_text()
        self.assertTrue(POLICY.maven_restore_action_policy(ROOT, content))
        damaged_actions = (
            content.replace("path: ~/.m2/wrapper/dists\n", "path: ~/.m2/repository\n", 1),
            content.replace("key: ${{ inputs.key }}\n", "key: ${{ github.sha }}\n", 1),
            content.replace("actions/cache/restore@", "actions/cache/save@", 1),
            content.replace("purpose=artifact\n", "purpose=offline\n", 1),
        )
        for index, damaged in enumerate(damaged_actions):
            self.assertNotEqual(content, damaged)
            with self.subTest(damage=index), self.assertRaises(ValueError):
                POLICY.maven_restore_action_policy(ROOT, damaged)
        self.assertLess(
            content.index("- name: Restore the independent Maven Wrapper distribution cache\n"),
            content.index("- name: Restore the trusted Maven and Wrapper bundle when either cache is incomplete\n"),
        )

    def test_cold_wrapper_cache_restores_before_any_maven_offline_probe(self):
        content = (ROOT / ".github/actions/restore-maven-cache/action.yml").read_text()
        restore = content.index("scripts/dev/maven-dependencies-bundle.py restore")
        first_probe = content.index("scripts/dev/ensure-maven-dependencies.sh --check-only")
        self.assertLess(restore, first_probe)
        self.assertIn('--wrapper-directory "$HOME/.m2/wrapper/dists"', content)
        self.assertIn("MAVEN_CI_OFFLINE=true", content)
        self.assertNotIn("ETCD_HBASE_MAVEN_OFFLINE=", content)
        shell_test = subprocess.run(
            ["bash", str(ROOT / "scripts/verify/test_mvn21_args.sh")],
            cwd=ROOT, capture_output=True, text=True, check=False,
        )
        self.assertEqual(0, shell_test.returncode, shell_test.stderr)
        self.assertIn("offline argument tests passed", shell_test.stdout)

    def test_setup_java_legacy_cache_is_main_only_and_follows_both_new_cache_misses(self):
        content = (ROOT / POLICY.MAVEN_PREPARATION).read_text()
        producer = POLICY.workflow_job_blocks(content)["prepare"]
        new_restore = producer.index("id: maven-cache\n")
        legacy_restore = producer.index("id: legacy-maven-cache\n")
        online_repair = producer.index("--purpose prepare")
        legacy_start = producer.rfind("- name: 恢复旧主干 Maven 依赖缓存", new_restore, legacy_restore)
        legacy = producer[legacy_start:online_repair]
        self.assertLess(new_restore, legacy_restore)
        self.assertIn("github.ref == 'refs/heads/main'", legacy)
        self.assertIn("runner.arch == 'X64'", legacy)
        self.assertIn("steps.maven-cache.outputs.cache-matched-key == ''", legacy)
        self.assertIn("path: /home/runner/.m2/repository", legacy)
        self.assertIn("setup-java-${{ runner.os }}-x64-maven-", legacy)
        self.assertIn("setup-java-${{ runner.os }}-x64-maven-wrapper-", legacy)
        self.assertLess(legacy_restore, online_repair)

    def test_shared_seed_copies_only_external_releases_without_sharing_local_files(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, target = root / "shared", root / "isolated"
            for name in ("io/grpc/grpc-bom/1/grpc-bom-1.pom", "org/example/b/1/b.pom",
                         "io/etcdhbase/core/1/core.jar",
                         "org/example/a/1-SNAPSHOT/a.jar", "org/example/b/1/b.pom.lastUpdated"):
                path = source / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("cached")
            metadata = source / "org/example/b/1/_remote.repositories"
            metadata.write_text("metadata")
            preserved = target / "io/grpc/grpc-bom/1/grpc-bom-1.pom"
            preserved.parent.mkdir(parents=True)
            preserved.write_text("local")
            (source / "linked").symlink_to(root, target_is_directory=True)
            SEED.seed(source, target)
            self.assertEqual("local", preserved.read_text())
            self.assertEqual("cached", (target / "org/example/b/1/b.pom").read_text())
            isolated_metadata = target / metadata.relative_to(source)
            isolated_metadata.write_text("isolated update")
            self.assertEqual("metadata", metadata.read_text())
            self.assertFalse((target / "io/etcdhbase").exists())
            self.assertFalse((target / "org/example/a/1-SNAPSHOT").exists())
            self.assertFalse((target / "org/example/b/1/b.pom.lastUpdated").exists())
            self.assertFalse((target / "linked").exists())
            self.assertEqual(0, SEED.seed(root / "missing", root / "empty"))
            with self.assertRaises(ValueError):
                SEED.seed(source, source / "nested")

    def test_actual_workflows_keep_public_pins_and_cache_barriers(self):
        result = POLICY.static_policy()
        self.assertTrue(result["public_maven_only"])
        self.assertEqual(7, result["immutable_action_pins"])
        self.assertEqual(1, result["maven_preparation_jobs"])
        self.assertEqual(1, result["maven_preparation_calls"])
        self.assertEqual(17, result["maven_consumer_workflows"])
        self.assertEqual(42, result["maven_validation_jobs"])
        self.assertEqual(46, result["locked_jdk_archive_jobs"])
        self.assertTrue(result["stable_summary_gate"])
        self.assertTrue(result["j09_independent"])

    def test_j09_wrapper_cache_and_failure_diagnostics_are_locked(self):
        workflow = (ROOT / ".github/workflows/j09.yml").read_text()
        restore_action = (ROOT / ".github/actions/restore-maven-cache/action.yml").read_text()
        pins = POLICY.approved_action_pins(ROOT, json.loads((ROOT / "build/dependency-lock.json").read_text()))
        self.assertIn("actions/cache", pins)
        self.assertIn("actions/upload-artifact", pins)
        POLICY.workflow_actions(workflow, ROOT, pins)
        self.assertIn("path: ~/.m2/wrapper/dists", restore_action)
        self.assertIn("hashFiles('.mvn/wrapper/maven-wrapper.properties')", restore_action)
        self.assertIn("module.prepare_maven_wrapper(output)", workflow)
        self.assertIn("'j09-maven-wrapper'", workflow)
        self.assertLess(workflow.index("module.prepare_maven_wrapper(output)"),
                        workflow.index("          scripts/dev/ensure-maven-dependencies.sh --check-only\n"))
        self.assertIn("if: failure()", workflow)
        self.assertIn("maven-wrapper-startup-*.log", workflow)
        self.assertIn("go-interop-*/go-build.log", workflow)
        self.assertIn("go-interop-*/go-smoke.log", workflow)
        self.assertIn("runtime-image.log", workflow)
        self.assertIn("runtime-image/docker-build.log", workflow)
        self.assertNotIn("runtime-image/docker-info.log", workflow)
        self.assertIn("retention-days: 7", workflow)
        self.assertNotIn("build/ci-action-lock.json", POLICY.MAVEN_CACHE_INPUTS)

    def test_j09_cache_policy_rejects_missing_isolation_or_validation(self):
        path = ROOT / ".github/workflows/j09.yml"
        workflow = path.read_text()
        for old in ("uses: ./.github/actions/restore-maven-cache\n", "restore-keys: |\n",
                    "module.prepare_maven_wrapper(output)",
                    'python3 scripts/dev/seed-j09-maven-cache.py "$HOME/.m2/repository" "$ETCD_HBASE_MAVEN_REPOSITORY"',
                    "          scripts/dev/ensure-maven-dependencies.sh --check-only\n",
                    "ETCD_HBASE_MAVEN_REPOSITORY: ${{ github.workspace }}/.artifacts/m0/j09/maven-repository"):
            with self.subTest(missing=old), self.assertRaises(ValueError):
                POLICY.maven_cache_policy(path, workflow.replace(old, "removed", 1))

    def test_focused_regression_warms_locked_wrapper_before_testing(self):
        workflow = (ROOT / ".github/workflows/ci-focused-regression.yml").read_text()
        restore_action = (ROOT / ".github/actions/restore-maven-cache/action.yml").read_text()
        pins = POLICY.approved_action_pins(ROOT, json.loads((ROOT / "build/dependency-lock.json").read_text()))
        POLICY.workflow_actions(workflow, ROOT, pins)
        self.assertIn("path: ~/.m2/wrapper/dists", restore_action)
        self.assertIn("hashFiles('.mvn/wrapper/maven-wrapper.properties')", restore_action)
        self.assertLess(workflow.index("module.prepare_maven_wrapper(output)"),
                        workflow.index("--run-focused-tests"))
        self.assertIn("ETCD_HBASE_JDK21_HOME: ${{ env.JAVA_HOME }}", workflow)

    def test_focused_regression_requires_validated_read_only_maven_cache(self):
        path = ROOT / ".github/workflows/ci-focused-regression.yml"
        workflow = path.read_text()
        POLICY.maven_cache_policy(path, workflow)
        for old in ("uses: ./.github/actions/restore-maven-cache\n", "restore-keys: |\n",
                    'run: ETCD_HBASE_JDK21_HOME="$JAVA_HOME" scripts/dev/ensure-maven-dependencies.sh --check-only'):
            with self.subTest(missing=old), self.assertRaises(ValueError):
                POLICY.maven_cache_policy(path, workflow.replace(old, "removed", 1))

    def test_focused_wrapper_step_loads_its_local_modules(self):
        workflow = (ROOT / ".github/workflows/ci-focused-regression.yml").read_text()
        snippet = textwrap.dedent(workflow.split("          python3 -B - <<'PYCODE'\n", 1)[1]
                                 .split("          PYCODE\n", 1)[0])
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            scripts = root / "scripts/verify"
            scripts.mkdir(parents=True)
            (scripts / "evidence.py").write_text("MARKER = 'ready'\n")
            (scripts / "maven-reproducible-build.py").write_text(
                "import evidence\ndef prepare_maven_wrapper(output):\n"
                "    (output / 'marker').write_text(evidence.MARKER)\n")
            env = dict(os.environ, RUNNER_TEMP=str(root))
            env.pop("PYTHONPATH", None)
            missing_path = snippet.replace("sys.path.insert(0, 'scripts/verify')", "")
            failure = subprocess.run([sys.executable, "-B", "-c", missing_path], cwd=root,
                                     env=env, capture_output=True, text=True)
            self.assertNotEqual(0, failure.returncode)
            self.assertIn("ModuleNotFoundError", failure.stderr)
            success = subprocess.run([sys.executable, "-B", "-c", snippet], cwd=root,
                                     env=env, capture_output=True, text=True)
            self.assertEqual(0, success.returncode, success.stderr)
            self.assertEqual("ready", (root / "focused-maven-wrapper/marker").read_text())

    def test_m5_j56_2_uses_the_same_run_j56_package_artifact(self):
        workflow = (ROOT / ".github/workflows/m5.yml").read_text()
        jobs = POLICY.workflow_job_blocks(workflow)
        job = jobs["j56_2"]
        lock = json.loads((ROOT / "build/ci-action-lock.json").read_text())
        download_pin = lock["actions"]["actions/download-artifact"]
        self.assertIn("    needs:\n      - j56\n", job)
        self.assertIn(f"uses: actions/download-artifact@{download_pin}", job)
        producer = jobs["j56"]
        self.assertIn("artifact_id: ${{ steps.package_artifact.outputs.artifact-id }}", producer)
        self.assertIn("id: package_artifact", producer)
        self.assertIn("artifact-ids: ${{ needs.j56.outputs.artifact_id }}", job)
        self.assertIn("merge-multiple: true", job)
        self.assertNotIn("github.run_attempt", job.split("- name: Restore the locked", 1)[0])
        self.assertIn("--task J56.2", job)
        self.assertIn('--j56-package-root ".artifacts/m5/j56-package"', job)
        self.assertIn("      - j56_2\n", jobs["summary"])

    def test_m5_j56_3_waits_for_j56_2_and_uses_the_same_run_j56_package(self):
        workflow = (ROOT / ".github/workflows/m5.yml").read_text()
        jobs = POLICY.workflow_job_blocks(workflow)
        job = jobs["j56_3"]
        lock = json.loads((ROOT / "build/ci-action-lock.json").read_text())
        download_pin = lock["actions"]["actions/download-artifact"]
        self.assertIn("    needs:\n      - j56\n      - j56_2\n", job)
        self.assertIn(f"uses: actions/download-artifact@{download_pin}", job)
        self.assertIn("name: m5-j56-${{ github.run_id }}-${{ github.run_attempt }}", job)
        self.assertIn("--task J56.3", job)
        self.assertIn(
            '--j56-package-root ".artifacts/m5/j56-${{ github.run_id }}-${{ github.run_attempt }}"',
            job,
        )
        self.assertIn("      - j56_3\n", jobs["summary"])

    def test_m5_j56_3_rejects_a_missing_predecessor_or_success_gate(self):
        workflow = ROOT / ".github/workflows/m5.yml"
        content = workflow.read_text()
        job_start = content.index("  j56_3:\n")
        summary_start = content.index("  summary:\n", job_start)
        job = content[job_start:summary_start]
        damaged_job = job.replace("      - j56_2\n", "", 1)
        damaged_condition = job.replace(" && needs.j56_2.result == 'success'", "", 1)
        for damage_name, damaged in (
            ("missing predecessor", damaged_job),
            ("missing success condition", damaged_condition),
        ):
            self.assertNotEqual(job, damaged)
            with self.subTest(damage=damage_name), self.assertRaises(ValueError):
                POLICY.maven_cache_policy(
                    Path(".github/workflows/m5.yml"),
                    content[:job_start] + damaged + content[summary_start:],
                )

    def test_consumer_rejects_incomplete_keys_and_failed_preparation_bypass(self):
        workflow = ROOT / ".github/workflows/m3.yml"
        content = workflow.read_text()
        damages = (
            content.replace("          key: ${{ inputs.maven_cache_key }}\n", "", 1),
            content.replace(
                "(needs.shared-go.result == 'success' || needs.shared-go.result == 'skipped') "
                "&& contains(fromJSON(inputs.selected_tasks), 'J28.2')",
                "(needs.shared-go.result == 'success' || needs.shared-go.result == 'skipped')",
                1,
            ),
            content.replace(
                "      maven_preparation_result:\n"
                "        description: Result of the shared Maven preparation job.\n"
                "        required: true\n"
                "        type: string\n",
                "      other_result:\n"
                "        description: Result of the shared Maven preparation job.\n"
                "        required: true\n"
                "        type: string\n",
                1,
            ),
            content.replace(
                "PREPARATION_RESULT: ${{ inputs.maven_preparation_result }}",
                "PREPARATION_RESULT: ${{ needs.maven-dependencies.result }}",
                1,
            ),
            content.replace('        run: test "$PREPARATION_RESULT" = success\n', "", 1),
            content.replace("uses: ./.github/actions/restore-maven-cache\n", "uses: actions/cache@pin\n", 1),
            content.replace(
                "          key: ${{ inputs.maven_cache_key }}\n",
                "          key: ${{ inputs.maven_cache_key }}\n          mode: seed\n",
                1,
            ),
            content.replace(
                "  j28-history:\n    needs:\n      - shared-go\n",
                "  j28-history:\n    needs:\n      - maven-dependencies\n",
                1,
            ),
            content.replace(
                " && (needs.shared-go.result == 'success' || needs.shared-go.result == 'skipped')",
                "",
                1,
            ),
            content.replace(
                "          artifact-ids: ${{ needs.shared-go.outputs.artifact_id }}\n",
                "",
                1,
            ),
        )
        for index, damaged in enumerate(damages):
            self.assertNotEqual(content, damaged)
            with self.subTest(damage=index), self.assertRaises(ValueError):
                POLICY.maven_cache_policy(workflow, damaged)

    def test_m3_and_m4_shard_jobs_require_both_suites_and_the_full_fallback(self):
        shard_sets = {"m3": ("baseline", "failover", "j28"), "m4": ("revoke", "load", "j43")}
        for group, (first, second, task) in shard_sets.items():
            workflow = ROOT / f".github/workflows/{group}.yml"
            content = workflow.read_text()
            matrix = f'["{first}","{second}"]'
            for damaged in (
                content.replace(matrix, f'["{first}"]', 1),
                content.replace(""" || '["full"]'""", "", 1),
                content.replace(f'--{task}-shard "${task.upper()}_SHARD"', "", 1),
            ):
                self.assertNotEqual(content, damaged)
                with self.subTest(workflow=group), self.assertRaises(ValueError):
                    POLICY.maven_cache_policy(workflow, damaged)

    def test_m5_consumer_rejects_failed_preparation_bypass(self):
        workflow = ROOT / ".github/workflows/m5.yml"
        content = workflow.read_text()
        damages = (
            content.replace('        run: test "$PREPARATION_RESULT" = success\n', "", 1),
            content.replace("          key: ${{ inputs.maven_cache_key }}\n", "", 1),
            content.replace("uses: ./.github/actions/restore-maven-cache\n", "uses: actions/cache@pin\n", 1),
            content.replace(
                "          key: ${{ inputs.maven_cache_key }}\n",
                "          key: ${{ inputs.maven_cache_key }}\n          mode: seed\n",
                1,
            ),
        )
        for index, damaged in enumerate(damages):
            self.assertNotEqual(content, damaged)
            with self.subTest(damage=index), self.assertRaises(ValueError):
                POLICY.maven_cache_policy(workflow, damaged)

    def test_j58_4_uses_the_shared_verified_cache_gate(self):
        path = ROOT / ".github/workflows/m5.yml"
        content = path.read_text()
        start = content.index("  j58_4:\n")
        end = content.index("  summary:\n", start)
        job = content[start:end]
        self.assertIn(POLICY.MAVEN_RESTORE_ACTION, job)
        self.assertNotIn(POLICY.MAVEN_CONSUMER_CHECK, job)
        self.assertNotIn(POLICY.MAVEN_EXACT_HIT_GATE, job)
        damaged = content[:start] + job.replace(POLICY.MAVEN_RESTORE_ACTION, "", 1) + content[end:]
        with self.assertRaises(ValueError):
            POLICY.maven_cache_policy(path, damaged)

    def test_j56_passes_setup_java_home_to_the_runtime_gate(self):
        content = (ROOT / ".github/workflows/m5.yml").read_text()
        job = POLICY.workflow_job_blocks(content)["j56"]
        setup_java = job.index("uses: actions/setup-java@")
        runtime_gate = job.index('ETCD_HBASE_JDK21_HOME="$JAVA_HOME" scripts/verify/m5.sh')
        self.assertLess(setup_java, runtime_gate)
        self.assertIn('${JAVA_HOME:?actions/setup-java did not set JAVA_HOME}', job)
        self.assertNotIn("ETCD_HBASE_JDK21_HOME: ${{ env.JAVA_HOME }}", job)

    def test_maven_preparation_requires_cache_validation(self):
        path = Path(POLICY.MAVEN_PREPARATION)
        content = (ROOT / path).read_text()
        damages = (
            content.replace(
                "        id: bundle\n        env:\n          ETCD_HBASE_JDK21_HOME: ${{ env.JAVA_HOME }}\n",
                "        id: bundle\n        env:\n", 1,
            ),
            content.replace("scripts/dev/ensure-maven-dependencies.sh --check-only",
                            "scripts/dev/prepare-maven-dependencies.py", 1),
            content.replace("continue-on-error: true\n", "continue-on-error: false\n", 1),
            content.replace("      - name: 保存已验证的 Maven 依赖快照\n", "", 1),
            content.replace("steps.verified-snapshot.outputs.key != steps.maven-cache.outputs.cache-matched-key",
                            "always()", 1),
            content.replace("REPAIR_KEY: ${{ steps.snapshot-key.outputs.repair_key }}\n", "", 1),
            content.replace(
                "maven-v1-${{ runner.os }}-${{ runner.arch }}-main-${{ steps.snapshot-key.outputs.fingerprint }}\n",
                "", 1,
            ),
            content.replace("maven-v1-${{ runner.os }}-${{ runner.arch }}-main-\n", "", 1),
            content.replace("  printf 'fingerprint=%s\\n' \"$CACHE_FINGERPRINT\"\n", "", 1),
            content.replace('printf \'key=%s\\n\' "$prefix"',
                            'printf \'key=%s-%s\\n\' "$prefix" "$GITHUB_RUN_ID"', 1),
        )
        for index, damaged in enumerate(damages):
            self.assertNotEqual(content, damaged)
            with self.subTest(damage=index), self.assertRaises(ValueError):
                POLICY.maven_cache_policy(path, damaged)
        self.assertEqual(1, POLICY.maven_cache_policy(path, content))

    def test_maven_cache_warm_schedule_is_main_only_and_reuses_the_producer(self):
        path = ROOT / ".github/workflows/maven-cache-warm.yml"
        content = path.read_text()
        self.assertTrue(POLICY.maven_cache_warm_schedule_policy(ROOT, content))
        damaged_schedules = (
            content.replace("    if: github.ref == 'refs/heads/main'\n", "    if: always()\n", 1),
            content.replace("uses: ./.github/workflows/maven-dependencies.yml", "runs-on: ubuntu-24.04", 1),
            content.replace("    - cron: '17 5 * * *'\n", "    - cron: '0 5 * * *'\n", 1),
        )
        for index, damaged in enumerate(damaged_schedules):
            self.assertNotEqual(content, damaged)
            with self.subTest(damage=index), self.assertRaises(ValueError):
                POLICY.maven_cache_warm_schedule_policy(ROOT, damaged)

    def test_consumer_cannot_skip_the_shared_cache_validation(self):
        path = Path(".github/workflows/j08.yml")
        content = (ROOT / path).read_text()
        damaged = content.replace("uses: ./.github/actions/restore-maven-cache\n",
                                  "uses: actions/cache@pin\n", 1)
        self.assertNotEqual(content, damaged)
        with self.assertRaises(ValueError):
            POLICY.maven_cache_policy(path, damaged)

    def test_multi_job_summaries_reject_missing_or_ignored_results(self):
        cases = (
            (".github/workflows/m3.yml", "      - j34\n",
             "          J31_RESULT: ${{ needs.j31.result }}\n"),
            (".github/workflows/m4.yml", "      - j45\n",
             "          J43_RESULT: ${{ needs.j43.result }}\n"),
            (".github/workflows/m5.yml", "      - j50\n",
             "          J50_RESULT: ${{ needs.j50.result }}\n"),
            (".github/workflows/m5.yml", "      - j51\n",
             "          J51_RESULT: ${{ needs.j51.result }}\n"),
            (".github/workflows/m5.yml", "      - j52\n",
             "          J52_RESULT: ${{ needs.j52.result }}\n"),
            (".github/workflows/m5.yml", "      - j53\n",
             "          J53_RESULT: ${{ needs.j53.result }}\n"),
            (".github/workflows/m5.yml", "      - j54\n",
             "          J54_RESULT: ${{ needs.j54.result }}\n"),
            (".github/workflows/m5.yml", "      - j55\n",
             "          J55_RESULT: ${{ needs.j55.result }}\n"),
            (".github/workflows/m5.yml", "      - j56\n",
             "          J56_RESULT: ${{ needs.j56.result }}\n"),
            (".github/workflows/m5.yml", "      - j57\n",
             "          J57_RESULT: ${{ needs.j57.result }}\n"),
            (".github/workflows/m5.yml", "      - j58_4\n",
             "          J58_4_RESULT: ${{ needs.j58_4.result }}\n"),
        )
        for workflow_path, missing_need, missing_result in cases:
            workflow = ROOT / workflow_path
            content = workflow.read_text()
            damages = (
                content.replace(missing_need, "", 1),
                content.replace(missing_result, "", 1),
                content.replace(
                    "    if: ${{ always() && !cancelled() }}\n",
                    "    if: ${{ always() }}\n",
                    1,
                ),
                content.replace(
                    'if [[ "$result" != "$expected" ]]; then',
                    'if [[ "$result" == "$expected" ]]; then',
                    1,
                ),
            )
            for index, damaged in enumerate(damages):
                self.assertNotEqual(content, damaged)
                with self.subTest(workflow=workflow_path, damage=index), self.assertRaises(ValueError):
                    POLICY.maven_cache_policy(workflow, damaged)

    def test_ci_orchestration_rejects_missing_checks_and_j09_dependency(self):
        path = ROOT / POLICY.MAVEN_ORCHESTRATION
        content = path.read_text()
        damages = (
            content.replace(
                "  pull_request:\n    types: [opened, synchronize, reopened, ready_for_review]\n"
                "    branches:\n      - main\n",
                "",
                1,
            ),
            content.replace(", ready_for_review", "", 1),
            content.replace(" && !github.event.pull_request.draft", "", 1),
            content.replace(
                " && (github.event_name != 'pull_request' || !github.event.pull_request.draft) &&",
                " &&",
                1,
            ),
            content.replace(
                "  merge_group:\n    types:\n      - checks_requested\n",
                "",
                1,
            ),
            content.replace(
                "contains(fromJSON(needs.plan.outputs.groups), 'j03')",
                "contains(fromJSON(needs.plan.outputs.groups), 'j04')",
                1,
            ),
            content.replace(
                "uses: ./.github/workflows/j03.yml",
                "uses: ./.github/workflows/j04.yml",
                1,
            ),
            content.replace(
                "  j09:\n    name: J09 · 公开构建、运行包与镜像验证\n    needs: plan\n",
                "  j09:\n    name: J09 · 公开构建、运行包与镜像验证\n    needs: [plan, maven-dependencies]\n",
                1,
            ),
            content.replace(
                "    needs: [plan, maven-dependencies, shared-unit-tests]\n",
                "    needs: [plan, maven-dependencies]\n",
                1,
            ),
            content.replace(
                "needs.shared-unit-tests.result == needs.plan.outputs.expected_shared_unit_result",
                "needs.shared-unit-tests.result == 'skipped'",
                1,
            ),
            content.replace(
                "needs.plan.outputs.unit_test_provider == 'shared-unit-tests'",
                "needs.plan.outputs.unit_test_provider == 'j09'",
                1,
            ),
            content.replace(
                "        if: needs.plan.outputs.focused_tests != '[]'\n",
                "        if: false\n",
                1,
            ),
            content.replace(
                "        if: needs.plan.outputs.unit_test_provider == 'shared-unit-tests'\n",
                "        if: false\n",
                1,
            ),
            content.replace(
                "      expected_shared_unit_result: ${{ steps.selection.outputs.expected_shared_unit_result }}\n",
                "",
                1,
            ),
            content.replace(
                "          RESULT_J09: ${{ needs.j09.result }}\n",
                "",
                1,
            ),
            content.replace(
                "run: python3 scripts/verify/ci_impact.py --check-results\n",
                "run: python3 scripts/verify/ci_impact.py\n",
                1,
            ),
            content.replace(
                "needs.maven-dependencies.result == 'success' }}",
                "needs.maven-dependencies.result == 'skipped' }}",
                1,
            ),
            content.replace(
                "    if: ${{ always() && (github.event_name != 'pull_request' || !github.event.pull_request.draft) }}\n",
                "    if: ${{ always() }}\n",
                1,
            ),
        )
        for index, damaged in enumerate(damages):
            self.assertNotEqual(content, damaged)
            with self.subTest(damage=index), self.assertRaises(ValueError):
                POLICY.ci_orchestration_policy(ROOT, damaged)

    def test_ci_orchestrator_is_the_only_push_and_pull_request_entrypoint(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            workflow_dir = root / ".github/workflows"
            workflow_dir.mkdir(parents=True)
            paths = {POLICY.MAVEN_PREPARATION, *POLICY.CI_WORKFLOW_CALLS.values()}
            for workflow in paths:
                destination = workflow_dir / Path(workflow).name
                shutil.copyfile(ROOT / workflow, destination)

            j03_path = workflow_dir / "j03.yml"
            j03 = j03_path.read_text()
            j03_path.write_text(j03.replace(
                "on:\n  workflow_call:\n",
                "on:\n  push:\n    branches:\n      - main\n  workflow_call:\n",
                1,
            ))
            orchestration = (ROOT / POLICY.MAVEN_ORCHESTRATION).read_text()
            with self.assertRaises(ValueError):
                POLICY.ci_orchestration_policy(root, orchestration)

    def test_locked_jdk_cache_rejects_unverified_or_unlocked_archives(self):
        workflow_path = ROOT / ".github/workflows/m3.yml"
        content = workflow_path.read_text()
        damages = (
            content.replace(
                'run: python3 scripts/dev/download-locked-jdk.py --verify "$RUNNER_TEMP/locked-temurin-jdk.tar.gz"\n',
                "",
                1,
            ),
            content.replace(
                "key: locked-jdk21-${{ runner.os }}-${{ hashFiles('build/dependency-lock.json') }}\n",
                "key: locked-jdk21-${{ runner.os }}\n",
                1,
            ),
            content.replace(
                'run: python3 scripts/dev/download-locked-jdk.py --output "$RUNNER_TEMP/locked-temurin-jdk.tar.gz"\n',
                'run: python3 scripts/dev/download-locked-jdk.py --output "$RUNNER_TEMP/other-jdk.tar.gz"\n',
                1,
            ),
        )
        for index, damaged in enumerate(damages):
            self.assertNotEqual(content, damaged)
            with self.subTest(damage=index), self.assertRaises(ValueError):
                POLICY.locked_jdk_archive_policy(workflow_path, damaged)

    def test_only_approved_local_workflow_or_immutable_remote_actions_are_allowed(self):
        lock = json.loads((ROOT / "build/dependency-lock.json").read_text())
        pins = POLICY.approved_action_pins(ROOT, lock)
        for workflow in (POLICY.MAVEN_PREPARATION, ".github/workflows/j03.yml",
                         POLICY.INDEPENDENT_CI_WORKFLOWS["j09"],
                         ".github/actions/restore-maven-cache/action.yml"):
            POLICY.workflow_actions("    uses: ./" + workflow, ROOT, pins)
        for action in ("actions/setup-java@main", "./../unexpected.yml", "./.github/workflows/other.yml"):
            with self.subTest(action=action), self.assertRaises(ValueError):
                POLICY.workflow_actions("    uses: " + action, ROOT, pins)


class MavenConsumerRepairTest(unittest.TestCase):
    def run_consumer(self, *, initially_complete, repair_succeeds, arguments=()):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "scripts/dev").mkdir(parents=True)
            (root / "scripts/verify").mkdir(parents=True)
            (root / "bin").mkdir()
            script = root / "scripts/dev/ensure-maven-dependencies.sh"
            shutil.copyfile(ROOT / "scripts/dev/ensure-maven-dependencies.sh", script)
            marker = root / "complete"
            if initially_complete:
                marker.touch()
            fake_python = root / "bin/python3"
            fake_python.write_text(
                '#!/bin/sh\n'
                'case "$1" in\n'
                '  scripts/verify/maven-lock.py) test -f "$TASK_CACHE_MARKER" ;;\n'
                '  scripts/dev/prepare-maven-dependencies.py)\n'
                '    echo repair >> "$TASK_CACHE_LOG"\n'
                '    if [ "$TASK_CACHE_REPAIR" = yes ]; then touch "$TASK_CACHE_MARKER"; else exit 1; fi ;;\n'
                '  *) exit 3 ;;\n'
                'esac\n'
            )
            fake_python.chmod(0o755)
            maven = root / "scripts/dev/mvn21.sh"
            maven.write_text('#!/bin/sh\ntest -f "$TASK_CACHE_MARKER"\n')
            maven.chmod(0o755)
            log = root / "repair.log"
            env = dict(os.environ, PATH=str(root / "bin") + os.pathsep + os.environ["PATH"],
                       TASK_CACHE_MARKER=str(marker), TASK_CACHE_LOG=str(log),
                       TASK_CACHE_REPAIR="yes" if repair_succeeds else "no")
            result = subprocess.run(["bash", str(script), *arguments], cwd=root, env=env,
                                    capture_output=True, text=True, timeout=10)
            return result.returncode, log.read_text().splitlines() if log.exists() else []

    def test_complete_consumer_does_not_download_again(self):
        code, repairs = self.run_consumer(initially_complete=True, repair_succeeds=True)
        self.assertEqual(0, code)
        self.assertEqual([], repairs)

    def test_incomplete_consumer_repairs_its_own_repository(self):
        code, repairs = self.run_consumer(initially_complete=False, repair_succeeds=True)
        self.assertEqual(0, code)
        self.assertEqual(["repair"], repairs)

    def test_failed_repair_does_not_allow_consumer_to_proceed(self):
        code, repairs = self.run_consumer(initially_complete=False, repair_succeeds=False)
        self.assertNotEqual(0, code)
        self.assertEqual(["repair"], repairs)

    def test_check_only_accepts_complete_repository_without_repair(self):
        code, repairs = self.run_consumer(initially_complete=True, repair_succeeds=True,
                                          arguments=("--check-only",))
        self.assertEqual(0, code)
        self.assertEqual([], repairs)

    def test_check_only_rejects_incomplete_repository_without_repair(self):
        code, repairs = self.run_consumer(initially_complete=False, repair_succeeds=True,
                                          arguments=("--check-only",))
        self.assertNotEqual(0, code)
        self.assertEqual([], repairs)

    def test_unsupported_check_only_arguments_fail_closed(self):
        code, repairs = self.run_consumer(initially_complete=True, repair_succeeds=True,
                                          arguments=("--check-only", "unexpected"))
        self.assertEqual(2, code)
        self.assertEqual([], repairs)

    def test_post_preparation_consumer_gap_is_repaired_and_rechecked(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "scripts/dev").mkdir(parents=True)
            (root / "scripts/verify").mkdir(parents=True)
            (root / "bin").mkdir()
            script = root / "scripts/dev/ensure-maven-dependencies.sh"
            shutil.copyfile(ROOT / "scripts/dev/ensure-maven-dependencies.sh", script)
            python = root / "bin/python3"
            python.write_text(
                '#!/bin/sh\n'
                'case "$1:$2" in\n'
                '  scripts/verify/maven-lock.py:*) test -f "$TASK_PREPARED" ;;\n'
                '  scripts/dev/prepare-maven-dependencies.py:--repair-consumer-offline) '
                'echo consumer >> "$TASK_LOG"; touch "$TASK_GRAPH" ;;\n'
                '  scripts/dev/prepare-maven-dependencies.py:*) '
                'echo prepare >> "$TASK_LOG"; touch "$TASK_PREPARED" ;;\n'
                '  *) exit 3 ;;\n'
                'esac\n')
            python.chmod(0o755)
            maven = root / "scripts/dev/mvn21.sh"
            maven.write_text('#!/bin/sh\ncase "$*" in *go-offline*) test -f "$TASK_GRAPH";; esac\n')
            maven.chmod(0o755)
            log = root / "log"
            env = dict(os.environ, PATH=str(root / "bin") + os.pathsep + os.environ["PATH"],
                       TASK_PREPARED=str(root / "prepared"), TASK_GRAPH=str(root / "graph"),
                       TASK_LOG=str(log))
            result = subprocess.run(["bash", str(script)], cwd=root, env=env,
                                    capture_output=True, text=True, timeout=10)
            self.assertEqual(0, result.returncode, result.stderr)
            self.assertEqual(["prepare", "consumer"], log.read_text().splitlines())

    def test_consumer_probe_uses_the_same_serial_offline_resolution_as_repair(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "scripts/dev").mkdir(parents=True)
            (root / "scripts/verify").mkdir(parents=True)
            (root / "bin").mkdir()
            script = root / "scripts/dev/ensure-maven-dependencies.sh"
            shutil.copyfile(ROOT / "scripts/dev/ensure-maven-dependencies.sh", script)
            python = root / "bin/python3"
            python.write_text('#!/bin/sh\nexit 0\n')
            python.chmod(0o755)
            maven = root / "scripts/dev/mvn21.sh"
            maven.write_text(
                '#!/bin/sh\n'
                'printf "%s\\n" "$*" >> "$TASK_MAVEN_ARGS"\n'
            )
            maven.chmod(0o755)
            arguments = root / "maven-args"
            env = dict(
                os.environ,
                PATH=str(root / "bin") + os.pathsep + os.environ["PATH"],
                TASK_MAVEN_ARGS=str(arguments),
            )
            result = subprocess.run(
                ["bash", str(script)], cwd=root, env=env,
                capture_output=True, text=True, timeout=10,
            )
            commands = arguments.read_text().splitlines()
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual(2, len(commands))
        self.assertIn("-Dmaven.artifact.threads=1", commands[1])
        self.assertIn(
            "org.apache.maven.plugins:maven-dependency-plugin:3.11.0:go-offline",
            commands[1],
        )


class MavenOfflineCacheRepairTest(unittest.TestCase):
    def test_cache_repair_revalidates_negative_repository_results(self):
        command = PREPARATION.maven_command("validate")
        self.assertEqual(1, command.count("-U"))

    def test_missing_coordinates_preserve_classifier_and_deduplicate(self):
        diagnostic = ("net.bytebuddy:byte-buddy:jar:1.18.3 (absent), "
                      "com.google.protobuf:protoc:exe:linux-x86_64:4.35.0 (absent), "
                      "net.bytebuddy:byte-buddy:jar:1.18.3 (absent)")
        self.assertEqual([
            "com.google.protobuf:protoc:4.35.0:exe:linux-x86_64",
            "net.bytebuddy:byte-buddy:1.18.3:jar",
        ], PREPARATION.missing_transfer_coordinates(diagnostic))
        with self.assertRaisesRegex(ValueError, "reactor SNAPSHOTs"):
            PREPARATION.missing_transfer_coordinates("io.etcdhbase:core:jar:0.1.0-SNAPSHOT (absent)")

    def test_consumer_graph_is_repaired_with_the_same_offline_command(self):
        missing = subprocess.CompletedProcess([], 1,
            "net.bytebuddy:byte-buddy:jar:1.18.3 (absent)")
        success = subprocess.CompletedProcess([], 0, "success")
        with patch.object(PREPARATION.subprocess, "run", side_effect=[missing, success]) as probe:
            with patch.object(PREPARATION, "run_maven") as fetch:
                PREPARATION.ensure_offline_cache(consumer=True)
        self.assertEqual([str(PREPARATION.ROOT / "scripts/dev/mvn21.sh"), "-o",
                          PREPARATION.GOAL + "go-offline", "-DexcludeReactor=true"],
                         probe.call_args_list[0].args[0])
        fetch.assert_called_once_with("-N", PREPARATION.GOAL + "get",
                                      "-Dartifact=net.bytebuddy:byte-buddy:1.18.3:jar")

    def test_non_transfer_failure_is_not_retried_or_ignored(self):
        result = subprocess.CompletedProcess([], 1, "unrelated offline resolution failure")
        with patch.object(PREPARATION.subprocess, "run", return_value=result) as probe:
            with patch.object(PREPARATION, "run_maven") as fetch:
                with self.assertRaises(subprocess.CalledProcessError):
                    PREPARATION.ensure_offline_cache()
                self.assertEqual(1, probe.call_count)
                fetch.assert_not_called()

    def test_persistently_missing_transfer_repair_has_a_fixed_bound(self):
        result = subprocess.CompletedProcess([], 1, "net.bytebuddy:byte-buddy:jar:1.18.3 (absent)")
        with patch.object(PREPARATION.subprocess, "run", return_value=result) as probe:
            with patch.object(PREPARATION, "run_maven") as fetch:
                with self.assertRaises(subprocess.CalledProcessError):
                    PREPARATION.ensure_offline_cache()
                self.assertEqual(4, probe.call_count)
                self.assertEqual(3, fetch.call_count)
                fetch.assert_called_with("-N", PREPARATION.GOAL + "get",
                                         "-Dartifact=net.bytebuddy:byte-buddy:1.18.3:jar")

    def test_transient_maven_rate_limit_is_retried_with_a_fixed_bound(self):
        rate_limited = subprocess.CompletedProcess(
            [], 1, "status code: 429, reason phrase: Too Many Requests",
        )
        with patch.object(PREPARATION.subprocess, "run",
                          side_effect=[rate_limited, rate_limited, rate_limited, rate_limited]) as run, \
                patch.object(PREPARATION.time, "sleep") as sleep:
            with self.assertRaises(subprocess.CalledProcessError):
                PREPARATION.run_maven("validate")
        self.assertEqual(4, run.call_count)
        self.assertEqual([2, 4, 8], [call.args[0] for call in sleep.call_args_list])

    def test_non_transient_maven_failure_is_not_retried(self):
        failure = subprocess.CompletedProcess([], 1, "model validation failed")
        with patch.object(PREPARATION.subprocess, "run", return_value=failure) as run, \
                patch.object(PREPARATION.time, "sleep") as sleep:
            with self.assertRaises(subprocess.CalledProcessError):
                PREPARATION.run_maven("validate")
        self.assertEqual(1, run.call_count)
        sleep.assert_not_called()


class MavenWrapperStartupRetryTest(unittest.TestCase):
    def run_wrapper_startup(self, status):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        wrapper = root / ".mvn/wrapper"
        wrapper.mkdir(parents=True)
        shutil.copyfile(ROOT / "mvnw", root / "mvnw")
        (root / "mvnw").chmod(0o755)
        shutil.copyfile(ROOT / ".mvn/wrapper/maven-wrapper.jar", wrapper / "maven-wrapper.jar")

        requests = []

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                requests.append(self.path)
                payload = b"fixture rate limit" if status == 429 else b"fixture missing"
                self.send_response(status)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, *_arguments):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        def close_server():
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

        self.addCleanup(close_server)
        (wrapper / "maven-wrapper.properties").write_text(
            "wrapperVersion=3.3.4\n"
            "distributionType=bin\n"
            f"distributionUrl=http://127.0.0.1:{server.server_port}/apache-maven-3.9.16-bin.zip\n"
            "distributionSha256Sum=5af3b743dd8b876b5c45da33b676251e5f1687712644abb4ee519ca56e1d89ce\n"
        )
        runner = root / "scripts/dev/mvn21.sh"
        runner.parent.mkdir(parents=True)
        runner.write_text(
            '#!/usr/bin/env bash\n'
            'set -euo pipefail\n'
            'ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)"\n'
            'exec "$ROOT/mvnw" "$@"\n'
        )
        runner.chmod(0o755)

        output = root / "output"
        output.mkdir()
        delays = []
        stdout = io.StringIO()
        stderr = io.StringIO()
        with patch.object(REPRO, "ROOT", root), \
             patch.object(REPRO, "time", SimpleNamespace(sleep=delays.append)), \
             redirect_stdout(stdout), redirect_stderr(stderr):
            with self.assertRaisesRegex(ValueError, "pinned Maven Wrapper startup failed"):
                REPRO.prepare_maven_wrapper(output)
        return requests, delays, stdout.getvalue(), stderr.getvalue(), output

    def test_real_wrapper_retries_local_http_429_only_to_its_bound(self):
        requests, delays, stdout, stderr, output = self.run_wrapper_startup(429)
        self.assertEqual(4, len(requests))
        self.assertEqual([2, 4, 8], delays)
        self.assertEqual(3, stdout.count("retrying Wrapper startup"))
        self.assertIn("HTTP response code: 429", stderr)
        for attempt in range(1, 5):
            self.assertIn("HTTP response code: 429",
                          (output / f"maven-wrapper-startup-{attempt}.log").read_text(errors="replace"))

    def test_real_wrapper_does_not_retry_local_http_404(self):
        requests, delays, _stdout, stderr, _output = self.run_wrapper_startup(404)
        self.assertEqual(1, len(requests))
        self.assertEqual([], delays)
        self.assertIn("FileNotFoundException:", stderr)


class MavenHttpResilienceTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.environment = dict(os.environ, MAVEN_ARGS="", MAVEN_OPTS="")
        java_home = cls.environment.get("ETCD_HBASE_JDK21_HOME") or cls.environment.get("JAVA_HOME")
        if not java_home:
            raise RuntimeError("Set ETCD_HBASE_JDK21_HOME or JAVA_HOME to the locked JDK")
        cls.environment["JAVA_HOME"] = java_home
        cls.environment.pop("MAVEN_PROJECTBASEDIR", None)
        cls.environment.pop("MAVEN_BASEDIR", None)
        result = subprocess.run([str(ROOT / "mvnw"), "--version"], cwd=ROOT,
                                env=cls.environment, capture_output=True, text=True, timeout=180, check=True)
        match = re.search(r"^Maven home: (.+)$", result.stdout, re.MULTILINE)
        if not match:
            raise RuntimeError("Pinned Maven distribution did not report its home")
        cls.maven = str(Path(match[1].strip()) / "bin/mvn")

    def fixture(self, status, failures):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        (root / ".mvn").mkdir()
        shutil.copyfile(ROOT / ".mvn/maven.config", root / ".mvn/maven.config")
        (root / "pom.xml").write_text("""<project xmlns="http://maven.apache.org/POM/4.0.0">
          <modelVersion>4.0.0</modelVersion><parent><groupId>resilience.fixture</groupId>
          <artifactId>parent</artifactId><version>1</version><relativePath/></parent>
          <artifactId>child</artifactId><packaging>pom</packaging></project>""")
        observations = []

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                payload, code = self.response()
                self.send_response(code)
                if code == 429:
                    self.send_header("Retry-After", "1")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def response(self):
                if self.path.endswith("/parent-1.pom"):
                    observations.append(time.monotonic())
                    return (b"fixture failure", status) if len(observations) <= failures else (PARENT, 200)
                if self.path.endswith("/parent-1.pom.sha1"):
                    return hashlib.sha1(PARENT).hexdigest().encode(), 200
                return b"not found", 404

            def log_message(self, *_arguments):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        def close_server():
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

        self.addCleanup(close_server)
        (root / "settings.xml").write_text(f"""<settings><mirrors><mirror><id>fixture</id>
          <mirrorOf>*</mirrorOf><url>http://127.0.0.1:{server.server_port}</url>
          </mirror></mirrors></settings>""")
        return root, observations

    def validate(self, status, failures):
        root, observations = self.fixture(status, failures)
        started = time.monotonic()
        result = subprocess.run([self.maven, "-B", "-ntp", "-s", "settings.xml", "-gs", "settings.xml",
                                 "-Dmaven.repo.local=" + str(root / "repository"), "validate"],
                                cwd=root, env=self.environment, capture_output=True, text=True, timeout=25)
        return result, observations, time.monotonic() - started

    def test_missing_bom_is_retried_after_negative_cache_with_force_update(self):
        root, observations = self.fixture(404, 1)
        (root / "pom.xml").write_text("""<project xmlns="http://maven.apache.org/POM/4.0.0">
          <modelVersion>4.0.0</modelVersion><groupId>resilience.fixture</groupId>
          <artifactId>consumer</artifactId><version>1</version><packaging>pom</packaging>
          <dependencyManagement><dependencies><dependency>
            <groupId>resilience.fixture</groupId><artifactId>parent</artifactId><version>1</version>
            <type>pom</type><scope>import</scope>
          </dependency></dependencies></dependencyManagement></project>""")
        command = [self.maven, "-B", "-ntp", "-s", "settings.xml", "-gs", "settings.xml",
                   "-Dmaven.repo.local=" + str(root / "repository")]
        def validate(*options):
            return subprocess.run([*command, *options, "validate"], cwd=root,
                                  env=self.environment, capture_output=True, text=True, timeout=25)

        self.assertNotEqual(0, validate().returncode)
        self.assertEqual(1, len(observations))
        self.assertNotEqual(0, validate().returncode)
        self.assertEqual(1, len(observations), "Maven should reuse the negative result")
        updated = validate("-U")
        self.assertEqual(0, updated.returncode, updated.stdout[-4000:] + updated.stderr[-1000:])
        self.assertEqual(2, len(observations))

    def test_four_rate_limited_requests_recover_and_obey_retry_after(self):
        result, observations, elapsed = self.validate(429, 4)
        self.assertEqual(0, result.returncode, result.stdout[-4000:] + result.stderr[-1000:])
        self.assertEqual(5, len(observations))
        self.assertGreaterEqual(observations[-1] - observations[0], 3.5)
        self.assertLess(elapsed, 20, "Retry-After must override the longer configured fallback interval")

    def test_persistent_rate_limit_stops_at_the_bound(self):
        result, observations, _elapsed = self.validate(429, 100)
        self.assertNotEqual(0, result.returncode)
        self.assertEqual(5, len(observations))

    def test_missing_artifact_is_not_retried(self):
        result, observations, _elapsed = self.validate(404, 100)
        self.assertNotEqual(0, result.returncode)
        self.assertEqual(1, len(observations))


if __name__ == "__main__":
    unittest.main(verbosity=2)
