from __future__ import annotations

import json
import os
import signal
import stat
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.verify.m6.audit_client import (
    ERROR_CHAIN_FIELDS,
    RangeOptionClass,
    audit_range_options,
    classify_range_options,
    empty_range_audit,
    validate_error_chain,
)
from scripts.verify.m6.common import (
    M6VerificationError,
    read_bytes_safely,
    read_json_safely,
    sensitive_findings,
    sha256_bytes,
    sha256_file,
    write_json_atomic,
)
from scripts.verify.m6.orchestrator import (
    ClusterHandle,
    CommandResult,
    NAMESPACE_LABEL,
    SubprocessCommandRunner,
    redact_log_bytes,
)
from scripts.verify.m6.schema import (
    load_environment_manifest,
    validate_catalog_coverage,
    validate_environment_manifest,
    validate_evidence,
    validate_schema_document,
)

SOURCE_COMMIT = "a" * 40


def make_manifest() -> dict:
    return {
        "schema": "m6-environment-manifest/v1",
        "run_id": "m6-j61-20261218T080000Z-12345678",
        "scope": "public-temporary-l3",
        "source_commit": SOURCE_COMMIT,
        "worktree_clean": True,
        "etcd_hbase": {
            "package_or_image_digest": "sha256:" + "1" * 64,
            "replica_count": 3,
            "history_layout": "SEPARATE_HISTORY_TABLE",
            "salt_profile_id": "crc32-bucket-v1",
            "auth_mode": "SECURE_PASSWORD_ADAPTER",
            "tls_enabled": True,
            "read_cache_enabled": False,
            "cluster_id": "42",
            "table_group_id": "temporary-group-1",
        },
        "milvus": {
            "version": "v3.0.1",
            "source_commit": "b" * 40,
            "image_digest": "sha256:" + "2" * 64,
            "topology": "distributed",
            "tso_patch_applied": False,
            "tso_patch_id": "none",
            "etcd_client_version": "v3.5.23",
        },
        "kafka": {"image_digest": "sha256:" + "3" * 64, "mode": "kraft"},
        "hbase": {"mode": "temporary-secure-hbase", "version": "2.6.6-hadoop3"},
        "etcdctl_version": "v3.5.23",
    }


def make_evidence() -> dict:
    return {
        "schema": "m6-evidence/v1",
        "task": "J61",
        "execution_mode": "offline-unit",
        "manifest_sha256": "d" * 64,
        "source_commit": SOURCE_COMMIT,
        "status": "passed",
        "scenarios": [{
            "id": "J62-session-reconnect",
            "usage_ids": ["U05"],
            "case_id": "C16",
            "status": "passed",
            "duration_ms": 100,
            "metrics": {},
            "error_chains": [],
            "notes": "",
        }],
        "r10_range_audit": empty_range_audit(),
        "not_covered": [],
        "cleanup": {
            "containers_removed": True,
            "temp_secrets_removed": True,
            "table_group_isolated": True,
        },
    }


def make_error_chain() -> dict[str, str]:
    return {field: f"evidence-{index}" for index, field in enumerate(ERROR_CHAIN_FIELDS)}


class FakeCommandRunner:
    def __init__(self, namespace_labels: dict[str, str] | None = None,
                 pod_component: str | None = None) -> None:
        self.namespace_labels = namespace_labels or {}
        self.pod_component = pod_component
        self.commands: list[list[str]] = []
        self.timeouts: list[float] = []

    def run(self, command, *, timeout: float) -> CommandResult:
        self.commands.append(list(command))
        self.timeouts.append(timeout)
        if "get" in command and "namespace" in command:
            response = {"metadata": {"name": "temporary", "labels": self.namespace_labels},
                        "status": {"phase": "Active"}}
            return CommandResult(0, json.dumps(response).encode(), b"")
        if "get" in command and "pod" in command and self.pod_component is not None:
            response = {"metadata": {"labels": {"app.kubernetes.io/component": self.pod_component}}}
            return CommandResult(0, json.dumps(response).encode(), b"")
        return CommandResult(0, b"", b"")


class M6CommonTest(unittest.TestCase):
    def test_values_schema_uses_shared_references_and_array_bounds(self):
        schema = {
            "type": "object",
            "$defs": {"item": {"type": "string"}},
            "properties": {"items": {"type": "array", "maxItems": 1, "items": {"$ref": "#/$defs/item"}}},
        }
        values = {"items": ["first"]}
        self.assertEqual(values, validate_schema_document(values, schema, label="values"))
        with self.assertRaisesRegex(M6VerificationError, "invalid number of items"):
            validate_schema_document({"items": ["first", "second"]}, schema, label="values")
        with self.assertRaisesRegex(M6VerificationError, "invalid type"):
            validate_schema_document({"items": [1]}, schema, label="values")

    def test_schema_conditions_use_the_same_rule_at_root_reference_and_all_of(self) -> None:
        condition = {
            "if": {"properties": {"flag": {"const": True}}, "required": ["flag"]},
            "then": {"properties": {"value": {"minimum": 1}}, "required": ["value"]},
        }
        schemas = (
            condition,
            {"$defs": {"conditional": condition}, "$ref": "#/$defs/conditional"},
            {"allOf": [condition]},
        )
        for schema in schemas:
            with self.subTest(schema=schema):
                for valid in ({"flag": True, "value": 1}, {"flag": False, "value": 0}):
                    self.assertEqual(valid, validate_schema_document(valid, schema, label="values"))
                with self.assertRaisesRegex(M6VerificationError, "outside its allowed range"):
                    validate_schema_document({"flag": True, "value": 0}, schema, label="values")

    def test_schema_rejects_unsupported_rules_even_when_a_branch_is_not_used(self) -> None:
        unknown = {"else": {}}
        for schema in (
            {"allOf": [{"if": {"properties": {"flag": unknown}}, "then": {}}]},
            {"if": {"required": ["missing"]}, "then": unknown},
            {"anyOf": [{}, unknown]},
            {"not": unknown},
        ):
            with self.subTest(schema=schema):
                with self.assertRaisesRegex(M6VerificationError, "unsupported validation keyword"):
                    validate_schema_document({"flag": True}, schema, label="values")

    def test_schema_types_distinguish_booleans_from_numbers_and_reject_unknown_types(self) -> None:
        for kind in ("integer", "number"):
            schema = {"properties": {"value": {"type": kind}}}
            self.assertEqual({"value": 1}, validate_schema_document({"value": 1}, schema, label="values"))
            with self.assertRaisesRegex(M6VerificationError, "invalid type"):
                validate_schema_document({"value": True}, schema, label="values")
        schema = {"properties": {"value": {"type": ["integer", "unknown"]}}}
        with self.assertRaisesRegex(M6VerificationError, "unsupported type"):
            validate_schema_document({"value": 1}, schema, label="values")

    def test_safe_read_hash_and_atomic_json_permissions(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            artifact = root / "artifact.json"
            write_json_atomic(artifact, {"safe": "value"})
            self.assertEqual({"safe": "value"}, read_json_safely(artifact))
            self.assertEqual(0o600, stat.S_IMODE(artifact.stat().st_mode))
            self.assertEqual(sha256_bytes(artifact.read_bytes()), sha256_file(artifact))
            link = root / "linked.json"
            link.symlink_to(artifact)
            with self.assertRaises(M6VerificationError):
                read_bytes_safely(link)
            target_directory = root / "real-directory"
            target_directory.mkdir()
            nested = target_directory / "nested.json"
            nested.write_bytes(artifact.read_bytes())
            linked_directory = root / "linked-directory"
            linked_directory.symlink_to(target_directory, target_is_directory=True)
            with self.assertRaises(M6VerificationError):
                read_bytes_safely(linked_directory / "nested.json")
            with self.assertRaises(M6VerificationError):
                write_json_atomic(link, {"safe": "replacement"})
            with self.assertRaises(M6VerificationError):
                read_bytes_safely(artifact, max_bytes=1)

    def test_safe_read_rejects_non_regular_input_and_closes_descriptors(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "non-regular"
            os.mkfifo(path)
            script = textwrap.dedent("""
                import errno
                import os
                import sys
                from unittest.mock import patch
                from scripts.verify.m6.common import M6VerificationError, read_bytes_safely

                open_descriptor = os.open
                opened = []

                def tracked_open(*args, **kwargs):
                    descriptor = open_descriptor(*args, **kwargs)
                    opened.append(descriptor)
                    return descriptor

                with patch("scripts.verify.m6.common.os.open", side_effect=tracked_open):
                    try:
                        read_bytes_safely(sys.argv[1])
                    except M6VerificationError as error:
                        assert str(error) == "input must be a regular file"
                    else:
                        raise AssertionError("non-regular input was accepted")
                assert opened
                for descriptor in set(opened):
                    try:
                        os.fstat(descriptor)
                    except OSError as error:
                        assert error.errno == errno.EBADF
                    else:
                        raise AssertionError("file descriptor leaked")
                """)
            result = subprocess.run([sys.executable, "-c", script, str(path)], cwd=ROOT,
                                    capture_output=True, text=True, timeout=5, check=False)
            self.assertEqual(0, result.returncode, result.stderr)

    def test_duplicate_json_keys_and_sensitive_patterns_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            artifact = Path(temporary_directory) / "duplicate.json"
            artifact.write_text('{"key": 1, "key": 2}', encoding="utf-8")
            with self.assertRaises(M6VerificationError):
                read_json_safely(artifact)
        for value in (
            "-----BEGIN PRIVATE KEY-----",
            "Authorization: Bearer abcdefghijklmnop",
            "password=secret",
            '"password":"secret"',
            "/Users/example/private.txt",
            "service.cluster.internal",
        ):
            self.assertTrue(sensitive_findings(value))
        self.assertFalse(sensitive_findings("service.example"))

    def test_sensitive_json_is_not_written_or_accepted(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            artifact = Path(temporary_directory) / "evidence.json"
            with self.assertRaises(M6VerificationError):
                write_json_atomic(artifact, {"notes": "/Users/example/private"})
            self.assertFalse(artifact.exists())
        evidence = make_evidence()
        evidence["scenarios"][0]["notes"] = "/" + "Users/foo"
        with self.assertRaises(M6VerificationError):
            validate_evidence(evidence)

    def test_manifest_rejects_latest_empty_digest_and_unknown_properties(self) -> None:
        for path, value in (
            (("milvus", "image_digest"), ""),
            (("milvus", "image_digest"), "latest"),
            (("milvus", "version"), "v3.0.1:latest"),
            (("kafka", "image_digest"), "sha256:"),
        ):
            manifest = make_manifest()
            manifest[path[0]][path[1]] = value
            with self.subTest(path=path, value=value), self.assertRaises(M6VerificationError):
                validate_environment_manifest(manifest)
        manifest = make_manifest()
        manifest["unexpected"] = "value"
        with self.assertRaises(M6VerificationError):
            validate_environment_manifest(manifest)

    def test_formal_manifest_security_constraints(self) -> None:
        compliant = make_manifest()
        compliant["scope"] = "target-environment"
        self.assertIs(validate_environment_manifest(compliant), compliant)
        failures = (
            ("worktree_clean", False, None),
            ("replica_count", None, 1),
            ("tls_enabled", False, None),
            ("auth_mode", "DEV_NO_AUTH_SMOKE_ONLY", None),
            ("topology", None, "smoke-minimal"),
        )
        for field, top_value, etcd_value in failures:
            manifest = make_manifest()
            manifest["scope"] = "target-environment"
            if field in {"worktree_clean"}:
                manifest[field] = top_value
            elif field in {"replica_count", "tls_enabled", "auth_mode"}:
                manifest["etcd_hbase"][field] = etcd_value if etcd_value is not None else top_value
            else:
                manifest["milvus"][field] = etcd_value
            with self.subTest(field=field), self.assertRaises(M6VerificationError):
                validate_environment_manifest(manifest)

    def test_cluster_id_obeys_uint64_range(self) -> None:
        manifest = make_manifest()
        manifest["etcd_hbase"]["cluster_id"] = str((1 << 64) - 1)
        validate_environment_manifest(manifest)
        manifest["etcd_hbase"]["cluster_id"] = str(1 << 64)
        with self.assertRaises(M6VerificationError):
            validate_environment_manifest(manifest)

    def test_non_v301_requires_reaudit_digest(self) -> None:
        manifest = make_manifest()
        manifest["milvus"]["version"] = "v3.1.0"
        with self.assertRaises(M6VerificationError):
            validate_environment_manifest(manifest)
        manifest["j00_reaudit_report_sha256"] = "e" * 64
        self.assertIs(validate_environment_manifest(manifest), manifest)

    def test_evidence_rejects_empty_skipped_or_missing_case_scenarios(self) -> None:
        evidence = make_evidence()
        evidence["scenarios"] = []
        with self.assertRaises(M6VerificationError):
            validate_evidence(evidence)
        evidence = make_evidence()
        evidence["scenarios"][0]["status"] = "skipped"
        with self.assertRaises(M6VerificationError):
            validate_evidence(evidence)
        evidence = make_evidence()
        del evidence["scenarios"][0]["case_id"]
        with self.assertRaises(M6VerificationError):
            validate_evidence(evidence)

    def test_evidence_requires_complete_error_chain_and_sanitized_body(self) -> None:
        evidence = make_evidence()
        chain = make_error_chain()
        del chain["grpc_code"]
        evidence["scenarios"][0]["error_chains"] = [chain]
        with self.assertRaises(M6VerificationError):
            validate_evidence(evidence)

    def test_fault_evidence_requires_a_complete_error_chain(self) -> None:
        for task in ("J62", "J62.1", "J63.1", "J66.2", "J67"):
            evidence = make_evidence()
            evidence["task"] = task
            with self.subTest(task=task), self.assertRaises(M6VerificationError):
                validate_evidence(evidence)
            evidence["scenarios"][0]["error_chains"] = [make_error_chain()]
            self.assertIs(validate_evidence(evidence), evidence)
        evidence = make_evidence()
        evidence["scenarios"][0]["notes"] = "-----BEGIN PRIVATE KEY-----"
        with self.assertRaises(M6VerificationError):
            validate_evidence(evidence)

    def test_manifest_and_evidence_cannot_be_spliced_across_commits(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "manifest.json"
            write_json_atomic(path, make_manifest())
            manifest, digest = load_environment_manifest(path)
            evidence = {**make_evidence(), "source_commit": "f" * 40, "manifest_sha256": digest}
            with self.assertRaisesRegex(M6VerificationError, "source commits do not match"):
                validate_evidence(evidence, manifest=manifest, manifest_sha256=digest)

    def test_live_l3_evidence_is_bound_to_the_exact_manifest_bytes(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "manifest.json"
            original = make_manifest()
            write_json_atomic(path, original)
            manifest, digest = load_environment_manifest(path)
            evidence = {**make_evidence(), "execution_mode": "live-l3", "manifest_sha256": digest}
            self.assertEqual(sha256_file(path), digest)
            self.assertIs(validate_evidence(evidence, manifest=manifest, manifest_sha256=digest),
                          evidence)
            with self.assertRaisesRegex(M6VerificationError, "requires its environment manifest"):
                validate_evidence(evidence)
            with self.assertRaisesRegex(M6VerificationError, "manifest and its digest"):
                validate_evidence(evidence, manifest=manifest)

            for modified_bytes in (
                json.dumps(original).encode(),
                json.dumps({**original, "run_id": "m6-j61-20261218T080000Z-87654321"}).encode(),
            ):
                path.write_bytes(modified_bytes)
                changed, changed_digest = load_environment_manifest(path)
                self.assertEqual(manifest["source_commit"], changed["source_commit"])
                with self.assertRaisesRegex(M6VerificationError, "manifest digests do not match"):
                    validate_evidence(evidence, manifest=changed, manifest_sha256=changed_digest)

    def test_required_scenario_coverage_is_enforced(self) -> None:
        with self.assertRaises(M6VerificationError):
            validate_evidence(make_evidence(), required_scenarios=["missing-scenario"])

    def test_catalog_coverage_rejects_empty_skipped_and_missing_operations(self) -> None:
        coverage = {
            "schema": "m6-catalog-coverage/v1",
            "task": "J61.1",
            "source_commit": SOURCE_COMMIT,
            "coverage": [{"operation": "database-create", "case_id": "C01", "status": "passed"}],
            "not_covered": [],
        }
        with self.assertRaises(M6VerificationError):
            validate_catalog_coverage({**coverage, "coverage": []})
        with self.assertRaises(M6VerificationError):
            validate_catalog_coverage(
                {**coverage, "coverage": [{**coverage["coverage"][0], "status": "skipped"}]})
        with self.assertRaises(M6VerificationError):
            validate_catalog_coverage(coverage, required_operations=["collection-drop"])

    def test_error_chain_and_range_option_classification(self) -> None:
        chain = make_error_chain()
        self.assertEqual(chain, validate_error_chain(chain))
        del chain["client_sentinel"]
        with self.assertRaises(M6VerificationError):
            validate_error_chain(chain)
        cases = (
            ({"key": b"k"}, RangeOptionClass.EXACT_GET),
            ({"key": b"k", "range_end": b"\x00", "limit": 0}, RangeOptionClass.UNLIMITED_RANGE),
            ({"key": b"k", "range_end": b"z", "limit": 0}, RangeOptionClass.UNLIMITED_RANGE),
            ({"key": b"k", "range_end": b"\x00", "limit": 1}, RangeOptionClass.LIMITED_RANGE),
            ({"key": b"k", "range_end": b"z", "limit": 1}, RangeOptionClass.LIMITED_RANGE),
            ({"key": b"k", "count_only": True}, RangeOptionClass.EXACT_COUNT_ONLY),
            ({"key": b"k", "range_end": b"\x00", "limit": 1, "count_only": True},
             RangeOptionClass.RANGE_COUNT_ONLY_LIMIT_1),
            ({"key": b"k", "range_end": b"\x00", "limit": 2, "count_only": True},
             RangeOptionClass.RANGE_COUNT_ONLY_OTHER_REJECTED),
            ({"key": b"k", "revision": 3}, RangeOptionClass.REVISION_FILTERED_RANGE),
        )
        for options, expected in cases:
            with self.subTest(expected=expected):
                self.assertEqual(expected, classify_range_options(options))
        audit = audit_range_options([entry[0] for entry in cases])
        self.assertEqual(2, audit["unlimited_range"])
        self.assertEqual(2, audit["limited_range"])
        self.assertEqual(len(cases), sum(audit[name] for name in audit
                                         if name != "unexpected_total_count_dependency_detected"))

    def test_namespace_label_is_required_before_write_and_logs_are_bounded(self) -> None:
        runner = FakeCommandRunner()
        cluster = ClusterHandle("temporary", "local-test-context", runner)
        with self.assertRaises(M6VerificationError):
            cluster.etcd_hbase.delete_pod("pod-1")
        self.assertEqual(1, len(runner.commands))
        self.assertIn("get", runner.commands[0])

        runner = FakeCommandRunner({NAMESPACE_LABEL: "true"})
        cluster = ClusterHandle("temporary", "local-test-context", runner)
        cluster.etcd_hbase.delete_pod("pod-1")
        self.assertEqual(2, len(runner.commands))
        self.assertIn("delete", runner.commands[1])
        redacted = redact_log_bytes(
            b'password=secret /Users/person a.cluster.internal Bearer abcdefghijklmnop "password":"token"')
        self.assertNotIn("secret", redacted)
        self.assertNotIn("token", redacted)
        self.assertNotIn("/Users/", redacted)
        self.assertNotIn("cluster.internal", redacted)
        self.assertFalse(sensitive_findings(redacted))
        self.assertLessEqual(len(redact_log_bytes(b"x" * 40000).encode()), 16 << 10)
        private_key_excerpt = redact_log_bytes(b"-----BEGIN PRIVATE KEY-----private-material")
        self.assertNotIn("private-material", private_key_excerpt)

    def test_milvus_force_kill_requires_the_requested_component(self) -> None:
        runner = FakeCommandRunner({NAMESPACE_LABEL: "true"}, pod_component="proxy")
        cluster = ClusterHandle("temporary", "local-test-context", runner)
        cluster.milvus.kill_component_pod("proxy", "pod-1")
        self.assertIn("--force", runner.commands[-1])

        wrong_component_runner = FakeCommandRunner(
            {NAMESPACE_LABEL: "true"}, pod_component="mixcoord")
        wrong_component_cluster = ClusterHandle(
            "temporary", "local-test-context", wrong_component_runner)
        with self.assertRaises(M6VerificationError):
            wrong_component_cluster.milvus.kill_component_pod("proxy", "pod-1")
        self.assertFalse(any("delete" in command for command in wrong_component_runner.commands))

    def test_all_log_controls_delegate_and_reject_calls_after_close(self) -> None:
        runner = FakeCommandRunner()
        cluster = ClusterHandle("temporary", "local-test-context", runner)
        controls = (cluster.etcd_hbase, cluster.milvus, cluster.kafka)
        log = CommandResult(0, b"ready password=secret-log-marker", b"")
        with patch.object(runner, "run", return_value=log) as command:
            for control in controls:
                excerpt = control.collect_logs("pod-1", container="backend")
                self.assertIn("ready", excerpt)
                self.assertNotIn("secret-log-marker", excerpt)
                command.assert_called_with(
                    ["kubectl", "--context", "local-test-context", "--namespace", "temporary",
                     "logs", "pod-1", "--container", "backend", "--limit-bytes=131072"],
                    timeout=60.0,
                )
            self.assertEqual(3, command.call_count)
            cluster.close()
            for control in controls:
                with self.assertRaisesRegex(M6VerificationError, "closed"):
                    control.collect_logs("pod-1")
            self.assertEqual(3, command.call_count)

    def test_subprocess_runner_keeps_bounded_head_and_tail(self) -> None:
        runner = SubprocessCommandRunner(max_output_bytes=1024)
        small = runner.run([sys.executable, "-c", "print('ready')"], timeout=2)
        self.assertEqual(b"ready\n", small.stdout)
        self.assertFalse(small.truncated)
        large = runner.run(
            [sys.executable, "-c",
             "import sys; sys.stdout.write('x' * 131072 + 'out-end'); "
             "sys.stderr.write('y' * 131072 + 'err-end')"],
            timeout=2,
        )
        self.assertTrue(large.truncated)
        self.assertLessEqual(len(large.stdout), 1024)
        self.assertLessEqual(len(large.stderr), 1024)
        self.assertIn(b"output truncated", large.stdout)
        self.assertIn(b"output truncated", large.stderr)
        self.assertTrue(large.stdout.endswith(b"out-end"))
        self.assertTrue(large.stderr.endswith(b"err-end"))

    def test_subprocess_timeout_terminates_descendants_holding_the_pipe(self) -> None:
        runner = SubprocessCommandRunner(max_output_bytes=1024)
        script = (
            "import subprocess, sys, time; "
            "subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)']); "
            "print('started', flush=True); time.sleep(30)"
        )
        started = time.monotonic()
        with self.assertRaisesRegex(M6VerificationError, "deadline"):
            runner.run([sys.executable, "-c", script], timeout=0.2)
        self.assertLess(time.monotonic() - started, 2.0)

    def test_subprocess_interrupt_terminates_its_process_group(self) -> None:
        runner = SubprocessCommandRunner(max_output_bytes=1024)
        real_popen = subprocess.Popen
        first_wait = True

        def start_then_interrupt(*args, **kwargs):
            nonlocal first_wait
            process = real_popen(*args, **kwargs)
            original_wait = process.wait

            def interrupt_once(timeout=None):
                nonlocal first_wait
                if first_wait:
                    first_wait = False
                    raise KeyboardInterrupt()
                return original_wait(timeout=timeout)

            process.wait = interrupt_once
            return process

        started = time.monotonic()
        with patch("scripts.verify.m6.orchestrator.subprocess.Popen",
                   side_effect=start_then_interrupt):
            with self.assertRaises(KeyboardInterrupt) as interrupted:
                runner.run(
                    [sys.executable, "-c", "import os, time; os.close(1); os.close(2); time.sleep(30)"],
                    timeout=10,
                )
        self.assertLess(time.monotonic() - started, 2.0)
        self.assertTrue(any("terminated" in note for note in interrupted.exception.__notes__))

    @unittest.skipUnless(os.name == "posix", "requires POSIX process sessions")
    def test_subprocess_settlement_is_bounded_with_detached_pipe_holder(self) -> None:
        driver = textwrap.dedent("""
            import signal
            import sys
            from pathlib import Path

            from scripts.verify.m6.common import M6VerificationError
            from scripts.verify.m6.orchestrator import SubprocessCommandRunner

            marker = Path(sys.argv[1])
            command = (
                "import subprocess, sys, time; from pathlib import Path; "
                "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(40)'], "
                "start_new_session=True); "
                "marker = Path(sys.argv[1]); temporary = marker.with_suffix('.new'); "
                "temporary.write_text(str(child.pid)); temporary.replace(marker); time.sleep(40)"
            )
            interrupt = sys.argv[2] == "interrupt"

            def interrupt_after_spawn(signum, frame):
                if marker.exists():
                    signal.setitimer(signal.ITIMER_REAL, 0)
                    raise KeyboardInterrupt()

            if interrupt:
                signal.signal(signal.SIGALRM, interrupt_after_spawn)
                signal.setitimer(signal.ITIMER_REAL, 0.05, 0.05)
            try:
                SubprocessCommandRunner().run([sys.executable, "-c", command, str(marker)], timeout=2)
            except KeyboardInterrupt:
                assert interrupt
            except M6VerificationError as error:
                assert not interrupt and "deadline" in str(error)
            else:
                raise AssertionError("command unexpectedly completed")
            finally:
                signal.setitimer(signal.ITIMER_REAL, 0)
            assert marker.exists()
        """)
        for mode in ("timeout", "interrupt"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as directory:
                marker = Path(directory) / "detached.pid"
                try:
                    result = subprocess.run(
                        [sys.executable, "-B", "-c", driver, str(marker), mode],
                        cwd=ROOT, capture_output=True, timeout=8, check=False,
                    )
                    self.assertEqual(0, result.returncode, result.stderr.decode(errors="replace"))
                finally:
                    if marker.exists():
                        try:
                            os.kill(int(marker.read_text()), signal.SIGKILL)
                        except ProcessLookupError:
                            pass

    def test_helm_deployment_is_removed_from_finally_cleanup(self) -> None:
        runner = FakeCommandRunner({NAMESPACE_LABEL: "true"})
        cluster = ClusterHandle("temporary", "local-test-context", runner)
        with self.assertRaises(AttributeError):
            cluster.namespace = "other"
        with self.assertRaises(AttributeError):
            cluster.context = "other-context"
        with tempfile.TemporaryDirectory() as temporary_directory:
            chart = Path(temporary_directory) / "chart.tgz"
            values = Path(temporary_directory) / "values.yaml"
            chart.write_bytes(b"chart")
            values.write_text("replicaCount: 1\n", encoding="utf-8")
            with self.assertRaisesRegex(RuntimeError, "scenario failed"):
                with cluster:
                    cluster.install_helm_release("m6-run", chart, values)
                    raise RuntimeError("scenario failed")
        self.assertEqual(["helm-release"], cluster.cleanup_record["actions"])
        self.assertEqual([], cluster.cleanup_record["errors"])
        self.assertTrue(cluster.cleanup_record["completed"])
        self.assertTrue(any("uninstall" in command for command in runner.commands))

    def test_helm_preflight_and_uninstall_share_the_cleanup_deadline(self) -> None:
        for preflight_seconds in (0.75, 1.25):
            with self.subTest(preflight_seconds=preflight_seconds), tempfile.TemporaryDirectory() as directory:
                chart = Path(directory) / "chart.tgz"
                values = Path(directory) / "values.yaml"
                chart.write_bytes(b"chart")
                values.write_text("replicaCount: 1\n", encoding="utf-8")
                runner = FakeCommandRunner({NAMESPACE_LABEL: "true"})
                cluster = ClusterHandle("temporary", "local-test-context", runner)
                cluster.install_helm_release("m6-run", chart, values)

                now = 10.0
                run = runner.run

                def consume_preflight_time(command, *, timeout):
                    nonlocal now
                    if "get" in command and "namespace" in command:
                        now += preflight_seconds
                    return run(command, timeout=timeout)

                with patch.object(runner, "run", side_effect=consume_preflight_time), \
                     patch("scripts.verify.m6.orchestrator.time.monotonic", side_effect=lambda: now):
                    cleanup = cluster.close(cleanup_timeout=1.0)
                if preflight_seconds < 1.0:
                    self.assertEqual([1.0, 0.25], runner.timeouts[-2:])
                    self.assertIn("uninstall", runner.commands[-1])
                    self.assertTrue(cleanup["completed"])
                else:
                    self.assertEqual(1.0, runner.timeouts[-1])
                    self.assertFalse(any("uninstall" in command for command in runner.commands))
                    self.assertEqual(["helm-release"], cleanup["errors"])

    def test_helm_rejects_symlink_inputs_before_running_any_command(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            chart = root / "chart.tgz"
            values = root / "values.yaml"
            chart.write_bytes(b"chart")
            values.write_text("replicaCount: 1\n", encoding="utf-8")
            chart_directory = root / "chart"
            chart_directory.mkdir()
            (chart_directory / "Chart.yaml").write_text("name: test\n", encoding="utf-8")
            chart_link = root / "chart-link.tgz"
            chart_link.symlink_to(chart)
            directory_link = root / "chart-link"
            directory_link.symlink_to(chart_directory, target_is_directory=True)
            values_link = root / "values-link.yaml"
            values_link.symlink_to(values)
            runner = FakeCommandRunner({NAMESPACE_LABEL: "true"})
            cluster = ClusterHandle("temporary", "local-test-context", runner)
            for chart_path, values_path in (
                (chart_link, values), (directory_link, values), (chart, values_link),
                (directory_link / "Chart.yaml", values), (chart, directory_link / ".." / values.name),
            ):
                with self.subTest(chart=chart_path.name, values=values_path.name):
                    with self.assertRaisesRegex(M6VerificationError, "symbolic link"):
                        cluster.install_helm_release("m6-run", chart_path, values_path)
            self.assertEqual([], runner.commands)

    def test_cleanup_failure_fails_a_successful_context(self) -> None:
        runner = FakeCommandRunner({NAMESPACE_LABEL: "true"})
        cluster = ClusterHandle("temporary", "local-test-context", runner)

        def fail_cleanup(remaining_seconds: float) -> None:
            raise RuntimeError("cleanup failure")

        with self.assertRaises(M6VerificationError):
            with cluster:
                cluster.register_cleanup("test-cleanup", fail_cleanup)
        self.assertFalse(cluster.cleanup_record["completed"])
        self.assertEqual(["test-cleanup"], cluster.cleanup_record["errors"])

    def test_closed_cluster_handle_rejects_later_writes(self) -> None:
        runner = FakeCommandRunner({NAMESPACE_LABEL: "true"})
        cluster = ClusterHandle("temporary", "local-test-context", runner)
        cluster.close()
        with self.assertRaises(M6VerificationError):
            cluster.etcd_hbase.delete_pod("pod-1")
        self.assertEqual([], runner.commands)


if __name__ == "__main__":
    unittest.main()
