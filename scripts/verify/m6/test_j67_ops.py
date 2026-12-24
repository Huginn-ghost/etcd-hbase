"""Offline contract tests for J67's Milvus and etcdctl operations matrix."""

from __future__ import annotations

import errno
import json
import re
import secrets
import subprocess
import sys
import unittest
from argparse import Namespace
from pathlib import Path
from unittest.mock import call, patch

from scripts.verify.m6 import j67_ops

ROOT = Path(__file__).resolve().parents[3]
JAVA_SOURCE = ROOT / "server/src/main/java/io/etcdhbase/server/commit/M3MaintenanceStatusReader.java"
CASE_FILE = ROOT / "testkit/cases/m6/J67.json"
ETCDCTL_GO_MOD = ROOT / "testkit/etcdctl/go.mod"


def status_document(
    *,
    errors: list[str] | None = None,
    leader: int = 17,
    cluster_id: int = 11,
    member_id: int = 22,
    raft_term: int = 0,
    raft_index: int = 0,
    is_learner: bool = False,
) -> list[dict[str, object]]:
    return [
        {
            "Endpoint": "localhost:2379",
            "Status": {
                "header": {"cluster_id": cluster_id, "member_id": member_id},
                "leader": leader,
                "raftTerm": raft_term,
                "raftIndex": raft_index,
                "isLearner": is_learner,
                "errors": errors if errors is not None else [j67_ops.ALLOWED_STATUS_ERROR],
            },
        }
    ]


def healthcheck_events(
    get_status: str = "OK",
    alarms: list[object] | None = None,
    *,
    key_exists: bool = False,
    member_id: int = 22,
    tls: bool = True,
    authenticated: bool = True,
) -> list[dict[str, object]]:
    scheme = "https" if tls else "http"
    return [
        {
            "operation": "MemberList",
            "timeout_seconds": 3,
            "status": "OK",
            "members": [{"id": member_id, "client_urls": [f"{scheme}://member:2379"]}],
        },
        {
            "operation": "NewClient",
            "member_id": member_id,
            "probe_timeout_seconds": 3,
            "tls": tls,
            "auth": authenticated,
        },
        {
            "operation": "Get",
            "member_id": member_id,
            "key": "health",
            "status": get_status,
            "key_exists": key_exists if get_status == "OK" else None,
        },
        {
            "operation": "AlarmList",
            "member_id": member_id,
            "status": "OK",
            "catalog_available": True,
            "alarms": alarms or [],
        },
    ]


class MaintenanceStatusClassificationTest(unittest.TestCase):
    def test_source_errors_add_literals_are_classified_exactly(self) -> None:
        java_source = JAVA_SOURCE.read_text(encoding="utf-8")
        literal_pattern = r'"((?:\\.|[^"\\])*)"'
        direct_literals = re.findall(r'errors\.add\(' + literal_pattern + r'\)', java_source)
        switch_additions = re.findall(r"errors\.add\(switch\b(.*?)\}\);", java_source, flags=re.DOTALL)
        switch_literals = [
            literal
            for addition in switch_additions
            for literal in re.findall(r"case\s+\w+\s*->\s*" + literal_pattern, addition)
        ]
        source_literals = set(direct_literals + switch_literals)

        self.assertEqual(j67_ops.KNOWN_STATUS_ERRORS, source_literals)
        self.assertEqual(len(j67_ops.KNOWN_STATUS_ERRORS), 8)
        self.assertEqual(len(j67_ops.REAL_STATUS_ERRORS), 7)

    def test_only_raft_capability_notice_is_accepted(self) -> None:
        statuses = j67_ops.validate_endpoint_status(
            status_document(errors=[j67_ops.ALLOWED_STATUS_ERROR]), mode="ready"
        )
        self.assertEqual(statuses[0]["raftTerm"], 0)
        self.assertEqual(statuses[0]["raftIndex"], 0)

    def test_omitted_zero_raft_fields_follow_pinned_etcdctl_json_defaults(self) -> None:
        document = status_document()
        status = document[0]["Status"]
        del status["raftTerm"]
        del status["raftIndex"]
        del status["isLearner"]
        summary = j67_ops.validate_endpoint_status(document, mode="ready")[0]
        self.assertNotIn("raftTerm", summary)
        self.assertNotIn("raftIndex", summary)
        self.assertNotIn("isLearner", summary)

    def test_each_real_status_error_fails_closed(self) -> None:
        for error in sorted(j67_ops.REAL_STATUS_ERRORS):
            with self.subTest(error=error), self.assertRaises(j67_ops.J67Error):
                j67_ops.validate_endpoint_status(
                    status_document(errors=[j67_ops.ALLOWED_STATUS_ERROR, error]), mode="status"
                )

    def test_unknown_status_error_fails_closed(self) -> None:
        with self.assertRaises(j67_ops.J67Error):
            j67_ops.validate_endpoint_status(
                status_document(
                    errors=[j67_ops.ALLOWED_STATUS_ERROR, "future error text"]
                ),
                mode="status",
            )

    def test_missing_non_raft_disclosure_fails_closed(self) -> None:
        with self.assertRaises(j67_ops.J67Error):
            j67_ops.validate_endpoint_status(status_document(errors=[]), mode="status")

    def test_readiness_requires_nonzero_leader_but_status_mode_does_not(self) -> None:
        document = status_document(leader=0)
        self.assertEqual(j67_ops.validate_endpoint_status(document, mode="status")[0]["leader"], 0)
        with self.assertRaises(j67_ops.J67Error):
            j67_ops.validate_endpoint_status(document, mode="ready")

    def test_status_mode_accepts_omitted_zero_leader_but_ready_does_not(self) -> None:
        document = status_document()
        del document[0]["Status"]["leader"]
        self.assertEqual(j67_ops.validate_endpoint_status(document, mode="status")[0]["leader"], 0)
        with self.assertRaises(j67_ops.J67Error):
            j67_ops.validate_endpoint_status(document, mode="ready")

    def test_status_rejects_zero_identity_nonzero_raft_and_learner(self) -> None:
        variants = (
            status_document(cluster_id=0),
            status_document(member_id=0),
            status_document(raft_term=1),
            status_document(raft_index=1),
            status_document(is_learner=True),
        )
        for document in variants:
            with self.subTest(document=document), self.assertRaises(j67_ops.J67Error):
                j67_ops.validate_endpoint_status(document, mode="status")


class MemberUrlValidationTest(unittest.TestCase):
    def test_client_urls_must_be_nonempty_and_match_tls(self) -> None:
        valid_tls = {"members": [{"ID": 22, "clientURLs": ["https://member:2379"]}]}
        valid_plain = {"members": [{"ID": 22, "clientURLs": ["http://member:2379"]}]}
        self.assertEqual(len(j67_ops.validate_member_list(valid_tls, tls_enabled=True)), 1)
        self.assertEqual(len(j67_ops.validate_member_list(valid_plain, tls_enabled=False)), 1)
        validated_members = j67_ops.validate_member_list(valid_tls, tls_enabled=True)
        self.assertNotIn("member", json.dumps(validated_members))
        invalid_documents = (
            {"members": []},
            {"members": [{"ID": 22, "clientURLs": []}]},
            {"members": [{"ID": 22, "clientURLs": [""]}]},
        )
        for document in invalid_documents:
            with self.subTest(document=document), self.assertRaises(j67_ops.J67Error):
                j67_ops.validate_member_list(document, tls_enabled=True)
        with self.assertRaises(j67_ops.J67Error):
            j67_ops.validate_member_list(valid_plain, tls_enabled=True)


class MilvusHealthCheckContractTest(unittest.TestCase):
    def test_healthcheck_order_and_get_health_outcomes(self) -> None:
        for outcome, key_exists in (("OK", False), ("OK", True), ("PERMISSION_DENIED", False)):
            with self.subTest(outcome=outcome):
                j67_ops.validate_healthcheck_trace(
                    healthcheck_events(get_status=outcome, key_exists=key_exists)
                )

    def test_get_not_found_rpc_is_not_confused_with_an_absent_key(self) -> None:
        with self.assertRaises(j67_ops.J67Error):
            j67_ops.validate_healthcheck_trace(healthcheck_events(get_status="NOT_FOUND"))

    def test_healthcheck_rejects_unauthenticated_and_alarm_failures(self) -> None:
        unavailable_alarm = healthcheck_events()
        unavailable_alarm[3]["status"] = "UNAVAILABLE"
        empty_catalog = healthcheck_events()
        empty_catalog[3]["catalog_available"] = False
        invalid_traces = (
            healthcheck_events(get_status="UNAUTHENTICATED"),
            healthcheck_events(alarms=[{"alarm": "NOSPACE"}]),
            healthcheck_events(alarms=[{"alarm": "CORRUPT"}]),
            healthcheck_events(authenticated=False),
            healthcheck_events(tls=True)[:1]
            + [{**healthcheck_events()[1], "tls": False}]
            + healthcheck_events()[2:],
            unavailable_alarm,
            empty_catalog,
        )
        for events in invalid_traces:
            with self.subTest(events=events), self.assertRaises(j67_ops.J67Error):
                j67_ops.validate_healthcheck_trace(events)

    def test_healthcheck_rejects_wrong_order_and_timeout(self) -> None:
        events = healthcheck_events()
        events[0]["timeout_seconds"] = 4
        with self.assertRaises(j67_ops.J67Error):
            j67_ops.validate_healthcheck_trace(events)
        events = healthcheck_events()
        events[1]["probe_timeout_seconds"] = 4
        with self.assertRaises(j67_ops.J67Error):
            j67_ops.validate_healthcheck_trace(events)
        events = healthcheck_events()
        events[2], events[3] = events[3], events[2]
        with self.assertRaises(j67_ops.J67Error):
            j67_ops.validate_healthcheck_trace(events)

    def test_healthcheck_accepts_interleaved_member_calls(self) -> None:
        events = healthcheck_events()
        events[0]["members"].append({"id": 23, "client_urls": ["https://second:2379"]})
        events.extend(
            [
                {
                    "operation": "NewClient",
                    "member_id": 23,
                    "probe_timeout_seconds": 3,
                    "tls": True,
                    "auth": True,
                },
                {"operation": "Get", "member_id": 23, "key": "health", "status": "OK", "key_exists": True},
                {
                    "operation": "AlarmList",
                    "member_id": 23,
                    "status": "OK",
                    "catalog_available": True,
                    "alarms": [],
                },
            ]
        )
        j67_ops.validate_healthcheck_trace([events[index] for index in (0, 4, 1, 2, 5, 6, 3)])
        for invalid_indices in ((0, 4, 1, 2, 6, 5, 3), (0, 4, 1, 2, 5, 6), (0, 4, 1, 2, 5, 6, 3, 3)):
            with self.assertRaises(j67_ops.J67Error):
                j67_ops.validate_healthcheck_trace([events[index] for index in invalid_indices])

    def test_empty_and_unavailable_member_directories_fail(self) -> None:
        unavailable = healthcheck_events()[0]
        unavailable["status"] = "UNAVAILABLE"
        empty = healthcheck_events()[0]
        empty["members"] = []
        duplicate = healthcheck_events()[0]
        duplicate["members"] += duplicate["members"]
        for response in (unavailable, empty, duplicate):
            with self.subTest(response=response), self.assertRaises(j67_ops.J67Error):
                j67_ops.validate_healthcheck_trace([response])

    def test_auth_disabled_is_an_explicit_profile(self) -> None:
        j67_ops.validate_healthcheck_trace(healthcheck_events(tls=False, authenticated=False), auth=False)


class EtcdctlMatrixTest(unittest.TestCase):
    def test_healthcheck_requires_the_pinned_etcdctl_binary_version(self) -> None:
        with patch.object(
            j67_ops,
            "_run_etcdctl",
            return_value=(0, "etcdctl version: 3.5.23\nAPI version: 3.5\n"),
        ) as run:
            j67_ops._require_etcdctl_version("/usr/local/bin/etcdctl", timeout=5)
        run.assert_called_once_with(
            ["/usr/local/bin/etcdctl", "version"], timeout=5, password=None
        )

        for result in (
            (0, "etcdctl version: 3.5.22\nAPI version: 3.5\n"),
            (1, "etcdctl version: 3.5.23\n"),
            (0, "server version: 3.5.23\n"),
        ):
            with self.subTest(result=result), patch.object(
                j67_ops, "_run_etcdctl", return_value=result
            ):
                with self.assertRaisesRegex(j67_ops.J67EnvironmentError, "v3.5.23"):
                    j67_ops._require_etcdctl_version("/usr/local/bin/etcdctl", timeout=5)

    def test_healthcheck_script_syntax(self) -> None:
        subprocess.run(["bash", "-n", str(ROOT / "scripts/ops/etcd-hbase-healthcheck.sh")],
                       check=True, timeout=5)

    def test_case_file_matches_the_locked_v3523_matrix(self) -> None:
        case = json.loads(CASE_FILE.read_text(encoding="utf-8"))
        self.assertEqual(case["etcdctl_version"], "v3.5.23")
        self.assertEqual(
            case["healthcheck"]["ordered_calls"],
            ["MemberList", "NewClient", "Get(health)", "AlarmList"],
        )
        self.assertEqual(set(case["etcdctl"]["supported"]), j67_ops.SUPPORTED_ETCDCTL_COMMANDS)
        self.assertEqual(
            set(case["etcdctl"]["must_return_unimplemented"]),
            j67_ops.UNIMPLEMENTED_ETCDCTL_COMMANDS,
        )

    def test_etcdctl_module_is_pinned_to_v3523(self) -> None:
        go_mod = ETCDCTL_GO_MOD.read_text(encoding="utf-8")
        self.assertRegex(go_mod, r"go\.etcd\.io/etcd/etcdctl/v3\s+v3\.5\.23\b")

    def test_supported_commands_must_succeed(self) -> None:
        for command in j67_ops.SUPPORTED_ETCDCTL_COMMANDS:
            with self.subTest(command=command):
                j67_ops.validate_command_result(command, 0, "ok")
                with self.assertRaises(j67_ops.J67Error):
                    j67_ops.validate_command_result(command, 1, "UNAVAILABLE")

    def test_full_command_matrix_rejects_missing_results(self) -> None:
        results = {command: (0, "ok") for command in j67_ops.SUPPORTED_ETCDCTL_COMMANDS}
        results.update(
            {
                command: (1, "rpc error: code = Unimplemented")
                for command in j67_ops.UNIMPLEMENTED_ETCDCTL_COMMANDS
            }
        )
        j67_ops.validate_command_matrix(results)
        del results["put"]
        with self.assertRaises(j67_ops.J67Error):
            j67_ops.validate_command_matrix(results)

    def test_refused_commands_must_return_unimplemented(self) -> None:
        for command in j67_ops.UNIMPLEMENTED_ETCDCTL_COMMANDS:
            with self.subTest(command=command):
                j67_ops.validate_command_result(command, 1, "rpc error: code = Unimplemented desc = unsupported")
                with self.assertRaises(j67_ops.J67Error):
                    j67_ops.validate_command_result(command, 0, "success")
                with self.assertRaises(j67_ops.J67Error):
                    j67_ops.validate_command_result(command, 1, "permission denied")

    def test_password_is_never_added_to_etcdctl_arguments(self) -> None:
        options = Namespace(
            etcdctl_bin="etcdctl",
            endpoints="https://member:2379",
            timeout=5,
            cacert="ca.pem",
            cert="client.pem",
            key="client-key.pem",
            user="operator",
        )
        arguments = j67_ops._base_etcdctl_arguments(options)
        self.assertIn("--user=operator", arguments)
        self.assertFalse(any("secret" in argument for argument in arguments))

    def test_password_prompt_keeps_password_out_of_argv_and_output(self) -> None:
        password = secrets.token_urlsafe(16)
        child_script = (
            "import sys; print('Password: ', end='', flush=True); "
            "sys.stdin.readline(); print('{\"value\": \"' + 'x' * 8192 + '\"}')"
        )
        returncode, output = j67_ops._run_with_password_prompt(
            [sys.executable, "-c", child_script], timeout=5, password=password
        )

        self.assertEqual(returncode, 0)
        self.assertNotIn(password, output)
        self.assertEqual(json.loads(output), {"value": "x" * 8192})

    def test_password_prompt_drains_json_after_child_exit(self) -> None:
        expected = {"members": ["x" * 8192]}
        payload = json.dumps(expected).encode()
        for end in (b"", OSError(errno.EIO, "PTY hangup")):
            with (
                self.subTest(end=end),
                patch.object(j67_ops.pty, "fork", return_value=(123, 42)),
                patch.object(j67_ops.select, "select", return_value=([42], [], [])),
                patch.object(j67_ops.os, "read", side_effect=[
                    b"Password: ", payload[:4096], payload[4096:8192], payload[8192:], end,
                ]),
                patch.object(j67_ops.os, "waitpid", side_effect=[(0, 0), (123, 0)]) as wait,
                patch.object(j67_ops.os, "close") as close,
                patch.object(j67_ops.os, "kill") as kill,
                patch.object(j67_ops, "_write_terminal") as write,
            ):
                code, output = j67_ops._run_with_password_prompt(
                    ["etcdctl"], timeout=5, password="test-password"
                )
                self.assertEqual(j67_ops._decode_json_output("member list", code, output), expected)
                self.assertEqual(wait.call_count, 2)
                write.assert_called_once_with(42, b"test-password\n")
                close.assert_called_once_with(42)
                kill.assert_not_called()

    def test_password_prompt_bounds_output_after_child_exit(self) -> None:
        with (
            patch.object(j67_ops.pty, "fork", return_value=(123, 42)),
            patch.object(j67_ops.select, "select", return_value=([42], [], [])),
            patch.object(j67_ops.os, "read", side_effect=[b"Password: "] + [b"x" * 4096] * 256),
            patch.object(j67_ops.os, "waitpid", return_value=(123, 0)) as wait,
            patch.object(j67_ops.os, "close") as close,
            patch.object(j67_ops.os, "kill") as kill,
            patch.object(j67_ops, "_write_terminal"),
        ):
            with self.assertRaisesRegex(j67_ops.J67Error, "size limit"):
                j67_ops._run_with_password_prompt(["etcdctl"], timeout=5, password="test-password")
            wait.assert_called_once_with(123, j67_ops.os.WNOHANG)
            close.assert_called_once_with(42)
            kill.assert_not_called()

    def test_password_prompt_reaps_child_when_terminal_drain_times_out(self) -> None:
        with (
            patch.object(j67_ops.pty, "fork", return_value=(123, 42)),
            patch.object(j67_ops.time, "monotonic", side_effect=[0, 0, 2]),
            patch.object(j67_ops.time, "sleep"),
            patch.object(j67_ops.select, "select", return_value=([], [], [])),
            patch.object(j67_ops.os, "waitpid", side_effect=[(0, 0), (0, 0), (123, 9)]) as wait,
            patch.object(j67_ops.os, "close") as close,
            patch.object(j67_ops.os, "kill") as kill,
        ):
            with self.assertRaises(TimeoutError):
                j67_ops._run_with_password_prompt(["etcdctl"], timeout=1, password="test-password")
            self.assertEqual(kill.call_args_list, [
                call(123, j67_ops.signal.SIGTERM), call(123, j67_ops.signal.SIGKILL),
            ])
            self.assertEqual(wait.call_args, call(123, 0))
            close.assert_called_once_with(42)


if __name__ == "__main__":
    unittest.main()
