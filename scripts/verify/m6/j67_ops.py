"""J67 operational contracts and secure etcdctl readiness probing."""

from __future__ import annotations

import argparse
import errno
import json
import math
import os
import pty
import re
import select
import shutil
import signal
import subprocess
import sys
import time
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))
from scripts.verify.m6.common import write_json_atomic

ALLOWED_STATUS_ERROR = "Raft metrics unavailable: this service does not use Raft"
REAL_STATUS_ERRORS = frozenset(
    {
        "NOSPACE alarm active",
        "CORRUPT alarm active",
        "current commit owner unavailable",
        "current commit owner member mapping unavailable",
        "table-group size metrics unavailable",
        "maintenance alarm catalog unavailable",
        "application build version unavailable",
    }
)
KNOWN_STATUS_ERRORS = REAL_STATUS_ERRORS | {ALLOWED_STATUS_ERROR}

SUPPORTED_ETCDCTL_COMMANDS = frozenset(
    {
        "endpoint health",
        "endpoint status -w json",
        "member list -w json",
        "alarm list -w json",
        "put",
        "get",
        "del",
        "watch",
        "lease grant",
        "lease list",
        "lease timetolive",
        "lease revoke",
        "compact",
    }
)
UNIMPLEMENTED_ETCDCTL_COMMANDS = frozenset(
    {
        "member add",
        "member remove",
        "member update",
        "member promote",
        "alarm disarm",
        "snapshot save",
        "defrag",
        "endpoint hashkv",
        "move-leader",
    }
)

HEALTHCHECK_STEPS = ("MemberList", "NewClient", "Get(health)", "AlarmList")
HEALTHCHECK_TIMEOUT_SECONDS = 3
ETCDCTL_VERSION = "3.5.23"
_MISSING = object()


class J67Error(ValueError):
    """A J67 input or operational contract failed closed."""


class J67EnvironmentError(J67Error):
    """A required local tool, credential, or external service is unavailable."""


class _SafeArgumentParser(argparse.ArgumentParser):
    def error(self, message: str) -> None:
        del message
        self.print_usage(sys.stderr)
        self.exit(2, "J67: invalid arguments\n")


def _required_mapping(value: Any, name: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise J67Error(f"{name} must be an object")
    return value


def _read_field(value: Mapping[str, Any], lower_camel: str, upper_camel: str) -> Any:
    if lower_camel in value:
        return value[lower_camel]
    return value.get(upper_camel)


def _optional_field(value: Mapping[str, Any], lower_camel: str, upper_camel: str) -> Any:
    if lower_camel in value:
        return value[lower_camel]
    if upper_camel in value:
        return value[upper_camel]
    return _MISSING


def _positive_integer(value: Any, name: str) -> int:
    if isinstance(value, str) and value.isdecimal():
        value = int(value)
    if type(value) is not int or value <= 0:
        raise J67Error(f"{name} must be a nonzero integer")
    return value


def _zero_integer(value: Any, name: str) -> None:
    # etcdctl v3.5.23 uses encoding/json with omitempty for protobuf zero values.
    # An omitted raft counter therefore represents the protocol's zero default.
    if value is _MISSING:
        return
    if isinstance(value, str) and value.isdecimal():
        value = int(value)
    if type(value) is not int or value != 0:
        raise J67Error(f"{name} must be zero for a non-Raft service")


def _nonnegative_integer(value: Any, name: str) -> int:
    if isinstance(value, str) and value.isdecimal():
        value = int(value)
    if type(value) is not int or value < 0:
        raise J67Error(f"{name} must be a nonnegative integer")
    return value


def _status_entries(document: Any) -> list[Mapping[str, Any]]:
    if not isinstance(document, list) or not document:
        raise J67Error("endpoint status must contain at least one endpoint")

    entries: list[Mapping[str, Any]] = []
    for endpoint in document:
        endpoint_object = _required_mapping(endpoint, "endpoint status entry")
        status = _read_field(endpoint_object, "status", "Status")
        entries.append(_required_mapping(status, "endpoint status payload"))
    return entries


def _status_identity(status: Mapping[str, Any], *, require_leader: bool) -> dict[str, int]:
    header = _required_mapping(_read_field(status, "header", "Header"), "status header")
    leader = _optional_field(status, "leader", "Leader")
    if require_leader:
        leader = _positive_integer(leader, "leader")
    else:
        leader = 0 if leader is _MISSING else _nonnegative_integer(leader, "leader")
    return {
        "cluster_id": _positive_integer(_read_field(header, "cluster_id", "ClusterId"), "cluster_id"),
        "member_id": _positive_integer(_read_field(header, "member_id", "MemberId"), "member_id"),
        "leader": leader,
    }


def _non_raft_projection(status: Mapping[str, Any]) -> dict[str, int | bool]:
    projection = {}
    for field in ("raftTerm", "raftIndex", "raftAppliedIndex"):
        value = _optional_field(status, field, field[0].upper() + field[1:])
        _zero_integer(value, field)
        if value is not _MISSING:
            projection[field] = 0
    is_learner = _optional_field(status, "isLearner", "IsLearner")
    if is_learner is not _MISSING:
        if is_learner is not False:
            raise J67Error("isLearner must be false")
        projection["isLearner"] = False
    return projection


def _status_errors(status: Mapping[str, Any]) -> list[str]:
    errors = _read_field(status, "errors", "Errors")
    if not isinstance(errors, list) or any(not isinstance(error, str) for error in errors):
        raise J67Error("Status.errors must be a string array")
    if len(errors) != len(set(errors)):
        raise J67Error("Status.errors must not contain duplicate text")
    if ALLOWED_STATUS_ERROR not in errors:
        raise J67Error("Status.errors is missing the non-Raft capability disclosure")
    if set(errors) - {ALLOWED_STATUS_ERROR}:
        raise J67Error("Status.errors contains an operational failure or unknown text")
    return list(errors)


def _validate_status_payload(status: Mapping[str, Any], *, require_leader: bool) -> dict[str, Any]:
    return {
        **_status_identity(status, require_leader=require_leader),
        **_non_raft_projection(status),
        "errors": _status_errors(status),
        **{field: status[field] for field in ("version", "dbSize", "dbSizeInUse") if field in status},
    }


def validate_endpoint_status(document: Any, *, mode: str) -> list[dict[str, Any]]:
    """Validate etcdctl endpoint status JSON without inventing Raft values."""
    if mode not in {"ready", "status"}:
        raise J67Error("mode must be ready or status")
    return [
        _validate_status_payload(status, require_leader=mode == "ready")
        for status in _status_entries(document)
    ]


def _member_client_urls(member: Mapping[str, Any]) -> list[str]:
    urls = member.get("clientURLs", member.get("ClientURLs", member.get("clientURLS")))
    if not isinstance(urls, list) or not urls:
        raise J67Error("every member must advertise at least one ClientURL")
    if any(not isinstance(url, str) or not url.strip() for url in urls):
        raise J67Error("member ClientURLs must not be empty")
    return urls


def _client_url_scheme(url: str) -> str:
    try:
        parsed = urlsplit(url)
        port = parsed.port
    except ValueError as error:
        raise J67Error("member ClientURL is invalid") from error
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise J67Error("member ClientURL is invalid")
    if port is not None and not 1 <= port <= 65535:
        raise J67Error("member ClientURL port is invalid")
    if parsed.username or parsed.password or parsed.path or parsed.query or parsed.fragment:
        raise J67Error("member ClientURL contains unsupported components")
    return parsed.scheme


def validate_member_list(document: Any, *, tls_enabled: bool) -> list[dict[str, Any]]:
    """Require a nonempty member directory whose URLs match the transport."""
    root = _required_mapping(document, "member list")
    members = _read_field(root, "members", "Members")
    if not isinstance(members, list) or not members:
        raise J67Error("member list must contain at least one member")

    expected_scheme = "https" if tls_enabled else "http"
    checked_members = []
    member_ids: set[int] = set()
    for member in members:
        member_object = _required_mapping(member, "member")
        member_id = _positive_integer(_read_field(member_object, "ID", "Id"), "member ID")
        if member_id in member_ids:
            raise J67Error("member list contains a duplicate member ID")
        member_ids.add(member_id)
        client_urls = _member_client_urls(member_object)
        if any(_client_url_scheme(url) != expected_scheme for url in client_urls):
            raise J67Error("member ClientURL scheme does not match the configured TLS mode")
        checked_members.append(
            {"id": member_id, "client_url_count": len(client_urls), "scheme": expected_scheme}
        )
    return checked_members


def _healthcheck_status(value: Any, name: str) -> str:
    status = _required_mapping(value, name).get("status")
    if not isinstance(status, str):
        raise J67Error(f"{name} status is missing")
    return status.upper()


def _healthcheck_members(event: Mapping[str, Any]) -> dict[int, bool]:
    if event.get("operation") != "MemberList":
        raise J67Error("HealthCheck must call MemberList first")
    if event.get("timeout_seconds") != HEALTHCHECK_TIMEOUT_SECONDS:
        raise J67Error("MemberList timeout must be 3 seconds")
    if _healthcheck_status(event, "MemberList") != "OK":
        raise J67Error("MemberList failure must fail HealthCheck")
    members = event.get("members")
    if not isinstance(members, list) or not members:
        raise J67Error("HealthCheck requires a nonempty member list")

    member_tls = {}
    for member in members:
        entry = _required_mapping(member, "HealthCheck member")
        member_id = _positive_integer(entry.get("id"), "member ID")
        if member_id in member_tls:
            raise J67Error("HealthCheck MemberList contains a duplicate member ID")
        urls = _member_client_urls({"clientURLs": entry.get("client_urls")})
        schemes = {_client_url_scheme(url) for url in urls}
        if len(schemes) != 1:
            raise J67Error("HealthCheck member ClientURLs use mixed transport schemes")
        member_tls[member_id] = "https" in schemes
    return member_tls


def _validate_health_get(event: Mapping[str, Any]) -> None:
    if event.get("key") != "health":
        raise J67Error('HealthCheck must Get("health")')
    status = _healthcheck_status(event, "health Get")
    if status not in {"OK", "PERMISSION_DENIED"}:
        raise J67Error("health Get failure must fail HealthCheck")
    if status == "OK" and type(event.get("key_exists")) is not bool:
        raise J67Error("successful health Get must declare key presence")


def _validate_alarm_list(event: Mapping[str, Any]) -> None:
    if _healthcheck_status(event, "AlarmList") != "OK":
        raise J67Error("AlarmList failure must fail HealthCheck")
    if event.get("catalog_available") is not True:
        raise J67Error("AlarmList requires an available maintenance alarm catalog")
    alarms = event.get("alarms")
    if not isinstance(alarms, list) or alarms:
        raise J67Error("HealthCheck requires an empty alarm list")


def _validate_member_probe(events: list[Mapping[str, Any]], *, tls: bool, auth: bool) -> None:
    if tuple(event.get("operation") for event in events) != ("NewClient", "Get", "AlarmList"):
        raise J67Error("HealthCheck member calls are missing, unexpected, or out of order")
    client, health_get, alarm_list = events
    if client.get("probe_timeout_seconds") != HEALTHCHECK_TIMEOUT_SECONDS:
        raise J67Error("each member probe deadline must be 3 seconds")
    if client.get("tls") is not tls or client.get("auth") is not auth:
        raise J67Error("member client must use matching TLS and configured authentication")
    _validate_health_get(health_get)
    _validate_alarm_list(alarm_list)


def validate_healthcheck_trace(events: Sequence[Mapping[str, Any]], *, auth: bool = True) -> None:
    """Check U16 call order within each concurrently probed member."""
    if not isinstance(events, Sequence) or isinstance(events, (str, bytes)) or not events:
        raise J67Error("HealthCheck trace must be a nonempty event list")
    member_tls = _healthcheck_members(_required_mapping(events[0], "MemberList event"))
    calls: dict[int, list[Mapping[str, Any]]] = {member_id: [] for member_id in member_tls}
    for value in events[1:]:
        event = _required_mapping(value, "HealthCheck member call")
        member_id = _positive_integer(event.get("member_id"), "member ID")
        if member_id not in calls:
            raise J67Error("HealthCheck probed a member missing from MemberList")
        calls[member_id].append(event)
    for member_id, member_calls in calls.items():
        _validate_member_probe(member_calls, tls=member_tls[member_id], auth=auth)


def _normalize_command(command: str | Sequence[str]) -> str:
    if isinstance(command, str):
        parts = command.strip().split()
    else:
        parts = [str(part) for part in command]
    normalized = " ".join(parts).lower()
    output_aliases = {
        "endpoint status": "endpoint status -w json",
        "endpoint status --write-out=json": "endpoint status -w json",
        "endpoint status --write-out json": "endpoint status -w json",
        "member list": "member list -w json",
        "member list --write-out=json": "member list -w json",
        "member list --write-out json": "member list -w json",
        "alarm list": "alarm list -w json",
        "alarm list --write-out=json": "alarm list -w json",
        "alarm list --write-out json": "alarm list -w json",
    }
    normalized = output_aliases.get(normalized, normalized)
    if normalized in SUPPORTED_ETCDCTL_COMMANDS | UNIMPLEMENTED_ETCDCTL_COMMANDS:
        return normalized
    raise J67Error("command is not in the etcdctl v3.5.23 operations matrix")


def validate_command_result(command: str | Sequence[str], returncode: int, output: str) -> None:
    """Require supported operations to work and refused mutations to be UNIMPLEMENTED."""
    normalized = _normalize_command(command)
    if normalized in SUPPORTED_ETCDCTL_COMMANDS:
        if returncode != 0:
            raise J67Error("supported etcdctl command failed")
        return
    if returncode == 0 or re.search(r"\bUNIMPLEMENTED\b|\bUnimplemented\b", output) is None:
        raise J67Error("refused etcdctl command must return UNIMPLEMENTED")


def validate_command_matrix(results: Mapping[str, tuple[int, str]]) -> None:
    """Require one observed result for every supported and refused command."""
    expected = SUPPORTED_ETCDCTL_COMMANDS | UNIMPLEMENTED_ETCDCTL_COMMANDS
    if set(results) != expected:
        raise J67Error("etcdctl command matrix coverage is incomplete")
    for command in sorted(expected):
        result = results[command]
        if not isinstance(result, tuple) or len(result) != 2:
            raise J67Error("etcdctl command result has an invalid shape")
        returncode, output = result
        if type(returncode) is not int or not isinstance(output, str):
            raise J67Error("etcdctl command result has an invalid type")
        validate_command_result(command, returncode, output)


def _base_etcdctl_arguments(options: argparse.Namespace) -> list[str]:
    arguments = [
        options.etcdctl_bin,
        f"--endpoints={options.endpoints}",
        f"--command-timeout={options.timeout}s",
        f"--dial-timeout={options.timeout}s",
    ]
    for option, value in (
        ("--cacert", options.cacert),
        ("--cert", options.cert),
        ("--key", options.key),
        ("--user", options.user),
    ):
        if value:
            arguments.append(f"{option}={value}")
    return arguments


def _capture_terminal_output(terminal_fd: int, captured: bytearray) -> bool:
    try:
        chunk = os.read(terminal_fd, 4096)
    except OSError as error:
        # Linux PTY masters report EIO when the slave closes.
        if error.errno == errno.EIO:
            return False
        raise
    if not chunk:
        return False
    captured.extend(chunk)
    if len(captured) > (1 << 20):
        raise J67Error("etcdctl output exceeded the size limit")
    return True


def _write_terminal(terminal_fd: int, data: bytes) -> None:
    remaining = memoryview(data)
    while remaining:
        written = os.write(terminal_fd, remaining)
        if written <= 0:
            raise J67Error("etcdctl password prompt could not be answered")
        remaining = remaining[written:]


def _run_with_password_prompt(arguments: list[str], *, timeout: float, password: str) -> tuple[int, str]:
    child_pid, terminal_fd = pty.fork()
    if child_pid == 0:
        child_environment = os.environ.copy()
        child_environment.pop("ETCDCTL_PASSWORD", None)
        os.execvpe(arguments[0], arguments, child_environment)

    captured = bytearray()
    password_sent = False
    deadline = time.monotonic() + timeout
    child_status: int | None = None
    terminal_open = True
    try:
        while child_status is None or terminal_open:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("etcdctl command timed out")
            read_fds = [terminal_fd] if terminal_open else []
            readable, _, _ = select.select(read_fds, [], [], min(remaining, 0.2))
            if readable:
                terminal_open = _capture_terminal_output(terminal_fd, captured)
                if (
                    terminal_open
                    and child_status is None
                    and not password_sent
                    and re.search(rb"password:\s*$", captured, re.IGNORECASE)
                ):
                    _write_terminal(terminal_fd, password.encode("utf-8") + b"\n")
                    password_sent = True
            if child_status is None:
                waited_pid, status = os.waitpid(child_pid, os.WNOHANG)
                if waited_pid == child_pid:
                    child_status = status
    except BaseException:
        if child_status is None:
            try:
                os.kill(child_pid, signal.SIGTERM)
                waited_pid, _ = os.waitpid(child_pid, os.WNOHANG)
                if waited_pid == 0:
                    time.sleep(0.1)
                    os.kill(child_pid, signal.SIGKILL)
                    os.waitpid(child_pid, 0)
            except (ChildProcessError, ProcessLookupError):
                pass
        raise
    finally:
        os.close(terminal_fd)
    if not password_sent:
        raise J67Error("etcdctl did not request the configured password")
    if os.WIFEXITED(child_status):
        returncode = os.WEXITSTATUS(child_status)
    elif os.WIFSIGNALED(child_status):
        returncode = 128 + os.WTERMSIG(child_status)
    else:
        returncode = 1
    sanitized_output = bytes(captured).replace(password.encode("utf-8"), b"")
    sanitized_output = re.sub(
        rb"password:\s*", b"", sanitized_output, count=1, flags=re.IGNORECASE
    )
    return returncode, sanitized_output.decode("utf-8", errors="replace")


def _run_etcdctl(arguments: list[str], *, timeout: float, password: str | None) -> tuple[int, str]:
    if password is None:
        child_environment = os.environ.copy()
        child_environment.pop("ETCDCTL_PASSWORD", None)
        result = subprocess.run(
            arguments,
            check=False,
            capture_output=True,
            text=True,
            timeout=timeout,
            env=child_environment,
        )
        return result.returncode, result.stdout + result.stderr
    return _run_with_password_prompt(arguments, timeout=timeout, password=password)


def _decode_json_output(command_name: str, returncode: int, output: str) -> Any:
    if returncode != 0:
        raise J67Error(f"etcdctl {command_name} failed")
    try:
        return json.loads(output)
    except (json.JSONDecodeError, TypeError) as error:
        raise J67Error(f"etcdctl {command_name} returned invalid JSON") from error


def _require_etcdctl_version(executable: str, *, timeout: float) -> None:
    returncode, output = _run_etcdctl([executable, "version"], timeout=timeout, password=None)
    if (returncode != 0 or re.search(
            rf"(?m)^etcdctl version:\s*{re.escape(ETCDCTL_VERSION)}\s*$", output
    ) is None):
        raise J67EnvironmentError("etcdctl must be version v3.5.23")


def _probe(options: argparse.Namespace) -> dict[str, Any]:
    executable = shutil.which(options.etcdctl_bin)
    if executable is None:
        raise J67EnvironmentError("etcdctl executable is unavailable")
    options.etcdctl_bin = executable
    if not options.endpoints.strip() or any(not part.strip() for part in options.endpoints.split(",")):
        raise J67Error("at least one endpoint is required")
    if not math.isfinite(options.timeout) or options.timeout <= 0 or options.timeout > 3600:
        raise J67Error("timeout must be positive")
    _require_etcdctl_version(executable, timeout=min(options.timeout, 5.0))
    if bool(options.cert) != bool(options.key):
        raise J67Error("--cert and --key must be supplied together")
    if any(value == "" for value in (options.cacert, options.cert, options.key)):
        raise J67Error("TLS options must not be empty")
    tls_enabled = bool(options.cacert or options.cert or options.key)
    for path in (options.cacert, options.cert, options.key):
        if path and not Path(path).is_file():
            raise J67EnvironmentError("TLS file is unavailable")

    password = None
    if options.user is not None:
        if not options.user.strip() or ":" in options.user:
            raise J67Error("--user must contain only the username")
        password = os.environ.get("ETCDCTL_PASSWORD")
        if password is None:
            raise J67EnvironmentError("ETCDCTL_PASSWORD is required when --user is set")
        if password != password.strip() or any(ord(character) < 32 for character in password):
            raise J67EnvironmentError("ETCDCTL_PASSWORD contains unsupported terminal characters")

    base_arguments = _base_etcdctl_arguments(options)
    status_command = base_arguments + ["endpoint", "status", "--write-out=json"]
    status_code, status_text = _run_etcdctl(status_command, timeout=options.timeout, password=password)
    statuses = validate_endpoint_status(
        _decode_json_output("endpoint status", status_code, status_text), mode=options.mode
    )
    result: dict[str, Any] = {"mode": options.mode, "status": statuses}
    if options.mode == "ready":
        members_command = base_arguments + ["member", "list", "--write-out=json"]
        members_code, members_text = _run_etcdctl(
            members_command, timeout=options.timeout, password=password
        )
        result["members"] = validate_member_list(
            _decode_json_output("member list", members_code, members_text),
            tls_enabled=tls_enabled,
        )
    return result


def _matrix_document() -> dict[str, Any]:
    return {
        "schema": "j67-ops-matrix/v1",
        "etcdctl_version": "v3.5.23",
        "supported": sorted(SUPPORTED_ETCDCTL_COMMANDS),
        "unimplemented": sorted(UNIMPLEMENTED_ETCDCTL_COMMANDS),
        "healthcheck_order": list(HEALTHCHECK_STEPS),
        "member_list_timeout_seconds": HEALTHCHECK_TIMEOUT_SECONDS,
        "member_probe_timeout_seconds": HEALTHCHECK_TIMEOUT_SECONDS,
    }


def _print_matrix(evidence_file: str | None) -> None:
    document = _matrix_document()
    if evidence_file is not None:
        write_json_atomic(evidence_file, document)
        return
    print(json.dumps(document, ensure_ascii=False, indent=2, sort_keys=True))


def _arguments(arguments: Sequence[str]) -> argparse.Namespace:
    parser = _SafeArgumentParser(description="J67 etcd operational contract verifier")
    parser.add_argument("--evidence-file", help="write the offline matrix JSON with mode 0600")
    subparsers = parser.add_subparsers(dest="action")
    probe_parser = subparsers.add_parser("probe", help="run an etcd-hbase readiness probe")
    probe_parser.add_argument("--endpoints", required=True)
    probe_parser.add_argument("--cacert")
    probe_parser.add_argument("--cert")
    probe_parser.add_argument("--key")
    probe_parser.add_argument("--user")
    probe_parser.add_argument("--etcdctl-bin", default="etcdctl")
    probe_parser.add_argument("--timeout", type=float, default=5.0)
    probe_parser.add_argument("--mode", choices=("ready", "status"), default="ready")
    return parser.parse_args(arguments)


def main(arguments: Sequence[str] | None = None) -> int:
    options = _arguments(sys.argv[1:] if arguments is None else arguments)
    if options.action is None:
        try:
            _print_matrix(options.evidence_file)
        except (J67Error, OSError, ValueError) as error:
            print(f"J67 offline matrix failed: {error}", file=sys.stderr)
            return 1
        return 0
    if options.evidence_file is not None:
        print("--evidence-file is supported only in offline matrix mode", file=sys.stderr)
        return 2
    try:
        print(json.dumps(_probe(options), ensure_ascii=False, sort_keys=True))
    except J67EnvironmentError as error:
        print(f"J67 probe unavailable: {error}", file=sys.stderr)
        return 2
    except J67Error as error:
        print(f"J67 probe failed: {error}", file=sys.stderr)
        return 1
    except subprocess.TimeoutExpired:
        print("J67 probe unavailable: etcdctl timed out", file=sys.stderr)
        return 2
    except TimeoutError:
        print("J67 probe unavailable: etcdctl timed out", file=sys.stderr)
        return 2
    except OSError:
        print("J67 probe unavailable: a local executable or TLS file could not be opened", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
