"""Injectable, namespace-guarded Kubernetes and Helm controls for M6 L3 runs."""

from __future__ import annotations

import json
import math
import os
import re
import signal
import stat
import subprocess
import threading
import time
from collections import deque
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import Protocol

from .common import M6VerificationError, read_bytes_safely, sensitive_findings

NAMESPACE_LABEL = "etcd-hbase.dev/m6-temporary"
NAMESPACE_LABEL_VALUE = "true"
MAX_COMMAND_OUTPUT_BYTES = 8 << 20
MAX_LOG_BYTES = 16 << 10
MAX_CLEANUP_ACTIONS = 32
_DNS_LABEL = re.compile(r"[a-z0-9](?:[-a-z0-9]{0,61}[a-z0-9])?$")
_RESOURCE_NAME = re.compile(
    r"(?=.{1,253}$)[a-z0-9](?:[-a-z0-9]{0,61}[a-z0-9])?"
    r"(?:\.[a-z0-9](?:[-a-z0-9]{0,61}[a-z0-9])?)*$"
)
_HELM_RELEASE = re.compile(r"[a-z0-9](?:[-a-z0-9]{0,51}[a-z0-9])?$")
_CLEANUP_ACTION = re.compile(r"[a-z][a-z0-9-]{0,63}$")


@dataclass(frozen=True)
class CommandResult:
    returncode: int
    stdout: bytes
    stderr: bytes
    truncated: bool = False


class CommandRunner(Protocol):
    def run(self, command: Sequence[str], *, timeout: float) -> CommandResult:
        """Run argv without a shell and return bounded output."""


class _StreamCapture:
    def __init__(self, limit: int) -> None:
        self._marker = b"\n[output truncated]\n"
        capture_limit = limit - len(self._marker)
        self._head_limit = max(1, capture_limit // 2)
        self._tail_limit = max(1, capture_limit - self._head_limit)
        self._total_bytes = 0
        self._head = bytearray()
        self._tail: deque[bytes] = deque()
        self._tail_size = 0
        self.truncated = False

    def drain(self, stream) -> None:
        while True:
            try:
                chunk = stream.read(65536)
            except (OSError, ValueError):
                return
            if not chunk:
                return
            self._total_bytes += len(chunk)
            if len(self._head) < self._head_limit:
                head_count = min(self._head_limit - len(self._head), len(chunk))
                self._head.extend(chunk[:head_count])
                chunk = chunk[head_count:]
            if not chunk:
                continue
            self._tail.append(chunk)
            self._tail_size += len(chunk)
            while self._tail_size > self._tail_limit and self._tail:
                excess = self._tail_size - self._tail_limit
                first = self._tail[0]
                if len(first) <= excess:
                    self._tail.popleft()
                    self._tail_size -= len(first)
                else:
                    self._tail[0] = first[excess:]
                    self._tail_size -= excess
            if self._total_bytes > self._head_limit + self._tail_limit:
                self.truncated = True

    def bytes(self) -> bytes:
        if not self.truncated:
            return bytes(self._head) + b"".join(self._tail)
        return bytes(self._head) + self._marker + b"".join(self._tail)


class SubprocessCommandRunner:
    """Default runner with shell-free execution and bounded head/tail output."""

    def __init__(self, *, max_output_bytes: int = MAX_COMMAND_OUTPUT_BYTES) -> None:
        if type(max_output_bytes) is not int or max_output_bytes < 1024:
            raise M6VerificationError("command output limit is invalid")
        self._max_output_bytes = max_output_bytes

    def run(self, command: Sequence[str], *, timeout: float) -> CommandResult:
        if not command or any(not isinstance(part, str) or not part for part in command):
            raise M6VerificationError("command arguments are invalid")
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or not math.isfinite(timeout) or timeout <= 0:
            raise M6VerificationError("command timeout is invalid")
        try:
            process = subprocess.Popen(command, stdin=subprocess.DEVNULL,
                                       stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                       close_fds=True, start_new_session=os.name == "posix")
        except OSError as error:
            raise M6VerificationError("external command could not be started") from error

        deadline = time.monotonic() + timeout
        stdout_capture = _StreamCapture(self._max_output_bytes)
        stderr_capture = _StreamCapture(self._max_output_bytes)
        stdout_thread = threading.Thread(target=stdout_capture.drain, args=(process.stdout,), daemon=True)
        stderr_thread = threading.Thread(target=stderr_capture.drain, args=(process.stderr,), daemon=True)
        stdout_thread.start()
        stderr_thread.start()
        timed_out: subprocess.TimeoutExpired | None = None
        try:
            returncode = process.wait(timeout=timeout)
        except subprocess.TimeoutExpired as error:
            timed_out = error
            self._terminate_process_group(process)
            self._wait_after_termination(process)
        except BaseException as error:
            self._terminate_process_group(process)
            self._wait_after_termination(process)
            self._settle_capture(process, (stdout_thread, stderr_thread), deadline)
            error.add_note("Subprocess command was interrupted and its process group was terminated.")
            raise
        finally:
            if process.poll() is None or stdout_thread.is_alive() or stderr_thread.is_alive():
                self._terminate_process_group(process)
            self._settle_capture(process, (stdout_thread, stderr_thread), deadline)
        if timed_out is not None:
            raise M6VerificationError("external command exceeded its deadline") from timed_out
        return CommandResult(returncode, stdout_capture.bytes(), stderr_capture.bytes(),
                             stdout_capture.truncated or stderr_capture.truncated)

    @staticmethod
    def _terminate_process_group(process: subprocess.Popen[bytes]) -> None:
        if os.name == "posix":
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            except OSError:
                # Fall back to the direct process when the group has already been detached.
                try:
                    process.kill()
                except (OSError, ProcessLookupError):
                    pass
        else:
            try:
                process.kill()
            except (OSError, ProcessLookupError):
                pass

    @staticmethod
    def _wait_after_termination(process: subprocess.Popen[bytes]) -> None:
        try:
            process.wait(timeout=1.0)
        except subprocess.TimeoutExpired:
            try:
                process.kill()
            except (OSError, ProcessLookupError):
                pass
            try:
                process.wait(timeout=1.0)
            except subprocess.TimeoutExpired:
                pass

    @classmethod
    def _settle_capture(
        cls,
        process: subprocess.Popen[bytes],
        threads: Sequence[threading.Thread],
        deadline: float,
    ) -> None:
        for thread in threads:
            thread.join(max(0.0, deadline - time.monotonic()))
        if any(thread.is_alive() for thread in threads):
            if process.poll() is None:
                cls._terminate_process_group(process)
                cls._wait_after_termination(process)
            for stream in (process.stdout, process.stderr):
                if stream is not None:
                    try:
                        stream.close()
                    except OSError:
                        pass
            cleanup_deadline = time.monotonic() + 0.25
            for thread in threads:
                thread.join(max(0.0, cleanup_deadline - time.monotonic()))
        for stream in (process.stdout, process.stderr):
            if stream is not None:
                try:
                    stream.close()
                except OSError:
                    pass


def _validate_resource_name(value: str, label: str) -> str:
    if not isinstance(value, str) or _RESOURCE_NAME.fullmatch(value) is None:
        raise M6VerificationError(f"{label} is invalid")
    return value


def _validate_namespace(value: str) -> str:
    if not isinstance(value, str) or _DNS_LABEL.fullmatch(value) is None:
        raise M6VerificationError("namespace must be a DNS label")
    return value


def _timeout_seconds(value: float, label: str) -> int:
    if (isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or
            not 0 < value <= 3600):
        raise M6VerificationError(f"{label} must be within one hour")
    return math.ceil(value)


def _decode_command_result(result: CommandResult) -> bytes:
    if not isinstance(result, CommandResult):
        raise M6VerificationError("command runner returned an invalid result")
    if result.returncode != 0:
        raise M6VerificationError(f"external command failed with exit status {result.returncode}")
    if result.truncated:
        raise M6VerificationError("external command output exceeded its safe limit")
    return result.stdout


def redact_log_bytes(content: bytes, *, limit: int = MAX_LOG_BYTES) -> str:
    if not isinstance(content, bytes) or type(limit) is not int or limit < 64:
        raise M6VerificationError("log capture arguments are invalid")
    half = limit // 2
    if len(content) <= limit:
        excerpt = content
    else:
        excerpt = content[:half] + b"\n[log excerpt truncated]\n" + content[-half:]
    text = excerpt.decode("utf-8", errors="replace")
    text = re.sub(
        r"-----BEGIN (?:RSA |EC |OPENSSH |DSA )?PRIVATE KEY-----.*?(?:-----END [A-Z ]*PRIVATE KEY-----|$)",
        "[REDACTED PRIVATE KEY]", text, flags=re.IGNORECASE | re.DOTALL)
    text = re.sub(r"\bBearer\s+[^\s,;]+", "Bearer [REDACTED]", text, flags=re.IGNORECASE)
    text = re.sub(r"\bpassword\b[\"']?\s*(?:=|:)\s*(?:\"[^\"]*\"|'[^']*'|[^\s,;}]*)",
                  "[REDACTED CREDENTIAL]", text, flags=re.IGNORECASE)
    text = re.sub(r"/Users/[^\s,;]+", "[REDACTED PATH]", text)
    text = re.sub(r"\b(?:[a-z0-9-]+\.)+(?:local|internal|corp|lan|home|private|intranet|cluster)\b",
                  "[REDACTED DOMAIN]", text, flags=re.IGNORECASE)
    if sensitive_findings(text):
        raise M6VerificationError("log excerpt contains sensitive content")
    encoded = text.encode("utf-8")
    if len(encoded) <= limit:
        return text
    marker = b"\n[log excerpt truncated]\n"
    half = (limit - len(marker)) // 2
    bounded = encoded[:half] + marker + encoded[-half:]
    return bounded.decode("utf-8", errors="replace")


class ClusterHandle:
    """Own a temporary namespace session, deployed releases and their cleanup."""

    def __init__(self, namespace: str, context: str, command_runner: CommandRunner | None = None,
                 *, command_timeout: float = 60.0, kubectl: str = "kubectl", helm: str = "helm") -> None:
        self._namespace = _validate_namespace(namespace)
        if (not isinstance(context, str) or not context.strip() or context.startswith("-") or
                any(char.isspace() or ord(char) < 32 for char in context)):
            raise M6VerificationError("an explicit Kubernetes context is required")
        self._context = context
        self._runner = command_runner or SubprocessCommandRunner()
        if (isinstance(command_timeout, bool) or not isinstance(command_timeout, (int, float)) or
                not math.isfinite(command_timeout) or command_timeout <= 0):
            raise M6VerificationError("command timeout is invalid")
        self._command_timeout = command_timeout
        self._kubectl = _validate_resource_name(kubectl, "kubectl executable")
        self._helm = _validate_resource_name(helm, "Helm executable")
        self._cleanups: list[tuple[str, Callable[[float], None]]] = []
        self._cleanup_record: dict[str, object] = {"completed": False, "actions": [], "errors": []}
        self._closed = False
        self.etcd_hbase = EtcdHBaseControl(self)
        self.milvus = MilvusControl(self)
        self.kafka = KafkaControl(self)

    def __enter__(self) -> ClusterHandle:
        self._ensure_open()
        self.verify_temporary_namespace()
        return self

    def __exit__(self, exception_type, exception, traceback) -> bool:
        cleanup = self.close()
        if not cleanup["completed"] and exception_type is None:
            raise M6VerificationError("cluster cleanup did not complete")
        return False

    @property
    def cleanup_record(self) -> dict[str, object]:
        return {"completed": self._cleanup_record["completed"],
                "actions": list(self._cleanup_record["actions"]),
                "errors": list(self._cleanup_record["errors"])}

    @property
    def namespace(self) -> str:
        return self._namespace

    @property
    def context(self) -> str:
        return self._context

    def _run(self, command: Sequence[str], *, timeout: float | None = None) -> bytes:
        actual_timeout = self._command_timeout if timeout is None else timeout
        if (isinstance(actual_timeout, bool) or not isinstance(actual_timeout, (int, float)) or
                not math.isfinite(actual_timeout) or not 0 < actual_timeout <= 3600):
            raise M6VerificationError("command deadline must be within one hour")
        result = self._runner.run(command, timeout=actual_timeout)
        return _decode_command_result(result)

    def _ensure_open(self) -> None:
        if self._closed:
            raise M6VerificationError("cluster handle is closed")

    def _kubectl_command(self, arguments: Sequence[str]) -> list[str]:
        return [self._kubectl, "--context", self._context, "--namespace", self._namespace, *arguments]

    def verify_temporary_namespace(self) -> dict[str, object]:
        return self._verify_temporary_namespace(self._namespace, self._context)

    def _verify_temporary_namespace(self, namespace: str, context: str) -> dict[str, object]:
        command = [self._kubectl, "--context", context, "get", "namespace", namespace, "--output=json"]
        try:
            data = json.loads(self._run(command))
        except (json.JSONDecodeError, UnicodeDecodeError) as error:
            raise M6VerificationError("namespace preflight returned invalid JSON") from error
        if not isinstance(data, dict):
            raise M6VerificationError("namespace preflight returned an invalid resource")
        metadata = data.get("metadata", {})
        labels = metadata.get("labels", {}) if isinstance(metadata, dict) else {}
        status = data.get("status", {})
        if not isinstance(metadata, dict) or metadata.get("name") != namespace:
            raise M6VerificationError("namespace preflight returned the wrong resource")
        if not isinstance(labels, dict) or labels.get(NAMESPACE_LABEL) != NAMESPACE_LABEL_VALUE:
            raise M6VerificationError("namespace is not marked for temporary M6 use")
        if not isinstance(status, dict) or status.get("phase") != "Active":
            raise M6VerificationError("temporary namespace is not Active")
        return data

    def _write_kubectl(self, arguments: Sequence[str], *, timeout: float | None = None) -> bytes:
        self._ensure_open()
        self.verify_temporary_namespace()
        return self._run(self._kubectl_command(arguments), timeout=timeout)

    def install_helm_release(self, release: str, chart: str | os.PathLike[str],
                             values_file: str | os.PathLike[str], *, timeout: float = 300.0) -> None:
        self._ensure_open()
        if not isinstance(release, str) or _HELM_RELEASE.fullmatch(release) is None:
            raise M6VerificationError("Helm release name is invalid")
        chart_path = self._chart_path(chart)
        values_path = self._regular_file_path(values_file, "values file")
        if sensitive_findings(read_bytes_safely(values_path)):
            raise M6VerificationError("values file contains sensitive content")
        timeout_text = f"{_timeout_seconds(timeout, 'deployment timeout')}s"
        self.verify_temporary_namespace()
        namespace = self._namespace
        context = self._context
        self.register_cleanup(
            "helm-release",
            partial(self._uninstall_helm_release, release, namespace=namespace, context=context),
        )
        command = [self._helm, "upgrade", "--install", release, str(chart_path),
                   "--kube-context", context, "--namespace", namespace,
                   "--values", str(values_path), "--wait", "--timeout", timeout_text]
        self._run(command, timeout=timeout)

    @staticmethod
    def _path_without_symlinks(path: str | os.PathLike[str], label: str) -> Path:
        candidate = Path(path)
        absolute = candidate if candidate.is_absolute() else Path.cwd() / candidate
        try:
            absolute = Path(os.path.realpath(absolute, strict=False))
        except (OSError, ValueError) as error:
            raise M6VerificationError(f"{label} could not be resolved safely") from error
        current = Path(absolute.anchor)
        for component in absolute.parts[1:]:
            current /= component
            try:
                metadata = current.lstat()
            except OSError as error:
                raise M6VerificationError(f"{label} could not be checked safely") from error
            if stat.S_ISLNK(metadata.st_mode):
                raise M6VerificationError(f"{label} must not contain symbolic links")
        return absolute

    @classmethod
    def _chart_path(cls, path: str | os.PathLike[str]) -> Path:
        candidate = cls._path_without_symlinks(path, "chart path")
        if not candidate.exists() or not (candidate.is_dir() or candidate.is_file()):
            raise M6VerificationError("chart path must be a regular file or directory")
        if candidate.is_dir():
            for index, nested_path in enumerate(candidate.rglob("*")):
                if index >= 100_000:
                    raise M6VerificationError("chart contains too many files")
                if nested_path.is_symlink():
                    raise M6VerificationError("chart must not contain symbolic links")
        return candidate

    @staticmethod
    def _regular_file_path(path: str | os.PathLike[str], label: str) -> Path:
        candidate = ClusterHandle._path_without_symlinks(path, label)
        if not candidate.is_file():
            raise M6VerificationError(f"{label} must be a regular file")
        return candidate

    def _uninstall_helm_release(
        self, release: str, timeout: float, *, namespace: str, context: str
    ) -> None:
        self._verify_temporary_namespace(namespace, context)
        command = [self._helm, "uninstall", release, "--kube-context", context,
                   "--namespace", namespace, "--wait", "--timeout",
                   f"{_timeout_seconds(timeout, 'cleanup timeout')}s"]
        self._run(command, timeout=timeout)

    def collect_logs(self, pod_name: str, *, container: str | None = None) -> str:
        pod_name = _validate_resource_name(pod_name, "Pod name")
        arguments = ["logs", pod_name, "--all-containers=true", "--limit-bytes=131072"]
        if container is not None:
            arguments = ["logs", pod_name, "--container", _validate_resource_name(container, "container name"),
                         "--limit-bytes=131072"]
        output = self._run(self._kubectl_command(arguments))
        return redact_log_bytes(output)

    def wait_for_pod_ready(self, name: str, *, deadline: float) -> None:
        self._ensure_open()
        name = _validate_resource_name(name, "Pod name")
        timeout = self._remaining(deadline)
        self._run(self._kubectl_command(["wait", "--for=condition=Ready", f"pod/{name}",
                                         "--timeout", f"{max(1, math.ceil(timeout))}s"]), timeout=timeout)

    def wait_for_service_ready(self, name: str, *, deadline: float, poll_interval: float = 0.2) -> None:
        self._ensure_open()
        name = _validate_resource_name(name, "Service name")
        if not math.isfinite(poll_interval) or poll_interval <= 0:
            raise M6VerificationError("service poll interval is invalid")
        while True:
            remaining = self._remaining(deadline)
            try:
                resource = json.loads(self._run(
                    self._kubectl_command(["get", "endpoints", name, "--output=json"]), timeout=remaining))
            except (json.JSONDecodeError, UnicodeDecodeError) as error:
                raise M6VerificationError("Service readiness returned invalid JSON") from error
            if self._has_ready_endpoint(resource):
                return
            time.sleep(min(poll_interval, self._remaining(deadline)))

    @staticmethod
    def _has_ready_endpoint(resource: object) -> bool:
        if not isinstance(resource, dict):
            return False
        subsets = resource.get("subsets", [])
        if not isinstance(subsets, list):
            return False
        return any(isinstance(subset, dict) and isinstance(subset.get("addresses"), list)
                   and bool(subset["addresses"]) for subset in subsets)

    @staticmethod
    def _remaining(deadline: float) -> float:
        if not isinstance(deadline, (int, float)) or isinstance(deadline, bool) or not math.isfinite(deadline):
            raise M6VerificationError("an absolute monotonic deadline is required")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise M6VerificationError("readiness deadline expired")
        return remaining

    def register_cleanup(self, name: str, action: Callable[[float], None]) -> None:
        """Register an action that must honor the remaining cleanup deadline in seconds."""
        if self._closed:
            raise M6VerificationError("cluster handle is already closed")
        if not isinstance(name, str) or _CLEANUP_ACTION.fullmatch(name) is None or not callable(action):
            raise M6VerificationError("cleanup registration is invalid")
        if len(self._cleanups) >= MAX_CLEANUP_ACTIONS:
            raise M6VerificationError("cleanup action limit was reached")
        self._cleanups.append((name, action))

    def close(self, *, cleanup_timeout: float = 120.0) -> dict[str, object]:
        if self._closed:
            return self.cleanup_record
        total_seconds = _timeout_seconds(cleanup_timeout, "cleanup timeout")
        self._closed = True
        deadline = time.monotonic() + total_seconds
        actions: list[str] = self._cleanup_record["actions"]
        errors: list[str] = self._cleanup_record["errors"]
        for name, action in reversed(self._cleanups):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                errors.append(name)
                continue
            try:
                action(remaining)
            except Exception:
                errors.append(name)
            else:
                actions.append(name)
        self._cleanup_record["completed"] = not errors
        self._cleanups.clear()
        return self.cleanup_record


class EtcdHBaseControl:
    def __init__(self, cluster: ClusterHandle) -> None:
        self._cluster = cluster

    def delete_pod(self, pod_name: str, *, timeout: float = 60.0) -> None:
        pod_name = _validate_resource_name(pod_name, "Pod name")
        timeout_text = f"{_timeout_seconds(timeout, 'Pod deletion timeout')}s"
        self._cluster._write_kubectl(["delete", "pod", pod_name, "--wait=true",
                                      "--timeout", timeout_text], timeout=timeout)

    def rolling_restart_all(self, *, timeout: float = 300.0) -> None:
        self._cluster._write_kubectl(["rollout", "restart", "deployment",
                                      "--selector", "app.kubernetes.io/name=etcd-hbase-runtime"],
                                     timeout=timeout)

    def wait_pod_ready(self, pod_name: str, *, deadline: float) -> None:
        self._cluster.wait_for_pod_ready(pod_name, deadline=deadline)

    def wait_service_ready(self, service_name: str, *, deadline: float) -> None:
        self._cluster.wait_for_service_ready(service_name, deadline=deadline)

    def collect_logs(self, pod_name: str, *, container: str | None = None) -> str:
        self._ensure_open()
        return self._cluster.collect_logs(pod_name, container=container)


class MilvusControl:
    def __init__(self, cluster: ClusterHandle) -> None:
        self._cluster = cluster

    def _verify_component_pod(self, component: str, pod_name: str) -> None:
        self._cluster._ensure_open()
        component = _validate_resource_name(component, "Milvus component")
        pod_name = _validate_resource_name(pod_name, "Milvus Pod name")
        try:
            pod = json.loads(self._cluster._run(
                self._cluster._kubectl_command(["get", "pod", pod_name, "--output=json"])))
        except (json.JSONDecodeError, UnicodeDecodeError) as error:
            raise M6VerificationError("Milvus Pod query returned invalid JSON") from error
        metadata = pod.get("metadata", {}) if isinstance(pod, dict) else {}
        labels = metadata.get("labels", {}) if isinstance(metadata, dict) else {}
        if not isinstance(labels, dict) or labels.get("app.kubernetes.io/component") != component:
            raise M6VerificationError("Pod is not labeled for the requested Milvus component")

    def kill_component_pod(self, component: str, pod_name: str, *, timeout: float = 60.0) -> None:
        self._verify_component_pod(component, pod_name)
        pod_name = _validate_resource_name(pod_name, "Milvus Pod name")
        self._cluster._write_kubectl(["delete", "pod", pod_name, "--grace-period=0",
                                      "--force", "--wait=false"], timeout=timeout)

    def kill_process(self, component: str, pod_name: str, process_id: int, *, container: str | None = None,
                     timeout: float = 60.0) -> None:
        self._verify_component_pod(component, pod_name)
        pod_name = _validate_resource_name(pod_name, "Milvus Pod name")
        if type(process_id) is not int or process_id <= 1:
            raise M6VerificationError("process id is invalid")
        arguments = ["exec", pod_name]
        if container is not None:
            arguments.extend(["--container", _validate_resource_name(container, "container name")])
        arguments.extend(["--", "kill", "-KILL", "--", str(process_id)])
        self._cluster._write_kubectl(arguments, timeout=timeout)

    def collect_logs(self, pod_name: str, *, container: str | None = None) -> str:
        return self._cluster.collect_logs(pod_name, container=container)

    def wait_pod_ready(self, pod_name: str, *, deadline: float) -> None:
        self._cluster.wait_for_pod_ready(pod_name, deadline=deadline)

    def wait_service_ready(self, service_name: str, *, deadline: float) -> None:
        self._cluster.wait_for_service_ready(service_name, deadline=deadline)


class KafkaControl:
    def __init__(self, cluster: ClusterHandle) -> None:
        self._cluster = cluster

    def wait_pod_ready(self, pod_name: str, *, deadline: float) -> None:
        self._cluster.wait_for_pod_ready(pod_name, deadline=deadline)

    def wait_service_ready(self, service_name: str, *, deadline: float) -> None:
        self._cluster.wait_for_service_ready(service_name, deadline=deadline)

    def collect_logs(self, pod_name: str, *, container: str | None = None) -> str:
        return self._cluster.collect_logs(pod_name, container=container)
