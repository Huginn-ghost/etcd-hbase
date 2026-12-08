#!/usr/bin/env python3
"""Run the destructive J56 Kubernetes lifecycle checks in a marked temporary namespace."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import queue
import re
import shutil
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path
from urllib.parse import urlsplit


ROOT = Path(__file__).resolve().parents[2]
CHART = ROOT / "deploy/kubernetes"
NAMESPACE_LABEL = "etcd-hbase.dev/j56-temporary"
CHART_NAME = "etcd-hbase-runtime"
LABEL_SELECTOR = f"app.kubernetes.io/name={CHART_NAME},app.kubernetes.io/instance={{}}"
MAX_TIMEOUT_SECONDS = 1800
MAX_GO_CLIENT_TIMEOUT_SECONDS = 600


class RunnerError(RuntimeError):
    def __init__(self, stage: str, message: str):
        super().__init__(message)
        self.stage = stage


def execute(command: list[str], *, stage: str, cwd: Path | None = None,
            timeout: int = 60, env: dict[str, str] | None = None) -> str:
    try:
        result = subprocess.run(command, cwd=cwd, env=env, text=True,
                                capture_output=True, check=False, timeout=timeout)
    except (OSError, subprocess.TimeoutExpired) as error:
        raise RunnerError(stage, f"{stage} could not be completed") from error
    if result.returncode != 0:
        raise RunnerError(stage, f"{stage} failed with exit code {result.returncode}")
    return result.stdout


def json_output(command: list[str], *, stage: str, timeout: int = 60) -> dict:
    output = execute(command, stage=stage, timeout=timeout)
    try:
        parsed = json.loads(output)
    except json.JSONDecodeError as error:
        raise RunnerError(stage, f"{stage} returned invalid JSON") from error
    if not isinstance(parsed, dict):
        raise RunnerError(stage, f"{stage} returned an unexpected response")
    return parsed


def validate_endpoint(value: str, label: str) -> None:
    candidate = value if "://" in value else "//" + value
    parsed = urlsplit(candidate)
    try:
        port = parsed.port
    except ValueError as error:
        raise RunnerError("arguments", f"{label} has an invalid port") from error
    if (parsed.scheme not in ("", "https") or not parsed.hostname or port is None or
            not 1 <= port <= 65535 or parsed.path not in ("", "/") or
            parsed.query or parsed.fragment or parsed.username or parsed.password):
        raise RunnerError("arguments", f"{label} must be a host and port, without credentials or path")


def validate_url(value: str, label: str) -> None:
    parsed = urlsplit(value)
    try:
        port = parsed.port
    except ValueError as error:
        raise RunnerError("arguments", f"{label} has an invalid port") from error
    if (parsed.scheme != "https" or not parsed.hostname or port is None or
            not 1 <= port <= 65535 or parsed.path not in ("", "/") or
            parsed.query or parsed.fragment or parsed.username or parsed.password):
        raise RunnerError("arguments", f"{label} must be an explicit HTTPS URL")


def validate_arguments(args: argparse.Namespace, *, apply: bool) -> None:
    if not re.fullmatch(r"[a-z0-9](?:[-a-z0-9]{0,61}[a-z0-9])?", args.namespace):
        raise RunnerError("arguments", "namespace must be a DNS label")
    if not re.fullmatch(r"[a-z0-9](?:[-a-z0-9]{0,51}[a-z0-9])?", args.release):
        raise RunnerError("arguments", "release must be a lowercase Helm name of at most 53 characters")
    if not args.context.strip() or any(char.isspace() for char in args.context):
        raise RunnerError("arguments", "an explicit Kubernetes context is required")
    if not args.username or any(char in args.username for char in "\x00\r\n"):
        raise RunnerError("arguments", "an explicit etcd username is required")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", args.password_env):
        raise RunnerError("arguments", "password-env must name an environment variable")
    if apply and not os.environ.get(args.password_env):
        raise RunnerError("arguments", "the configured password environment variable is empty")
    if not args.tls_server_name or any(char in args.tls_server_name for char in "\x00\r\n /@"):
        raise RunnerError("arguments", "an explicit TLS server name is required")
    validate_endpoint(args.auth_endpoint, "auth endpoint")
    validate_endpoint(args.data_endpoint, "data endpoint")
    validate_url(args.expected_client_url, "expected client URL")
    if (args.cert is None) != (args.key is None):
        raise RunnerError("arguments", "client certificate and key must be supplied together")
    for label, path in (("values file", args.values), ("CA file", args.ca)):
        if path.is_symlink() or not path.is_file():
            raise RunnerError("arguments", f"{label} must be an existing regular file")
    args.values = args.values.resolve()
    args.ca = args.ca.resolve()
    if args.cert is not None and (args.cert.is_symlink() or args.key.is_symlink() or
                                  not args.cert.is_file() or not args.key.is_file()):
        raise RunnerError("arguments", "client certificate and key must be regular files")
    if args.cert is not None:
        args.cert = args.cert.resolve()
        args.key = args.key.resolve()
    if not 60 <= args.timeout_seconds <= MAX_TIMEOUT_SECONDS:
        raise RunnerError("arguments", f"timeout-seconds must be between 60 and {MAX_TIMEOUT_SECONDS}")
    if apply and args.evidence_dir is None:
        raise RunnerError("arguments", "--evidence-dir is required with --apply")


def chart_digest() -> str:
    digest = hashlib.sha256()
    for path in sorted(item for item in CHART.rglob("*") if item.is_file()):
        digest.update(path.relative_to(CHART).as_posix().encode("utf-8"))
        digest.update(b"\0")
        digest.update(path.read_bytes())
        digest.update(b"\0")
    return digest.hexdigest()


def ensure_clean_source() -> tuple[str, str]:
    head = execute(["git", "rev-parse", "HEAD"], stage="source identity", cwd=ROOT).strip()
    tree = execute(["git", "rev-parse", "HEAD^{tree}"], stage="source identity", cwd=ROOT).strip()
    dirty = execute(["git", "status", "--porcelain", "--untracked-files=all"],
                    stage="source identity", cwd=ROOT).strip()
    if dirty:
        raise RunnerError("source identity", "cluster acceptance requires a clean Git worktree")
    return head, tree


def make_evidence_dir(path: Path) -> Path:
    resolved = path.expanduser().resolve(strict=False)
    if resolved == ROOT or ROOT in resolved.parents:
        raise RunnerError("evidence setup", "evidence directory must be outside the repository")
    if resolved.exists():
        raise RunnerError("evidence setup", "evidence directory must not already exist")
    try:
        resolved.mkdir(parents=True, mode=0o700)
        os.chmod(resolved, 0o700)
    except OSError as error:
        raise RunnerError("evidence setup", "evidence directory could not be created") from error
    return resolved


def write_evidence(directory: Path, data: dict) -> None:
    target = directory / "j56-kubernetes-evidence.json"
    pending = directory / ".j56-kubernetes-evidence.pending"
    encoded = (json.dumps(data, indent=2, sort_keys=True) + "\n").encode("utf-8")
    try:
        descriptor = os.open(pending, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(pending, target)
        os.chmod(target, 0o600)
    except OSError as error:
        raise RunnerError("evidence write", "evidence report could not be written") from error


def verify_offline_chart(args: argparse.Namespace) -> None:
    helm = shutil.which("helm")
    if helm is None:
        raise RunnerError("chart preflight", "Helm 3 is required")
    version = execute([helm, "version", "--short"], stage="Helm version").strip()
    if not version.startswith("v3."):
        raise RunnerError("chart preflight", "Helm 3 is required")
    execute([sys.executable, str(ROOT / "scripts/verify/j56_kubernetes_chart.py")],
            stage="offline chart contract", cwd=ROOT, timeout=120)
    execute([helm, "lint", str(CHART), "--values", str(args.values), "--strict",
             "--kube-version", "1.21.0"], stage="environment values lint", timeout=120)
    execute([helm, "template", args.release, str(CHART), "--values", str(args.values),
             "--namespace", args.namespace, "--kube-version", "1.21.0"],
            stage="environment values render", timeout=120)


def create_client_driver(args: argparse.Namespace, binary: Path, evidence_dir: Path) -> "ClientDriver":
    command = [
        str(binary),
        "--auth-endpoint", args.auth_endpoint,
        "--data-endpoint", args.data_endpoint,
        "--tls-server-name", args.tls_server_name,
        "--expected-client-url", args.expected_client_url,
        "--ca", str(args.ca.resolve()),
        "--username", args.username,
        "--password-env", args.password_env,
        "--timeout", f"{min(args.timeout_seconds, MAX_GO_CLIENT_TIMEOUT_SECONDS)}s",
    ]
    if args.cert is not None:
        command.extend(["--cert", str(args.cert.resolve()), "--key", str(args.key.resolve())])
    log_path = evidence_dir / "go-client.stderr.log"
    descriptor = os.open(log_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    log_stream = os.fdopen(descriptor, "w", encoding="utf-8")
    client_env = {key: os.environ[key] for key in ("PATH", "LANG", "LC_ALL", "TMPDIR") if key in os.environ}
    client_env[args.password_env] = os.environ[args.password_env]
    try:
        process = subprocess.Popen(command, cwd=ROOT, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                   stderr=log_stream, text=True, bufsize=1, env=client_env)
    except OSError as error:
        log_stream.close()
        raise RunnerError("Go client start", "Go client could not be started") from error
    return ClientDriver(process, log_stream)


class ClientDriver:
    def __init__(self, process: subprocess.Popen, log_stream):
        self.process = process
        self.log_stream = log_stream
        self.responses: queue.Queue[str | None] = queue.Queue()
        self.reader = threading.Thread(target=self._read_stdout, daemon=True)
        self.reader.start()

    def _read_stdout(self) -> None:
        assert self.process.stdout is not None
        for line in self.process.stdout:
            self.responses.put(line)
        self.responses.put(None)

    def response(self, timeout: int) -> dict:
        try:
            line = self.responses.get(timeout=timeout)
        except queue.Empty as error:
            raise RunnerError("Go client", "Go client did not answer before its deadline") from error
        if line is None:
            raise RunnerError("Go client", "Go client exited before completing the lifecycle checks")
        try:
            value = json.loads(line)
        except json.JSONDecodeError as error:
            raise RunnerError("Go client", "Go client returned invalid evidence JSON") from error
        if not isinstance(value, dict):
            raise RunnerError("Go client", "Go client returned an unexpected response")
        return value

    def start(self, timeout: int) -> dict:
        response = self.response(timeout)
        if (response.get("status") != "ready" or response.get("auth_checked") is not True or
                response.get("data_auth_checked") is not True or
                response.get("range_checked") is not True or response.get("watch_checked") is not True or
                response.get("members_checked") is not True):
            raise RunnerError("Go client readiness", "Go client did not verify auth, Range, Watch, and member advertisement")
        return response

    def reauthenticate(self, timeout: int) -> bool:
        assert self.process.stdin is not None
        try:
            self.process.stdin.write('{"operation":"reauthenticate"}\n')
            self.process.stdin.flush()
        except OSError as error:
            raise RunnerError("Go client reauthentication", "Go client command channel closed") from error
        response = self.response(timeout)
        if response.get("status") != "reauthenticated" or response.get("auth_checked") is not True:
            raise RunnerError("Go client reauthentication", "Go client did not refresh its auth token")
        return True

    def fresh_authenticate(self, timeout: int) -> bool:
        assert self.process.stdin is not None
        try:
            self.process.stdin.write('{"operation":"fresh-authenticate"}\n')
            self.process.stdin.flush()
        except OSError as error:
            raise RunnerError("Go client fresh authentication", "Go client command channel closed") from error
        response = self.response(timeout)
        if response.get("status") != "fresh-authenticated" or response.get("auth_checked") is not True:
            raise RunnerError("Go client fresh authentication", "Go client did not verify fresh authentication")
        return True

    def put_after(self, phase: str, timeout: int) -> dict:
        assert self.process.stdin is not None
        try:
            self.process.stdin.write(json.dumps({"operation": "put", "phase": phase}) + "\n")
            self.process.stdin.flush()
        except OSError as error:
            raise RunnerError("Go client phase", "Go client command channel closed") from error
        response = self.response(timeout)
        if (response.get("status") != "phase_passed" or response.get("phase") != phase or
                response.get("range_checked") is not True or response.get("watch_checked") is not True or
                response.get("members_checked") is not True):
            raise RunnerError("Go client phase", f"Go client did not verify Range, Watch, and member advertisement for {phase}")
        return response

    def close(self, timeout: int) -> None:
        assert self.process.stdin is not None
        try:
            self.process.stdin.write('{"operation":"close"}\n')
            self.process.stdin.flush()
        except OSError as error:
            raise RunnerError("Go client cleanup", "Go client cleanup command could not be sent") from error
        response = self.response(timeout)
        if response.get("status") != "closed" or response.get("cleanup_checked") is not True:
            raise RunnerError("Go client cleanup", "Go client test key cleanup was not confirmed")
        try:
            code = self.process.wait(timeout=10)
        except subprocess.TimeoutExpired as error:
            self.process.kill()
            self.process.wait(timeout=10)
            raise RunnerError("Go client cleanup", "Go client did not exit after cleanup") from error
        self.log_stream.close()
        if code != 0:
            raise RunnerError("Go client cleanup", "Go client exited unsuccessfully after cleanup")

    def abort(self) -> None:
        if self.process.stdin is not None and not self.process.stdin.closed:
            try:
                self.process.stdin.close()
            except OSError:
                pass
        if self.process.poll() is None:
            try:
                self.process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                self.process.terminate()
                try:
                    self.process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    self.process.kill()
                    self.process.wait(timeout=5)
        if not self.log_stream.closed:
            self.log_stream.close()


class Kubernetes:
    def __init__(self, kubectl: str, context: str, namespace: str, release: str,
                 timeout: int):
        self.kubectl = kubectl
        self.context = context
        self.namespace = namespace
        self.release = release
        self.timeout = timeout
        self.selector = LABEL_SELECTOR.format(release)
        self.namespace_uid: str | None = None

    def call(self, arguments: list[str], *, stage: str, timeout: int = 60) -> str:
        self.verify_namespace()
        return execute([self.kubectl, "--context", self.context, *arguments],
                       stage=stage, timeout=timeout)

    def get_json(self, resource: str, *, selector: str | None = None, name: str | None = None,
                 stage: str) -> dict:
        arguments = ["get", resource]
        if name is not None:
            arguments.append(name)
        arguments.extend(["--namespace", self.namespace])
        if selector:
            arguments.extend(["--selector", selector])
        arguments.extend(["--output", "json"])
        return json_output([self.kubectl, "--context", self.context, *arguments], stage=stage)

    def verify_namespace(self) -> dict:
        namespace = json_output([self.kubectl, "--context", self.context, "get", "namespace",
                                 self.namespace, "--output", "json"], stage="temporary namespace preflight")
        metadata = namespace.get("metadata", {})
        labels = metadata.get("labels", {})
        if namespace.get("status", {}).get("phase") != "Active" or labels.get(NAMESPACE_LABEL) != "true":
            raise RunnerError("temporary namespace preflight",
                              f"namespace must be Active and labeled {NAMESPACE_LABEL}=true")
        uid = metadata.get("uid")
        if not isinstance(uid, str) or not uid:
            raise RunnerError("temporary namespace preflight", "temporary namespace UID is missing")
        if self.namespace_uid is not None and uid != self.namespace_uid:
            raise RunnerError("temporary namespace preflight", "temporary namespace changed during the test")
        self.namespace_uid = uid
        return namespace

    def version(self) -> dict:
        version = json_output([self.kubectl, "--context", self.context, "version", "--output=json"],
                              stage="Kubernetes version")
        server = version.get("serverVersion")
        if not isinstance(server, dict):
            raise RunnerError("Kubernetes version", "Kubernetes server version is unavailable")
        major_text = str(server.get("major", ""))
        minor_match = re.match(r"^(\d+)", str(server.get("minor", "")))
        if major_text != "1" or minor_match is None or int(minor_match.group(1)) < 21:
            raise RunnerError("Kubernetes version", "Kubernetes 1.21 or later is required")
        return {"major": major_text, "minor": minor_match.group(1),
                "gitVersion": str(server.get("gitVersion", "unknown"))}

    def require_fresh_release(self, helm: str) -> None:
        self.verify_namespace()
        output = execute([helm, "list", "--kube-context", self.context, "--namespace", self.namespace,
                          "--filter", f"^{self.release}$", "--output", "json"],
                         stage="fresh release preflight")
        try:
            releases = json.loads(output)
        except json.JSONDecodeError as error:
            raise RunnerError("fresh release preflight", "Helm release query returned invalid JSON") from error
        if releases:
            raise RunnerError("fresh release preflight", "Helm release already exists; use a fresh temporary namespace")
        for resource in ("deployments", "services", "poddisruptionbudgets.policy",
                         "networkpolicies.networking.k8s.io"):
            listed = self.get_json(resource, selector=self.selector, stage="fresh resource preflight")
            if listed.get("items"):
                raise RunnerError("fresh resource preflight", "resources with this release selector already exist")

    def namespace_version_snapshot(self) -> dict:
        return self.version()

    def objects(self) -> tuple[dict, dict, dict, dict]:
        deployments = self.get_json("deployments", selector=self.selector, stage="Deployment query").get("items", [])
        services = self.get_json("services", selector=self.selector, stage="Service query").get("items", [])
        pdbs = self.get_json("poddisruptionbudgets.policy", selector=self.selector,
                             stage="PDB query").get("items", [])
        policies = self.get_json("networkpolicies.networking.k8s.io", selector=self.selector,
                                 stage="NetworkPolicy query").get("items", [])
        if len(deployments) != 1 or len(services) != 2 or len(pdbs) != 1 or len(policies) != 1:
            raise RunnerError("resource inventory", "release did not create one Deployment, two Services, one PDB, and one NetworkPolicy")
        service_by_name = {item.get("metadata", {}).get("name", ""): item for item in services}
        auth_names = [name for name in service_by_name if name.endswith("-auth")]
        data_names = [name for name in service_by_name if name.endswith("-data")]
        if len(auth_names) != 1 or len(data_names) != 1:
            raise RunnerError("resource inventory", "authentication and data Services could not be identified")
        return deployments[0], service_by_name[auth_names[0]], service_by_name[data_names[0]], pdbs[0]

    def all_pods(self) -> list[dict]:
        listed = self.get_json("pods", selector=self.selector, stage="Pod query")
        return listed.get("items", [])

    def pods(self) -> list[dict]:
        return [item for item in self.all_pods() if not item.get("metadata", {}).get("deletionTimestamp")]

    def endpoint_count(self, service_name: str) -> int:
        selector = f"kubernetes.io/service-name={service_name}"
        slices = self.get_json("endpointslices.discovery.k8s.io", selector=selector,
                               stage="EndpointSlice query").get("items", [])
        return sum(1 for endpoint_slice in slices for endpoint in endpoint_slice.get("endpoints", [])
                   if endpoint.get("conditions", {}).get("ready") is True and endpoint.get("addresses"))

    def data_unready_snapshot(self, deployment_name: str, data_service_name: str,
                              expected_replicas: int) -> dict | None:
        deployment = self.get_json("deployment", name=deployment_name,
                                   stage="data readiness observation")
        ready_replicas = deployment.get("status", {}).get("readyReplicas", 0)
        data_endpoints = self.endpoint_count(data_service_name)
        if ready_replicas < expected_replicas and data_endpoints == 0:
            return {
                "desired_replicas": expected_replicas,
                "ready_replicas": ready_replicas,
                "data_ready_endpoints": data_endpoints,
            }
        return None

    def new_auth_route_snapshot(self, deployment_name, data_service_name, auth_service_name,
                                expected_replicas, old_uids):
        snapshot = self.data_unready_snapshot(deployment_name, data_service_name, expected_replicas)
        if snapshot is None:
            return None
        pods = self.all_pods()
        uids = {pod.get("metadata", {}).get("uid") for pod in pods}
        if not uids or None in uids or uids & old_uids or any(
                pod.get("metadata", {}).get("deletionTimestamp") for pod in pods):
            return None
        slices = self.get_json("endpointslices.discovery.k8s.io",
                               selector=f"kubernetes.io/service-name={auth_service_name}",
                               stage="auth route observation").get("items", [])
        endpoints = [endpoint for item in slices for endpoint in item.get("endpoints", [])
                     if endpoint.get("addresses")]
        if not endpoints or any(endpoint.get("targetRef", {}).get("uid") not in uids
                                or endpoint.get("conditions", {}).get("terminating") is True
                                for endpoint in endpoints):
            return None
        return snapshot

    def wait_new_auth_route(self, deployment_name, data_service_name, auth_service_name,
                            expected_replicas, old_uids):
        deadline = time.monotonic() + self.timeout
        while time.monotonic() < deadline:
            snapshot = self.new_auth_route_snapshot(deployment_name, data_service_name,
                                                    auth_service_name, expected_replicas, old_uids)
            if snapshot is not None:
                return snapshot
            time.sleep(2)
        raise RunnerError("auth Service routing", "new auth route was not observed while data was unready")

    def wait_stable(self, expected_replicas: int, *, removed_uids: set[str] | None = None) -> dict:
        deadline = time.monotonic() + self.timeout
        stable_polls = 0
        snapshot: dict | None = None
        deployment, auth_service, data_service, pdb = self.objects()
        deployment_name = deployment.get("metadata", {}).get("name")
        auth_name = auth_service.get("metadata", {}).get("name")
        data_name = data_service.get("metadata", {}).get("name")
        if not deployment_name or not auth_name or not data_name:
            raise RunnerError("readiness wait", "Kubernetes resources have incomplete names")
        while time.monotonic() < deadline:
            deployment = self.get_json("deployment", name=deployment_name, stage="readiness wait")
            desired = deployment.get("spec", {}).get("replicas", 1)
            status = deployment.get("status", {})
            all_pods = self.all_pods()
            pods = [item for item in all_pods if not item.get("metadata", {}).get("deletionTimestamp")]
            ready_pods = [item for item in pods if item.get("status", {}).get("phase") == "Running" and
                          any(condition.get("type") == "Ready" and condition.get("status") == "True"
                              for condition in item.get("status", {}).get("conditions", []))]
            current_uids = {item.get("metadata", {}).get("uid") for item in all_pods}
            auth_count = self.endpoint_count(auth_name)
            data_count = self.endpoint_count(data_name)
            fully_ready = (desired == expected_replicas and status.get("updatedReplicas", 0) == expected_replicas and
                           status.get("readyReplicas", 0) == expected_replicas and
                           status.get("availableReplicas", 0) == expected_replicas and
                           len(all_pods) == expected_replicas and len(pods) == expected_replicas and
                           len(ready_pods) == expected_replicas and
                           auth_count == expected_replicas and data_count == expected_replicas and
                           not (removed_uids or set()).intersection(current_uids))
            if fully_ready:
                stable_polls += 1
                pdb_status = self.get_json("poddisruptionbudget.policy",
                                           name=pdb.get("metadata", {}).get("name"),
                                           stage="PDB status query").get("status", {})
                snapshot = {
                    "desired_replicas": expected_replicas,
                    "ready_pods": len(ready_pods),
                    "auth_ready_endpoints": auth_count,
                    "data_ready_endpoints": data_count,
                    "pdb_current_healthy": pdb_status.get("currentHealthy"),
                    "pdb_desired_healthy": pdb_status.get("desiredHealthy"),
                    "pdb_disruptions_allowed": pdb_status.get("disruptionsAllowed"),
                }
                if stable_polls >= 3:
                    return snapshot
            else:
                stable_polls = 0
            time.sleep(2)
        raise RunnerError("readiness wait", "Deployment, Services, and EndpointSlices did not stabilize before the deadline")

    def image_digests(self) -> list[str]:
        digests: set[str] = set()
        for pod in self.pods():
            for container in pod.get("status", {}).get("containerStatuses", []):
                match = re.search(r"sha256:[0-9a-f]{64}", container.get("imageID", ""))
                if match:
                    digests.add(match.group(0))
        if not digests:
            raise RunnerError("image identity", "running Pods did not report immutable image digests")
        return sorted(digests)


def source_fingerprint() -> dict:
    head, tree = ensure_clean_source()
    return {"head": head, "tree": tree, "working_tree_clean": True}


def build_client(evidence_dir: Path, password_env: str) -> tuple[Path, str]:
    binary = evidence_dir / "j56k8s"
    build_env = os.environ.copy()
    build_env.pop(password_env, None)
    build_env.pop("ETCD_HBASE_J56_PASSWORD", None)
    output = execute([str(ROOT / "scripts/dev/go-j03.sh"), "-C", "testkit/go", "build",
                      "-trimpath", "-o", str(binary), "./cmd/j56k8s"],
                     stage="pinned Go client build", cwd=ROOT, timeout=900,
                     env=build_env)
    del output
    digest = hashlib.sha256(binary.read_bytes()).hexdigest()
    os.chmod(binary, 0o700)
    return binary, digest


def helm_upgrade(helm: str, args: argparse.Namespace, cluster: Kubernetes, *, install: bool,
                 replicas: int | None = None) -> None:
    cluster.verify_namespace()
    command = [helm, "upgrade"]
    if install:
        command.append("--install")
    else:
        command.append("--reuse-values")
    command.extend([args.release, str(CHART), "--kube-context", args.context,
                    "--namespace", args.namespace, "--values", str(args.values.resolve()),
                    "--wait", "--timeout", f"{args.timeout_seconds}s", "--history-max", "5"])
    if replicas is not None:
        command.extend(["--set", f"replicaCount={replicas}"])
    execute(command, stage="Helm install" if install else f"Helm replica change to {replicas}",
            timeout=args.timeout_seconds + 30)


def deployment_name(cluster: Kubernetes) -> str:
    deployments = cluster.get_json("deployments", selector=cluster.selector,
                                   stage="Deployment query").get("items", [])
    if len(deployments) != 1:
        raise RunnerError("Deployment query", "expected exactly one chart Deployment")
    name = deployments[0].get("metadata", {}).get("name")
    if not isinstance(name, str) or not name:
        raise RunnerError("Deployment query", "Deployment name is missing")
    return name


def record_stage(data: dict, directory: Path, name: str, detail: dict) -> None:
    data["stages"].append({"name": name, "detail": detail})
    write_evidence(directory, data)
    print(f"[J56] completed {name}")


def observe_stage(args, driver, evidence_dir, data, name, phase, detail, auth_refreshed, **extra):
    observation = driver.put_after(phase, args.timeout_seconds)
    record_stage(data, evidence_dir, name, {**detail, **observation,
                 "auth_refreshed_before_disruption": auth_refreshed, **extra})


def prepare_lifecycle(args, evidence_dir, data):
    helm = shutil.which("helm")
    kubectl = shutil.which("kubectl")
    if helm is None or kubectl is None:
        raise RunnerError("tool preflight", "Helm 3 and kubectl are required")
    if not os.environ.get(args.password_env):
        raise RunnerError("arguments", "the configured password environment variable is empty")

    verify_offline_chart(args)
    build_env = os.environ.copy()
    build_env.pop(args.password_env, None)
    build_env.pop("ETCD_HBASE_J56_PASSWORD", None)
    data["tool_versions"] = {
        "helm": execute([helm, "version", "--short"], stage="Helm version").strip(),
        "kubectl_client": json_output([kubectl, "version", "--client", "--output=json"],
                                       stage="kubectl version").get("clientVersion", {}).get("gitVersion", "unknown"),
        "go": execute([str(ROOT / "scripts/dev/go-j03.sh"), "-C", "testkit/go", "version"],
                      stage="Go version", cwd=ROOT, timeout=900, env=build_env).strip(),
    }
    data["source"] = source_fingerprint()
    data["chart_sha256"] = chart_digest()
    binary, client_sha256 = build_client(evidence_dir, args.password_env)
    data["client_binary_sha256"] = client_sha256
    write_evidence(evidence_dir, data)

    cluster = Kubernetes(kubectl, args.context, args.namespace, args.release, args.timeout_seconds)
    namespace = cluster.verify_namespace()
    data["target"] = {
        "context_sha256": hashlib.sha256(args.context.encode("utf-8")).hexdigest(),
        "namespace": args.namespace,
        "namespace_uid_sha256": hashlib.sha256(namespace.get("metadata", {}).get("uid", "").encode("utf-8")).hexdigest(),
        "namespace_label": NAMESPACE_LABEL,
        "cluster_version": cluster.namespace_version_snapshot(),
    }
    cluster.require_fresh_release(helm)
    record_stage(data, evidence_dir, "temporary namespace and fresh release preflight", {
        "namespace_label_verified": True, "release_absent": True,
    })

    initial_replicas, deployment, data_service = install_release(args, cluster, helm, evidence_dir, data)
    return helm, cluster, binary, initial_replicas, deployment, data_service


def install_release(args, cluster, helm, evidence_dir, data):
    data["release_may_remain_after_run"] = True
    write_evidence(evidence_dir, data)
    helm_upgrade(helm, args, cluster, install=True)
    data["release_retained_for_inspection"] = True
    write_evidence(evidence_dir, data)
    initial_deployment = cluster.get_json("deployments", selector=cluster.selector,
                                          stage="initial Deployment query").get("items", [])
    if len(initial_deployment) != 1:
        raise RunnerError("initial Deployment query", "expected exactly one chart Deployment")
    configured_replicas = initial_deployment[0].get("spec", {}).get("replicas", 1)
    if type(configured_replicas) is not int or configured_replicas < 1:
        raise RunnerError("initial Deployment query", "chart Deployment replica count is invalid")
    initial = cluster.wait_stable(configured_replicas)
    initial_replicas = initial["desired_replicas"]
    if initial_replicas < 1:
        raise RunnerError("initial readiness", "Deployment has no replicas")
    # The first wait uses the chart's declared value, so all replicas must converge to that value.
    data["stages"].append({"name": "initial rollout", "detail": initial})
    data["image_digests"] = cluster.image_digests()
    deployment, auth_service, data_service, _ = cluster.objects()
    publish_not_ready = auth_service.get("spec", {}).get("publishNotReadyAddresses", False)
    if publish_not_ready is not True:
        raise RunnerError("auth Service routing", "auth Service must publish endpoints before Pod readiness")
    data["auth_service_publish_not_ready_addresses"] = publish_not_ready
    write_evidence(evidence_dir, data)
    print("[J56] completed initial rollout")

    return initial_replicas, deployment, data_service


def single_pod(args, cluster, driver, initial_replicas, evidence_dir, data):
    pods = cluster.pods()
    if not pods:
        raise RunnerError("single Pod deletion", "Deployment has no Ready Pod to delete")
    old_uid = pods[0].get("metadata", {}).get("uid")
    pod_name = pods[0].get("metadata", {}).get("name")
    if not old_uid or not pod_name:
        raise RunnerError("single Pod deletion", "Ready Pod identity is incomplete")
    auth_refreshed = driver.reauthenticate(args.timeout_seconds)
    cluster.call(["delete", "pod", pod_name, "--namespace", args.namespace,
                  "--wait=true", "--timeout", f"{args.timeout_seconds}s"],
                 stage="single Pod deletion", timeout=args.timeout_seconds + 30)
    detail = cluster.wait_stable(initial_replicas, removed_uids={old_uid})
    observe_stage(args, driver, evidence_dir, data, "single Pod deletion and Go reconnect",
                  "pod-delete", detail, auth_refreshed, replaced_pod_count=1)


def full_rebuild(args, cluster, driver, initial_replicas, evidence_dir, data, deployment, data_service, auth_service):
    pods = cluster.pods()
    old_uids = {item.get("metadata", {}).get("uid") for item in pods if item.get("metadata", {}).get("uid")}
    if len(old_uids) != initial_replicas:
        raise RunnerError("full Pod rebuild", "Deployment Pod identities are incomplete before rebuild")
    auth_refreshed = driver.reauthenticate(args.timeout_seconds)
    cluster.call(["delete", "pods", "--namespace", args.namespace, "--selector", cluster.selector,
                  "--wait=false"], stage="full Pod rebuild", timeout=60)
    deployment_id = deployment.get("metadata", {}).get("name")
    data_service_id = data_service.get("metadata", {}).get("name")
    auth_service_id = auth_service.get("metadata", {}).get("name")
    if not deployment_id or not data_service_id or not auth_service_id:
        raise RunnerError("full Pod rebuild", "Deployment or Service name is missing")
    data_unready = cluster.wait_new_auth_route(deployment_id, data_service_id, auth_service_id,
                                              initial_replicas, old_uids)
    fresh_authentication_during_data_unready = driver.fresh_authenticate(args.timeout_seconds)
    if cluster.new_auth_route_snapshot(deployment_id, data_service_id, auth_service_id,
                                       initial_replicas, old_uids) is None:
        raise RunnerError("auth Service routing", "new auth route or data-unready window changed during authentication")
    detail = cluster.wait_stable(initial_replicas, removed_uids=old_uids)
    observe_stage(args, driver, evidence_dir, data, "full Pod rebuild and Go reconnect",
                  "full-pod-rebuild", detail, auth_refreshed,
                  fresh_authentication_during_data_unready=fresh_authentication_during_data_unready,
                  data_unready_observation=data_unready, replaced_pod_count=len(old_uids))


def rolling_restart(args, cluster, driver, initial_replicas, evidence_dir, data):
    old_uids = {item.get("metadata", {}).get("uid") for item in cluster.pods()
                if item.get("metadata", {}).get("uid")}
    name = deployment_name(cluster)
    auth_refreshed = driver.reauthenticate(args.timeout_seconds)
    cluster.call(["rollout", "restart", "deployment", name, "--namespace", args.namespace],
                 stage="rolling restart")
    detail = cluster.wait_stable(initial_replicas, removed_uids=old_uids)
    observe_stage(args, driver, evidence_dir, data, "rolling restart and Go reconnect",
                  "rolling-restart", detail, auth_refreshed, replaced_pod_count=len(old_uids))


def scale_up(args, cluster, driver, initial_replicas, evidence_dir, data, helm):
    old_uids = {item.get("metadata", {}).get("uid") for item in cluster.pods()
                if item.get("metadata", {}).get("uid")}
    scaled_up = initial_replicas + 1
    auth_refreshed = driver.reauthenticate(args.timeout_seconds)
    helm_upgrade(helm, args, cluster, install=False, replicas=scaled_up)
    detail = cluster.wait_stable(scaled_up)
    current_uids = {item.get("metadata", {}).get("uid") for item in cluster.pods()
                    if item.get("metadata", {}).get("uid")}
    new_pod_count = len(current_uids - old_uids)
    if new_pod_count != 1 or not old_uids.issubset(current_uids):
        raise RunnerError("scale up", "scale-up did not add exactly one Pod while retaining existing Pods")
    observe_stage(args, driver, evidence_dir, data, "scale up and Go client request",
                  "scale-up", detail, auth_refreshed, previous_replicas=initial_replicas,
                  new_pod_count=new_pod_count)
    return current_uids


def scale_down(args, cluster, driver, initial_replicas, evidence_dir, data, helm, scale_down_old_uids):
    auth_refreshed = driver.reauthenticate(args.timeout_seconds)
    helm_upgrade(helm, args, cluster, install=False, replicas=initial_replicas)
    detail = cluster.wait_stable(initial_replicas)
    current_uids = {item.get("metadata", {}).get("uid") for item in cluster.pods()
                    if item.get("metadata", {}).get("uid")}
    removed_pod_count = len(scale_down_old_uids - current_uids)
    if removed_pod_count != 1:
        raise RunnerError("scale down", "scale-down did not remove exactly one Pod")
    observe_stage(args, driver, evidence_dir, data, "scale down and Go client request",
                  "scale-down", detail, auth_refreshed, previous_replicas=initial_replicas + 1,
                  removed_pod_count=removed_pod_count)


def run_lifecycle(args: argparse.Namespace, evidence_dir: Path, data: dict) -> None:
    helm, cluster, binary, replicas, deployment, data_service = prepare_lifecycle(args, evidence_dir, data)
    driver = create_client_driver(args, binary, evidence_dir)
    try:
        initial_client = driver.start(args.timeout_seconds)
        record_stage(data, evidence_dir, "Go client auth and TLS readiness", initial_client)
        single_pod(args, cluster, driver, replicas, evidence_dir, data)
        _, auth_service, _, _ = cluster.objects()
        full_rebuild(args, cluster, driver, replicas, evidence_dir, data, deployment, data_service, auth_service)
        rolling_restart(args, cluster, driver, replicas, evidence_dir, data)
        current_uids = scale_up(args, cluster, driver, replicas, evidence_dir, data, helm)
        scale_down(args, cluster, driver, replicas, evidence_dir, data, helm, current_uids)
        data["hpa"] = {"rendered": False, "reason": "no runtime scaling metric has been validated"}
        data["per_instance_request_and_stream_distribution"] = "not measured; J71/J75 follow-up evidence required"
        driver.close(args.timeout_seconds)
        driver = None
        data["release_retained_for_inspection"] = True
    finally:
        if driver is not None:
            driver.abort()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", required=True, help="explicit kubeconfig context")
    parser.add_argument("--namespace", required=True, help="pre-created namespace labeled for J56 temporary use")
    parser.add_argument("--release", required=True, help="new Helm release name")
    parser.add_argument("--values", required=True, type=Path, help="complete environment-specific Helm values file")
    parser.add_argument("--auth-endpoint", required=True, help="reachable auth Service host:port")
    parser.add_argument("--data-endpoint", required=True, help="reachable data Service host:port")
    parser.add_argument("--tls-server-name", required=True, help="TLS name in the Service certificate")
    parser.add_argument("--expected-client-url", required=True, help="HTTPS URL expected in MemberList")
    parser.add_argument("--ca", required=True, type=Path, help="CA bundle for the Service certificate")
    parser.add_argument("--cert", type=Path, help="optional mTLS client certificate")
    parser.add_argument("--key", type=Path, help="optional mTLS client private key")
    parser.add_argument("--username", required=True, help="etcd Authenticate username")
    parser.add_argument("--password-env", default="ETCD_HBASE_J56_PASSWORD",
                        help="environment variable containing the password")
    parser.add_argument("--timeout-seconds", type=int, default=600,
                        help="bounded rollout and client-operation deadline")
    parser.add_argument("--evidence-dir", type=Path, help="new private evidence directory outside the repository")
    parser.add_argument("--apply", action="store_true",
                        help="install and disrupt resources in the explicitly named temporary namespace")
    return parser


def main() -> int:
    args = build_parser().parse_args()
    try:
        validate_arguments(args, apply=args.apply)
        if not args.apply:
            verify_offline_chart(args)
            print("J56 plan only: offline chart checks passed; no Kubernetes API was contacted or changed.")
            print("Pass --apply only for a fresh namespace labeled " + NAMESPACE_LABEL + "=true.")
            return 0

        evidence_dir = make_evidence_dir(args.evidence_dir)
        data = {
            "schema": "etcd-hbase-j56-kubernetes-evidence/v1",
            "run_id": str(uuid.uuid4()),
            "status": "running",
            "namespace_safety_label": NAMESPACE_LABEL,
            "chart_sha256": chart_digest(),
            "stages": [],
            "release_retained_for_inspection": False,
            "release_may_remain_after_run": False,
        }
        write_evidence(evidence_dir, data)
        try:
            run_lifecycle(args, evidence_dir, data)
        except RunnerError as error:
            data["status"] = "failed"
            data["failure_stage"] = error.stage
            write_evidence(evidence_dir, data)
            print(f"J56 Kubernetes runner failed during {error.stage}; see private evidence report.", file=sys.stderr)
            print(str(evidence_dir / "j56-kubernetes-evidence.json"), file=sys.stderr)
            return 1
        except Exception:
            data["status"] = "failed"
            data["failure_stage"] = "unexpected runner error"
            write_evidence(evidence_dir, data)
            print("J56 Kubernetes runner failed unexpectedly; see private evidence report.", file=sys.stderr)
            print(str(evidence_dir / "j56-kubernetes-evidence.json"), file=sys.stderr)
            return 1
        data["status"] = "passed"
        data["acceptance_scope"] = [
            "temporary Kubernetes Pod deletion and replacement",
            "all Pod rebuild",
            "Deployment rolling restart",
            "scale up and scale down",
            "TLS-authenticated Go client Range and Watch across each lifecycle event",
            "member-directory HTTPS client URL remains advertised",
        ]
        write_evidence(evidence_dir, data)
        print("J56 Kubernetes lifecycle checks passed. Per-instance distribution and HPA remain unmeasured.")
        print(str(evidence_dir / "j56-kubernetes-evidence.json"))
        return 0
    except RunnerError as error:
        print(f"J56 Kubernetes runner failed during {error.stage}: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
