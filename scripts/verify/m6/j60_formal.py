"""Fail-closed offline and isolated formal J60.2 Milvus verification."""

from __future__ import annotations

import argparse
import base64
import json
import os
import re
import secrets
import shlex
import stat
import sys
import tempfile
import time
import xml.etree.ElementTree as ET
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.verify.m6.audit_client import empty_range_audit
from scripts.verify.m6.common import (
    M6VerificationError,
    parse_json_safely,
    read_bytes_safely,
    read_json_safely,
    require_non_sensitive,
    sha256_bytes,
    write_json_atomic,
)
from scripts.verify.m6.j60_smoke import (
    _cleanup_kafka_topics, _list_kafka_topics, _render_chart_values, _verify_live_chart,
)
from scripts.verify.m6.orchestrator import (
    ClusterHandle,
    CommandResult,
    CommandRunner,
    SubprocessCommandRunner,
)
from scripts.verify.m6.schema import validate_environment_manifest, validate_evidence

DEFAULT_VALUES = ROOT / "deploy/milvus/values-formal-template.yaml"
DEFAULT_MANIFEST = ROOT / "config/examples/m6/formal-manifest.example.json"
DEFAULT_POLICY = ROOT / "deploy/milvus/k8s/networkpolicy-no-kafka-egress.yaml"
DEFAULT_CASE = ROOT / "testkit/cases/m6/J60.2.json"
HELPER_APPROVALS = ROOT / "deploy/milvus/j67-helper-approved-images.json"
CHART_COMPONENTS = {
    "mixcoord": "mixCoordinator",
    "streamingnode": "streamingNode",
    "proxy": "proxy",
    "datanode": "dataNode",
    "querynode": "queryNode",
}
REQUIRED_COMPONENTS = frozenset(CHART_COMPONENTS)
REQUIRED_SCENARIOS = (
    "J60.2-j55-empty-table-group-active",
    "J60.2-j51-auth-registry-bound",
    "J60.2-etcd-members-healthy-and-no-alarms",
    "J60.2-distributed-milvus-cold-start",
    "J60.2-global-key-path-crud",
    "J60.2-no-kafka-client-or-config",
    "J60.2-kafka-egress-denied",
)
OFFLINE_SCENARIO = "J60.2-offline-formal-contract"
ALLOWED_RUNTIME_EGRESS = {
    ("TCP", 53), ("UDP", 53), ("TCP", 88), ("UDP", 88),
    ("TCP", 2181), ("TCP", 2379), ("TCP", 2380),
    ("TCP", 16000), ("TCP", 16020),
}
KAFKA_PORTS = frozenset({9092, 9093, 9094, 9096, 29092})
_ENVIRONMENT_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,127}\Z")
_DIGEST = re.compile(r"sha256:[0-9a-f]{64}\Z")
_DNS_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\Z")
_OCI_REPOSITORY = re.compile(r"[a-z0-9][a-z0-9._/-]{0,254}\Z")
_OCI_TAG = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}\Z")
_APPROVAL_ID = re.compile(r"[a-z0-9][a-z0-9._-]{0,63}\Z")
_MISSING = object()


class ExternalBlockerError(M6VerificationError):
    """A validated release artifact or an isolated environment is unavailable."""


@dataclass(frozen=True)
class FormalInputs:
    values: dict[str, Any]
    manifest: dict[str, Any]
    case: dict[str, Any]
    manifest_bytes: bytes
    policy: dict[str, Any] | None


@dataclass
class ApplyState:
    release: str
    operation_deadline: float
    total_deadline: float
    evidence_directory: Path
    touched_keys: list[tuple[str, str]]
    topic_prefix: str
    release_attempted: bool = False
    cleanup_failed: bool = False
    table_group_isolated: bool = False
    helper_image_id: str | None = None


def _read_json_yaml(path: str | Path) -> tuple[Any, bytes]:
    raw = read_bytes_safely(path)
    return parse_json_safely(raw), raw


def _mapping(value: Any, label: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise M6VerificationError(f"{label} must be an object")
    return value


def _only_fields(value: Mapping[str, Any], fields: set[str], label: str) -> None:
    if set(value) != fields:
        raise M6VerificationError(f"{label} has missing or unsupported fields")


def _nonempty_text(value: Any, label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise M6VerificationError(f"{label} must be non-empty text")
    return value


def _positive_integer(value: Any, label: str) -> int:
    if type(value) is not int or value < 1:
        raise M6VerificationError(f"{label} must be a positive integer")
    return value


def _endpoint_host(endpoint: str) -> str:
    try:
        parsed = urlsplit(endpoint if "://" in endpoint else "https://" + endpoint)
        port = parsed.port
    except ValueError as error:
        raise M6VerificationError("etcd endpoint is invalid") from error
    if parsed.scheme != "https" or not parsed.hostname or not 1 <= (port or 0) <= 65535:
        raise M6VerificationError("formal etcd endpoints must use HTTPS and a valid port")
    if parsed.username or parsed.password or parsed.path or parsed.query or parsed.fragment:
        raise M6VerificationError("etcd endpoint contains unsupported components")
    hostname = parsed.hostname.lower()
    if any(_DNS_LABEL.fullmatch(label) is None for label in hostname.split(".")):
        raise M6VerificationError("etcd endpoint hostname is not a DNS name")
    return hostname


def _san_covers(hostname: str, sans: Sequence[str]) -> bool:
    if hostname in sans:
        return True
    return any(
        san.startswith("*.") and hostname.endswith(san[1:])
        and hostname.count(".") == san.count(".")
        for san in sans
    )


def _validate_case(case: Any) -> dict[str, Any]:
    checked = _mapping(case, "J60.2 case")
    _only_fields(checked, {"schema", "task", "scenario_ids", "not_covered"}, "J60.2 case")
    if checked.get("schema") != "m6-testkit-case/v1" or checked.get("task") != "J60.2":
        raise M6VerificationError("J60.2 case identity is invalid")
    if checked.get("scenario_ids") != list(REQUIRED_SCENARIOS):
        raise M6VerificationError("J60.2 case omits a mandatory cold-start scenario")
    not_covered = checked.get("not_covered")
    if not isinstance(not_covered, list) or not not_covered or any(
        not isinstance(item, str) or not item.strip() for item in not_covered
    ):
        raise M6VerificationError("J60.2 case must list uncovered verification boundaries")
    return checked


def _validate_policy(policy: Any) -> dict[str, Any]:
    checked = _mapping(policy, "J60.1 NetworkPolicy")
    if checked.get("apiVersion") != "networking.k8s.io/v1" or checked.get("kind") != "NetworkPolicy":
        raise M6VerificationError("J60.1 NetworkPolicy identity is invalid")
    metadata = _mapping(checked.get("metadata"), "NetworkPolicy metadata")
    spec = _mapping(checked.get("spec"), "NetworkPolicy spec")
    if metadata.get("name") != "etcd-hbase-no-kafka-egress":
        raise M6VerificationError("J60.1 no-Kafka NetworkPolicy is missing")
    selector = _mapping(spec.get("podSelector"), "NetworkPolicy Pod selector")
    labels = _mapping(selector.get("matchLabels"), "NetworkPolicy selector labels")
    if labels.get("app.kubernetes.io/name") != "etcd-hbase-runtime":
        raise M6VerificationError("NetworkPolicy does not select etcd-hbase runtime Pods")
    policy_types = spec.get("policyTypes")
    rules = spec.get("egress")
    if not isinstance(policy_types, list) or "Egress" not in policy_types:
        raise M6VerificationError("NetworkPolicy does not restrict egress")
    if not isinstance(rules, list) or not rules:
        raise M6VerificationError("NetworkPolicy egress allowlist is missing")
    for rule in rules:
        _validate_policy_rule(rule)
    return checked


def _validate_policy_rule(value: Any) -> None:
    rule = _mapping(value, "NetworkPolicy egress rule")
    _only_fields(rule, {"to", "ports"}, "NetworkPolicy egress rule")
    peers, ports = rule["to"], rule["ports"]
    if not isinstance(peers, list) or not peers or not isinstance(ports, list) or not ports:
        raise M6VerificationError("NetworkPolicy egress must have bounded peers and ports")
    for port in ports:
        entry = _mapping(port, "NetworkPolicy port")
        _only_fields(entry, {"protocol", "port"}, "NetworkPolicy port")
        identity = (entry.get("protocol"), entry.get("port"))
        if type(entry.get("port")) is not int or identity not in ALLOWED_RUNTIME_EGRESS:
            raise M6VerificationError("NetworkPolicy allows Kafka or unapproved egress")
        if entry["port"] in KAFKA_PORTS:
            raise M6VerificationError("NetworkPolicy allows Kafka broker egress")
    for peer in peers:
        _validate_policy_peer(peer)
        _validate_peer_port_pair(peer, ports)


def _validate_peer_port_pair(peer: Mapping[str, Any], ports: Sequence[Mapping[str, Any]]) -> None:
    namespace = peer.get("namespaceSelector", {}).get("matchLabels", {}).get("kubernetes.io/metadata.name")
    category = namespace or "internal"
    allowed = {
        "hbase": {("TCP", 16000), ("TCP", 16020), ("TCP", 2181)},
        "security": {("TCP", 88), ("UDP", 88)},
        "kube-system": {("TCP", 53), ("UDP", 53)},
        "internal": {("TCP", 2379), ("TCP", 2380)},
    }
    if category not in allowed or any((port["protocol"], port["port"]) not in allowed[category] for port in ports):
        raise M6VerificationError("NetworkPolicy peer and port combination is outside the J60.1 allowlist")


def _validate_policy_peer(value: Any) -> None:
    peer = _mapping(value, "NetworkPolicy peer")
    if "ipBlock" in peer or not peer or set(peer) - {"namespaceSelector", "podSelector"}:
        raise M6VerificationError("NetworkPolicy peer is not a bounded namespace or Pod selector")
    namespace = peer.get("namespaceSelector")
    pod = peer.get("podSelector")
    namespace_labels: Mapping[str, Any] = {}
    pod_labels: Mapping[str, Any] = {}
    if namespace is not None:
        namespace_object = _mapping(namespace, "NetworkPolicy namespace selector")
        _only_fields(namespace_object, {"matchLabels"}, "NetworkPolicy namespace selector")
        namespace_labels = _mapping(namespace_object["matchLabels"], "namespace labels")
    if pod is not None:
        pod_object = _mapping(pod, "NetworkPolicy Pod selector")
        _only_fields(pod_object, {"matchLabels"}, "NetworkPolicy Pod selector")
        pod_labels = _mapping(pod_object["matchLabels"], "Pod labels")
    if not namespace_labels and pod_labels.get("app.kubernetes.io/name") != "etcd-hbase-runtime":
        raise M6VerificationError("NetworkPolicy permits an unapproved Kafka or external peer")
    if namespace_labels:
        namespace_name = namespace_labels.get("kubernetes.io/metadata.name")
        if set(namespace_labels) != {"kubernetes.io/metadata.name"}:
            raise M6VerificationError("NetworkPolicy namespace selector is not exact")
        if namespace_name not in {"hbase", "security", "kube-system"}:
            raise M6VerificationError("NetworkPolicy permits an unapproved egress namespace")
        expected = {
            "security": {"app.kubernetes.io/name": "kerberos-kdc"},
            "kube-system": {"k8s-app": "kube-dns"},
        }
        if namespace_name in expected and pod_labels != expected[namespace_name]:
            raise M6VerificationError("NetworkPolicy permits an unapproved peer in a system namespace")


def _validate_values(values: Any, manifest: Any, policy: Any, case: Any) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any]]:
    require_non_sensitive({"values": values, "manifest": manifest, "policy": policy, "case": case})
    checked_values = _mapping(values, "formal values")
    _only_fields(checked_values, {"etcd", "mq", "kafka", "networkPolicy", "etcd_hbase", "milvus"}, "formal values")
    checked_manifest = validate_environment_manifest(manifest)
    checked_case = _validate_case(case)
    checked_policy = _validate_policy(policy)
    _validate_formal_contract(checked_values, checked_manifest, checked_policy)
    for key, _ in _walk_sensitive(checked_values):
        if key.lower() in {"password", "token", "privatekey", "clientsecret", "credential"}:
            raise M6VerificationError("formal values may reference Secrets but cannot contain credential values")
    return checked_values, checked_manifest, checked_policy, checked_case


def _validate_helper_provenance(
    values: Mapping[str, Any], manifest: Mapping[str, Any],
    approvals: Mapping[str, Mapping[str, Any]], approvals_sha256: str,
) -> None:
    provenance = _mapping(manifest.get("helper_provenance"), "J67 helper provenance")
    _only_fields(provenance, {
        "approval_id", "approval_manifest_sha256", "repository", "tag", "digest", "provenance",
    }, "J67 helper provenance")
    if (provenance.get("approval_manifest_sha256") != approvals_sha256):
        raise M6VerificationError("J67 helper provenance must reference the approved manifest")
    approval_id = _nonempty_text(provenance.get("approval_id"), "J67 helper approval id")
    approval = approvals.get(approval_id)
    if approval is None:
        raise M6VerificationError("J67 helper image is not in the approved image manifest")
    for field in ("repository", "tag", "digest", "provenance"):
        if provenance.get(field) != approval[field]:
            raise M6VerificationError("J67 helper provenance differs from its approved record")
    init_containers = _mapping(values.get("milvus"), "Milvus values").get("initContainers")
    if not isinstance(init_containers, list) or len(init_containers) != 1:
        raise M6VerificationError("one J67 startup readiness initContainer is required")
    init = _mapping(init_containers[0], "J67 initContainer")
    repository, tag, digest = _validate_image_reference(init.get("image"), "J67 healthcheck image")
    if (repository, tag, digest) != (
        approval["repository"], approval["tag"], approval["digest"],
    ):
        raise M6VerificationError("J67 helper image differs from its approved provenance")


def _validate_formal_contract(values: dict[str, Any], manifest: dict[str, Any], policy: dict[str, Any]) -> None:
    if "helper_provenance" not in manifest:
        raise M6VerificationError("formal execution requires approved J67 helper provenance")
    etcd = _mapping(values.get("etcd"), "etcd values")
    _only_fields(etcd, {
        "use", "endpoints", "auth", "tls", "rootPath", "metaSubPath", "kvSubPath",
        "configSubPath", "requestTimeoutMs", "paginationSize",
    }, "etcd values")
    if etcd.get("use") != {"embed": False}:
        raise M6VerificationError("embedded etcd is forbidden")
    endpoints = etcd.get("endpoints")
    if not isinstance(endpoints, list) or not endpoints:
        raise M6VerificationError("formal etcd endpoints are required")
    if any(not isinstance(endpoint, str) for endpoint in endpoints) or len(set(endpoints)) != len(endpoints):
        raise M6VerificationError("formal etcd endpoints must be unique strings")
    _validate_etcd_paths(etcd)
    etcd_hbase = _mapping(values.get("etcd_hbase"), "etcd-hbase values")
    _only_fields(etcd_hbase, {
        "serviceName", "namespace", "deploymentName", "replicaCount", "authMode", "image",
        "healthcheck", "runtimePath", "configPath",
    }, "etcd-hbase values")
    required_replicas = _positive_integer(etcd_hbase.get("replicaCount"), "etcd-hbase replicaCount")
    if (required_replicas < 3 or manifest["etcd_hbase"]["replica_count"] < 3
            or required_replicas != manifest["etcd_hbase"]["replica_count"]):
        raise M6VerificationError("formal etcd-hbase requires at least three replicas")
    _validate_secret_name(etcd_hbase.get("namespace"), "etcd-hbase namespace")
    if manifest["etcd_hbase"]["tls_enabled"] is not True or etcd_hbase.get("authMode") not in {
        "SECURE_KERBEROS", "SECURE_PASSWORD_ADAPTER",
    }:
        raise M6VerificationError("formal etcd-hbase requires TLS and a secure backend identity")
    if manifest["etcd_hbase"]["auth_mode"] != etcd_hbase["authMode"]:
        raise M6VerificationError("manifest and template backend authentication modes differ")
    _validate_etcd_tls(values, endpoints, etcd_hbase)
    _validate_network_policy_reference(values.get("networkPolicy"))
    _validate_milvus(values, manifest)
    approvals_bytes, approvals = _load_helper_approvals(HELPER_APPROVALS)
    _validate_helper_provenance(
        values, manifest, approvals, sha256_bytes(approvals_bytes),
    )
    _validate_policy_excludes_brokers(policy, values["kafka"]["address"])
    digest = etcd_hbase.get("image")
    image = _mapping(digest, "etcd-hbase image")
    _only_fields(image, {"repository", "digest"}, "etcd-hbase image")
    if not _DIGEST.fullmatch(_nonempty_text(image.get("digest"), "etcd-hbase image digest")):
        raise M6VerificationError("etcd-hbase image digest is invalid")
    if image["digest"] != manifest["etcd_hbase"]["package_or_image_digest"]:
        raise M6VerificationError("manifest does not match the pinned etcd-hbase image digest")
    if not _nonempty_text(image.get("repository"), "etcd-hbase image repository"):
        raise M6VerificationError("etcd-hbase image repository is missing")
    if etcd_hbase.get("deploymentName") != "etcd-hbase-runtime":
        raise M6VerificationError("etcd-hbase deployment selector is invalid")
    if etcd_hbase.get("runtimePath") != "/app" or etcd_hbase.get("configPath") != "/app":
        raise M6VerificationError("runtime package inspection paths are not supported")


def _validate_apply_helper_provenance(inputs: FormalInputs) -> None:
    provenance = _mapping(inputs.manifest.get("helper_provenance"), "J67 helper provenance")
    approvals_bytes, approvals = _load_helper_approvals(HELPER_APPROVALS)
    if not approvals:
        raise ExternalBlockerError(
            "J67 helper provenance is approved by an empty checked-in approval manifest"
        )
    if provenance.get("approval_manifest_sha256") != sha256_bytes(approvals_bytes):
        raise M6VerificationError("J67 helper approval manifest digest is stale")
    _validate_helper_provenance(
        inputs.values, inputs.manifest, approvals, sha256_bytes(approvals_bytes),
    )
    approval_id = _nonempty_text(provenance.get("approval_id"), "J67 helper approval id")
    if approval_id not in approvals:
        raise M6VerificationError("J67 helper image is not in the approved image manifest")


def _validate_policy_excludes_brokers(policy: Mapping[str, Any], broker_list: str) -> None:
    broker_ports = {int(broker.rpartition(":")[2]) for broker in broker_list.split(",")}
    rules = policy["spec"]["egress"]
    if any(port["port"] in broker_ports for rule in rules for port in rule["ports"]):
        raise M6VerificationError("J60.1 NetworkPolicy allows a configured Kafka broker port")


def _validate_etcd_paths(etcd: Mapping[str, Any]) -> None:
    path_pattern = re.compile(r"[A-Za-z0-9._/-]{1,128}\Z")
    for field in ("rootPath", "metaSubPath", "kvSubPath", "configSubPath"):
        value = _nonempty_text(etcd.get(field), f"etcd {field}")
        parts = value.strip("/").split("/")
        if (path_pattern.fullmatch(value) is None or not any(parts)
                or any(not part or part in {".", ".."} for part in parts)
                or value.startswith("/") or value.endswith("/")):
            raise M6VerificationError(f"etcd {field} is not a bounded key path")
    request_timeout = etcd.get("requestTimeoutMs")
    pagination_size = etcd.get("paginationSize")
    if type(request_timeout) is not int or not 1 <= request_timeout <= 600_000:
        raise M6VerificationError("etcd requestTimeoutMs is outside the supported range")
    if type(pagination_size) is not int or not 1 <= pagination_size <= 1_000_000:
        raise M6VerificationError("etcd paginationSize is outside the supported range")


def _validate_etcd_tls(values: dict[str, Any], endpoints: Sequence[Any], etcd_hbase: dict[str, Any]) -> None:
    etcd = values["etcd"]
    auth = _mapping(etcd.get("auth"), "Milvus etcd auth")
    tls = _mapping(etcd.get("tls"), "Milvus etcd TLS")
    _only_fields(auth, {"enabled", "secretName", "usernameKey", "passwordKey"}, "Milvus etcd auth")
    _only_fields(tls, {"enabled", "secretName", "caKey", "certKey", "keyKey", "serverName", "certificateSans"}, "Milvus etcd TLS")
    if auth.get("enabled") is not True or tls.get("enabled") is not True:
        raise M6VerificationError("Milvus etcd authentication and TLS must be enabled")
    _validate_secret_name(auth.get("secretName"), "etcd auth Secret")
    _validate_secret_key(auth.get("usernameKey"), "etcd auth username key")
    _validate_secret_key(auth.get("passwordKey"), "etcd auth password key")
    if auth["usernameKey"] == auth["passwordKey"]:
        raise M6VerificationError("etcd username and password must use separate Secret keys")
    for field in ("secretName", "caKey", "certKey", "keyKey", "serverName"):
        _nonempty_text(tls.get(field), f"etcd TLS {field}")
    _validate_secret_name(tls["secretName"], "etcd TLS Secret")
    for field in ("caKey", "certKey", "keyKey"):
        _validate_secret_key(tls[field], f"etcd TLS {field}")
    if len({tls["caKey"], tls["certKey"], tls["keyKey"]}) != 3:
        raise M6VerificationError("etcd TLS Secret keys must be distinct")
    if any(_DNS_LABEL.fullmatch(label) is None for label in tls["serverName"].split(".")):
        raise M6VerificationError("etcd TLS serverName must be a DNS name")
    sans = tls.get("certificateSans")
    if not isinstance(sans, list) or not sans or any(not isinstance(name, str) for name in sans):
        raise M6VerificationError("etcd certificate SAN list is missing")
    if not _san_covers(tls["serverName"], sans):
        raise M6VerificationError("etcd certificate SAN does not cover the configured TLS server name")
    service_name = etcd_hbase.get("serviceName")
    if not isinstance(service_name, str) or _DNS_LABEL.fullmatch(service_name) is None:
        raise M6VerificationError("etcd-hbase data Service name is invalid")
    for endpoint in endpoints:
        host = _endpoint_host(_nonempty_text(endpoint, "etcd endpoint"))
        parsed = urlsplit(endpoint)
        if parsed.port != 2379:
            raise M6VerificationError("formal etcd data endpoints must use port 2379")
        if host.split(".", 1)[0] != service_name:
            raise M6VerificationError("Milvus etcd endpoint must target the etcd-hbase data Service")
        if not _san_covers(host, sans):
            raise M6VerificationError("etcd certificate SAN does not cover a configured endpoint")
    readiness = _mapping(etcd_hbase.get("healthcheck"), "J67 readiness configuration")
    _only_fields(readiness, {"configMapName", "mountPath", "script", "serviceName", "probeMode", "etcdctlVersion"}, "J67 readiness configuration")
    if (readiness.get("serviceName") != service_name or readiness.get("probeMode") != "ready"
            or readiness.get("etcdctlVersion") != "v3.5.23"
            or readiness.get("script") != "/opt/m6/scripts/ops/etcd-hbase-healthcheck.sh"
            or readiness.get("mountPath") != "/opt/m6"):
        raise M6VerificationError("J67 readiness must probe the TLS data Service")
    _nonempty_text(readiness.get("configMapName"), "J67 healthcheck ConfigMap")
    _validate_init_container(values, endpoints, auth, tls, readiness)


def _validate_secret_name(value: Any, label: str) -> None:
    name = _nonempty_text(value, label)
    if _DNS_LABEL.fullmatch(name) is None:
        raise M6VerificationError(f"{label} is not a DNS label")


def _validate_secret_key(value: Any, label: str) -> None:
    key = _nonempty_text(value, label)
    if re.fullmatch(r"[A-Za-z0-9._-]{1,253}", key) is None:
        raise M6VerificationError(f"{label} is invalid")


def _validate_init_container(values: dict[str, Any], endpoints: Sequence[Any], auth: dict[str, Any], tls: dict[str, Any], readiness: dict[str, Any]) -> None:
    milvus = _mapping(values.get("milvus"), "Milvus values")
    init_containers = milvus.get("initContainers")
    if not isinstance(init_containers, list) or len(init_containers) != 1:
        raise M6VerificationError("one J67 startup readiness initContainer is required")
    container = _mapping(init_containers[0], "J67 initContainer")
    _only_fields(container, {
        "name", "image", "command", "serviceName", "configMapName", "publishNotReadyAddresses",
        "authSecretName", "tlsSecretName", "env", "volumeMounts",
    }, "J67 initContainer")
    command = container.get("command")
    if not isinstance(command, list) or any(not isinstance(part, str) for part in command):
        raise M6VerificationError("J67 initContainer command is invalid")
    command_text = " ".join(command).lower()
    if "auth-bootstrap" in command_text or "auth-bootstrap" in json.dumps(container).lower():
        raise M6VerificationError("J67 readiness must never probe auth-bootstrap")
    expected_command = _j67_probe_shell_command(readiness, endpoints)
    if command != ["/bin/sh", "-ec", expected_command]:
        raise M6VerificationError("J67 initContainer command differs from the bounded TLS/Auth probe")
    if (container.get("serviceName") != readiness["serviceName"]
            or container.get("configMapName") != readiness["configMapName"]
            or container.get("publishNotReadyAddresses") is not False
            or container.get("authSecretName") != auth["secretName"]
            or container.get("tlsSecretName") != tls["secretName"]):
        raise M6VerificationError("J67 initContainer target or Secret mounts are inconsistent")
    if readiness["script"] not in command_text or not any(endpoint in command_text for endpoint in endpoints):
        raise M6VerificationError("J67 initContainer does not call the pinned data-Service probe")
    _validate_healthcheck_credentials(container.get("env"), auth)
    _validate_healthcheck_mounts(container.get("volumeMounts"), readiness)
    _validate_image_reference(container.get("image"), "J67 healthcheck image")
    volume = _mapping(milvus.get("healthcheckVolume"), "J67 healthcheck volume")
    _only_fields(volume, {"name", "configMapName", "mountPath", "defaultMode", "items"}, "J67 healthcheck volume")
    if (volume.get("name") != readiness["configMapName"]
            or volume.get("configMapName") != readiness["configMapName"]
            or volume.get("mountPath") != readiness["mountPath"]
            or volume.get("defaultMode") != 365
            or volume.get("items") != _j67_configmap_items()):
        raise M6VerificationError("J67 script volume is not mounted at the declared path")
    tls_volume = _mapping(milvus.get("tlsVolume"), "etcd-hbase client TLS volume")
    _only_fields(tls_volume, {"name", "secretName", "mountPath", "items"}, "etcd-hbase client TLS volume")
    if (tls_volume.get("name") != "etcd-hbase-client-tls"
            or tls_volume.get("secretName") != tls["secretName"]
            or tls_volume.get("mountPath") != "/etc/etcd-hbase/tls"
            or tls_volume.get("items") != [
                {"key": tls["caKey"], "path": "ca.crt"},
                {"key": tls["certKey"], "path": "client.crt"},
                {"key": tls["keyKey"], "path": "client.key"},
            ]):
        raise M6VerificationError("J67 readiness TLS Secret volume is inconsistent")


def _j67_probe_shell_command(readiness: Mapping[str, Any], endpoints: Sequence[Any]) -> str:
    endpoint_list = ",".join(endpoints)
    script = readiness["script"]
    return (
        f'until {script} probe --endpoints {endpoint_list} '
        f'--cacert /etc/etcd-hbase/tls/ca.crt '
        f'--cert /etc/etcd-hbase/tls/client.crt '
        f'--key /etc/etcd-hbase/tls/client.key '
        '--user "$ETCDHBASE_USER" --mode ready --etcdctl-bin /usr/local/bin/etcdctl --timeout 5; '
        'do sleep 2; done'
    )


def _validate_healthcheck_credentials(value: Any, auth: Mapping[str, Any]) -> None:
    if not isinstance(value, list) or len(value) != 2:
        raise M6VerificationError("J67 initContainer must use the Auth Secret for both credentials")
    expected = {
        "ETCDHBASE_USER": auth["usernameKey"],
        "ETCDCTL_PASSWORD": auth["passwordKey"],
    }
    actual: dict[str, str] = {}
    for entry in value:
        item = _mapping(entry, "J67 initContainer environment entry")
        _only_fields(item, {"name", "valueFrom"}, "J67 initContainer environment entry")
        source = _mapping(item["valueFrom"], "J67 Secret environment source")
        _only_fields(source, {"secretKeyRef"}, "J67 Secret environment source")
        reference = _mapping(source["secretKeyRef"], "J67 Auth Secret key reference")
        _only_fields(reference, {"name", "key"}, "J67 Auth Secret key reference")
        if reference.get("name") != auth["secretName"] or item.get("name") not in expected:
            raise M6VerificationError("J67 initContainer credential Secret reference is invalid")
        actual[item["name"]] = _nonempty_text(reference.get("key"), "J67 Auth Secret key")
    if actual != expected:
        raise M6VerificationError("J67 initContainer credential keys are incomplete")


def _validate_healthcheck_mounts(value: Any, readiness: Mapping[str, Any]) -> None:
    if not isinstance(value, list) or len(value) != 2:
        raise M6VerificationError("J67 initContainer must mount its script and client TLS Secret")
    mounts = {_mapping(entry, "J67 initContainer volume mount").get("name"): entry for entry in value}
    if set(mounts) != {readiness["configMapName"], "etcd-hbase-client-tls"}:
        raise M6VerificationError("J67 initContainer mounts are incomplete")
    expected = {
        readiness["configMapName"]: "/opt/m6",
        "etcd-hbase-client-tls": "/etc/etcd-hbase/tls",
    }
    for name, path in expected.items():
        mount = _mapping(mounts[name], "J67 initContainer volume mount")
        _only_fields(mount, {"name", "mountPath", "readOnly"}, "J67 initContainer volume mount")
        if mount.get("mountPath") != path or mount.get("readOnly") is not True:
            raise M6VerificationError("J67 initContainer mounts must be exact and read only")


def _j67_configmap_items() -> list[dict[str, str]]:
    return [
        {"key": "etcd-hbase-healthcheck.sh", "path": "scripts/ops/etcd-hbase-healthcheck.sh"},
        {"key": "j67_ops.py", "path": "scripts/verify/m6/j67_ops.py"},
        {"key": "common.py", "path": "scripts/verify/m6/common.py"},
    ]


def _validate_network_policy_reference(value: Any) -> None:
    policy = _mapping(value, "J60.1 NetworkPolicy reference")
    _only_fields(policy, {"etcdHbasePolicyName", "source", "kafkaEgressAllowed"}, "J60.1 NetworkPolicy reference")
    if (policy.get("etcdHbasePolicyName") != "etcd-hbase-no-kafka-egress"
            or policy.get("source") != "J60.1 deploy/milvus/k8s/networkpolicy-no-kafka-egress.yaml"
            or policy.get("kafkaEgressAllowed") is not False):
        raise M6VerificationError("J60.2 must reuse J60.1's no-Kafka policy")


def _validate_milvus(values: dict[str, Any], manifest: dict[str, Any]) -> None:
    if values.get("mq") != {"type": "kafka"}:
        raise M6VerificationError("formal Milvus must use Kafka")
    kafka = _mapping(values.get("kafka"), "Kafka configuration")
    _only_fields(kafka, {"address"}, "Kafka configuration")
    brokers = _nonempty_text(kafka.get("address"), "Kafka broker list")
    for broker in brokers.split(","):
        _validate_broker(broker)
    milvus = _mapping(values.get("milvus"), "Milvus values")
    _only_fields(milvus, {
        "image", "auth", "topology", "components", "initContainers", "healthcheckVolume", "tlsVolume",
    }, "Milvus values")
    if milvus.get("topology") != "distributed" or manifest["milvus"]["topology"] != "distributed":
        raise M6VerificationError("formal Milvus topology must be distributed")
    image = _mapping(milvus.get("image"), "Milvus image")
    _only_fields(image, {"tag", "digest"}, "Milvus image")
    if image.get("tag") != "v3.0.1" or image.get("digest") != manifest["milvus"]["image_digest"]:
        raise M6VerificationError("formal Milvus version or image digest differs from the manifest")
    if not _DIGEST.fullmatch(_nonempty_text(image.get("digest"), "Milvus image digest")):
        raise M6VerificationError("Milvus image digest is invalid")
    components = _mapping(milvus.get("components"), "Milvus distributed components")
    if set(components) != REQUIRED_COMPONENTS:
        raise M6VerificationError("formal Milvus distributed component set is incomplete")
    for component_name, component_value in components.items():
        component = _mapping(component_value, f"Milvus {component_name}")
        _only_fields(component, {"replicas", "serviceName", "deploymentNameSuffix"}, f"Milvus {component_name}")
        _positive_integer(component.get("replicas"), f"Milvus {component_name} replicas")
        service_name = _nonempty_text(component.get("serviceName"), f"Milvus {component_name} Service")
        if _DNS_LABEL.fullmatch(service_name) is None:
            raise M6VerificationError(f"Milvus {component_name} Service name is invalid")
        if component.get("deploymentNameSuffix") != component_name:
            raise M6VerificationError(f"Milvus {component_name} deployment suffix is invalid")
    milvus_auth = _mapping(milvus.get("auth"), "Milvus client authentication")
    if set(milvus_auth) != {"enabled"} or type(milvus_auth.get("enabled")) is not bool:
        raise M6VerificationError("Milvus client authentication setting is invalid")


def _parse_digest_image(value: Any, label: str) -> tuple[str, str | None, str]:
    reference = _nonempty_text(value, label)
    if "@" not in reference:
        raise M6VerificationError(f"{label} must be pinned by digest")
    repository, digest = reference.rsplit("@", 1)
    name, separator, tag = repository.rpartition(":")
    if separator and "/" not in tag:
        repository = name
    else:
        tag = None
    if not repository or _OCI_REPOSITORY.fullmatch(repository) is None:
        raise M6VerificationError(f"{label} repository is invalid")
    if tag is not None and _OCI_TAG.fullmatch(tag) is None:
        raise M6VerificationError(f"{label} tag is invalid")
    if _DIGEST.fullmatch(digest) is None:
        raise M6VerificationError(f"{label} digest is invalid")
    return repository, tag, digest


def _validate_image_reference(value: Any, label: str) -> tuple[str, str | None, str]:
    return _parse_digest_image(value, label)


def _validate_helper_approval(
    approval: Any, label: str,
) -> tuple[str, dict[str, Any]]:
    record = _mapping(approval, label)
    _only_fields(record, {
        "id", "repository", "tag", "digest", "provenance", "approved_by",
    }, label)
    identifier = _nonempty_text(record.get("id"), f"{label} id")
    if _APPROVAL_ID.fullmatch(identifier) is None:
        raise M6VerificationError(f"{label} id is invalid")
    repository = _nonempty_text(record.get("repository"), f"{label} repository")
    if _OCI_REPOSITORY.fullmatch(repository) is None:
        raise M6VerificationError(f"{label} repository is invalid")
    tag = _nonempty_text(record.get("tag"), f"{label} tag")
    if _OCI_TAG.fullmatch(tag) is None:
        raise M6VerificationError(f"{label} tag is invalid")
    digest = _nonempty_text(record.get("digest"), f"{label} digest")
    if _DIGEST.fullmatch(digest) is None:
        raise M6VerificationError(f"{label} digest is invalid")
    provenance = _validate_provenance_uri(
        record.get("provenance"), f"{label} provenance",
    )
    _nonempty_text(record.get("approved_by"), f"{label} approver")
    return identifier, {
        "repository": repository, "tag": tag, "digest": digest,
        "provenance": provenance, "approved_by": record["approved_by"],
    }


def _validate_provenance_uri(value: Any, label: str) -> str:
    text = _nonempty_text(value, label)
    parsed = urlsplit(text)
    if (parsed.scheme != "https" or not parsed.hostname
            or parsed.username is not None or parsed.password is not None
            or any(character.isspace() for character in text)):
        raise M6VerificationError(f"{label} must be a credential-free HTTPS URL")
    return text


def _load_helper_approvals(path: str | Path) -> tuple[bytes, dict[str, dict[str, Any]]]:
    raw = read_bytes_safely(path)
    document = _mapping(parse_json_safely(raw), "J67 helper approval document")
    _only_fields(document, {"schema", "approvals"}, "J67 helper approval document")
    if document.get("schema") != "j67-helper-approved-images/v1":
        raise M6VerificationError("J67 helper approval schema is invalid")
    approvals = document.get("approvals")
    if not isinstance(approvals, list):
        raise M6VerificationError("J67 helper approvals must be a list")
    indexed: dict[str, dict[str, Any]] = {}
    images: set[str] = set()
    for value in approvals:
        identifier, checked = _validate_helper_approval(value, "J67 helper approval")
        if identifier in indexed:
            raise M6VerificationError("J67 helper approval ids must be unique")
        image = f"{checked['repository']}:{checked['tag']}@{checked['digest']}"
        if image in images:
            raise M6VerificationError("J67 helper approved images must be unique")
        indexed[identifier] = checked
        images.add(image)
    return raw, indexed


def _validate_runtime_inventory(entries: Sequence[str]) -> None:
    if isinstance(entries, (str, bytes)) or not isinstance(entries, Sequence):
        raise M6VerificationError("runtime dependency inventory is invalid")
    if any(not isinstance(entry, str) for entry in entries):
        raise M6VerificationError("runtime dependency inventory contains an invalid entry")
    inventory = "\n".join(entries).lower().replace("\\", "/")
    forbidden = re.compile(r"kafka-clients|org\.apache\.kafka|spring-kafka|pulsar-client|rocksmq|woodpecker")
    if forbidden.search(inventory):
        raise M6VerificationError("etcd-hbase runtime dependency inventory contains a message-queue client")


def _validate_project_dependencies(repository_root: Path = ROOT) -> None:
    pom_files: list[Path] = []
    for directory, subdirectories, filenames in os.walk(repository_root, followlinks=False):
        subdirectories[:] = [name for name in subdirectories if name not in {".git", ".artifacts", "target"}]
        if "pom.xml" in filenames:
            pom_files.append(Path(directory) / "pom.xml")
    if not pom_files:
        raise M6VerificationError("repository runtime dependency sources are unavailable")
    for pom in pom_files:
        try:
            document = ET.fromstring(read_bytes_safely(pom))
        except ET.ParseError as error:
            raise M6VerificationError("a Maven dependency descriptor is malformed") from error
        _validate_maven_dependencies(document)


def _validate_maven_dependencies(document: ET.Element) -> None:
    for dependency in document.iter():
        if dependency.tag.rsplit("}", 1)[-1] != "dependency":
            continue
        values = {
            child.tag.rsplit("}", 1)[-1]: (child.text or "").strip()
            for child in dependency
        }
        scope = values.get("scope", "compile")
        if scope in {"test", "provided"}:
            continue
        _validate_runtime_inventory([values.get("groupId", ""), values.get("artifactId", "")])


def _validate_broker(value: str) -> None:
    host, separator, port_text = value.rpartition(":")
    if not separator or not host or not port_text.isdecimal() or not 1 <= int(port_text) <= 65535:
        raise M6VerificationError("Kafka broker endpoint is invalid")
    if any(_DNS_LABEL.fullmatch(label) is None for label in host.split(".")):
        raise M6VerificationError("Kafka broker hostname is invalid")


def _walk_sensitive(value: Any):
    if isinstance(value, dict):
        for key, child in value.items():
            yield key, child
            yield from _walk_sensitive(child)
    elif isinstance(value, list):
        for child in value:
            yield from _walk_sensitive(child)


def _load_inputs(arguments: argparse.Namespace) -> FormalInputs:
    values, _ = _read_json_yaml(arguments.values)
    case, _ = _read_json_yaml(arguments.case_file)
    policy = None
    if Path(arguments.network_policy).exists():
        policy, _ = _read_json_yaml(arguments.network_policy)
    else:
        raise ExternalBlockerError("the J60.1 no-Kafka NetworkPolicy is not available in this checkout")
    manifest_path = arguments.manifest or DEFAULT_MANIFEST
    manifest_bytes = read_bytes_safely(manifest_path)
    manifest = parse_json_safely(manifest_bytes)
    checked_values, checked_manifest, checked_policy, checked_case = _validate_values(
        values, manifest, policy, case,
    )
    _validate_project_dependencies()
    return FormalInputs(checked_values, checked_manifest, checked_case, manifest_bytes, checked_policy)


def _reject_placeholder_digests(inputs: FormalInputs) -> None:
    digest_values = (
        inputs.manifest["etcd_hbase"]["package_or_image_digest"],
        inputs.manifest["milvus"]["image_digest"],
        inputs.manifest["kafka"]["image_digest"],
        inputs.values["etcd_hbase"]["image"]["digest"],
        inputs.values["milvus"]["image"]["digest"],
        inputs.values["milvus"]["initContainers"][0]["image"].rsplit("@", 1)[1],
    )
    if any(set(value.removeprefix("sha256:")) == {"0"} for value in digest_values):
        raise M6VerificationError("live execution refuses example or zero-filled digests")
    approval_bytes, approvals = _load_helper_approvals(HELPER_APPROVALS)
    _validate_helper_provenance(
        inputs.values, inputs.manifest, approvals, sha256_bytes(approval_bytes),
    )


def _require_formal_manifest(inputs: FormalInputs) -> None:
    manifest = inputs.manifest
    if manifest["worktree_clean"] is not True or manifest["etcd_hbase"]["replica_count"] < 3:
        raise M6VerificationError("formal execution requires a clean source and at least three etcd-hbase replicas")
    if manifest["etcd_hbase"]["tls_enabled"] is not True or manifest["etcd_hbase"]["auth_mode"] not in {
        "SECURE_KERBEROS", "SECURE_PASSWORD_ADAPTER",
    }:
        raise M6VerificationError("formal execution requires TLS and actual backend authentication")
    if manifest["milvus"]["topology"] != "distributed":
        raise M6VerificationError("formal execution rejects smoke-minimal Milvus topology")


def _offline_evidence(inputs: FormalInputs) -> dict[str, Any]:
    evidence = {
        "schema": "m6-evidence/v1", "task": "J60.2", "execution_mode": "offline-unit",
        "manifest_sha256": sha256_bytes(inputs.manifest_bytes), "source_commit": inputs.manifest["source_commit"],
        "status": "passed", "scenarios": [{
            "id": OFFLINE_SCENARIO, "usage_ids": [], "case_id": OFFLINE_SCENARIO,
            "status": "passed", "duration_ms": 0, "metrics": {}, "error_chains": [],
            "notes": "offline formal contract validation only; no J59 artifact or L3 environment was exercised",
        }],
        "r10_range_audit": empty_range_audit(), "not_covered": inputs.case["not_covered"],
        "cleanup": {"containers_removed": True, "temp_secrets_removed": True, "table_group_isolated": False},
    }
    return validate_evidence(evidence, manifest=inputs.manifest,
        manifest_sha256=sha256_bytes(inputs.manifest_bytes), required_scenarios=[OFFLINE_SCENARIO])


def _safe_source_identity(runner: CommandRunner, deadline: float) -> str:
    commit = _command_text(runner, ["git", "-C", str(ROOT), "rev-parse", "HEAD"], deadline).strip()
    dirty = _command_text(runner, ["git", "-C", str(ROOT), "status", "--porcelain"], deadline).strip()
    if re.fullmatch(r"[0-9a-f]{40}", commit) is None or dirty:
        raise M6VerificationError("live execution requires a clean, committed checkout")
    return commit


def _command_result(runner: CommandRunner, command: Sequence[str], deadline: float) -> CommandResult:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise M6VerificationError("J60.2 operation exceeded its deadline")
    result = runner.run(command, timeout=remaining)
    if not isinstance(result, CommandResult) or result.truncated:
        raise M6VerificationError("J60.2 command returned incomplete output")
    return result


def _command_output(runner: CommandRunner, command: Sequence[str], deadline: float) -> bytes:
    result = _command_result(runner, command, deadline)
    if result.returncode != 0:
        raise M6VerificationError("a required J60.2 command failed")
    return result.stdout


def _command_text(runner: CommandRunner, command: Sequence[str], deadline: float) -> str:
    try:
        value = _command_output(runner, command, deadline).decode("utf-8")
    except UnicodeDecodeError as error:
        raise M6VerificationError("a J60.2 command returned invalid text") from error
    require_non_sensitive(value)
    return value


def _json_command(runner: CommandRunner, command: Sequence[str], deadline: float) -> Any:
    try:
        return json.loads(_command_output(runner, command, deadline))
    except (json.JSONDecodeError, UnicodeDecodeError) as error:
        raise M6VerificationError("a J60.2 command returned invalid JSON") from error


def _verify_j59_release(inputs: FormalInputs, arguments: argparse.Namespace, runner: CommandRunner, deadline: float) -> None:
    verifier = ROOT / "scripts/verify/j59_3_e2e.py"
    if not verifier.is_file():
        raise ExternalBlockerError("J59.3's verified package/image verifier is not available")
    if not os.environ.get("GH_TOKEN"):
        raise ExternalBlockerError("J59 package validation requires a read-only GH_TOKEN")
    report = _read_j59_evidence(arguments.j59_report, "J59.3 report")
    provenance = _read_j59_evidence(arguments.j59_provenance, "J59.3 provenance")
    report_object = _mapping(report, "J59.3 report")
    package = _mapping(report_object.get("runtime_package"), "J59.1 runtime package provenance")
    image_digest = report_object.get("image_digest")
    package_image_digest = package.get("j591_image_id")
    expected_digest = inputs.manifest["etcd_hbase"]["package_or_image_digest"]
    if (report_object.get("status") != "passed" or not isinstance(image_digest, str)
            or not isinstance(package_image_digest, str) or image_digest != package_image_digest
            or image_digest != expected_digest):
        raise M6VerificationError("J59 validated runtime package and image do not match the manifest")
    candidate_sha = report_object.get("candidate_sha")
    if not isinstance(candidate_sha, str) or re.fullmatch(r"[0-9a-f]{40}", candidate_sha) is None:
        raise M6VerificationError("J59.3 report has no candidate-bound source identity")
    workspace = _path_is_safe_directory(arguments.j59_workspace, "J59.3 workspace")
    archive = workspace / "j59-1-artifact.zip"
    try:
        archive_status = archive.lstat()
    except OSError as error:
        raise ExternalBlockerError("J59.1 verified package archive is unavailable") from error
    if not stat.S_ISREG(archive_status.st_mode) or archive.is_symlink() or archive_status.st_size > 1_073_741_824:
        raise M6VerificationError("J59.1 package archive is not a bounded regular file")
    command = [
        sys.executable, str(verifier), "validate-report", "--repository", arguments.repository,
        "--report", arguments.j59_report, "--provenance", arguments.j59_provenance,
        "--candidate-sha", candidate_sha,
    ]
    try:
        with tempfile.TemporaryDirectory(prefix="j60-j59-verification-") as temporary:
            copied_workspace = Path(temporary)
            copied_archive = copied_workspace / "j59-1-artifact.zip"
            _copy_bounded_archive(archive, copied_archive)
            os.chmod(copied_archive, 0o600)
            _command_output(runner, [
                *command[:5], "--workspace", str(copied_workspace), *command[5:],
            ], deadline)
    except OSError as error:
        raise M6VerificationError("J59 evidence could not be copied into a private validation workspace") from error
    checked_provenance = _mapping(provenance, "J59.3 provenance")
    if checked_provenance.get("status") != "provenance-verified":
        raise M6VerificationError("J59.3 provenance is not verifier-produced")


def _read_j59_evidence(path: str, label: str) -> Any:
    try:
        metadata = Path(path).lstat()
    except OSError as error:
        raise ExternalBlockerError(f"{label} is unavailable") from error
    if not stat.S_ISREG(metadata.st_mode) or Path(path).is_symlink():
        raise M6VerificationError(f"{label} must be a regular file")
    return read_json_safely(path)


def _copy_bounded_archive(source: Path, destination: Path) -> None:
    descriptor = os.open(source, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
    with os.fdopen(descriptor, "rb") as source_stream:
        metadata = os.fstat(source_stream.fileno())
        if not stat.S_ISREG(metadata.st_mode) or metadata.st_size > 1_073_741_824:
            raise M6VerificationError("J59.1 package archive is not a bounded regular file")
        with destination.open("xb") as target_stream:
            remaining = metadata.st_size
            while remaining:
                remaining -= _copy_archive_chunk(source_stream, target_stream, remaining)
            if source_stream.read(1):
                raise M6VerificationError("J59.1 package archive changed during validation")


def _copy_archive_chunk(source_stream: Any, target_stream: Any, remaining: int) -> int:
    chunk = source_stream.read(min(1_048_576, remaining))
    if not chunk:
        raise M6VerificationError("J59.1 package archive changed during validation")
    target_stream.write(chunk)
    return len(chunk)


def _path_is_safe_directory(path: str, label: str, *, must_exist: bool = True) -> Path:
    target = Path(path).absolute()
    current = Path(target.anchor)
    for component in target.parts[1:]:
        current /= component
        if current.is_symlink():
            raise M6VerificationError(f"{label} may not contain symbolic links")
    if must_exist and not target.is_dir():
        raise ExternalBlockerError(f"{label} is unavailable")
    if not must_exist and (not target.parent.is_dir() or target.exists() and not target.is_dir()):
        raise ExternalBlockerError(f"{label} parent directory is unavailable")
    return target


def _prepare_evidence_directory(path: str) -> Path:
    target = _path_is_safe_directory(path, "evidence directory", must_exist=False)
    if target.exists() and (not target.is_dir() or any(target.iterdir())):
        raise M6VerificationError("evidence directory must be new or empty")
    if not target.exists():
        target.mkdir(mode=0o700, parents=False)
    os.chmod(target, 0o700)
    return target


def _validate_apply_arguments(arguments: argparse.Namespace) -> None:
    required = (
        arguments.manifest, arguments.evidence_dir, arguments.context, arguments.milvus_namespace,
        arguments.service_namespace, arguments.chart, arguments.j55_config, arguments.bootstrap_input,
        arguments.bootstrap_operator_config, arguments.auth_registry_config, arguments.m3_config,
        arguments.j59_report, arguments.j59_provenance, arguments.j59_workspace, arguments.repository,
        arguments.etcdctl_ca, arguments.etcdctl_cert, arguments.etcdctl_key,
        arguments.etcd_user_env, arguments.password_env,
    )
    if any(not value for value in required):
        raise ExternalBlockerError("--apply requires J55, J51, J59, TLS, Auth and isolated-cluster inputs")
    for name in (arguments.etcd_user_env, arguments.password_env):
        if _ENVIRONMENT_NAME.fullmatch(name) is None or name not in os.environ:
            raise ExternalBlockerError("a named etcd authentication environment variable is unavailable")
    password = os.environ.get(arguments.password_env, "")
    username = os.environ.get(arguments.etcd_user_env, "")
    if (not password or not username or password != password.strip() or username != username.strip()
            or ":" in username or any(ord(character) < 32 for character in password + username)):
        raise ExternalBlockerError("etcd authentication environment values are empty or malformed")
    if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", arguments.repository):
        raise M6VerificationError("J59 source repository identifier is invalid")
    if arguments.timeout_seconds < 60 or arguments.timeout_seconds > 3600:
        raise M6VerificationError("timeout-seconds must be within 60..3600")
    if arguments.milvus_namespace == arguments.service_namespace:
        raise M6VerificationError("Milvus and etcd-hbase must use isolated namespaces")
    if re.fullmatch(r"[a-z0-9](?:[-a-z0-9]{0,61}[a-z0-9])?", arguments.release) is None:
        raise M6VerificationError("Helm release name is invalid")


def _etcdctl(arguments: argparse.Namespace, inputs: FormalInputs, *operation: str) -> list[str]:
    endpoint = ",".join(inputs.values["etcd"]["endpoints"])
    return [
        arguments.etcdctl_bin, "--endpoints", endpoint, "--dial-timeout=5s",
        "--command-timeout=10s", "--cacert", arguments.etcdctl_ca,
        "--cert", arguments.etcdctl_cert, "--key", arguments.etcdctl_key,
        "--user", os.environ[arguments.etcd_user_env], *operation,
    ]


def _j55_status(arguments: argparse.Namespace, inputs: FormalInputs, runner: CommandRunner, deadline: float) -> None:
    command = [
        "scripts/dev/m3-admin.sh", "init", "status", "--config", arguments.j55_config,
        "--table-group", inputs.manifest["etcd_hbase"]["table_group_id"],
        "--history-layout", inputs.manifest["etcd_hbase"]["history_layout"],
        "--pin-registry", arguments.pin_registry,
        "--bootstrap-input", arguments.bootstrap_input,
        "--bootstrap-operator-config", arguments.bootstrap_operator_config,
    ]
    output = _command_text(runner, command, deadline)
    status = re.search(r"bootstrap status=([A-Z_]+) registry_phase=([A-Z_]+)", output)
    if status is None or status.groups() != ("ACTIVE", "ACTIVE"):
        raise M6VerificationError("J55 empty table-group status is not ACTIVE")
    _verify_empty_table_group(arguments, inputs, runner, deadline)


def _verify_empty_table_group(arguments: argparse.Namespace, inputs: FormalInputs,
                               runner: CommandRunner, deadline: float) -> None:
    result = _with_password(arguments, lambda: _json_command(
        runner, _etcdctl(arguments, inputs, "get", "", "--from-key", "--count-only",
                         "--limit=1", "--write-out=json"), deadline,
    ))
    header = result.get("header") if isinstance(result, dict) else None
    cluster_id = int(inputs.manifest["etcd_hbase"]["cluster_id"])
    if not isinstance(header, dict) or header.get("cluster_id") != cluster_id:
        raise M6VerificationError("J55 emptiness query returned an unexpected cluster ID")
    count = result.get("count", 0)
    if type(count) is not int or count < 0 or result.get("kvs") or result.get("more"):
        raise M6VerificationError("J55 table-group emptiness query returned an invalid count")
    if count:
        raise M6VerificationError("J55 table group contains existing keys")


def _verify_j55_and_isolation(arguments: argparse.Namespace, inputs: FormalInputs,
                               runner: CommandRunner, state: ApplyState, deadline: float) -> None:
    _j55_status(arguments, inputs, runner, deadline)
    state.table_group_isolated = True


def _j51_status(arguments: argparse.Namespace, inputs: FormalInputs, runner: CommandRunner, deadline: float) -> None:
    command = [
        "scripts/dev/launch-server.sh", "auth-registry", "status", "--config",
        arguments.auth_registry_config, "--m3-config", arguments.m3_config,
    ]
    status = _json_command(runner, command, deadline)
    if not isinstance(status, dict) or "configuration_update" in status:
        raise M6VerificationError("J51 auth-registry is incomplete or unavailable")
    groups = status.get("groups")
    group_id = inputs.manifest["etcd_hbase"]["table_group_id"]
    matching = [group for group in groups if isinstance(group, dict) and group.get("table_group_id") == group_id] if isinstance(groups, list) else []
    if status.get("initialized") is not True or len(matching) != 1 or matching[0].get("enabled") is not True:
        raise M6VerificationError("J51 auth-registry is not bound to the active table group")


def _healthcheck_command(arguments: argparse.Namespace, inputs: FormalInputs, endpoints: str) -> list[str]:
    command = [
        "scripts/ops/etcd-hbase-healthcheck.sh", "probe", "--endpoints", endpoints,
        "--cacert", arguments.etcdctl_ca, "--cert", arguments.etcdctl_cert,
        "--key", arguments.etcdctl_key, "--user", os.environ[arguments.etcd_user_env],
        "--mode", "ready", "--etcdctl-bin", arguments.etcdctl_bin,
        "--timeout", "5",
    ]
    return command


def _member_endpoints(runner: CommandRunner, arguments: argparse.Namespace, inputs: FormalInputs, deadline: float) -> list[str]:
    document = _with_password(arguments, lambda: _json_command(
        runner, _etcdctl(arguments, inputs, "member", "list", "--write-out=json"), deadline,
    ))
    members = document.get("members") if isinstance(document, dict) else None
    expected = inputs.manifest["etcd_hbase"]["replica_count"]
    if not isinstance(members, list) or len(members) != expected:
        raise M6VerificationError("J67 MemberList does not contain every expected replica")
    endpoints: list[str] = []
    sans = inputs.values["etcd"]["tls"]["certificateSans"]
    for member in members:
        urls = member.get("clientURLs") if isinstance(member, dict) else None
        if not isinstance(urls, list) or len(urls) != 1:
            raise M6VerificationError("J67 MemberList contains an invalid data endpoint")
        endpoint = urls[0]
        host = _endpoint_host(endpoint)
        if not _san_covers(host, sans):
            raise M6VerificationError("J67 MemberList endpoint is outside the TLS certificate SAN")
        if endpoint in endpoints:
            raise M6VerificationError("J67 MemberList contains duplicate endpoints")
        endpoints.append(endpoint)
    return endpoints


def _verify_all_members_and_alarms(runner: CommandRunner, arguments: argparse.Namespace, inputs: FormalInputs, deadline: float) -> None:
    member_endpoints = _member_endpoints(runner, arguments, inputs, deadline)
    result = _with_password(arguments, lambda: _json_command(
        runner, _healthcheck_command(arguments, inputs, ",".join(member_endpoints)), deadline,
    ))
    statuses = result.get("status") if isinstance(result, dict) else None
    members = result.get("members") if isinstance(result, dict) else None
    if not isinstance(result, dict) or result.get("mode") != "ready" or not isinstance(statuses, list) or len(statuses) != len(member_endpoints):
        raise M6VerificationError("J67 endpoint readiness did not verify every member")
    if not isinstance(members, list) or len(members) != len(member_endpoints):
        raise M6VerificationError("J67 MemberList did not report every healthy replica")
    alarm_result = _with_password(arguments, lambda: _json_command(
        runner, _etcdctl(arguments, inputs, "alarm", "list", "--write-out=json"), deadline,
    ))
    alarms = alarm_result.get("alarms") if isinstance(alarm_result, dict) else None
    if not isinstance(alarms, list) or alarms:
        raise M6VerificationError("etcd-hbase reports an active or unreadable alarm")


def _verify_backend_ready(arguments: argparse.Namespace, inputs: FormalInputs, runner: CommandRunner,
                          pod_names: list[str], deadline: float) -> None:
    pod_names.extend(_verify_deployment_and_pods(arguments, inputs, runner, deadline))
    _verify_all_members_and_alarms(runner, arguments, inputs, deadline)


def _with_password(arguments: argparse.Namespace, action: Callable[[], Any]) -> Any:
    previous = os.environ.get("ETCDCTL_PASSWORD")
    os.environ["ETCDCTL_PASSWORD"] = os.environ[arguments.password_env]
    try:
        return action()
    finally:
        if previous is None:
            os.environ.pop("ETCDCTL_PASSWORD", None)
        else:
            os.environ["ETCDCTL_PASSWORD"] = previous


def _verify_namespaces(arguments: argparse.Namespace, runner: CommandRunner, deadline: float) -> None:
    for namespace in (arguments.milvus_namespace, arguments.service_namespace):
        with ClusterHandle(
            namespace, arguments.context, runner, kubectl=arguments.kubectl_bin, helm=arguments.helm_bin,
        ) as cluster:
            cluster.verify_temporary_namespace()
    _verify_empty_milvus_namespace(arguments, runner, deadline)
    _verify_release_absent(arguments, runner, deadline)
    if arguments.evidence_dir is None:
        raise ExternalBlockerError("--evidence-dir is required for live evidence")


def _verify_data_service(arguments: argparse.Namespace, inputs: FormalInputs,
                         runner: CommandRunner, deadline: float) -> None:
    service_name = inputs.values["etcd_hbase"]["serviceName"]
    service = _json_command(runner, [
        arguments.kubectl_bin, "--context", arguments.context, "--namespace",
        arguments.service_namespace, "get", "service", service_name, "--output=json",
    ], deadline)
    metadata = service.get("metadata") if isinstance(service, dict) else None
    spec = service.get("spec") if isinstance(service, dict) else None
    if (not isinstance(metadata, dict) or metadata.get("name") != service_name
            or not isinstance(spec, dict) or spec.get("publishNotReadyAddresses") is True):
        raise M6VerificationError("J67 startup probe target is not the etcd-hbase data Service")


def _verify_empty_milvus_namespace(arguments: argparse.Namespace, runner: CommandRunner, deadline: float) -> None:
    resources = _json_command(runner, [
        arguments.kubectl_bin, "--context", arguments.context, "--namespace",
        arguments.milvus_namespace, "get", "all,networkpolicies,persistentvolumeclaims", "--output=json",
    ], deadline)
    if not isinstance(resources, dict) or resources.get("items") != []:
        raise M6VerificationError("formal Milvus namespace must have no pre-existing workloads or policies")


def _verify_release_absent(arguments: argparse.Namespace, runner: CommandRunner, deadline: float) -> None:
    releases = _json_command(runner, [
        arguments.helm_bin, "list", "--kube-context", arguments.context,
        "--namespace", arguments.milvus_namespace, "--filter", f"^{arguments.release}$", "--output", "json",
    ], deadline)
    if not isinstance(releases, list):
        raise M6VerificationError("Helm release preflight returned an invalid result")
    if any(isinstance(release, dict) and release.get("name") == arguments.release for release in releases):
        raise M6VerificationError("formal cold start refuses to reuse an existing Helm release")


def _verify_secret_exists(arguments: argparse.Namespace, runner: CommandRunner, namespace: str, name: str,
                          required_keys: Sequence[str], deadline: float) -> None:
    document = _json_command(runner, [
        arguments.kubectl_bin, "--context", arguments.context, "--namespace", namespace,
        "get", "secret", name, "--output=json",
    ], deadline)
    metadata = document.get("metadata") if isinstance(document, dict) else None
    data = document.get("data") if isinstance(document, dict) else None
    if (not isinstance(metadata, dict) or metadata.get("name") != name
            or not isinstance(data, dict) or set(required_keys) - set(data)
            or any(not isinstance(data.get(key), str) or not data[key] for key in required_keys)):
        raise M6VerificationError("a required TLS or Auth Secret reference is missing")
    try:
        decoded = [base64.b64decode(data[key], validate=True) for key in required_keys]
    except (ValueError, TypeError) as error:
        raise M6VerificationError("a required TLS or Auth Secret value is malformed") from error
    if any(not value for value in decoded):
        raise M6VerificationError("a required TLS or Auth Secret value is empty")


def _verify_healthcheck_configmap(arguments: argparse.Namespace, inputs: FormalInputs,
                                  runner: CommandRunner, deadline: float) -> None:
    readiness = inputs.values["etcd_hbase"]["healthcheck"]
    document = _json_command(runner, [
        arguments.kubectl_bin, "--context", arguments.context, "--namespace",
        arguments.milvus_namespace, "get", "configmap", readiness["configMapName"], "--output=json",
    ], deadline)
    metadata = document.get("metadata") if isinstance(document, dict) else None
    data = document.get("data") if isinstance(document, dict) else None
    if not isinstance(metadata, dict) or metadata.get("name") != readiness["configMapName"]:
        raise M6VerificationError("J67 readiness ConfigMap does not contain the checked-in health script")
    if not isinstance(data, dict):
        raise M6VerificationError("J67 readiness ConfigMap data is invalid")
    for item in _j67_configmap_items():
        source_path = ROOT / item["path"]
        expected = read_bytes_safely(source_path).decode("utf-8")
        if data.get(item["key"]) != expected:
            raise M6VerificationError("J67 readiness ConfigMap does not match its checked-in source files")


def _verify_policy_applied(arguments: argparse.Namespace, inputs: FormalInputs,
                           runner: CommandRunner, deadline: float) -> list[Any]:
    if inputs.policy is None:
        raise ExternalBlockerError("J60.1 NetworkPolicy source is required for --apply")
    policy_path = Path(arguments.network_policy).absolute()
    _command_output(runner, [
        arguments.kubectl_bin, "--context", arguments.context, "--namespace",
        arguments.service_namespace, "apply", "--server-side", "--field-manager", "j60-formal-check",
        "-f", str(policy_path), "--dry-run=server", "-o", "name",
    ], deadline)
    document = _json_command(runner, [
        arguments.kubectl_bin, "--context", arguments.context, "--namespace",
        arguments.service_namespace, "get", "networkpolicies", "--output=json",
    ], deadline)
    policies = document.get("items") if isinstance(document, dict) else None
    if not isinstance(policies, list):
        raise M6VerificationError("live NetworkPolicy listing is invalid")
    required_name = inputs.values["networkPolicy"]["etcdHbasePolicyName"]
    required = [policy for policy in policies if isinstance(policy, dict)
                and policy.get("metadata", {}).get("name") == required_name]
    if len(required) != 1 or required[0].get("spec") != inputs.policy.get("spec"):
        raise M6VerificationError("live etcd-hbase no-Kafka NetworkPolicy differs from J60.1")
    return policies


def _verify_selected_egress_policies(policies: Sequence[Any], pod_labels: Mapping[str, str]) -> None:
    found = False
    for policy in policies:
        if not isinstance(policy, dict):
            raise M6VerificationError("live NetworkPolicy contains an invalid object")
        spec = _mapping(policy.get("spec"), "live NetworkPolicy spec")
        selector = _mapping(spec.get("podSelector"), "live NetworkPolicy Pod selector")
        labels = _mapping(selector.get("matchLabels", {}), "live NetworkPolicy labels")
        expressions = selector.get("matchExpressions", [])
        if expressions:
            raise M6VerificationError("unsupported NetworkPolicy selector prevents a safe egress proof")
        if any(pod_labels.get(key) != value for key, value in labels.items()):
            continue
        types = spec.get("policyTypes", ["Ingress", "Egress"] if "egress" in spec else ["Ingress"])
        if not isinstance(types, list):
            raise M6VerificationError("live NetworkPolicy policyTypes are invalid")
        if "Egress" not in types:
            continue
        found = True
        rules = spec.get("egress", [])
        if not isinstance(rules, list):
            raise M6VerificationError("live NetworkPolicy egress rules are invalid")
        for rule in rules:
            _validate_policy_rule(rule)
    if not found:
        raise M6VerificationError("no NetworkPolicy restricts etcd-hbase Pod egress")


def _verify_deployment_and_pods(arguments: argparse.Namespace, inputs: FormalInputs,
                                runner: CommandRunner, deadline: float) -> list[str]:
    deployment_name = inputs.values["etcd_hbase"]["deploymentName"]
    document = _json_command(runner, [
        arguments.kubectl_bin, "--context", arguments.context, "--namespace",
        arguments.service_namespace, "get", "deployment", deployment_name, "--output=json",
    ], deadline)
    spec = document.get("spec", {}) if isinstance(document, dict) else {}
    status = document.get("status", {}) if isinstance(document, dict) else {}
    replicas = spec.get("replicas") if isinstance(spec, dict) else None
    ready = status.get("readyReplicas") if isinstance(status, dict) else None
    expected = inputs.manifest["etcd_hbase"]["replica_count"]
    if replicas != expected or ready != expected:
        raise M6VerificationError("etcd-hbase deployment does not have every declared replica ready")
    template = spec.get("template", {}) if isinstance(spec, dict) else {}
    template_metadata = template.get("metadata", {}) if isinstance(template, dict) else {}
    template_labels = _mapping(template_metadata.get("labels"), "etcd-hbase Pod labels") if isinstance(template_metadata, dict) else {}
    required_labels = inputs.policy["spec"]["podSelector"]["matchLabels"]
    if any(template_labels.get(key) != value for key, value in required_labels.items()):
        raise M6VerificationError("J60.1 NetworkPolicy does not select the etcd-hbase runtime Pods")
    pod_spec = template.get("spec", {}) if isinstance(template, dict) else {}
    containers = pod_spec.get("containers", []) if isinstance(pod_spec, dict) else []
    if not isinstance(containers, list) or not containers:
        raise M6VerificationError("etcd-hbase deployment has no runtime container")
    expected_digest = inputs.manifest["etcd_hbase"]["package_or_image_digest"]
    matching_containers = [container for container in containers
                           if isinstance(container, dict) and isinstance(container.get("image"), str)
                           and container["image"].endswith("@" + expected_digest)]
    if not matching_containers:
        raise M6VerificationError("etcd-hbase deployment is not using the J59-verified image digest")
    selector_object = _mapping(spec.get("selector"), "etcd-hbase deployment selector")
    if selector_object.get("matchExpressions"):
        raise M6VerificationError("etcd-hbase deployment selector is not exact")
    selector = _mapping(selector_object.get("matchLabels"), "etcd-hbase deployment match labels")
    if not selector:
        raise M6VerificationError("etcd-hbase deployment selector is empty")
    selector_text = ",".join(f"{key}={value}" for key, value in selector.items())
    pods = _json_command(runner, [
        arguments.kubectl_bin, "--context", arguments.context, "--namespace",
        arguments.service_namespace, "get", "pods", "--selector", selector_text, "--output=json",
    ], deadline)
    items = pods.get("items") if isinstance(pods, dict) else None
    if not isinstance(items, list) or len(items) != expected:
        raise M6VerificationError("etcd-hbase runtime Pod count differs from its replica count")
    policies = _verify_policy_applied(arguments, inputs, runner, deadline)
    names = []
    for pod in items:
        metadata = pod.get("metadata", {}) if isinstance(pod, dict) else {}
        pod_status = pod.get("status", {}) if isinstance(pod, dict) else {}
        pod_name = metadata.get("name") if isinstance(metadata, dict) else None
        pod_labels = metadata.get("labels", {}) if isinstance(metadata, dict) else {}
        container_statuses = pod_status.get("containerStatuses") if isinstance(pod_status, dict) else None
        if (not isinstance(pod_name, str) or not isinstance(container_statuses, list)
                or not container_statuses or any(not isinstance(item, dict) for item in container_statuses)
                or not isinstance(pod_labels, dict)
                or any(pod_labels.get(key) != value for key, value in required_labels.items())):
            raise M6VerificationError("etcd-hbase runtime Pod status is incomplete")
        ready_statuses = [item for item in container_statuses if item.get("ready") is True]
        if len(ready_statuses) != len(container_statuses):
            raise M6VerificationError("an etcd-hbase runtime container is not ready")
        if not any(isinstance(item.get("imageID"), str) and item["imageID"].endswith(expected_digest)
                   for item in ready_statuses):
            raise M6VerificationError("runtime Pod image is not the J59-verified image")
        _verify_selected_egress_policies(policies, pod_labels)
        names.append(pod_name)
    return names


def _wait_for_milvus(arguments: argparse.Namespace, inputs: FormalInputs, runner: CommandRunner, deadline: float) -> str:
    components = inputs.values["milvus"]["components"]
    for name in sorted(REQUIRED_COMPONENTS):
        service = arguments.release if name == "proxy" else f"{arguments.release}-{name}"
        with ClusterHandle(
            arguments.milvus_namespace, arguments.context, runner,
            kubectl=arguments.kubectl_bin, helm=arguments.helm_bin,
        ) as cluster:
            cluster.wait_for_service_ready(service, deadline=deadline)
    for name in sorted(REQUIRED_COMPONENTS):
        component = components[name]
        deployment = f"{arguments.release}-{component['deploymentNameSuffix']}"
        status = _json_command(runner, [
            arguments.kubectl_bin, "--context", arguments.context, "--namespace",
            arguments.milvus_namespace, "get", "deployment", deployment, "--output=json",
        ], deadline)
        deployment_spec = status.get("spec") if isinstance(status, dict) else None
        deployment_status = status.get("status") if isinstance(status, dict) else None
        if (not isinstance(deployment_spec, dict) or not isinstance(deployment_status, dict)
                or deployment_spec.get("replicas") != component["replicas"]
                or deployment_status.get("readyReplicas") != component["replicas"]):
            raise M6VerificationError(f"Milvus {name} deployment replicas are not all ready")
        _command_output(runner, [
            arguments.kubectl_bin, "--context", arguments.context, "--namespace",
            arguments.milvus_namespace, "rollout", "status", "deployment/" + deployment,
            f"--timeout={max(1, int(deadline - time.monotonic()))}s",
        ], deadline)
    pods = _json_command(runner, [
        arguments.kubectl_bin, "--context", arguments.context, "--namespace",
        arguments.milvus_namespace, "get", "pods", "--output=json",
    ], deadline)
    items = pods.get("items") if isinstance(pods, dict) else None
    if not isinstance(items, list):
        raise M6VerificationError("Milvus Pod list is invalid")
    helper_image_ids: set[str] = set()
    for component_name in REQUIRED_COMPONENTS:
        component_pods = [pod for pod in items if _pod_component(pod) == component_name
                          and _pod_instance(pod) == arguments.release]
        expected = inputs.values["milvus"]["components"][component_name]["replicas"]
        ready = [pod for pod in component_pods if _pod_ready(pod)]
        if len(component_pods) != expected or len(ready) != expected:
            raise M6VerificationError(f"Milvus {component_name} did not reach its declared replica count")
        for pod in ready:
            _verify_milvus_image(pod, inputs.manifest["milvus"]["image_digest"])
            helper_image_ids.add(_verify_milvus_health_init(pod, inputs))
    if len(helper_image_ids) != 1:
        raise M6VerificationError("Milvus J67 helper image identity is missing or inconsistent")
    return helper_image_ids.pop()


def _pod_component(pod: Any) -> Any:
    metadata = pod.get("metadata", {}) if isinstance(pod, dict) else {}
    labels = metadata.get("labels", {}) if isinstance(metadata, dict) else {}
    return labels.get("component") if isinstance(labels, dict) else None


def _pod_instance(pod: Any) -> Any:
    metadata = pod.get("metadata", {}) if isinstance(pod, dict) else {}
    labels = metadata.get("labels", {}) if isinstance(metadata, dict) else {}
    return labels.get("app.kubernetes.io/instance") if isinstance(labels, dict) else None


def _pod_ready(pod: Any) -> bool:
    status = pod.get("status", {}) if isinstance(pod, dict) else {}
    conditions = status.get("conditions", []) if isinstance(status, dict) else []
    return isinstance(conditions, list) and any(
        isinstance(condition, dict) and condition.get("type") == "Ready" and condition.get("status") == "True"
        for condition in conditions
    )


def _verify_milvus_image(pod: Any, digest: str) -> None:
    status = pod.get("status", {}) if isinstance(pod, dict) else {}
    containers = status.get("containerStatuses", []) if isinstance(status, dict) else []
    if not isinstance(containers, list) or not containers or any(
        not isinstance(container, dict) or container.get("ready") is not True
        for container in containers
    ):
        raise M6VerificationError("Milvus Pod container readiness is incomplete")
    if not any(isinstance(container.get("imageID"), str) and container["imageID"].endswith(digest)
               for container in containers if isinstance(container, dict)):
        raise M6VerificationError("Milvus Pod image differs from the manifest digest")


def _verify_milvus_health_init(
    pod: Any, inputs: FormalInputs,
) -> str:
    spec = pod.get("spec", {}) if isinstance(pod, dict) else {}
    init_containers = spec.get("initContainers", []) if isinstance(spec, dict) else []
    expected = inputs.values["milvus"]["initContainers"][0]
    matches = [item for item in init_containers if isinstance(item, dict) and item.get("name") == expected["name"]]
    if len(matches) != 1:
        raise M6VerificationError("Milvus Pod does not contain the J67 readiness initContainer")
    actual = matches[0]
    if actual.get("image") != expected["image"] or actual.get("command") != expected["command"]:
        raise M6VerificationError("Milvus Pod J67 readiness image or command differs from the formal template")
    approvals_bytes, approvals = _load_helper_approvals(HELPER_APPROVALS)
    _validate_helper_provenance(
        inputs.values, inputs.manifest, approvals, sha256_bytes(approvals_bytes),
    )
    status = pod.get("status", {}) if isinstance(pod, dict) else {}
    init_statuses = status.get("initContainerStatuses", []) if isinstance(status, dict) else []
    completed = [item for item in init_statuses if isinstance(item, dict) and item.get("name") == expected["name"]]
    state = completed[0].get("state") if len(completed) == 1 else None
    terminated = state.get("terminated") if isinstance(state, dict) else None
    if not isinstance(terminated, dict) or terminated.get("exitCode") != 0:
        raise M6VerificationError("Milvus Pod did not complete the J67 readiness probe successfully")
    observed_image_id = _pod_helper_image_id(pod, expected["name"])
    approved_digest = _mapping(
        inputs.manifest.get("helper_provenance"), "J67 helper provenance",
    )["digest"]
    if (not isinstance(observed_image_id, str)
            or not _image_id_ends_with_digest(observed_image_id, approved_digest)):
        raise M6VerificationError("Milvus Pod J67 readiness initContainer did not run the approved digest")
    env = actual.get("env")
    expected_env = {item["name"]: item["valueFrom"]["secretKeyRef"] for item in expected["env"]}
    actual_env = {}
    if isinstance(env, list):
        for item in env:
            if not isinstance(item, dict) or item.get("name") not in expected_env:
                continue
            if item["name"] in actual_env or not isinstance(item.get("valueFrom"), dict) or "value" in item:
                raise M6VerificationError("Milvus Pod J67 readiness credential has an inline or duplicate value")
            reference = item["valueFrom"].get("secretKeyRef")
            if isinstance(reference, dict):
                actual_env[item.get("name")] = {key: reference.get(key) for key in ("name", "key")}
            else:
                raise M6VerificationError("Milvus Pod J67 readiness credential is not Secret-backed")
    if actual_env != expected_env:
        raise M6VerificationError("Milvus Pod J67 readiness credentials are not Secret-backed")
    _verify_pod_health_mounts(spec, expected, actual, inputs.values["milvus"])
    return observed_image_id


def _verify_pod_health_mounts(spec: Mapping[str, Any], expected: Mapping[str, Any],
                              actual_container: Mapping[str, Any], milvus_values: Mapping[str, Any]) -> None:
    actual_mounts = actual_container.get("volumeMounts", [])
    if not isinstance(actual_mounts, list):
        raise M6VerificationError("Milvus Pod J67 readiness mounts are invalid")
    expected_mounts = {(mount["name"], mount["mountPath"]) for mount in expected["volumeMounts"]}
    observed_mounts = {(mount.get("name"), mount.get("mountPath")) for mount in actual_mounts
                       if isinstance(mount, dict) and mount.get("readOnly") is True}
    if not expected_mounts.issubset(observed_mounts):
        raise M6VerificationError("Milvus Pod J67 readiness script or TLS Secret mount is missing")
    volumes = spec.get("volumes")
    if not isinstance(volumes, list):
        raise M6VerificationError("Milvus Pod J67 readiness volumes are missing")
    volume_by_name = {volume.get("name"): volume for volume in volumes if isinstance(volume, dict)}
    if not expected_mounts or not {name for name, _ in expected_mounts}.issubset(volume_by_name):
        raise M6VerificationError("Milvus Pod J67 readiness volume source is missing")
    _verify_healthcheck_volume_source(volume_by_name, milvus_values)


def _pod_helper_image_id(pod: Any, container_name: str) -> str | None:
    status = pod.get("status", {}) if isinstance(pod, dict) else {}
    statuses = status.get("initContainerStatuses", []) if isinstance(status, dict) else []
    if not isinstance(statuses, list):
        return None
    matching = [item for item in statuses if isinstance(item, dict)
                and item.get("name") == container_name]
    return matching[0].get("imageID") if len(matching) == 1 else None


def _image_id_ends_with_digest(image_id: str, digest: str) -> bool:
    return image_id == digest or image_id.endswith("@" + digest)


def _verify_healthcheck_volume_source(volumes: Mapping[str, Any], milvus_values: Mapping[str, Any]) -> None:
    health_volume = milvus_values["healthcheckVolume"]
    tls_volume_spec = milvus_values["tlsVolume"]
    script_volume = volumes.get(health_volume["name"])
    tls_volume = volumes.get(tls_volume_spec["name"])
    if not isinstance(script_volume, dict) or not isinstance(tls_volume, dict):
        raise M6VerificationError("Milvus Pod readiness volume sources are invalid")
    script_source = script_volume.get("configMap")
    tls_source = tls_volume.get("secret")
    if (not isinstance(script_source, dict) or script_source.get("name") != health_volume["configMapName"]
            or not isinstance(tls_source, dict) or tls_source.get("secretName") != tls_volume_spec["secretName"]):
        raise M6VerificationError("Milvus Pod J67 readiness volume sources use the wrong ConfigMap or Secret")
    script_items = script_source.get("items")
    tls_items = tls_source.get("items")
    tls_item_pairs = {(item.get("key"), item.get("path")) for item in tls_items if isinstance(item, dict)} \
        if isinstance(tls_items, list) else set()
    expected_tls_items = {(item["key"], item["path"]) for item in tls_volume_spec["items"]}
    expected_script_items = {(item["key"], item["path"]) for item in health_volume["items"]}
    if (not isinstance(script_items, list) or len(script_items) != len(expected_script_items)
            or {(item.get("key"), item.get("path")) for item in script_items if isinstance(item, dict)} != expected_script_items
            or tls_item_pairs != expected_tls_items
            or script_source.get("defaultMode") != health_volume["defaultMode"]):
        raise M6VerificationError("Milvus Pod J67 readiness volume contents are invalid")


def _verify_runtime_no_kafka(arguments: argparse.Namespace, inputs: FormalInputs,
                             runner: CommandRunner, pod_name: str, deadline: float) -> None:
    runtime = inputs.values["etcd_hbase"]["runtimePath"]
    config = inputs.values["etcd_hbase"]["configPath"]
    probe = (
        "set -eu; for utility in find grep tr; do command -v \"$utility\" >/dev/null 2>&1; done; "
        f"test -r {runtime}/classpath.txt; test -r {runtime}/runtime-dependencies.json; "
        f"test -d {runtime}/lib; test -d {config}; test -r {config}/server.json; "
        f"if grep -Eiq 'kafka-clients|org\\.apache\\.kafka|spring-kafka|pulsar-client|rocksmq|woodpecker' {runtime}/classpath.txt {runtime}/runtime-dependencies.json; "
        "then exit 1; else grep_status=$?; test \"$grep_status\" -eq 1; fi; "
        f"kafka_jar=$(find {runtime}/lib -type f -iname '*kafka-clients*.jar' -print -quit); test -z \"$kafka_jar\"; "
        "if tr '\\000' '\\n' </proc/1/environ | grep -Eiq 'KAFKA|PULSAR|ROCKSMQ|WOODPECKER'; "
        "then exit 1; else env_status=$?; test \"$env_status\" -eq 1; fi; "
        f"if grep -RIlE 'kafka|pulsar|rocksmq|woodpecker' {config}; "
        "then exit 1; else config_status=$?; test \"$config_status\" -eq 1; fi"
    )
    _command_output(runner, [
        arguments.kubectl_bin, "--context", arguments.context, "--namespace",
        arguments.service_namespace, "exec", pod_name, "--", "sh", "-ec", probe,
    ], deadline)


def _verify_kafka_egress_denied(arguments: argparse.Namespace, inputs: FormalInputs, runner: CommandRunner, pod_name: str, deadline: float) -> None:
    brokers = inputs.values["kafka"]["address"].split(",")
    for broker in brokers:
        host, _, port = broker.rpartition(":")
        command = [
            arguments.kubectl_bin, "--context", arguments.context, "--namespace",
            arguments.service_namespace, "exec", pod_name, "--", "sh", "-ec",
            'for utility in getent timeout bash; do command -v "$utility" >/dev/null 2>&1 || exit 127; done; '
            'getent ahosts "$1" >/dev/null 2>&1 || exit 125; '
            "timeout 4s bash -c 'exec 3<>/dev/tcp/\"$1\"/\"$2\"' j60-kafka-egress-probe \"$1\" \"$2\"",
            "j60-kafka-egress-probe", host, port,
        ]
        result = _command_result(runner, command, deadline)
        if result.returncode == 0:
            raise M6VerificationError("Kafka broker TCP egress is reachable from etcd-hbase")
        if result.returncode == 127:
            raise ExternalBlockerError("etcd-hbase runtime image lacks the required bounded TCP probe utility")
        if result.returncode == 125:
            raise M6VerificationError("Kafka broker hostname did not resolve from the etcd-hbase Pod")
        if result.returncode not in {1, 124}:
            raise M6VerificationError("Kafka egress probe returned an unsupported failure status")


def _verify_no_kafka_runtime(arguments: argparse.Namespace, runner: CommandRunner,
                             inputs: FormalInputs, pod_names: Sequence[str], deadline: float) -> None:
    if not pod_names:
        raise M6VerificationError("no etcd-hbase runtime Pod was available for Kafka dependency checks")
    for pod_name in pod_names:
        _verify_runtime_no_kafka(arguments, inputs, runner, pod_name, deadline)


def _verify_kafka_egress_denied_all(arguments: argparse.Namespace, inputs: FormalInputs,
                                    runner: CommandRunner, pod_names: Sequence[str], deadline: float) -> None:
    if not pod_names:
        raise M6VerificationError("no etcd-hbase runtime Pod was available for the Kafka egress probe")
    for pod_name in pod_names:
        _verify_kafka_egress_denied(arguments, inputs, runner, pod_name, deadline)


def _formal_chart_values(inputs: FormalInputs, release: str, topic_prefix: str) -> dict[str, Any]:
    values = inputs.values
    etcd, milvus = values["etcd"], values["milvus"]
    health, tls = milvus["healthcheckVolume"], milvus["tlsVolume"]
    render_profile = {
        "etcd": {**etcd, "ssl": etcd["tls"], "requestTimeout": etcd["requestTimeoutMs"]},
        "kafka": values["kafka"],
        "metastore": {"type": "etcd", "paginationSize": etcd["paginationSize"]},
        "mq": values["mq"],
        "milvus": {
            **milvus,
            "components": {chart_key: milvus["components"][role]["replicas"]
                           for role, chart_key in CHART_COMPONENTS.items()},
        },
    }
    chart_values = _render_chart_values(render_profile, release, topic_prefix)
    config = json.loads(chart_values["extraConfigFiles"]["user.yaml"])
    mount = tls["mountPath"]
    config["etcd"]["ssl"].update({
        "tlsCACert": f"{mount}/ca.crt", "tlsCert": f"{mount}/client.crt", "tlsKey": f"{mount}/client.key",
    })
    chart_values["extraConfigFiles"]["user.yaml"] = json.dumps(config)
    chart_values["volumes"] = [
        {"name": tls["name"], "secret": {"secretName": tls["secretName"], "items": tls["items"]}},
        {"name": health["name"], "configMap": {
            "name": health["configMapName"], "defaultMode": health["defaultMode"], "items": health["items"],
        }},
    ]
    chart_values["volumeMounts"] = [{"name": tls["name"], "mountPath": mount, "readOnly": True}]
    for chart_key in CHART_COMPONENTS.values():
        for entry, key in zip(chart_values[chart_key]["extraEnv"], ("usernameKey", "passwordKey"), strict=True):
            entry["valueFrom"]["secretKeyRef"]["key"] = etcd["auth"][key]
    return chart_values


def _formal_post_renderer(directory: Path, inputs: FormalInputs, release: str, kubectl: str) -> Path:
    init = inputs.values["milvus"]["initContainers"][0]
    container = {field: init[field] for field in ("name", "image", "command", "env", "volumeMounts")}
    patch = [{"op": "add", "path": "/spec/template/spec/initContainers", "value": [container]}]
    kustomization = {
        "apiVersion": "kustomize.config.k8s.io/v1beta1", "kind": "Kustomization",
        "resources": ["rendered.yaml"],
        "patches": [
            {
                "target": {"group": "apps", "version": "v1", "kind": "Deployment", "name": f"{release}-{role}"},
                "patch": json.dumps(patch),
            }
            for role in CHART_COMPONENTS
        ],
    }
    write_json_atomic(directory / "kustomization.yaml", kustomization)
    script = directory / "post-render"
    script.write_text(
        '#!/bin/sh\nset -eu\ncd -- "$(dirname -- "$0")"\ncat > rendered.yaml\n'
        f'exec {shlex.quote(kubectl)} kustomize .\n',
        encoding="utf-8",
    )
    script.chmod(0o700)
    return script


@contextmanager
def _formal_helm_inputs(arguments: argparse.Namespace, inputs: FormalInputs, topic_prefix: str) -> Iterator[list[str]]:
    _verify_live_chart(arguments.chart)
    _validate_secret_name(arguments.release, "Milvus release")
    _validate_secret_name(arguments.milvus_namespace, "Milvus namespace")
    with tempfile.TemporaryDirectory(prefix="m6-formal-chart-") as directory:
        path = Path(directory)
        values = path / "values.json"
        write_json_atomic(values, _formal_chart_values(inputs, arguments.release, topic_prefix))
        post_renderer = _formal_post_renderer(path, inputs, arguments.release, arguments.kubectl_bin)
        yield [
            arguments.release, str(Path(arguments.chart).resolve()), "--namespace", arguments.milvus_namespace,
            "--values", str(values), "--post-renderer", str(post_renderer),
        ]


def _render_formal_chart(arguments: argparse.Namespace, inputs: FormalInputs, runner: CommandRunner) -> bytes:
    with _formal_helm_inputs(arguments, inputs, arguments.release) as chart_arguments:
        return _command_output(runner, [
            arguments.helm_bin, "template", *chart_arguments,
        ], time.monotonic() + 60)


def _deploy_formal_milvus(arguments: argparse.Namespace, inputs: FormalInputs,
                          runner: CommandRunner, state: ApplyState, deadline: float) -> None:
    if _list_kafka_topics(runner, arguments, state.topic_prefix, deadline):
        raise M6VerificationError("the formal Kafka topic prefix already exists")
    with _formal_helm_inputs(arguments, inputs, state.topic_prefix) as chart_arguments:
        state.release_attempted = True
        _command_output(runner, [
            arguments.helm_bin, "upgrade", "--install", *chart_arguments,
            "--kube-context", arguments.context,
            "--wait", "--timeout", f"{max(1, int(deadline - time.monotonic()))}s",
        ], deadline)
    state.helper_image_id = _wait_for_milvus(arguments, inputs, runner, deadline)
    if not _list_kafka_topics(runner, arguments, state.topic_prefix, deadline):
        raise M6VerificationError("Milvus did not create a topic in the formal run's Kafka namespace")


def _read_etcd_value(runner: CommandRunner, arguments: argparse.Namespace, inputs: FormalInputs, key: str, deadline: float) -> bytes | None:
    result = _with_password(arguments, lambda: _command_output(
        runner, _etcdctl(arguments, inputs, "get", key, "--write-out=json"), deadline,
    ))
    try:
        response = json.loads(result)
    except (json.JSONDecodeError, UnicodeDecodeError) as error:
        raise M6VerificationError("etcd key read returned invalid JSON") from error
    header = response.get("header") if isinstance(response, dict) else None
    if not isinstance(header, dict) or header.get("cluster_id") != int(inputs.manifest["etcd_hbase"]["cluster_id"]):
        raise M6VerificationError("exact etcd read returned an unexpected cluster ID")
    kvs = response.get("kvs", [])
    if not isinstance(kvs, list) or len(kvs) > 1:
        raise M6VerificationError("exact etcd key read returned an invalid result")
    if not kvs:
        return None
    item = _mapping(kvs[0], "etcd key record")
    try:
        stored_key = base64.b64decode(item.get("key", ""), validate=True)
        stored_value = base64.b64decode(item.get("value", ""), validate=True)
    except (ValueError, TypeError) as error:
        raise M6VerificationError("etcd key record encoding is invalid") from error
    if stored_key != key.encode("utf-8"):
        raise M6VerificationError("exact etcd key read returned a different key")
    return stored_value


def _exercise_global_keys(arguments: argparse.Namespace, inputs: FormalInputs, runner: CommandRunner, state: ApplyState) -> None:
    suffix = secrets.token_hex(10)
    keys = [
        f"M/session/j60-{suffix}", f"M/meta/j60-{suffix}", f"K/tso/j60-{suffix}",
        f"root/config/j60-{suffix}", f"/client-telemetry/configs/j60-{suffix}", "health",
    ]
    for key in keys:
        if _read_etcd_value(runner, arguments, inputs, key, state.operation_deadline) is not None:
            raise M6VerificationError("global key CRUD precondition found a pre-existing key")
        value = f"j60.2-{secrets.token_hex(16)}"
        state.touched_keys.append((key, value))
        _with_password(arguments, lambda key=key, value=value: _command_output(
            runner, _etcdctl(arguments, inputs, "put", key, value), state.operation_deadline,
        ))
        actual = _read_etcd_value(runner, arguments, inputs, key, state.operation_deadline)
        if actual != value.encode("utf-8"):
            raise M6VerificationError("global key CRUD readback did not match the write")
        _with_password(arguments, lambda key=key: _command_output(
            runner, _etcdctl(arguments, inputs, "del", key), state.operation_deadline,
        ))
        if _read_etcd_value(runner, arguments, inputs, key, state.operation_deadline) is not None:
            raise M6VerificationError("global key CRUD delete did not remove the key")
        state.touched_keys.pop()


def _cleanup_keys(arguments: argparse.Namespace, inputs: FormalInputs, runner: CommandRunner, state: ApplyState) -> None:
    while state.touched_keys:
        key, expected_value = state.touched_keys[-1]
        try:
            current = _read_etcd_value(runner, arguments, inputs, key, state.total_deadline)
            if current is None:
                state.touched_keys.pop()
                continue
            if current != expected_value.encode("utf-8"):
                state.cleanup_failed = True
                state.touched_keys.pop()
                continue
            _with_password(arguments, lambda key=key: _command_output(
                runner, _etcdctl(arguments, inputs, "del", key), state.total_deadline,
            ))
            if _read_etcd_value(runner, arguments, inputs, key, state.total_deadline) is not None:
                state.cleanup_failed = True
            state.touched_keys.pop()
        except M6VerificationError:
            state.cleanup_failed = True
            state.touched_keys.pop()


def _cleanup_release(arguments: argparse.Namespace, runner: CommandRunner, state: ApplyState) -> None:
    if not state.release_attempted:
        return
    try:
        _command_output(runner, [
            arguments.helm_bin, "uninstall", state.release, "--kube-context", arguments.context,
            "--namespace", arguments.milvus_namespace, "--wait", "--timeout", "60s",
            "--ignore-not-found",
        ], state.total_deadline)
        _cleanup_kafka_topics(runner, arguments, state.topic_prefix, state.total_deadline)
    except M6VerificationError:
        state.cleanup_failed = True


def _run_scenario(scenarios: list[dict[str, Any]], scenario_id: str, action: Callable[[], None]) -> M6VerificationError | None:
    started = time.monotonic()
    try:
        action()
    except M6VerificationError as error:
        scenarios.append({
            "id": scenario_id, "usage_ids": [], "case_id": scenario_id,
            "status": "failed", "duration_ms": int((time.monotonic() - started) * 1000),
            "metrics": {}, "error_chains": [], "notes": "required J60.2 check failed",
        })
        return error
    scenarios.append({
        "id": scenario_id, "usage_ids": [], "case_id": scenario_id,
        "status": "passed", "duration_ms": int((time.monotonic() - started) * 1000),
        "metrics": {}, "error_chains": [], "notes": "",
    })
    return None


def _live_evidence(inputs: FormalInputs, scenarios: list[dict[str, Any]], source_commit: str,
                   duration_ms: int, cleanup_failed: bool, table_group_isolated: bool,
                   failure: M6VerificationError | None, helper_image_id: str | None) -> dict[str, Any]:
    completed = {scenario["id"] for scenario in scenarios}
    for scenario_id in REQUIRED_SCENARIOS:
        if scenario_id not in completed:
            scenarios.append({
                "id": scenario_id, "usage_ids": [], "case_id": scenario_id,
                "status": "not-covered", "duration_ms": 0, "metrics": {},
                "error_chains": [], "notes": "an earlier required cold-start stage failed",
            })
    passed = failure is None and not cleanup_failed and all(
        scenario["status"] == "passed" for scenario in scenarios
    )
    evidence = {
        "schema": "m6-evidence/v1", "task": "J60.2", "execution_mode": "live-l3",
        "manifest_sha256": sha256_bytes(inputs.manifest_bytes), "source_commit": source_commit,
        "status": "passed" if passed else "blocked" if isinstance(failure, ExternalBlockerError) else "failed",
        "scenarios": scenarios,
        "r10_range_audit": empty_range_audit(), "not_covered": inputs.case["not_covered"],
        "cleanup": {
            "containers_removed": not cleanup_failed, "temp_secrets_removed": True,
            "table_group_isolated": table_group_isolated,
        },
    }
    if helper_image_id is None:
        raise M6VerificationError("live J60.2 evidence has no observed J67 helper image")
    evidence["helper_provenance"] = {
        "approval_id": inputs.manifest["helper_provenance"]["approval_id"],
        "approval_manifest_sha256": inputs.manifest["helper_provenance"]["approval_manifest_sha256"],
        "digest": inputs.manifest["helper_provenance"]["digest"],
        "observed_image_id": helper_image_id,
    }
    return validate_evidence(evidence, manifest=inputs.manifest,
        manifest_sha256=sha256_bytes(inputs.manifest_bytes), required_scenarios=REQUIRED_SCENARIOS)


def run_apply(arguments: argparse.Namespace, inputs: FormalInputs, runner: CommandRunner) -> dict[str, Any]:
    _validate_apply_arguments(arguments)
    if arguments.service_namespace != inputs.values["etcd_hbase"]["namespace"]:
        raise M6VerificationError("service namespace differs from the formal template")
    _require_formal_manifest(inputs)
    _reject_placeholder_digests(inputs)
    _validate_apply_helper_provenance(inputs)
    _verify_live_chart(arguments.chart)
    arguments.kafka_address = inputs.values["kafka"]["address"]
    started = time.monotonic()
    total_deadline = started + arguments.timeout_seconds
    cleanup_reserve = min(90, max(15, arguments.timeout_seconds // 8))
    operation_deadline = total_deadline - cleanup_reserve
    source_commit = _safe_source_identity(runner, operation_deadline)
    if source_commit != inputs.manifest["source_commit"]:
        raise M6VerificationError("manifest source commit does not match the live checkout")
    _verify_j59_release(inputs, arguments, runner, operation_deadline)
    evidence_directory = _prepare_evidence_directory(arguments.evidence_dir)
    state = ApplyState(
        arguments.release, operation_deadline, total_deadline, evidence_directory, [],
        f"j60-formal-{secrets.token_hex(16)}",
    )
    scenarios: list[dict[str, Any]] = []
    failure: M6VerificationError | None = None
    pod_names: list[str] = []
    try:
        _verify_namespaces(arguments, runner, operation_deadline)
        _verify_data_service(arguments, inputs, runner, operation_deadline)
        _verify_secret_exists(
            arguments, runner, arguments.milvus_namespace, inputs.values["etcd"]["auth"]["secretName"],
            (inputs.values["etcd"]["auth"]["usernameKey"], inputs.values["etcd"]["auth"]["passwordKey"]),
            operation_deadline,
        )
        _verify_secret_exists(
            arguments, runner, arguments.milvus_namespace, inputs.values["etcd"]["tls"]["secretName"],
            (inputs.values["etcd"]["tls"]["caKey"], inputs.values["etcd"]["tls"]["certKey"],
             inputs.values["etcd"]["tls"]["keyKey"]), operation_deadline,
        )
        _verify_healthcheck_configmap(arguments, inputs, runner, operation_deadline)
        actions: tuple[tuple[str, Callable[[], None]], ...] = (
            (REQUIRED_SCENARIOS[0], lambda: _verify_j55_and_isolation(
                arguments, inputs, runner, state, operation_deadline,
            )),
            (REQUIRED_SCENARIOS[1], lambda: _j51_status(arguments, inputs, runner, operation_deadline)),
            (REQUIRED_SCENARIOS[2], lambda: _verify_backend_ready(
                arguments, inputs, runner, pod_names, operation_deadline,
            )),
        )
        for scenario_id, action in actions:
            failure = _run_scenario(scenarios, scenario_id, action)
            if failure is not None:
                break
        if failure is None:
            failure = _run_scenario(
                scenarios, REQUIRED_SCENARIOS[3],
                lambda: _deploy_formal_milvus(arguments, inputs, runner, state, operation_deadline),
            )
        if failure is None:
            failure = _run_scenario(
                scenarios, REQUIRED_SCENARIOS[4],
                lambda: _exercise_global_keys(arguments, inputs, runner, state),
            )
        if failure is None:
            failure = _run_scenario(
                scenarios, REQUIRED_SCENARIOS[5],
                lambda: _verify_no_kafka_runtime(arguments, runner, inputs, pod_names, operation_deadline),
            )
        if failure is None:
            failure = _run_scenario(
                scenarios, REQUIRED_SCENARIOS[6],
                lambda: _verify_kafka_egress_denied_all(arguments, inputs, runner, pod_names, operation_deadline),
            )
    except M6VerificationError as error:
        failure = error
    finally:
        _cleanup_keys(arguments, inputs, runner, state)
        _cleanup_release(arguments, runner, state)
    evidence = _live_evidence(
        inputs, scenarios, source_commit, int((time.monotonic() - started) * 1000),
        state.cleanup_failed, state.table_group_isolated, failure, state.helper_image_id,
    )
    write_json_atomic(evidence_directory / "evidence-J60.2.json", evidence)
    if failure is not None:
        raise failure
    if state.cleanup_failed:
        raise M6VerificationError("J60.2 cleanup failed")
    return evidence


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true", help="run the formal suite in a labeled temporary cluster")
    parser.add_argument("--render-chart", action="store_true", help="render the formal chart without deploying")
    parser.add_argument("--values", default=str(DEFAULT_VALUES))
    parser.add_argument("--manifest")
    parser.add_argument("--network-policy", default=str(DEFAULT_POLICY))
    parser.add_argument("--case-file", default=str(DEFAULT_CASE))
    parser.add_argument("--evidence-file")
    parser.add_argument("--evidence-dir")
    parser.add_argument("--timeout-seconds", type=int, default=900)
    parser.add_argument("--password-env", help="environment variable name containing the etcd password")
    parser.add_argument("--etcd-user-env", help="environment variable name containing the etcd username")
    parser.add_argument("--etcdctl-bin", default="etcdctl")
    parser.add_argument("--etcdctl-ca")
    parser.add_argument("--etcdctl-cert")
    parser.add_argument("--etcdctl-key")
    parser.add_argument("--context")
    parser.add_argument("--milvus-namespace")
    parser.add_argument("--service-namespace")
    parser.add_argument("--chart")
    parser.add_argument("--release", default="j60-formal")
    parser.add_argument("--j55-config")
    parser.add_argument("--bootstrap-input")
    parser.add_argument("--bootstrap-operator-config")
    parser.add_argument("--pin-registry", default="2:16:60000")
    parser.add_argument("--auth-registry-config")
    parser.add_argument("--m3-config")
    parser.add_argument("--j59-report")
    parser.add_argument("--j59-provenance")
    parser.add_argument("--j59-workspace")
    parser.add_argument("--repository")
    parser.add_argument("--kubectl-bin", default="kubectl")
    parser.add_argument("--helm-bin", default="helm")
    parser.add_argument("--kafka-topics-bin", default="kafka-topics.sh")
    parser.add_argument("--kafka-command-config")
    return parser


def main(argv: list[str] | None = None, *, runner: CommandRunner | None = None) -> int:
    arguments = _parser().parse_args(argv)
    try:
        inputs = _load_inputs(arguments)
        if arguments.render_chart:
            if arguments.apply or not arguments.chart or not arguments.milvus_namespace:
                raise M6VerificationError("--render-chart requires --chart and --milvus-namespace without --apply")
            sys.stdout.buffer.write(_render_formal_chart(arguments, inputs, runner or SubprocessCommandRunner()))
            return 0
        if arguments.apply:
            evidence = run_apply(arguments, inputs, runner or SubprocessCommandRunner())
        else:
            evidence = _offline_evidence(inputs)
            if arguments.evidence_file:
                write_json_atomic(arguments.evidence_file, evidence)
        print(json.dumps(evidence, ensure_ascii=False, sort_keys=True))
        return 0
    except ExternalBlockerError as error:
        print(f"j60_formal: {error}", file=sys.stderr)
        return 2
    except (M6VerificationError, OSError, ValueError) as error:
        print(f"j60_formal: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
