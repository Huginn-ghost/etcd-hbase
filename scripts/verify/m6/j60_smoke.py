"""Offline preflight and isolated J60.1 Milvus smoke runner."""

from __future__ import annotations

import argparse
import json
import os
import re
import secrets
import sys
import tempfile
import time
import xml.etree.ElementTree as ElementTree
from pathlib import Path
from dataclasses import dataclass
from typing import Any
from urllib.parse import SplitResult, urlsplit

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.verify.m6.audit_client import empty_range_audit
from scripts.verify.m6.common import (
    M6VerificationError,
    read_bytes_safely,
    read_json_safely,
    require_non_sensitive,
    sha256_file,
    write_json_atomic,
)
from scripts.verify.m6.orchestrator import CommandResult, CommandRunner, ClusterHandle, SubprocessCommandRunner
from scripts.verify.m6.schema import (
    load_environment_manifest,
    validate_environment_manifest,
    validate_evidence,
    validate_schema_document,
)

DEFAULT_VALUES = ROOT / "deploy/milvus/values-smoke-template.yaml"
VALUES_SCHEMA = ROOT / "deploy/milvus/values-external-etcd-kafka.schema.json"
DEFAULT_POLICY = ROOT / "deploy/milvus/k8s/networkpolicy-no-kafka-egress.yaml"
DEFAULT_MANIFEST = ROOT / "config/examples/m6/smoke-manifest.example.json"
DEFAULT_CASE = ROOT / "testkit/cases/m6/J60.1.json"
SMOKE_CHART_SHA256 = "2e3be7a517d4d9d00be2851a22b7a4c86bdcbac496612cb069c2a31da2832d7f"
REQUIRED_OPERATIONS = (
    "CreateCollection", "Insert", "Flush", "CreateIndex", "Load", "Search", "DropCollection"
)
EXPECTED_NOT_COVERED = (
    "multi-replica failover",
    "HA leader transition",
    "CDC replication",
    "TSO failure and recovery",
    "read cache enablement and invalidation",
    "full Milvus catalog and metadata consumer coverage",
)
_KAFKA_PORTS = {9092, 9093, 9094, 29092, 9096}
_ENVIRONMENT_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,127}$")
_QUEUE_DEPENDENCIES = re.compile(
    r"(?:org\.apache\.kafka|kafka-clients|spring-kafka|pulsar-client|rocksmq|woodpecker)",
    re.IGNORECASE,
)


class ExternalBlockerError(M6VerificationError):
    """A required local command or isolated environment is unavailable."""


def _parse_json_yaml(path: str | Path, label: str) -> tuple[Any, bytes]:
    raw = read_bytes_safely(path)
    try:
        value = json.loads(raw.decode("utf-8"), object_pairs_hook=_reject_duplicate_pairs)
    except (UnicodeDecodeError, json.JSONDecodeError, RecursionError) as error:
        raise M6VerificationError(f"{label} must use unambiguous JSON-compatible YAML") from error
    require_non_sensitive(value)
    return value, raw


def _reject_duplicate_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise M6VerificationError("JSON-compatible YAML contains duplicate fields")
        result[key] = value
    return result


def _valid_endpoint(value: str) -> None:
    endpoint = value.removeprefix("https://")
    host, separator, port_text = endpoint.rpartition(":")
    if not separator or not host or not port_text.isdecimal() or not 1 <= int(port_text) <= 65535:
        raise M6VerificationError("etcd endpoint port is invalid")


def _valid_etcd_root(values: dict[str, Any]) -> None:
    if not values["etcd"]["rootPath"].strip("/"):
        raise M6VerificationError("etcd rootPath must identify a non-empty prefix")


def _valid_values(values: Any, schema: Any) -> dict[str, Any]:
    values = validate_schema_document(values, schema, label="values")
    for endpoint in values["etcd"]["endpoints"]:
        _valid_endpoint(endpoint)
        if endpoint.startswith("https://") != values["etcd"]["ssl"]["enabled"]:
            raise M6VerificationError("etcd endpoint scheme and TLS setting do not match")
    for broker in values["kafka"]["address"].split(","):
        _valid_endpoint(broker)
    if values["etcd"]["auth"]["enabled"] and not values["etcd"]["ssl"]["enabled"]:
        raise M6VerificationError("authenticated smoke requires etcd TLS")
    _valid_etcd_root(values)
    return values


def _walk(value: Any):
    if isinstance(value, dict):
        for key, child in value.items():
            yield key, child
            yield from _walk(child)
    elif isinstance(value, list):
        for child in value:
            yield from _walk(child)


def _validate_case(case: Any) -> dict[str, Any]:
    if not isinstance(case, dict) or case.get("schema") != "m6-testkit-case/v1" or case.get("task") != "J60.1":
        raise M6VerificationError("J60.1 case manifest identity is invalid")
    if set(case) != {"schema", "task", "scenario_ids", "operations", "not_covered"}:
        raise M6VerificationError("J60.1 case manifest contains unknown fields")
    scenario_ids = case.get("scenario_ids")
    if not isinstance(scenario_ids, list) or scenario_ids != ["J60.1-smoke"]:
        raise M6VerificationError("J60.1 case manifest must declare its required smoke scenario")
    if case.get("operations") != list(REQUIRED_OPERATIONS):
        raise M6VerificationError("J60.1 case manifest operations are incomplete or reordered")
    not_covered = case.get("not_covered")
    if not isinstance(not_covered, list) or not not_covered or any(
        not isinstance(item, str) or not item.strip() for item in not_covered
    ):
        raise M6VerificationError("J60.1 not_covered must explicitly name uncovered behavior")
    if set(EXPECTED_NOT_COVERED) - set(not_covered):
        raise M6VerificationError("J60.1 not_covered omits required coverage boundaries")
    return case


def _validate_policy(policy: Any) -> dict[str, Any]:
    if not isinstance(policy, dict) or policy.get("apiVersion") != "networking.k8s.io/v1" or policy.get("kind") != "NetworkPolicy":
        raise M6VerificationError("network policy identity is invalid")
    metadata = policy.get("metadata")
    spec = policy.get("spec")
    if not isinstance(metadata, dict) or not isinstance(spec, dict):
        raise M6VerificationError("network policy metadata or spec is missing")
    if metadata.get("name") != "etcd-hbase-no-kafka-egress":
        raise M6VerificationError("network policy name is invalid")
    policy_types = spec.get("policyTypes")
    if not isinstance(policy_types, list) or "Egress" not in policy_types or not spec.get("egress"):
        raise M6VerificationError("network policy must restrict egress")
    pod_selector = spec.get("podSelector")
    if not isinstance(pod_selector, dict) or pod_selector.get("matchLabels", {}).get(
        "app.kubernetes.io/name"
    ) != "etcd-hbase-runtime":
        raise M6VerificationError("network policy must select etcd-hbase runtime Pods")
    _validate_egress_rules(spec["egress"])
    return policy


_NAMESPACE_LABEL = "kubernetes.io/metadata.name"
_RUNTIME_POD_LABELS = {"app.kubernetes.io/name": "etcd-hbase-runtime"}
_EGRESS_PORTS = {
    "hbase": {("TCP", 16000), ("TCP", 16020), ("TCP", 2181)},
    "security": {("TCP", 88), ("UDP", 88)},
    "kube-system": {("TCP", 53), ("UDP", 53)},
    "internal": {("TCP", 2379), ("TCP", 2380)},
}
_EGRESS_POD_LABELS = {
    "security": {"app.kubernetes.io/name": "kerberos-kdc"},
    "kube-system": {"k8s-app": "kube-dns"},
}


def _selector_labels(selector: Any) -> dict[str, str]:
    if not isinstance(selector, dict) or set(selector) != {"matchLabels"}:
        raise M6VerificationError("network policy egress selector is invalid")
    labels = selector["matchLabels"]
    if not isinstance(labels, dict) or not labels or any(
        not isinstance(key, str) or not isinstance(value, str) for key, value in labels.items()
    ):
        raise M6VerificationError("network policy selector labels are invalid")
    return labels


def _egress_peer_category(peer: Any) -> str:
    if not isinstance(peer, dict) or not peer or set(peer) - {"namespaceSelector", "podSelector"}:
        raise M6VerificationError("network policy egress peer selector is invalid")
    if "namespaceSelector" not in peer:
        pods = _selector_labels(peer["podSelector"])
        if all(pods.get(key) == value for key, value in _RUNTIME_POD_LABELS.items()):
            return "internal"
        raise M6VerificationError("internal mTLS egress must be limited to local runtime Pods")

    namespaces = _selector_labels(peer["namespaceSelector"])
    namespace = namespaces.get(_NAMESPACE_LABEL)
    if set(namespaces) != {_NAMESPACE_LABEL} or namespace not in _EGRESS_PORTS or namespace == "internal":
        raise M6VerificationError("network policy contains an unapproved egress namespace")
    if namespace == "hbase" and "podSelector" not in peer:
        return namespace
    if "podSelector" in peer and _selector_labels(peer["podSelector"]) == _EGRESS_POD_LABELS.get(namespace):
        return namespace
    raise M6VerificationError("network policy peer selector is invalid")


def _egress_port(port: Any) -> tuple[str, int]:
    if not isinstance(port, dict) or set(port) != {"protocol", "port"}:
        raise M6VerificationError("network policy egress port is invalid")
    protocol, number = port["protocol"], port["port"]
    if protocol not in ("TCP", "UDP") or type(number) is not int:
        raise M6VerificationError("network policy egress port is invalid")
    if number in _KAFKA_PORTS:
        raise M6VerificationError("network policy allows Kafka broker egress")
    return protocol, number


def _validate_egress_rules(egress: Any) -> None:
    if not isinstance(egress, list) or not egress:
        raise M6VerificationError("network policy egress rules are missing")
    for rule in egress:
        if not isinstance(rule, dict) or set(rule) != {"to", "ports"}:
            raise M6VerificationError("network policy egress rule has an invalid shape")
        peers, ports = rule["to"], rule["ports"]
        if not isinstance(peers, list) or not peers or not isinstance(ports, list) or not ports:
            raise M6VerificationError("network policy egress rules must have bounded peers and ports")
        permitted = set.intersection(*(_EGRESS_PORTS[_egress_peer_category(peer)] for peer in peers))
        if any(_egress_port(port) not in permitted for port in ports):
            raise M6VerificationError("network policy egress is outside HBase, KDC, DNS and mTLS")


def validate_offline_inputs(
    values: Any, manifest: Any, policy: Any, case: Any, schema: Any,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any]]:
    require_non_sensitive({"values": values, "manifest": manifest, "policy": policy, "case": case})
    checked_values = _valid_values(values, schema)
    checked_manifest = validate_environment_manifest(manifest)
    checked_policy = _validate_policy(policy)
    checked_case = _validate_case(case)
    table_group = checked_manifest["etcd_hbase"]["table_group_id"].lower()
    if re.search(r"(?:^|[-_.])(?:existing|legacy|reuse|old)(?:[-_.]|$)", table_group):
        raise M6VerificationError("manifest names a reused or legacy table group")
    for key, _ in _walk({"values": values, "manifest": manifest}):
        if key.lower() in {"password", "token", "privatekey", "clientsecret"}:
            raise M6VerificationError("inline credentials are forbidden")
    return checked_values, checked_manifest, checked_policy, checked_case


def _command_output(runner: CommandRunner, command: list[str], deadline: float) -> bytes:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise M6VerificationError("J60.1 smoke exceeded its deadline")
    try:
        result = runner.run(command, timeout=remaining)
    except M6VerificationError as error:
        if isinstance(error.__cause__, FileNotFoundError):
            raise ExternalBlockerError("a required local command is unavailable") from error
        raise
    if not isinstance(result, CommandResult) or result.returncode != 0 or result.truncated:
        raise M6VerificationError("a J60.1 smoke command failed")
    return result.stdout


def _command_text(runner: CommandRunner, command: list[str], deadline: float) -> str:
    try:
        output = _command_output(runner, command, deadline).decode("utf-8")
    except (UnicodeDecodeError, M6VerificationError) as error:
        if isinstance(error, M6VerificationError):
            raise
        raise M6VerificationError("a J60.1 status command returned invalid text") from error
    require_non_sensitive(output)
    return output


def _json_command(runner: CommandRunner, command: list[str], deadline: float) -> Any:
    try:
        return json.loads(_command_output(runner, command, deadline))
    except (json.JSONDecodeError, UnicodeDecodeError) as error:
        raise M6VerificationError("a J60.1 status command returned invalid JSON") from error


def _verify_namespace(
    runner: CommandRunner, kubectl: str, context: str, namespace: str, deadline: float,
) -> None:
    command = [kubectl, "--context", context, "get", "namespace", namespace, "--output=json"]
    value = _json_command(runner, command, deadline)
    metadata = value.get("metadata", {}) if isinstance(value, dict) else {}
    status = value.get("status", {}) if isinstance(value, dict) else {}
    labels = metadata.get("labels", {}) if isinstance(metadata, dict) else {}
    if (not isinstance(metadata, dict) or metadata.get("name") != namespace
        or not isinstance(labels, dict) or labels.get("etcd-hbase.dev/m6-temporary") != "true"
        or not isinstance(status, dict) or status.get("phase") != "Active"):
        raise M6VerificationError("Kubernetes namespace lacks the temporary M6 label")
    resources = ["all", "networkpolicy", "persistentvolumeclaims"]
    listed = _json_command(runner, [
        kubectl, "--context", context, "--namespace", namespace, "get", ",".join(resources), "--output=json"
    ], deadline)
    if not isinstance(listed, dict) or listed.get("items") != []:
        raise M6VerificationError("J60.1 namespace is not empty")


def _verify_etcd_hbase_namespace(
    runner: CommandRunner, arguments: argparse.Namespace, deadline: float,
) -> dict[str, str]:
    command = [arguments.kubectl_bin, "--context", arguments.context, "get", "namespace",
               arguments.etcd_hbase_namespace, "--output=json"]
    namespace = _json_command(runner, command, deadline)
    metadata = namespace.get("metadata", {}) if isinstance(namespace, dict) else {}
    labels = metadata.get("labels", {}) if isinstance(metadata, dict) else {}
    status = namespace.get("status", {}) if isinstance(namespace, dict) else {}
    if (not isinstance(metadata, dict) or metadata.get("name") != arguments.etcd_hbase_namespace
        or not isinstance(labels, dict) or labels.get("etcd-hbase.dev/m6-temporary") != "true"
        or not isinstance(status, dict) or status.get("phase") != "Active"):
        raise M6VerificationError("etcd-hbase namespace is not an active temporary namespace")
    deployment = _json_command(runner, [
        arguments.kubectl_bin, "--context", arguments.context, "--namespace",
        arguments.etcd_hbase_namespace, "get", "deployment", arguments.etcd_hbase_deployment,
        "--output=json",
    ], deadline)
    spec = deployment.get("spec", {}) if isinstance(deployment, dict) else {}
    deploy_status = deployment.get("status", {}) if isinstance(deployment, dict) else {}
    template = spec.get("template", {}) if isinstance(spec, dict) else {}
    template_metadata = template.get("metadata", {}) if isinstance(template, dict) else {}
    pod_labels = template_metadata.get("labels", {}) if isinstance(template_metadata, dict) else {}
    desired = spec.get("replicas") if isinstance(spec, dict) else None
    ready = deploy_status.get("readyReplicas", 0) if isinstance(deploy_status, dict) else 0
    expected_selector = {"app.kubernetes.io/name": "etcd-hbase-runtime"}
    if type(desired) is not int or desired < 1 or type(ready) is not int or ready < desired:
        raise M6VerificationError("etcd-hbase deployment is not fully ready")
    if not isinstance(pod_labels, dict) or any(pod_labels.get(key) != value for key, value in expected_selector.items()):
        raise M6VerificationError("deployment does not match the etcd-hbase runtime Pod selector")
    return {key: value for key, value in pod_labels.items() if isinstance(key, str) and isinstance(value, str)}


def _selector_may_match(selector: Any, pod_labels: dict[str, str]) -> bool:
    if not isinstance(selector, dict):
        raise M6VerificationError("existing NetworkPolicy has an invalid Pod selector")
    labels = selector.get("matchLabels", {})
    if not isinstance(labels, dict):
        raise M6VerificationError("existing NetworkPolicy has invalid matchLabels")
    if any(pod_labels.get(key) != value for key, value in labels.items()):
        return False
    expressions = selector.get("matchExpressions", [])
    if not isinstance(expressions, list):
        raise M6VerificationError("existing NetworkPolicy has invalid matchExpressions")
    for expression in expressions:
        if not isinstance(expression, dict):
            raise M6VerificationError("existing NetworkPolicy selector expression is invalid")
        key = expression.get("key")
        operator = expression.get("operator")
        values = expression.get("values", [])
        actual = pod_labels.get(key)
        if operator == "In" and actual not in values:
            return False
        if operator == "NotIn" and actual in values:
            return False
        if operator == "Exists" and key not in pod_labels:
            return False
        if operator == "DoesNotExist" and key in pod_labels:
            return False
        if operator not in {"In", "NotIn", "Exists", "DoesNotExist"}:
            raise M6VerificationError("existing NetworkPolicy selector operator is unsupported")
    return True


def _verify_all_selected_egress_policies(
    runner: CommandRunner, arguments: argparse.Namespace, pod_labels: dict[str, str],
    required_name: str, deadline: float,
) -> None:
    policies = _json_command(runner, [
        arguments.kubectl_bin, "--context", arguments.context, "--namespace",
        arguments.etcd_hbase_namespace, "get", "networkpolicies", "--output=json",
    ], deadline)
    items = policies.get("items") if isinstance(policies, dict) else None
    if not isinstance(items, list):
        raise M6VerificationError("live NetworkPolicy listing is invalid")
    if not any(
        isinstance(policy, dict) and policy.get("metadata", {}).get("name") == required_name
        for policy in items
    ):
        raise M6VerificationError("required no-Kafka NetworkPolicy is missing")
    for policy in items:
        spec = policy.get("spec", {}) if isinstance(policy, dict) else {}
        if not isinstance(spec, dict) or not _selector_may_match(spec.get("podSelector"), pod_labels):
            continue
        policy_types = spec.get("policyTypes")
        if policy_types is None:
            policy_types = ["Ingress", "Egress"] if "egress" in spec else ["Ingress"]
        if not isinstance(policy_types, list):
            raise M6VerificationError("existing NetworkPolicy policyTypes are invalid")
        if "Egress" not in policy_types:
            continue
        egress = spec.get("egress")
        if egress:
            _validate_egress_rules(egress)


def _verify_j55(runner: CommandRunner, arguments: argparse.Namespace, manifest: dict[str, Any], deadline: float) -> None:
    command = [
        "scripts/dev/m3-admin.sh", "init", "status", "--config", arguments.j55_config,
        "--table-group", manifest["etcd_hbase"]["table_group_id"], "--history-layout",
        manifest["etcd_hbase"]["history_layout"], "--pin-registry", arguments.pin_registry,
        "--bootstrap-input", arguments.bootstrap_input,
        "--bootstrap-operator-config", arguments.bootstrap_operator_config,
    ]
    output = _command_text(runner, command, deadline)
    match = re.search(r"bootstrap status=([A-Z_]+) registry_phase=([A-Z_]+)", output)
    if match is None or match.groups() != ("ACTIVE", "ACTIVE"):
        raise M6VerificationError("J55 table group is not ACTIVE")


def _verify_auth_registry(
    runner: CommandRunner, arguments: argparse.Namespace, manifest: dict[str, Any], deadline: float,
) -> None:
    if manifest["etcd_hbase"]["auth_mode"] == "DEV_NO_AUTH_SMOKE_ONLY":
        return
    command = [
        "scripts/dev/launch-server.sh", "auth-registry", "status", "--config",
        arguments.auth_registry_config, "--m3-config", arguments.m3_config,
    ]
    status = _json_command(runner, command, deadline)
    if not isinstance(status, dict) or "configuration_update" in status:
        raise M6VerificationError("J51 auth-registry has an incomplete configuration update")
    group_id = manifest["etcd_hbase"]["table_group_id"]
    groups = status.get("groups")
    matching_groups = [group for group in groups if isinstance(group, dict)
                       and group.get("table_group_id") == group_id] if isinstance(groups, list) else []
    active = len(matching_groups) == 1 and matching_groups[0].get("enabled") is True
    if status.get("initialized") is not True or not active:
        raise M6VerificationError("J51 auth-registry does not contain the active smoke table group")


def _verify_etcd_auth_secret(
    runner: CommandRunner, arguments: argparse.Namespace, values: dict[str, Any], deadline: float,
) -> None:
    if not values["etcd"]["auth"]["enabled"]:
        return
    secret_name = values["etcd"]["auth"]["secretName"]
    secret = _json_command(runner, [
        arguments.kubectl_bin, "--context", arguments.context, "--namespace", arguments.namespace,
        "get", "secret", secret_name, "--output=json",
    ], deadline)
    metadata = secret.get("metadata", {}) if isinstance(secret, dict) else {}
    if not isinstance(metadata, dict) or metadata.get("name") != secret_name:
        raise M6VerificationError("Milvus etcd auth Secret reference is missing")


def _verify_empty_table_group(
    runner: CommandRunner, arguments: argparse.Namespace, values: dict[str, Any],
    cluster_id: int, deadline: float,
) -> None:
    endpoint = values["etcd"]["endpoints"][0]
    command = [
        arguments.etcdctl_bin, "--endpoints", endpoint, "--dial-timeout=5s", "--command-timeout=10s",
        "get", "", "--from-key", "--count-only", "--limit=1", "--write-out=json",
    ]
    for option, value in (("--cacert", arguments.etcdctl_ca), ("--cert", arguments.etcdctl_cert),
                          ("--key", arguments.etcdctl_key)):
        if value:
            command.extend([option, value])
    secret_name = arguments.password_env
    if values["etcd"]["auth"]["enabled"] and (
        not os.environ.get("ETCDCTL_USER") or not secret_name or not os.environ.get(secret_name)
    ):
        raise ExternalBlockerError("secure etcd preflight requires ETCDCTL_USER and --password-env")
    prior_password = os.environ.get("ETCDCTL_PASSWORD")
    if secret_name:
        os.environ["ETCDCTL_PASSWORD"] = os.environ[secret_name]
    try:
        output = _json_command(runner, command, deadline)
    finally:
        if secret_name:
            if prior_password is None:
                os.environ.pop("ETCDCTL_PASSWORD", None)
            else:
                os.environ["ETCDCTL_PASSWORD"] = prior_password
    header = output.get("header") if isinstance(output, dict) else None
    if not isinstance(header, dict) or header.get("cluster_id") != cluster_id:
        raise M6VerificationError("table group probe returned an unexpected cluster ID")
    count = output.get("count", 0)
    if type(count) is not int or count < 0 or output.get("kvs") or output.get("more"):
        raise M6VerificationError("table group probe returned an invalid count response")
    if count:
        raise M6VerificationError("etcd table group contains existing business keys")


def _verify_runtime_has_no_queue_dependency(
    runner: CommandRunner, arguments: argparse.Namespace, deadline: float,
) -> None:
    for path in (ROOT / "pom.xml", ROOT / "core/pom.xml", ROOT / "hbase/pom.xml", ROOT / "server/pom.xml"):
        try:
            root = ElementTree.fromstring(read_bytes_safely(path))
        except (ElementTree.ParseError, M6VerificationError) as error:
            raise M6VerificationError("service dependency metadata could not be checked") from error
        for element in root.iter():
            if element.tag.rsplit("}", 1)[-1] in {"groupId", "artifactId"} and _QUEUE_DEPENDENCIES.search(element.text or ""):
                raise M6VerificationError("etcd-hbase build declares a message-queue client dependency")
    command = [
        arguments.kubectl_bin, "--context", arguments.context, "--namespace", arguments.etcd_hbase_namespace,
        "exec", f"deployment/{arguments.etcd_hbase_deployment}", "--", "sh", "-c",
        "if tr '\\000' '\\n' </proc/1/environ | grep -Eiq 'KAFKA|PULSAR|ROCKSMQ|WOODPECKER'; then exit 1; fi",
    ]
    _command_output(runner, command, deadline)


def _run_milvus_operations(
    runner: CommandRunner, arguments: argparse.Namespace, token_env: str,
    collection_name: str, deadline: float,
) -> None:
    source = """import os, sys
from pymilvus import DataType, MilvusClient
uri, token_name = sys.argv[1:3]
token = os.environ.get(token_name) if token_name else None
client = MilvusClient(uri=uri, token=token)
collection = sys.argv[3]
try:
    schema = MilvusClient.create_schema(auto_id=False, enable_dynamic_field=False)
    schema.add_field(field_name='id', datatype=DataType.INT64, is_primary=True)
    schema.add_field(field_name='vector', datatype=DataType.FLOAT_VECTOR, dim=8)
    client.create_collection(collection_name=collection, schema=schema)
    rows = [{'id': row, 'vector': [float((row + column) % 7) for column in range(8)]} for row in range(100)]
    result = client.insert(collection_name=collection, data=rows)
    if result.get('insert_count') != 100:
        raise RuntimeError('insert count mismatch')
    client.flush(collection_name=collection)
    index_params = client.prepare_index_params()
    index_params.add_index(field_name='vector', index_type='FLAT', metric_type='IP', params={})
    client.create_index(collection_name=collection, index_params=index_params)
    client.load_collection(collection_name=collection)
    matches = client.search(collection_name=collection, data=[[0.0] * 8], limit=5, search_params={'metric_type': 'IP', 'params': {}})
    if not matches or not matches[0]:
        raise RuntimeError('search returned no matches')
finally:
    try:
        if client.has_collection(collection_name=collection):
            client.drop_collection(collection_name=collection)
    finally:
        client.close()
"""
    _command_output(runner, [
        sys.executable, "-c", source, arguments.milvus_uri, token_env, collection_name,
    ], deadline)


def _collection_cleanup_command(arguments: argparse.Namespace, token_env: str, collection: str) -> list[str]:
    source = """import os, sys
from pymilvus import MilvusClient
uri, token_name, collection = sys.argv[1:4]
client = MilvusClient(uri=uri, token=os.environ.get(token_name) if token_name else None)
try:
    if client.has_collection(collection_name=collection):
        client.drop_collection(collection_name=collection)
finally:
    client.close()
"""
    return [sys.executable, "-c", source, arguments.milvus_uri, token_env, collection]


def _source_identity(runner: CommandRunner, deadline: float) -> str:
    commit = _command_text(runner, ["git", "rev-parse", "HEAD"], deadline).strip()
    clean = _command_text(runner, ["git", "status", "--porcelain"], deadline).strip() == ""
    if re.fullmatch(r"[0-9a-f]{40}", commit) is None or not clean:
        raise M6VerificationError("live evidence requires a clean, committed source tree")
    return commit


def _prepare_evidence_directory(directory: str | Path) -> Path:
    target = Path(directory).absolute()
    current = Path(target.anchor)
    for component in target.parts[1:]:
        current /= component
        if current.is_symlink():
            raise M6VerificationError("evidence directory may not contain symbolic links")
    if target.exists():
        if not target.is_dir() or any(target.iterdir()):
            raise M6VerificationError("evidence directory must be new or empty")
    else:
        target.mkdir(mode=0o700, parents=False)
    os.chmod(target, 0o700)
    return target


def _cleanup_commands(
    runner: CommandRunner,
    arguments: argparse.Namespace,
    release: str,
    topic_prefix: str,
    release_attempted: bool,
    policy_name: str | None,
    collection_attempted: bool,
    collection: str,
    token_env: str,
    deadline: float,
) -> list[str]:
    errors: list[str] = []
    commands: list[tuple[str, list[str]]] = []
    if collection_attempted:
        commands.append(("milvus-collection", _collection_cleanup_command(arguments, token_env, collection)))
    if release_attempted:
        commands.append(("milvus-release", [
            arguments.helm_bin, "uninstall", release, "--kube-context", arguments.context,
            "--namespace", arguments.namespace, "--wait", "--timeout", "60s", "--ignore-not-found",
        ]))
    if policy_name is not None:
        commands.append(("network-policy", [
            arguments.kubectl_bin, "--context", arguments.context, "--namespace", arguments.etcd_hbase_namespace,
            "delete", "networkpolicy", policy_name, "--ignore-not-found=true",
        ]))
    for name, command in commands:
        try:
            _command_output(runner, command, deadline)
        except M6VerificationError:
            errors.append(name)
    if "milvus-release" in errors:
        # A release that may still be running can recreate topics.
        errors.append("kafka-topics")
    elif release_attempted:
        try:
            _cleanup_kafka_topics(runner, arguments, topic_prefix, deadline)
        except M6VerificationError:
            errors.append("kafka-topics")
    return errors


@dataclass(frozen=True)
class ApplyContext:
    token_env: str
    operation_deadline: float
    total_deadline: float
    started_at: float
    source_commit: str
    evidence_directory: Path
    release: str
    topic_prefix: str
    collection: str


def _validate_apply_configuration(
    arguments: argparse.Namespace, values: dict[str, Any], manifest: dict[str, Any],
) -> str:
    if manifest["scope"] != "public-temporary-l3" or manifest["milvus"]["topology"] != "smoke-minimal":
        raise M6VerificationError("J60.1 live smoke requires a temporary smoke-minimal manifest")
    if values["milvus"]["image"]["digest"] != manifest["milvus"]["image_digest"]:
        raise M6VerificationError("values and manifest Milvus image digests do not match")
    if set(values["milvus"]["image"]["digest"].removeprefix("sha256:")) == {"0"}:
        raise M6VerificationError("Milvus image digest is still the template placeholder")
    if manifest["milvus"]["version"] != "v3.0.1":
        raise M6VerificationError("J60.1 is pinned to Milvus v3.0.1")
    secure_etcd_auth = manifest["etcd_hbase"]["auth_mode"] != "DEV_NO_AUTH_SMOKE_ONLY"
    if values["etcd"]["ssl"]["enabled"] != manifest["etcd_hbase"]["tls_enabled"]:
        raise M6VerificationError("manifest TLS mode and Milvus etcd TLS setting do not match")
    if values["etcd"]["auth"]["enabled"] != secure_etcd_auth:
        raise M6VerificationError("manifest auth mode and Milvus etcd auth setting do not match")
    if manifest["etcd_hbase"]["auth_mode"] != "DEV_NO_AUTH_SMOKE_ONLY" and (
        not arguments.auth_registry_config or not arguments.m3_config
    ):
        raise ExternalBlockerError("secure smoke requires J51 auth-registry configuration inputs")
    if (not arguments.chart or not arguments.j55_config or not arguments.bootstrap_input
        or not arguments.bootstrap_operator_config or not arguments.etcd_hbase_deployment):
        raise ExternalBlockerError("live smoke requires a chart and J55 bootstrap status inputs")
    if not re.fullmatch(r"[1-9][0-9]{0,2}:[1-9][0-9]{0,2}:[1-9][0-9]{0,5}", arguments.pin_registry):
        raise M6VerificationError("pin registry dimensions are invalid")
    if values["milvus"]["auth"]["enabled"] and not arguments.milvus_token_env:
        raise M6VerificationError("authenticated Milvus smoke requires a token environment variable name")
    token_env = arguments.milvus_token_env or ""
    if token_env and _ENVIRONMENT_NAME.fullmatch(token_env) is None:
        raise M6VerificationError("Milvus token environment variable name is invalid")
    if token_env and token_env not in os.environ:
        raise M6VerificationError("Milvus token environment variable is not set")
    if arguments.password_env and _ENVIRONMENT_NAME.fullmatch(arguments.password_env) is None:
        raise M6VerificationError("password environment variable name is invalid")
    if arguments.password_env and arguments.password_env not in os.environ:
        raise M6VerificationError("password environment variable is not set")
    _validate_apply_resources(arguments)
    if arguments.namespace == arguments.etcd_hbase_namespace:
        raise M6VerificationError("Milvus and etcd-hbase require separate temporary namespaces")
    return token_env


def _validate_apply_resources(arguments: argparse.Namespace) -> None:
    namespace_pattern = r"[a-z0-9](?:[-a-z0-9]{0,61}[a-z0-9])?"
    if re.fullmatch(namespace_pattern, arguments.namespace) is None or re.fullmatch(
        namespace_pattern, arguments.etcd_hbase_namespace
    ) is None:
        raise M6VerificationError("temporary namespace name is invalid")
    context = arguments.context
    if (not context or context.startswith("-") or
        any(char.isspace() or ord(char) < 32 for char in context)):
        raise M6VerificationError("Kubernetes context is invalid")
    executable_names = (
        arguments.kubectl_bin, arguments.helm_bin, arguments.kafka_topics_bin, arguments.etcdctl_bin,
    )
    if any(not isinstance(name, str) or re.fullmatch(r"[A-Za-z0-9._-]+", name) is None
           or name.startswith("-") for name in executable_names):
        raise M6VerificationError("a command executable name is invalid")
    if arguments.release and re.fullmatch(r"[a-z0-9](?:[-a-z0-9]{0,51}[a-z0-9])?", arguments.release) is None:
        raise M6VerificationError("Helm release name is invalid")
    if arguments.milvus_uri:
        _parse_milvus_uri(arguments.milvus_uri)


def _parse_milvus_uri(value: str) -> SplitResult:
    try:
        uri = urlsplit(value)
        port = uri.port
    except ValueError as error:
        raise M6VerificationError("Milvus URI is invalid") from error
    if (uri.scheme not in {"http", "https"} or not uri.hostname or uri.username or uri.password
        or uri.path not in {"", "/"} or uri.query or uri.fragment
        or (port is not None and not 1 <= port <= 65535)):
        raise M6VerificationError("Milvus URI is invalid or contains inline credentials")
    return uri


def _prepare_apply_context(
    arguments: argparse.Namespace, token_env: str, manifest: dict[str, Any],
    runner: CommandRunner, started_at: float,
) -> ApplyContext:
    total_deadline = started_at + arguments.timeout_seconds
    cleanup_reserve = min(60, max(10, arguments.timeout_seconds // 10))
    operation_deadline = total_deadline - cleanup_reserve
    source_commit = _source_identity(runner, operation_deadline)
    if source_commit != manifest["source_commit"] or manifest["worktree_clean"] is not True:
        raise M6VerificationError("manifest source identity does not match the clean checkout")
    evidence_directory = _prepare_evidence_directory(arguments.evidence_dir)
    release = arguments.release or f"j60-smoke-{secrets.token_hex(4)}"
    topic_prefix = f"j60-smoke-{secrets.token_hex(16)}"
    collection_name = f"j60_smoke_{secrets.token_hex(12)}"
    arguments.collection_name = collection_name
    return ApplyContext(token_env, operation_deadline, total_deadline, started_at, source_commit,
                        evidence_directory, release, topic_prefix, collection_name)


def _apply_namespace_preflight(
    arguments: argparse.Namespace,
    values: dict[str, Any],
    manifest: dict[str, Any],
    policy: dict[str, Any],
    runner: CommandRunner,
    context: ApplyContext,
    stages: dict[str, bool],
) -> None:
    deadline = context.operation_deadline
    _verify_namespace(runner, arguments.kubectl_bin, arguments.context, arguments.namespace, deadline)
    _verify_owned_resources_absent(runner, arguments, context, policy["metadata"]["name"], deadline)
    if _list_kafka_topics(runner, arguments, context.topic_prefix, deadline):
        raise M6VerificationError("refusing to use an existing smoke Kafka topic prefix")
    pod_labels = _verify_etcd_hbase_namespace(runner, arguments, deadline)
    _verify_j55(runner, arguments, manifest, deadline)
    _verify_auth_registry(runner, arguments, manifest, deadline)
    _verify_etcd_auth_secret(runner, arguments, values, deadline)
    _verify_empty_table_group(runner, arguments, values, int(manifest["etcd_hbase"]["cluster_id"]), deadline)
    stages["table_group_isolated"] = True
    _verify_runtime_has_no_queue_dependency(runner, arguments, deadline)
    _apply_and_check_policy(runner, arguments, policy, pod_labels, deadline, stages)


def _verify_owned_resources_absent(
    runner: CommandRunner,
    arguments: argparse.Namespace,
    context: ApplyContext,
    policy_name: str,
    deadline: float,
) -> None:
    policies = _json_command(runner, [
        arguments.kubectl_bin, "--context", arguments.context, "--namespace",
        arguments.etcd_hbase_namespace, "get", "networkpolicies", "--output=json",
    ], deadline)
    items = policies.get("items") if isinstance(policies, dict) else None
    if not isinstance(items, list):
        raise M6VerificationError("pre-existing NetworkPolicy listing is invalid")
    if any(
        isinstance(policy, dict) and policy.get("metadata", {}).get("name") == policy_name
        for policy in items
    ):
        raise M6VerificationError("refusing to replace a pre-existing no-Kafka NetworkPolicy")
    releases = _json_command(runner, [
        arguments.helm_bin, "list", "--kube-context", arguments.context,
        "--namespace", arguments.namespace, "--filter", f"^{context.release}$", "--output", "json",
    ], deadline)
    if not isinstance(releases, list):
        raise M6VerificationError("pre-existing Helm release listing is invalid")
    if any(isinstance(release, dict) and release.get("name") == context.release for release in releases):
        raise M6VerificationError("refusing to replace a pre-existing Helm release")


def _apply_and_check_policy(
    runner: CommandRunner,
    arguments: argparse.Namespace,
    policy: dict[str, Any],
    pod_labels: dict[str, str],
    deadline: float,
    stages: dict[str, bool],
) -> None:
    policy_file = str(Path(arguments.network_policy).resolve())
    # The API server can persist the policy before the client receives its result.
    stages["policy"] = True
    _command_output(runner, [
        arguments.kubectl_bin, "--context", arguments.context,
        "--namespace", arguments.etcd_hbase_namespace, "apply", "-f", policy_file,
    ], deadline)
    live_policy = _json_command(runner, [
        arguments.kubectl_bin, "--context", arguments.context,
        "--namespace", arguments.etcd_hbase_namespace,
        "get", "networkpolicy", policy["metadata"]["name"], "--output=json",
    ], deadline)
    _validate_policy(live_policy)
    _verify_all_selected_egress_policies(
        runner, arguments, pod_labels, policy["metadata"]["name"], deadline,
    )


def _kafka_command(arguments: argparse.Namespace, *options: str) -> list[str]:
    command = [arguments.kafka_topics_bin, "--bootstrap-server", arguments.kafka_address, *options]
    if arguments.kafka_command_config:
        command.extend(["--command-config", arguments.kafka_command_config])
    return command


def _list_kafka_topics(
    runner: CommandRunner, arguments: argparse.Namespace, topic_prefix: str, deadline: float,
) -> list[str]:
    output = _command_text(runner, _kafka_command(arguments, "--list"), deadline)
    return sorted({
        name for name in output.splitlines() if re.fullmatch(
            re.escape(topic_prefix) + r"-[a-zA-Z0-9._-]+", name,
        )
    })


def _cleanup_kafka_topics(
    runner: CommandRunner, arguments: argparse.Namespace, topic_prefix: str, deadline: float,
) -> None:
    topics = _list_kafka_topics(runner, arguments, topic_prefix, deadline)
    if not topics:
        return
    # Kafka's --topic accepts a regular expression. Delete only the observed exact names.
    exact_topics = "^(" + "|".join(map(re.escape, topics)) + ")$"
    _command_output(runner, _kafka_command(arguments, "--delete", "--if-exists", "--topic", exact_topics), deadline)
    while _list_kafka_topics(runner, arguments, topic_prefix, deadline):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise M6VerificationError("Kafka topic deletion was not confirmed")
        time.sleep(min(1.0, remaining))


def _render_chart_values(values: dict[str, Any], release: str, topic_prefix: str) -> dict[str, Any]:
    etcd = values["etcd"]
    milvus = values["milvus"]
    tls = {"enabled": etcd["ssl"]["enabled"]}
    runtime_etcd = {key: etcd[key] for key in ("use", "rootPath", "metaSubPath", "kvSubPath", "requestTimeout")}
    runtime_etcd["ssl"] = tls
    runtime_etcd["auth"] = {"enabled": etcd["auth"]["enabled"]}
    chart_values: dict[str, Any] = {
        "fullnameOverride": release,
        "cluster": {"enabled": True},
        "image": {"all": {"repository": "milvusdb/milvus",
                          "tag": f'{milvus["image"]["tag"]}@{milvus["image"]["digest"]}'}},
        "etcd": {"enabled": False},
        "externalEtcd": {"enabled": True, "endpoints": etcd["endpoints"]},
        "kafka": {"enabled": False},
        "externalKafka": {"enabled": True, "brokerList": values["kafka"]["address"],
                          "securityProtocol": "PLAINTEXT"},
        "pulsar": {"enabled": False},
        "pulsarv3": {"enabled": False},
        "streaming": {"enabled": True, "woodpecker": {"embedded": False}},
        "woodpecker": {"enabled": False},
    }
    if tls["enabled"]:
        mount = "/etc/milvus-etcd-tls"
        tls.update({"tlsCert": f"{mount}/tls.crt", "tlsKey": f"{mount}/tls.key",
                    "tlsCACert": f"{mount}/ca.crt", "tlsMinVersion": "1.2"})
        chart_values["volumes"] = [{"name": "etcd-tls", "secret": {"secretName": etcd["ssl"]["secretName"]}}]
        chart_values["volumeMounts"] = [{"name": "etcd-tls", "mountPath": mount, "readOnly": True}]
    for role, replicas in milvus["components"].items():
        component = {"enabled": True, "replicas": replicas}
        if etcd["auth"]["enabled"]:
            component["extraEnv"] = [
                {"name": variable, "valueFrom": {"secretKeyRef": {"name": etcd["auth"]["secretName"], "key": key}}}
                for variable, key in (("etcd_auth_userName", "username"), ("etcd_auth_password", "password"))
            ]
        chart_values[role] = component
    chart_values["extraConfigFiles"] = {"user.yaml": json.dumps({
        "etcd": runtime_etcd,
        "metastore": values["metastore"],
        "mq": values["mq"],
        "msgChannel": {"chanNamePrefix": {"cluster": topic_prefix}},
        "common": {"security": {"authorizationEnabled": milvus["auth"]["enabled"]}},
    })}
    return chart_values


def _release_proxy_uri(
    runner: CommandRunner, arguments: argparse.Namespace, context: ApplyContext, service: str,
) -> str:
    document = _json_command(runner, [
        arguments.kubectl_bin, "--context", arguments.context, "--namespace", arguments.namespace,
        "get", "service", service, "--output=json",
    ], context.operation_deadline)
    metadata = document.get("metadata", {}) if isinstance(document, dict) else {}
    spec = document.get("spec", {}) if isinstance(document, dict) else {}
    annotations = metadata.get("annotations", {})
    selector = spec.get("selector", {})
    if (metadata.get("namespace") != arguments.namespace or metadata.get("name") != service
        or annotations.get("meta.helm.sh/release-name") != context.release
        or annotations.get("meta.helm.sh/release-namespace") != arguments.namespace
        or selector.get("app.kubernetes.io/instance") != context.release
        or selector.get("component") != "proxy"):
        raise M6VerificationError("proxy Service does not belong to the smoke release")
    ports = [
        entry.get("port") for entry in spec.get("ports", [])
        if isinstance(entry, dict) and entry.get("name") == "milvus" and entry.get("protocol") == "TCP"
    ]
    if len(ports) != 1 or type(ports[0]) is not int or not 1 <= ports[0] <= 65535:
        raise M6VerificationError("proxy Service must expose a single Milvus TCP port")
    host = f"{service}.{arguments.namespace}.svc"
    if not arguments.milvus_uri:
        return f"http://{host}:{ports[0]}"
    uri = _parse_milvus_uri(arguments.milvus_uri)
    if uri.port != ports[0] or uri.hostname not in {host, f"{host}.cluster.local", spec.get("clusterIP")}:
        raise M6VerificationError("Milvus URI must target the smoke release's proxy Service")
    return arguments.milvus_uri


def _deploy_smoke_milvus(
    arguments: argparse.Namespace, values: dict[str, Any], runner: CommandRunner,
    context: ApplyContext, stages: dict[str, bool], *, live: bool,
) -> None:
    chart = str(ClusterHandle._chart_path(arguments.chart))
    with tempfile.TemporaryDirectory(prefix="m6-milvus-values-") as directory:
        rendered_values = Path(directory) / "values.json"
        write_json_atomic(rendered_values, _render_chart_values(values, context.release, context.topic_prefix))
        stages["release"] = True
        _command_output(runner, [
            arguments.helm_bin, "upgrade", "--install", context.release, chart,
            "--kube-context", arguments.context, "--namespace", arguments.namespace,
            "--values", str(rendered_values), "--wait",
            "--timeout", f"{max(1, int(context.operation_deadline - time.monotonic()))}s",
        ], context.operation_deadline)
    with ClusterHandle(arguments.namespace, arguments.context, runner, command_timeout=60.0,
                       kubectl=arguments.kubectl_bin, helm=arguments.helm_bin) as cluster:
        proxy_service = arguments.proxy_service or context.release
        for service in (arguments.rootcoord_service or f"{context.release}-mixcoord", proxy_service):
            cluster.wait_for_service_ready(service, deadline=context.operation_deadline)
        if live:
            arguments.milvus_uri = _release_proxy_uri(runner, arguments, context, proxy_service)
        stages["collection"] = True
        _run_milvus_operations(
            runner, arguments, context.token_env, context.collection, context.operation_deadline,
        )


def _execute_apply(
    arguments: argparse.Namespace,
    values: dict[str, Any],
    manifest: dict[str, Any],
    policy: dict[str, Any],
    runner: CommandRunner,
    context: ApplyContext,
    *,
    live: bool,
) -> tuple[M6VerificationError | None, list[str], dict[str, bool], int]:
    stage_state = {
        "policy": False, "release": False, "collection": False,
        "table_group_isolated": False,
    }
    cleanup_errors: list[str] = []
    failure: M6VerificationError | None = None
    try:
        _apply_namespace_preflight(arguments, values, manifest, policy, runner, context, stage_state)
        _deploy_smoke_milvus(arguments, values, runner, context, stage_state, live=live)
        if not _list_kafka_topics(runner, arguments, context.topic_prefix, context.operation_deadline):
            raise M6VerificationError("Milvus smoke did not create any topics in its Kafka prefix")
    except M6VerificationError as error:
        failure = error
    finally:
        cleanup_errors = _cleanup_commands(
            runner, arguments, context.release, context.topic_prefix, stage_state["release"],
            policy["metadata"]["name"] if stage_state["policy"] else None,
            stage_state["collection"], context.collection,
            context.token_env, context.total_deadline,
        )
    duration_ms = int((time.monotonic() - context.started_at) * 1000)
    return failure, cleanup_errors, stage_state, duration_ms


def _live_evidence(
    manifest: dict[str, Any], manifest_sha256: str, case: dict[str, Any], source_commit: str,
    execution_mode: str,
    failure: M6VerificationError | None, cleanup_errors: list[str],
    stage_state: dict[str, bool], duration_ms: int,
) -> dict[str, Any]:

    passed = failure is None and not cleanup_errors
    evidence = {
        "schema": "m6-evidence/v1",
        "task": "J60.1",
        "execution_mode": execution_mode,
        "manifest_sha256": manifest_sha256,
        "source_commit": source_commit,
        "status": "passed" if passed else "failed",
        "scenarios": [{
            "id": case["scenario_ids"][0], "usage_ids": [], "case_id": case["scenario_ids"][0],
            "status": "passed" if passed else "failed", "duration_ms": duration_ms, "metrics": {},
            "error_chains": [], "notes": _evidence_notes(execution_mode, passed, cleanup_errors),
        }],
        "r10_range_audit": empty_range_audit(),
        "not_covered": case["not_covered"],
        "cleanup": {
            "containers_removed": not cleanup_errors,
            "temp_secrets_removed": True,
            "table_group_isolated": execution_mode == "live-l3" and stage_state["table_group_isolated"],
        },
    }
    return validate_evidence(
        evidence, manifest=manifest, manifest_sha256=manifest_sha256,
        required_scenarios=case["scenario_ids"],
    )


def _evidence_notes(execution_mode: str, passed: bool, cleanup_errors: list[str]) -> str:
    if cleanup_errors:
        return "J60.1 cleanup unconfirmed for " + ", ".join(cleanup_errors)
    if not passed:
        return "J60.1 smoke or cleanup failed"
    if execution_mode == "offline-unit":
        return "controlled runner only; not an L3 result"
    return ""


def _verify_live_chart(path: str | Path) -> None:
    chart = ClusterHandle._chart_path(path)
    if not chart.is_file() or sha256_file(chart) != SMOKE_CHART_SHA256:
        raise M6VerificationError("live smoke requires the locked Milvus 5.0.30 chart package")


def run_apply(
    arguments: argparse.Namespace,
    values: dict[str, Any],
    manifest: dict[str, Any],
    policy: dict[str, Any],
    case: dict[str, Any],
    manifest_sha256: str,
    runner: CommandRunner,
    execution_mode: str,
) -> dict[str, Any]:
    if execution_mode not in {"offline-unit", "live-l3"}:
        raise M6VerificationError("J60.1 evidence execution mode is invalid")
    started_at = time.monotonic()
    token_env = _validate_apply_configuration(arguments, values, manifest)
    if execution_mode == "live-l3":
        _verify_live_chart(arguments.chart)
    context = _prepare_apply_context(arguments, token_env, manifest, runner, started_at)
    failure, cleanup_errors, stages, duration_ms = _execute_apply(
        arguments, values, manifest, policy, runner, context, live=execution_mode == "live-l3",
    )
    evidence = _live_evidence(
        manifest, manifest_sha256, case, context.source_commit, execution_mode, failure,
        cleanup_errors, stages, duration_ms,
    )
    write_json_atomic(context.evidence_directory / "evidence-J60.1.json", evidence)
    if failure is not None:
        raise failure
    if cleanup_errors:
        raise M6VerificationError("J60.1 cleanup failed: " + ", ".join(cleanup_errors))
    return evidence


def _offline_evidence(manifest: dict[str, Any], manifest_sha256: str, case: dict[str, Any]) -> dict[str, Any]:
    evidence = {
        "schema": "m6-evidence/v1", "task": "J60.1", "execution_mode": "offline-unit",
        "manifest_sha256": manifest_sha256, "source_commit": manifest["source_commit"],
        "status": "passed", "scenarios": [{
            "id": case["scenario_ids"][0], "usage_ids": [], "case_id": case["scenario_ids"][0],
            "status": "passed", "duration_ms": 0, "metrics": {}, "error_chains": [],
            "notes": "static validation only; not an L3 result",
        }],
        "r10_range_audit": empty_range_audit(), "not_covered": case["not_covered"],
        "cleanup": {"containers_removed": True, "temp_secrets_removed": True, "table_group_isolated": False},
    }
    return validate_evidence(
        evidence, manifest=manifest, manifest_sha256=manifest_sha256,
        required_scenarios=case["scenario_ids"],
    )


def _load_inputs(arguments: argparse.Namespace) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any], str]:
    values, _ = _parse_json_yaml(arguments.values, "values")
    policy, _ = _parse_json_yaml(arguments.network_policy, "network policy")
    case, _ = _parse_json_yaml(arguments.case_file, "case manifest")
    schema = read_json_safely(VALUES_SCHEMA)
    manifest_path = arguments.manifest or DEFAULT_MANIFEST
    manifest, manifest_sha256 = load_environment_manifest(manifest_path)
    checked_values, checked_manifest, checked_policy, checked_case = validate_offline_inputs(
        values, manifest, policy, case, schema,
    )
    return checked_values, checked_manifest, checked_policy, checked_case, manifest_sha256


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true", help="run against a labeled temporary namespace")
    parser.add_argument("--values", default=str(DEFAULT_VALUES))
    parser.add_argument("--manifest")
    parser.add_argument("--network-policy", default=str(DEFAULT_POLICY))
    parser.add_argument("--case-file", default=str(DEFAULT_CASE))
    parser.add_argument("--evidence-dir")
    parser.add_argument("--timeout-seconds", type=int, default=900)
    parser.add_argument("--password-env", help="name of an environment variable; never a password literal")
    parser.add_argument("--context")
    parser.add_argument("--namespace")
    parser.add_argument("--chart")
    parser.add_argument("--release")
    parser.add_argument("--j55-config")
    parser.add_argument("--bootstrap-input")
    parser.add_argument("--bootstrap-operator-config")
    parser.add_argument("--pin-registry", default="2:16:60000")
    parser.add_argument("--auth-registry-config")
    parser.add_argument("--m3-config")
    parser.add_argument("--etcdctl-bin", default="etcdctl")
    parser.add_argument("--etcdctl-ca")
    parser.add_argument("--etcdctl-cert")
    parser.add_argument("--etcdctl-key")
    parser.add_argument("--kafka-topics-bin", default="kafka-topics.sh")
    parser.add_argument("--kafka-command-config")
    parser.add_argument("--milvus-uri", help="optional URI of the smoke release Proxy Service")
    parser.add_argument("--milvus-token-env")
    parser.add_argument("--etcd-hbase-namespace")
    parser.add_argument("--etcd-hbase-deployment")
    parser.add_argument("--rootcoord-service", help="override the release MixCoord service")
    parser.add_argument("--proxy-service", help="override the release Proxy service")
    parser.add_argument("--kubectl-bin", default="kubectl")
    parser.add_argument("--helm-bin", default="helm")
    return parser


def main(argv: list[str] | None = None, *, runner: CommandRunner | None = None) -> int:
    arguments = _parser().parse_args(argv)
    if arguments.timeout_seconds < 60 or arguments.timeout_seconds > 3600:
        print("j60_smoke: timeout-seconds must be within 60..3600", file=sys.stderr)
        return 2
    if arguments.apply:
        required = (arguments.manifest, arguments.evidence_dir, arguments.context, arguments.namespace,
                    arguments.etcd_hbase_namespace, arguments.chart,
                    arguments.etcd_hbase_deployment, arguments.j55_config,
                    arguments.bootstrap_input, arguments.bootstrap_operator_config)
        if any(not value for value in required):
            print("j60_smoke: --apply is missing required environment inputs", file=sys.stderr)
            return 2
    try:
        values, manifest, policy, case, manifest_sha256 = _load_inputs(arguments)
        arguments.kafka_address = values["kafka"]["address"]
        if arguments.apply:
            evidence = run_apply(arguments, values, manifest, policy, case, manifest_sha256,
                                 runner or SubprocessCommandRunner(),
                                 "offline-unit" if runner is not None else "live-l3")
        else:
            evidence = _offline_evidence(manifest, manifest_sha256, case)
        print(json.dumps(evidence, ensure_ascii=False, sort_keys=True))
        return 0
    except ExternalBlockerError as error:
        print(f"j60_smoke: {error}", file=sys.stderr)
        return 2
    except (M6VerificationError, OSError, ValueError) as error:
        print(f"j60_smoke: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
