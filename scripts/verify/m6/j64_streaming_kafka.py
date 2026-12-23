"""Offline J64 checks and live verification of the etcd-hbase zero-Kafka boundary."""

from __future__ import annotations

import argparse
import ipaddress
import json
import os
import re
import sys
import time
import xml.etree.ElementTree as ElementTree
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.verify.m6.audit_client import empty_range_audit
from scripts.verify.m6.common import (
    M6VerificationError,
    parse_json_safely,
    read_bytes_safely,
    read_json_safely,
    sha256_bytes,
    write_json_atomic,
)
from scripts.verify.m6.orchestrator import ClusterHandle, CommandRunner, SubprocessCommandRunner
from scripts.verify.m6.schema import validate_environment_manifest, validate_evidence

DEFAULT_CASE = ROOT / "testkit/cases/m6/J64.json"
DEFAULT_POLICY = ROOT / "deploy/milvus/k8s/networkpolicy-no-kafka-egress.yaml"
DEFAULT_MANIFEST = ROOT / "config/examples/m6/smoke-manifest.example.json"
DEFAULT_RUNTIME_MANIFEST = ROOT / "target/runtime/runtime-dependencies.json"
PRODUCTION_MODULES = ("protocol", "spi", "core", "hbase", "grpc", "admin", "server")
POM_PATHS = (ROOT / "pom.xml", *(ROOT / module / "pom.xml" for module in PRODUCTION_MODULES))
KAFKA_PORTS = {9092, 9093, 9094, 9096, 29092}
_KAFKA_ARTIFACT = re.compile(r"(?:^|[._-])kafka(?:$|[._-])", re.IGNORECASE)
_NAMESPACE = re.compile(r"[a-z0-9](?:[-a-z0-9]{0,61}[a-z0-9])?\Z")
_EXECUTABLE = re.compile(r"[A-Za-z0-9._-]+\Z")
_REMOTE_DIRECTORY = re.compile(r"/(?:[A-Za-z0-9._-]+/)*[A-Za-z0-9._-]+\Z")


def _positive_revision(value: Any, label: str) -> int:
    if type(value) is not int or value < 1:
        raise M6VerificationError(f"{label} must be a positive integer")
    return value


def _nonempty_text(value: Any, label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise M6VerificationError(f"{label} must be a non-empty string")
    return value


def validate_metadata_order(events: Any) -> dict[str, int]:
    """Require each checkpoint to follow and reference persisted child metadata."""
    if not isinstance(events, list) or not events:
        raise M6VerificationError("metadata observation must contain events")

    persisted: dict[str, int] = {}
    checkpoints: dict[tuple[str, str], int] = {}
    for index, event in enumerate(events):
        if not isinstance(event, dict):
            raise M6VerificationError("metadata event must be an object")
        kind = event.get("kind")
        key = _nonempty_text(event.get("key"), f"events[{index}].key")
        revision = _positive_revision(event.get("mod_revision"), f"events[{index}].mod_revision")
        if kind == "submetadata":
            persisted[key] = revision
            continue
        if kind not in {"salvage_checkpoint", "consume_checkpoint"}:
            raise M6VerificationError("metadata event kind is unsupported")

        references = event.get("references")
        if not isinstance(references, list) or not references:
            raise M6VerificationError("checkpoint must name its dependent submetadata")
        for reference in references:
            if not isinstance(reference, dict):
                raise M6VerificationError("checkpoint reference must be an object")
            child_key = _nonempty_text(reference.get("key"), "checkpoint reference key")
            child_revision = _positive_revision(reference.get("mod_revision"), "checkpoint reference revision")
            if persisted.get(child_key) != child_revision:
                raise M6VerificationError("checkpoint precedes or references stale submetadata")
            if revision < child_revision:
                raise M6VerificationError("checkpoint revision is older than referenced submetadata")

        checkpoint_identity = (kind, key)
        if revision <= checkpoints.get(checkpoint_identity, 0):
            raise M6VerificationError("checkpoint revision did not advance")
        checkpoints[checkpoint_identity] = revision

    if not checkpoints:
        raise M6VerificationError("metadata observation did not include a checkpoint")
    return {f"{kind}:{key}": revision for (kind, key), revision in checkpoints.items()}


def validate_replay_recovery(observation: Any) -> dict[str, int]:
    """Check acknowledged primary keys survive exactly once and checkpoints advance."""
    if not isinstance(observation, dict):
        raise M6VerificationError("recovery observation must be an object")
    acknowledged = observation.get("acknowledged_primary_keys")
    counts = observation.get("query_primary_key_counts")
    if not isinstance(acknowledged, list) or not acknowledged:
        raise M6VerificationError("recovery observation has no acknowledged writes")
    if any(not isinstance(key, str) or not key for key in acknowledged):
        raise M6VerificationError("acknowledged primary keys are invalid")
    if len(acknowledged) != len(set(acknowledged)):
        raise M6VerificationError("acknowledged writes contain duplicate primary keys")
    if not isinstance(counts, dict) or any(type(count) is not int or count < 0 for count in counts.values()):
        raise M6VerificationError("recovery query counts are invalid")
    if set(counts) != set(acknowledged) or any(counts[key] != 1 for key in acknowledged):
        raise M6VerificationError("replayed data is missing, duplicated, or contains unexpected keys")

    before = observation.get("checkpoint_before")
    after = observation.get("checkpoint_after")
    if not isinstance(before, dict) or not before or not isinstance(after, dict):
        raise M6VerificationError("recovery checkpoint snapshots are incomplete")
    if len(before) < 2:
        raise M6VerificationError("recovery must cover multiple pchannels")
    if set(before) != set(after):
        raise M6VerificationError("recovery checkpoint channel coverage changed")
    advances: dict[str, int] = {}
    for channel, previous in before.items():
        channel = _nonempty_text(channel, "checkpoint channel")
        previous_revision = _positive_revision(previous, f"checkpoint_before.{channel}")
        current_revision = _positive_revision(after[channel], f"checkpoint_after.{channel}")
        if current_revision <= previous_revision:
            raise M6VerificationError("recovery checkpoint did not strictly advance")
        advances[channel] = current_revision - previous_revision
    return advances


def validate_reassignment_fencing(observation: Any) -> dict[str, Any]:
    """Require a newer assignment fence and rejection of the stale owner's write."""
    if not isinstance(observation, dict):
        raise M6VerificationError("reassignment observation must be an object")
    previous = observation.get("previous_assignment")
    current = observation.get("current_assignment")
    if not isinstance(previous, dict) or not isinstance(current, dict):
        raise M6VerificationError("reassignment snapshots are incomplete")
    old_owner = _nonempty_text(previous.get("owner"), "previous assignment owner")
    new_owner = _nonempty_text(current.get("owner"), "current assignment owner")
    old_fence = _positive_revision(previous.get("fence"), "previous assignment fence")
    new_fence = _positive_revision(current.get("fence"), "current assignment fence")
    old_revision = _positive_revision(previous.get("mod_revision"), "previous assignment revision")
    new_revision = _positive_revision(current.get("mod_revision"), "current assignment revision")
    if old_owner == new_owner or new_fence <= old_fence or new_revision <= old_revision:
        raise M6VerificationError("pchannel reassignment did not move to a newer owner fence")
    if observation.get("stale_write_succeeded") is not False:
        raise M6VerificationError("stale StreamingCoord assignment was not fenced")
    if observation.get("stored_assignment") != current:
        raise M6VerificationError("stale assignment overwrote the new owner")
    return {"owner_changed": True, "fence_advanced": new_fence - old_fence}


def validate_cross_fault_recovery(observation: Any) -> dict[str, Any]:
    """Apply the same metadata and replay invariants after an etcd-hbase fault."""
    if not isinstance(observation, dict):
        raise M6VerificationError("cross-fault observation must be an object")
    fault = observation.get("fault")
    if fault not in {"owner-pod-delete", "write-timeout-unknown-result"}:
        raise M6VerificationError("cross-fault scenario must identify a supported fault")
    if observation.get("business_writes_resumed") is not True:
        raise M6VerificationError("business writes did not resume after etcd-hbase recovery")
    order = validate_metadata_order(observation.get("metadata_events"))
    advances = validate_replay_recovery(observation.get("replay"))
    return {"fault": fault, "checkpoint_count": len(order), "recovered_channels": len(advances)}


def _pchannels(events: Any) -> set[str]:
    if not isinstance(events, list):
        return set()
    channels: set[str] = set()
    for event in events:
        key = event.get("key") if isinstance(event, dict) else None
        if isinstance(key, str):
            parts = key.split("/")
            if len(parts) > 4 and parts[1:3] == ["streamingnode-meta", "wal"]:
                channels.add(parts[3])
    return channels


def _vchannels(events: Any) -> set[tuple[str, str]]:
    if not isinstance(events, list):
        return set()
    channels: set[tuple[str, str]] = set()
    for event in events:
        key = event.get("key") if isinstance(event, dict) else None
        if not isinstance(key, str):
            continue
        parts = key.split("/")
        if len(parts) > 5 and parts[1:3] == ["streamingnode-meta", "wal"] and parts[4] == "vchannel":
            channels.add((parts[3], parts[5]))
    return channels


def validate_live_recovery_observations(
    observation: Any, manifest: dict[str, Any], manifest_bytes: bytes, case: dict[str, Any],
) -> dict[str, dict[str, Any]]:
    """Validate raw, run-bound evidence emitted by an actual Milvus L3 scenario driver."""
    if not isinstance(observation, dict) or observation.get("schema") != case["live_observation_schema"]:
        raise M6VerificationError("J64 live observation schema is invalid")
    _nonempty_text(observation.get("run_id"), "J64 live observation run id")
    if observation.get("execution_mode") != "live-l3" or observation.get("driver_mode") != "real-l3":
        raise M6VerificationError("J64 recovery evidence must come from a real L3 driver")
    if observation.get("mocked") is not False:
        raise M6VerificationError("mocked recovery observations cannot establish L3 evidence")
    if observation.get("source_commit") != manifest["source_commit"]:
        raise M6VerificationError("J64 observation and manifest source commits differ")
    if observation.get("manifest_sha256") != sha256_bytes(manifest_bytes):
        raise M6VerificationError("J64 observation belongs to a different environment manifest")
    if manifest["scope"] != "public-temporary-l3" or manifest["worktree_clean"] is not True:
        raise M6VerificationError("J64 recovery evidence requires a clean public-temporary-L3 manifest")

    scenarios = observation.get("scenarios")
    if not isinstance(scenarios, dict):
        raise M6VerificationError("J64 live scenario observations are missing")
    required = case["streaming_scenario_ids"]
    if not set(required).issubset(scenarios):
        raise M6VerificationError("J64 live recovery scenario coverage is incomplete")
    results: dict[str, dict[str, Any]] = {}
    for scenario_id in required:
        scenario = scenarios[scenario_id]
        if not isinstance(scenario, dict):
            raise M6VerificationError("J64 live scenario observation is invalid")
        required_fields = case["live_observation_contract"].get(scenario_id)
        if not isinstance(required_fields, list) or not set(required_fields).issubset(scenario):
            raise M6VerificationError("J64 live scenario is missing required raw observations")
        if scenario_id.endswith("metadata-before-checkpoint"):
            events = scenario.get("metadata_events")
            if len(_pchannels(events)) < 2 or len(_vchannels(events)) < 2:
                raise M6VerificationError("metadata ordering observation must include multiple pchannels and vchannels")
            results[scenario_id] = {"checkpoints": len(validate_metadata_order(events))}
            continue
        if scenario_id.endswith("streamingnode-kafka-replay"):
            if (scenario.get("component") != "StreamingNode" or scenario.get("signal") != "SIGKILL"
                    or scenario.get("kafka_replay_completed") is not True
                    or scenario.get("flush_load_query_completed") is not True):
                raise M6VerificationError("StreamingNode SIGKILL and Kafka replay were not observed")
            replay = validate_replay_recovery(scenario.get("replay"))
            events = scenario.get("metadata_events")
            if len(_pchannels(events)) < 2 or len(_vchannels(events)) < 2:
                raise M6VerificationError("StreamingNode recovery observation must cover multiple pchannels and vchannels")
            results[scenario_id] = {"recovered_channels": len(replay)}
            continue
        if scenario_id.endswith("streamingcoord-reallocation-fencing"):
            if scenario.get("streamingcoord_restarted") is not True or scenario.get("pchannel_reallocated") is not True:
                raise M6VerificationError("StreamingCoord restart and pchannel reallocation were not observed")
            results[scenario_id] = validate_reassignment_fencing(scenario.get("reassignment"))
            continue
        if scenario_id.endswith("etcd-hbase-cross-fault-recovery"):
            results[scenario_id] = validate_cross_fault_recovery(scenario)
            events = scenario.get("metadata_events")
            if len(_pchannels(events)) < 2 or len(_vchannels(events)) < 2:
                raise M6VerificationError("cross-fault recovery observation must cover multiple pchannels and vchannels")
            continue
        raise M6VerificationError("J64 live scenario identifier is unsupported")
    return results


def _kafka_coordinate(group_id: str, artifact_id: str) -> bool:
    return bool(_KAFKA_ARTIFACT.search(group_id) or _KAFKA_ARTIFACT.search(artifact_id))


def check_pom_dependencies(paths: tuple[Path, ...] = POM_PATHS) -> None:
    """Reject a direct Kafka dependency from the root or any production module POM."""
    for path in paths:
        try:
            root = ElementTree.fromstring(read_bytes_safely(path))
        except (ElementTree.ParseError, M6VerificationError) as error:
            raise M6VerificationError("a production Maven POM could not be checked") from error
        for dependency in root.iter():
            if dependency.tag.rsplit("}", 1)[-1] != "dependency":
                continue
            group_id = _child_text(dependency, "groupId")
            artifact_id = _child_text(dependency, "artifactId")
            if _kafka_coordinate(group_id, artifact_id):
                raise M6VerificationError("a production Maven POM declares a Kafka dependency")


def _child_text(element: ElementTree.Element, name: str) -> str:
    for child in element:
        if child.tag.rsplit("}", 1)[-1] == name:
            return (child.text or "").strip()
    return ""


def check_runtime_manifest(manifest: Any) -> None:
    """Reject Kafka libraries from the resolved runtime package inventory."""
    if not isinstance(manifest, dict):
        raise M6VerificationError("runtime dependency manifest must be an object")
    modules = manifest.get("project_modules")
    classpath = manifest.get("classpath_order")
    if not isinstance(modules, list) or set(modules) != set(PRODUCTION_MODULES):
        raise M6VerificationError("runtime manifest does not list all production modules")
    if not isinstance(classpath, list) or not classpath:
        raise M6VerificationError("runtime manifest has no resolved classpath inventory")
    for entry in classpath:
        if not isinstance(entry, dict) or not isinstance(entry.get("file"), str):
            raise M6VerificationError("runtime manifest classpath entry is invalid")
        artifact = entry["file"]
        if _KAFKA_ARTIFACT.search(Path(artifact).stem):
            raise M6VerificationError("runtime manifest contains a Kafka client library")
        for key in ("groupId", "artifactId", "coordinates"):
            identity = entry.get(key)
            if isinstance(identity, str) and _KAFKA_ARTIFACT.search(identity):
                raise M6VerificationError("runtime manifest contains a Kafka dependency coordinate")


def _port_number(port: Any) -> int | None:
    if type(port) is int:
        return port
    if isinstance(port, str) and port.isdecimal():
        return int(port)
    if isinstance(port, dict):
        if _KAFKA_ARTIFACT.search(str(port.get("name", ""))):
            raise M6VerificationError("NetworkPolicy exposes a named Kafka port")
        value = port.get("port")
        if type(value) is int:
            return value
        if isinstance(value, str) and value.isdecimal():
            return int(value)
    raise M6VerificationError("NetworkPolicy contains a port that cannot be audited")


def _port_range(port: Any) -> tuple[int, int]:
    start = _port_number(port)
    if type(start) is not int or not 1 <= start <= 65535:
        raise M6VerificationError("NetworkPolicy port is outside the valid range")
    end = port.get("endPort", start) if isinstance(port, dict) else start
    if type(end) is not int or not start <= end <= 65535:
        raise M6VerificationError("NetworkPolicy port range is invalid")
    return start, end


def check_network_policy(policy: Any) -> None:
    """Reject Kafka ports and unbounded egress from the service's NetworkPolicy."""
    if not isinstance(policy, dict) or policy.get("kind") != "NetworkPolicy":
        raise M6VerificationError("J64 network policy is invalid")
    spec = policy.get("spec")
    policy_types = spec.get("policyTypes") if isinstance(spec, dict) else None
    if not isinstance(policy_types, list) or "Egress" not in policy_types:
        raise M6VerificationError("J64 NetworkPolicy must govern egress")
    metadata = policy.get("metadata")
    selector = spec.get("podSelector")
    labels = selector.get("matchLabels") if isinstance(selector, dict) else None
    if (not isinstance(metadata, dict) or metadata.get("name") != "etcd-hbase-no-kafka-egress"
            or not isinstance(labels, dict)
            or labels.get("app.kubernetes.io/name") != "etcd-hbase-runtime"):
        raise M6VerificationError("NetworkPolicy does not select the etcd-hbase runtime")
    rules = spec.get("egress")
    if not isinstance(rules, list):
        raise M6VerificationError("J64 NetworkPolicy egress rules are invalid")
    for rule in rules:
        if not isinstance(rule, dict) or not isinstance(rule.get("ports"), list) or not rule["ports"]:
            raise M6VerificationError("NetworkPolicy contains an unbounded egress rule")
        for port in rule["ports"]:
            start, end = _port_range(port)
            if any(start <= kafka_port <= end for kafka_port in KAFKA_PORTS):
                raise M6VerificationError("NetworkPolicy allows a Kafka broker port")


def _configuration_contains_kafka(value: Any) -> bool:
    if isinstance(value, dict):
        return any(
            _configuration_contains_kafka(key) or _configuration_contains_kafka(item)
            for key, item in value.items()
        )
    if isinstance(value, list):
        return any(_configuration_contains_kafka(item) for item in value)
    return isinstance(value, str) and _KAFKA_ARTIFACT.search(value) is not None


def validate_runtime_snapshot(
    environment: Any, config_documents: Any, connections: Any, kafka_endpoints: Any = (),
) -> dict[str, int]:
    """Check a live process snapshot without retaining environment values or remote addresses."""
    if not isinstance(environment, dict) or not isinstance(config_documents, list):
        raise M6VerificationError("runtime process snapshot is incomplete")
    if not isinstance(connections, list) or not isinstance(kafka_endpoints, (list, tuple)):
        raise M6VerificationError("runtime network snapshot is invalid")
    if any(not isinstance(key, str) or not isinstance(value, str) for key, value in environment.items()):
        raise M6VerificationError("runtime environment snapshot contains invalid entries")
    configured_endpoints: set[str] = set()
    endpoint_hosts: set[str] = set()
    for endpoint in kafka_endpoints:
        host, port = _endpoint_host_port(endpoint)
        try:
            canonical_host = ipaddress.ip_address(host).compressed
        except ValueError:
            canonical_host = host.casefold()
        formatted_host = f"[{canonical_host}]" if ":" in canonical_host else canonical_host
        configured_endpoints.add(endpoint.casefold())
        configured_endpoints.add(f"{formatted_host}:{port}".casefold())
        endpoint_hosts.update((host.casefold(), canonical_host.casefold()))
    environment_text = " ".join((*environment.keys(), *environment.values()))
    config_text = json.dumps(config_documents, ensure_ascii=False, sort_keys=True)
    if any(_KAFKA_ARTIFACT.search(item) for item in (*environment.keys(), *environment.values())) or any(
        _configuration_contains_kafka(document) for document in config_documents
    ):
        raise M6VerificationError("etcd-hbase process environment or configuration contains a Kafka address")
    if any(endpoint in environment_text.casefold() or endpoint in config_text.casefold()
           for endpoint in configured_endpoints | endpoint_hosts):
        raise M6VerificationError("etcd-hbase process environment or configuration contains a Kafka endpoint")
    for connection in connections:
        remote = _nonempty_text(connection, "established remote connection")
        if remote.casefold() in configured_endpoints or _KAFKA_ARTIFACT.search(remote):
            raise M6VerificationError("etcd-hbase has an established Kafka connection")
        address = remote.rsplit(":", 1)[-1].strip("]")
        if address.isdecimal() and int(address) in KAFKA_PORTS:
            raise M6VerificationError("etcd-hbase has an established Kafka broker connection")
    return {"environment_entries": len(environment), "config_documents": len(config_documents),
            "established_connections": len(connections)}


def validate_offline_inputs(policy: Any, runtime_manifest: Any) -> None:
    check_pom_dependencies()
    check_runtime_manifest(runtime_manifest)
    check_network_policy(policy)


def _command_result(runner: CommandRunner, command: list[str], deadline: float) -> bytes:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise M6VerificationError("J64 live inspection exceeded its deadline")
    result = runner.run(command, timeout=min(remaining, 60.0))
    if result.returncode != 0 or result.truncated:
        raise M6VerificationError("J64 live inspection command failed or exceeded its output limit")
    return result.stdout


def _command_json(runner: CommandRunner, command: list[str], deadline: float) -> Any:
    try:
        return json.loads(_command_result(runner, command, deadline).decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError) as error:
        raise M6VerificationError("J64 live inspection returned invalid JSON") from error


def _validate_live_arguments(arguments: argparse.Namespace) -> None:
    if not arguments.context or arguments.context.startswith("-") or any(
        char.isspace() or ord(char) < 32 for char in arguments.context
    ):
        raise M6VerificationError("an explicit Kubernetes context is required")
    if _NAMESPACE.fullmatch(arguments.etcd_hbase_namespace or "") is None:
        raise M6VerificationError("etcd-hbase namespace is invalid")
    if _NAMESPACE.fullmatch(arguments.etcd_hbase_deployment or "") is None:
        raise M6VerificationError("etcd-hbase Deployment name is invalid")
    if _EXECUTABLE.fullmatch(arguments.kubectl_bin) is None or arguments.kubectl_bin.startswith("-"):
        raise M6VerificationError("kubectl executable is invalid")
    if _EXECUTABLE.fullmatch(arguments.container or "") is None:
        raise M6VerificationError("runtime container name is invalid")
    if _REMOTE_DIRECTORY.fullmatch(arguments.config_directory or "") is None or ".." in Path(arguments.config_directory).parts:
        raise M6VerificationError("remote JSON configuration directory is invalid")
    if not arguments.kafka_endpoint:
        raise M6VerificationError("at least one Kafka broker endpoint is required for connection inspection")
    for endpoint in arguments.kafka_endpoint:
        _endpoint_host_port(endpoint)


def _endpoint_host_port(endpoint: str) -> tuple[str, int]:
    if not isinstance(endpoint, str):
        raise M6VerificationError("Kafka broker endpoint is invalid")
    ipv6_match = re.fullmatch(r"\[([0-9A-Fa-f:]+)]:(\d{1,5})", endpoint)
    endpoint_match = re.fullmatch(r"([A-Za-z0-9.-]+):(\d{1,5})", endpoint)
    match = ipv6_match or endpoint_match
    if match is None:
        raise M6VerificationError("Kafka broker endpoint must be host:port")
    host, raw_port = match.groups()
    port = int(raw_port)
    if not 1 <= port <= 65535 or host.startswith(".") or host.endswith(".") or ".." in host:
        raise M6VerificationError("Kafka broker endpoint is invalid")
    try:
        ipaddress.ip_address(host)
    except ValueError:
        labels = host.split(".")
        if any(not label or len(label) > 63 or label.startswith("-") or label.endswith("-")
               or re.fullmatch(r"[A-Za-z0-9-]+", label) is None for label in labels):
            raise M6VerificationError("Kafka broker hostname is invalid")
    return host, port


def _kubectl_base(arguments: argparse.Namespace) -> list[str]:
    return [arguments.kubectl_bin, "--context", arguments.context,
            "--namespace", arguments.etcd_hbase_namespace]


def _target_pods(runner: CommandRunner, arguments: argparse.Namespace, deadline: float) -> list[str]:
    deployment = _command_json(runner, [*_kubectl_base(arguments), "get", "deployment",
                                        arguments.etcd_hbase_deployment, "--output=json"], deadline)
    metadata = deployment.get("metadata") if isinstance(deployment, dict) else None
    spec = deployment.get("spec") if isinstance(deployment, dict) else None
    status = deployment.get("status") if isinstance(deployment, dict) else None
    selector = spec.get("selector") if isinstance(spec, dict) else None
    labels = selector.get("matchLabels") if isinstance(selector, dict) else None
    expressions = selector.get("matchExpressions") if isinstance(selector, dict) else None
    replicas = spec.get("replicas") if isinstance(spec, dict) else None
    ready = status.get("readyReplicas", 0) if isinstance(status, dict) else 0
    if (not isinstance(metadata, dict) or metadata.get("name") != arguments.etcd_hbase_deployment
            or not isinstance(labels, dict) or labels.get("app.kubernetes.io/name") != "etcd-hbase-runtime"
            or expressions not in (None, [])
            or type(replicas) is not int or replicas < 1 or type(ready) is not int or ready < replicas):
        raise M6VerificationError("target etcd-hbase Deployment is absent, unready, or not the runtime service")
    if any(not isinstance(key, str) or not isinstance(value, str) for key, value in labels.items()):
        raise M6VerificationError("target Deployment selector is invalid")
    selector_text = ",".join(f"{key}={value}" for key, value in sorted(labels.items()))
    pods = _command_json(runner, [*_kubectl_base(arguments), "get", "pods", "-l", selector_text,
                                  "--output=json"], deadline)
    items = pods.get("items") if isinstance(pods, dict) else None
    if not isinstance(items, list):
        raise M6VerificationError("target etcd-hbase Pod listing is invalid")
    pod_names: list[str] = []
    for pod in items:
        pod_metadata = pod.get("metadata") if isinstance(pod, dict) else None
        pod_status = pod.get("status") if isinstance(pod, dict) else None
        pod_spec = pod.get("spec") if isinstance(pod, dict) else None
        containers = pod_spec.get("containers") if isinstance(pod_spec, dict) else None
        statuses = pod_status.get("containerStatuses") if isinstance(pod_status, dict) else None
        names = {container.get("name") for container in containers if isinstance(container, dict)} if isinstance(containers, list) else set()
        ready_names = {item.get("name") for item in statuses if isinstance(item, dict) and item.get("ready") is True} if isinstance(statuses, list) else set()
        name = pod_metadata.get("name") if isinstance(pod_metadata, dict) else None
        if (not isinstance(pod_status, dict) or pod_status.get("phase") != "Running" or not isinstance(name, str)
                or arguments.container not in names or arguments.container not in ready_names):
            continue
        pod_names.append(name)
    if len(pod_names) != replicas:
        raise M6VerificationError("not every ready etcd-hbase replica could be inspected")
    return pod_names


def _pod_command(arguments: argparse.Namespace, pod_name: str, command: list[str]) -> list[str]:
    return [*_kubectl_base(arguments), "exec", pod_name, "--container", arguments.container,
            "--", *command]


def _pod_environment(runner: CommandRunner, arguments: argparse.Namespace,
                     pod_name: str, deadline: float) -> dict[str, str]:
    output = _command_result(runner, _pod_command(arguments, pod_name, [
        "sh", "-c", "tr '\\000' '\\n' </proc/1/environ",
    ]), deadline)
    environment: dict[str, str] = {}
    try:
        for entry in output.decode("utf-8").splitlines():
            name, separator, value = entry.partition("=")
            if separator and name:
                environment[name] = value
        return environment
    except UnicodeDecodeError as error:
        raise M6VerificationError("runtime process environment is not UTF-8") from error


def _pod_config_paths(runner: CommandRunner, arguments: argparse.Namespace,
                      pod_name: str, deadline: float) -> list[str]:
    script = "test -d \"$1\" || exit 2; find \"$1\" -type f -name '*.json' -print0"
    output = _command_result(runner, _pod_command(arguments, pod_name, [
        "sh", "-c", script, "j64", arguments.config_directory,
    ]), deadline)
    paths = [path.decode("utf-8") for path in output.split(b"\0") if path]
    if not paths:
        raise M6VerificationError("no JSON configuration files were found in the runtime directory")
    if any(not path.startswith(arguments.config_directory.rstrip("/") + "/") for path in paths):
        raise M6VerificationError("runtime configuration listing escaped its configured directory")
    return paths


def _pod_config_documents(runner: CommandRunner, arguments: argparse.Namespace,
                          pod_name: str, kafka_endpoints: list[str], deadline: float) -> list[dict[str, Any]]:
    documents: list[dict[str, Any]] = []
    search_patterns = ["kafka"]
    for endpoint in [*arguments.kafka_endpoint, *kafka_endpoints]:
        host, _ = _endpoint_host_port(endpoint)
        search_patterns.extend((endpoint, host))
    for path in _pod_config_paths(runner, arguments, pod_name, deadline):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise M6VerificationError("J64 live inspection exceeded its deadline")
        grep_arguments = ["grep", "-FIiq"]
        for pattern in dict.fromkeys(search_patterns):
            grep_arguments.extend(("-e", pattern))
        result = runner.run(_pod_command(arguments, pod_name, [*grep_arguments, "--", path]),
                            timeout=min(60.0, remaining))
        if result.truncated or result.returncode not in {0, 1}:
            raise M6VerificationError("runtime JSON configuration could not be inspected")
        if result.returncode == 0:
            raise M6VerificationError("runtime JSON configuration contains a Kafka endpoint")
        documents.append({"json_file_inspected": True})
    return documents


def _resolve_kafka_endpoints(runner: CommandRunner, arguments: argparse.Namespace,
                             pod_name: str, deadline: float) -> list[str]:
    addresses: set[str] = set()
    for endpoint in arguments.kafka_endpoint:
        host, port = _endpoint_host_port(endpoint)
        try:
            address = ipaddress.ip_address(host)
            resolved = {address.compressed}
        except ValueError:
            output = _command_result(runner, _pod_command(arguments, pod_name, ["getent", "ahosts", host]), deadline)
            resolved = {line.split()[0] for line in output.decode("utf-8").splitlines() if line.split()}
        if not resolved:
            raise M6VerificationError("Kafka broker hostname did not resolve inside the runtime Pod")
        for address_text in resolved:
            try:
                address = ipaddress.ip_address(address_text)
            except ValueError as error:
                raise M6VerificationError("runtime DNS returned an invalid broker address") from error
            host_text = f"[{address.compressed}]" if address.version == 6 else address.compressed
            addresses.add(f"{host_text}:{port}")
    return sorted(addresses)


def _pod_connections(runner: CommandRunner, arguments: argparse.Namespace,
                     pod_name: str, deadline: float) -> list[str]:
    output = _command_result(runner, _pod_command(arguments, pod_name,
                                                  ["ss", "-Htn", "state", "established"]), deadline)
    try:
        return [line.split()[-1] for line in output.decode("utf-8").splitlines() if line.split()]
    except UnicodeDecodeError as error:
        raise M6VerificationError("runtime connection table is not UTF-8") from error


def inspect_runtime_replicas(
    runner: CommandRunner, arguments: argparse.Namespace, *, deadline: float,
) -> dict[str, int]:
    """Read each running service Pod and retain only aggregate zero-Kafka results."""
    _validate_live_arguments(arguments)
    cluster = ClusterHandle(arguments.etcd_hbase_namespace, arguments.context, runner,
                            command_timeout=min(60.0, arguments.timeout_seconds),
                            kubectl=arguments.kubectl_bin)
    replica_summaries: list[dict[str, int]] = []
    try:
        cluster.verify_temporary_namespace()
        for pod_name in _target_pods(runner, arguments, deadline):
            environment = _pod_environment(runner, arguments, pod_name, deadline)
            kafka_endpoints = _resolve_kafka_endpoints(runner, arguments, pod_name, deadline)
            config_documents = _pod_config_documents(
                runner, arguments, pod_name, [*arguments.kafka_endpoint, *kafka_endpoints], deadline,
            )
            try:
                replica_summaries.append(validate_runtime_snapshot(
                    environment, config_documents, _pod_connections(runner, arguments, pod_name, deadline),
                    [*arguments.kafka_endpoint, *kafka_endpoints],
                ))
            finally:
                environment.clear()
    finally:
        cluster.close()
    return {
        "replicas_inspected": len(replica_summaries),
        "environment_entries": sum(item["environment_entries"] for item in replica_summaries),
        "config_documents": sum(item["config_documents"] for item in replica_summaries),
        "established_connections": sum(item["established_connections"] for item in replica_summaries),
    }


def _source_identity(runner: CommandRunner, deadline: float) -> str:
    commit = _command_result(runner, ["git", "-C", str(ROOT), "rev-parse", "HEAD"], deadline).decode("utf-8").strip()
    dirty = _command_result(runner, ["git", "-C", str(ROOT), "status", "--porcelain"], deadline).decode("utf-8").strip()
    if re.fullmatch(r"[0-9a-f]{40}", commit) is None or dirty:
        raise M6VerificationError("live evidence requires a clean committed source tree")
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


def _live_runtime_evidence(manifest: dict[str, Any], manifest_bytes: bytes, case: dict[str, Any],
                           source_commit: str, runtime_metrics: dict[str, int],
                           recovery_results: dict[str, dict[str, Any]] | None,
                           duration_ms: int) -> dict[str, Any]:
    runtime_scenario = "J64.6-zero-kafka-runtime-process"
    scenarios = []
    for scenario_id in case["scenario_ids"]:
        live_runtime_passed = scenario_id == runtime_scenario
        covered = scenario_id == "J64.5-zero-kafka-dependencies-static" or live_runtime_passed
        notes = "offline POM, runtime-manifest, and NetworkPolicy checks only"
        if live_runtime_passed:
            notes = (
                "live process inspection passed across " + str(runtime_metrics["replicas_inspected"])
                + " replicas; recovery scenarios were not executed"
            )
        if recovery_results is not None and scenario_id in recovery_results:
            notes = "imported recovery observations validated; this runner did not execute the Milvus scenario"
        scenarios.append({
            "id": scenario_id,
            "usage_ids": ["U12"] if scenario_id in case["streaming_scenario_ids"] else [],
            "case_id": scenario_id,
            "status": "passed" if covered else "not-covered",
            "duration_ms": duration_ms,
            "metrics": {},
            "error_chains": [],
            "notes": notes if covered or (recovery_results is not None and scenario_id in recovery_results)
            else "J64 recovery requires a separate Milvus L3 run",
        })
    not_covered = [item for item in case["not_covered"]
                   if item != case["runtime_inspection_not_covered"]
                  ]
    return validate_evidence({
        "schema": "m6-evidence/v1", "task": "J64", "execution_mode": "live-l3",
        "manifest_sha256": sha256_bytes(manifest_bytes), "source_commit": source_commit,
        "status": "partial",
        "scenarios": scenarios, "r10_range_audit": empty_range_audit(),
        "not_covered": not_covered,
        "cleanup": {"containers_removed": True, "temp_secrets_removed": True, "table_group_isolated": False},
    }, manifest=manifest, manifest_sha256=sha256_bytes(manifest_bytes),
        required_scenarios=case["scenario_ids"])


def _run_live_mode(arguments: argparse.Namespace, manifest: dict[str, Any], manifest_bytes: bytes,
                   case: dict[str, Any]) -> dict[str, Any]:
    if manifest["scope"] != "public-temporary-l3" or manifest["worktree_clean"] is not True:
        raise M6VerificationError("J64 runtime inspection requires a clean public-temporary-L3 manifest")
    _validate_live_arguments(arguments)
    runner = SubprocessCommandRunner()
    started_at = time.monotonic()
    deadline = started_at + arguments.timeout_seconds
    source_commit = _source_identity(runner, deadline)
    if source_commit != manifest["source_commit"]:
        raise M6VerificationError("live manifest source commit does not match the inspected checkout")
    evidence_directory = _prepare_evidence_directory(arguments.evidence_dir)
    evidence_written = False
    try:
        runtime_metrics = inspect_runtime_replicas(runner, arguments, deadline=deadline)
        recovery_results = None
        if arguments.recovery_observations:
            raw_observations = read_json_safely(arguments.recovery_observations)
            recovery_results = validate_live_recovery_observations(
                raw_observations, manifest, manifest_bytes, case,
            )
            write_json_atomic(evidence_directory / "j64-live-observations.json", raw_observations)
        evidence = _live_runtime_evidence(
            manifest, manifest_bytes, case, source_commit, runtime_metrics, recovery_results,
            int((time.monotonic() - started_at) * 1000),
        )
        write_json_atomic(evidence_directory / "evidence-J64.json", evidence)
        evidence_written = True
        return evidence
    finally:
        if not evidence_written and not any(evidence_directory.iterdir()):
            evidence_directory.rmdir()


def _validate_case(case: Any) -> dict[str, Any]:
    if not isinstance(case, dict) or case.get("schema") != "m6-testkit-case/v1" or case.get("task") != "J64":
        raise M6VerificationError("J64 case manifest is invalid")
    scenario_ids = case.get("scenario_ids")
    live_ids = case.get("live_scenario_ids")
    streaming_ids = case.get("streaming_scenario_ids")
    if (not isinstance(scenario_ids, list) or not scenario_ids
            or any(not isinstance(item, str) or not item for item in scenario_ids)
            or len(scenario_ids) != len(set(scenario_ids))):
        raise M6VerificationError("J64 scenario identifiers are invalid")
    if (not isinstance(live_ids, list) or any(not isinstance(item, str) for item in live_ids)
            or not set(live_ids).issubset(scenario_ids)):
        raise M6VerificationError("J64 live scenario registration is invalid")
    if (not isinstance(streaming_ids, list) or any(not isinstance(item, str) for item in streaming_ids)
            or not set(streaming_ids).issubset(scenario_ids)):
        raise M6VerificationError("J64 streaming scenario registration is invalid")
    if (not isinstance(case.get("not_covered"), list)
            or not isinstance(case.get("offline_negative_cases"), list)
            or any(not isinstance(item, str) for item in case["offline_negative_cases"])):
        raise M6VerificationError("J64 coverage declarations are invalid")
    if case.get("runtime_inspection_not_covered") not in case["not_covered"]:
        raise M6VerificationError("J64 runtime inspection coverage marker is missing")
    if case.get("recovery_not_covered") not in case["not_covered"]:
        raise M6VerificationError("J64 recovery coverage marker is missing")
    if case.get("live_observation_schema") != "m6-j64-live-observation/v1":
        raise M6VerificationError("J64 live observation schema registration is invalid")
    observation_contract = case.get("live_observation_contract")
    if not isinstance(observation_contract, dict) or set(observation_contract) != set(streaming_ids):
        raise M6VerificationError("J64 live observation contract is incomplete")
    if any(not isinstance(fields, list) or any(not isinstance(field, str) for field in fields)
           for fields in observation_contract.values()):
        raise M6VerificationError("J64 live observation fields are invalid")
    required_negative_cases = {
        "checkpoint-before-submetadata", "missing-acknowledged-primary-key", "kafka-clients-runtime-manifest",
    }
    if not required_negative_cases.issubset(case["offline_negative_cases"]):
        raise M6VerificationError("J64 offline negative-case registration is incomplete")
    return case


def _load_manifest(path: str | Path) -> tuple[dict[str, Any], bytes]:
    content = read_bytes_safely(path)
    manifest = parse_json_safely(content)
    return validate_environment_manifest(manifest), content


def _offline_evidence(manifest: dict[str, Any], manifest_bytes: bytes, case: dict[str, Any]) -> dict[str, Any]:
    evidence = {
        "schema": "m6-evidence/v1",
        "task": "J64",
        "execution_mode": "offline-unit",
        "manifest_sha256": sha256_bytes(manifest_bytes),
        "source_commit": manifest["source_commit"],
        "status": "partial",
        "scenarios": [
            {
                "id": scenario_id,
                "usage_ids": ["U12"] if scenario_id in case["streaming_scenario_ids"] else [],
                "case_id": scenario_id,
                "status": "not-covered" if scenario_id in case["live_scenario_ids"] else "passed",
                "duration_ms": 0,
                "metrics": {},
                "error_chains": [],
                "notes": (
                    "offline contract check only; no live Milvus, Kafka, or etcd-hbase observation was collected"
                    if scenario_id in case["live_scenario_ids"]
                    else "offline POM, runtime-manifest, and NetworkPolicy checks only"
                ),
            }
            for scenario_id in case["scenario_ids"]
        ],
        "r10_range_audit": empty_range_audit(),
        "not_covered": case["not_covered"],
        "cleanup": {"containers_removed": True, "temp_secrets_removed": True, "table_group_isolated": False},
    }
    return validate_evidence(evidence, manifest=manifest, manifest_sha256=sha256_bytes(manifest_bytes),
        required_scenarios=case["scenario_ids"])


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true", help="inspect a labeled public temporary L3 runtime")
    parser.add_argument("--manifest")
    parser.add_argument("--case-file", default=str(DEFAULT_CASE))
    parser.add_argument("--network-policy", default=str(DEFAULT_POLICY))
    parser.add_argument("--runtime-manifest", default=str(DEFAULT_RUNTIME_MANIFEST))
    parser.add_argument("--evidence-file")
    parser.add_argument("--evidence-dir")
    parser.add_argument("--recovery-observations")
    parser.add_argument("--context")
    parser.add_argument("--etcd-hbase-namespace")
    parser.add_argument("--etcd-hbase-deployment")
    parser.add_argument("--container")
    parser.add_argument("--config-directory")
    parser.add_argument("--kafka-endpoint", action="append", default=[])
    parser.add_argument("--kubectl-bin", default="kubectl")
    parser.add_argument("--timeout-seconds", type=int, default=900)
    return parser


def main(argv: list[str] | None = None) -> int:
    arguments = _parser().parse_args(argv)
    if not 60 <= arguments.timeout_seconds <= 3600:
        print("j64_streaming_kafka: timeout-seconds must be within 60..3600", file=sys.stderr)
        return 2
    try:
        case = _validate_case(read_json_safely(arguments.case_file))
        policy = read_json_safely(arguments.network_policy)
        runtime_manifest = read_json_safely(arguments.runtime_manifest)
        validate_offline_inputs(policy, runtime_manifest)
        if arguments.apply:
            required = (arguments.manifest, arguments.evidence_dir, arguments.context,
                        arguments.etcd_hbase_namespace, arguments.etcd_hbase_deployment,
                        arguments.container, arguments.config_directory)
            if not all(required):
                print("j64_streaming_kafka: --apply requires manifest, evidence directory, context, namespace, deployment, container, and config directory", file=sys.stderr)
                return 2
            if arguments.evidence_file:
                print("j64_streaming_kafka: --apply writes evidence only under --evidence-dir", file=sys.stderr)
                return 2
            manifest, manifest_bytes = _load_manifest(arguments.manifest)
            evidence = _run_live_mode(arguments, manifest, manifest_bytes, case)
        else:
            if arguments.recovery_observations:
                print("j64_streaming_kafka: --recovery-observations requires --apply", file=sys.stderr)
                return 2
            manifest_path = arguments.manifest or DEFAULT_MANIFEST
            manifest, manifest_bytes = _load_manifest(manifest_path)
            evidence = _offline_evidence(manifest, manifest_bytes, case)
            if arguments.evidence_file:
                write_json_atomic(Path(arguments.evidence_file), evidence)
        print(json.dumps(evidence, ensure_ascii=False, sort_keys=True))
        return 0
    except (M6VerificationError, OSError, ValueError, KeyError, TypeError) as error:
        print(f"j64_streaming_kafka: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
