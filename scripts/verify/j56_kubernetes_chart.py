#!/usr/bin/env python3
"""Run offline J56 chart checks; this script never contacts a Kubernetes API."""

from __future__ import annotations

import collections
import copy
import json
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
CHART = ROOT / "deploy/kubernetes"
FIXTURE = ROOT / "scripts/verify/fixtures/j56-kubernetes-values.json"
KUBE_VERSION = "1.21.0"


def run(command: list[str]) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(command, text=True, capture_output=True, check=False)
    if result.returncode != 0:
        details = (result.stdout + result.stderr).strip()
        raise RuntimeError(f"command failed ({result.returncode}): {' '.join(command)}\n{details}")
    return result


def render(helm: str, values_path: Path) -> str:
    result = run([
        helm,
        "template",
        "etcd-hbase",
        str(CHART),
        "--values",
        str(values_path),
        "--kube-version",
        KUBE_VERSION,
    ])
    return result.stdout


def assert_rendered_contract(rendered: str) -> int:
    kinds = re.findall(r"(?m)^kind: ([A-Za-z]+)$", rendered)
    expected = collections.Counter({
        "Deployment": 1,
        "Service": 2,
        "PodDisruptionBudget": 1,
        "NetworkPolicy": 1,
    })
    actual = collections.Counter(kinds)
    if actual != expected:
        raise RuntimeError(f"unexpected rendered Kubernetes resource kinds: {actual}")

    required = [
        "apiVersion: policy/v1\nkind: PodDisruptionBudget",
        "  minAvailable: 2",
        "  publishNotReadyAddresses: true",
        "      maxSurge: 1\n      maxUnavailable: 0",
        "      terminationGracePeriodSeconds: 120",
        "      automountServiceAccountToken: false",
        "        runAsUser: 65532",
        "            readOnlyRootFilesystem: true",
        "            - name: runtime-tls",
        '              mountPath: "/etc/etcd-hbase/tls"\n              readOnly: true',
        '            secretName: "etcd-hbase-fixture-tls"',
        "    - name: grpc\n      port: 2379",
        "          port: 2380",
        "            - name: internal-mtls\n              containerPort: 2380",
        "            preStop:\n              exec:",
        '              cpu: "1"\n              ephemeral-storage: 256Mi\n              memory: 1Gi',
    ]
    missing = [snippet for snippet in required if snippet not in rendered]
    if missing:
        raise RuntimeError(f"rendered chart is missing required contract snippets: {missing}")
    if "persistentVolumeClaim:" in rendered:
        raise RuntimeError("runtime chart must not declare a persistent volume claim")
    for label in (
        "app.kubernetes.io/name: etcd-hbase-runtime",
        "app.kubernetes.io/instance: etcd-hbase",
    ):
        if rendered.count(label) != 11:
            raise RuntimeError(f"Deployment and Service selector label is inconsistent: {label}")
    service_port = "    - name: grpc\n      port: 2379\n      targetPort: grpc"
    if rendered.count(service_port) != 2:
        raise RuntimeError("auth and data Services must target the named gRPC listener")
    if rendered.count("successThreshold: 1") != 3:
        raise RuntimeError("startup, readiness, and liveness probes must render their configured threshold")
    if "kind: HorizontalPodAutoscaler" in rendered:
        raise RuntimeError("HPA requires measured scaling evidence and must not render here")

    return len(required) + len(expected) + 5


def document_for_kind(rendered: str, kind: str) -> str:
    for document in re.split(r"(?m)^---\s*$", rendered):
        if re.search(rf"(?m)^kind: {re.escape(kind)}$", document):
            return document
    raise RuntimeError(f"rendered chart has no {kind} document")


def set_value(values: dict, path: tuple[str, ...], value: object) -> None:
    target = values
    for key in path[:-1]:
        target = target[key]
    target[path[-1]] = value


def write_values(directory: Path, name: str, values: dict) -> Path:
    path = directory / f"{name}.json"
    path.write_text(json.dumps(values, indent=2) + "\n", encoding="utf-8")
    return path


def assert_negative_cases(helm: str, directory: Path, base_values: dict) -> int:
    cases = [
        ("shutdown-budget", [("termination", "gracePeriodSeconds", 90)],
         "termination.gracePeriodSeconds must exceed"),
        ("runtime-shutdown-budget", [("termination", "applicationCloseBudgetSeconds", 59)],
         "termination.applicationCloseBudgetSeconds must cover runtimeValidation.shutdownTimeoutMs"),
        ("runtime-shutdown-timeout-too-short", [
            ("runtimeValidation", "shutdownTimeoutMs", 999),
        ], "runtimeValidation.shutdownTimeoutMs"),
        ("runtime-shutdown-timeout-too-long", [
            ("runtimeValidation", "shutdownTimeoutMs", 600001),
        ], "runtimeValidation.shutdownTimeoutMs"),
        ("listener-mismatch", [("runtimeValidation", "listenerPort", 2378)],
         "listener.port must match runtimeValidation.listenerPort"),
        ("shared-listener-port", [
            ("networkPolicy", "internalTransferPort", 2379),
            ("runtimeValidation", "internalTransferPort", 2379),
        ], "listener.port and networkPolicy.internalTransferPort must be distinct"),
        ("tls-secret-key-mismatch", [("runtimeValidation", "tlsPrivateKeyKey", "other.key")],
         "TLS Secret name and keys must match a single secretVolumes entry"),
        ("owner-identity-mode-mismatch", [("runtimeValidation", "ownerIdentityMode", "dynamic")],
         "runtimeValidation.ownerIdentityMode must match ownerIdentity.enabled"),
        ("owner-identity-overlapping-mounts", [
            ("runtimeValidation", "ownerIdentityMode", "dynamic"),
            ("ownerIdentity", "enabled", True),
            ("ownerIdentity", "mountPath", "/var/run/owner-identity"),
            ("ownerIdentity", "csi", {"driver": "identity.example.net", "volumeAttributes": {"profile": "test"}}),
            ("ownerIdentity", "issuer", {"configMapName": "owner-issuer", "publicKeyKey": "issuer.pub",
                                             "mountPath": "/var/run/owner-identity/issuer"}),
        ], "ownerIdentity mount paths must be distinct absolute paths"),
        ("zero-rollout-budget", [
            ("rollout", "maxSurge", 0),
            ("rollout", "maxUnavailable", 0),
        ], "rollout.maxSurge and rollout.maxUnavailable cannot both be zero"),
        (
            "startup-probe-threshold",
            [("probes", "startup", "successThreshold", 2)],
            "probes.startup",
        ),
        ("ambiguous-pdb-budget", [("pdb", "maxUnavailable", 1)], "pdb"),
    ]

    for name, edits, expected_message in cases:
        values = copy.deepcopy(base_values)
        for edit in edits:
            *path, value = edit
            set_value(values, tuple(path), value)
        values_path = write_values(directory, name, values)
        result = subprocess.run([
            helm,
            "template",
            "etcd-hbase",
            str(CHART),
            "--values",
            str(values_path),
            "--kube-version",
            KUBE_VERSION,
        ], text=True, capture_output=True, check=False)
        details = result.stdout + result.stderr
        if result.returncode == 0:
            raise RuntimeError(f"invalid values were accepted for {name}")
        if expected_message not in details:
            raise RuntimeError(f"{name} failed for an unexpected reason:\n{details.strip()}")

    alternate_pdb = copy.deepcopy(base_values)
    alternate_pdb["pdb"].pop("minAvailable")
    alternate_pdb["pdb"]["maxUnavailable"] = 1
    alternate_render = render(helm, write_values(directory, "pdb-max-unavailable", alternate_pdb))
    pdb_document = document_for_kind(alternate_render, "PodDisruptionBudget")
    if "  maxUnavailable: 1" not in pdb_document or "  minAvailable:" in pdb_document:
        raise RuntimeError("PDB maxUnavailable branch did not render exactly one budget")

    return len(cases) + 1


def assert_dynamic_identity_contract(helm: str, directory: Path, base_values: dict) -> int:
    values = copy.deepcopy(base_values)
    values["runtimeValidation"]["ownerIdentityMode"] = "dynamic"
    values["ownerIdentity"] = {
        "enabled": True,
        "mountPath": "/var/run/owner-identity",
        "csi": {
            "driver": "identity.example.net",
            "volumeAttributes": {"profile": "etcd-hbase-owner"},
        },
        "issuer": {
            "configMapName": "owner-identity-issuer",
            "publicKeyKey": "issuer.pub",
            "mountPath": "/var/run/owner-issuer",
        },
    }
    rendered = render(helm, write_values(directory, "dynamic-owner-identity", values))
    deployment = document_for_kind(rendered, "Deployment")
    required = [
        "              fieldPath: metadata.uid",
        "              fieldPath: status.podIP",
        '              mountPath: "/var/run/owner-identity"\n              readOnly: true',
        '              mountPath: "/var/run/owner-issuer"\n              readOnly: true',
        '            driver: "identity.example.net"',
        '            name: "owner-identity-issuer"',
        '              - key: "issuer.pub"\n                path: "issuer.pub"',
    ]
    missing = [snippet for snippet in required if snippet not in deployment]
    if missing:
        raise RuntimeError(f"dynamic owner identity wiring is incomplete: {missing}")
    return len(required)


def main() -> int:
    helm = shutil.which("helm")
    if helm is None:
        print("helm 3 is required for the J56 chart check", file=sys.stderr)
        return 2

    version = run([helm, "version", "--short"]).stdout.strip()
    if not version.startswith("v3."):
        print(f"helm 3 is required; found {version}", file=sys.stderr)
        return 2

    base_values = json.loads(FIXTURE.read_text(encoding="utf-8"))
    run([
        helm,
        "lint",
        str(CHART),
        "--values",
        str(FIXTURE),
        "--strict",
        "--kube-version",
        KUBE_VERSION,
    ])
    rendered = render(helm, FIXTURE)
    assertion_count = assert_rendered_contract(rendered)
    with tempfile.TemporaryDirectory(prefix="j56-kubernetes-chart-") as temporary:
        temporary_path = Path(temporary)
        negative_count = assert_negative_cases(helm, temporary_path, base_values)
        dynamic_count = assert_dynamic_identity_contract(helm, temporary_path, base_values)
    print(
        f"Helm {version}: lint and Kubernetes {KUBE_VERSION} render passed "
        f"({assertion_count + dynamic_count} render checks, {negative_count} rejection/branch cases)"
    )
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except RuntimeError as error:
        print(error, file=sys.stderr)
        raise SystemExit(1)
