#!/usr/bin/env python3
"""Build a source-bound runtime image and run the committed Go probe in isolation."""

import argparse
import gzip
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import signal
import stat
import subprocess
import sys
import tarfile
import tempfile
import time
import uuid
import zlib
from contextlib import contextmanager

from build_process import termination_is_exception
from m5_j59_evidence import (
    EvidenceError,
    candidate_source_identity,
    validate_runtime_package,
    validate_runtime_package_summary,
)


ROOT = Path(__file__).resolve().parents[2]
SHA256 = re.compile(r"sha256:[0-9a-f]{64}\Z")
COMMIT = re.compile(r"[0-9a-f]{40}\Z")
TOKEN = re.compile(r"[0-9a-f]{32}\Z")
NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}\Z")
OWNER_LABEL = "etcd-hbase.m5.verify"
REVISION_LABEL = "org.opencontainers.image.revision"
TREE_LABEL = "etcd-hbase.m5.source-tree"
RUNTIME_LABEL = "etcd-hbase.m5.runtime-sha256"
PACKAGE_LABEL = "etcd-hbase.m5.package-sha256"
CLEANUP_SECONDS = 30
PROBE_TIMEOUT_SECONDS = 330
RESOURCE_ID = re.compile(r"(?:sha256:)?[0-9a-f]{12,64}\Z")
MAX_IMAGE_ARCHIVE_BYTES = 8 * 1024 * 1024 * 1024
MAX_IMAGE_JSON_BYTES = 16 * 1024 * 1024
MAX_OBSERVATION_BYTES = 16 * 1024 * 1024
OCI_LAYOUT_VERSION = "1.0.0"
OCI_INDEX_MEDIA_TYPE = "application/vnd.oci.image.index.v1+json"
OCI_MANIFEST_MEDIA_TYPE = "application/vnd.oci.image.manifest.v1+json"
OCI_CONFIG_MEDIA_TYPE = "application/vnd.oci.image.config.v1+json"
OCI_LAYER_MEDIA_TYPES = {
    "application/vnd.oci.image.layer.v1.tar": "identity",
    "application/vnd.oci.image.layer.v1.tar+gzip": "gzip",
    "application/vnd.oci.image.layer.nondistributable.v1.tar": "identity",
    "application/vnd.oci.image.layer.nondistributable.v1.tar+gzip": "gzip",
}
CLIENT_PROBE_CHECKS = [
    "authenticate", "kv_txn", "lease_keepalive", "watch_expiry",
    "watch_revoke", "lease_revoke", "compact_physical",
]
OBSERVATION_SCHEMA = "etcd-hbase-m5-runtime-image-observation/v1"
OBSERVATION_SCOPE = "j59-runtime-image-execution"


class NotReady(ValueError):
    """The real image probe is missing a required, explicit runtime input."""


def _unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate image JSON key")
        result[key] = value
    return result


def _sha256_stream(stream):
    digest = hashlib.sha256()
    for chunk in iter(lambda: stream.read(1024 * 1024), b""):
        digest.update(chunk)
    return digest.hexdigest()


def _safe_archive_name(value):
    if not isinstance(value, str) or not value or value.startswith("/") or "\\" in value:
        raise ValueError("image archive has an unsafe path")
    if value in {".", "./"}:
        return ""
    if value.startswith("./"):
        value = value[2:]
    candidate = value[:-1] if value.endswith("/") else value
    path = PurePosixPath(candidate)
    if (candidate in {"", "."} or path.is_absolute() or any(part in {".", ".."} for part in path.parts)
            or path.as_posix() != candidate):
        raise ValueError("image archive has an unsafe path")
    return path.as_posix()


def _archive_member_bytes(archive, member, description, limit=MAX_IMAGE_JSON_BYTES):
    if not member.isfile() or member.size < 0 or member.size > limit:
        raise ValueError("image archive metadata is invalid")
    stream = archive.extractfile(member)
    if stream is None:
        raise ValueError("image archive metadata is missing")
    with stream:
        value = stream.read(limit + 1)
    if len(value) != member.size or len(value) > limit:
        raise ValueError(f"image archive metadata is too large: {description}")
    return value


def _archive_json(archive, member, description):
    data = _archive_member_bytes(archive, member, description)
    try:
        value = json.loads(data, object_pairs_hook=_unique_pairs)
    except (UnicodeError, json.JSONDecodeError) as failure:
        raise ValueError(f"image archive {description} is invalid") from failure
    return data, value


def _archive_members(archive):
    members = {}
    root_seen = False
    for member in archive.getmembers():
        name = _safe_archive_name(member.name)
        if not name:
            if root_seen or not member.isdir():
                raise ValueError("image archive contains duplicate or special entries")
            root_seen = True
            continue
        if name in members or not (member.isfile() or member.isdir()):
            raise ValueError("image archive contains duplicate or special entries")
        members[name] = member
    return members


def _parse_image_config(config_bytes, image_id, binding, token):
    if "sha256:" + hashlib.sha256(config_bytes).hexdigest() != image_id:
        raise ValueError("image config digest differs from the inspected image ID")
    try:
        config = json.loads(config_bytes, object_pairs_hook=_unique_pairs)
    except (UnicodeError, json.JSONDecodeError) as failure:
        raise ValueError("image config is invalid") from failure
    if not isinstance(config, dict) or config.get("architecture") != "amd64" or config.get("os") != "linux":
        raise ValueError("image config platform differs from linux/amd64")
    config_object = config.get("config")
    labels = config_object.get("Labels") if isinstance(config_object, dict) else None
    if (not isinstance(labels, dict) or labels.get(REVISION_LABEL) != binding["source_commit"]
            or labels.get(TREE_LABEL) != binding["source_tree"]
            or labels.get(RUNTIME_LABEL) != binding["runtime_sha256"]
            or labels.get(PACKAGE_LABEL) != binding["package_sha256"]
            or labels.get(OWNER_LABEL) != token):
        raise ValueError("image labels do not match the candidate runtime package")
    rootfs = config.get("rootfs")
    diff_ids = rootfs.get("diff_ids") if isinstance(rootfs, dict) else None
    if (not isinstance(rootfs, dict) or rootfs.get("type") != "layers"
            or not isinstance(diff_ids, list) or not diff_ids
            or any(not isinstance(value, str) or not SHA256.fullmatch(value) for value in diff_ids)):
        raise ValueError("image layer inventory is invalid")
    return diff_ids


def _docker_save_layers(archive, members, layer_names, diff_ids):
    if (not isinstance(layer_names, list) or not layer_names
            or len(diff_ids) != len(layer_names)
            or any(not isinstance(name, str) for name in layer_names)):
        raise ValueError("Docker image layer inventory is invalid")
    layers = []
    for index, (layer_name, diff_id) in enumerate(zip(layer_names, diff_ids)):
        name = _safe_archive_name(layer_name)
        member = members.get(name)
        if member is None or not member.isfile() or member.size > MAX_IMAGE_ARCHIVE_BYTES:
            raise ValueError("Docker image layer is missing or unsafe")
        stream = archive.extractfile(member)
        if stream is None:
            raise ValueError("Docker image layer is unreadable")
        with stream:
            layer_digest = _sha256_stream(stream)
        if "sha256:" + layer_digest != diff_id:
            raise ValueError("Docker image layer digest differs from its config")
        layers.append({"index": index, "path": name, "diff_id": diff_id,
                       "archive_sha256": layer_digest})
    return layers


def _oci_blob_member(members, descriptor, description, limit):
    digest = descriptor.get("digest") if isinstance(descriptor, dict) else None
    size = descriptor.get("size") if isinstance(descriptor, dict) else None
    match = re.fullmatch(r"sha256:([0-9a-f]{64})", digest) if isinstance(digest, str) else None
    if match is None or type(size) is not int or size <= 0 or size > limit:
        raise ValueError(f"OCI {description} descriptor has an invalid digest or size")
    name = "blobs/sha256/" + match.group(1)
    member = members.get(name)
    if member is None or not member.isfile():
        raise ValueError(f"OCI {description} blob is missing or unsafe")
    if member.size != size:
        raise ValueError(f"OCI {description} blob size differs from its descriptor")
    return name, member, digest


def _oci_json_blob(archive, members, descriptor, description):
    name, member, digest = _oci_blob_member(members, descriptor, description, MAX_IMAGE_JSON_BYTES)
    data, value = _archive_json(archive, member, description)
    if "sha256:" + hashlib.sha256(data).hexdigest() != digest:
        raise ValueError(f"OCI {description} blob digest differs from its descriptor")
    return name, data, value


def _sha256_limited(stream, limit):
    digest = hashlib.sha256()
    size = 0
    for chunk in iter(lambda: stream.read(1024 * 1024), b""):
        size += len(chunk)
        if size > limit:
            raise ValueError("OCI image layer expands beyond the supported limit")
        digest.update(chunk)
    return digest.hexdigest()


def _oci_layer_digest(archive, member, expected_digest, media_type, diff_id):
    if media_type.endswith("+zstd"):
        raise ValueError("OCI zstd layer compression is unsupported")
    if media_type not in OCI_LAYER_MEDIA_TYPES:
        raise ValueError("OCI image layer media type is unsupported")
    compression = OCI_LAYER_MEDIA_TYPES[media_type]
    stream = archive.extractfile(member)
    if stream is None:
        raise ValueError("OCI image layer is unreadable")
    with stream:
        archive_digest = _sha256_stream(stream)
    if "sha256:" + archive_digest != expected_digest:
        raise ValueError("OCI image layer blob digest differs from its descriptor")

    if compression == "identity":
        diff_digest = archive_digest
    else:
        compressed_stream = archive.extractfile(member)
        if compressed_stream is None:
            raise ValueError("OCI image layer is unreadable")
        try:
            with compressed_stream:
                with gzip.GzipFile(fileobj=compressed_stream, mode="rb") as layer_stream:
                    diff_digest = _sha256_limited(layer_stream, MAX_IMAGE_ARCHIVE_BYTES)
        except (OSError, EOFError, zlib.error) as failure:
            raise ValueError("OCI gzip image layer is invalid") from failure
    if "sha256:" + diff_digest != diff_id:
        raise ValueError("OCI image layer diff ID differs from its config")
    return archive_digest


def _select_oci_manifest_descriptor(descriptors):
    if not isinstance(descriptors, list) or not descriptors:
        raise ValueError("OCI image index has no manifest descriptors")
    candidates = []
    platform_mismatch = False
    for descriptor in descriptors:
        if not isinstance(descriptor, dict) or not isinstance(descriptor.get("mediaType"), str):
            raise ValueError("OCI image index has an invalid manifest descriptor")
        if descriptor["mediaType"] != OCI_MANIFEST_MEDIA_TYPE:
            continue
        platform = descriptor.get("platform")
        if platform is None:
            candidates.append(descriptor)
            continue
        if (not isinstance(platform, dict) or not isinstance(platform.get("os"), str)
                or not isinstance(platform.get("architecture"), str)):
            raise ValueError("OCI image manifest platform is invalid")
        if platform.get("os") == "linux" and platform.get("architecture") == "amd64":
            candidates.append(descriptor)
        else:
            platform_mismatch = True
    if len(candidates) != 1:
        if not candidates and platform_mismatch:
            raise ValueError("OCI image manifest platform differs from linux/amd64")
        raise ValueError("OCI image archive must contain exactly one runnable image manifest")
    return candidates[0]


def _oci_manifest(archive, members):
    layout_member = members.get("oci-layout")
    index_member = members.get("index.json")
    if layout_member is None or index_member is None:
        raise ValueError("OCI image layout requires oci-layout and index.json")
    _, layout = _archive_json(archive, layout_member, "oci-layout")
    if not isinstance(layout, dict) or layout.get("imageLayoutVersion") != OCI_LAYOUT_VERSION:
        raise ValueError("OCI image-layout version is unsupported")
    index_bytes, index = _archive_json(archive, index_member, "index.json")
    if (not isinstance(index, dict) or type(index.get("schemaVersion")) is not int
            or index["schemaVersion"] != 2
            or index.get("mediaType", OCI_INDEX_MEDIA_TYPE) != OCI_INDEX_MEDIA_TYPE):
        raise ValueError("OCI image index is invalid")
    manifest_descriptor = _select_oci_manifest_descriptor(index.get("manifests"))
    _, manifest_bytes, manifest = _oci_json_blob(
        archive, members, manifest_descriptor, "image manifest")
    if (not isinstance(manifest, dict) or type(manifest.get("schemaVersion")) is not int
            or manifest["schemaVersion"] != 2
            or manifest.get("mediaType", OCI_MANIFEST_MEDIA_TYPE) != OCI_MANIFEST_MEDIA_TYPE):
        raise ValueError("OCI image manifest is invalid")
    return index_bytes, manifest_bytes, manifest


def _oci_layers(archive, members, manifest, image_id, binding, token):
    config_descriptor = manifest.get("config")
    if (not isinstance(config_descriptor, dict)
            or config_descriptor.get("mediaType") != OCI_CONFIG_MEDIA_TYPE):
        raise ValueError("OCI image config descriptor is invalid")
    _, config_member, config_digest = _oci_blob_member(
        members, config_descriptor, "image config", MAX_IMAGE_JSON_BYTES)
    config_bytes = _archive_member_bytes(archive, config_member, "image config")
    if "sha256:" + hashlib.sha256(config_bytes).hexdigest() != config_digest:
        raise ValueError("OCI image config blob digest differs from its descriptor")
    diff_ids = _parse_image_config(config_bytes, image_id, binding, token)
    layer_descriptors = manifest.get("layers")
    if (not isinstance(layer_descriptors, list) or not layer_descriptors
            or len(layer_descriptors) != len(diff_ids)):
        raise ValueError("OCI image layer inventory differs from its config")
    layers = []
    for index, (descriptor, diff_id) in enumerate(zip(layer_descriptors, diff_ids)):
        media_type = descriptor.get("mediaType") if isinstance(descriptor, dict) else None
        if not isinstance(media_type, str):
            raise ValueError("OCI image layer descriptor is invalid")
        name, member, digest = _oci_blob_member(
            members, descriptor, "image layer", MAX_IMAGE_ARCHIVE_BYTES)
        layer_digest = _oci_layer_digest(archive, member, digest, media_type, diff_id)
        layers.append({"index": index, "path": name, "media_type": media_type,
                       "diff_id": diff_id, "archive_sha256": layer_digest})
    return layers


def _oci_saved_image(archive, members, image_id, binding, token):
    index_bytes, manifest_bytes, manifest = _oci_manifest(archive, members)
    layers = _oci_layers(archive, members, manifest, image_id, binding, token)
    return {"archive_format": "oci-layout",
            "index_sha256": hashlib.sha256(index_bytes).hexdigest(),
            "manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
            "config_sha256": image_id.removeprefix("sha256:"), "layers": layers}


def _docker_saved_image(archive, members, image_id, binding, token):
    manifest_member = members.get("manifest.json")
    if manifest_member is None:
        raise ValueError("image archive has neither an OCI index nor a Docker save manifest")
    manifest_bytes, manifest = _archive_json(archive, manifest_member, "manifest.json")
    if not isinstance(manifest, list) or len(manifest) != 1 or not isinstance(manifest[0], dict):
        raise ValueError("Docker image archive must contain exactly one image")
    descriptor = manifest[0]
    config_name, layer_names = descriptor.get("Config"), descriptor.get("Layers")
    if not isinstance(config_name, str):
        raise ValueError("Docker image archive manifest is incomplete")
    config_name = _safe_archive_name(config_name)
    config_member = members.get(config_name)
    if config_member is None:
        raise ValueError("Docker image archive config is missing")
    config_bytes = _archive_member_bytes(archive, config_member, "config")
    diff_ids = _parse_image_config(config_bytes, image_id, binding, token)
    layers = _docker_save_layers(archive, members, layer_names, diff_ids)
    return {"archive_format": "docker-save", "index_sha256": None,
            "manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
            "config_sha256": image_id.removeprefix("sha256:"), "layers": layers}


def validate_saved_image(archive_path, image_id, binding, token):
    """Bind Docker-save or OCI tar archives to linux/amd64; reject nested indexes and zstd layers."""
    required = {"source_commit", "source_tree", "runtime_sha256", "package_sha256"}
    if (not isinstance(binding, dict) or not required.issubset(binding)
            or not isinstance(image_id, str) or not SHA256.fullmatch(image_id)
            or not isinstance(token, str) or not TOKEN.fullmatch(token)
            or not isinstance(binding["source_commit"], str) or not COMMIT.fullmatch(binding["source_commit"])
            or not isinstance(binding["source_tree"], str) or not COMMIT.fullmatch(binding["source_tree"])
            or not isinstance(binding["runtime_sha256"], str)
            or not re.fullmatch(r"[0-9a-f]{64}", binding["runtime_sha256"])
            or not isinstance(binding["package_sha256"], str)
            or not re.fullmatch(r"[0-9a-f]{64}", binding["package_sha256"])):
        raise ValueError("invalid saved-image binding")
    archive_path = Path(archive_path)
    if archive_path.is_symlink() or not archive_path.is_file():
        raise ValueError("image archive is missing or unsafe")
    metadata = archive_path.stat()
    if metadata.st_size <= 0 or metadata.st_size > MAX_IMAGE_ARCHIVE_BYTES:
        raise ValueError("image archive size is outside the supported range")
    with archive_path.open("rb") as stream:
        archive_digest = _sha256_stream(stream)
    try:
        archive = tarfile.open(archive_path, mode="r:*")
    except (OSError, EOFError, tarfile.TarError) as failure:
        raise ValueError("image archive is invalid") from failure
    try:
        with archive:
            members = _archive_members(archive)
            if "oci-layout" in members or "index.json" in members:
                evidence = _oci_saved_image(archive, members, image_id, binding, token)
            else:
                evidence = _docker_saved_image(archive, members, image_id, binding, token)
    except (OSError, EOFError, tarfile.TarError, zlib.error) as failure:
        raise ValueError("image archive contents are invalid") from failure
    return {"archive_sha256": archive_digest, **evidence}


def image_definition(root=ROOT):
    """Use only the committed Linux image definition and its locked base image."""
    root = Path(root)
    try:
        lock = json.loads((root / "build/dependency-lock.json").read_text(encoding="utf-8"),
                          object_pairs_hook=_unique_pairs)["runtimeImage"]
        dockerfile = root / "server/src/main/docker/Dockerfile.m0"
        first_line = dockerfile.read_text(encoding="utf-8").splitlines()[0]
    except (OSError, UnicodeError, KeyError, IndexError, json.JSONDecodeError) as failure:
        raise ValueError("locked runtime image definition is unavailable") from failure
    reference = lock.get("reference") if isinstance(lock, dict) else None
    platform = lock.get("platform") if isinstance(lock, dict) else None
    if (not isinstance(reference, str) or not re.search(r"@sha256:[0-9a-f]{64}\Z", reference)
            or platform != "linux/amd64" or first_line != "FROM " + reference
            or dockerfile.is_symlink() or not dockerfile.is_file()):
        raise ValueError("runtime Dockerfile and locked base image differ")
    return lock, dockerfile


class Docker:
    """Use the local default daemon and remove only resources bearing this run's label."""

    def __init__(self):
        self.prefix = ["docker", "--context", "default"]
        self.environment = {key: value for key, value in os.environ.items()
                            if key not in {"DOCKER_HOST", "DOCKER_CONTEXT", "DOCKER_TLS_VERIFY", "DOCKER_CERT_PATH"}}

    def call(self, args, *, timeout=30):
        result = subprocess.run([*self.prefix, *args], env=self.environment,
                                capture_output=True, timeout=timeout)
        if result.returncode:
            raise ValueError("owned Docker command failed: " + args[0])
        return result.stdout.decode("utf-8").strip()

    def build(self, runtime, dockerfile, platform, tag, binding, token):
        labels = ((OWNER_LABEL, token), (REVISION_LABEL, binding["source_commit"]),
                  (TREE_LABEL, binding["source_tree"]), (RUNTIME_LABEL, binding["runtime_sha256"]),
                  (PACKAGE_LABEL, binding["package_sha256"]))
        arguments = ["build", "--platform", platform, "--network", "none", "--pull", "--force-rm"]
        for key, value in labels:
            arguments.extend(("--label", key + "=" + value))
        self.call([*arguments, "--file", str(dockerfile), "--tag", tag, str(runtime)], timeout=600)

    def inspect_image(self, tag):
        return json.loads(self.call(["image", "inspect", "--format", "{{json .}}", tag]),
                          object_pairs_hook=_unique_pairs)

    def save_image(self, image_id, archive_path):
        self.call(["image", "save", "--output", str(archive_path), image_id], timeout=600)

    def create(self, image_id, token, probe_directory, environment_file):
        return self.call(["create", "--name", "etcd-hbase-m5-" + token,
                          "--label", OWNER_LABEL + "=" + token,
                          "--env-file", str(environment_file), "--read-only",
                          "--tmpfs", "/tmp:rw,exec,nosuid,size=64m", "--network", "none",
                          "--memory", "512m", "--pids-limit", "256", "--cap-drop", "ALL",
                          "--security-opt", "no-new-privileges",
                          "--mount", f"type=bind,src={probe_directory},dst=/verify,readonly", image_id])

    def inspect_container(self, container):
        return json.loads(self.call(["inspect", "--format", "{{json .}}", container]),
                          object_pairs_hook=_unique_pairs)

    def cleanup(self, token):
        deadline = time.monotonic() + CLEANUP_SECONDS
        failures = []
        for kind in ("container", "image"):
            try:
                ids = self._owned(kind, token, deadline)
                if ids:
                    self.call([kind, "rm", "--force", *ids], timeout=_remaining(deadline))
            except (ValueError, OSError, subprocess.SubprocessError) as failure:
                failures.append((kind, failure))
        for kind in ("container", "image"):
            try:
                if self._owned(kind, token, deadline):
                    raise ValueError("owned Docker resources remain")
            except (ValueError, OSError, subprocess.SubprocessError) as failure:
                failures.append((kind, failure))
        if failures:
            raise ValueError("owned Docker resources could not be confirmed removed within 30 seconds") from failures[0][1]

    def _owned(self, kind, token, deadline):
        values = self.call([kind, "ls", "--quiet", "--all", "--filter", "label=" + OWNER_LABEL + "=" + token],
                           timeout=_remaining(deadline)).splitlines()
        if any(not RESOURCE_ID.fullmatch(value) for value in values):
            raise ValueError("Docker returned an invalid owned resource ID")
        return values


def _remaining(deadline):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise ValueError("owned Docker cleanup exceeded its total budget")
    return remaining


@contextmanager
def _defer_cleanup_signals():
    """Give the bounded cleanup its budget even if cancellation is repeated."""
    pending = []
    previous = {number: signal.getsignal(number) for number in (signal.SIGTERM, signal.SIGINT)}
    try:
        for number in previous:
            signal.signal(number, lambda received, _frame: pending.append(received))
        yield
    finally:
        for number, handler in previous.items():
            signal.signal(number, handler)
    if pending:
        if pending[0] == signal.SIGINT:
            raise KeyboardInterrupt
        raise SystemExit(128 + pending[0])


def _container_identity(container, token, image_id, inspected, *, running):
    if (not isinstance(inspected, dict) or inspected.get("Id") != container
            or inspected.get("Image") != image_id
            or not isinstance(inspected.get("Config"), dict)
            or inspected["Config"].get("User") != "65532:65532"
            or not isinstance(inspected["Config"].get("Labels"), dict)
            or inspected["Config"]["Labels"].get(OWNER_LABEL) != token
            or not isinstance(inspected.get("HostConfig"), dict)
            or inspected["HostConfig"].get("ReadonlyRootfs") is not True
            or inspected["HostConfig"].get("NetworkMode") != "none"
            or not isinstance(inspected.get("State"), dict)
            or inspected["State"].get("Running") is not running):
        raise ValueError("container identity, isolation or state differs")
    if not running and inspected["State"].get("ExitCode") not in (0, 143):
        raise ValueError("container did not stop cleanly")


def _probe_environment(probe_directory):
    username, password = os.environ.get("ETCD_USERNAME"), os.environ.get("ETCD_PASSWORD")
    if not username or not password:
        raise NotReady("ETCD_USERNAME and ETCD_PASSWORD are required for the authenticated image probe")
    if os.environ.get("ETCD_PROBE_ALLOW_CLUSTER_COMPACTION") != "true":
        raise NotReady("ETCD_PROBE_ALLOW_CLUSTER_COMPACTION=true is required for isolated-cluster compaction")

    values = {"ETCD_ENDPOINTS": "127.0.0.1:2379", "ETCD_USERNAME": username,
              "ETCD_PASSWORD": password, "ETCD_PROBE_TIMEOUT": "240s",
              "ETCD_PROBE_ALLOW_CLUSTER_COMPACTION": "true"}
    ca = os.environ.get("ETCD_TLS_CA")
    certificate, private_key = os.environ.get("ETCD_TLS_CERT"), os.environ.get("ETCD_TLS_KEY")
    if ca or certificate or private_key:
        if not ca or bool(certificate) != bool(private_key):
            raise NotReady("TLS probe inputs require a CA and a complete optional client certificate pair")
        paths = [("ETCD_TLS_CA", ca, "client-ca.pem")]
        if certificate:
            paths.extend((("ETCD_TLS_CERT", certificate, "client-cert.pem"),
                          ("ETCD_TLS_KEY", private_key, "client-key.pem")))
        for variable, source, name in paths:
            source_path = Path(source)
            if source_path.is_symlink() or not source_path.is_file():
                raise NotReady(f"{variable} must refer to a regular local file")
            destination = Path(probe_directory) / name
            shutil.copyfile(source_path, destination)
            destination.chmod(0o444)
            values[variable] = "/verify/" + name
    if any(not isinstance(value, str) or any(character in value for character in "\r\n\0")
           for value in values.values()):
        raise NotReady("probe environment values must not contain line breaks or NUL")
    return values


def _write_environment_file(path, values):
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
        for key, value in values.items():
            stream.write(key + "=" + value + "\n")
    return Path(path)


def build_probe(directory):
    """Build the committed Go client probe for the pinned Linux runtime image."""
    directory = Path(directory)
    binary = directory / "m5probe"
    environment = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": str(directory),
                   "TMPDIR": str(directory), "LANG": "C", "CGO_ENABLED": "0",
                   "GOOS": "linux", "GOARCH": "amd64"}
    command = [str(ROOT / "scripts/dev/go-m0.sh"), "build", "-trimpath", "-o", str(binary), "./cmd/m5probe"]
    try:
        result = subprocess.run(command, cwd=ROOT / "testkit/go", env=environment,
                                capture_output=True, timeout=600)
    except (OSError, subprocess.SubprocessError) as failure:
        raise ValueError("committed Go client probe could not be built") from failure
    if result.returncode or binary.is_symlink() or not binary.is_file():
        raise ValueError("committed Go client probe could not be built")
    binary.chmod(0o755)
    return binary


def run_client_probe(engine, container, image_id, binding):
    """Run the fixed committed probe and return only its bounded public summary."""
    started = time.time_ns()
    output = engine.call(["exec", container, "/verify/m5probe"], timeout=PROBE_TIMEOUT_SECONDS)
    try:
        summary = json.loads(output, object_pairs_hook=_unique_pairs)
    except (UnicodeError, json.JSONDecodeError) as failure:
        raise ValueError("committed Go client probe returned invalid JSON") from failure
    if (not isinstance(summary, dict) or set(summary) != {"schema", "status", "checks"}
            or summary.get("schema") != "etcd-hbase-m5-client-probe/v1"
            or summary.get("status") != "passed" or summary.get("checks") != CLIENT_PROBE_CHECKS):
        raise ValueError("committed Go client probe did not pass the required operation sequence")
    return {**binding, "schema": "etcd-hbase-m5-image-probe/v1", "scope": "j59-runtime-image",
            "status": "passed", "container_id": container, "image_id": image_id,
            "checks": list(summary["checks"]), "started_ns": started, "finished_ns": time.time_ns()}


def _validate_probe(result, binding, container, image_id, earliest, latest):
    fields = {"schema", "scope", "status", "container_id", "image_id", "checks",
              "started_ns", "finished_ns", *binding}
    if (not isinstance(result, dict) or set(result) != fields
            or result.get("schema") != "etcd-hbase-m5-image-probe/v1"
            or result.get("scope") != "j59-runtime-image" or result.get("status") != "passed"
            or result.get("container_id") != container or result.get("image_id") != image_id
            or any(result.get(key) != value for key, value in binding.items())
            or result.get("checks") != CLIENT_PROBE_CHECKS
            or type(result.get("started_ns")) is not int or type(result.get("finished_ns")) is not int
            or not earliest <= result["started_ns"] <= result["finished_ns"] <= latest):
        raise ValueError("probe result, identity or time window differs")


def snapshot_runtime_package(runtime, scratch, candidate, package):
    """Build from a private package copy that reproduces the validated source digest."""
    runtime = Path(runtime)
    snapshot_root = Path(scratch) / "public-build"
    shutil.copytree(runtime.parent, snapshot_root, symlinks=True)
    snapshot_runtime = snapshot_root / runtime.name
    snapshot_package = validate_runtime_package(snapshot_runtime, *candidate)
    if snapshot_package != package:
        raise ValueError("runtime package changed while being snapshotted")
    return snapshot_runtime, snapshot_package


def _safe_relative_path(value):
    if not isinstance(value, str) or not value or "\\" in value:
        raise ValueError("profile output path is invalid")
    relative = PurePosixPath(value)
    if (relative.is_absolute() or relative.as_posix() != value
            or any(part in {"", ".", ".."} for part in value.split("/"))):
        raise ValueError("profile output path is not normalized")
    return relative


def _profile_path(profile_root, relative, *, directory=False, create_parents=False):
    relative_path = _safe_relative_path(relative)
    profile_root = Path(profile_root)
    if (profile_root.is_symlink() or profile_root.parent.is_symlink()
            or not profile_root.is_dir() or not profile_root.parent.is_dir()):
        raise ValueError("profile output root is missing or linked")
    path = profile_root
    for index, part in enumerate(relative_path.parts):
        path = path / part
        if path.is_symlink():
            raise ValueError("profile output path traverses a symlink")
        is_final = index == len(relative_path.parts) - 1
        if is_final and not directory:
            if path.exists():
                raise ValueError("profile output already exists")
            continue
        if not path.exists() and create_parents and not is_final:
            path.mkdir(mode=0o700)
        if not path.is_dir():
            raise ValueError("profile output directory is missing or unsafe")
    return path


def _paths_overlap(first, second):
    first_parts = _safe_relative_path(first).parts
    second_parts = _safe_relative_path(second).parts
    return first_parts[:len(second_parts)] == second_parts or second_parts[:len(first_parts)] == first_parts


def _persist_validated_archive(source, destination, expected_digest):
    source = Path(source)
    destination = Path(destination)
    if (source.is_symlink() or destination.parent.is_symlink()
            or not destination.parent.is_dir()):
        raise ValueError("image archive output path is unsafe")
    source_fd = destination_fd = None
    created = False
    try:
        source_fd = os.open(source, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
        before = os.fstat(source_fd)
        if not stat.S_ISREG(before.st_mode) or not 0 < before.st_size <= MAX_IMAGE_ARCHIVE_BYTES:
            raise ValueError("validated image archive changed before persistence")
        destination_fd = os.open(
            destination,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0),
            0o600,
        )
        created = True
        digest = hashlib.sha256()
        with os.fdopen(source_fd, "rb") as input_stream:
            source_fd = None
            with os.fdopen(destination_fd, "wb") as output_stream:
                destination_fd = None
                for block in iter(lambda: input_stream.read(1024 * 1024), b""):
                    digest.update(block)
                    output_stream.write(block)
                output_stream.flush()
                os.fsync(output_stream.fileno())
            after = os.fstat(input_stream.fileno())
        if ((before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns)
                != (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns)
                or digest.hexdigest() != expected_digest):
            raise ValueError("image archive changed while being persisted")
    except (OSError, ValueError) as failure:
        if created:
            try:
                destination.unlink()
            except OSError:
                pass
        if source_fd is not None:
            os.close(source_fd)
        if destination_fd is not None:
            os.close(destination_fd)
        if isinstance(failure, ValueError):
            raise
        raise ValueError("validated image archive could not be persisted") from failure


def validate_observation(value, binding, package, image, earliest, latest):
    """Verify the persisted execution receipt against independently checked inputs."""
    binding_fields = {"run_id", "task", "profile", "selector", "source_commit", "source_tree"}
    fields = binding_fields | {
        "schema", "scope", "package", "image", "image_id", "container_id", "owner_token",
        "probe", "started_ns", "finished_ns", "cleanup",
    }
    if (not isinstance(binding, dict) or set(binding) != binding_fields
            or not isinstance(value, dict) or set(value) != fields
            or value.get("schema") != OBSERVATION_SCHEMA or value.get("scope") != OBSERVATION_SCOPE
            or any(value.get(key) != item for key, item in binding.items())
            or value.get("package") != package or value.get("image") != image):
        raise ValueError("runtime-image observation identity or evidence differs")
    validate_runtime_package_summary(package, binding["source_commit"], binding["source_tree"])
    image_id = value.get("image_id")
    container = value.get("container_id")
    token = value.get("owner_token")
    if (not isinstance(image_id, str) or not SHA256.fullmatch(image_id)
            or not isinstance(container, str) or not re.fullmatch(r"[0-9a-f]{64}\Z", container)
            or not isinstance(token, str) or not TOKEN.fullmatch(token)
            or image.get("config_sha256") != image_id.removeprefix("sha256:")):
        raise ValueError("runtime-image observation has invalid image or container identity")
    started, finished = value.get("started_ns"), value.get("finished_ns")
    cleanup = value.get("cleanup")
    if (type(started) is not int or type(finished) is not int
            or not earliest <= started <= finished <= latest
            or not isinstance(cleanup, dict) or set(cleanup) != {"confirmed", "finished_ns"}
            or cleanup.get("confirmed") is not True or type(cleanup.get("finished_ns")) is not int
            or not started <= cleanup["finished_ns"] <= finished):
        raise ValueError("runtime-image observation has an invalid run or cleanup window")
    package_binding = {
        **binding,
        "runtime_sha256": package["runtime_sha256"],
        "package_sha256": package["package_sha256"],
    }
    _validate_probe(value.get("probe"), package_binding, container, image_id,
                    started, cleanup["finished_ns"])
    return value


def _observation_candidate(binding):
    required = {"run_id", "task", "profile", "selector", "source_commit", "source_tree"}
    if (not isinstance(binding, dict) or set(binding) != required
            or any(not isinstance(binding[key], str) or not binding[key] for key in required)
            or binding["task"] != "J59" or not COMMIT.fullmatch(binding["source_commit"])
            or not COMMIT.fullmatch(binding["source_tree"])):
        raise ValueError("invalid observation binding")
    candidate = candidate_source_identity(ROOT)
    if candidate != (binding["source_commit"], binding["source_tree"]):
        raise ValueError("observation binding differs from the clean candidate checkout")
    return candidate


def _inspect_built_image(engine, tag, package_binding, token):
    image = engine.inspect_image(tag)
    config = image.get("Config") if isinstance(image, dict) else None
    labels = config.get("Labels") if isinstance(config, dict) else None
    image_id = image.get("Id") if isinstance(image, dict) else None
    expected_labels = {
        OWNER_LABEL: token,
        REVISION_LABEL: package_binding["source_commit"],
        TREE_LABEL: package_binding["source_tree"],
        RUNTIME_LABEL: package_binding["runtime_sha256"],
        PACKAGE_LABEL: package_binding["package_sha256"],
    }
    if (not isinstance(image_id, str) or not SHA256.fullmatch(image_id)
            or not isinstance(labels, dict)
            or any(labels.get(key) != value for key, value in expected_labels.items())):
        raise ValueError("observed image ownership or source differs")
    return image_id


def _probe_owned_container(engine, image_id, package_binding, token, scratch, started):
    container = engine.create(image_id, token, scratch / "probe", scratch / "probe.env")
    if not re.fullmatch(r"[0-9a-f]{64}", container):
        raise ValueError("Docker did not return an owned container ID")
    engine.call(["start", container])
    _container_identity(container, token, image_id, engine.inspect_container(container), running=True)
    probe = run_client_probe(engine, container, image_id, package_binding)
    _validate_probe(probe, package_binding, container, image_id, started, time.time_ns())
    engine.call(["stop", "--time", "10", container], timeout=20)
    _container_identity(container, token, image_id, engine.inspect_container(container), running=False)
    return container, probe


def _run_owned_image(engine, runtime_context, definition, package_binding, token, scratch, started):
    """Own the image and container from build start through confirmed cleanup."""
    lock, dockerfile = definition
    tag = "etcd-hbase-m5-verify:" + token
    try:
        engine.build(runtime_context, dockerfile, lock["platform"], tag, package_binding, token)
        image_id = _inspect_built_image(engine, tag, package_binding, token)
        archive_path = scratch / "image.tar"
        engine.save_image(image_id, archive_path)
        image_evidence = validate_saved_image(archive_path, image_id, package_binding, token)
        container, probe = _probe_owned_container(engine, image_id, package_binding, token, scratch, started)
    finally:
        with _defer_cleanup_signals():
            engine.cleanup(token)
        cleanup_finished = time.time_ns()
    return {
        "image": image_evidence,
        "image_id": image_id,
        "container_id": container,
        "owner_token": token,
        "probe": probe,
        "cleanup": {"confirmed": True, "finished_ns": cleanup_finished},
    }


def observe(engine, runtime, binding, *, archive_output=None):
    """Build from the verified runtime, run the fixed Go probe, and confirm cleanup."""
    candidate = _observation_candidate(binding)
    package = validate_runtime_package(runtime, *candidate)
    definition = image_definition(ROOT)
    token = uuid.uuid4().hex
    started = time.time_ns()
    with termination_is_exception():
        engine.call(["info"], timeout=15)
        with tempfile.TemporaryDirectory(prefix="m5-j59-image-") as temporary:
            scratch = Path(temporary)
            probe_directory = scratch / "probe"
            probe_directory.mkdir(mode=0o755)
            environment = _probe_environment(probe_directory)
            _write_environment_file(scratch / "probe.env", environment)
            runtime_context, package = snapshot_runtime_package(runtime, scratch, candidate, package)
            package_binding = {**binding, "runtime_sha256": package["runtime_sha256"],
                               "package_sha256": package["package_sha256"]}
            build_probe(probe_directory)
            observed = _run_owned_image(engine, runtime_context, definition, package_binding, token, scratch, started)
            if archive_output is not None:
                _persist_validated_archive(
                    scratch / "image.tar", archive_output, observed["image"]["archive_sha256"],
                )

    finished = time.time_ns()
    result = {
        "schema": OBSERVATION_SCHEMA,
        "scope": OBSERVATION_SCOPE,
        **binding,
        **observed,
        "package": package,
        "started_ns": started,
        "finished_ns": finished,
    }
    validate_observation(result, binding, package, observed["image"], started, finished)
    return result


def _binding_from_environment():
    names = {
        "run_id": "M5_RUN_ID",
        "task": "M5_TASK_ID",
        "profile": "M5_PROFILE_ID",
        "selector": "M5_SELECTOR",
        "source_commit": "M5_SOURCE_COMMIT",
        "source_tree": "M5_SOURCE_TREE",
    }
    binding = {field: os.environ.get(name) for field, name in names.items()}
    if (any(not isinstance(value, str) or not value or "\x00" in value for value in binding.values())
            or not NAME.fullmatch(binding["run_id"]) or not NAME.fullmatch(binding["profile"])
            or binding["task"] != "J59" or not COMMIT.fullmatch(binding["source_commit"])
            or not COMMIT.fullmatch(binding["source_tree"])):
        raise ValueError("runner supplied an invalid runtime-image binding")
    return binding


def _write_observation(path, result):
    encoded = (json.dumps(result, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
    if len(encoded) > MAX_OBSERVATION_BYTES:
        raise ValueError("runtime-image observation exceeds its size limit")
    descriptor = None
    created = False
    try:
        descriptor = os.open(
            path,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0),
            0o600,
        )
        created = True
        with os.fdopen(descriptor, "wb") as stream:
            descriptor = None
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())
    except OSError as failure:
        if descriptor is not None:
            os.close(descriptor)
        if created:
            try:
                Path(path).unlink()
            except OSError:
                pass
        raise ValueError("runtime-image observation could not be persisted") from failure


def main(argv=None):
    previous_umask = os.umask(0o077)
    try:
        return _main(argv)
    finally:
        os.umask(previous_umask)


def _main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime-root", required=True)
    parser.add_argument("--archive", required=True)
    parser.add_argument("--observation", required=True)
    args = parser.parse_args(argv)
    try:
        binding = _binding_from_environment()
        artifact_root = Path(os.environ.get("M5_ARTIFACT_ROOT", ""))
        profile_root = Path(os.environ.get("M5_PROFILE_ROOT", ""))
        if (not artifact_root.is_absolute() or not profile_root.is_absolute()
                or artifact_root.is_symlink() or artifact_root.parent.is_symlink()
                or profile_root.is_symlink() or profile_root.parent.is_symlink()
                or not artifact_root.is_dir() or not profile_root.is_dir()
                or artifact_root.name != binding["run_id"]
                or profile_root != artifact_root / binding["task"] / binding["profile"]
                or (artifact_root / binding["task"]).is_symlink()
                or not (artifact_root / binding["task"]).is_dir()):
            raise ValueError("runner supplied an invalid runtime-image output root")
        runtime_relative = _safe_relative_path(args.runtime_root)
        archive_relative = _safe_relative_path(args.archive)
        observation_relative = _safe_relative_path(args.observation)
        if (_paths_overlap(str(runtime_relative), str(archive_relative))
                or _paths_overlap(str(runtime_relative), str(observation_relative))
                or _paths_overlap(str(archive_relative), str(observation_relative))):
            raise ValueError("runtime-image output paths overlap")
        runtime = _profile_path(profile_root, args.runtime_root, directory=True)
        archive_path = _profile_path(profile_root, args.archive, create_parents=True)
        observation_path = _profile_path(profile_root, args.observation, create_parents=True)
        result = observe(Docker(), runtime, binding, archive_output=archive_path)
        _write_observation(observation_path, result)
        print(json.dumps({
            "status": "passed",
            "source_commit": binding["source_commit"],
            "source_tree": binding["source_tree"],
            "runtime_sha256": result["package"]["runtime_sha256"],
            "package_sha256": result["package"]["package_sha256"],
            "archive_sha256": result["image"]["archive_sha256"],
            "probe_checks": result["probe"]["checks"],
        }, sort_keys=True))
        return 0
    except (OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError) as failure:
        print(f"J59 runtime-image observation failed: {failure}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
