#!/usr/bin/env python3
"""Synthetic J59 image checks; never invokes Docker or claims M5 acceptance."""

from contextlib import ExitStack, redirect_stderr, redirect_stdout
import gzip
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import signal
import subprocess
import stat
import tarfile
import tempfile
import time
import unittest
from unittest import mock


SPEC = importlib.util.spec_from_file_location("m5_image_observer", Path(__file__).with_name("m5-j59-image-observer.py"))
observer = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(observer)
from m5_j59_evidence import EvidenceError, validate_runtime_package_summary


def docker_save_bytes(config, layer):
    output = io.BytesIO()
    with tarfile.open(fileobj=output, mode="w") as archive:
        def add(name, content):
            member = tarfile.TarInfo(name)
            member.size = len(content)
            archive.addfile(member, io.BytesIO(content))
        add("manifest.json", json.dumps([{"Config": "config.json", "RepoTags": None,
                                          "Layers": ["layers/0/layer.tar"]}]).encode())
        add("config.json", config)
        add("layers/0/layer.tar", layer)
    return output.getvalue()


def oci_layout_files(config, layer, *, compressed=True, platform=("linux", "amd64"), layer_media_type=None):
    def digest(content):
        return "sha256:" + hashlib.sha256(content).hexdigest()

    def encoded_json(value):
        return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()

    if compressed:
        layer_blob = gzip.compress(layer, mtime=0)
        default_layer_type = "application/vnd.oci.image.layer.v1.tar+gzip"
    else:
        layer_blob = layer
        default_layer_type = "application/vnd.oci.image.layer.v1.tar"
    layer_type = layer_media_type or default_layer_type
    config_digest = digest(config)
    layer_digest = digest(layer_blob)
    manifest = encoded_json({
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.manifest.v1+json",
        "config": {"mediaType": "application/vnd.oci.image.config.v1+json",
                   "digest": config_digest, "size": len(config)},
        "layers": [{"mediaType": layer_type, "digest": layer_digest, "size": len(layer_blob)}],
    })
    manifest_digest = digest(manifest)
    manifest_descriptor = {"mediaType": "application/vnd.oci.image.manifest.v1+json",
                           "digest": manifest_digest, "size": len(manifest)}
    if platform is not None:
        manifest_descriptor["platform"] = {"os": platform[0], "architecture": platform[1]}
    index = encoded_json({
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.index.v1+json",
        "manifests": [manifest_descriptor],
    })
    return {
        "oci-layout": encoded_json({"imageLayoutVersion": "1.0.0"}),
        "index.json": index,
        "blobs/sha256/" + manifest_digest.removeprefix("sha256:"): manifest,
        "blobs/sha256/" + config_digest.removeprefix("sha256:"): config,
        "blobs/sha256/" + layer_digest.removeprefix("sha256:"): layer_blob,
    }


def rebind_oci_layer(files, layer_blob, media_type):
    def digest(content):
        return "sha256:" + hashlib.sha256(content).hexdigest()

    def encoded_json(value):
        return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()

    index = json.loads(files["index.json"])
    manifest_descriptor = index["manifests"][0]
    manifest_path = "blobs/sha256/" + manifest_descriptor["digest"].removeprefix("sha256:")
    manifest = json.loads(files.pop(manifest_path))
    old_layer_path = "blobs/sha256/" + manifest["layers"][0]["digest"].removeprefix("sha256:")
    files.pop(old_layer_path)
    manifest["layers"][0].update({"mediaType": media_type, "digest": digest(layer_blob),
                                  "size": len(layer_blob)})
    files["blobs/sha256/" + digest(layer_blob).removeprefix("sha256:")] = layer_blob
    manifest_bytes = encoded_json(manifest)
    manifest_digest = digest(manifest_bytes)
    manifest_descriptor.update({"digest": manifest_digest, "size": len(manifest_bytes)})
    files["blobs/sha256/" + manifest_digest.removeprefix("sha256:")] = manifest_bytes
    files["index.json"] = encoded_json(index)


def archive_bytes(files, *, dot_prefix=False):
    output = io.BytesIO()
    with tarfile.open(fileobj=output, mode="w") as archive:
        if dot_prefix:
            for name in ("./", "./blobs/", "./blobs/sha256/"):
                member = tarfile.TarInfo(name)
                member.type = tarfile.DIRTYPE
                archive.addfile(member)
        for name, content in files.items():
            member = tarfile.TarInfo(("./" if dot_prefix else "") + name)
            member.size = len(content)
            archive.addfile(member, io.BytesIO(content))
    return output.getvalue()


def synthetic_tree_digest(root):
    entries = []
    for path in sorted(Path(root).rglob("*")):
        relative = path.relative_to(root).as_posix()
        mode = stat.S_IMODE(path.stat().st_mode)
        if path.is_dir():
            entries.append({"path": relative, "kind": "directory", "mode": mode})
        else:
            content = path.read_bytes()
            entries.append({"path": relative, "kind": "file", "mode": mode,
                            "size": len(content), "sha256": hashlib.sha256(content).hexdigest()})
    encoded = json.dumps(entries, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()


class RuntimePackageSummaryTest(unittest.TestCase):
    def setUp(self):
        files = {
            "build-evidence.json": "a" * 64,
            "runtime/runtime-dependencies.json": "b" * 64,
            "runtime/lib/server-1.jar": "c" * 64,
        }
        self.summary = {
            "schema": "etcd-hbase-m5-j59-runtime-package/v1",
            "source_commit": "a" * 40,
            "source_tree": "b" * 40,
            "package_sha256": "c" * 64,
            "runtime_sha256": "d" * 64,
            "build_evidence_sha256": files["build-evidence.json"],
            "runtime_manifest_sha256": files["runtime/runtime-dependencies.json"],
            "files": files,
            "jars": [{"file": "server-1.jar", "sha256": files["runtime/lib/server-1.jar"],
                      "preserved_legal_entries": []}],
        }

    def test_valid_package_summary_is_bound_to_commit_tree_and_file_inventory(self):
        self.assertIs(self.summary, validate_runtime_package_summary(
            self.summary, "a" * 40, "b" * 40))

    def test_package_summary_rejects_identity_digest_and_inventory_mismatches(self):
        mutations = (
            ("source_tree", "e" * 40),
            ("package_sha256", "invalid"),
            ("files", {"build-evidence.json": "f" * 64}),
            ("jars", [{"file": "server-1.jar", "sha256": "f" * 64,
                       "preserved_legal_entries": []}]),
        )
        for field, value in mutations:
            with self.subTest(field=field):
                summary = dict(self.summary)
                summary[field] = value
                with self.assertRaises(EvidenceError):
                    validate_runtime_package_summary(summary, "a" * 40, "b" * 40)


class SavedImageTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="m5-j59-image-archive-")
        self.addCleanup(self.temporary.cleanup)
        self.path = Path(self.temporary.name) / "image.tar"
        self.binding = {"source_commit": "a" * 40, "source_tree": "b" * 40,
                        "runtime_sha256": "d" * 64, "package_sha256": "c" * 64}
        self.token = "d" * 32
        self.layer = b"synthetic uncompressed layer"
        self.config = json.dumps({
            "architecture": "amd64", "os": "linux",
            "config": {"Labels": {observer.REVISION_LABEL: self.binding["source_commit"],
                                   observer.TREE_LABEL: self.binding["source_tree"],
                                   observer.RUNTIME_LABEL: self.binding["runtime_sha256"],
                                   observer.PACKAGE_LABEL: self.binding["package_sha256"],
                                   observer.OWNER_LABEL: self.token}},
            "rootfs": {"type": "layers", "diff_ids": ["sha256:" + hashlib.sha256(self.layer).hexdigest()]},
        }, sort_keys=True, separators=(",", ":")).encode()
        self.image_id = "sha256:" + hashlib.sha256(self.config).hexdigest()
        self.path.write_bytes(docker_save_bytes(self.config, self.layer))

    def test_archive_config_layers_labels_and_digests_are_bound(self):
        summary = observer.validate_saved_image(self.path, self.image_id, self.binding, self.token)
        self.assertEqual("docker-save", summary["archive_format"])
        self.assertIsNone(summary["index_sha256"])
        self.assertRegex(summary["archive_sha256"], r"^[0-9a-f]{64}$")
        self.assertRegex(summary["manifest_sha256"], r"^[0-9a-f]{64}$")
        self.assertEqual(self.image_id.removeprefix("sha256:"), summary["config_sha256"])
        self.assertEqual(1, len(summary["layers"]))
        self.assertEqual("sha256:" + summary["layers"][0]["archive_sha256"], summary["layers"][0]["diff_id"])

    def test_candidate_binding_config_and_layer_tampering_fail(self):
        with self.assertRaisesRegex(ValueError, "labels"):
            observer.validate_saved_image(self.path, self.image_id,
                                          {**self.binding, "source_tree": "e" * 40}, self.token)
        for key in ("runtime_sha256", "package_sha256"):
            with self.subTest(binding=key), self.assertRaisesRegex(ValueError, "labels"):
                observer.validate_saved_image(self.path, self.image_id,
                                              {**self.binding, key: "f" * 64}, self.token)
        altered = self.config + b" "
        self.path.write_bytes(docker_save_bytes(altered, self.layer))
        with self.assertRaisesRegex(ValueError, "config digest"):
            observer.validate_saved_image(self.path, self.image_id, self.binding, self.token)
        self.path.write_bytes(docker_save_bytes(self.config, b"tampered layer"))
        with self.assertRaisesRegex(ValueError, "layer digest"):
            observer.validate_saved_image(self.path, self.image_id, self.binding, self.token)

    def test_oci_layout_gzip_layer_binds_index_manifest_config_and_diff_id(self):
        files = oci_layout_files(self.config, self.layer)
        self.path.write_bytes(archive_bytes(files, dot_prefix=True))

        summary = observer.validate_saved_image(self.path, self.image_id, self.binding, self.token)

        self.assertEqual("oci-layout", summary["archive_format"])
        self.assertEqual(hashlib.sha256(files["index.json"]).hexdigest(), summary["index_sha256"])
        manifest_descriptor = json.loads(files["index.json"])["manifests"][0]
        manifest_path = "blobs/sha256/" + manifest_descriptor["digest"].removeprefix("sha256:")
        self.assertEqual(hashlib.sha256(files[manifest_path]).hexdigest(), summary["manifest_sha256"])
        self.assertEqual(1, len(summary["layers"]))
        layer = summary["layers"][0]
        self.assertEqual("application/vnd.oci.image.layer.v1.tar+gzip", layer["media_type"])
        self.assertNotEqual(layer["diff_id"], "sha256:" + layer["archive_sha256"])

    def test_oci_layout_uncompressed_layer_digest_matches_diff_id(self):
        files = oci_layout_files(self.config, self.layer, compressed=False)
        self.path.write_bytes(archive_bytes(files))

        summary = observer.validate_saved_image(self.path, self.image_id, self.binding, self.token)

        layer = summary["layers"][0]
        self.assertEqual("application/vnd.oci.image.layer.v1.tar", layer["media_type"])
        self.assertEqual(layer["diff_id"], "sha256:" + layer["archive_sha256"])

    def test_oci_index_selects_linux_amd64_from_multiple_platforms(self):
        files = oci_layout_files(self.config, self.layer)
        arm_config = json.loads(self.config)
        arm_config["architecture"] = "arm64"
        arm_config_bytes = json.dumps(arm_config, sort_keys=True, separators=(",", ":")).encode()
        arm_files = oci_layout_files(arm_config_bytes, self.layer, platform=("linux", "arm64"))
        index = json.loads(files["index.json"])
        arm_index = json.loads(arm_files["index.json"])
        index["manifests"] = arm_index["manifests"] + index["manifests"]
        files.update({name: content for name, content in arm_files.items() if name.startswith("blobs/")})
        files["index.json"] = json.dumps(index).encode()
        self.path.write_bytes(archive_bytes(files))

        summary = observer.validate_saved_image(self.path, self.image_id, self.binding, self.token)

        self.assertEqual("oci-layout", summary["archive_format"])
        self.assertEqual(1, len(summary["layers"]))

    def test_oci_layout_rejects_blob_tampering_duplicate_keys_and_multiple_images(self):
        files = oci_layout_files(self.config, self.layer)
        index = json.loads(files["index.json"])
        manifest_path = "blobs/sha256/" + index["manifests"][0]["digest"].removeprefix("sha256:")
        manifest = json.loads(files[manifest_path])
        layer_path = "blobs/sha256/" + manifest["layers"][0]["digest"].removeprefix("sha256:")
        original_layer = files[layer_path]
        files[layer_path] = original_layer[:-1] + bytes([original_layer[-1] ^ 1])
        self.path.write_bytes(archive_bytes(files))
        with self.assertRaisesRegex(ValueError, "layer blob digest"):
            observer.validate_saved_image(self.path, self.image_id, self.binding, self.token)

        files = oci_layout_files(self.config, self.layer)
        files["index.json"] = b'{"schemaVersion":2,"schemaVersion":2}'
        self.path.write_bytes(archive_bytes(files))
        with self.assertRaisesRegex(ValueError, "duplicate image JSON key"):
            observer.validate_saved_image(self.path, self.image_id, self.binding, self.token)

        files = oci_layout_files(self.config, self.layer)
        index = json.loads(files["index.json"])
        index["manifests"].append(dict(index["manifests"][0]))
        files["index.json"] = json.dumps(index).encode()
        self.path.write_bytes(archive_bytes(files))
        with self.assertRaisesRegex(ValueError, "exactly one runnable"):
            observer.validate_saved_image(self.path, self.image_id, self.binding, self.token)

    def test_oci_layout_rejects_valid_blob_with_wrong_diff_id_and_invalid_gzip(self):
        files = oci_layout_files(self.config, self.layer)
        other_layer = b"different but valid uncompressed layer data"
        rebind_oci_layer(files, gzip.compress(other_layer, mtime=0),
                         "application/vnd.oci.image.layer.v1.tar+gzip")
        self.path.write_bytes(archive_bytes(files))
        with self.assertRaisesRegex(ValueError, "diff ID differs"):
            observer.validate_saved_image(self.path, self.image_id, self.binding, self.token)

        files = oci_layout_files(self.config, self.layer)
        rebind_oci_layer(files, b"not a gzip stream", "application/vnd.oci.image.layer.v1.tar+gzip")
        self.path.write_bytes(archive_bytes(files))
        with self.assertRaisesRegex(ValueError, "gzip image layer is invalid"):
            observer.validate_saved_image(self.path, self.image_id, self.binding, self.token)

    def test_oci_layout_rejects_bad_version_platform_size_and_compression(self):
        files = oci_layout_files(self.config, self.layer)
        files["oci-layout"] = b'{"imageLayoutVersion":"0.1.0"}'
        self.path.write_bytes(archive_bytes(files))
        with self.assertRaisesRegex(ValueError, "layout version"):
            observer.validate_saved_image(self.path, self.image_id, self.binding, self.token)

        files = oci_layout_files(self.config, self.layer, platform=("linux", "arm64"))
        self.path.write_bytes(archive_bytes(files))
        with self.assertRaisesRegex(ValueError, "platform"):
            observer.validate_saved_image(self.path, self.image_id, self.binding, self.token)

        files = oci_layout_files(self.config, self.layer)
        index = json.loads(files["index.json"])
        index["manifests"][0]["size"] += 1
        files["index.json"] = json.dumps(index).encode()
        self.path.write_bytes(archive_bytes(files))
        with self.assertRaisesRegex(ValueError, "blob size"):
            observer.validate_saved_image(self.path, self.image_id, self.binding, self.token)

        files = oci_layout_files(self.config, self.layer, layer_media_type="application/vnd.oci.image.layer.v1.tar+zstd")
        self.path.write_bytes(archive_bytes(files))
        with self.assertRaisesRegex(ValueError, "zstd"):
            observer.validate_saved_image(self.path, self.image_id, self.binding, self.token)

    def test_duplicate_keys_traversal_special_entries_and_bad_archives_fail(self):
        duplicate_manifest = b'[{"Config":"config.json","Config":"other.json","Layers":[]}]'
        output = io.BytesIO()
        with tarfile.open(fileobj=output, mode="w") as archive:
            member = tarfile.TarInfo("manifest.json")
            member.size = len(duplicate_manifest)
            archive.addfile(member, io.BytesIO(duplicate_manifest))
        self.path.write_bytes(output.getvalue())
        with self.assertRaisesRegex(ValueError, "duplicate image JSON key"):
            observer.validate_saved_image(self.path, self.image_id, self.binding, self.token)

        traversal = json.dumps([{"Config": "config.json", "RepoTags": None,
                                 "Layers": ["../layer.tar"]}]).encode()
        output = io.BytesIO()
        with tarfile.open(fileobj=output, mode="w") as archive:
            for name, content in (("manifest.json", traversal), ("config.json", self.config),
                                  ("layers/0/layer.tar", self.layer)):
                member = tarfile.TarInfo(name)
                member.size = len(content)
                archive.addfile(member, io.BytesIO(content))
        self.path.write_bytes(output.getvalue())
        with self.assertRaisesRegex(ValueError, "unsafe path"):
            observer.validate_saved_image(self.path, self.image_id, self.binding, self.token)
        self.path.write_bytes(b"not a tar archive")
        with self.assertRaisesRegex(ValueError, "invalid"):
            observer.validate_saved_image(self.path, self.image_id, self.binding, self.token)


class FakeDocker(observer.Docker):
    """Exercise fixed image export, probe and cleanup paths with synthetic results."""

    def __init__(self, failure=None):
        self.failure = failure
        self.commands = []
        self.image_exists = False
        self.container_exists = False
        self.running = False
        self.container = "c" * 64
        self.layer = b"synthetic uncompressed layer"

    def build(self, runtime, dockerfile, platform, tag, binding, token):
        self.commands.append((["build", str(runtime), str(dockerfile), platform, tag], 600))
        runtime = Path(runtime)
        self.runtime_context = runtime
        self.build_context = {path.relative_to(runtime).as_posix(): path.read_bytes()
                              for path in runtime.rglob("*") if path.is_file()}
        self.binding = dict(binding)
        self.token = token
        self.labels = {observer.OWNER_LABEL: token, observer.REVISION_LABEL: binding["source_commit"],
                       observer.TREE_LABEL: binding["source_tree"],
                       observer.RUNTIME_LABEL: binding["runtime_sha256"],
                       observer.PACKAGE_LABEL: binding["package_sha256"]}
        self.config = json.dumps({"architecture": "amd64", "os": "linux",
                                  "config": {"Labels": self.labels},
                                  "rootfs": {"type": "layers", "diff_ids": [
                                      "sha256:" + hashlib.sha256(self.layer).hexdigest()]}},
                                 sort_keys=True, separators=(",", ":")).encode()
        self.image_id = "sha256:" + hashlib.sha256(self.config).hexdigest()
        self.image_exists = True
        if self.failure == "build_timeout":
            raise subprocess.TimeoutExpired("docker build", 600)

    def call(self, args, *, timeout=30):
        self.commands.append((list(args), timeout))
        operation = args[0]
        if operation == "info":
            if self.failure == "unavailable":
                raise OSError("unavailable daemon")
            return "available"
        if operation == "start":
            if self.failure == "start":
                raise ValueError("start failed")
            self.running = True
            return self.container
        if operation == "exec":
            if self.failure == "probe":
                raise ValueError("probe failed")
            if self.failure == "probe_timeout":
                raise subprocess.TimeoutExpired(args, timeout)
            if self.failure == "probe_cancel":
                raise KeyboardInterrupt
            if self.failure == "sigterm":
                os.kill(os.getpid(), signal.SIGTERM)
            return json.dumps({"schema": "etcd-hbase-m5-client-probe/v1", "status": "passed",
                               "checks": observer.CLIENT_PROBE_CHECKS})
        if operation == "stop":
            self.running = False
            return self.container
        if operation in {"container", "image"} and args[1] == "ls":
            exists = self.container_exists if operation == "container" else self.image_exists
            return (self.container if operation == "container" else self.image_id) if exists else ""
        if operation in {"container", "image"} and args[1] == "rm":
            if self.failure == "cleanup" and operation == "container":
                raise ValueError("cleanup failed")
            if self.failure == "remains" and operation == "container":
                return ""
            if operation == "container":
                self.container_exists = False
            else:
                self.image_exists = False
                if self.failure == "late_container":
                    self.container_exists = True
            return ""
        raise AssertionError(args)

    def inspect_image(self, _tag):
        labels = dict(self.labels)
        if self.failure == "image_source":
            labels[observer.TREE_LABEL] = "f" * 40
        return {"Id": self.image_id, "Config": {"Labels": labels}}

    def save_image(self, image_id, archive_path):
        self.commands.append((["image", "save", image_id], 600))
        config = self.config + b" " if self.failure == "config" else self.config
        layer = b"tampered layer" if self.failure == "layer" else self.layer
        Path(archive_path).write_bytes(docker_save_bytes(config, layer))

    def create(self, image_id, token, probe_directory, environment_file):
        self.commands.append((["create", image_id, token, str(probe_directory), str(environment_file)], 30))
        self.container_exists = True
        self.probe_directory = Path(probe_directory)
        self.environment_file = Path(environment_file)
        if self.failure == "create_timeout":
            raise subprocess.TimeoutExpired("docker create", 30)
        return self.container

    def inspect_container(self, container):
        image_id = "sha256:" + "f" * 64 if self.failure == "container_image" else self.image_id
        actual_container = "d" * 64 if self.failure == "container_id" else container
        return {"Id": actual_container, "Image": image_id,
                "Config": {"User": "65532:65532", "Labels": {observer.OWNER_LABEL: self.token}},
                "HostConfig": {"ReadonlyRootfs": True, "NetworkMode": "none"},
                "State": {"Running": self.running, "ExitCode": 137 if self.failure == "exit" else 143}}


class ObservationTest(unittest.TestCase):
    def setUp(self):
        self.binding = {"run_id": "run-1", "task": "J59", "profile": "secure-image",
                        "selector": "native-client", "source_commit": "a" * 40, "source_tree": "b" * 40}
        self.package = {"schema": "etcd-hbase-m5-j59-runtime-package/v1",
                        "source_commit": self.binding["source_commit"], "source_tree": self.binding["source_tree"],
                        "package_sha256": "c" * 64, "runtime_sha256": "d" * 64,
                        "build_evidence_sha256": "e" * 64, "runtime_manifest_sha256": "f" * 64,
                        "files": {"build-evidence.json": "e" * 64,
                                  "runtime/runtime-dependencies.json": "f" * 64,
                                  "runtime/lib/server.jar": "c" * 64},
                        "jars": [{"file": "server.jar", "sha256": "c" * 64,
                                  "preserved_legal_entries": []}]}

    def fake_build_probe(self, directory):
        binary = Path(directory) / "m5probe"
        binary.write_bytes(b"synthetic committed probe binary")
        binary.chmod(0o755)
        return binary

    def run_observer(self, engine, package_results=None, archive_output=None):
        with tempfile.TemporaryDirectory(prefix="m5-j59-runtime-source-") as temporary:
            output = Path(temporary) / "public-build"
            runtime = output / "runtime"
            runtime.mkdir(parents=True)
            (output / "build-evidence.json").write_text("synthetic build evidence\n")
            (runtime / "runtime.marker").write_bytes(b"validated runtime\n")
            if package_results is None:
                self.package = {**self.package, "runtime_sha256": synthetic_tree_digest(runtime),
                                "package_sha256": synthetic_tree_digest(output)}
                results = (self.package, self.package)
            else:
                results = package_results
            with ExitStack() as stack:
                stack.enter_context(mock.patch.object(observer, "candidate_source_identity",
                                                      return_value=(self.binding["source_commit"], self.binding["source_tree"])))
                stack.enter_context(mock.patch.object(observer, "validate_runtime_package", side_effect=results))
                stack.enter_context(mock.patch.object(observer, "image_definition",
                                                      return_value=({"platform": "linux/amd64"}, Path("/synthetic/Dockerfile"))))
                stack.enter_context(mock.patch.object(observer, "build_probe", side_effect=self.fake_build_probe))
                stack.enter_context(mock.patch.dict(os.environ, {
                    "ETCD_USERNAME": "probe-user", "ETCD_PASSWORD": "private-password",
                    "ETCD_PROBE_ALLOW_CLUSTER_COMPACTION": "true",
                }, clear=False))
                if archive_output is not None:
                    Path(archive_output).parent.mkdir(parents=True, exist_ok=True)
                return observer.observe(engine, runtime, dict(self.binding), archive_output=archive_output)

    def runner_environment(self, artifact_root, profile_root):
        return {
            "M5_RUN_ID": artifact_root.name,
            "M5_TASK_ID": self.binding["task"],
            "M5_PROFILE_ID": self.binding["profile"],
            "M5_SELECTOR": self.binding["selector"],
            "M5_SOURCE_COMMIT": self.binding["source_commit"],
            "M5_SOURCE_TREE": self.binding["source_tree"],
            "M5_ARTIFACT_ROOT": str(artifact_root),
            "M5_PROFILE_ROOT": str(profile_root),
            "ETCD_USERNAME": "probe-user",
            "ETCD_PASSWORD": "private-password",
            "ETCD_PROBE_ALLOW_CLUSTER_COMPACTION": "true",
        }

    def test_main_restores_callers_umask_when_inputs_are_missing(self):
        previous_umask = os.umask(0o022)
        try:
            errors = io.StringIO()
            with mock.patch.dict(os.environ, {}, clear=True), redirect_stderr(errors):
                result = observer.main([
                    "--runtime-root", "public-build/runtime",
                    "--archive", "image/runtime.tar",
                    "--observation", "image/observation.json",
                ])
            self.assertEqual(1, result)
            self.assertIn("runner supplied an invalid runtime-image binding", errors.getvalue())
            self.assertEqual(0o022, os.umask(0o022))
        finally:
            os.umask(previous_umask)

    def test_fixed_export_and_probe_bind_the_candidate_and_cleanup(self):
        engine = FakeDocker()
        result = self.run_observer(engine)
        self.assertEqual(self.binding, {key: result[key] for key in self.binding})
        self.assertEqual(observer.OBSERVATION_SCHEMA, result["schema"])
        self.assertEqual(observer.OBSERVATION_SCOPE, result["scope"])
        self.assertEqual(self.package, result["package"])
        self.assertEqual(observer.CLIENT_PROBE_CHECKS, result["probe"]["checks"])
        self.assertTrue(result["cleanup"]["confirmed"])
        self.assertRegex(result["image"]["archive_sha256"], r"^[0-9a-f]{64}$")
        observer.validate_observation(result, self.binding, self.package, result["image"],
                                       result["started_ns"], result["finished_ns"])
        self.assertFalse(engine.image_exists or engine.container_exists)
        self.assertEqual({"runtime.marker": b"validated runtime\n"}, engine.build_context)
        self.assertFalse(engine.runtime_context.exists())
        self.assertEqual(self.package["runtime_sha256"], engine.labels[observer.RUNTIME_LABEL])
        self.assertEqual(self.package["package_sha256"], engine.labels[observer.PACKAGE_LABEL])
        self.assertTrue(any(args[:3] == ["image", "save", engine.image_id] for args, _ in engine.commands))
        self.assertTrue(any(args[:3] == ["exec", engine.container, "/verify/m5probe"] for args, _ in engine.commands))
        create = next(args for args, _ in engine.commands if args and args[0] == "create")
        self.assertNotIn("private-password", " ".join(create))
        self.assertFalse(engine.environment_file.exists())
        self.assertFalse(engine.probe_directory.exists())

    def test_cli_persists_archive_and_source_bound_observation(self):
        engine = FakeDocker()
        with tempfile.TemporaryDirectory(prefix="m5-j59-observer-cli-") as temporary:
            artifact_root = Path(temporary) / "run-1"
            profile_root = artifact_root / "J59" / "secure-image"
            runtime = profile_root / "public-build" / "runtime"
            runtime.mkdir(parents=True)
            (runtime / "runtime.marker").write_bytes(b"synthetic runtime\n")
            archive = profile_root / "image" / "runtime.tar"
            observation = profile_root / "image" / "observation.json"
            environment = self.runner_environment(artifact_root, profile_root)
            stdout, stderr = io.StringIO(), io.StringIO()
            with ExitStack() as stack:
                stack.enter_context(mock.patch.object(observer, "candidate_source_identity",
                                                      return_value=(self.binding["source_commit"],
                                                                    self.binding["source_tree"])))
                stack.enter_context(mock.patch.object(observer, "validate_runtime_package",
                                                      return_value=self.package))
                stack.enter_context(mock.patch.object(observer, "image_definition",
                                                      return_value=({"platform": "linux/amd64"},
                                                                    Path("/synthetic/Dockerfile"))))
                stack.enter_context(mock.patch.object(observer, "build_probe",
                                                      side_effect=self.fake_build_probe))
                stack.enter_context(mock.patch.object(observer, "Docker", return_value=engine))
                stack.enter_context(mock.patch.dict(os.environ, environment, clear=False))
                stack.enter_context(redirect_stdout(stdout))
                stack.enter_context(redirect_stderr(stderr))
                result = observer.main([
                    "--runtime-root", "public-build/runtime",
                    "--archive", "image/runtime.tar",
                    "--observation", "image/observation.json",
                ])

            self.assertEqual(0, result, stderr.getvalue())
            self.assertTrue(archive.is_file())
            self.assertEqual(0o600, archive.stat().st_mode & 0o777)
            self.assertFalse(engine.image_exists or engine.container_exists)
            receipt = json.loads(observation.read_text(encoding="utf-8"))
            self.assertEqual(self.binding["source_tree"], receipt["source_tree"])
            self.assertEqual(self.package["runtime_sha256"], receipt["package"]["runtime_sha256"])
            self.assertEqual(self.package["package_sha256"], receipt["package"]["package_sha256"])
            self.assertEqual(hashlib.sha256(archive.read_bytes()).hexdigest(),
                             receipt["image"]["archive_sha256"])
            self.assertTrue(receipt["cleanup"]["confirmed"])
            self.assertEqual(observer.CLIENT_PROBE_CHECKS, receipt["probe"]["checks"])
            self.assertEqual("passed", json.loads(stdout.getvalue())["status"])

    def test_cleanup_failure_does_not_persist_archive(self):
        engine = FakeDocker("cleanup")
        with tempfile.TemporaryDirectory(prefix="m5-j59-observer-output-") as temporary:
            archive = Path(temporary) / "profile" / "image.tar"
            archive.parent.mkdir()
            with self.assertRaisesRegex(ValueError, "could not be confirmed removed"):
                self.run_observer(engine, archive_output=archive)
            self.assertFalse(archive.exists())

    def test_package_snapshot_digest_mismatch_fails_before_image_build(self):
        engine = FakeDocker()
        changed_package = {**self.package, "runtime_sha256": "9" * 64}

        with self.assertRaisesRegex(ValueError, "changed while being snapshotted"):
            self.run_observer(engine, (self.package, changed_package))

        self.assertEqual(["info"], [args[0] for args, _ in engine.commands])
        self.assertFalse(engine.image_exists or engine.container_exists)

    def test_build_archive_container_or_probe_failures_cleanup_owned_resources(self):
        for failure in ("build_timeout", "image_source", "config", "layer", "create_timeout", "start",
                        "container_image", "container_id", "exit", "probe", "probe_timeout", "probe_cancel"):
            with self.subTest(failure=failure):
                engine = FakeDocker(failure)
                with self.assertRaises((ValueError, subprocess.TimeoutExpired, KeyboardInterrupt)):
                    self.run_observer(engine)
                self.assertFalse(engine.image_exists or engine.container_exists)
                if hasattr(engine, "environment_file"):
                    self.assertFalse(engine.environment_file.exists())
                    self.assertFalse(engine.probe_directory.exists())

    def test_unavailable_daemon_allocates_no_image_or_container(self):
        engine = FakeDocker("unavailable")
        with self.assertRaises(OSError):
            self.run_observer(engine)
        self.assertEqual([["info"]], [args for args, _ in engine.commands])

    def test_compaction_opt_in_is_required_before_image_allocation(self):
        engine = FakeDocker()
        with ExitStack() as stack:
            stack.enter_context(mock.patch.object(observer, "candidate_source_identity",
                                                  return_value=(self.binding["source_commit"], self.binding["source_tree"])))
            stack.enter_context(mock.patch.object(observer, "validate_runtime_package", return_value=self.package))
            stack.enter_context(mock.patch.object(observer, "image_definition",
                                                  return_value=({"platform": "linux/amd64"}, Path("/synthetic/Dockerfile"))))
            stack.enter_context(mock.patch.dict(os.environ, {"ETCD_USERNAME": "user", "ETCD_PASSWORD": "secret"}, clear=False))
            os.environ.pop("ETCD_PROBE_ALLOW_CLUSTER_COMPACTION", None)
            with self.assertRaisesRegex(observer.NotReady, "CLUSTER_COMPACTION=true"):
                observer.observe(engine, Path("/synthetic/output/runtime"), dict(self.binding))
        self.assertFalse(engine.image_exists or engine.container_exists)

    def test_invalid_binding_fails_before_git_or_docker(self):
        engine = FakeDocker()
        bad = {**self.binding, "source_tree": "bad"}
        with self.assertRaisesRegex(ValueError, "binding"):
            observer.observe(engine, Path("/synthetic/runtime"), bad)
        self.assertEqual([], engine.commands)

    def test_sigterm_cleans_owned_image_and_container_before_propagating(self):
        engine = FakeDocker("sigterm")
        with self.assertRaises(SystemExit) as caught:
            self.run_observer(engine)
        self.assertEqual(128 + signal.SIGTERM, caught.exception.code)
        self.assertFalse(engine.image_exists or engine.container_exists)

    def test_cleanup_failure_cannot_return_image_acceptance(self):
        engine = FakeDocker("cleanup")
        with self.assertRaisesRegex(ValueError, "could not be confirmed removed"):
            self.run_observer(engine)
        self.assertTrue(engine.container_exists)
        self.assertFalse(engine.image_exists)
        self.assertFalse(engine.environment_file.exists())
        self.assertFalse(engine.probe_directory.exists())

    def test_cleanup_rechecks_owned_resources_created_during_removal(self):
        engine = FakeDocker("late_container")
        with self.assertRaisesRegex(ValueError, "could not be confirmed removed"):
            self.run_observer(engine)
        self.assertTrue(engine.container_exists)
        self.assertFalse(engine.image_exists)
        self.assertFalse(engine.environment_file.exists())
        self.assertFalse(engine.probe_directory.exists())


class ProbeInputsTest(unittest.TestCase):
    def test_secret_environment_is_written_only_to_private_temporary_file(self):
        with tempfile.TemporaryDirectory(prefix="m5-j59-probe-") as temporary:
            root = Path(temporary)
            with mock.patch.dict(os.environ, {"ETCD_USERNAME": "probe-user", "ETCD_PASSWORD": "private=secret",
                                               "ETCD_PROBE_ALLOW_CLUSTER_COMPACTION": "true"}, clear=True):
                values = observer._probe_environment(root)
            env_file = observer._write_environment_file(root / "probe.env", values)
            self.assertEqual(0o600, env_file.stat().st_mode & 0o777)
            content = env_file.read_text()
            self.assertIn("ETCD_ENDPOINTS=127.0.0.1:2379", content)
            self.assertIn("ETCD_PASSWORD=private=secret", content)
            self.assertNotIn("private=secret", json.dumps({"checks": observer.CLIENT_PROBE_CHECKS}))

    def test_tls_material_is_copied_to_the_read_only_probe_mount(self):
        with tempfile.TemporaryDirectory(prefix="m5-j59-probe-inputs-") as temporary:
            root = Path(temporary)
            ca, cert, key = root / "ca.pem", root / "client.crt", root / "client.key"
            ca.write_text("ca")
            cert.write_text("cert")
            key.write_text("key")
            with mock.patch.dict(os.environ, {
                "ETCD_USERNAME": "user", "ETCD_PASSWORD": "password",
                "ETCD_PROBE_ALLOW_CLUSTER_COMPACTION": "true", "ETCD_TLS_CA": str(ca),
                "ETCD_TLS_CERT": str(cert), "ETCD_TLS_KEY": str(key),
            }, clear=True):
                values = observer._probe_environment(root)
            self.assertEqual("/verify/client-ca.pem", values["ETCD_TLS_CA"])
            self.assertEqual("/verify/client-cert.pem", values["ETCD_TLS_CERT"])
            self.assertEqual("/verify/client-key.pem", values["ETCD_TLS_KEY"])
            self.assertEqual(0o444, (root / "client-key.pem").stat().st_mode & 0o777)

    def test_build_uses_locked_go_wrapper_and_committed_probe_package(self):
        with tempfile.TemporaryDirectory(prefix="m5-j59-go-build-") as temporary:
            root = Path(temporary)
            observed = {}

            def build(command, **kwargs):
                observed["command"] = command
                observed["kwargs"] = kwargs
                output = Path(command[command.index("-o") + 1])
                output.write_bytes(b"probe")
                return subprocess.CompletedProcess(command, 0, b"", b"")

            with mock.patch.object(observer, "ROOT", root), mock.patch.object(observer.subprocess, "run", side_effect=build):
                binary = observer.build_probe(root)
            self.assertEqual(root / "m5probe", binary)
            self.assertTrue(os.access(binary, os.X_OK))
            self.assertEqual(str(root / "scripts/dev/go-m0.sh"), observed["command"][0])
            self.assertEqual(["build", "-trimpath"], observed["command"][1:3])
            self.assertEqual("./cmd/m5probe", observed["command"][-1])
            self.assertEqual("linux", observed["kwargs"]["env"]["GOOS"])
            self.assertEqual("amd64", observed["kwargs"]["env"]["GOARCH"])


if __name__ == "__main__":
    unittest.main()
