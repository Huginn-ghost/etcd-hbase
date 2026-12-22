#!/usr/bin/env python3
"""Validate J59 runtime-package evidence without loading an M5 report module."""

import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import stat
import subprocess
import zipfile


COMMIT = re.compile(r"[0-9a-f]{40}\Z")
SHA256 = re.compile(r"[0-9a-f]{64}\Z")
JAR_NAME = re.compile(r"[A-Za-z0-9_.+-]+\.jar\Z")
PROJECT_MODULES = ("protocol", "spi", "core", "hbase", "grpc", "admin", "server")
RUNTIME_FILES = {
    "classpath.txt", "container.json", "etcd-hbase", "release-status.json",
    "runtime-dependencies.json", "server.json",
}
LEGAL_NAMES = {"LICENSE", "LICENSE.TXT", "LICENSE.MD", "NOTICE", "NOTICE.TXT", "NOTICE.MD", "COPYING"}


class EvidenceError(ValueError):
    """A runtime package is incomplete, unsafe or not bound to the candidate."""


def _unique_object(pairs):
    value = {}
    for key, item in pairs:
        if key in value:
            raise EvidenceError("runtime package JSON contains duplicate keys")
        value[key] = item
    return value


def _read_json(path):
    try:
        descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
        if not stat.S_ISREG(os.fstat(descriptor).st_mode):
            os.close(descriptor)
            raise EvidenceError(f"runtime package JSON is not a regular file: {path.name}")
        with os.fdopen(descriptor, "r", encoding="utf-8") as stream:
            value = json.load(stream, object_pairs_hook=_unique_object)
    except (OSError, UnicodeError, json.JSONDecodeError) as failure:
        raise EvidenceError(f"runtime package JSON is unreadable: {path.name}") from failure
    if not isinstance(value, dict):
        raise EvidenceError(f"runtime package JSON is not an object: {path.name}")
    return value


def _digest_file(path):
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        descriptor = os.open(path, flags)
    except OSError as failure:
        raise EvidenceError(f"runtime package file is unsafe: {path.name}") from failure
    try:
        metadata = os.fstat(descriptor)
        if not stat.S_ISREG(metadata.st_mode):
            raise EvidenceError(f"runtime package entry is not a regular file: {path.name}")
        digest = hashlib.sha256()
        with os.fdopen(descriptor, "rb", closefd=False) as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
        after = os.fstat(descriptor)
        if (metadata.st_dev, metadata.st_ino, metadata.st_size, metadata.st_mtime_ns) != (
                after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns):
            raise EvidenceError(f"runtime package file changed while being checked: {path.name}")
        return digest.hexdigest(), metadata
    finally:
        os.close(descriptor)


def _tree_inventory(root, file_window=None):
    root = Path(root)
    try:
        root_metadata = root.lstat()
    except OSError as failure:
        raise EvidenceError("runtime package directory is missing or unsafe") from failure
    if root.is_symlink() or not stat.S_ISDIR(root_metadata.st_mode):
        raise EvidenceError("runtime package directory is missing or unsafe")
    if file_window is not None and not file_window[0] <= root_metadata.st_mtime_ns <= file_window[1]:
        raise EvidenceError("runtime package directory is outside the profile run window")
    entries = {}

    def fail(error):
        raise error

    for directory, subdirectories, files in os.walk(root, topdown=True, followlinks=False, onerror=fail):
        parent = Path(directory)
        subdirectories.sort()
        files.sort()
        for name in tuple(subdirectories):
            path = parent / name
            metadata = path.lstat()
            if not stat.S_ISDIR(metadata.st_mode):
                raise EvidenceError("runtime package contains a linked or special directory")
            if file_window is not None and not file_window[0] <= metadata.st_mtime_ns <= file_window[1]:
                raise EvidenceError("runtime package directory is outside the profile run window")
            relative = path.relative_to(root).as_posix()
            entries[relative] = {"kind": "directory", "mode": stat.S_IMODE(metadata.st_mode)}
        for name in files:
            path = parent / name
            if not stat.S_ISREG(path.lstat().st_mode):
                raise EvidenceError("runtime package contains a linked or special file")
            digest, metadata = _digest_file(path)
            if file_window is not None and not file_window[0] <= metadata.st_mtime_ns <= file_window[1]:
                raise EvidenceError("runtime package file is outside the profile run window")
            relative = path.relative_to(root).as_posix()
            entries[relative] = {"kind": "file", "mode": stat.S_IMODE(metadata.st_mode),
                                 "size": metadata.st_size, "sha256": digest}
    return entries


def _validate_source_identity(value, commit, tree):
    if (not isinstance(commit, str) or not COMMIT.fullmatch(commit)
            or not isinstance(tree, str) or not COMMIT.fullmatch(tree)):
        raise EvidenceError("candidate source identity is invalid")
    if value.get("checkout") != commit or value.get("source_tree") != tree:
        raise EvidenceError("build evidence does not match the candidate commit and tree")


def _validate_manifest_jars(manifest, evidence, runtime_entries, runtime_root):
    inventory = manifest.get("classpath_order")
    if not isinstance(inventory, list) or not inventory:
        raise EvidenceError("runtime JAR inventory is missing")
    jar_by_name = {}
    for item in inventory:
        if not isinstance(item, dict) or set(item) != {"file", "sha256", "preserved_legal_entries"}:
            raise EvidenceError("runtime JAR inventory entry has an unexpected shape")
        name, digest, legal = item["file"], item["sha256"], item["preserved_legal_entries"]
        if (not isinstance(name, str) or not JAR_NAME.fullmatch(name) or name.endswith("-tests.jar")
                or name == "testkit.jar" or name.startswith("testkit-")
                or not isinstance(digest, str) or not SHA256.fullmatch(digest)
                or not isinstance(legal, list) or any(not isinstance(item, str) for item in legal)
                or legal != sorted(legal)):
            raise EvidenceError("runtime JAR inventory contains an invalid entry")
        if name in jar_by_name:
            raise EvidenceError("runtime JAR inventory contains duplicate names")
        entry = runtime_entries.get("lib/" + name)
        if not entry or entry["kind"] != "file" or entry["sha256"] != digest or entry["mode"] != 0o644:
            raise EvidenceError(f"runtime JAR content or mode differs: {name}")
        jar_by_name[name] = {"sha256": digest, "preserved_legal_entries": legal}

    library_names = {path.removeprefix("lib/") for path, entry in runtime_entries.items()
                     if path.startswith("lib/") and entry["kind"] == "file"}
    if library_names != set(jar_by_name):
        raise EvidenceError("runtime library contents differ from the manifest")

    build_jars = evidence.get("jars")
    if not isinstance(build_jars, dict) or not build_jars:
        raise EvidenceError("reproducible build JAR evidence is missing")
    project_jars = {}
    for path, digest in build_jars.items():
        relative = PurePosixPath(path)
        if (relative.is_absolute() or ".." in relative.parts or len(relative.parts) != 3
                or relative.parts[1] != "target" or not isinstance(digest, str) or not SHA256.fullmatch(digest)):
            raise EvidenceError("build JAR evidence contains an invalid path or digest")
        module, filename = relative.parts[0], relative.parts[2]
        if module in PROJECT_MODULES and JAR_NAME.fullmatch(filename) and not filename.endswith("-tests.jar"):
            if module in project_jars or not filename.startswith(module + "-"):
                raise EvidenceError("build evidence has an unexpected project JAR inventory")
            project_jars[module] = (filename, digest)
        elif not (module == "hbase" and filename.startswith("hbase-") and filename.endswith("-tests.jar")):
            raise EvidenceError("build evidence contains a non-project JAR")
    if set(project_jars) != set(PROJECT_MODULES):
        raise EvidenceError("build evidence is missing a project module JAR")
    for module, (name, digest) in project_jars.items():
        if name not in jar_by_name or jar_by_name[name]["sha256"] != digest:
            raise EvidenceError(f"runtime project JAR differs from reproducible build evidence: {module}")

    for name, item in jar_by_name.items():
        try:
            with zipfile.ZipFile(runtime_root / "lib" / name) as archive:
                if archive.testzip() is not None:
                    raise EvidenceError(f"runtime JAR CRC check failed: {name}")
                actual_legal = sorted(entry for entry in archive.namelist()
                                      if entry.upper().startswith("META-INF/")
                                      and PurePosixPath(entry).name.upper() in LEGAL_NAMES)
        except (OSError, zipfile.BadZipFile) as failure:
            raise EvidenceError(f"runtime JAR is invalid: {name}") from failure
        if actual_legal != item["preserved_legal_entries"]:
            raise EvidenceError(f"runtime JAR notices differ from its manifest: {name}")
    return jar_by_name


def _runtime_package_inventories(runtime_root, file_window):
    output_root = runtime_root.parent
    if runtime_root.name != "runtime" or output_root.is_symlink() or not output_root.is_dir():
        raise EvidenceError("runtime package must be under a public-build output directory")
    if set(os.listdir(output_root)) != {"build-evidence.json", "runtime"}:
        raise EvidenceError("public-build output contains missing or unexpected entries")
    package_entries = _tree_inventory(output_root, file_window)
    runtime_entries = _tree_inventory(runtime_root, file_window)
    marker = package_entries.get("build-evidence.json")
    if (not marker or marker["kind"] != "file" or marker["mode"] & 0o022
            or stat.S_IMODE(runtime_root.stat().st_mode) != 0o755
            or runtime_entries.get("lib", {}).get("kind") != "directory"
            or runtime_entries["lib"]["mode"] != 0o755):
        raise EvidenceError("public-build evidence marker or runtime directories are unsafe")
    expected_paths = RUNTIME_FILES | {"lib"}
    top_level = {path.split("/", 1)[0] for path in runtime_entries}
    if top_level != expected_paths:
        raise EvidenceError("runtime package file inventory is incomplete or unexpected")
    for path, entry in runtime_entries.items():
        if path == "lib":
            continue
        if path.startswith("lib/"):
            if "/" in path[4:] or entry["kind"] != "file":
                raise EvidenceError("runtime library directory contains unexpected entries")
            continue
        if "/" in path or entry["kind"] != "file":
            raise EvidenceError("runtime package contains unexpected nested entries")
        expected_mode = 0o755 if path == "etcd-hbase" else 0o644
        if entry["mode"] != expected_mode:
            raise EvidenceError(f"runtime file mode differs: {path}")
    if not any(path.startswith("lib/") for path in runtime_entries):
        raise EvidenceError("runtime package contains no JARs")
    return package_entries, runtime_entries


def _validate_build_evidence(evidence, manifest, expected_commit, expected_tree):
    _validate_source_identity(evidence, expected_commit, expected_tree)
    if (evidence.get("identical_jars") is not True
            or not isinstance(evidence.get("builds"), list) or len(evidence["builds"]) != 2
            or [item.get("run") for item in evidence["builds"] if isinstance(item, dict)] != [1, 2]
            or any(not isinstance(item, dict) or type(item.get("tests")) is not int or item["tests"] <= 0
                   or any(item.get(key) != 0 for key in ("failures", "errors", "skipped"))
                   for item in evidence["builds"])):
        raise EvidenceError("public reproducible build evidence is incomplete")
    if (manifest.get("source_checkout") != expected_commit or manifest.get("source_tree") != expected_tree
            or manifest.get("project_modules") != sorted(PROJECT_MODULES)):
        raise EvidenceError("runtime manifest does not match the candidate source")


def _validate_runtime_classpath(runtime_root, jars):
    expected_classpath = ":".join("lib/" + name for name in jars) + "\n"
    try:
        classpath = (runtime_root / "classpath.txt").read_text(encoding="utf-8")
    except (OSError, UnicodeError) as failure:
        raise EvidenceError("runtime classpath is unreadable") from failure
    if classpath != expected_classpath:
        raise EvidenceError("runtime classpath differs from its ordered JAR manifest")


def _digest_inventory(entries):
    encoded = json.dumps([{"path": path, **entries[path]} for path in sorted(entries)],
                         sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def validate_runtime_package(runtime_root, expected_commit, expected_tree, *, file_window=None):
    """Verify a public-build output and return digests suitable for later evidence binding."""
    runtime_root = Path(runtime_root)
    if (file_window is not None
            and (not isinstance(file_window, tuple) or len(file_window) != 2
                 or any(type(value) is not int for value in file_window)
                 or not 0 < file_window[0] <= file_window[1])):
        raise EvidenceError("runtime package profile run window is invalid")
    package_entries, runtime_entries = _runtime_package_inventories(runtime_root, file_window)
    evidence = _read_json(runtime_root.parent / "build-evidence.json")
    manifest = _read_json(runtime_root / "runtime-dependencies.json")
    _validate_build_evidence(evidence, manifest, expected_commit, expected_tree)
    jars = _validate_manifest_jars(manifest, evidence, runtime_entries, runtime_root)
    _validate_runtime_classpath(runtime_root, jars)

    file_digests = {path: entry["sha256"] for path, entry in sorted(package_entries.items())
                    if entry["kind"] == "file"}
    return {
        "schema": "etcd-hbase-m5-j59-runtime-package/v1",
        "source_commit": expected_commit,
        "source_tree": expected_tree,
        "package_sha256": _digest_inventory(package_entries),
        "runtime_sha256": _digest_inventory(runtime_entries),
        "build_evidence_sha256": package_entries["build-evidence.json"]["sha256"],
        "runtime_manifest_sha256": runtime_entries["runtime-dependencies.json"]["sha256"],
        "files": file_digests,
        "jars": [{"file": name, **jars[name]} for name in jars],
    }


def validate_runtime_package_summary(summary, expected_commit, expected_tree):
    """Check the package digest record emitted by the runtime-package validator."""
    fields = {"schema", "source_commit", "source_tree", "package_sha256", "runtime_sha256",
              "build_evidence_sha256", "runtime_manifest_sha256", "files", "jars"}
    if (not isinstance(summary, dict) or set(summary) != fields
            or summary.get("schema") != "etcd-hbase-m5-j59-runtime-package/v1"
            or summary.get("source_commit") != expected_commit
            or summary.get("source_tree") != expected_tree
            or not isinstance(expected_commit, str) or not COMMIT.fullmatch(expected_commit)
            or not isinstance(expected_tree, str) or not COMMIT.fullmatch(expected_tree)):
        raise EvidenceError("runtime package summary is not bound to the candidate commit and tree")
    for key in ("package_sha256", "runtime_sha256", "build_evidence_sha256", "runtime_manifest_sha256"):
        if not isinstance(summary[key], str) or not SHA256.fullmatch(summary[key]):
            raise EvidenceError("runtime package summary contains an invalid digest")

    files = summary["files"]
    if not isinstance(files, dict) or not files:
        raise EvidenceError("runtime package summary has no file inventory")
    for name, digest in files.items():
        path = PurePosixPath(name) if isinstance(name, str) else None
        if (path is None or path.is_absolute() or "\\" in name
                or any(part in {"", ".", ".."} for part in name.split("/"))
                or path.as_posix() != name or not isinstance(digest, str) or not SHA256.fullmatch(digest)):
            raise EvidenceError("runtime package summary contains an invalid file inventory")
    if (files.get("build-evidence.json") != summary["build_evidence_sha256"]
            or files.get("runtime/runtime-dependencies.json") != summary["runtime_manifest_sha256"]):
        raise EvidenceError("runtime package summary digest inventory differs")

    jars = summary["jars"]
    if not isinstance(jars, list) or not jars:
        raise EvidenceError("runtime package summary has no JAR inventory")
    jar_names = set()
    for jar in jars:
        if (not isinstance(jar, dict) or set(jar) != {"file", "sha256", "preserved_legal_entries"}
                or not isinstance(jar["file"], str) or not JAR_NAME.fullmatch(jar["file"])
                or jar["file"].endswith("-tests.jar") or jar["file"] == "testkit.jar"
                or jar["file"].startswith("testkit-")
                or jar["file"] in jar_names or not isinstance(jar["sha256"], str)
                or not SHA256.fullmatch(jar["sha256"])
                or not isinstance(jar["preserved_legal_entries"], list)
                or any(not isinstance(item, str) for item in jar["preserved_legal_entries"])
                or jar["preserved_legal_entries"] != sorted(set(jar["preserved_legal_entries"]))
                or files.get("runtime/lib/" + jar["file"]) != jar["sha256"]):
            raise EvidenceError("runtime package summary contains an invalid JAR inventory")
        jar_names.add(jar["file"])
    library_names = {name.removeprefix("runtime/lib/") for name in files
                     if name.startswith("runtime/lib/")}
    if library_names != jar_names:
        raise EvidenceError("runtime package summary JAR inventory differs from its files")
    return summary


def candidate_source_identity(root):
    """Return the clean source commit/tree pair used by build and image evidence."""
    root = Path(root).resolve(strict=True)
    try:
        status = subprocess.check_output(
            ["git", "-C", str(root), "status", "--porcelain", "--untracked-files=all"], text=True)
        commit = subprocess.check_output(["git", "-C", str(root), "rev-parse", "--verify", "HEAD"], text=True).strip()
        tree = subprocess.check_output(["git", "-C", str(root), "rev-parse", "--verify", "HEAD^{tree}"], text=True).strip()
    except (OSError, subprocess.CalledProcessError) as failure:
        raise EvidenceError("candidate source identity cannot be inspected") from failure
    if status:
        raise EvidenceError("candidate source checkout must be clean")
    if not COMMIT.fullmatch(commit) or not COMMIT.fullmatch(tree):
        raise EvidenceError("candidate source identity is invalid")
    return commit, tree
