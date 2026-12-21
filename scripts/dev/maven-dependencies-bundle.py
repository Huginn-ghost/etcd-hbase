#!/usr/bin/env python3
"""Build and restore verified, public Maven dependency bundles for hosted CI."""
import argparse
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener
import zipfile
import zlib

ROOT = Path(__file__).resolve().parents[2]
TRUSTED_REPOSITORY = "Reidddddd/etcd-hbase"
TRUSTED_WORKFLOW = "maven-cache-warm.yml"
MAVEN_GOAL = "org.apache.maven.plugins:maven-dependency-plugin:3.11.0:get"
ARTIFACT_EXTENSIONS = (
    ".pom", ".jar", ".war", ".ear", ".zip", ".tar.gz", ".exe", ".so",
    ".dll", ".dylib", ".aar",
)
MAX_ARTIFACT_BYTES = 8 * 1024 * 1024 * 1024
MAX_BUNDLE_FILES = 100_000
# Bound both listing requests and producer lookups independently of the retry limit.
MAX_ARTIFACT_SEARCH_PAGES = 10
MAX_ARTIFACT_RUN_CHECKS = 100

LOCK_SPEC = importlib.util.spec_from_file_location(
    "maven_lock", ROOT / "scripts/verify/maven-lock.py"
)
LOCK = importlib.util.module_from_spec(LOCK_SPEC)
sys.modules[LOCK_SPEC.name] = LOCK
LOCK_SPEC.loader.exec_module(LOCK)


class BundleError(ValueError):
    """A bundle failed identity, integrity, or safe-path validation."""


def artifact_name(runner_os, runner_arch, fingerprint):
    validate_fingerprint(fingerprint)
    if runner_os != "Linux" or runner_arch not in {"X64", "ARM64"}:
        raise BundleError("Maven bundles are published only for Linux X64 or ARM64 runners")
    return f"maven-bundle-v1-{runner_os}-{runner_arch}-jdk21-{fingerprint}"


def validate_fingerprint(fingerprint):
    if not re.fullmatch(r"[0-9a-f]{64}", fingerprint):
        raise BundleError("Maven bundle fingerprint must be a full lowercase SHA-256")


def sha256_file(path):
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def is_public_repository_file(relative_path):
    parts = PurePosixPath(relative_path).parts
    lowered_parts = tuple(part.lower() for part in parts)
    filename = lowered_parts[-1]
    if lowered_parts[:2] == ("io", "etcdhbase"):
        return False
    if any("snapshot" in part for part in lowered_parts):
        return False
    if filename in {"_remote.repositories", "resolver-status.properties"}:
        return False
    if filename.startswith("maven-metadata") or filename.endswith(
        (".lastupdated", ".sha1", ".sha256", ".sha512", ".md5")
    ):
        return False
    return filename.endswith(ARTIFACT_EXTENSIONS)


def repository_files(repository):
    repository = repository.resolve(strict=True)
    files = []
    for path in sorted(repository.rglob("*")):
        if path.is_symlink():
            continue
        if not path.is_file():
            continue
        relative_path = path.relative_to(repository).as_posix()
        if not is_public_repository_file(relative_path):
            continue
        files.append(("repository", path, relative_path))
    if not files:
        raise BundleError("Maven repository contains no eligible public release artifacts")
    if len(files) > MAX_BUNDLE_FILES:
        raise BundleError("Maven repository contains too many files for one bundle")
    return files


def wrapper_pin():
    properties = (ROOT / ".mvn/wrapper/maven-wrapper.properties").read_text(encoding="utf-8")
    values = dict(line.split("=", 1) for line in properties.splitlines() if "=" in line)
    return PurePosixPath(urlsplit(values["distributionUrl"]).path).name, values["distributionSha256Sum"]


def wrapper_distribution_files(wrapper_directory):
    wrapper_directory = Path(wrapper_directory).resolve(strict=True)
    archive_name, checksum = wrapper_pin()
    distribution_cache = wrapper_directory / Path(archive_name).stem
    # Wrapper 3.3.4 stores distributions below a hex URI hash. Its installer
    # downloads whenever the zip itself is missing, even with an unpacked bin/mvn.
    archives = [
        archive for archive in distribution_cache.glob(f"*/{archive_name}")
        if re.fullmatch(r"[0-9a-f]{1,8}", archive.parent.name)
        and not archive.parent.is_symlink() and not archive.is_symlink()
        and archive.is_file() and sha256_file(archive) == checksum
    ]
    if len(archives) != 1:
        raise BundleError("Expected one pinned Maven Wrapper distribution ZIP")
    archive = archives[0]
    return [("wrapper", archive, archive.relative_to(wrapper_directory).as_posix())]


def wrapper_distribution_ready(wrapper_directory):
    try:
        wrapper_distribution_files(wrapper_directory)
    except (BundleError, OSError):
        return False
    return True


def create_manifest(repository, wrapper_directory, fingerprint, producer):
    validate_fingerprint(fingerprint)
    files = repository_files(repository) + wrapper_distribution_files(wrapper_directory)
    if len(files) > MAX_BUNDLE_FILES:
        raise BundleError("Maven bundle contains too many files")
    entries = [
        {"root": root_name, "path": relative_path, "size": path.stat().st_size,
         "mode": path.stat().st_mode & 0o777, "sha256": sha256_file(path)}
        for root_name, path, relative_path in files
    ]
    return {
        "schemaVersion": 1,
        "fingerprint": fingerprint,
        "repository": TRUSTED_REPOSITORY,
        "jdkMajor": 21,
        "runnerOs": producer["runner_os"],
        "runnerArch": producer["runner_arch"],
        "dependencyLockSha256": sha256_file(ROOT / "build/dependency-lock.json"),
        "wrapperPropertiesSha256": sha256_file(ROOT / ".mvn/wrapper/maven-wrapper.properties"),
        "producer": {
            "repository": producer["repository"],
            "ref": producer["ref"],
            "runId": str(producer["run_id"]),
            "workflow": producer["workflow"],
            "event": producer.get("event", ""),
            "headSha": producer.get("head_sha", ""),
        },
        "files": entries,
    }, files


def pack_bundle(repository, wrapper_directory, fingerprint, output, producer):
    if producer["repository"] != TRUSTED_REPOSITORY or producer["ref"] != "refs/heads/main":
        raise BundleError("Only the upstream main producer may publish a Maven dependency bundle")
    manifest, files = create_manifest(repository, wrapper_directory, fingerprint, producer)
    output.parent.mkdir(parents=True, exist_ok=True)
    manifest_bytes = (json.dumps(manifest, sort_keys=True, separators=(",", ":")) + "\n").encode()
    with tarfile.open(output, "w:gz") as archive:
        add_tar_bytes(archive, "manifest.json", manifest_bytes)
        for root_name, path, relative_path in files:
            info = archive.gettarinfo(str(path), arcname=f"{root_name}/{relative_path}")
            info.uid = 0
            info.gid = 0
            info.uname = ""
            info.gname = ""
            info.mtime = 0
            with path.open("rb") as source:
                archive.addfile(info, source)
    print(f"Prepared {len(files)} public Maven files for fingerprint {fingerprint}")


def add_tar_bytes(archive, name, content):
    info = tarfile.TarInfo(name)
    info.size = len(content)
    info.mode = 0o644
    info.uid = 0
    info.gid = 0
    info.mtime = 0
    archive.addfile(info, io.BytesIO(content))


def safe_bundle_path(relative_path):
    path = PurePosixPath(relative_path)
    if path.is_absolute() or not path.parts or any(part in {"", ".", ".."} for part in path.parts):
        raise BundleError("Maven bundle contains an unsafe repository path")
    return path


def validate_manifest(manifest, fingerprint, expected_producer):
    validate_fingerprint(fingerprint)
    if not isinstance(manifest, dict):
        raise BundleError("Maven bundle manifest must be a JSON object")
    if (manifest.get("schemaVersion") != 1 or manifest.get("fingerprint") != fingerprint
            or manifest.get("repository") != TRUSTED_REPOSITORY or manifest.get("jdkMajor") != 21):
        raise BundleError("Maven bundle manifest does not match the requested dependency identity")
    if manifest.get("runnerOs") != expected_producer["runner_os"] or manifest.get("runnerArch") != expected_producer["runner_arch"]:
        raise BundleError("Maven bundle runner identity does not match this consumer")
    if manifest.get("wrapperPropertiesSha256") != sha256_file(ROOT / ".mvn/wrapper/maven-wrapper.properties"):
        raise BundleError("Maven bundle Maven Wrapper properties do not match this checkout")
    validate_producer(manifest.get("producer"), expected_producer)
    return validate_manifest_files(manifest.get("files"))


def validate_producer(producer, expected_producer):
    if not isinstance(producer, dict):
        raise BundleError("Maven bundle producer identity is malformed")
    producer_fields = {
        "repository": "repository",
        "ref": "ref",
        "run_id": "runId",
        "workflow": "workflow",
        "event": "event",
        "head_sha": "headSha",
    }
    for field, manifest_field in producer_fields.items():
        expected = expected_producer.get(field)
        if expected is not None and producer.get(manifest_field) != str(expected):
            raise BundleError("Maven bundle producer identity does not match the trusted workflow run")


def validate_manifest_files(entries):
    if not isinstance(entries, list) or not entries or len(entries) > MAX_BUNDLE_FILES:
        raise BundleError("Maven bundle manifest has an invalid file list")
    expected_entries = {}
    repository_file_count = 0
    wrapper_has_archive = False
    for entry in entries:
        if not isinstance(entry, dict):
            raise BundleError("Maven bundle manifest has a malformed file entry")
        root_name = entry.get("root")
        if not isinstance(root_name, str) or root_name not in {"repository", "wrapper"}:
            raise BundleError("Maven bundle manifest contains an unknown target directory")
        relative_path = entry.get("path")
        safe_bundle_path(relative_path if isinstance(relative_path, str) else "")
        if root_name == "repository" and not is_public_repository_file(relative_path):
            raise BundleError("Maven bundle manifest includes a non-public or transient file")
        key = f"{root_name}/{relative_path}"
        if (key in expected_entries or type(entry.get("size")) is not int
                or entry["size"] < 0 or type(entry.get("mode")) is not int
                or entry["mode"] < 0 or entry["mode"] > 0o777
                or not re.fullmatch(r"[0-9a-f]{64}", str(entry.get("sha256", "")))):
            raise BundleError("Maven bundle manifest has duplicate or invalid file metadata")
        expected_entries[key] = entry
        repository_file_count += root_name == "repository"
        wrapper_has_archive |= root_name == "wrapper" and relative_path.endswith(".zip")
    if repository_file_count == 0 or not wrapper_has_archive:
        raise BundleError("Maven bundle must include repository files and its locked Wrapper ZIP")
    return expected_entries


def read_bundle(bundle, fingerprint, expected_producer):
    staged = tempfile.TemporaryDirectory(prefix="maven-bundle-verify-")
    staging = Path(staged.name)
    try:
        with tarfile.open(bundle, "r:gz") as archive:
            members = archive.getmembers()
            if len(members) > MAX_BUNDLE_FILES + 1:
                raise BundleError("Maven bundle archive contains too many entries")
            manifest_member = next((member for member in members if member.name == "manifest.json"), None)
            if manifest_member is None or not manifest_member.isfile() or manifest_member.size > 8 * 1024 * 1024:
                raise BundleError("Maven bundle archive is missing a valid manifest")
            manifest_source = archive.extractfile(manifest_member)
            if manifest_source is None:
                raise BundleError("Maven bundle manifest could not be read")
            manifest = json.load(manifest_source)
            expected_entries = validate_manifest(manifest, fingerprint, expected_producer)
            data_members = [member for member in members if member.name != "manifest.json"]
            actual_names = {member.name for member in data_members}
            if actual_names != set(expected_entries) or len(actual_names) != len(data_members):
                raise BundleError("Maven bundle archive members do not match its manifest")
            validate_archive_size(data_members)
            for member in data_members:
                stage_archive_member(archive, member, expected_entries[member.name], staging)
        manifest_path = staging / "manifest.json"
        manifest_path.write_text(json.dumps(manifest, sort_keys=True), encoding="utf-8")
        return staged, staging, manifest
    except (OSError, EOFError, tarfile.TarError, zlib.error, json.JSONDecodeError) as error:
        staged.cleanup()
        raise BundleError(f"Maven bundle archive is invalid: {error}") from error
    except Exception:
        staged.cleanup()
        raise


def validate_archive_size(members):
    total_size = sum(member.size for member in members)
    if total_size > MAX_ARTIFACT_BYTES:
        raise BundleError("Maven bundle expands beyond the configured size limit")


def stage_archive_member(archive, member, entry, staging):
    safe_bundle_path(member.name)
    if not member.isfile():
        raise BundleError("Maven bundle archive contains a link or non-file entry")
    if member.size != entry["size"]:
        raise BundleError("Maven bundle file size does not match its manifest")
    source = archive.extractfile(member)
    if source is None:
        raise BundleError("Maven bundle file could not be read")
    target = staging.joinpath(*PurePosixPath(member.name).parts)
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("xb") as destination:
        shutil.copyfileobj(source, destination, 1024 * 1024)
        destination.flush()
        os.fsync(destination.fileno())
    os.chmod(target, entry["mode"])
    if sha256_file(target) != entry["sha256"]:
        raise BundleError("Maven bundle file checksum does not match its manifest")


def merge_staged_repository(staging, repository, wrapper_directory, manifest):
    repository.mkdir(parents=True, exist_ok=True)
    resolved_repository = repository.resolve(strict=True)
    wrapper_directory = Path(wrapper_directory)
    wrapper_directory.mkdir(parents=True, exist_ok=True)
    resolved_wrapper = wrapper_directory.resolve(strict=True)
    for entry in manifest["files"]:
        relative_path = PurePosixPath(entry["path"])
        root_name = entry["root"]
        target_root = resolved_repository if root_name == "repository" else resolved_wrapper
        source = staging.joinpath(root_name, *relative_path.parts)
        target = target_root.joinpath(*relative_path.parts)
        parent_path = target_root
        for parent_part in relative_path.parts[:-1]:
            parent_path /= parent_part
            if parent_path.is_symlink():
                raise BundleError("Maven local repository contains a symlink at a bundle path")
        target.parent.mkdir(parents=True, exist_ok=True)
        resolved_parent = target.parent.resolve(strict=True)
        if resolved_parent != target_root and target_root not in resolved_parent.parents:
            raise BundleError("Maven bundle target escaped the local repository")
        if target.is_symlink():
            raise BundleError("Maven local repository contains a symlink at a bundle path")
        os.replace(source, target)


class SafeRedirectHandler(HTTPRedirectHandler):
    """Keep a GitHub token on api.github.com and drop it on signed storage redirects."""

    def redirect_request(self, request, file_pointer, code, message, headers, new_url):
        redirected = super().redirect_request(request, file_pointer, code, message, headers, new_url)
        if redirected is None:
            return None
        source = urlsplit(request.full_url)
        target = urlsplit(new_url)
        if source.scheme != "https" or target.scheme != "https" or source.netloc != target.netloc:
            redirected.remove_header("Authorization")
            redirected.remove_header("authorization")
        return redirected


class ArtifactClient:
    def __init__(self, repository, token, api_url, sleep=time.sleep):
        if repository.lower() != TRUSTED_REPOSITORY.lower():
            raise BundleError("Maven bundle consumer is not running in the trusted upstream repository")
        self._repository = repository
        self._token = token
        self._api_url = api_url.rstrip("/")
        self._sleep = sleep
        self._opener = build_opener(SafeRedirectHandler())

    def _open(self, url, accept, output=None):
        request = Request(
            url,
            headers={
                "Accept": accept,
                "Authorization": f"Bearer {self._token}",
                "X-GitHub-Api-Version": "2022-11-28",
                "User-Agent": "etcd-hbase-maven-bundle",
            },
        )
        for attempt in range(3):
            try:
                response = self._opener.open(request, timeout=30)
                break
            except HTTPError as error:
                self.retry_http_error(error, attempt)
            except (TimeoutError, URLError) as error:
                self.retry_connection_error(error, attempt)
        try:
            length = response.headers.get("Content-Length")
            self.validate_content_length(length)
            if output is None:
                content = response.read(2 * 1024 * 1024 + 1)
                if len(content) > 2 * 1024 * 1024:
                    raise BundleError("GitHub artifact API response is unexpectedly large")
                return content, response.headers
            self.save_bounded_response(response, output)
            return None, response.headers
        finally:
            response.close()

    def retry_http_error(self, error, attempt):
        try:
            if error.code == 403:
                raise BundleError("GitHub denied actions:read access to Maven artifacts") from error
            if error.code not in {429, 500, 502, 503, 504} or attempt == 2:
                raise BundleError(f"GitHub artifact API returned HTTP {error.code}") from error
            self._sleep(min(8, 2 ** attempt))
        finally:
            error.close()

    def retry_connection_error(self, error, attempt):
        if attempt == 2:
            raise BundleError("GitHub artifact API request failed after bounded retries") from error
        self._sleep(min(8, 2 ** attempt))

    @staticmethod
    def validate_content_length(length):
        if not length:
            return
        try:
            size = int(length)
        except ValueError as error:
            raise BundleError("GitHub Maven artifact has an invalid content length") from error
        if size < 0:
            raise BundleError("GitHub Maven artifact has an invalid content length")
        if size > MAX_ARTIFACT_BYTES:
            raise BundleError("GitHub Maven artifact exceeds the configured download limit")

    @staticmethod
    def save_bounded_response(response, output):
        total = 0
        with output.open("wb") as destination:
            for chunk in iter(lambda: response.read(1024 * 1024), b""):
                total += len(chunk)
                if total > MAX_ARTIFACT_BYTES:
                    raise BundleError("GitHub Maven artifact exceeds the configured download limit")
                destination.write(chunk)

    def json(self, path):
        content, _headers = self._open(self._api_url + path, "application/vnd.github+json")
        return json.loads(content)

    def producer_is_installed(self, base):
        if not re.fullmatch(r"[0-9a-f]{40}", base):
            raise BundleError("The rollout requires the full upstream PR base SHA")
        path = f"/repos/{self._repository}/contents/scripts/dev/maven-dependencies-bundle.py"
        try:
            marker = self.json(f"{path}?ref={base}")
        except BundleError as error:
            if isinstance(error.__cause__, HTTPError) and error.__cause__.code == 404:
                # Confirm the commit can be read before treating a missing path as pre-rollout.
                self.json(f"/repos/{self._repository}/git/commits/{base}")
                return False
            raise
        if marker.get("type") != "file" or marker.get("path") != "scripts/dev/maven-dependencies-bundle.py":
            raise BundleError("Unexpected upstream Maven rollout marker")
        return True

    def trusted_artifact(self, name):
        encoded_repository = quote(self._repository, safe="/")
        workflow = self.json(
            f"/repos/{encoded_repository}/actions/workflows/{quote(TRUSTED_WORKFLOW)}"
        )
        workflow_id = workflow.get("id")
        if not isinstance(workflow_id, int):
            raise BundleError("Trusted Maven producer workflow was not found")
        checked_runs = 0
        for page in range(1, MAX_ARTIFACT_SEARCH_PAGES + 1):
            artifacts, has_next_page = self._artifact_page(encoded_repository, name, page)
            for artifact in artifacts:
                run_id = self._candidate_run_id(artifact, name)
                if run_id is None:
                    continue
                if checked_runs == MAX_ARTIFACT_RUN_CHECKS:
                    raise BundleError("Trusted Maven bundle search incomplete: producer run check limit reached")
                run = self.json(f"/repos/{encoded_repository}/actions/runs/{run_id}")
                checked_runs += 1
                if self._is_trusted_run(run, workflow_id):
                    return artifact, run, workflow_id
            if not has_next_page:
                raise BundleError("No unexpired Maven bundle from a successful upstream main producer is available")
        raise BundleError("Trusted Maven bundle search incomplete: artifact page limit reached")

    def _artifact_page(self, encoded_repository, name, page):
        query = urlencode({"name": name, "per_page": 100, "page": page})
        url = f"{self._api_url}/repos/{encoded_repository}/actions/artifacts?{query}"
        content, headers = self._open(url, "application/vnd.github+json")
        artifacts = json.loads(content).get("artifacts")
        if not isinstance(artifacts, list):
            raise BundleError("GitHub Maven artifact listing has no valid artifact array")
        artifacts.sort(key=lambda artifact: artifact.get("created_at", ""), reverse=True)
        # Keep the request on the configured API instead of following a URL in the Link header.
        has_next_page = re.search(r'<[^>]+>;\s*rel="next"', headers.get("Link", "")) is not None
        return artifacts, has_next_page

    @staticmethod
    def _candidate_run_id(artifact, name):
        if artifact.get("name") != name or artifact.get("expired"):
            return None
        run_identity = artifact.get("workflow_run") or {}
        run_id = run_identity.get("id")
        repository_id = run_identity.get("repository_id")
        if (run_identity.get("head_branch") != "main" or not isinstance(run_id, int)
                or type(repository_id) is not int
                or repository_id != run_identity.get("head_repository_id")):
            return None
        return run_id

    @staticmethod
    def _is_trusted_run(run, workflow_id):
        return (
            run.get("workflow_id") == workflow_id
            and run.get("status") == "completed"
            and run.get("conclusion") == "success"
            and run.get("head_branch") == "main"
            and run.get("event") in {"push", "schedule", "workflow_dispatch"}
            and (run.get("head_repository") or {}).get("full_name", "").lower()
            == TRUSTED_REPOSITORY.lower()
        )

    def download_artifact(self, artifact, destination):
        digest = artifact.get("digest", "")
        if not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
            raise BundleError("GitHub artifact metadata has no valid SHA-256 digest")
        path = f"/repos/{quote(self._repository, safe='/')}/actions/artifacts/{artifact['id']}/zip"
        _content, _headers = self._open(self._api_url + path, "application/vnd.github+json", destination)
        if "sha256:" + sha256_file(destination) != digest:
            raise BundleError("Downloaded GitHub artifact digest does not match its API metadata")


def extract_artifact_zip(artifact_zip, bundle_path):
    try:
        with zipfile.ZipFile(artifact_zip) as artifact:
            members = artifact.infolist()
            if len(members) != 1 or members[0].filename != "maven-bundle.tar.gz" or members[0].is_dir():
                raise BundleError("GitHub Maven artifact has an unexpected ZIP layout")
            if members[0].file_size > MAX_ARTIFACT_BYTES:
                raise BundleError("Maven bundle archive exceeds the configured size limit")
            with artifact.open(members[0]) as source, bundle_path.open("xb") as destination:
                shutil.copyfileobj(source, destination, 1024 * 1024)
    except (OSError, zipfile.BadZipFile, RuntimeError, zlib.error) as error:
        raise BundleError(f"GitHub Maven artifact ZIP is invalid: {error}") from error


def prepare_online(repository):
    os.environ.pop("GH_TOKEN", None)
    environment = dict(os.environ, ETCD_HBASE_MAVEN_REPOSITORY=str(Path(repository).resolve()))
    # The Wrapper is outside Maven's transport, so prime it with the existing
    # startup retry policy before the repository repair starts.
    verify_dir = ROOT / "scripts/verify"
    sys.path.insert(0, str(verify_dir))
    spec = importlib.util.spec_from_file_location(
        "maven_reproducible", verify_dir / "maven-reproducible-build.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    with tempfile.TemporaryDirectory(prefix="maven-wrapper-startup-") as directory:
        module.prepare_maven_wrapper(Path(directory))
    subprocess.run(
        [str(ROOT / "scripts/dev/ensure-maven-dependencies.sh")],
        cwd=ROOT, env=environment, check=True,
    )


def restore_bundle(repository, wrapper_directory, fingerprint, runner_os, runner_arch,
                   *, purpose="offline", base=""):
    validate_fingerprint(fingerprint)
    wrapper_directory = Path(wrapper_directory)
    if (purpose != "artifact" and wrapper_distribution_ready(wrapper_directory)
            and repository_ready(repository)):
        print("The restored Maven repository already passes the offline completeness gate")
        return "cache"
    token = os.environ.get("GH_TOKEN", "")
    github_repository = os.environ.get("GITHUB_REPOSITORY", "")
    if purpose == "prepare" and github_repository == TRUSTED_REPOSITORY and (
        os.environ.get("GITHUB_REF") == "refs/heads/main"
        and os.environ.get("GITHUB_EVENT_NAME") in {"push", "schedule", "workflow_dispatch"}
    ):
        prepare_online(repository)
        return "prepared"
    if not token:
        raise BundleError("A GitHub token with actions:read is required to restore the Maven bundle")
    name = artifact_name(runner_os, runner_arch, fingerprint)
    client = ArtifactClient(
        github_repository,
        token,
        os.environ.get("GITHUB_API_URL", "https://api.github.com"),
    )
    if purpose == "prepare" and base and not client.producer_is_installed(base):
        print("The upstream base predates Maven bundles; preparing the initial rollout repository")
        prepare_online(repository)
        return "prepared"
    artifact, run, workflow_id = client.trusted_artifact(name)
    expected_producer = {
        "repository": TRUSTED_REPOSITORY,
        "ref": "refs/heads/main",
        "run_id": run["id"],
        "workflow": run["name"],
        "event": run["event"],
        "head_sha": run["head_sha"],
        "runner_os": runner_os,
        "runner_arch": runner_arch,
    }
    with tempfile.TemporaryDirectory(prefix="trusted-maven-artifact-") as directory:
        artifact_zip = Path(directory) / "maven-bundle.zip"
        bundle = Path(directory) / "maven-bundle.tar.gz"
        client.download_artifact(artifact, artifact_zip)
        extract_artifact_zip(artifact_zip, bundle)
        staged, staging, manifest = read_bundle(bundle, fingerprint, expected_producer)
        try:
            merge_staged_repository(staging, Path(repository), wrapper_directory, manifest)
        finally:
            staged.cleanup()
    lock = LOCK.load_lock(ROOT / "build/dependency-lock.json")
    LOCK.validate_metadata(lock, ROOT / "pom.xml")
    LOCK.verify_artifacts(LOCK.collect_artifacts(lock), Path(repository), require_all=True)
    if not wrapper_distribution_ready(wrapper_directory):
        raise BundleError("Restored Maven Wrapper distribution does not match its pinned properties")
    print(f"Restored trusted Maven bundle from successful main run {run['id']}")

    return "artifact"


def repository_ready(repository):
    command = [str(ROOT / "scripts/dev/ensure-maven-dependencies.sh"), "--check-only"]
    environment = dict(os.environ, ETCD_HBASE_MAVEN_REPOSITORY=str(Path(repository).resolve()))
    try:
        return subprocess.run(command, cwd=ROOT, env=environment, check=False).returncode == 0
    except OSError as error:
        raise BundleError(f"Could not check the local Maven repository: {error}") from error


def prefetch_candidate_coordinates(coordinates):
    parsed = []
    coordinate_pattern = re.compile(
        r"[A-Za-z0-9_.-]+:[A-Za-z0-9_.-]+:[A-Za-z0-9_.+-]+"
        r"(?::[A-Za-z0-9_.-]+(?::[A-Za-z0-9_.-]+)?)?"
    )
    for line in coordinates.splitlines():
        coordinate = line.strip()
        if not coordinate:
            continue
        if not coordinate_pattern.fullmatch(coordinate) or "SNAPSHOT" in coordinate.upper():
            raise BundleError("Candidate coordinates must be public non-SNAPSHOT Maven coordinates")
        parsed.append(coordinate)
    if not parsed:
        raise BundleError("Candidate bundle coordinates must not be empty")
    for coordinate in sorted(set(parsed)):
        command = [
            str(ROOT / "scripts/dev/mvn21.sh"), "-B", "-ntp", "-U",
            "-Dmaven.artifact.threads=1", "-N", MAVEN_GOAL,
            "-Dartifact=" + coordinate,
        ]
        try:
            subprocess.run(command, cwd=ROOT, check=True)
        except subprocess.CalledProcessError as error:
            raise BundleError(
                f"Could not prefetch candidate Maven coordinate {coordinate} "
                f"(exit {error.returncode})"
            ) from error
    print(f"Prepared {len(set(parsed))} reviewed candidate Maven coordinates")


def verify_bundle(bundle, repository, wrapper_directory, fingerprint, runner_os, runner_arch):
    expected_producer = {"runner_os": runner_os, "runner_arch": runner_arch}
    staged, staging, manifest = read_bundle(bundle, fingerprint, expected_producer)
    try:
        merge_staged_repository(staging, Path(repository), Path(wrapper_directory), manifest)
    finally:
        staged.cleanup()
    if not wrapper_distribution_ready(wrapper_directory):
        raise BundleError("Maven bundle did not restore its pinned Wrapper launcher")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    subparsers.add_parser("check")
    pack = subparsers.add_parser("pack")
    pack.add_argument("--repository", required=True)
    pack.add_argument("--wrapper-directory", required=True)
    pack.add_argument("--fingerprint", required=True)
    pack.add_argument("--output", required=True)
    pack.add_argument("--producer-repository", required=True)
    pack.add_argument("--producer-ref", required=True)
    pack.add_argument("--producer-run-id", required=True)
    pack.add_argument("--producer-workflow", required=True)
    pack.add_argument("--producer-event", default="")
    pack.add_argument("--producer-head-sha", default="")
    pack.add_argument("--runner-os", default=os.environ.get("RUNNER_OS", "Linux"))
    pack.add_argument("--runner-arch", default=os.environ.get("RUNNER_ARCH", "X64"))
    restore = subparsers.add_parser("restore")
    restore.add_argument("--repository", required=True)
    restore.add_argument("--wrapper-directory", default=str(Path.home() / ".m2/wrapper/dists"))
    restore.add_argument("--fingerprint", required=True)
    restore.add_argument("--purpose", choices=("offline", "prepare", "artifact"), default="offline")
    restore.add_argument("--base", default="")
    restore.add_argument("--source-output", type=Path)
    restore.add_argument("--runner-os", default=os.environ.get("RUNNER_OS", "Linux"))
    restore.add_argument("--runner-arch", default=os.environ.get("RUNNER_ARCH", "X64"))
    verify = subparsers.add_parser("verify")
    verify.add_argument("--repository", required=True)
    verify.add_argument("--wrapper-directory", required=True)
    verify.add_argument("--bundle", required=True)
    verify.add_argument("--fingerprint", required=True)
    verify.add_argument("--runner-os", default=os.environ.get("RUNNER_OS", "Linux"))
    verify.add_argument("--runner-arch", default=os.environ.get("RUNNER_ARCH", "X64"))
    prefetch = subparsers.add_parser("prefetch-candidate")
    prefetch.add_argument("--fingerprint", required=True)
    prefetch.add_argument("--coordinates", required=True)
    arguments = parser.parse_args()
    if arguments.command == "check":
        if not wrapper_distribution_ready(Path.home() / ".m2/wrapper/dists") or not repository_ready(
            Path.home() / ".m2/repository"
        ):
            raise BundleError("The restored Maven and Wrapper caches are incomplete")
    elif arguments.command == "pack":
        producer = {
            "repository": arguments.producer_repository,
            "ref": arguments.producer_ref,
            "run_id": arguments.producer_run_id,
            "workflow": arguments.producer_workflow,
            "event": arguments.producer_event,
            "head_sha": arguments.producer_head_sha,
            "runner_os": arguments.runner_os,
            "runner_arch": arguments.runner_arch,
        }
        pack_bundle(Path(arguments.repository), Path(arguments.wrapper_directory),
                    arguments.fingerprint, Path(arguments.output), producer)
    elif arguments.command == "restore":
        source = restore_bundle(arguments.repository, arguments.wrapper_directory, arguments.fingerprint,
                                arguments.runner_os, arguments.runner_arch,
                                purpose=arguments.purpose, base=arguments.base)
        if arguments.source_output is not None:
            with arguments.source_output.open("a", encoding="utf-8") as output:
                print(f"source={source}", file=output)
    elif arguments.command == "verify":
        verify_bundle(arguments.bundle, arguments.repository, arguments.wrapper_directory, arguments.fingerprint,
                      arguments.runner_os, arguments.runner_arch)
    else:
        validate_fingerprint(arguments.fingerprint)
        prefetch_candidate_coordinates(arguments.coordinates)


if __name__ == "__main__":
    try:
        main()
    except (BundleError, OSError, LOCK.LockError, RuntimeError, json.JSONDecodeError,
            subprocess.CalledProcessError) as error:
        print(f"Maven dependency bundle failed: {error}", file=sys.stderr)
        sys.exit(1)
