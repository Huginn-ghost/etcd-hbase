#!/usr/bin/env python3
"""Build the default runtime and prove that the J58 example remains external."""
import argparse
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET
import zipfile
from build_process import stop_group, termination_is_exception

ROOT = Path(__file__).resolve().parents[2]
RUNTIME_MODULES = {"protocol", "spi", "core", "hbase", "grpc", "admin", "server"}
PROVIDER_SERVICE = (
    "META-INF/services/io.etcdhbase.spi.identity.BackendIdentityProviderFactory")
BUILTIN_PROVIDERS = {
    "io.etcdhbase.server.identity.HBaseBackendIdentityProviderFactory",
    "io.etcdhbase.server.identity.DevelopmentNoAuthIdentityProviderFactory",
}
EXPECTED_ARTIFACT = {
    "id": 16405211714,
    "name": "j59-1-public-build-48540973738-1",
    "digest": "sha256:522618a19010e2990d539ef753714e92f076430bc7e48ba923df765898b2fda0",
    "run_id": 48540973738,
    "run_attempt": 1,
    "head_sha": "e2edb0a300ad55fcdf66656f46fa5b857e88f251",
    "pull_request_number": 93,
    "check_name": "J59.1a Public Runtime Package and Image",
    "check_run_id": 149132730694,
}
EXPECTED_REPOSITORY = "Reidddddd/etcd-hbase"
EXPECTED_PULL_REQUEST = {
    "number": EXPECTED_ARTIFACT["pull_request_number"],
    "head_sha": EXPECTED_ARTIFACT["head_sha"],
    "head_ref": "codex/j59.1-public-build",
    "head_repository": "Huginn-ghost/etcd-hbase",
    "base_ref": "main",
    "base_repository": EXPECTED_REPOSITORY,
}
EXPECTED_CHECK_RUN_URL = (
    "https://api.github.com/repos/" + EXPECTED_REPOSITORY
    + "/check-runs/" + str(EXPECTED_ARTIFACT["check_run_id"]))
BUILD_INDEPENDENT_PATHS = {
    ".github/workflows/j58-5-default-isolation.yml",
    "docs/spi/j58-extension-compatibility.md",
    "scripts/verify/j58-default-isolation.py",
    "scripts/verify/test_j58_default_isolation.py",
}
LOCAL_ONLY_UNTRACKED_PREFIXES = (
    "docs/progress/",
    "docs/superpowers/",
    "scripts/verify/__pycache__/",
)
BUILD_ENVIRONMENT_VARIABLES = {
    "ETCD_HBASE_JDK21_HOME",
    "ETCD_HBASE_MAVEN_REPOSITORY",
}
LOCAL_MODE_PHASES = frozenset({
    "dependency-preparation",
    "default-root-package",
    "stage-default-runtime",
    "default-runtime-inventory",
})
FULL_MODE_ONLY_PHASES = frozenset({
    "independent-extension-tck",
    "default-runtime-startup",
    "explicit-provider-errors",
})
FULL_MODE_PHASES = LOCAL_MODE_PHASES | FULL_MODE_ONLY_PHASES


class VerificationError(ValueError):
    """A required isolation or evidence condition was not met."""


def cleanup_process(process, failure):
    try:
        # j09-locked owns a separate child session and can spend 50 seconds draining it.
        stop_group(process, grace=60)
    except Exception as cleanup_failure:
        failure.add_note(f"process cleanup failed: {cleanup_failure}; diagnostic directories retained")


def run_process(command, log_file, environment, timeout, cwd, operation="command"):
    with log_file.open("w", encoding="utf-8") as output:
        output.write("COMMAND: " + " ".join(command) + "\n")
        output.flush()
        with termination_is_exception():
            process = subprocess.Popen(command, cwd=cwd, env=environment, stdout=output,
                                       stderr=subprocess.STDOUT, start_new_session=True)
            try:
                code = process.wait(timeout=timeout)
            except subprocess.TimeoutExpired as failure:
                cleanup_process(process, failure)
                timeout_failure = VerificationError(f"{operation} timed out; see {log_file}")
                for note in getattr(failure, "__notes__", ()):
                    timeout_failure.add_note(note)
                raise timeout_failure from failure
            except BaseException as failure:
                cleanup_process(process, failure)
                raise
            if code:
                failure = VerificationError(f"{operation} failed with exit {code}; see {log_file}")
                cleanup_process(process, failure)
                if getattr(failure, "__notes__", None):
                    raise failure
            return code


def run_phase(name, command, log_directory, environment, timeout, cwd=ROOT):
    log_file = log_directory / f"{name}.log"
    try:
        return_code = run_process(command, log_file, environment, timeout, cwd, operation=name)
    except OSError as failure:
        raise VerificationError(f"{name} could not start; see {log_file}") from failure
    if return_code != 0:
        raise VerificationError(f"{name} failed with exit {return_code}; see {log_file}")
    print(f"PASS {name}: {log_file}", flush=True)


def _git_output(root, *arguments):
    try:
        output = subprocess.check_output(
            ["git", "-C", str(root), *arguments], stderr=subprocess.PIPE)
    except (OSError, subprocess.CalledProcessError) as failure:
        raise VerificationError("could not inspect the clean root-build source") from failure
    return output.decode("utf-8", errors="surrogateescape")


def validate_build_source_scope(changed_paths, untracked_paths):
    unexpected_changes = set(changed_paths) - BUILD_INDEPENDENT_PATHS
    if unexpected_changes:
        raise VerificationError(
            "root package cannot use a clean source copy while build inputs are modified")
    if any(not path.startswith(LOCAL_ONLY_UNTRACKED_PREFIXES) for path in untracked_paths):
        raise VerificationError(
            "root package cannot use a clean source copy with untracked build inputs")


def default_runtime_environment(environment):
    return {
        name: value for name, value in environment.items()
        if not name.startswith("ETCD_HBASE_") or name in BUILD_ENVIRONMENT_VARIABLES
    }


def verification_phases(mode):
    if mode == "local":
        return LOCAL_MODE_PHASES
    if mode == "full":
        return FULL_MODE_PHASES
    raise VerificationError("verification mode is invalid")


def unrun_phases(mode):
    return tuple(sorted(FULL_MODE_PHASES - verification_phases(mode)))


def current_build_revision(root=ROOT):
    changed_paths = _git_output(root, "diff", "HEAD", "--name-only", "-z").split("\0")
    untracked_paths = _git_output(
        root, "ls-files", "--others", "--exclude-standard", "-z").split("\0")
    validate_build_source_scope(
        (path for path in changed_paths if path),
        (path for path in untracked_paths if path))
    return _git_output(root, "rev-parse", "HEAD").strip()


def _share_j09_build_state(build_source):
    original_state = ROOT / ".artifacts/m0/j09"
    repository = original_state / "maven-repository"
    lock_file = original_state / "m0.lock"
    if not repository.is_dir() or not lock_file.is_file():
        raise VerificationError("J09 dependency cache is not prepared for the isolated root build")
    local_state = build_source / ".artifacts/m0/j09"
    local_state.mkdir(parents=True)
    (local_state / "maven-repository").symlink_to(repository.resolve(), target_is_directory=True)
    (local_state / "m0.lock").symlink_to(lock_file.resolve())


def prepare_clean_build_source(build_source, log_directory, environment, timeout):
    revision = current_build_revision()
    clone_log = log_directory / "clean-build-source-clone.log"
    if run_process(["git", "clone", "--shared", "--quiet", "--no-checkout",
                    str(ROOT), str(build_source)], clone_log, environment, timeout, ROOT,
                   "clean root-build source clone"):
        raise VerificationError(f"clean root-build source clone failed; see {clone_log}")
    checkout_log = log_directory / "clean-build-source-checkout.log"
    if run_process(["git", "-C", str(build_source), "checkout", "--quiet", "--detach", revision],
                   checkout_log, environment, timeout, ROOT, "clean root-build source checkout"):
        raise VerificationError(f"clean root-build source checkout failed; see {checkout_log}")
    if _git_output(build_source, "status", "--porcelain", "--untracked-files=no"):
        raise VerificationError("root-build source copy is not clean")
    if current_build_revision() != revision:
        raise VerificationError("root-build source revision changed while preparing its clean copy")
    _share_j09_build_state(build_source)


def discard_clean_build_source(build_source):
    local_state = build_source / ".artifacts/m0/j09"
    for name in ("maven-repository", "m0.lock"):
        link = local_state / name
        if link.is_symlink():
            link.unlink()
    if build_source.exists():
        shutil.rmtree(build_source)


def _artifact_field(value, field):
    if not isinstance(value, dict) or field not in value:
        raise VerificationError(f"pinned release evidence is missing {field}")
    return value[field]


def verify_release_artifact(directory):
    artifact = json.loads((directory / "artifact.json").read_text(encoding="utf-8"))
    run = json.loads((directory / "run.json").read_text(encoding="utf-8"))
    jobs = json.loads((directory / "jobs.json").read_text(encoding="utf-8"))
    pull_request = json.loads((directory / "pull-request.json").read_text(encoding="utf-8"))
    check_run = json.loads((directory / "check-run.json").read_text(encoding="utf-8"))
    verify_release_metadata(artifact, run, jobs, pull_request, check_run)
    archive = directory / "artifact.zip"
    if not archive.is_file() or archive.stat().st_size == 0:
        raise VerificationError("pinned J59.1 artifact archive is missing or empty")
    actual_digest = verify_release_archive_digest(archive)
    verify_safe_archive(archive)
    print(f"PASS pinned J59.1 artifact: id={EXPECTED_ARTIFACT['id']} sha256={actual_digest}",
          flush=True)


def verify_release_archive_digest(archive):
    expected_digest = EXPECTED_ARTIFACT["digest"].removeprefix("sha256:")
    with archive.open("rb") as stream:
        actual_digest = hashlib.file_digest(stream, "sha256").hexdigest()
    if actual_digest != expected_digest:
        raise VerificationError("pinned J59.1 artifact archive digest does not match GitHub metadata")
    return actual_digest


def verify_release_metadata(artifact, run, jobs, pull_request, check_run):
    if not isinstance(jobs, list):
        raise VerificationError("pinned J59.1 jobs metadata is invalid")
    workflow_run = _artifact_field(artifact, "workflow_run")
    identity = {
        "id": _artifact_field(artifact, "id"),
        "name": _artifact_field(artifact, "name"),
        "digest": _artifact_field(artifact, "digest"),
        "run_id": _artifact_field(workflow_run, "id"),
        "head_sha": _artifact_field(workflow_run, "head_sha"),
    }
    if identity != {key: value for key, value in EXPECTED_ARTIFACT.items()
                    if key in identity}:
        raise VerificationError("release artifact identity differs from the pinned J59.1 evidence")
    if _artifact_field(artifact, "expired") is not False:
        raise VerificationError("pinned J59.1 artifact is expired or has invalid expiry metadata")
    verify_release_run(run)
    verify_release_pull_request(run, pull_request)
    verify_release_check(run, jobs, check_run)


def verify_release_run(run):
    if (_artifact_field(run, "id") != EXPECTED_ARTIFACT["run_id"]
            or _artifact_field(run, "run_attempt") != EXPECTED_ARTIFACT["run_attempt"]
            or _artifact_field(run, "head_sha") != EXPECTED_ARTIFACT["head_sha"]
            or _artifact_field(run, "head_branch") != EXPECTED_PULL_REQUEST["head_ref"]
            or _artifact_field(run, "event") != "pull_request"
            or _artifact_field(run, "status") != "completed"
            or _artifact_field(run, "conclusion") != "success"):
        raise VerificationError("pinned J59.1 workflow run is not successful on the expected head")
    repository = _artifact_field(run, "repository")
    if _artifact_field(repository, "full_name") != EXPECTED_REPOSITORY:
        raise VerificationError("pinned J59.1 workflow run belongs to a different repository")


def verify_release_pull_request(run, pull_request):
    head = _artifact_field(pull_request, "head")
    base = _artifact_field(pull_request, "base")
    head_repository = _artifact_field(head, "repo")
    base_repository = _artifact_field(base, "repo")
    identity = {
        "number": _artifact_field(pull_request, "number"),
        "head_ref": _artifact_field(head, "ref"),
        "head_repository": _artifact_field(head_repository, "full_name"),
        "base_ref": _artifact_field(base, "ref"),
        "base_repository": _artifact_field(base_repository, "full_name"),
    }
    if identity != {key: value for key, value in EXPECTED_PULL_REQUEST.items()
                    if key != "head_sha"}:
        raise VerificationError("pinned J59.1 pull request identity differs from #93")
    if (_artifact_field(run, "head_sha") != EXPECTED_PULL_REQUEST["head_sha"]
            or _artifact_field(run, "head_branch") != identity["head_ref"]):
        raise VerificationError("pinned J59.1 workflow run does not match PR #93 head")
    verify_release_pr_associations(run, "workflow run")


def verify_release_pr_associations(metadata, source):
    pull_requests = _artifact_field(metadata, "pull_requests")
    if not isinstance(pull_requests, list):
        raise VerificationError(f"pinned J59.1 {source} pull request metadata is invalid")
    if not pull_requests:
        return
    matching_pull_requests = [item for item in pull_requests
                              if isinstance(item, dict)
                              and item.get("number") == EXPECTED_PULL_REQUEST["number"]]
    if not matching_pull_requests:
        raise VerificationError(f"pinned J59.1 {source} is not bound to PR #93")
    for item in matching_pull_requests:
        head = item.get("head")
        if isinstance(head, dict) and head.get("sha") not in (None, EXPECTED_PULL_REQUEST["head_sha"]):
            raise VerificationError(f"pinned J59.1 {source} has a conflicting PR #93 head")
        base = item.get("base")
        if isinstance(base, dict) and base.get("ref") not in (None, EXPECTED_PULL_REQUEST["base_ref"]):
            raise VerificationError(f"pinned J59.1 {source} has a conflicting PR #93 base")


def verify_release_check(run, jobs, check_run):
    check_identity = {
        "id": _artifact_field(check_run, "id"),
        "name": _artifact_field(check_run, "name"),
        "head_sha": _artifact_field(check_run, "head_sha"),
    }
    expected_check = {
        "id": EXPECTED_ARTIFACT["check_run_id"],
        "name": EXPECTED_ARTIFACT["check_name"],
        "head_sha": EXPECTED_ARTIFACT["head_sha"],
    }
    if (check_identity != expected_check
            or _artifact_field(check_run, "status") != "completed"
            or _artifact_field(check_run, "conclusion") != "success"):
        raise VerificationError("pinned J59.1 check run identity or result differs")
    verify_release_pr_associations(check_run, "check run")
    if (_artifact_field(check_run, "head_sha") != _artifact_field(run, "head_sha")):
        raise VerificationError("pinned J59.1 check run does not match workflow run head")
    check_jobs = [job for job in jobs if isinstance(job, dict)
                  and job.get("name") == EXPECTED_ARTIFACT["check_name"]]
    if len(check_jobs) != 1 or check_jobs[0].get("conclusion") != "success":
        raise VerificationError("pinned J59.1 package and image check is missing or unsuccessful")
    job = check_jobs[0]
    if (_artifact_field(job, "run_id") != EXPECTED_ARTIFACT["run_id"]
            or _artifact_field(job, "head_sha") != EXPECTED_ARTIFACT["head_sha"]
            or _artifact_field(job, "check_run_url") != EXPECTED_CHECK_RUN_URL):
        raise VerificationError("pinned J59.1 package and image job does not match its check run")


def verify_safe_archive(archive_path):
    try:
        with zipfile.ZipFile(archive_path) as archive:
            names = archive.namelist()
            if not names or len(names) != len(set(names)):
                raise VerificationError("release artifact archive is empty or contains duplicate paths")
            for name in names:
                verify_archive_entry_path(name)
            corrupt = archive.testzip()
            if corrupt is not None:
                raise VerificationError("release artifact archive contains a corrupt entry")
    except (OSError, zipfile.BadZipFile) as failure:
        raise VerificationError("release artifact is not a readable ZIP archive") from failure


def verify_archive_entry_path(name):
    path = PurePosixPath(name)
    if path.is_absolute() or ".." in path.parts or "\\" in name:
        raise VerificationError("release artifact archive contains an unsafe path")


def _is_sensitive_fixture(path):
    normalized = path.lower()
    parts = set(PurePosixPath(normalized).parts)
    fixture_parts = {"testkit", "tests", "fixtures", "test-fixtures"}
    sensitive_suffixes = {".key", ".keytab", ".jks", ".p12", ".pfx", ".secret",
                          ".credentials", ".fixture"}
    filename = PurePosixPath(normalized).name
    return (bool(parts & fixture_parts)
            or filename.endswith(tuple(sensitive_suffixes))
            or any(marker in filename for marker in (
                "test-account", "test-user", "test-principal", "test-credentials",
                "test-secret", "test-key", "test-sasl", "fixture-account",
                "fixture-user", "fixture-principal", "fixture-credentials",
                "fixture-secret", "fixture-key", "fixture-sasl")))


def _verify_provider_descriptor(archive, jar_path):
    descriptors = [name for name in archive.namelist() if name == PROVIDER_SERVICE]
    if jar_path.name.startswith("server-"):
        if len(descriptors) != 1:
            raise VerificationError("default server JAR is missing its built-in provider descriptor")
        providers = [line.partition("#")[0].strip()
                     for line in archive.read(PROVIDER_SERVICE).decode("utf-8").splitlines()]
        if set(providers) != BUILTIN_PROVIDERS or len(providers) != len(BUILTIN_PROVIDERS):
            raise VerificationError("default provider descriptor contains a non-built-in provider")
        return
    if descriptors:
        raise VerificationError("default runtime dependency unexpectedly registers a provider")


def verify_default_runtime(runtime):
    manifest = json.loads((runtime / "runtime-dependencies.json").read_text(encoding="utf-8"))
    modules = set(manifest.get("project_modules", []))
    if modules != RUNTIME_MODULES or manifest.get("formal_release") is not False:
        raise VerificationError("default runtime manifest has an unexpected module or release set")
    classpath = (runtime / "classpath.txt").read_text(encoding="utf-8").strip()
    entries = classpath.split(os.pathsep)
    jars = sorted((runtime / "lib").glob("*.jar"))
    jar_names = {jar.name for jar in jars}
    if not entries or len(entries) != len(set(entries)) or len(jars) != len(entries):
        raise VerificationError("default runtime classpath and JAR inventory differ")
    if {Path(entry).name for entry in entries} != jar_names:
        raise VerificationError("default runtime classpath references an unexpected JAR")
    namespace = {"m": "http://maven.apache.org/POM/4.0.0"}
    version = ET.parse(ROOT / "pom.xml").getroot().findtext("m:version", "", namespace)
    expected_project_jars = {f"{module}-{version}.jar" for module in RUNTIME_MODULES}
    if not expected_project_jars.issubset(jar_names):
        raise VerificationError("default runtime is missing a project module JAR")
    verify_runtime_paths(runtime)

    for jar_path in jars:
        test_artifact = re.search(
            r"(?:^|-)(?:test|tests|testing|testkit|junit|mockito|minikdc)(?:-|\.|$)",
            jar_path.name.lower())
        if (test_artifact or "minimal-provider" in jar_path.name.lower()
                or "examples" in jar_path.name.lower()):
            raise VerificationError("default runtime includes an example or test dependency JAR")
        verify_runtime_jar(jar_path)
    print(f"PASS default runtime inventory: {len(jars)} runtime JARs; no example or test fixture",
          flush=True)


def verify_runtime_paths(runtime):
    for path in runtime.rglob("*"):
        relative_path = path.relative_to(runtime).as_posix()
        if path.is_symlink():
            raise VerificationError("default runtime contains a symbolic link")
        if ("minimal-provider" in relative_path.lower()
                or "examples/extensions" in relative_path.lower()
                or _is_sensitive_fixture(relative_path)):
            raise VerificationError("default runtime path contains an example or test fixture")


def verify_runtime_jar(jar_path):
    try:
        with zipfile.ZipFile(jar_path) as archive:
            verify_runtime_jar_entries(archive)
            _verify_provider_descriptor(archive, jar_path)
            verify_sasl_service_descriptors(archive)
    except (OSError, zipfile.BadZipFile, UnicodeDecodeError) as failure:
        raise VerificationError("default runtime contains an unreadable JAR") from failure


def verify_runtime_jar_entries(archive):
    if archive.testzip() is not None:
        raise VerificationError("default runtime contains a corrupt JAR")
    for name in archive.namelist():
        if ("io/etcdhbase/example/" in name or "io/etcdhbase/examples/" in name
                or _is_sensitive_fixture(name) or is_test_sasl_class(name)):
            raise VerificationError("default runtime contains an extension or test fixture")


def is_test_sasl_class(path):
    filename = PurePosixPath(path).name
    return bool(re.search(r"(?:test|fixture).*sasl.*(?:provider|factory).*\.class$",
                          filename, re.IGNORECASE))


def verify_root_reactor_boundary():
    namespace = {"m": "http://maven.apache.org/POM/4.0.0"}
    root_pom = ET.parse(ROOT / "pom.xml").getroot()
    modules = {module.text for module in root_pom.findall("m:modules/m:module", namespace)}
    if "examples/extensions/minimal-provider" in modules:
        raise VerificationError("root Maven reactor includes the independent example extension")
    project_poms = [ROOT / "pom.xml", *(ROOT / module / "pom.xml" for module in modules)]
    for pom_path in project_poms:
        project_pom = ET.parse(pom_path).getroot()
        artifact_ids = [item.text for item in project_pom.findall(".//m:artifactId", namespace)]
        if "minimal-provider" in artifact_ids:
            raise VerificationError("root Maven project depends on the independent example extension")


def verify_sasl_service_descriptors(archive):
    for name in archive.namelist():
        if name.startswith("META-INF/services/") and "sasl" in name.lower():
            contents = archive.read(name).decode("utf-8").splitlines()
            providers = [line.partition("#")[0].strip() for line in contents]
            if any(re.search(r"test|fixture|example", provider, re.IGNORECASE)
                   for provider in providers if provider):
                raise VerificationError("default runtime registers a test SASL provider")


def _write_probe_source(source):
    source.parent.mkdir(parents=True)
    source.write_text(
        "package io.etcdhbase.server;\n"
        "import java.util.Set;\n"
        "import io.etcdhbase.spi.identity.BackendIdentityProviderFactory.Capability;\n"
        "public final class J58ProviderStartupProbe {\n"
        "  private static Set<Capability> requiredProviderCapabilities() {\n"
        "    return Set.of(Capability.AUTHENTICATE, Capability.BORROW, Capability.RETIRE,\n"
        "        Capability.CLOSE, Capability.DRAIN, Capability.CONNECTION_FACTORY);\n"
        "  }\n"
        "  public static void main(String[] arguments) throws Exception {\n"
        "    if (arguments.length == 1 && arguments[0].equals(\"default\")) {\n"
        "      var factories = BackendIdentityProviderFactories.discover();\n"
        "      factories.require(\"dev-no-auth\", requiredProviderCapabilities());\n"
        "      System.out.println(\"J58_DEFAULT_PROVIDER_SELECTED=dev-no-auth\");\n"
        "      return;\n"
        "    }\n"
        "    // DEV_NO_AUTH correctly permits only dev-no-auth; test external selection before config load.\n"
        "    if (arguments.length == 2 && arguments[0].equals(\"select\")) {\n"
        "      try {\n"
        "        BackendIdentityProviderFactories.discover().require(arguments[1],\n"
        "            requiredProviderCapabilities());\n"
        "        System.out.println(\"J58_PROVIDER_SELECTED=\" + arguments[1]);\n"
        "      } catch (RuntimeException failure) {\n"
        "        System.err.println(\"J58_PROVIDER_STARTUP_ERROR=\" + failure.getMessage());\n"
        "        System.exit(1);\n"
        "      }\n"
        "      return;\n"
        "    }\n"
        "    throw new IllegalArgumentException(\"unsupported probe arguments\");\n"
        "  }\n"
        "}\n",
        encoding="utf-8")


def _runtime_classpath(runtime):
    entries = (runtime / "classpath.txt").read_text(encoding="utf-8").strip().split(os.pathsep)
    if not entries or any(not entry for entry in entries):
        raise VerificationError("default runtime classpath is empty or malformed")
    return [str((runtime / entry).resolve()) for entry in entries]


def compile_startup_probe(runtime, output, environment, timeout):
    java_home = Path(environment["ETCD_HBASE_JDK21_HOME"]).resolve()
    source = output / "probe-source/io/etcdhbase/server/J58ProviderStartupProbe.java"
    classes = output / "probe-classes"
    classes.mkdir()
    _write_probe_source(source)
    classpath = os.pathsep.join(_runtime_classpath(runtime))
    run_phase("compile-startup-probe",
              [str(java_home / "bin/javac"), "-cp", classpath, "-d", str(classes), str(source)],
              output, environment, timeout)
    return classes


def run_provider_selection_probe(runtime, probe_classes, extra_jars, output, environment,
                                 timeout, provider_id, expected_error, case_name):
    classpath = [str(probe_classes), *_runtime_classpath(runtime),
                 *(str(path.resolve()) for path in extra_jars)]
    log_file = output / f"{case_name}.log"
    command = [str(Path(environment["ETCD_HBASE_JDK21_HOME"]) / "bin/java"), "-cp",
               os.pathsep.join(classpath), "io.etcdhbase.server.J58ProviderStartupProbe",
               "select", provider_id]
    return_code = run_process(command, log_file, environment, timeout, runtime)
    output_text = log_file.read_text(encoding="utf-8")
    if not startup_error_matches(return_code, output_text, expected_error):
        raise VerificationError(f"{case_name} did not return its expected startup error; see {log_file}")
    if "J58_STARTUP_PROBE_UNEXPECTED_SUCCESS" in output_text:
        raise VerificationError(f"{case_name} unexpectedly started the selected provider")
    print(f"PASS {case_name}: {expected_error}", flush=True)


def startup_error_matches(returncode, output_text, expected_error):
    return returncode != 0 and (
        "J58_PROVIDER_STARTUP_ERROR=" + expected_error) in output_text


def verify_default_provider_selection(runtime, probe_classes, extension_jars, output,
                                      environment, timeout):
    classpath = [str(probe_classes), *_runtime_classpath(runtime),
                 *(str(path.resolve()) for path in extension_jars)]
    command = [str(Path(environment["ETCD_HBASE_JDK21_HOME"]) / "bin/java"), "-cp",
               os.pathsep.join(classpath), "io.etcdhbase.server.J58ProviderStartupProbe",
               "default"]
    log_file = output / ("default-provider-with-extension.log" if extension_jars
                         else "default-provider-without-extension.log")
    return_code = run_process(command, log_file, environment, timeout, runtime)
    output_text = log_file.read_text(encoding="utf-8")
    expected = "J58_DEFAULT_PROVIDER_SELECTED=dev-no-auth"
    if return_code != 0 or expected not in output_text:
        raise VerificationError(f"default provider selection failed; see {log_file}")
    print(f"PASS default provider selection: {log_file}", flush=True)


def _build_duplicate_factory(output, runtime, environment, timeout):
    source = output / "duplicate-source/io/etcdhbase/j58/DuplicateMinimalProviderFactory.java"
    source.parent.mkdir(parents=True)
    source.write_text(
        "package io.etcdhbase.j58;\n"
        "import io.etcdhbase.spi.identity.BackendIdentityProviderFactory;\n"
        "import java.util.Set;\n"
        "public final class DuplicateMinimalProviderFactory implements BackendIdentityProviderFactory {\n"
        "  public String providerId() { return \"minimal-example\"; }\n"
        "  public Set<Capability> capabilities() { return Set.of(Capability.AUTHENTICATE); }\n"
        "  public io.etcdhbase.spi.identity.BackendIdentityProvider create(ProviderContext context) {\n"
        "    throw new UnsupportedOperationException(\"duplicate fixture must not be created\");\n"
        "  }\n"
        "}\n",
        encoding="utf-8")
    classes = output / "duplicate-classes"
    classes.mkdir()
    spi_jar = next((runtime / "lib").glob("spi-*.jar"), None)
    if spi_jar is None:
        raise VerificationError("default runtime SPI JAR is missing")
    run_phase("compile-duplicate-fixture",
              [str(Path(environment["ETCD_HBASE_JDK21_HOME"]) / "bin/javac"),
               "-cp", str(spi_jar), "-d", str(classes), str(source)],
              output, environment, timeout)
    jar_path = output / "duplicate-provider.jar"
    class_file = classes / "io/etcdhbase/j58/DuplicateMinimalProviderFactory.class"
    with zipfile.ZipFile(jar_path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.write(class_file, "io/etcdhbase/j58/DuplicateMinimalProviderFactory.class")
        archive.writestr(PROVIDER_SERVICE, "io.etcdhbase.j58.DuplicateMinimalProviderFactory\n")
    return jar_path


def verify_explicit_provider_errors(runtime, extension_jar, output, environment, timeout):
    probe_classes = compile_startup_probe(runtime, output, environment, timeout)
    verify_default_provider_selection(runtime, probe_classes, [], output, environment, timeout)
    verify_default_provider_selection(runtime, probe_classes, [extension_jar], output,
                                      environment, timeout)
    missing_message = "backend identity provider factory is not available: minimal-example"
    run_provider_selection_probe(runtime, probe_classes, [], output, environment, timeout,
                                 "minimal-example", missing_message,
                                 "explicit-missing-provider")
    duplicate_jar = _build_duplicate_factory(output, runtime, environment, timeout)
    duplicate_message = "duplicate backend identity provider factory ID: minimal-example"
    run_provider_selection_probe(runtime, probe_classes, [extension_jar, duplicate_jar], output,
                                 environment, timeout, "minimal-example", duplicate_message,
                                 "explicit-duplicate-provider")
    incompatible_message = (
        "backend identity provider factory lacks required capabilities: minimal-example")
    run_provider_selection_probe(runtime, probe_classes, [extension_jar], output, environment,
                                 timeout, "minimal-example", incompatible_message,
                                 "explicit-incompatible-provider")


def _find_extension_jar():
    jar = ROOT / "examples/extensions/minimal-provider/target/minimal-provider-0.1.0-SNAPSHOT.jar"
    if not jar.is_file() or jar.stat().st_size == 0:
        raise VerificationError("independent J58 example build did not produce its provider JAR")
    return jar


@dataclass(frozen=True)
class RunContext:
    mode: str
    timeout: int
    work: Path
    logs: Path
    temporary: Path
    environment: dict
    runtime_environment: dict
    event: Path | None


def prepare_run_context(args):
    jdk_home = os.environ.get("ETCD_HBASE_JDK21_HOME")
    if not jdk_home or not (Path(jdk_home) / "bin/java").is_file():
        raise VerificationError("set ETCD_HBASE_JDK21_HOME to the locked Java 21 installation")
    if args.mode != "full" and args.release_artifact_dir is not None:
        raise VerificationError("release artifact verification requires full mode")
    artifact_root = args.artifact_root.resolve()
    artifact_root.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="run-", dir=artifact_root))
    logs = work / "logs"
    logs.mkdir()
    temporary = work / "tmp"
    temporary.mkdir()
    environment = os.environ.copy()
    environment["PYTHONDONTWRITEBYTECODE"] = "1"
    environment["ETCD_HBASE_JDK21_HOME"] = str(Path(jdk_home).resolve())
    environment["TMPDIR"] = str(temporary)
    event = _copy_github_event(environment, temporary)
    if args.mode == "local":
        environment["MAVEN_ARGS"] = "-o"
    else:
        environment.pop("MAVEN_ARGS", None)
    runtime_environment = default_runtime_environment(environment)
    runtime_environment.pop("MAVEN_ARGS", None)
    return RunContext(args.mode, args.timeout, work, logs, temporary, environment,
                      runtime_environment, event)


def build_default_runtime(context):
    verify_root_reactor_boundary()
    reproducible = context.work / "reproducible"
    runtime = context.work / "runtime"
    build_source = context.work / "clean-build-source"
    succeeded = False
    try:
        prepare_clean_build_source(build_source, context.logs, context.environment, context.timeout)
        run_phase("default-root-package",
                  [sys.executable, str(build_source / "scripts/verify/j09-locked.py"),
                   sys.executable, str(build_source / "scripts/verify/maven-reproducible-build.py"),
                   "--phase", "install", "--artifact-only", "--output", str(reproducible)],
                  context.logs, _clean_build_environment(context), context.timeout, cwd=build_source)
        run_phase("stage-default-runtime",
                  [sys.executable, str(build_source / "scripts/verify/j09-locked.py"),
                   sys.executable, str(build_source / "scripts/verify/package-runtime.py"),
                   "--verification", str(reproducible / "summary.json"), "--output", str(runtime)],
                  context.logs, _clean_build_environment(context), context.timeout, cwd=build_source)
        succeeded = True
    finally:
        if succeeded:
            discard_clean_build_source(build_source)
    return runtime


def _clean_build_environment(context):
    environment = context.environment.copy()
    if context.event is not None:
        environment["GITHUB_EVENT_PATH"] = str(context.event)
    return environment


def _copy_github_event(environment, temporary):
    event_path = environment.get("GITHUB_EVENT_PATH")
    if not event_path:
        return None
    event = temporary / "github-event.json"
    shutil.copyfile(event_path, event)
    environment["GITHUB_EVENT_PATH"] = str(event)
    return event


def verify_candidate(context, release_artifact_dir):
    phases = verification_phases(context.mode)
    if release_artifact_dir is not None:
        verify_release_artifact(release_artifact_dir.resolve())
    run_phase("dependency-preparation",
              [sys.executable, str(ROOT / "scripts/verify/j09-locked.py"),
               sys.executable, str(ROOT / "scripts/dev/prepare-maven-dependencies.py")],
              context.logs, context.environment, context.timeout)
    extension_jar = None
    if "independent-extension-tck" in phases:
        run_phase("independent-extension-tck",
                  [sys.executable, str(ROOT / "scripts/verify/j58-example.py"),
                   "--artifact-root", str(context.work / "extension"),
                   "--timeout", str(context.timeout)],
                  context.logs, context.environment, context.timeout)
        extension_jar = _find_extension_jar()
    runtime = build_default_runtime(context)
    verify_default_runtime(runtime)
    print("PASS default-runtime-inventory", flush=True)
    if "default-runtime-startup" in phases:
        run_phase("default-runtime-startup",
                  [sys.executable, str(ROOT / "scripts/verify/packaged-runtime.py"),
                   "--runtime", str(runtime), "--output", str(context.work / "packaged-runtime")],
                  context.logs, context.runtime_environment, context.timeout)
    if "explicit-provider-errors" in phases:
        if extension_jar is None:
            raise VerificationError("full mode requires a verified independent extension JAR")
        verify_explicit_provider_errors(runtime, extension_jar, context.logs,
                                        context.runtime_environment, context.timeout)


def report_success(mode):
    if mode == "local":
        print("NOT RUN (requires --mode full): " + ", ".join(unrun_phases(mode)), flush=True)
        print("J58.5 local package checks passed; full mode remains unverified", flush=True)
    else:
        print("J58.5 default runtime isolation verification passed", flush=True)


def run(args):
    context = prepare_run_context(args)
    succeeded = False
    print(f"J58.5 isolated logs: {context.logs}", flush=True)
    try:
        verify_candidate(context, args.release_artifact_dir)
        report_success(context.mode)
        succeeded = True
        return 0
    except (OSError, KeyError, ValueError, json.JSONDecodeError,
            ET.ParseError, zipfile.BadZipFile) as failure:
        print(f"J58.5 verification failed: {failure}", file=sys.stderr, flush=True)
        for note in getattr(failure, "__notes__", ()):
            print(note, file=sys.stderr, flush=True)
        print(f"J58.5 diagnostic logs: {context.logs}", file=sys.stderr, flush=True)
        return 1
    finally:
        if succeeded and context.temporary.exists():
            shutil.rmtree(context.temporary)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact-root", type=Path,
                        default=ROOT / ".artifacts/m5/j58-default-isolation")
    parser.add_argument("--release-artifact-dir", type=Path,
                        help="directory containing artifact/run/jobs/PR/check-run metadata and artifact.zip")
    parser.add_argument("--mode", choices=("local", "full"), default="local",
                        help="local runs offline package checks; full also runs extension and runtime probes")
    parser.add_argument("--timeout", type=int, default=5400)
    args = parser.parse_args()
    if args.timeout < 1:
        parser.error("--timeout must be positive")
    try:
        raise SystemExit(run(args))
    except (OSError, ValueError) as failure:
        raise SystemExit(f"J58.5 verification could not start: {failure}") from None


if __name__ == "__main__":
    main()
