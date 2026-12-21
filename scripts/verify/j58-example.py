#!/usr/bin/env python3
"""Build and verify the minimal provider outside the Maven reactor."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET
import zipfile
from build_process import stop_group, termination_is_exception

ROOT = Path(__file__).resolve().parents[2]
PROVIDER = ROOT / "examples/extensions/minimal-provider"
CONSUMER = PROVIDER / "consumer"
SERVICE_PATH = "META-INF/services/io.etcdhbase.spi.identity.BackendIdentityProviderFactory"
FACTORY_CLASS = "io.etcdhbase.example.minimal.MinimalProviderFactory"
EXPECTED_TEST = "packagedProviderLoadsInForkedJvmAndPassesTckWithSecureHBase"
SUCCESS_MARKER = "J58_EXAMPLE_TCK_AND_SECURE_HBASE_PASSED"
EXPECTED_VERSION = "0.1.0-SNAPSHOT"


class VerificationError(RuntimeError):
    pass


def stop_phase_group(process, failure):
    try:
        stop_group(process)
    except Exception as cleanup_failure:
        # Cleanup diagnostics must not replace the phase failure or cancellation.
        failure.add_note(f"process group cleanup failed: {cleanup_failure}; isolated repository retained")


def run_phase(name, command, log_directory, environment, timeout):
    log_file = log_directory / f"{name}.log"
    displayed = " ".join(command)
    with termination_is_exception(), log_file.open("w", encoding="utf-8") as output:
        output.write(f"COMMAND: {displayed}\n")
        output.flush()
        process = subprocess.Popen(command, cwd=ROOT, env=environment, stdout=output,
                                   stderr=subprocess.STDOUT, start_new_session=True)
        try:
            returncode = process.wait(timeout=timeout)
        except BaseException as failure:
            stop_phase_group(process, failure)
            if isinstance(failure, subprocess.TimeoutExpired):
                timeout_failure = VerificationError(f"{name} timed out; see {log_file}")
                for note in getattr(failure, "__notes__", ()):
                    timeout_failure.add_note(note)
                raise timeout_failure from failure
            raise
        if returncode != 0:
            failure = VerificationError(f"{name} failed with exit {returncode}; see {log_file}")
            stop_phase_group(process, failure)
            raise failure
    print(f"PASS {name}: {log_file}", flush=True)


def verify_provider_jar(jar_path):
    if not jar_path.is_file() or jar_path.stat().st_size == 0:
        raise VerificationError("independent provider build produced no non-empty jar")
    try:
        with zipfile.ZipFile(jar_path) as archive:
            service_entries = [entry for entry in archive.infolist()
                               if entry.filename == SERVICE_PATH]
            if len(service_entries) != 1:
                raise VerificationError("provider jar must contain exactly one service descriptor")
            descriptor = archive.read(service_entries[0]).decode("utf-8").splitlines()
            providers = [line.partition("#")[0].strip() for line in descriptor]
            providers = [provider for provider in providers if provider]
            if providers != [FACTORY_CLASS]:
                raise VerificationError("provider jar descriptor has missing or duplicate providers")
            if archive.testzip() is not None:
                raise VerificationError("provider jar contains a corrupt entry")
            properties_path = (
                "META-INF/maven/io.etcdhbase.examples/minimal-provider/pom.properties")
            properties = archive.read(properties_path).decode("utf-8")
            if f"version={EXPECTED_VERSION}" not in properties.splitlines():
                raise VerificationError("provider jar version differs from the local candidate")
    except (OSError, KeyError, zipfile.BadZipFile, UnicodeDecodeError) as failure:
        raise VerificationError("provider jar cannot be read as a valid archive") from failure
    digest = hashlib.sha256(jar_path.read_bytes()).hexdigest()
    print(f"PASS provider jar: sha256={digest}", flush=True)
    return digest


def verify_surefire_report(report_directory, expected_digest):
    reports = list(report_directory.glob("TEST-*.xml"))
    if len(reports) != 1:
        raise VerificationError("consumer must produce exactly one Surefire XML report")
    root = ET.parse(reports[0]).getroot()
    tests = int(root.attrib.get("tests", "0"))
    failures = int(root.attrib.get("failures", "0"))
    errors = int(root.attrib.get("errors", "0"))
    skipped = int(root.attrib.get("skipped", "0"))
    cases = [case for case in root.iter("testcase")
             if case.attrib.get("name") == EXPECTED_TEST]
    if tests < 1 or failures or errors or skipped or len(cases) != 1:
        raise VerificationError("consumer TCK report is empty, skipped, failed, or unexpected")
    output = "\n".join(item.text or "" for item in root.iter("system-out"))
    if SUCCESS_MARKER not in output:
        raise VerificationError("consumer did not complete the shared TCK and secure HBase scenario")
    if f"J58_PROVIDER_JAR_SHA256={expected_digest}" not in output:
        raise VerificationError("forked test JVM loaded a jar with a different digest")
    print("PASS consumer report: 1 forked integration test, 0 skipped", flush=True)


def stage_hbase_fixture_sidecar(repository, source, expected_digest):
    artifact_directory = repository / "io/etcdhbase/hbase" / EXPECTED_VERSION
    test_jar = artifact_directory / f"hbase-{EXPECTED_VERSION}-tests.jar"
    if not test_jar.is_file() or test_jar.stat().st_size == 0:
        raise VerificationError("isolated repository is missing the installed HBase test fixture jar")
    if not source.is_file() or source.stat().st_size == 0:
        raise VerificationError("fixture build did not create the isolated HBase server protobuf")
    actual_digest = hashlib.sha256(source.read_bytes()).hexdigest()
    if actual_digest != expected_digest:
        raise VerificationError("isolated HBase server protobuf differs from the locked artifact")

    destination = artifact_directory / "server-libs/protobuf-java-server.jar"
    destination.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source, destination)
    staged_digest = hashlib.sha256(destination.read_bytes()).hexdigest()
    if staged_digest != expected_digest:
        raise VerificationError("staged HBase server protobuf digest differs from the locked artifact")
    print(f"PASS HBase fixture sidecar: sha256={staged_digest}", flush=True)


def provider_fixture_install_command(mvn, repository):
    return [mvn, "-B", "-ntp", "-pl", "server,hbase,testkit", "-am", "clean", "install",
            "-DskipTests", "-DskipITs", f"-Dmaven.repo.local={repository}"]


def seed_isolated_repository(source, destination):
    source = source.expanduser().resolve(strict=True)
    destination = destination.resolve(strict=False)
    if not source.is_dir():
        raise VerificationError("shared Maven repository is not a directory")
    destination.mkdir(parents=True, exist_ok=True)
    copied = 0
    for path in source.rglob("*"):
        if path.is_symlink() or not path.is_file():
            continue
        relative = path.relative_to(source)
        parts = tuple(part.lower() for part in relative.parts)
        if parts[:2] == ("io", "etcdhbase") or any("snapshot" in part for part in parts):
            continue
        target = destination / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        try:
            os.link(path, target)
        except OSError:
            shutil.copy2(path, target)
        copied += 1
    return copied


def run(args):
    artifact_root = args.artifact_root.resolve()
    artifact_root.mkdir(parents=True, exist_ok=True)
    work_directory = Path(tempfile.mkdtemp(prefix="j58-example-", dir=artifact_root))
    log_directory = work_directory / "logs"
    repository = work_directory / "maven-repository"
    log_directory.mkdir()
    repository.mkdir()
    environment = os.environ.copy()
    environment["ETCD_HBASE_MAVEN_REPOSITORY"] = str(repository)
    environment["PYTHONDONTWRITEBYTECODE"] = "1"
    mvn = str(ROOT / "scripts/dev/mvn21.sh")
    succeeded = False

    print(f"J58.4 isolated logs: {log_directory}", flush=True)
    try:
        shared_repository = Path.home() / ".m2/repository"
        if shared_repository.is_dir():
            seeded = seed_isolated_repository(shared_repository, repository)
            print(f"PASS isolated Maven repository seed: files={seeded}", flush=True)
        elif os.environ.get("MAVEN_CI_OFFLINE", "false") == "true":
            raise VerificationError("offline isolated verification has no restored Maven repository")
        run_phase("dependency-preparation",
                  [sys.executable, str(ROOT / "scripts/dev/prepare-maven-dependencies.py")],
                  log_directory, environment, args.timeout)
        run_phase("install-provider-test-fixtures",
                  provider_fixture_install_command(mvn, repository),
                  log_directory, environment, args.timeout)
        dependency_lock = json.loads((ROOT / "build/dependency-lock.json").read_text())
        stage_hbase_fixture_sidecar(
            repository,
            ROOT / "hbase/target/server-libs/protobuf-java-server.jar",
            dependency_lock["libraries"]["hbaseServerProtobuf"]["sha256"],
        )

        run_phase("package-extension",
                  [mvn, "-B", "-ntp", "-f", str(PROVIDER / "pom.xml"), "clean", "package",
                   f"-Dmaven.repo.local={repository}"],
                  log_directory, environment, args.timeout)
        jar_path = PROVIDER / "target/minimal-provider-0.1.0-SNAPSHOT.jar"
        digest = verify_provider_jar(jar_path)

        run_phase("forked-consumer-tck",
                  [mvn, "-B", "-ntp", "-f", str(CONSUMER / "pom.xml"), "clean", "test",
                   f"-Dmaven.repo.local={repository}", f"-Dj58.extension.jar={jar_path}",
                   f"-Dj58.checkout.root={ROOT}"],
                  log_directory, environment, args.timeout)
        verify_surefire_report(CONSUMER / "target/surefire-reports", digest)
        print(f"J58.4 verified provider SHA-256: {digest}", flush=True)
        print("J58.4 independent provider verification passed", flush=True)
        succeeded = True
        return 0
    except (OSError, ET.ParseError, VerificationError, ValueError) as failure:
        print(f"J58.4 verification failed: {failure}", file=sys.stderr, flush=True)
        for note in getattr(failure, "__notes__", ()):
            print(note, file=sys.stderr, flush=True)
        print(f"J58.4 diagnostic logs: {log_directory}", file=sys.stderr, flush=True)
        return 1
    finally:
        if succeeded:
            shutil.rmtree(repository, ignore_errors=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact-root", type=Path,
                        default=ROOT / ".artifacts/m5/j58-example")
    parser.add_argument("--timeout", type=int, default=5400)
    args = parser.parse_args()
    if args.timeout < 1:
        parser.error("--timeout must be positive")
    raise SystemExit(run(args))


if __name__ == "__main__":
    main()
