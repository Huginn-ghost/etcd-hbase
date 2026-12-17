#!/usr/bin/env python3
"""Run the pinned Java 21 image as non-root, probe loopback RPC, then stop owned resources."""
import argparse
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import time
import uuid
from build_process import run_logged, termination_is_exception
from runtime_probe import await_transport, probe_arguments

ROOT = Path(__file__).resolve().parents[2]
J56_SECRET_DESTINATION = "/run/secrets/j56-test"
J56_SECRET_FIXTURES = {
    "credentials.fixture": b"synthetic credential fixture; not a usable credential\n",
    "tls.crt": b"synthetic certificate fixture; not a valid certificate\n",
    "tls.key": b"synthetic key fixture; not a usable private key\n",
}


class Docker:
    def __init__(self, output):
        self.output = output
        # Do not accidentally run verification against a user-selected remote context.
        self.prefix = ["docker", "--context", "default"]

    def call(self, args, log=None, timeout=30):
        result = subprocess.run([*self.prefix, *args], capture_output=True, timeout=timeout)
        if log:
            # docker info can expose a logged-in username and proxy credentials. Its output
            # is only used to diagnose daemon availability, so never persist the raw details.
            if args == ["info"]:
                content = (b"Docker daemon info succeeded; details withheld.\n" if result.returncode == 0
                           else b"Docker daemon info failed; details withheld.\n")
            else:
                content = result.stdout + result.stderr
            (self.output / log).write_bytes(content)
        if result.returncode:
            raise ValueError("owned Docker verification command failed: " + args[0])
        return result.stdout.decode().strip()

    def cleanup(self, token):
        # Labels are assigned before create/build. Even a timed-out command with
        # an unknown outcome can only leave resources bearing this run's UUID.
        deadline = time.monotonic() + 30
        failures = []
        for kind in ("container", "image"):
            try:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise ValueError("owned Docker cleanup exceeded its total budget")
                identifiers = self.call([kind, "ls", "--quiet", "--all", "--filter", "label=etcd-hbase.m0.verify=" + token], timeout=remaining).splitlines()
                if any(not re.fullmatch(r"(?:sha256:)?[0-9a-f]{12,64}", value) for value in identifiers):
                    raise ValueError("Docker returned an invalid owned resource ID")
                if identifiers:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise ValueError("owned Docker cleanup exceeded its total budget")
                    self.call([kind, "rm", "--force", *identifiers], timeout=remaining)
            except (ValueError, OSError, subprocess.SubprocessError):
                failures.append(kind)
        if failures:
            raise ValueError("owned Docker resources could not be fully released within 30 seconds")


def java_properties(output, lock):
    def property_value(name):
        found = re.search(r"^\s*" + re.escape(name) + r" = ([^\r\n]+)$", output, re.MULTILINE)
        return found.group(1).strip() if found else None
    runtime = property_value("java.runtime.version")
    vendor = property_value("java.vendor")
    if property_value("java.specification.version") != "21" or runtime not in {lock["javaRelease"], lock["javaRelease"] + "-LTS"} or vendor != lock["javaVendor"]:
        raise ValueError("container JVM does not match the locked vendor and patch")
    return {"specification": "21", "runtime": runtime, "vendor": vendor}


def _docker_unavailable_reason(docker):
    if shutil.which("docker") is None:
        return "docker-cli-unavailable"
    try:
        docker.call(["info"], log="docker-info.log", timeout=15)
    except (ValueError, OSError, subprocess.SubprocessError):
        return "default-local-docker-daemon-unavailable"
    return None


def _prepare_image_probe(output):
    lock = json.loads((ROOT / "build/dependency-lock.json").read_text())["runtimeImage"]
    dockerfile = ROOT / "server/src/main/docker/Dockerfile.m0"
    if dockerfile.read_text().splitlines()[0] != "FROM " + lock["reference"] or lock["platform"] != "linux/amd64":
        raise ValueError("runtime Dockerfile and locked platform manifest differ")
    probe_directory = output / "probe"
    probe_directory.mkdir()
    probe_directory.chmod(0o755)
    driver = probe_directory / "m0driver"
    environment = dict(os.environ, CGO_ENABLED="0", GOOS="linux", GOARCH="amd64")
    if run_logged([str(ROOT / "scripts/dev/go-m0.sh"), "build", "-trimpath", "-o", str(driver), "./cmd/m0driver"],
                  output / "go-build.log", ROOT, timeout=300, environment=environment):
        raise ValueError("Linux runtime probe could not be built")
    driver.chmod(0o755)
    return lock, dockerfile, probe_directory


def _append_anonymous_retry_log(log, retry_log):
    if not retry_log.is_file():
        return
    with log.open("ab") as combined, retry_log.open("rb") as retry:
        combined.write(b"\n--- anonymous public registry retry ---\n")
        shutil.copyfileobj(retry, combined)


def _build_image(docker, runtime, lock, dockerfile, image, token):
    command = [*docker.prefix, "build", "--platform", lock["platform"], "--network", "none", "--pull",
               "--force-rm", "--label", "etcd-hbase.m0.verify=" + token, "--file", str(dockerfile),
               "--tag", image, str(runtime)]
    log = docker.output / "docker-build.log"
    deadline = time.monotonic() + 600
    if not run_logged(command, log, ROOT, timeout=600):
        return
    details = log.read_text(errors="replace")
    if not re.search(r"(?m)^.*auth\.docker\.io/token[^\r\n]*\b401 Unauthorized\b", details):
        raise ValueError("runtime image build failed")
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise ValueError("runtime image build failed")
    # The pinned public image does not require credentials. A runner may inherit expired
    # Docker Hub credentials; try once with an empty client config without altering it.
    retry_log = docker.output / "docker-build-anonymous.log"
    with tempfile.TemporaryDirectory(prefix="etcd-hbase-docker-config-") as config:
        environment = dict(os.environ, DOCKER_CONFIG=config)
        try:
            result = run_logged(command, retry_log, ROOT, timeout=remaining, environment=environment)
        finally:
            _append_anonymous_retry_log(log, retry_log)
    if result:
        raise ValueError("runtime image build failed")


def _create_container(docker, image, probe_directory, token, secret_directory=None):
    command = ["create", "--name", "etcd-hbase-m0-" + token,
        "--label", "etcd-hbase.m0.verify=" + token, "--read-only", "--tmpfs", "/tmp:rw,exec,nosuid,size=64m", "--network", "none",
        "--memory", "512m", "--pids-limit", "256", "--cap-drop", "ALL",
        "--security-opt", "no-new-privileges", "--mount", f"type=bind,src={probe_directory},dst=/verify,readonly"]
    if secret_directory is not None:
        command.extend(["--mount", f"type=bind,src={secret_directory},dst={J56_SECRET_DESTINATION},readonly"])
    command.append(image)
    container = docker.call(command)
    if not re.fullmatch(r"[0-9a-f]{64}", container):
        raise ValueError("Docker did not return an owned container ID")
    return container


def _validate_j56_user_and_host(user, host_config):
    if user != "65532:65532":
        raise ValueError("J56 runtime image must use the configured non-root user")
    if not isinstance(host_config, dict):
        raise ValueError("J56 container host configuration is invalid")
    if host_config.get("ReadonlyRootfs") is not True:
        raise ValueError("J56 runtime container root filesystem must be read-only")
    if host_config.get("Memory") != 512 * 1024 * 1024 or host_config.get("PidsLimit") != 256:
        raise ValueError("J56 runtime container resource limits differ from the contract")
    if host_config.get("NetworkMode") != "none":
        raise ValueError("J56 runtime container must have networking disabled")
    if host_config.get("CapDrop") != ["ALL"]:
        raise ValueError("J56 runtime container must drop all Linux capabilities")


def _validate_j56_security_options(host_config):
    security_options = host_config.get("SecurityOpt")
    if (not isinstance(security_options, list)
            or any(not isinstance(option, str) for option in security_options)):
        raise ValueError("J56 runtime container security options are invalid")
    no_new_privileges_options = [option for option in security_options
                                 if option == "no-new-privileges"
                                 or option.startswith("no-new-privileges=")
                                 or option.startswith("no-new-privileges:")]
    if (len(no_new_privileges_options) != 1
            or no_new_privileges_options[0] not in {
                "no-new-privileges", "no-new-privileges=true", "no-new-privileges:true"}):
        raise ValueError("J56 runtime container must enable no-new-privileges")


def _validate_j56_tmpfs(host_config):
    tmpfs = host_config.get("Tmpfs")
    options = tmpfs.get("/tmp") if isinstance(tmpfs, dict) else None
    if not isinstance(options, str):
        raise ValueError("J56 runtime container must have a bounded /tmp tmpfs")
    tmpfs_options = {item.strip() for item in options.split(",")}
    if not {"rw", "exec", "nosuid"}.issubset(tmpfs_options) or not ("size=64m" in tmpfs_options or "size=67108864" in tmpfs_options):
        raise ValueError("J56 /tmp tmpfs options differ from the bounded runtime contract")
    return tmpfs_options


def _index_j56_mounts(declared_volumes, mounts):
    if declared_volumes not in (None, {}):
        raise ValueError("J56 runtime image declares application volumes")
    if not isinstance(mounts, list):
        raise ValueError("J56 runtime container mounts are invalid")
    by_destination = {}
    for mount in mounts:
        if not isinstance(mount, dict) or not isinstance(mount.get("Destination"), str):
            raise ValueError("J56 runtime container has an invalid mount entry")
        destination = mount["Destination"]
        if destination in by_destination:
            raise ValueError("J56 runtime container has duplicate mount destinations")
        by_destination[destination] = mount
    return by_destination


def _validate_j56_mounts(declared_volumes, mounts):
    by_destination = _index_j56_mounts(declared_volumes, mounts)
    expected = {"/verify", J56_SECRET_DESTINATION}
    for destination in expected:
        mount = by_destination.get(destination)
        if not isinstance(mount, dict) or mount.get("Type") != "bind" or mount.get("RW") is not False:
            raise ValueError("J56 verification and synthetic Secret mounts must be read-only bind mounts")
    for destination, mount in by_destination.items():
        if destination == "/tmp":
            if mount.get("Type") != "tmpfs" or mount.get("RW") is not True:
                raise ValueError("J56 /tmp must be the configured ephemeral tmpfs")
        elif destination not in expected:
            raise ValueError("J56 runtime container has an unexpected persistent or writable mount")


def _validate_j56_container_contract(user, host_config, declared_volumes, mounts):
    _validate_j56_user_and_host(user, host_config)
    _validate_j56_security_options(host_config)
    tmpfs_options = _validate_j56_tmpfs(host_config)
    _validate_j56_mounts(declared_volumes, mounts)
    return {
        "read_only_root": True,
        "memory_bytes": 512 * 1024 * 1024,
        "pids_limit": 256,
        "network": "none",
        "tmpfs": {"path": "/tmp", "options": sorted(tmpfs_options)},
        "declared_volumes": [],
        "secret_mount": {"destination": J56_SECRET_DESTINATION, "type": "bind", "read_only": True,
                         "synthetic_fixture_only": True},
        "probe_mount": {"destination": "/verify", "type": "bind", "read_only": True},
        "application_persistent_mounts": [],
    }


def _inspect_j56_container_contract(docker, container, user):
    host_config = json.loads(docker.call(["inspect", "--format", "{{json .HostConfig}}", container]))
    declared_volumes = json.loads(docker.call(["inspect", "--format", "{{json .Config.Volumes}}", container]))
    mounts = json.loads(docker.call(["inspect", "--format", "{{json .Mounts}}", container]))
    return _validate_j56_container_contract(user, host_config, declared_volumes, mounts)


def _observe_container(docker, container, image, lock, output, j56_contract=False):
    docker.call(["start", container])
    user = docker.call(["inspect", "--format", "{{.Config.User}}", container])
    if user != "65532:65532":
        raise ValueError("runtime image must run as the unprivileged configured user")
    contract = _inspect_j56_container_contract(docker, container, user) if j56_contract else None
    docker.call(["exec", container, "java", "-XshowSettings:properties", "-version"], log="java-version.log")
    # java writes version/properties to stderr, retained in the bounded command log.
    properties = (output / "java-version.log").read_text()
    java = java_properties(properties, lock)
    result = await_transport([*docker.prefix, "exec", container, "/verify/m0driver", *probe_arguments("m0-runtime-image", 2379)],
                             "m0-runtime-image", output)
    docker.call(["stop", "--time", "10", container], log="container-stop.log", timeout=20)
    code = int(docker.call(["inspect", "--format", "{{.State.ExitCode}}", container]))
    if code not in (0, 143):
        raise ValueError("container did not stop before forced termination")
    image_id = docker.call(["image", "inspect", "--format", "{{.Id}}", image])
    docker.call(["logs", container], log="server.log")
    observation = {"image_id": image_id, "user": user, "java": java,
                   "attempts": result["attempts"], "exit_code": code}
    if contract is not None:
        observation["security_contract"] = contract
    return observation


def _run_owned_image(docker, runtime, lock, dockerfile, probe_directory, output,
                     j56_contract=False, secret_directory=None):
    token = uuid.uuid4().hex
    image = "etcd-hbase-m0-verify:" + token
    # Ownership starts before commands whose outcome may be unknown on failure.
    try:
        _build_image(docker, runtime, lock, dockerfile, image, token)
        container = _create_container(docker, image, probe_directory, token, secret_directory)
        return _observe_container(docker, container, image, lock, output, j56_contract=j56_contract)
    finally:
        docker.cleanup(token)


def _image_summary(lock, observation):
    return {"status": "passed", "scope": "runtime-image-transport", "image_test_passed": True,
            "base": lock["reference"], "platform": lock["platform"], "image_id": observation["image_id"],
            "user": observation["user"], "read_only": True, "network": "none", "java": observation["java"],
            "grpc_code": "Unimplemented", "attempts": observation["attempts"], "exit_code": observation["exit_code"],
            "backend_semantics_verified": False, "formal_image_published": False, "owned_resources_removed": True}


def _j56_image_summary(lock, observation):
    summary = _image_summary(lock, observation)
    summary.update({"scope": "j56-package-image-contract", "security_contract": observation["security_contract"],
                    "tls_handshake_verified": False, "kubernetes_pvc_manifest": "not-run"})
    return summary


def _write_summary(output, summary):
    (output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary))


def _prepare_j56_secret_fixture(output):
    directory = output / "synthetic-secret-fixture"
    directory.mkdir(mode=0o755)
    for name, content in J56_SECRET_FIXTURES.items():
        path = directory / name
        path.write_bytes(content)
        path.chmod(0o444)
    return directory


def verify(runtime, output, j56_contract=False):
    output.mkdir(parents=True, exist_ok=False)
    docker = Docker(output)
    reason = _docker_unavailable_reason(docker)
    if reason:
        _write_summary(output, {"status": "unavailable", "reason": reason, "image_test_passed": False})
        return 2
    lock, dockerfile, probe_directory = _prepare_image_probe(output)
    secret_directory = _prepare_j56_secret_fixture(output) if j56_contract else None
    observation = _run_owned_image(docker, runtime, lock, dockerfile, probe_directory, output,
                                   j56_contract=j56_contract, secret_directory=secret_directory)
    summary = _j56_image_summary(lock, observation) if j56_contract else _image_summary(lock, observation)
    _write_summary(output, summary)
    return 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--j56-package-contract", action="store_true",
                        help="verify the J56 read-only synthetic Secret and container resource contract")
    arguments = parser.parse_args()
    try:
        with termination_is_exception():
            raise SystemExit(verify(arguments.runtime.resolve(), arguments.output.resolve(),
                                    j56_contract=arguments.j56_package_contract))
    except (ValueError, OSError, KeyError, subprocess.SubprocessError) as failure:
        raise SystemExit(f"runtime image verification failed: {type(failure).__name__}; inspect owned image logs") from None
