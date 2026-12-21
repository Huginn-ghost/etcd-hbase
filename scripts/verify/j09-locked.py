#!/usr/bin/env python3
"""Run J56 build and staging under the J09 worktree lock and Maven repository."""
import fcntl
import importlib.util
import os
from pathlib import Path
import subprocess
import sys

from build_process import stop_group, termination_is_exception

ROOT = Path(__file__).resolve().parents[2]
SEED_SPEC = importlib.util.spec_from_file_location(
    "j09_maven_seed", ROOT / "scripts/dev/seed-j09-maven-cache.py")
SEED = importlib.util.module_from_spec(SEED_SPEC)
SEED_SPEC.loader.exec_module(SEED)


def run_locked(command, environment, lock):
    process = subprocess.Popen(command, cwd=ROOT, env=environment, start_new_session=True,
                               pass_fds=(lock.fileno(),))
    try:
        code = process.wait()
    except BaseException:
        stop_group(process, grace=45)
        raise
    if code:
        stop_group(process, grace=45)
    return code


def prepare_offline_repository(source, repository, lock_path, environment, lock):
    target = repository.resolve()
    if repository.is_symlink() and target != lock_path.resolve().with_name(repository.name):
        raise ValueError("linked Maven repository must share its worktree lock")
    if not source.is_dir():
        raise ValueError("offline J56 build has no restored Maven repository")
    if source != target:
        SEED.seed(source, target)
    environment["ETCD_HBASE_MAVEN_REPOSITORY"] = str(target)
    check = [str(ROOT / "scripts/dev/ensure-maven-dependencies.sh"), "--check-only"]
    if run_locked(check, environment, lock):
        raise ValueError("isolated Maven repository failed offline completeness verification")


def main(command):
    if not command:
        raise ValueError("a locked command is required")
    directory = ROOT / ".artifacts/m0/j09"
    directory.mkdir(parents=True, exist_ok=True)
    lock_path = directory / "m0.lock"
    with lock_path.open("a") as lock, termination_is_exception():
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError("another public M0 build owns this worktree") from None
        repository = directory / "maven-repository"
        environment = os.environ.copy()
        if environment.get("MAVEN_CI_OFFLINE") == "true":
            source = Path(environment.get("ETCD_HBASE_MAVEN_REPOSITORY")
                          or Path.home() / ".m2/repository").resolve()
            prepare_offline_repository(source, repository, lock_path, environment, lock)
        else:
            environment["ETCD_HBASE_MAVEN_REPOSITORY"] = str(repository)
        return run_locked(command, environment, lock)


if __name__ == "__main__":
    try:
        raise SystemExit(main(sys.argv[1:]))
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        raise SystemExit(f"J56 build isolation failed: {error}") from None
