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


def main(command):
    if not command:
        raise ValueError("a locked command is required")
    directory = ROOT / ".artifacts/m0/j09"
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / "m0.lock").open("a") as lock, termination_is_exception():
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError("another public M0 build owns this worktree") from None
        isolated_repository = directory / "maven-repository"
        shared_repository = Path.home() / ".m2/repository"
        if shared_repository.is_dir():
            SEED.seed(shared_repository, isolated_repository)
        elif os.environ.get("MAVEN_CI_OFFLINE", "false") == "true":
            raise ValueError("offline J56 build has no restored Maven repository")
        environment = dict(os.environ,
                           ETCD_HBASE_MAVEN_REPOSITORY=str(isolated_repository))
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


if __name__ == "__main__":
    try:
        raise SystemExit(main(sys.argv[1:]))
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        raise SystemExit(f"J56 build isolation failed: {error}") from None
