#!/usr/bin/env python3
"""Run J56 build and staging under the J09 worktree lock and Maven repository."""
import fcntl
import os
from pathlib import Path
import subprocess
import sys

from build_process import stop_group, termination_is_exception

ROOT = Path(__file__).resolve().parents[2]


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
        environment = dict(os.environ, ETCD_HBASE_MAVEN_REPOSITORY=str(directory / "maven-repository"))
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
