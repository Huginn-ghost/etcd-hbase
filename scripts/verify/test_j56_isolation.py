"""Exercise J56's entry point with controlled build and staging processes."""
import fcntl
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

SOURCE = Path(__file__).resolve().parents[2]


class J56IsolationTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.barrier = self.root / "barrier"
        self.barrier.mkdir()

    def checkout(self, name):
        root = self.root / name
        scripts = root / "scripts/verify"
        scripts.mkdir(parents=True)
        for filename in ("m5.sh", "j09-locked.py", "build_process.py"):
            shutil.copyfile(SOURCE / "scripts/verify" / filename, scripts / filename)
        seed = root / "scripts/dev/seed-j09-maven-cache.py"
        seed.parent.mkdir(parents=True)
        shutil.copyfile(SOURCE / "scripts/dev/seed-j09-maven-cache.py", seed)
        for filename in ("m5-report.py", "test_m5_report.py", "packaged-runtime.py", "runtime-image.py"):
            (scripts / filename).write_text("pass\n")
        (scripts / "maven-reproducible-build.py").write_text('''
import fcntl, os, pathlib, time
root = pathlib.Path(__file__).resolve().parents[2]
with (root / ".artifacts/m0/j09/m0.lock").open("a") as lock:
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        pass
    else:
        raise SystemExit("build ran without worktree lock")
(root / "build-repository").write_text(os.environ["ETCD_HBASE_MAVEN_REPOSITORY"])
seeded = root / ".artifacts/m0/j09/maven-repository/io/grpc/grpc-bom/1.84.1/grpc-bom-1.84.1.pom"
if not seeded.is_file():
    raise SystemExit("isolated repository was not seeded")
barrier = pathlib.Path(os.environ["J56_TEST_BARRIER"])
(barrier / root.name).touch()
deadline = time.monotonic() + 15
while len(list(barrier.iterdir())) < 2:
    if time.monotonic() > deadline:
        raise SystemExit("other build did not start")
    time.sleep(0.01)
''')
        (scripts / "package-runtime.py").write_text('''
import fcntl, os, pathlib
root = pathlib.Path(__file__).resolve().parents[2]
with (root / ".artifacts/m0/j09/m0.lock").open("a") as lock:
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        pass
    else:
        raise SystemExit("staging ran without worktree lock")
(root / "stage-repository").write_text(os.environ["ETCD_HBASE_MAVEN_REPOSITORY"])
''')
        binary = root / "bin"
        binary.mkdir()
        for name in ("java", "git"):
            path = binary / name
            path.write_text("#!/bin/sh\nexit 0\n")
            path.chmod(0o755)
        return root

    def start(self, root):
        home = self.root / "home"
        bom = home / ".m2/repository/io/grpc/grpc-bom/1.84.1/grpc-bom-1.84.1.pom"
        bom.parent.mkdir(parents=True, exist_ok=True)
        bom.write_text("shared")
        env = dict(os.environ, HOME=str(home), ETCD_HBASE_JDK21_HOME=str(root),
                   ETCD_HBASE_MAVEN_REPOSITORY=str(self.root / "shared-unsafe"),
                   J56_TEST_BARRIER=str(self.barrier), PATH=str(root / "bin") + os.pathsep + os.environ["PATH"])
        return subprocess.Popen(["bash", str(root / "scripts/verify/m5.sh"), "--scope", "public", "--task", "J56",
                                 "--artifact-root", ".artifacts/m5/test"], cwd=root, env=env,
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)

    def test_existing_j09_lock_prevents_build(self):
        root = self.checkout("locked")
        lock = root / ".artifacts/m0/j09/m0.lock"
        lock.parent.mkdir(parents=True)
        with lock.open("a") as held:
            fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
            process = self.start(root)
            _, stderr = process.communicate(timeout=20)
        self.assertNotEqual(0, process.returncode)
        self.assertIn("another public M0 build owns this worktree", stderr)
        self.assertFalse((root / "build-repository").exists())
        self.assertFalse((root / "stage-repository").exists())

    def test_concurrent_worktrees_use_distinct_consistent_repositories(self):
        roots = [self.checkout("one"), self.checkout("two")]
        processes = [self.start(root) for root in roots]
        for process in processes:
            self.addCleanup(self.stop_process, process)
        for process in processes:
            stdout, stderr = process.communicate(timeout=30)
            self.assertEqual(0, process.returncode, stdout + stderr)
        repositories = []
        for root in roots:
            build = (root / "build-repository").read_text()
            self.assertEqual(build, (root / "stage-repository").read_text())
            self.assertEqual(str(root.resolve() / ".artifacts/m0/j09/maven-repository"), build)
            repositories.append(build)
        self.assertNotEqual(*repositories)

    @staticmethod
    def stop_process(process):
        if process.poll() is None:
            process.kill()
            process.communicate(timeout=10)


if __name__ == "__main__":
    unittest.main()
