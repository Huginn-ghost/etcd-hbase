"""Exercise J56's entry point with controlled build and staging processes."""
import fcntl
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

SOURCE = Path(__file__).resolve().parents[2]
BOM = Path("io/grpc/grpc-bom/1.84.1/grpc-bom-1.84.1.pom")


class J56IsolationTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.barrier = self.root / "barrier"
        self.barrier.mkdir()
        self.shared = self.root / "shared"
        self.write_bom(self.shared, "shared")

    @staticmethod
    def write_bom(repository, content):
        bom = repository / BOM
        bom.parent.mkdir(parents=True, exist_ok=True)
        bom.write_text(content)

    def checkout(self, name):
        root = self.root / name
        scripts = root / "scripts/verify"
        scripts.mkdir(parents=True)
        for filename in ("m5.sh", "j09-locked.py", "build_process.py"):
            shutil.copyfile(SOURCE / "scripts/verify" / filename, scripts / filename)
        seed = root / "scripts/dev/seed-j09-maven-cache.py"
        seed.parent.mkdir(parents=True)
        shutil.copyfile(SOURCE / "scripts/dev/seed-j09-maven-cache.py", seed)
        check = seed.with_name("ensure-maven-dependencies.sh")
        check.write_text(f'''#!/bin/sh
set -eu
test "$*" = --check-only
test "$MAVEN_CI_OFFLINE" = true
printf '%s' "$ETCD_HBASE_MAVEN_REPOSITORY" > checked-repository
test -s "$ETCD_HBASE_MAVEN_REPOSITORY/{BOM}"
''')
        check.chmod(0o755)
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
if "J56_TEST_BARRIER" in os.environ:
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

    def environment(self, root, **overrides):
        env = dict(os.environ, HOME=str(self.root / "home"), ETCD_HBASE_JDK21_HOME=str(root),
                   ETCD_HBASE_MAVEN_REPOSITORY=str(self.shared),
                   MAVEN_CI_OFFLINE="true", PATH=str(root / "bin") + os.pathsep + os.environ["PATH"])
        return env | overrides

    def start(self, root, *, artifact_root=".artifacts/m5/test", **overrides):
        return subprocess.Popen(["bash", str(root / "scripts/verify/m5.sh"), "--scope", "public", "--task", "J56",
                                 "--artifact-root", artifact_root], cwd=root,
                                env=self.environment(root, **overrides),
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
        processes = [self.start(root, J56_TEST_BARRIER=str(self.barrier)) for root in roots]
        for process in processes:
            self.addCleanup(self.stop_process, process)
        for process in processes:
            stdout, stderr = process.communicate(timeout=30)
            self.assertEqual(0, process.returncode, stdout + stderr)
        repositories = []
        for root in roots:
            build = (root / "build-repository").read_text()
            self.assertEqual(build, (root / "stage-repository").read_text())
            self.assertEqual(build, (root / "checked-repository").read_text())
            self.assertEqual(str(root.resolve() / ".artifacts/m0/j09/maven-repository"), build)
            repositories.append(build)
        self.assertNotEqual(*repositories)
        (Path(repositories[0]) / BOM).write_text("local")
        self.assertEqual("shared", (self.shared / BOM).read_text())
        self.assertEqual("shared", (Path(repositories[1]) / BOM).read_text())

    def test_incomplete_or_missing_source_stops_build_and_staging(self):
        incomplete = self.root / "incomplete"
        incomplete.mkdir()
        for source, diagnostic in (
            (incomplete, "failed offline completeness verification"),
            (self.root / "missing", "no restored Maven repository"),
        ):
            with self.subTest(source=source.name):
                root = self.checkout(source.name + "-checkout")
                process = self.start(root, ETCD_HBASE_MAVEN_REPOSITORY=str(source))
                stdout, stderr = process.communicate(timeout=20)
                self.assertNotEqual(0, process.returncode, stdout)
                self.assertIn(diagnostic, stderr)
                self.assertFalse((root / "build-repository").exists())
                self.assertFalse((root / "stage-repository").exists())

    def test_reuses_target_across_clean_checkout_alias_and_repeated_commands(self):
        original = self.checkout("original")
        checkout = self.checkout("clean-clone")
        state = original / ".artifacts/m0/j09"
        repository = state / "maven-repository"
        self.write_bom(repository, "local")
        (state / "m0.lock").touch()
        linking_state = checkout / ".artifacts/m0/j09"
        linking_state.mkdir(parents=True)
        (linking_state / "maven-repository").symlink_to(repository, target_is_directory=True)
        (linking_state / "m0.lock").symlink_to(state / "m0.lock")
        for run, source in enumerate((self.shared, repository), start=1):
            process = self.start(checkout, artifact_root=f".artifacts/m5/test-{run}",
                                 ETCD_HBASE_MAVEN_REPOSITORY=str(source))
            stdout, stderr = process.communicate(timeout=20)
            self.assertEqual(0, process.returncode, stdout + stderr)
            for path in ("build-repository", "stage-repository", "checked-repository"):
                self.assertEqual(str(repository.resolve()), (checkout / path).read_text())
            self.assertEqual("local", (repository / BOM).read_text())
        self.assertTrue((linking_state / "maven-repository").is_symlink())

    def test_online_wrapper_leaves_repository_preparation_to_command(self):
        root = self.checkout("online")
        result = subprocess.run(
            [sys.executable, str(root / "scripts/verify/j09-locked.py"), "true"],
            cwd=root, env=self.environment(root, MAVEN_CI_OFFLINE="false"),
            capture_output=True, text=True, check=False, timeout=10,
        )
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertFalse((root / "checked-repository").exists())
        self.assertFalse((root / ".artifacts/m0/j09/maven-repository").exists())

    @staticmethod
    def stop_process(process):
        if process.poll() is None:
            process.kill()
            process.communicate(timeout=10)


if __name__ == "__main__":
    unittest.main()
