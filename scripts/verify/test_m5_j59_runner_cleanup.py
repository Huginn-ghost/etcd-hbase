#!/usr/bin/env python3
"""Exercise runner process cleanup without loading the shared report module."""
import importlib.util
import json
import os
from pathlib import Path
import signal
import tempfile
import threading
import time
import unittest
from unittest import mock


SCRIPT = Path(__file__).with_name("m5-j59-runner.py")
SPEC = importlib.util.spec_from_file_location("m5_runner_cleanup_test", SCRIPT)
runner = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(runner)


class RunnerCleanupTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="m5-cleanup-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.producer = self.root / "producer.py"
        self.producer.write_text('''#!/usr/bin/env python3
import os
from pathlib import Path
import signal
import sys
import time

root = Path(os.environ["M5_PROFILE_ROOT"])
def terminate(_number, _frame):
    (root / "cleanup-started").write_text("started")
    time.sleep(6.2)
    (root / "cleanup-finished").write_text("finished")
    sys.exit(0)
signal.signal(signal.SIGTERM, terminate)
(root / "started").write_text("started")
time.sleep(60)
''')
        self.producer.chmod(0o700)
        self.profile = {"id": "fixture", "selector": "fixture", "image": None,
                        "producer": {"path": "scripts/verify/fixture", "args": [], "timeout_seconds": 1}}
        self.profile_root = self.root / "run/J59/fixture"
        self.enterContext(mock.patch.object(runner, "producer_path", return_value=self.producer))
        self.enterContext(mock.patch.object(runner, "assert_candidate"))

    def run_profile(self):
        return runner.execute_profile(self.root / "run", "J59", self.profile, ("a" * 40, "b" * 40), 1)

    def assert_cleaned(self):
        self.assertTrue((self.profile_root / "started").is_file())
        self.assertTrue((self.profile_root / "cleanup-started").is_file())
        self.assertTrue((self.profile_root / "cleanup-finished").is_file())

    def test_timeout_allows_producer_cleanup_beyond_five_seconds(self):
        with mock.patch.object(runner, "run_logged", wraps=runner.run_logged) as logged:
            with self.assertRaisesRegex(ValueError, "producer timed out"):
                self.run_profile()
        self.assertEqual(45, logged.call_args.kwargs["termination_grace"])
        self.assert_cleaned()
        record = json.loads((self.root / "run/runner-logs/J59/fixture.json").read_text())
        self.assertEqual("timed_out", record["status"])
        self.assertIsNone(record["exit_code"])

    def test_sigterm_waits_for_cleanup_and_propagates_cancellation(self):
        self.profile["producer"]["timeout_seconds"] = 30
        def cancel_after_start():
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                if (self.profile_root / "started").exists():
                    os.kill(os.getpid(), signal.SIGTERM)
                    return
                time.sleep(0.01)
        sender = threading.Thread(target=cancel_after_start, daemon=True)
        sender.start()
        with self.assertRaises(SystemExit) as caught:
            self.run_profile()
        sender.join(timeout=1)
        self.assertFalse(sender.is_alive())
        self.assertEqual(128 + signal.SIGTERM, caught.exception.code)
        self.assert_cleaned()
        self.assertFalse((self.root / "run/run.json").exists())


if __name__ == "__main__":
    unittest.main()
