#!/usr/bin/env python3
"""Offline safety tests for the J56 temporary-cluster runner."""

import io
import json
import queue
from types import SimpleNamespace
import unittest

from j56_kubernetes_cluster import (
    CHART,
    CHART_NAME,
    LABEL_SELECTOR,
    ClientDriver,
    Kubernetes,
    RunnerError,
)


class SelectorTests(unittest.TestCase):
    def test_resource_selector_uses_the_helm_chart_name(self):
        chart_metadata = (CHART / "Chart.yaml").read_text(encoding="utf-8")
        self.assertIn(f"name: {CHART_NAME}\n", chart_metadata)
        self.assertEqual(
            LABEL_SELECTOR.format("j56-lifecycle"),
            "app.kubernetes.io/name=etcd-hbase-runtime,app.kubernetes.io/instance=j56-lifecycle",
        )


class ClientDriverTests(unittest.TestCase):
    def test_abort_closes_command_pipe_before_waiting_for_cleanup(self):
        calls = []
        command_pipe = io.StringIO()
        log_stream = io.StringIO()

        def wait(*, timeout):
            self.assertTrue(command_pipe.closed)
            calls.append(timeout)
            return 0

        process = SimpleNamespace(
            stdin=command_pipe,
            poll=lambda: None,
            wait=wait,
            terminate=lambda: self.fail("abort should let the client clean up before terminating"),
            kill=lambda: self.fail("abort should not kill a client that completed cleanup"),
        )
        driver = object.__new__(ClientDriver)
        driver.process = process
        driver.log_stream = log_stream

        driver.abort()

        self.assertEqual(calls, [15])
        self.assertTrue(log_stream.closed)

    def test_reauthenticate_requires_a_confirmed_auth_response(self):
        driver = object.__new__(ClientDriver)
        driver.process = SimpleNamespace(stdin=io.StringIO())
        driver.responses = queue.Queue()
        driver.responses.put(json.dumps({"status": "reauthenticated", "auth_checked": True}))

        self.assertTrue(driver.reauthenticate(1))
        self.assertEqual(driver.process.stdin.getvalue(), '{"operation":"reauthenticate"}\n')

    def test_reauthenticate_rejects_an_unconfirmed_response(self):
        driver = object.__new__(ClientDriver)
        driver.process = SimpleNamespace(stdin=io.StringIO())
        driver.responses = queue.Queue()
        driver.responses.put(json.dumps({"status": "reauthenticated", "auth_checked": False}))

        with self.assertRaises(RunnerError):
            driver.reauthenticate(1)


class KubernetesReadinessTests(unittest.TestCase):
    def test_data_is_unready_only_with_no_ready_endpoint_and_missing_replicas(self):
        kubernetes = object.__new__(Kubernetes)
        kubernetes.get_json = lambda _resource, **_kwargs: {
            "status": {"readyReplicas": 1},
        }
        kubernetes.endpoint_count = lambda _service: 0

        self.assertEqual(
            kubernetes.data_unready_snapshot("deployment", "data", 2),
            {"desired_replicas": 2, "ready_replicas": 1, "data_ready_endpoints": 0},
        )

        kubernetes.get_json = lambda _resource, **_kwargs: {
            "status": {"readyReplicas": 2},
        }
        self.assertIsNone(kubernetes.data_unready_snapshot("deployment", "data", 2))

        kubernetes.get_json = lambda _resource, **_kwargs: {
            "status": {"readyReplicas": 1},
        }
        kubernetes.endpoint_count = lambda _service: 1
        self.assertIsNone(kubernetes.data_unready_snapshot("deployment", "data", 2))


if __name__ == "__main__":
    unittest.main()
