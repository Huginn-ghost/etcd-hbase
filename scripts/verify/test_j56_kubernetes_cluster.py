#!/usr/bin/env python3
"""Offline safety tests for the J56 temporary-cluster runner."""

import io
import json
import queue
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import j56_kubernetes_cluster as runner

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


class LifecycleScenarioTests(unittest.TestCase):
    def test_single_pod_deletion_waits_for_replacement_before_observation(self):
        args = SimpleNamespace(timeout_seconds=60, namespace="temporary")
        cluster = Mock()
        cluster.pods.return_value = [{"metadata": {"name": "pod", "uid": "old"}}]
        cluster.wait_stable.return_value = {"ready": 1}
        driver = Mock()
        driver.reauthenticate.return_value = True
        driver.put_after.return_value = {"phase": "pod-delete"}
        with patch.object(runner, "record_stage") as record:
            runner.single_pod(args, cluster, driver, 1, None, {})
        cluster.wait_stable.assert_called_once_with(1, removed_uids={"old"})
        driver.put_after.assert_called_once_with("pod-delete", 60)
        self.assertEqual(record.call_args.args[3]["replaced_pod_count"], 1)

    def test_rolling_restart_waits_for_all_old_uids_to_disappear(self):
        args = SimpleNamespace(timeout_seconds=60, namespace="temporary")
        cluster = Mock()
        cluster.pods.return_value = [{"metadata": {"uid": "old"}}]
        cluster.wait_stable.return_value = {}
        driver = Mock()
        driver.reauthenticate.return_value = True
        driver.put_after.return_value = {}
        with patch.object(runner, "deployment_name", return_value="deployment"), \
                patch.object(runner, "record_stage"):
            runner.rolling_restart(args, cluster, driver, 1, None, {})
        cluster.wait_stable.assert_called_once_with(1, removed_uids={"old"})
        driver.put_after.assert_called_once_with("rolling-restart", 60)

    def test_scale_up_rejects_replacing_existing_pods(self):
        args = SimpleNamespace(timeout_seconds=60)
        cluster = Mock()
        cluster.pods.side_effect = [[{"metadata": {"uid": "old"}}],
                                    [{"metadata": {"uid": "new"}}, {"metadata": {"uid": "other"}}]]
        cluster.wait_stable.return_value = {}
        driver = Mock()
        with patch.object(runner, "helm_upgrade"), patch.object(runner, "record_stage") as record:
            with self.assertRaisesRegex(RunnerError, "scale-up did not add exactly one"):
                runner.scale_up(args, cluster, driver, 1, None, {}, "helm")
        driver.put_after.assert_not_called()
        record.assert_not_called()

    def test_full_rebuild_requires_auth_while_data_remains_unready(self):
        events = []
        args = SimpleNamespace(timeout_seconds=60, namespace="temporary")
        cluster = SimpleNamespace(
            selector="selector",
            pods=lambda: [{"metadata": {"uid": "old"}}],
            call=lambda *a, **k: events.append("delete"),
            wait_data_unready=lambda *a: events.append("unready") or {"data_ready_endpoints": 0},
            data_unready_snapshot=lambda *a: events.append("still-unready") or {"data_ready_endpoints": 0},
            wait_stable=lambda *a, **k: events.append("stable") or {},
        )
        driver = SimpleNamespace(
            reauthenticate=lambda timeout: events.append("auth") or True,
            put_after=lambda phase, timeout: events.append("observe") or {"phase": phase},
        )
        with patch.object(runner, "record_stage") as record:
            runner.full_rebuild(args, cluster, driver, 1, None, {},
                                {"metadata": {"name": "deployment"}},
                                {"metadata": {"name": "data"}})
        self.assertEqual(events, ["auth", "delete", "unready", "auth", "still-unready", "stable", "observe"])
        self.assertTrue(record.call_args.args[3]["auth_refreshed_during_data_unready"])

    def test_scale_down_records_removed_pod_after_auth_and_stability(self):
        events = []
        args = SimpleNamespace(timeout_seconds=60)
        cluster = SimpleNamespace(
            wait_stable=lambda replicas: events.append(("stable", replicas)) or {"ready": replicas},
            pods=lambda: [{"metadata": {"uid": "kept"}}],
        )
        driver = SimpleNamespace(
            reauthenticate=lambda timeout: events.append(("auth", timeout)) or True,
            put_after=lambda phase, timeout: events.append(("observe", phase)) or {"phase": phase},
        )
        with patch.object(runner, "helm_upgrade", side_effect=lambda *a, **k: events.append(("scale", k["replicas"]))), \
                patch.object(runner, "record_stage") as record:
            runner.scale_down(args, cluster, driver, 1, None, {}, "helm", {"kept", "removed"})
        self.assertEqual(events, [("auth", 60), ("scale", 1), ("stable", 1), ("observe", "scale-down")])
        detail = record.call_args.args[3]
        self.assertEqual((detail["previous_replicas"], detail["removed_pod_count"]), (2, 1))

    def test_scenario_failure_aborts_client_and_stops_later_stages(self):
        args = SimpleNamespace(timeout_seconds=60)
        driver = Mock()
        failure = RunnerError("single Pod deletion", "failure")
        with patch.object(runner, "prepare_lifecycle", return_value=("helm", object(), object(), 1, {}, {})), \
                patch.object(runner, "create_client_driver", return_value=driver), \
                patch.object(runner, "record_stage"), \
                patch.object(runner, "single_pod", side_effect=failure), \
                patch.object(runner, "full_rebuild") as rebuild:
            with self.assertRaises(RunnerError) as caught:
                runner.run_lifecycle(args, None, {})
        self.assertIs(caught.exception, failure)
        driver.abort.assert_called_once()
        driver.close.assert_not_called()
        rebuild.assert_not_called()


if __name__ == "__main__":
    unittest.main()
