from __future__ import annotations

import asyncio
import socket
import sys
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.verify.m6.common import M6VerificationError
from scripts.verify.m6.fault_proxy import FaultMode, FaultProxy, FaultRule, _ConnectionState


class FakeSocket:
    def getsockname(self) -> tuple[str, int]:
        return "127.0.0.1", 43123


class FakeServer:
    def __init__(self) -> None:
        self.sockets = [FakeSocket()]
        self.closed = False

    def close(self) -> None:
        self.closed = True

    async def wait_closed(self) -> None:
        return None


class FaultProxyTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.stream_writers: list[asyncio.StreamWriter] = []
        self.proxy: FaultProxy | None = None

    async def asyncTearDown(self) -> None:
        if self.proxy is not None:
            await self.proxy.close()
        await self._close_streams()

    async def _open_stream_pair(self) -> tuple[tuple[asyncio.StreamReader, asyncio.StreamWriter],
                                               tuple[asyncio.StreamReader, asyncio.StreamWriter]]:
        first_socket, second_socket = socket.socketpair()
        first_socket.setblocking(False)
        second_socket.setblocking(False)
        try:
            first_stream = await asyncio.open_connection(sock=first_socket)
            second_stream = await asyncio.open_connection(sock=second_socket)
        except BaseException:
            first_socket.close()
            second_socket.close()
            raise
        self.stream_writers.extend([first_stream[1], second_stream[1]])
        return first_stream, second_stream

    async def _close_streams(self) -> None:
        for writer in self.stream_writers:
            writer.close()
        await asyncio.gather(*(writer.wait_closed() for writer in self.stream_writers),
                             return_exceptions=True)
        self.stream_writers.clear()

    async def test_passthrough_preserves_all_bytes(self) -> None:
        self.proxy = FaultProxy("127.0.0.1", 2379, rule=FaultRule(FaultMode.PASSTHROUGH))
        client_proxy, client = await self._open_stream_pair()
        upstream_proxy, upstream = await self._open_stream_pair()
        echo_task = asyncio.create_task(self._echo(upstream[0], upstream[1]))
        forwarding = asyncio.create_task(self.proxy._forward_bidirectionally(
            client_proxy[0], client_proxy[1], upstream_proxy[0], upstream_proxy[1], _ConnectionState()))
        payload = bytes(range(256)) * 4096
        receiving = asyncio.create_task(client[0].readexactly(len(payload)))
        client[1].write(payload)
        await asyncio.wait_for(client[1].drain(), timeout=2)
        received = await asyncio.wait_for(receiving, timeout=2)
        self.assertEqual(payload, received)
        client[1].close()
        await client[1].wait_closed()
        await asyncio.wait_for(echo_task, timeout=1)
        await asyncio.wait_for(forwarding, timeout=1)

    async def _echo(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while payload := await reader.read(65536):
                writer.write(payload)
                await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    async def test_stall_triggers_client_deadline(self) -> None:
        self.proxy = FaultProxy("127.0.0.1", 2379, rule=FaultRule(FaultMode.STALL_MS, 150))
        proxy_stream, client = await self._open_stream_pair()
        stalled = asyncio.create_task(self.proxy._forward(
            proxy_stream[0], proxy_stream[1], proxy_stream[1], _ConnectionState()))
        client[1].write(b"request")
        await client[1].drain()
        with self.assertRaises(TimeoutError):
            await asyncio.wait_for(client[0].read(1), timeout=0.02)
        stalled.cancel()
        await asyncio.gather(stalled, return_exceptions=True)

    async def test_reset_after_bytes_closes_both_streams(self) -> None:
        self.proxy = FaultProxy("127.0.0.1", 2379, rule=FaultRule(FaultMode.RESET_AFTER_BYTES, 3))
        proxy_client, client = await self._open_stream_pair()
        proxy_upstream, upstream = await self._open_stream_pair()
        forwarding = asyncio.create_task(self.proxy._forward_bidirectionally(
            proxy_client[0], proxy_client[1], proxy_upstream[0], proxy_upstream[1], _ConnectionState()))
        client[1].write(b"abc")
        await client[1].drain()
        self.assertEqual(b"abc", await asyncio.wait_for(upstream[0].readexactly(3), timeout=1))
        await self._assert_disconnected(client[0])
        await self._assert_disconnected(upstream[0])
        await asyncio.wait_for(forwarding, timeout=1)

    async def test_reset_byte_budget_is_shared_across_both_directions(self) -> None:
        self.proxy = FaultProxy("127.0.0.1", 2379, rule=FaultRule(FaultMode.RESET_AFTER_BYTES, 5))
        proxy_client, client = await self._open_stream_pair()
        proxy_upstream, upstream = await self._open_stream_pair()
        state = _ConnectionState()
        forwarding = asyncio.create_task(self.proxy._forward_bidirectionally(
            proxy_client[0], proxy_client[1], proxy_upstream[0], proxy_upstream[1], state))
        client[1].write(b"abc")
        upstream[1].write(b"xyz")
        await asyncio.gather(client[1].drain(), upstream[1].drain())
        await asyncio.wait_for(forwarding, timeout=1)
        self.assertEqual(5, state.forwarded_bytes)
        self.assertTrue(state.reset)

    async def _assert_disconnected(self, reader: asyncio.StreamReader) -> None:
        try:
            result = await asyncio.wait_for(reader.read(), timeout=1)
        except (ConnectionResetError, OSError):
            return
        self.assertEqual(b"", result)

    async def test_rule_switch_applies_to_active_stream(self) -> None:
        self.proxy = FaultProxy("127.0.0.1", 2379, rule=FaultRule(FaultMode.PASSTHROUGH))
        proxy_stream, client = await self._open_stream_pair()
        forwarding = asyncio.create_task(self.proxy._forward(
            proxy_stream[0], proxy_stream[1], proxy_stream[1], _ConnectionState()))
        client[1].write(b"ok")
        await client[1].drain()
        self.assertEqual(b"ok", await asyncio.wait_for(client[0].readexactly(2), timeout=1))
        self.proxy.set_rule(FaultRule(FaultMode.DROP_IMMEDIATELY))
        client[1].write(b"drop")
        await client[1].drain()
        await self._assert_disconnected(client[0])
        await asyncio.wait_for(forwarding, timeout=1)

    async def test_concurrent_connections_are_drained_on_close(self) -> None:
        self.proxy = FaultProxy("127.0.0.1", 2379, rule=FaultRule(FaultMode.STALL_MS, 30_000))
        fake_server = FakeServer()
        self.proxy._server = fake_server
        forwarding_tasks = []
        proxy_writers = []
        for _ in range(8):
            proxy_stream, _ = await self._open_stream_pair()
            task = asyncio.create_task(self.proxy._handle_connection(*proxy_stream))
            forwarding_tasks.append(task)
            proxy_writers.append(proxy_stream[1])
        await asyncio.sleep(0)
        self.assertEqual(8, self.proxy.active_connections)
        await self.proxy.close(drain_timeout=0.2)
        self.assertTrue(fake_server.closed)
        self.assertTrue(all(task.done() for task in forwarding_tasks))
        self.assertTrue(all(writer.is_closing() for writer in proxy_writers))
        self.assertEqual(0, self.proxy.active_connections)
        self.assertFalse(self.proxy._writers)
        self.assertIsNone(self.proxy._server)

    async def test_count_connections_mode_counts_and_forwards_connection(self) -> None:
        self.proxy = FaultProxy("127.0.0.1", 2379, rule=FaultRule(FaultMode.COUNT_CONNECTIONS))
        client_proxy, _ = await self._open_stream_pair()
        upstream_proxy, _ = await self._open_stream_pair()
        forward = AsyncMock()
        with patch("scripts.verify.m6.fault_proxy.asyncio.open_connection",
                   new=AsyncMock(return_value=upstream_proxy)):
            with patch.object(self.proxy, "_forward_bidirectionally", new=forward):
                await self.proxy._handle_connection(*client_proxy)
        self.assertEqual(1, self.proxy.connection_count)
        self.assertEqual(0, self.proxy.active_connections)
        forward.assert_awaited_once()

    async def test_handler_keeps_writer_and_task_registered_until_close_settles(self) -> None:
        self.proxy = FaultProxy("127.0.0.1", 2379, rule=FaultRule(FaultMode.DROP_IMMEDIATELY))
        stream, _ = await self._open_stream_pair()
        writer = stream[1]
        waiting = asyncio.Event()
        closed = asyncio.Event()
        abort = writer.transport.abort

        async def wait_closed() -> None:
            waiting.set()
            await closed.wait()

        def abort_and_settle() -> None:
            abort()
            closed.set()

        with (patch.object(writer, "wait_closed", new=wait_closed),
              patch.object(writer.transport, "abort", side_effect=abort_and_settle) as abort_call):
            handler = asyncio.create_task(self.proxy._handle_connection(*stream))
            try:
                await asyncio.wait_for(waiting.wait(), timeout=1)
                self.assertEqual(1, self.proxy.active_connections)
                self.assertIn(writer, self.proxy._writers)
                await asyncio.wait_for(self.proxy.close(drain_timeout=0.2), timeout=1)
                self.assertTrue(handler.done())
                self.assertEqual(0, self.proxy.active_connections)
                self.assertNotIn(writer, self.proxy._writers)
                abort_call.assert_called()
            finally:
                closed.set()
                await asyncio.wait_for(handler, timeout=1)

    async def test_cancelled_close_caller_leaves_shared_shutdown_running(self) -> None:
        proxy = FaultProxy("127.0.0.1", 2379)
        server = FakeServer()
        proxy._server = server
        waiting = asyncio.Event()
        release = asyncio.Event()

        async def wait_closed() -> None:
            waiting.set()
            await release.wait()

        with patch.object(server, "wait_closed", new=AsyncMock(side_effect=wait_closed)) as listener:
            first = asyncio.create_task(proxy.close())
            await asyncio.wait_for(waiting.wait(), timeout=1)
            first.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await first
            second_waiting = asyncio.Event()

            async def join_close() -> None:
                second_waiting.set()
                await proxy.close()

            second = asyncio.create_task(join_close())
            try:
                await asyncio.wait_for(second_waiting.wait(), timeout=1)
                self.assertFalse(second.done())
            finally:
                release.set()
                await asyncio.wait_for(second, timeout=1)
            listener.assert_awaited_once()

    async def test_close_reports_pending_handler_when_stream_close_stalls(self) -> None:
        proxy = FaultProxy("127.0.0.1", 2379, rule=FaultRule(FaultMode.DROP_IMMEDIATELY))
        stream, _ = await self._open_stream_pair()
        writer = stream[1]
        waiting = asyncio.Event()
        closed = asyncio.Event()

        async def wait_closed() -> None:
            waiting.set()
            await closed.wait()

        with patch.object(writer, "wait_closed", new=wait_closed):
            handler = asyncio.create_task(proxy._handle_connection(*stream))
            try:
                await asyncio.wait_for(waiting.wait(), timeout=1)
                with self.assertRaisesRegex(M6VerificationError, "handlers did not settle"):
                    await asyncio.wait_for(proxy.close(drain_timeout=0.05), timeout=1)
                with self.assertRaisesRegex(M6VerificationError, "handlers did not settle"):
                    await asyncio.wait_for(proxy.close(), timeout=1)
                self.assertFalse(handler.done())
                self.assertIn(writer, proxy._writers)
            finally:
                closed.set()
                await asyncio.wait_for(handler, timeout=1)
        self.assertEqual(0, proxy.active_connections)
        self.assertFalse(proxy._writers)

    async def test_close_reports_cleanup_failure_from_settled_handler(self) -> None:
        proxy = FaultProxy("127.0.0.1", 2379, rule=FaultRule(FaultMode.DROP_IMMEDIATELY))
        stream, _ = await self._open_stream_pair()
        failure = RuntimeError("writer close failed")
        with patch.object(stream[1], "wait_closed", new=AsyncMock(side_effect=failure)):
            await asyncio.wait_for(proxy._handle_connection(*stream), timeout=1)
        self.assertEqual(0, proxy.active_connections)
        self.assertFalse(proxy._writers)
        with self.assertRaisesRegex(M6VerificationError, "connection cleanup failed") as result:
            await asyncio.wait_for(proxy.close(), timeout=1)
        self.assertIs(failure, result.exception.__cause__)

    async def test_listener_start_wires_async_server_without_binding_in_unit_test(self) -> None:
        self.proxy = FaultProxy("127.0.0.1", 2379)
        fake_server = FakeServer()
        with patch("scripts.verify.m6.fault_proxy.asyncio.start_server",
                   new=AsyncMock(return_value=fake_server)) as start_server:
            await self.proxy.start()
        start_server.assert_awaited_once()
        self.assertEqual(("127.0.0.1", 43123), self.proxy.address)
        await self.proxy.close()


if __name__ == "__main__":
    unittest.main()
