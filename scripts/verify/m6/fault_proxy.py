"""Asyncio TCP proxy with bounded, switchable fault rules for local L3 tests."""

from __future__ import annotations

import asyncio
import ipaddress
import math
from dataclasses import dataclass, field
from enum import StrEnum

from .common import M6VerificationError

BUFFER_BYTES = 64 << 10
MAX_STALL_MS = 300_000
MAX_RESET_BYTES = 1 << 30


class FaultMode(StrEnum):
    PASSTHROUGH = "passthrough"
    DROP_IMMEDIATELY = "drop_immediately"
    STALL_MS = "stall_ms"
    RESET_AFTER_BYTES = "reset_after_bytes"
    COUNT_CONNECTIONS = "count_connections"


@dataclass(frozen=True)
class FaultRule:
    mode: FaultMode
    value: int | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.mode, FaultMode):
            raise M6VerificationError("fault mode is invalid")
        if self.mode is FaultMode.STALL_MS:
            if type(self.value) is not int or not 1 <= self.value <= MAX_STALL_MS:
                raise M6VerificationError("stall_ms must be within its safe bound")
        elif self.mode is FaultMode.RESET_AFTER_BYTES:
            if type(self.value) is not int or not 1 <= self.value <= MAX_RESET_BYTES:
                raise M6VerificationError("reset_after_bytes must be within its safe bound")
        elif self.value is not None:
            raise M6VerificationError("this fault mode does not accept a value")


@dataclass
class _ConnectionState:
    forwarded_bytes: int = 0
    reset: bool = False
    reset_lock: asyncio.Lock = field(default_factory=asyncio.Lock, repr=False)


class FaultProxy:
    """Forward TCP byte streams and inject one bounded rule per active flow."""

    def __init__(self, upstream_host: str, upstream_port: int, *, host: str = "127.0.0.1",
                 port: int = 0, rule: FaultRule | None = None, connect_timeout: float = 5.0) -> None:
        if not isinstance(upstream_host, str) or not upstream_host or any(char.isspace() for char in upstream_host):
            raise M6VerificationError("upstream host is invalid")
        if type(upstream_port) is not int or not 1 <= upstream_port <= 65535:
            raise M6VerificationError("upstream port is invalid")
        if not isinstance(host, str) or any(char.isspace() for char in host):
            raise M6VerificationError("listen host is invalid")
        if host != "localhost":
            try:
                if not ipaddress.ip_address(host).is_loopback:
                    raise M6VerificationError("fault proxy must listen on a loopback address")
            except ValueError as error:
                raise M6VerificationError("fault proxy must listen on a loopback address") from error
        if type(port) is not int or not 0 <= port <= 65535:
            raise M6VerificationError("listen port is invalid")
        if (isinstance(connect_timeout, bool) or not isinstance(connect_timeout, (int, float)) or
                not math.isfinite(connect_timeout) or not 0 < connect_timeout <= 60):
            raise M6VerificationError("connect timeout must be within one minute")
        self.upstream_host = upstream_host
        self.upstream_port = upstream_port
        self.host = host
        self.port = port
        self._rule = rule or FaultRule(FaultMode.PASSTHROUGH)
        self._connect_timeout = connect_timeout
        self._server: asyncio.AbstractServer | None = None
        self._connections: set[asyncio.Task[None]] = set()
        self._writers: set[asyncio.StreamWriter] = set()
        self._closing_connections: set[asyncio.Task[None]] = set()
        self._shutdown_deadline: float | None = None
        self._connection_count = 0
        self._close_task: asyncio.Task[None] | None = None
        self._connection_close_failure: Exception | None = None

    @property
    def address(self) -> tuple[str, int]:
        if self._server is None or not self._server.sockets:
            raise M6VerificationError("fault proxy has not been started")
        address = self._server.sockets[0].getsockname()
        return str(address[0]), int(address[1])

    @property
    def connection_count(self) -> int:
        return self._connection_count

    @property
    def active_connections(self) -> int:
        return len(self._connections)

    @property
    def rule(self) -> FaultRule:
        return self._rule

    def set_rule(self, rule: FaultRule) -> None:
        if self._close_task is not None:
            raise M6VerificationError("fault proxy is closed")
        if not isinstance(rule, FaultRule):
            raise M6VerificationError("fault rule is invalid")
        self._rule = rule

    async def start(self) -> FaultProxy:
        if self._server is not None or self._close_task is not None:
            raise M6VerificationError("fault proxy cannot be started in its current state")
        self._server = await asyncio.start_server(self._handle_connection, self.host, self.port)
        return self

    async def __aenter__(self) -> FaultProxy:
        return await self.start()

    async def __aexit__(self, exception_type, exception, traceback) -> bool:
        await self.close()
        return False

    async def _handle_connection(self, client_reader: asyncio.StreamReader,
                                 client_writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        if task is None:
            client_writer.close()
            return
        self._connections.add(task)
        self._writers.add(client_writer)
        self._connection_count += 1
        upstream_writer: asyncio.StreamWriter | None = None
        try:
            rule = self._rule
            if self._close_task is not None or rule.mode is FaultMode.DROP_IMMEDIATELY:
                return
            if rule.mode is FaultMode.STALL_MS:
                await asyncio.sleep((rule.value or 0) / 1000)
            async with asyncio.timeout(self._connect_timeout):
                upstream_reader, upstream_writer = await asyncio.open_connection(
                    self.upstream_host, self.upstream_port)
            self._writers.add(upstream_writer)
            state = _ConnectionState()
            await self._forward_bidirectionally(client_reader, client_writer, upstream_reader,
                                                upstream_writer, state)
        except (ConnectionError, OSError, TimeoutError):
            return
        finally:
            writers = [client_writer]
            if upstream_writer is not None:
                writers.append(upstream_writer)
            self._closing_connections.add(task)
            try:
                await self._settle_writers(writers)
            except Exception as error:
                # The listener callback may finish before close takes its task snapshot.
                if self._connection_close_failure is None:
                    self._connection_close_failure = error
            finally:
                self._writers.difference_update(writers)
                self._closing_connections.discard(task)
                self._connections.discard(task)

    async def _settle_writers(self, writers: list[asyncio.StreamWriter]) -> None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 2.0
        if self._shutdown_deadline is not None:
            deadline = min(deadline, self._shutdown_deadline)
        for writer in writers:
            writer.close()
        waits = {asyncio.create_task(self._await_writer_closed(writer)): writer
                 for writer in writers}
        pending = set(waits)
        try:
            _, pending = await asyncio.wait(pending, timeout=max(0.0, (deadline - loop.time()) / 2))
            for wait in pending:
                waits[wait].transport.abort()
            if pending:
                _, pending = await asyncio.wait(pending, timeout=max(0.0, deadline - loop.time()))
            for wait in waits.keys() - pending:
                wait.result()
            if pending:
                raise M6VerificationError("fault proxy connection did not close before its deadline")
        finally:
            for wait in pending:
                waits[wait].transport.abort()
                wait.cancel()

    async def _forward_bidirectionally(self, client_reader: asyncio.StreamReader,
                                       client_writer: asyncio.StreamWriter,
                                       upstream_reader: asyncio.StreamReader,
                                       upstream_writer: asyncio.StreamWriter,
                                       state: _ConnectionState) -> None:
        forward_tasks = {
            asyncio.create_task(self._forward(client_reader, upstream_writer, client_writer, state)),
            asyncio.create_task(self._forward(upstream_reader, client_writer, upstream_writer, state)),
        }
        try:
            completed, pending = await asyncio.wait(forward_tasks, return_when=asyncio.FIRST_EXCEPTION)
            if any(task.exception() is not None for task in completed if not task.cancelled()):
                for task in pending:
                    task.cancel()
        finally:
            for task in forward_tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*forward_tasks, return_exceptions=True)

    async def _forward(self, reader: asyncio.StreamReader, destination: asyncio.StreamWriter,
                       peer: asyncio.StreamWriter, state: _ConnectionState) -> None:
        while not state.reset:
            payload = await reader.read(BUFFER_BYTES)
            if not payload:
                self._half_close(destination)
                return
            rule = self._rule
            if rule.mode is FaultMode.DROP_IMMEDIATELY:
                self._abort_pair(destination, peer, state)
                return
            if rule.mode is FaultMode.STALL_MS:
                await asyncio.sleep((rule.value or 0) / 1000)
            await self._write_payload(payload, destination, peer, state)

    async def _write_payload(self, payload: bytes, destination: asyncio.StreamWriter,
                             peer: asyncio.StreamWriter, state: _ConnectionState) -> None:
        rule = self._rule
        if rule.mode is not FaultMode.RESET_AFTER_BYTES:
            if rule.mode is FaultMode.DROP_IMMEDIATELY:
                self._abort_pair(destination, peer, state)
                return
            destination.write(payload)
            state.forwarded_bytes += len(payload)
            await destination.drain()
            return

        async with state.reset_lock:
            if state.reset:
                return
            rule = self._rule
            if rule.mode is FaultMode.DROP_IMMEDIATELY:
                self._abort_pair(destination, peer, state)
                return
            if rule.mode is not FaultMode.RESET_AFTER_BYTES:
                destination.write(payload)
                state.forwarded_bytes += len(payload)
                await destination.drain()
                return
            reset_limit = rule.value
            allowed = max(0, reset_limit - state.forwarded_bytes)
            forwarded = payload[:allowed]
            if forwarded:
                destination.write(forwarded)
                state.forwarded_bytes += len(forwarded)
                await destination.drain()
            if state.forwarded_bytes >= reset_limit:
                self._abort_pair(destination, peer, state)

    @staticmethod
    def _half_close(writer: asyncio.StreamWriter) -> None:
        if writer.can_write_eof():
            writer.write_eof()

    @staticmethod
    def _abort_pair(first: asyncio.StreamWriter, second: asyncio.StreamWriter,
                    state: _ConnectionState) -> None:
        if state.reset:
            return
        state.reset = True
        first.transport.abort()
        second.transport.abort()

    @staticmethod
    async def _await_writer_closed(writer: asyncio.StreamWriter) -> None:
        try:
            await writer.wait_closed()
        except (ConnectionError, OSError):
            pass

    async def close(self, *, drain_timeout: float = 2.0) -> None:
        if self._close_task is None:
            if (isinstance(drain_timeout, bool) or not isinstance(drain_timeout, (int, float)) or
                    not math.isfinite(drain_timeout) or not 0 <= drain_timeout <= 30):
                raise M6VerificationError("drain timeout must be within 30 seconds")
            self._close_task = asyncio.create_task(self._finish_close(drain_timeout))
            self._close_task.add_done_callback(self._observe_close_result)
        await asyncio.shield(self._close_task)

    @staticmethod
    def _observe_close_result(task: asyncio.Task[None]) -> None:
        # The sole caller may be cancelled. A later caller can still await this same outcome.
        if not task.cancelled():
            task.exception()

    async def _finish_close(self, drain_timeout: float) -> None:
        loop = asyncio.get_running_loop()
        started = loop.time()
        deadline = started + drain_timeout
        self._shutdown_deadline = deadline
        graceful_deadline = started + drain_timeout * 0.5
        server = self._server
        if server is not None:
            server.close()
        tasks = set(self._connections)
        if tasks:
            await asyncio.wait(tasks, timeout=max(0.0, graceful_deadline - loop.time()))
        tasks.update(self._connections)
        for writer in self._writers:
            writer.transport.abort()
        for task in self._connections - self._closing_connections:
            task.cancel()
        if tasks:
            _, pending = await asyncio.wait(tasks, timeout=max(0.0, deadline - loop.time()))
            if pending:
                raise M6VerificationError("fault proxy handlers did not settle before shutdown")
            for task in tasks:
                if not task.cancelled():
                    task.result()
        if server is not None:
            try:
                async with asyncio.timeout_at(deadline):
                    await server.wait_closed()
            except TimeoutError as error:
                raise M6VerificationError("fault proxy listener did not close before shutdown") from error
        self._server = None
        if self._connection_close_failure is not None:
            raise M6VerificationError("fault proxy connection cleanup failed") from self._connection_close_failure
