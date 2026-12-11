"""HTTP/1.1 connection driver.

One asyncio protocol instance per TCP connection. Requests on a connection are
processed strictly serially: pipelined bytes stay buffered inside the parser
until the current response completes, which keeps response ordering correct
without any application-visible concurrency.
"""

from __future__ import annotations

import asyncio
import time

from keel.errors import ClientDisconnected
from keel.log import get_logger
from keel.protocol.cycle import RequestCycle
from urllib.parse import unquote_to_bytes

from keel.protocol.events import (
    NEED_DATA,
    PAUSED,
    BodyChunk,
    BodyComplete,
    ConnectionClosed,
    Header,
    HeadersComplete,
    ParseError,
    RequestStart,
)
from keel.protocol.parser import create_parser
from keel.protocol.errors import reason_phrase
from keel.obs.access import new_request_id
from keel.protocol.writer import ResponseWriter, http_date

log = get_logger("protocol.http1")

_HIGH_WATERMARK = 64 * 1024
_ROUTE_OTHER = "__default__"
#: Sentinel from the router: the path matched nothing, answer 404 ourselves.
_NO_MATCH = object()


class HTTP1Protocol(asyncio.Protocol):
    def __init__(self, server) -> None:
        self.server = server
        self.config = server.config
        self.metrics = server.metrics
        self.parser = None
        self.transport: asyncio.Transport | None = None

        self._loop: asyncio.AbstractEventLoop | None = None
        self._closed = False
        self._closing = False
        self._processing = False
        self._task: asyncio.Task | None = None
        self._cycle: RequestCycle | None = None
        self._timer: asyncio.TimerHandle | None = None
        self._keep_alive = True
        self._draining = False
        self._requests = 0
        self._inflight = 0
        self._drained = 0
        self._reading_paused = False
        self._request_id = ""
        self._app_name = ""
        self._http_version = "1.1"
        self._secure = False
        self._connected_at = 0.0

        self._data_event = asyncio.Event()
        self.disconnected = asyncio.Event()
        self._write_paused = False
        self._write_resumed = asyncio.Event()
        self._write_resumed.set()

    # ---- asyncio.Protocol ---------------------------------------------
    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self.transport = transport  # type: ignore[assignment]
        self._loop = asyncio.get_running_loop()
        try:
            self._secure = transport.get_extra_info("ssl_object") is not None
        except (AttributeError, NotImplementedError):  # pragma: no cover
            self._secure = False
        self._connected_at = time.monotonic()
        try:
            transport.set_write_buffer_limits(high=_HIGH_WATERMARK)
        except (AttributeError, NotImplementedError):  # pragma: no cover
            pass
        self.parser = create_parser(self.config)
        self._arm_timer(self.config.header_timeout, self._on_header_timeout)
        self.metrics.counter(
            "keel_connections_total", "Accepted connections", ("proto",)
        ).inc(proto="http/1.1")
        self.metrics.gauge("keel_connections_active", "Open connections").inc()
        self.server._register(self)

    def data_received(self, data: bytes) -> None:
        if self._closed or self.parser is None:
            return
        if not self._processing and self._requests > 0 and self._cycle is None:
            # First bytes of a subsequent request: switch from the idle
            # timeout to the stricter header timeout.
            self._arm_timer(self.config.header_timeout, self._on_header_timeout)
        self.parser.feed_data(data)
        self._data_event.set()
        self._ensure_processing()

    def eof_received(self) -> bool:
        if self.parser is not None and not self._closed:
            self.parser.feed_data(b"")
        self._data_event.set()
        # Half-close is a TCP concept. Over TLS asyncio ignores a True return and
        # logs a warning, so say "close after EOF" instead of pretending.
        return not self._secure

    def connection_lost(self, exc: Exception | None) -> None:
        if self._requests == 0 and self._draining:
            # Worth a line: it means a connection was closed while its worker
            # was draining and it never served anything.
            log.debug("connection closed while draining before any request: %r", exc)
        self._closed = True
        self._cancel_timer()
        self.disconnected.set()
        self._data_event.set()
        # A writer parked in drain() would otherwise never be woken: the loop
        # stops calling resume_writing() once the connection is gone, so the
        # application (and its thread) would wait forever.
        self._write_paused = False
        self._write_resumed.set()
        duration = time.monotonic() - self._connected_at
        self.metrics.gauge("keel_connections_active", "Open connections").dec()
        self.metrics.histogram(
            "keel_connection_duration_seconds",
            "Connection lifetime",
            ("proto",),
        ).observe(duration, proto="http/1.1")
        self.server._unregister(self)

    def pause_writing(self) -> None:
        self._write_paused = True
        self._write_resumed.clear()

    def resume_writing(self) -> None:
        self._write_paused = False
        self._write_resumed.set()

    # ---- public surface used by writer/cycle --------------------------
    @property
    def keep_alive(self) -> bool:
        return self._keep_alive and not self._closed and not self._draining

    @property
    def inflight(self) -> int:
        """Requests currently being handled on this connection."""
        return self._inflight

    @property
    def draining(self) -> bool:
        return self._draining

    @property
    def http_version(self) -> str:
        """Version of the request currently being served (for response framing)."""
        return self._http_version

    @property
    def scheme(self) -> str:
        if self.transport is None:
            return "http"
        try:
            if self.transport.get_extra_info("ssl_object") is not None:
                return "https"
        except (AttributeError, NotImplementedError):  # pragma: no cover
            pass
        return "http"

    def write(self, data: bytes) -> None:
        if not data:
            return
        if self._closed or self.transport is None or self.transport.is_closing():
            raise ClientDisconnected("connection closed")
        try:
            self.transport.write(data)
        except Exception as exc:  # pragma: no cover - transport level
            self.abort()
            raise ClientDisconnected(str(exc)) from exc

    async def drain(self) -> None:
        if self._closed:
            raise ClientDisconnected("connection closed")
        if self._write_paused:
            self._write_resumed.clear()
            await self._write_resumed.wait()
            if self._closed:
                raise ClientDisconnected("connection closed")

    async def wait_data(self) -> None:
        if self._closed:
            raise ClientDisconnected("connection closed")
        self._data_event.clear()
        await self._data_event.wait()
        if self._closed:
            raise ClientDisconnected("connection closed")

    async def wait_disconnect(self) -> None:
        await self.disconnected.wait()

    def mark_disconnected(self) -> None:
        self.disconnected.set()

    def close_after_response(self) -> None:
        """Keep-alive is not safe after this response (unread request body)."""
        self._keep_alive = False

    def pause_reading(self) -> None:
        if not self._reading_paused and self.transport is not None:
            self._reading_paused = True
            try:
                self.transport.pause_reading()
            except (AttributeError, NotImplementedError):  # pragma: no cover
                pass

    def resume_reading(self) -> None:
        if self._reading_paused and self.transport is not None:
            self._reading_paused = False
            try:
                self.transport.resume_reading()
            except (AttributeError, NotImplementedError):  # pragma: no cover
                pass

    def abort(self) -> None:
        self._closed = True
        self._cancel_timer()
        self.disconnected.set()
        if self.transport is not None and not self.transport.is_closing():
            self.transport.abort()

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._cancel_timer()
        self.disconnected.set()
        if self.transport is not None and not self.transport.is_closing():
            self.transport.close()

    def begin_drain(self, *, idle_grace: float = 0.0) -> None:
        """Stop taking new requests; finish what is already here."""
        self._draining = True
        self._keep_alive = False
        if self._cycle is not None or self._processing:
            return
        if idle_grace > 0:
            # The connection may have been accepted microseconds ago with a
            # request still on the wire. Closing now would turn that request
            # into a connection reset; giving it a moment costs nothing and is
            # the difference between a clean reload and a dropped request.
            self._arm_timer(idle_grace, self._on_drain_idle)
            return
        self.close()

    def _on_drain_idle(self) -> None:
        self._timer = None
        if self._cycle is None and not self._processing:
            self.close()

    # ---- request pump --------------------------------------------------
    def _ensure_processing(self) -> None:
        if self._processing or self._closed:
            return
        if self._task is not None and not self._task.done():
            return
        self._task = self._loop.create_task(self._process())

    async def _process(self) -> None:
        if self._processing:
            return
        self._processing = True
        try:
            while not self._closed:
                event = self.parser.next_event()
                if event is NEED_DATA:
                    break
                if event is PAUSED:
                    if self.parser.can_recycle():
                        self.parser.start_next_cycle()
                        if self._draining:
                            break
                        self._arm_timer(self.config.idle_timeout, self._on_idle_timeout)
                        continue
                    break
                if isinstance(event, ParseError):
                    self._fail(event.status, event.message)
                    break
                if isinstance(event, ConnectionClosed):
                    self.close()
                    break
                if isinstance(event, (BodyChunk, BodyComplete)):
                    # Leftover body from a request we answered early. Discard a
                    # bounded amount so the connection can be reused; beyond
                    # that, closing is cheaper than buffering.
                    if isinstance(event, BodyChunk):
                        self._drained += len(event.data)
                    if self._drained > self.config.max_drain_bytes:
                        self.close()
                        break
                    continue
                if isinstance(event, Header):
                    continue
                if isinstance(event, RequestStart):
                    keep = await self._handle_request(event)
                    if self._closed:
                        break
                    if not keep:
                        self.close()
                        break
                    continue
        except asyncio.CancelledError:  # pragma: no cover - shutdown path
            raise
        except Exception:  # pragma: no cover - defensive
            log.exception("unhandled error in connection pump")
            self.abort()
        finally:
            self._processing = False

    async def _read_head(self) -> tuple[list[tuple[bytes, bytes]], HeadersComplete] | None:
        headers: list[tuple[bytes, bytes]] = []
        while True:
            event = self.parser.next_event()
            if isinstance(event, Header):
                headers.append((event.name, event.value))
                continue
            if isinstance(event, HeadersComplete):
                return headers, event
            if event is NEED_DATA:
                try:
                    await self.wait_data()
                except ClientDisconnected:
                    return None
                continue
            if isinstance(event, ParseError):
                self._fail(event.status, event.message)
                return None
            self._fail(400, "Malformed request")
            return None

    async def _handle_request(self, start: RequestStart) -> bool:
        head = await self._read_head()
        if head is None:
            return False
        headers, complete = head
        self._cancel_timer()
        self._requests += 1
        self._drained = 0
        self._keep_alive = complete.keep_alive and not self._draining

        self._http_version = start.http_version
        self._request_id = self._resolve_request_id(headers)
        mount = self._resolve_mount(start, headers)
        if mount is _NO_MATCH:
            # The router owns the 404: an application must never be asked about
            # a path it did not claim.
            await self._not_found(start)
            return self._keep_alive

        if mount is not None and mount is not _NO_MATCH:
            self._app_name = mount.spec.name
        writer = ResponseWriter(self, head_request=start.method == b"HEAD")
        cycle = RequestCycle(
            self,
            start,
            headers,
            writer,
            expect_continue=complete.expect_continue,
            mount=mount,
        )
        self._cycle = cycle
        self._inflight += 1
        started = time.monotonic()
        try:
            await self._run_app(cycle)
        except asyncio.TimeoutError:
            cycle.timed_out = True
            self._http_errors().inc(code="500", phase="app")
            log.warning("request timed out after %.1fs", self.config.request_timeout or 0)
        except ClientDisconnected:
            self._client_disconnects().inc(phase="app")
        except Exception:
            log.exception("application raised")
            self._http_errors().inc(code="500", phase="app")
        finally:
            self._inflight -= 1
            try:
                await cycle.finish()
            except Exception:  # pragma: no cover - best effort
                self.abort()
            self._cycle = None
            self._record_request(start, cycle, started)

        if self._draining:
            return False
        if self._keep_alive:
            self._arm_timer(self.config.idle_timeout, self._on_idle_timeout)
        return self._keep_alive

    async def _run_app(self, cycle: RequestCycle) -> None:
        coro = cycle.adapter.handle(cycle)
        timeout = self.config.request_timeout
        if not timeout or timeout <= 0:
            await coro
            return
        task = self._loop.create_task(coro)
        done, pending = await asyncio.wait({task}, timeout=timeout)
        if pending:
            task.cancel()
            task.add_done_callback(_consume_task)
            raise asyncio.TimeoutError
        task.result()

    def _resolve_request_id(self, headers) -> str:
        """Correlate this request with the caller's logs when it asks us to."""
        if not self.config.trust_request_id:
            return new_request_id()
        for name, value in headers:
            if name.lower() == b"x-request-id":
                candidate = value.decode("latin-1").strip()
                # Bounded and printable: an id ends up in log lines, and a raw
                # header must not be able to inject newlines or blow up a line.
                if 0 < len(candidate) <= 200 and candidate.isprintable():
                    return candidate
                break
        return new_request_id()

    # ---- routing -------------------------------------------------------
    def _resolve_mount(self, start: RequestStart, headers) -> object:
        router = self.server.router
        if router is None:
            return None
        raw_path = start.target.partition(b"?")[0]
        path = unquote_to_bytes(raw_path).decode("utf-8", "surrogateescape")
        host = None
        for name, value in headers:
            if name.lower() == b"host":
                host = value.decode("latin-1")
                break
        mount = router.match(host, path)
        return mount if mount is not None else _NO_MATCH

    async def _not_found(self, start: RequestStart) -> None:
        started = time.monotonic()
        body = b"Not Found"
        head = (
            b"HTTP/1.1 404 Not Found\r\n"
            b"content-type: text/plain; charset=utf-8\r\n"
            b"content-length: %d\r\n" % len(body)
        )
        if self.server.config.server_header:
            head += b"server: " + self.server.config.server_header.encode("latin-1") + b"\r\n"
        head += b"date: " + http_date() + b"\r\n"
        head += b"\r\n"
        try:
            self.write(head if start.method == b"HEAD" else head + body)
        except ClientDisconnected:
            self.close()
            return
        self._keep_alive = False
        if self.server.access is not None:
            peer = None
            if self.transport is not None:
                peer = self.transport.get_extra_info("peername")
            self.server.access.record(
                method=start.method.decode("ascii", "replace"),
                path=start.target.partition(b"?")[0].decode("latin-1"),
                status=404,
                duration=time.monotonic() - started,
                client=str(peer[0]) if isinstance(peer, tuple) else None,
                proto=f"HTTP/{start.http_version}",
                request_id=self._request_id,
            )
        self.close()

    # ---- error paths ---------------------------------------------------
    def _fail(self, status: int, message: str) -> None:
        if self._closed:
            return
        self._http_errors().inc(code=str(status), phase="parse")
        body = message.encode("utf-8", "replace")[:512]
        head = (
            f"HTTP/1.1 {status} {reason_phrase(status).decode('latin-1')}\r\n"
            f"content-type: text/plain; charset=utf-8\r\n"
            f"content-length: {len(body)}\r\n"
            f"connection: close\r\n\r\n"
        ).encode("latin-1")
        try:
            self.write(head + body)
        except ClientDisconnected:
            return
        self._keep_alive = False
        self._closed = True
        self._cancel_timer()
        self.disconnected.set()
        if self.transport is not None and not self.transport.is_closing():
            self.transport.close()

    def _on_header_timeout(self) -> None:
        self._timer = None
        if self._closed or self._cycle is not None:
            return
        self._fail(408, "Request header timeout")

    def _on_idle_timeout(self) -> None:
        self._timer = None
        if self._closed or self._cycle is not None:
            return
        self.close()

    # ---- timers and metrics -------------------------------------------
    def _arm_timer(self, seconds: float, callback) -> None:
        self._cancel_timer()
        if seconds and seconds > 0 and not self._closed:
            self._timer = self._loop.call_later(seconds, callback)

    def _cancel_timer(self) -> None:
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None

    def _record_request(self, start: RequestStart, cycle, started: float) -> None:
        status = cycle.status
        method = start.method.decode("ascii", "replace")
        duration = time.monotonic() - started
        self.metrics.counter(
            "keel_requests_total",
            "HTTP requests",
            ("method", "route", "status"),
        ).inc(method=method, route=_ROUTE_OTHER, status=f"{status // 100}xx")
        self.metrics.histogram(
            "keel_request_duration_seconds",
            "Request duration",
            ("method", "route"),
        ).observe(duration, method=method, route=_ROUTE_OTHER)
        access = self.server.access
        if access is not None:
            path_bytes = start.target.partition(b"?")[0]
            peer = None
            if self.transport is not None:
                try:
                    peer = self.transport.get_extra_info("peername")
                except (AttributeError, NotImplementedError):  # pragma: no cover
                    peer = None
            access.record(
                method=method,
                path=path_bytes.decode("latin-1"),
                status=status,
                duration=duration,
                bytes_sent=cycle.writer.bytes_sent,
                client=str(peer[0]) if isinstance(peer, tuple) else None,
                proto=f"HTTP/{start.http_version}",
                request_id=self._request_id,
                app=self._app_name,
            )

    def _http_errors(self):
        return self.metrics.counter(
            "keel_http_errors_total", "Server-generated error responses", ("code", "phase")
        )

    def _client_disconnects(self):
        return self.metrics.counter(
            "keel_client_disconnect_total", "Client disconnects", ("phase",)
        )


def _consume_task(task: asyncio.Task) -> None:
    if task.cancelled():
        return
    try:
        task.exception()
    except Exception:  # pragma: no cover
        pass
