"""Test doubles.

``MemoryTransport`` lets the whole HTTP layer be exercised without sockets:
feed bytes in, inspect bytes out. Real-socket coverage lives in
``test_integration.py``.
"""

from __future__ import annotations

import asyncio

from keel.config.snapshot import Config
from keel.runtime.server import Server


class MemoryTransport(asyncio.Transport):
    def __init__(self) -> None:
        super().__init__()
        self.out = bytearray()
        self.closed = False
        self.aborted = False
        self.reading_paused = False
        self._protocol = None
        self._loop = None
        self._extra = {
            "peername": ("127.0.0.1", 54321),
            "sockname": ("127.0.0.1", 8000),
            "socket": None,
        }

    def bind(self, protocol) -> None:
        self._protocol = protocol
        self._loop = asyncio.get_running_loop()

    # ---- asyncio.Transport --------------------------------------------
    def write(self, data) -> None:  # type: ignore[override]
        if self.closed:
            raise ConnectionResetError("transport closed")
        self.out += data

    def writelines(self, chunks) -> None:
        for chunk in chunks:
            self.write(chunk)

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        if self._protocol is not None and self._loop is not None:
            self._loop.call_soon(self._protocol.connection_lost, None)

    def abort(self) -> None:
        self.aborted = True
        self.close()

    def is_closing(self) -> bool:
        return self.closed

    def get_extra_info(self, name, default=None):
        return self._extra.get(name, default)

    def set_write_buffer_limits(self, high=None, low=None) -> None:
        pass

    def get_write_buffer_size(self) -> int:
        return 0

    def can_write_eof(self) -> bool:
        return False

    def pause_reading(self) -> None:
        self.reading_paused = True

    def resume_reading(self) -> None:
        self.reading_paused = False

    # ---- test helpers --------------------------------------------------
    @property
    def text(self) -> str:
        return self.out.decode("latin-1")

    def take(self) -> bytes:
        data = bytes(self.out)
        self.out.clear()
        return data


def make_server(app, **config_kwargs) -> Server:
    config_kwargs.setdefault("lifespan", False)
    # Tests must not fight over a fixed port; the endpoint has its own tests.
    config_kwargs.setdefault("metrics_bind", "")
    config_kwargs.setdefault("access_log", False)
    return Server(Config(**config_kwargs), app)


async def open_connection(app, **config_kwargs):
    """Return (protocol, transport) wired together, without listening."""
    from keel.protocol.http1 import HTTP1Protocol

    server = make_server(app, **config_kwargs)
    protocol = HTTP1Protocol(server)
    transport = MemoryTransport()
    transport.bind(protocol)
    protocol.connection_made(transport)
    return protocol, transport


async def pump(protocol, data: bytes = b"", timeout: float = 2.0) -> None:
    """Feed data and wait until the connection pump goes idle."""
    if data:
        protocol.data_received(data)
    task = protocol._task
    if task is not None and not task.done():
        await asyncio.wait_for(asyncio.shield(task), timeout)
