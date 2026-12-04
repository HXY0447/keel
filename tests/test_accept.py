"""Accepting from a socket that other processes also accept() on.

Windows makes this the dangerous path: when the kernel socket ends up in
blocking mode, a worker that was woken for a connection another worker won stays
parked inside ``accept()``. Because asyncio calls ``accept()`` on the loop
thread, that worker stops sending heartbeats, stops reading DRAIN, and can only
be killed - a graceful shutdown turns into a SIGTERM.

The test below reproduces the condition deterministically (a *blocking* listener,
which is exactly what the kernel looks like when it misbehaves) and asserts the
two properties that matter: the loop keeps running while the acceptor parks, and
the connection is still served.
"""

from __future__ import annotations

import asyncio
import socket
import unittest
from unittest import mock

from keel.config.snapshot import Config
from keel.runtime import server as server_mod
from keel.runtime.server import Server


async def hello_app(scope, receive, send):
    if scope["type"] != "http":  # pragma: no cover - lifespan
        return
    await receive()
    await send(
        {
            "type": "http.response.start",
            "status": 200,
            "headers": [(b"content-length", b"2")],
        }
    )
    await send({"type": "http.response.body", "body": b"ok"})


def _listener(*, blocking: bool) -> tuple[socket.socket, int]:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("127.0.0.1", 0))
    sock.listen(64)
    sock.setblocking(blocking)
    return sock, sock.getsockname()[1]


class ThreadedAcceptTests(unittest.IsolatedAsyncioTestCase):
    async def test_blocking_listener_does_not_freeze_the_loop(self):
        listener, port = _listener(blocking=True)
        self.addCleanup(listener.close)
        server = Server(
            Config(workers=2, port=port, lifespan=False, metrics_bind="", access_log=False),
            hello_app,
            listener=listener,
        )

        ticks = 0

        async def ticker() -> None:
            nonlocal ticks
            while True:
                await asyncio.sleep(0.005)
                ticks += 1

        beat = asyncio.create_task(ticker())
        self.addCleanup(beat.cancel)

        with mock.patch.object(server_mod, "_THREADED_ACCEPT", True):
            await server.start()

            # The listener is never handed to the loop in this mode: asyncio
            # would call accept() on the loop thread.
            self.assertIsNone(server._server)
            self.assertIsNotNone(server._acceptor)
            self.assertTrue(server._acceptor.is_alive())

            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write(b"GET / HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n")
            await writer.drain()
            response = await asyncio.wait_for(reader.read(1024), timeout=5)
            writer.close()
            self.assertTrue(response.startswith(b"HTTP/1.1 200"), response)

            # The acceptor is now parked in a *blocking* accept(). If that call
            # were on the loop thread this sleep would never return.
            before = ticks
            await asyncio.sleep(0.2)
            self.assertGreater(ticks, before, "the event loop stopped turning")
            self.assertTrue(server._acceptor.is_alive())

            clean = await server.shutdown(timeout=2)
            self.assertTrue(clean)

        # A blocked accept() is woken by the next connection, which is how the
        # thread gets to observe the stop flag. Nothing is served at this point.
        with socket.create_connection(("127.0.0.1", port), timeout=2):
            pass
        server._acceptor.join(3)
        self.assertFalse(server._acceptor.is_alive(), "acceptor thread did not exit")

    async def test_standalone_listener_still_uses_the_loop(self):
        """Without a shared descriptor asyncio's own accept loop is used."""
        server = Server(Config(port=0, lifespan=False, metrics_bind="", access_log=False), hello_app)
        await server.start()
        try:
            self.assertIsNotNone(server._server)
            self.assertIsNone(server._acceptor)
        finally:
            await server.shutdown(timeout=2)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
