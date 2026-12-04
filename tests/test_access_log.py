"""Access log: format, sampling, dropping, and the wiring into a request.

The logger is tested with an explicit stream so nothing writes to the test
process's stderr, and one integration test drives a real request through the
server to prove the request path actually reaches it.
"""

from __future__ import annotations

import asyncio
import io
import json
import threading
import time
import unittest

from keel.config.snapshot import Config
from keel.obs.access import AccessLogger, new_request_id
from keel.runtime.server import Server


class LoggerTests(unittest.TestCase):
    def make(self, **kwargs) -> tuple[AccessLogger, io.StringIO]:
        stream = io.StringIO()
        kwargs.setdefault("start", False)
        logger = AccessLogger(stream=stream, **kwargs)
        self.addCleanup(logger.close)
        return logger, stream

    def lines(self, stream: io.StringIO) -> list[dict]:
        return [json.loads(line) for line in stream.getvalue().splitlines() if line]

    def test_record_is_json_lines_with_the_documented_fields(self):
        logger, stream = self.make(worker="w2")
        logger.record(
            method="GET",
            path="/api/users",
            status=200,
            duration=0.0124,
            bytes_sent=842,
            client="1.2.3.4",
        )
        logger.flush()
        (entry,) = self.lines(stream)
        self.assertEqual(entry["method"], "GET")
        self.assertEqual(entry["path"], "/api/users")
        self.assertEqual(entry["status"], 200)
        self.assertEqual(entry["dur_ms"], 12.4)
        self.assertEqual(entry["bytes"], 842)
        self.assertEqual(entry["client"], "1.2.3.4")
        self.assertEqual(entry["worker"], "w2")
        self.assertEqual(entry["logger"], "keel.access")
        self.assertTrue(entry["ts"].endswith("Z"))
        self.assertTrue(entry["request_id"])

    def test_sampling_drops_successes_but_never_errors(self):
        logger, stream = self.make(sample_rate=0.0)
        for _ in range(20):
            logger.record(method="GET", path="/ok", status=200, duration=0.001)
        logger.record(method="GET", path="/boom", status=500, duration=0.001)
        logger.flush()
        entries = self.lines(stream)
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0]["status"], 500)
        self.assertEqual(logger.sampled_out, 20)

    def test_full_queue_drops_and_counts(self):
        logger, stream = self.make(capacity=2, batch=10**6)
        for index in range(5):
            logger.record(method="GET", path=f"/{index}", status=200, duration=0.001)
        self.assertEqual(logger.dropped, 3)
        self.assertEqual(logger.pending, 2)
        logger.flush()
        self.assertEqual(len(self.lines(stream)), 2)

    def test_flusher_thread_writes_in_batches(self):
        stream = io.StringIO()
        logger = AccessLogger(stream=stream, interval=0.02, batch=3)
        try:
            for index in range(6):
                logger.record(method="GET", path=f"/{index}", status=200, duration=0.001)
            deadline = time.time() + 2
            while time.time() < deadline and len(self.lines(stream)) < 6:
                time.sleep(0.01)
            self.assertEqual(len(self.lines(stream)), 6)
        finally:
            logger.close()

    def test_close_flushes_and_stops_the_thread(self):
        stream = io.StringIO()
        logger = AccessLogger(stream=stream, interval=10.0)
        logger.record(method="GET", path="/x", status=200, duration=0.001)
        logger.close()
        self.assertEqual(len(self.lines(stream)), 1)
        logger.record(method="GET", path="/after", status=200, duration=0.001)
        self.assertEqual(logger.dropped, 1)

    def test_a_broken_stream_does_not_raise(self):
        class Broken:
            def write(self, _data):
                raise OSError("disk full")

            def flush(self):
                pass

        logger = AccessLogger(stream=Broken(), start=False)
        logger.record(method="GET", path="/x", status=200, duration=0.001)
        logger.flush()  # must not raise
        self.assertEqual(logger.write_errors, 1)

    def test_request_ids_are_unique_and_time_prefixed(self):
        ids = [new_request_id() for _ in range(100)]
        self.assertEqual(len(set(ids)), 100)
        # Same millisecond, same prefix: that is what makes them sortable.
        self.assertLessEqual(len({i[:11] for i in ids}), 2)


class WiringTests(unittest.IsolatedAsyncioTestCase):
    async def test_a_request_produces_one_line(self):
        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"ok"})

        stream = io.StringIO()
        access = AccessLogger(stream=stream, start=False)
        config = Config(
            host="127.0.0.1", port=0, lifespan=False, metrics_bind="", access_log=True
        )
        server = Server(config, app, access=access)
        await server.start()
        try:
            port = server._server.sockets[0].getsockname()[1]
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write(
                b"GET /hello?token=secret HTTP/1.1\r\nHost: t\r\n"
                b"X-Request-ID: abc-123\r\nConnection: close\r\n\r\n"
            )
            await writer.drain()
            await reader.read()
            writer.close()
        finally:
            await server.shutdown(timeout=5)

        entries = [json.loads(line) for line in stream.getvalue().splitlines() if line]
        self.assertEqual(len(entries), 1)
        entry = entries[0]
        self.assertEqual(entry["path"], "/hello")  # query strings are not logged
        self.assertEqual(entry["status"], 200)
        self.assertEqual(entry["request_id"], "abc-123")
        self.assertEqual(entry["proto"], "HTTP/1.1")
        self.assertNotIn("token", json.dumps(entry))

    async def test_untrusted_request_id_is_replaced(self):
        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 204, "headers": []})
            await send({"type": "http.response.body", "body": b""})

        stream = io.StringIO()
        access = AccessLogger(stream=stream, start=False)
        config = Config(
            host="127.0.0.1",
            port=0,
            lifespan=False,
            metrics_bind="",
            access_log=True,
            trust_request_id=False,
        )
        server = Server(config, app, access=access)
        await server.start()
        try:
            port = server._server.sockets[0].getsockname()[1]
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write(
                b"GET / HTTP/1.1\r\nHost: t\r\nX-Request-ID: spoofed\r\nConnection: close\r\n\r\n"
            )
            await writer.drain()
            await reader.read()
            writer.close()
        finally:
            await server.shutdown(timeout=5)

        entry = json.loads(stream.getvalue().splitlines()[0])
        self.assertNotEqual(entry["request_id"], "spoofed")
        self.assertTrue(entry["request_id"])


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
