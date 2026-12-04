"""One process, several applications: matching, prefix stripping, lifecycle.

The interesting assertions are not "does /api work" but "does a WSGI app and an
ASGI app coexist in one worker without either seeing the other's prefix" - the
feature the project exists for.
"""

from __future__ import annotations

import asyncio
import unittest

from keel.apps.router import AppSpec, Mount, Router, build_router, strip_mount
from keel.config.loader import build as build_config, load_file
from keel.config.snapshot import Config
from keel.errors import ConfigError
from keel.runtime.server import Server
from tests import fake_apps

import tempfile
from pathlib import Path


def _router(*specs) -> Router:
    mounts = []
    for spec in specs:
        adapter = object()
        mounts.append(Mount(spec=spec, adapter=adapter, script_name=spec.mount))
    return Router(mounts)


class MatchTests(unittest.TestCase):
    def test_longest_prefix_wins(self):
        router = _router(
            AppSpec(name="root", module="x", mount=""),
            AppSpec(name="api", module="y", mount="/api"),
        )
        self.assertEqual(router.match("h", "/").spec.name, "root")
        self.assertEqual(router.match("h", "/api").spec.name, "api")
        self.assertEqual(router.match("h", "/api/users").spec.name, "api")
        # A prefix only matches on a segment boundary.
        self.assertEqual(router.match("h", "/apifoo").spec.name, "root")

    def test_exact_host_beats_wildcard(self):
        router = _router(
            AppSpec(name="wild", module="x", mount=""),
            AppSpec(name="tenant", module="y", mount="", hosts=("api.example.com",)),
        )
        self.assertEqual(router.match("api.example.com", "/x").spec.name, "tenant")
        self.assertEqual(router.match("API.EXAMPLE.COM:8433", "/x").spec.name, "tenant")
        self.assertEqual(router.match("other.example.com", "/x").spec.name, "wild")
        self.assertEqual(router.match(None, "/x").spec.name, "wild")

    def test_host_mismatch_without_wildcard_is_no_match(self):
        router = _router(
            AppSpec(name="tenant", module="y", mount="/", hosts=("a.example",))
        )
        self.assertIsNone(router.match("b.example", "/"))

    def test_mount_normalisation(self):
        self.assertEqual(AppSpec.from_config(0, {"module": "x", "mount": "/api/"}).mount, "/api")
        self.assertEqual(AppSpec.from_config(0, {"module": "x", "mount": "/"}).mount, "")
        with self.assertRaises(ConfigError):
            AppSpec.from_config(0, {"module": "x", "mount": "api"})

    def test_strip_mount(self):
        self.assertEqual(strip_mount("/api/users", "/api"), "/users")
        self.assertEqual(strip_mount("/api", "/api"), "/")
        self.assertEqual(strip_mount("/users", ""), "/users")


class ConfigTests(unittest.TestCase):
    def test_apps_are_loaded_from_toml(self):
        with tempfile.NamedTemporaryFile("w", suffix=".toml", delete=False) as handle:
            handle.write(
                """
                port = 9001
                [[apps]]
                name = "api"
                module = "myapp.asgi:app"
                mount = "/api"

                [[apps]]
                name = "legacy"
                module = "myapp.wsgi:app"
                interface = "wsgi"
                optional = true
                """
            )
            path = Path(handle.name)
        try:
            raw = load_file(path)
            self.assertEqual(len(raw["apps"]), 2)
            cfg = build_config(path)
            self.assertEqual(len(cfg.apps), 2)
            self.assertEqual(cfg.apps[0]["name"], "api")
        finally:
            path.unlink(missing_ok=True)

    def test_duplicate_names_are_rejected(self):
        cfg = Config(
            apps=(
                {"name": "dup", "module": "a:b"},
                {"name": "dup", "module": "c:d"},
            )
        )
        with self.assertRaises(Exception):
            cfg.validate()

    def test_missing_module_is_rejected(self):
        with self.assertRaises(ConfigError):
            Config(apps=({"name": "x"},)).validate()


async def _start(apps, **kwargs):
    kwargs.setdefault("lifespan", False)
    kwargs.setdefault("metrics_bind", "")
    kwargs.setdefault("access_log", False)
    config = Config(host="127.0.0.1", port=0, apps=tuple(apps), **kwargs)
    server = Server(config, None)
    await server.start()
    port = server._server.sockets[0].getsockname()[1]
    return server, port


async def _get(port: int, path: str, host: str = "t") -> tuple[int, bytes]:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        writer.write(
            f"GET {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n".encode()
        )
        await writer.drain()
        head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 5)
        status = int(head.split(b" ")[1])
        body = b""
        for line in head.split(b"\r\n"):
            if line.lower().startswith(b"content-length:"):
                body = await asyncio.wait_for(
                    reader.readexactly(int(line.split(b":")[1])), 5
                )
        return status, body
    finally:
        writer.close()


class RoutingTests(unittest.IsolatedAsyncioTestCase):
    async def test_wsgi_and_asgi_in_one_process(self):
        server, port = await _start(
            [
                {"name": "api", "module": "tests.fake_apps:asgi_app", "mount": "/api"},
                {"name": "web", "module": "tests.fake_apps:wsgi_app", "mount": "/"},
            ]
        )
        try:
            status, body = await _get(port, "/api/users")
            self.assertEqual(status, 200)
            self.assertEqual(body, b"asgi '/api' '/users'")

            status, body = await _get(port, "/about")
            self.assertEqual(status, 200)
            self.assertEqual(body, b"wsgi '' '/about'")

            # The mount root reaches the ASGI app as "/", not "".
            status, body = await _get(port, "/api")
            self.assertEqual(status, 200)
            self.assertEqual(body, b"asgi '/api' '/'")
        finally:
            await server.shutdown(timeout=5)

    async def test_unmatched_path_is_404_from_the_server(self):
        server, port = await _start(
            [{"name": "api", "module": "tests.fake_apps:asgi_app", "mount": "/api"}]
        )
        try:
            status, body = await _get(port, "/nope")
            self.assertEqual(status, 404)
            self.assertEqual(body, b"Not Found")
            # ... and the app itself is still reachable.
            status, _ = await _get(port, "/api/x")
            self.assertEqual(status, 200)
        finally:
            await server.shutdown(timeout=5)

    async def test_host_routing(self):
        server, port = await _start(
            [
                {"name": "tenant", "module": "tests.fake_apps:asgi_app",
                 "mount": "", "hosts": ["api.example.com"]},
                {"name": "web", "module": "tests.fake_apps:wsgi_app", "mount": "/"},
            ]
        )
        try:
            status, body = await _get(port, "/x", host="api.example.com")
            self.assertEqual(status, 200)
            self.assertTrue(body.startswith(b"asgi"), body)

            status, body = await _get(port, "/x", host="other.example")
            self.assertEqual(status, 200)
            self.assertTrue(body.startswith(b"wsgi"), body)
        finally:
            await server.shutdown(timeout=5)

    async def test_optional_app_failure_does_not_break_the_boot(self):
        server, port = await _start(
            [
                {"name": "broken", "module": "tests.fake_apps:does_not_exist",
                 "mount": "/broken", "optional": True},
                {"name": "web", "module": "tests.fake_apps:wsgi_app", "mount": "/"},
            ]
        )
        try:
            self.assertEqual(len(server.router), 1)
            status, _ = await _get(port, "/anything")
            self.assertEqual(status, 200)
        finally:
            await server.shutdown(timeout=5)

    async def test_required_app_failure_aborts(self):
        with self.assertRaises(Exception):
            await _start(
                [
                    {"name": "broken", "module": "tests.fake_apps:does_not_exist",
                     "mount": "/broken"},
                ]
            )

    async def test_lifespan_runs_in_order_and_reverses_on_shutdown(self):
        fake_apps.events.clear()
        server, port = await _start(
            [
                {"name": "one", "module": "tests.fake_apps:lifespan_one", "mount": "/one"},
                {"name": "two", "module": "tests.fake_apps:lifespan_two", "mount": "/two"},
            ],
            lifespan=True,
        )
        try:
            self.assertEqual(fake_apps.events, ["one:start", "two:start"])
        finally:
            await server.shutdown(timeout=5)
        self.assertEqual(
            fake_apps.events, ["one:start", "two:start", "two:stop", "one:stop"]
        )


class RouterBuildTests(unittest.TestCase):
    def test_build_router_imports_by_string(self):
        router = build_router(
            [
                AppSpec(name="api", module="tests.fake_apps:asgi_app", mount="/api"),
                AppSpec(name="web", module="tests.fake_apps:wsgi_app", mount=""),
            ],
            lambda obj, spec: (obj, None),
        )
        self.assertEqual(router.match("h", "/api/x").adapter, fake_apps.asgi_app)
        self.assertEqual(router.match("h", "/").adapter, fake_apps.wsgi_app)
        self.assertIn("api@*/api", router.describe())


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
