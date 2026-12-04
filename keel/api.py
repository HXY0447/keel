"""Public entry point.

``run()`` owns the event loop and the signal handlers; everything below it is
loop-agnostic so that tests (and later, supervised workers) can drive the
server directly with ``Server.start()``.
"""

from __future__ import annotations

import asyncio
import signal
from typing import Any

from keel.config.loader import build
from keel.config.snapshot import Config
from keel.errors import AppStartupError, BindError, ConfigError, ExitCode, KeelError
from keel.importer import import_app
from keel.log import get_logger, setup_logging
from keel.runtime.server import Server

log = get_logger("api")


def run(
    app: Any = None,
    *,
    interface: str | None = None,
    host: str | None = None,
    port: int | None = None,
    uds: str | None = None,
    fd: int | None = None,
    workers: int | None = None,
    threads: int | None = None,
    config: str | None = None,
    **overrides: Any,
) -> int:
    """Start the server in the current process and block until shutdown."""
    cfg = build(
        config,
        interface=interface,
        host=host,
        port=port,
        uds=uds,
        fd=fd,
        workers=workers,
        threads=threads,
        **overrides,
    )
    if app is None and not cfg.apps:
        raise ConfigError(
            "an application reference is required "
            "(or [[apps]] entries in the config file)"
        )
    if cfg.workers > 1:
        return _run_supervised(cfg, app)
    return asyncio.run(_serve(cfg, app))


def _run_supervised(cfg: Config, app: Any) -> int:
    """Run under the master/worker supervision model.

    Deliberately outside asyncio: the master must not own an event loop when it
    forks (see ``supervisor.arbiter``).
    """
    from keel.supervisor.arbiter import Arbiter

    try:
        return Arbiter(cfg, app).run()
    except KeelError as exc:
        log.error("%s", exc)
        return int(exc.exit_code)


async def _serve(cfg: Config, app: Any) -> int:
    setup_logging(cfg.log_level)
    app_obj = None
    if not cfg.apps:
        try:
            app_obj = import_app(app, interface=cfg.interface)
        except KeelError as exc:
            log.error("%s", exc)
            return int(exc.exit_code)

    server = Server(cfg, app_obj)
    loop = asyncio.get_running_loop()
    installed: list[int] = []

    def _stop() -> None:
        server.request_stop()

    # Windows has no SIGTERM on the console: Ctrl-C arrives as SIGINT and
    # Ctrl-Break as SIGBREAK, and without a handler for the latter the default
    # CRT action terminates the process without draining anything.
    stop_signals = [signal.SIGINT, signal.SIGTERM]
    sigbreak = getattr(signal, "SIGBREAK", None)
    if sigbreak is not None:
        stop_signals.append(sigbreak)
    for sig in stop_signals:
        try:
            loop.add_signal_handler(sig, _stop)
            installed.append(sig)
        except (NotImplementedError, RuntimeError, AttributeError):
            # Windows / non-main thread: fall back to a plain handler.
            try:
                signal.signal(sig, lambda *_: loop.call_soon_threadsafe(_stop))
                installed.append(sig)
            except (ValueError, OSError):  # pragma: no cover
                pass

    try:
        await server.serve()
    except AppStartupError as exc:
        log.error("application startup failed: %s", exc)
        return int(ExitCode.WORKER_BOOT)
    except BindError as exc:
        log.error("%s", exc)
        return int(ExitCode.BIND)
    except KeelError as exc:
        log.error("%s", exc)
        return int(exc.exit_code)
    except asyncio.CancelledError:  # pragma: no cover - external cancel
        return int(ExitCode.FATAL)
    finally:
        for sig in installed:
            try:
                loop.remove_signal_handler(sig)
            except (NotImplementedError, RuntimeError):  # pragma: no cover
                pass
    return int(ExitCode.OK)
