"""Public entry point.

Two ways to run the same server:

* **supervised** - a master process owns signals, the config watcher and the
  worker table, and one or more workers serve traffic. This is what ``keel run``
  always does, including ``--workers 1``: a lone worker still benefits from
  crash replacement, ``SIGHUP`` reload and file watching.
* **in-process** - the calling process *is* the server (``asyncio.run(_serve)``).
  Used by the library default (``workers > 1`` is the only thing that forces
  supervision) and by ``--single-process``, which is what you want under a
  debugger or in a notebook where forking a threaded host is a bad idea.

``run()`` owns the event loop and the signal handlers in the in-process mode;
everything below it is loop-agnostic so tests and workers can drive the server
directly with ``Server.start()``.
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
    supervise: bool | None = None,
    **overrides: Any,
) -> int:
    """Start the server and block until shutdown.

    ``supervise=None`` (the default) keeps the library behaviour: supervision is
    used only when more than one worker is requested, so ``keel.run("app:app")``
    stays inside the calling process. The CLI passes ``supervise=True``
    explicitly, which is why it is supervised even for a single worker.
    """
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
    supervise = use_supervisor(cfg, supervise)
    if supervise:
        return _run_supervised(cfg, app)
    if cfg.workers > 1:
        # Without a master there is nobody to spawn or supervise the extras.
        raise ConfigError(
            "more than one worker requires the supervisor; "
            "drop --single-process or use --workers 1"
        )
    # Configure logging before the line below: _serve would do it, but then the
    # one message that explains what this mode gives up would be swallowed.
    setup_logging(cfg.log_level)
    log.info(
        "running in-process (no supervisor: no SIGHUP reload, no file watching)"
    )
    if cfg.access_log:
        log.info("access log -> %s", cfg.access_log_file or "stderr")
    return asyncio.run(_serve(cfg, app))


def use_supervisor(cfg: Config, supervise: bool | None) -> bool:
    """Decide between the master/worker model and running in this process.

    ``None`` means "the library default": only a worker count above one forces
    supervision, so ``keel.run("app:app")`` behaves exactly as it always has.
    The CLI passes ``True`` outright - a lone worker still wants SIGHUP reload,
    file watching and crash replacement, and those live in the master.
    """
    if supervise is None:
        return cfg.workers > 1
    return supervise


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

    # logrotate's postrotate hook, when this process owns the access log.
    usr1 = getattr(signal, "SIGUSR1", None)
    if usr1 is not None:
        try:
            loop.add_signal_handler(usr1, server.reopen_logs)
        except (NotImplementedError, RuntimeError, AttributeError):  # pragma: no cover
            pass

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
