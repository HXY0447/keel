"""Keel — a pure-Python HTTP server for WSGI and ASGI.

M1 scope: HTTP/1.1 (h11), ASGI, ``run()`` API, and master/worker supervision
when ``workers > 1``.
"""

from __future__ import annotations

from keel.api import run
from keel.config.snapshot import Config
from keel.runtime.server import Server

__version__ = "0.0.1"

__all__ = ["run", "Config", "Server", "__version__"]
