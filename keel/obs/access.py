"""Access log: one JSON object per request, written off the request path.

A request must never wait for a log line. The rules that make that true:

* ``record()`` appends to a bounded queue and returns; it never formats JSON,
  never touches the stream and never blocks. Formatting 10k lines per second
  inside the event loop would show up as latency on unrelated requests;
* a dedicated flusher thread batches (100 ms, or 1000 records) into one write;
* when the queue is full the *record* is dropped and counted
  (``keel_access_log_dropped_total``) - the alternative is unbounded memory or a
  stalled worker, and neither is acceptable for a log;
* successful requests are sampled, failures never are: losing 99% of 200s is a
  volume decision, losing the one 500 you needed is a debugging disaster;
* request headers are never logged at all, which is a stronger form of the
  redaction rule (``Authorization``/``Cookie``/``X-Api-Key`` cannot leak from a
  field that does not exist).

The stream is ``stderr`` so that a container runtime or a supervisor that reads
stderr gets access records in the same stream as everything else, with no file
to rotate.
"""

from __future__ import annotations

import json
import os
import random
import secrets
import sys
import threading
import time
from collections import deque
from datetime import datetime, timezone
from typing import Any, Callable, Iterable

__all__ = ["AccessLogger", "new_request_id"]

DEFAULT_CAPACITY = 10_000
DEFAULT_BATCH = 1_000
DEFAULT_INTERVAL = 0.1


def new_request_id() -> str:
    """A short, sortable, collision-safe id (timestamp + 64 random bits)."""
    return f"{int(time.time() * 1000):011x}{secrets.token_hex(8)}"


class AccessLogger:
    def __init__(
        self,
        *,
        stream=None,
        worker: str | None = None,
        sample_rate: float = 1.0,
        capacity: int = DEFAULT_CAPACITY,
        batch: int = DEFAULT_BATCH,
        interval: float = DEFAULT_INTERVAL,
        clock: Callable[[], float] = time.time,
        rand: Callable[[], float] = random.random,
        on_drop: Callable[[int], None] | None = None,
        start: bool = True,
    ) -> None:
        self._stream = stream if stream is not None else sys.stderr
        self._worker = worker
        self._sample_rate = max(0.0, min(1.0, sample_rate))
        self._capacity = max(1, capacity)
        self._batch = max(1, batch)
        self._interval = max(0.001, interval)
        self._clock = clock
        self._rand = rand
        self._on_drop = on_drop
        self._queue: deque[str] = deque()
        self._cv = threading.Condition()
        self._closed = False
        self._thread: threading.Thread | None = None
        self.recorded = 0
        self.dropped = 0
        self.sampled_out = 0
        self.write_errors = 0
        if start:
            self._thread = threading.Thread(
                target=self._run, name="keel-access-log", daemon=True
            )
            self._thread.start()

    # ---- producer (request path) ---------------------------------------
    def record(
        self,
        *,
        method: str,
        path: str,
        status: int,
        duration: float,
        bytes_sent: int = 0,
        client: str | None = None,
        proto: str = "HTTP/1.1",
        request_id: str | None = None,
        route: str = "__default__",
        app: str | None = None,
        force: bool = False,
    ) -> None:
        """Queue one record. Never blocks, never raises."""
        if not force and status < 400 and self._sample_rate < 1.0:
            if self._rand() > self._sample_rate:
                self.sampled_out += 1
                return
        entry = {
            "ts": _timestamp(self._clock()),
            "level": "info",
            "logger": "keel.access",
            "request_id": request_id or new_request_id(),
            "method": method,
            "path": path,
            "route": route,
            "status": status,
            "dur_ms": round(duration * 1000.0, 3),
            "bytes": bytes_sent,
            "proto": proto,
        }
        if client:
            entry["client"] = client
        if self._worker:
            entry["worker"] = self._worker
        if app:
            entry["app"] = app
        line = json.dumps(entry, separators=(",", ":"), ensure_ascii=False)
        dropped = False
        with self._cv:
            if self._closed or len(self._queue) >= self._capacity:
                self.dropped += 1
                dropped = True
            else:
                self._queue.append(line)
                self.recorded += 1
                if len(self._queue) >= self._batch:
                    self._cv.notify()
        if dropped and self._on_drop is not None:
            # Outside the lock: the callback bumps a metric counter, and the
            # flusher thread must never wait behind it.
            try:
                self._on_drop(1)
            except Exception:  # pragma: no cover - metric registry is ours
                pass

    # ---- consumer (flusher thread) -------------------------------------
    def _run(self) -> None:
        while True:
            with self._cv:
                if not self._queue and not self._closed:
                    self._cv.wait(self._interval)
                batch, closed = self._take_locked()
            if batch:
                self._write(batch)
            if closed and not batch:
                return

    def _take_locked(self) -> tuple[list[str], bool]:
        batch = []
        while self._queue and len(batch) < self._batch:
            batch.append(self._queue.popleft())
        return batch, self._closed

    def _write(self, batch: Iterable[str]) -> None:
        payload = "\n".join(batch) + "\n"
        try:
            self._stream.write(payload)
            self._stream.flush()
        except Exception:  # pragma: no cover - disk full, closed pipe
            self.write_errors += 1

    def set_sample_rate(self, rate: float) -> None:
        self._sample_rate = max(0.0, min(1.0, rate))

    # ---- lifecycle -----------------------------------------------------
    def flush(self) -> None:
        """Drain the queue synchronously (shutdown path)."""
        while True:
            with self._cv:
                batch, _closed = self._take_locked()
            if not batch:
                return
            self._write(batch)

    def close(self) -> None:
        with self._cv:
            self._closed = True
            self._cv.notify_all()
        self.flush()
        thread = self._thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=1.0)

    @property
    def pending(self) -> int:
        with self._cv:
            return len(self._queue)


def _timestamp(now: float) -> str:
    return (
        datetime.fromtimestamp(now, tz=timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def process_tag(wid: int | None = None) -> str:
    """``w3/4512`` style tag, matching the log prefix used elsewhere."""
    pid = os.getpid()
    return f"w{wid}/{pid}" if wid is not None else f"pid={pid}"
