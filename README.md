# Keel

A pure-Python HTTP server that speaks **WSGI and ASGI** in the same process, ships
with **native metrics**, and owns its own **process supervision**.

> Status: **M4 (hot reload)** — HTTP/1.1 via h11, ASGI 3.0, WSGI (PEP 3333) with a
> bounded thread pool and credit-window backpressure, master/worker supervision,
> several applications (mixed WSGI + ASGI) in one process with host/path routing,
> Prometheus `/metrics` aggregated across workers with monotonic counters,
> structured JSON access logs, and **hot config reload that never drops a request**
> (classified changes, rolling replacement, file watching, automatic rollback).
> All four milestones of the design are implemented; see [`docs/`](docs/).

---

## Quick start

```bash
pip install -e .            # pure Python: h11 only, no C extensions
pip install -e ".[fast]"    # + httptools (C parser, used by default via --parser auto)

# one process, no supervisor
python -m keel run examples.hello_asgi:app --port 8000

# N workers sharing one listening socket (the CLI is always supervised,
# so even --workers 1 - or no flag - keeps SIGHUP reload and file watching)
python -m keel run examples.hello_asgi:app --port 8000 --workers 4

# no master at all: the process itself is the server (debugger-friendly)
python -m keel run examples.hello_asgi:app --port 8000 --single-process

# WSGI: detected from the callable's signature
python -m keel run examples.hello_wsgi:app --port 8000 --threads 8

# force a parser backend (default: auto = httptools if installed, else h11)
python -m keel run examples.hello_asgi:app --port 8000 --parser h11

# HTTPS (the certificates in tests/certs are throwaway fixtures)
python -m keel run examples.hello_asgi:app --port 8443 \
  --tls-certfile tests/certs/server.crt --tls-keyfile tests/certs/server.key
curl --cacert tests/certs/ca.crt https://localhost:8443/hello

# scrape it (separate port, localhost only, on by default)
curl -s localhost:9100/metrics | head

# access records to a rotated file instead of stderr
python -m keel run examples.hello_asgi:app --port 8000 \
  --access-log-file /var/log/keel/access.log --access-log-max-bytes 104857600

# two apps, one process (WSGI on /, ASGI on /api)
python -m keel run --config examples/mixed.toml

curl -i localhost:8000/hello
```

Framework examples (Flask / Django / FastAPI, plus a config that mounts two
frameworks in one worker) and a script that boots and checks all of them:

```bash
python examples/verify.py          # 4 cases, 28 checks, real sockets
```

Reload without dropping a request:

```bash
# edit keel.toml, or on POSIX:
kill -HUP $(pgrep -f "keel run")
```

```
master  reloading configuration (SIGHUP): hot-w: log_level; workers: 2 -> 3
master  rolling replacement started (v2, target=3, min_healthy=1, surge=1)
master  configuration reloaded (v2, 3 worker(s) in 1.7s)
```

A file that does not parse keeps the old configuration and shows up as
`keel_config_reload_failed_total{reason="parse"}`; changing something structural
(port, `preload`, `root_path`) is rejected with the field names listed.

Or programmatically:

```python
import keel

keel.run("examples.hello_asgi:app", host="127.0.0.1", port=8000)
```

With a config file:

```toml
# keel.toml
[keel]
host = "0.0.0.0"
port = 8000
log-level = "info"
request-timeout = 30.0
```

```bash
python -m keel run app:app --config keel.toml
```

Several applications in one worker — the reason the project exists:

```toml
[[apps]]
name = "api"
module = "myapp.asgi:app"      # ASGI
mount = "/api"

[[apps]]
name = "legacy"
module = "myapp.wsgi:app"      # WSGI
interface = "wsgi"
mount = "/"
```

```bash
python -m keel run --config keel.toml
```

Matching is exact `hosts` first, then the longest `mount` prefix; the prefix is
stripped before the application sees the request (`root_path` / `SCRIPT_NAME`),
and an unmatched path is answered by the server with 404 without entering any
application.

Precedence is `defaults < file < KEEL_* environment < CLI flags`.

---

## What works today

| Capability | State |
|---|---|
| HTTP/1.1 parsing behind a sans-IO interface, two backends: h11 and httptools | done |
| `--parser auto\|h11\|httptools`; both emit identical events and response bytes | done |
| Keep-alive, pipelining (serialized), chunked in/out | done |
| HEAD (headers kept, body suppressed), `Expect: 100-continue` | done |
| ASGI 3.0 scope / `receive` / `send` state machines | done |
| WSGI (PEP 3333): `environ`, `wsgi.input`, `start_response`/`write`, `file_wrapper` | done |
| WSGI streaming with credit-window backpressure (bounded memory) | done |
| WSGI thread pool: bounded queue, 503 on saturation, abandoned-thread recovery | done |
| Mixed WSGI + ASGI in one worker, host/mount routing, per-app lifespan | done |
| Runs Flask, Django, FastAPI and raw WSGI/ASGI apps (`examples/`, `examples/verify.py`) | done |
| Server-side TLS: cert/key, min version, ciphers, ALPN, mutual TLS, SNI, hot certificate reload | done |
| Lifespan startup/shutdown, `state` propagation, unsupported-app fallback | done |
| Server-generated errors: 400 / 408 / 413 / 414 / 431 / 503 | done |
| Request smuggling rejection (`Content-Length` + `Transfer-Encoding`) | done |
| Graceful shutdown (stop accepting → drain → close) | done |
| Master + N workers on one shared listening socket, **including N=1** | done |
| Heartbeat supervision (loop lag, in-flight, rss) and health escalation | done |
| Crash replacement with exponential backoff + jitter, flap detection | done |
| Boot-failure abort (`exit 3/4` instead of a restart loop) | done |
| Orphan protection (`PR_SET_PDEATHSIG` on Linux, channel EOF everywhere) | done |
| `/metrics` with cross-worker aggregation and monotonic counters | done |
| `/healthz`, `/readyz` (per-worker detail), optional `/debug/state` | done |
| Cardinality budget with `__other__` folding and overflow accounting | done |
| Structured JSON access log: async, batched, sampled, `request_id` | done |
| Access log to stderr **or a file**, size rotation, logrotate reopen (`SIGUSR1`) | done |
| Tracing (OTLP spans) | not planned for M3 |
| Hot config reload: HOT-M / HOT-W / ROLL / IMMUT classification | done |
| Rolling replacement that keeps `min_healthy` and never drops a request | done |
| `SIGHUP`, config-file watching, storm guard, bad-config rollback | done |

### Supervision at a glance

```
$ python -m keel run app:app --workers 2
master  spawned worker 1 (pid=48300) / worker 2 (pid=48172)
worker  ready in 0ms ... listening on 127.0.0.1:8000
master  ready: 2 worker(s) accepting on 127.0.0.1:8000
        # kill -9 48300
master  worker 1 (pid=48300) exited (signal 9); respawning in 0.50s
master  spawned worker 3 (pid=49112)
```

### Deliberate limitations

- `keel run` **always** uses the master/worker model, including `--workers 1`:
  one worker still gets `SIGHUP` reload, config watching and crash replacement.
  The master costs one process and a small IPC channel.
- `--single-process` keeps the old shape (the CLI process *is* the server). Use it
  under a debugger; nothing else lives in that mode - no signal handling beyond
  stop, no config watcher.
- The library default is unchanged: `keel.run(...)` supervises only when
  `workers > 1` (or `supervise=True`), so it stays usable inside tests and
  notebooks where forking the host is a bad idea.
- Reload is triggered by `SIGHUP` (POSIX) or by watching the config file; file
  watching polls mtimes instead of using inotify, and `reload_dirs` (source
  watching) is opt-in because it costs a `stat` per file per interval.
- `reload_mode = "restart"` (exec-based self restart) is not implemented: it is
  logged and treated as `strict`.
- A single-worker deployment cannot reload without a gap: `min_healthy` is 1 and
  the only worker must be replaced.
- Access logs go to stderr by default; `--access-log-file` writes to a file.
  Rotation can be internal (`--access-log-max-bytes`) or external (logrotate +
  `SIGUSR1`, which the master forwards to every worker).
- TLS terminates HTTP/1.1 only: ALPN advertises just `http/1.1`, and asking for
  `h2` in the config is rejected (HTTP/2 is not implemented). No OCSP stapling,
  no TLS over unix sockets.
- A renewed certificate is picked up by `SIGHUP` (or the config watcher) and
  applies to the *next* handshake; established connections keep their chain.
- Tracing (OTLP spans) is not implemented; `request_id` is the correlation hook.
- `--preload` is POSIX-only (on Windows the app is imported per worker).
- On Windows a supervised worker must be given as `module:attribute`; an app
  *object* cannot be pickled into a spawned process.
- On Windows a supervised worker accepts on a dedicated thread: the kernel can
  park `accept()` on a socket that several processes share, and that call must
  never happen on the event loop thread. See `docs/01-architecture.md` §16.1.
- A WSGI thread cannot be cancelled. When a request times out, its thread is
  counted (`keel_wsgi_threads_abandoned`) and released at its next write; a
  thread blocked in a C call is only reclaimed by replacing the worker (exit 9),
  which requires a supervisor. In `--workers 1` it is logged and left alone.
- WSGI header/body limits, `Expect: 100-continue` and keep-alive reuse follow the
  same rules as ASGI, but per-app metric labels are not implemented yet
  (the `app` label is M4 work, together with reload).
- No access log yet; logs go to stderr.

---

## Design

The implementation follows the reviewed design documents:

| Document | Contents |
|---|---|
| [`docs/00-research-and-prior-art.md`](docs/00-research-and-prior-art.md) | Gunicorn / Uvicorn / Hypercorn / Granian teardown, spec constraints, prior art |
| [`docs/01-architecture.md`](docs/01-architecture.md) | Process model, request lifecycle, supervisor, hot reload, graceful exit, metrics aggregation |
| [`docs/02-modules-and-interfaces.md`](docs/02-modules-and-interfaces.md) | Module layout, interfaces, IPC protocol, config table, metric names, exit codes |
| [`docs/03-call-flows.md`](docs/03-call-flows.md) | **Call flows by event**: startup, signals, TCP accept, HTTP request, hot reload, `/metrics`, shutdown - for reading the source |
| [`examples/README.md`](examples/README.md) | Flask / Django / FastAPI examples and `examples/verify.py`, which boots and checks each of them |

Layout:

```
keel/
├── protocol/   HTTP/1.1: parser abstraction (h11 + httptools backends), response
│               framer, connection state machine, writer, request cycle
├── apps/       ASGI adapter, WSGI adapter (+ input/output bridges, bounded pool),
│               interface detection, adapter factory, multi-app router
├── runtime/    asyncio server, connection bookkeeping, shutdown,
│               worker entry point (heartbeat, control channel, watchdog),
│               internal /metrics endpoint (master: select-driven, standalone: asyncio)
├── supervisor/ master process: signal hub, worker table, policy (pure),
│               spawner (fork / Windows spawn), framed IPC, arbiter loop,
│               metric hub (live + retired accumulation), rolling replacement
├── net/        listening socket creation and inheritance
├── obs/        metric primitives, snapshots, Prometheus rendering, access log
├── config/     immutable Config snapshot, loader, change classification
├── watch/      config/source watching (mtime polling, debounced)
└── api.py      run(), single-process vs supervised dispatch, exit codes
```

Layering is enforced by review, not by tooling (yet): `protocol` must not import
`apps`; `obs` must not import runtime code; a worker imports
`runtime.control` (which re-exports the codec) and never `supervisor.arbiter`.

---

## Tests

```bash
python -m unittest discover -s tests -t .
```

336 tests, no *required* third-party test dependency (51 s, the SIGHUP/SIGTERM
supervisor tests skip on Windows; the Flask and httptools tests skip when those packages are
absent). Run the whole suite on a specific parser backend with
`KEEL_TEST_PARSER=h11` — the CI story is "both backends, same suite". Coverage includes:

- parser-level framing, limits, and smuggling rejection
- full protocol behaviour over an in-memory transport (keep-alive, pipelining,
  chunked bodies, HEAD, timeouts, app errors, unread-body draining)
- real-socket integration, including graceful shutdown with an in-flight request
- lifespan success / failure / unsupported / timeout paths
- IPC framing: byte-at-a-time delivery, fragmentation, bad magic, droppable
  frames under backpressure
- supervision decisions driven by a fake spawner and a fake clock: boot timeout,
  probe → drain → kill escalation, mass-silence suppression, backoff growth,
  crash-loop abort, no respawn during shutdown
- real multi-process runs: two workers accepting on one socket, a killed worker
  being replaced, workers exiting when the master is killed
- WSGI: environ field by field, `read`/`readline`/iteration over
  content-length and chunked bodies, `write()` interleaved with the iterable,
  empty and single-chunk responses, hop-by-hop header stripping, HEAD,
  `file_wrapper`, exceptions before/after the head, pool saturation → 503,
  unread-body draining, credit-window bounding, client disconnect, and a real
  Flask app (skipped when Flask is not installed)
- routing: longest-prefix and host matching, mixed WSGI+ASGI in one process,
  prefix stripping, server-side 404, `optional` apps, ordered lifespan
- aggregation: counters summing across workers, histograms folded bucket by
  bucket, gauges of dead workers dropped, and the restart case - a killed worker
  replaced by a fresh one must not make the exported counter go backwards
- the internal endpoint: deferred scrapes with a deadline, partial scrapes when
  a worker is stale, HEAD, 405/431/404, connection cap, idle reaping, and a bind
  conflict that only warns
- access log: JSON shape, sampling that never drops 5xx, queue overflow
  accounting, `X-Request-ID` trust, and one real request proving the wiring
- parser backends: differential tests that feed identical bytes to h11 and
  httptools and compare normalized events, error status codes, limit
  enforcement, and the exact response bytes (framing, HEAD, 204/304, HTTP/1.0)
- reload: change classification, the rollout state machine's capacity
  invariant, watcher debounce and filters, and four real multi-process reloads -
  a config edit under 3-thread load with **zero failed requests**, a broken file
  that keeps the old config, an immutable change that is rejected, and a HOT-W
  change that does not replace a single worker

---

## License

Apache-2.0.
