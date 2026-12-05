# 03 · 调用流程手册（按"事件"读源码）

这份文档不解释"设计意图"（那是 `01-architecture.md`），只回答一个问题：**某个事件发生后，代码按什么顺序执行、经过哪些文件里的哪些函数。**

用法建议：挑一个事件，从标号 ① 开始顺着读；每一节末尾的「分支」和「坑」是读代码时最容易卡住的地方。所有函数引用都写成 `文件::函数`，可以直接搜。

> 约定：`master` = 监督进程；`worker` = 工作进程；`单进程` = 没有 supervisor 的模式（`--single-process`，或库调用 `keel.run()` 且 `workers` 为 1）。**`keel run` 永远走 master/worker，包括 `--workers 1`。**

---

## 0. 五分钟地图

### 0.1 三种运行形态

```
python -m keel run app:app                    →  监督：api.run → _run_supervised → Arbiter
python -m keel run app:app --workers 4        →              └─ fork/spawn ×4 ──→ worker_main → Server
python -m keel run app:app --single-process   →  单进程：api.run → asyncio.run(_serve) → Server
keel.run("app:app")（库调用，workers=1）        →  同上（库默认不监督，除非 supervise=True 或 workers>1）
python -m keel run --config keel.toml         →  与监督一致，只是 app 来自 [[apps]]（Server 里换成 Router）
```

- **`Server`** 是"一个进程里跑 HTTP 的那一半"（asyncio），单进程和 worker 都用它。
- **`Arbiter`** 是"管进程的那一半"（纯 select 循环，**没有 asyncio**）。
- 两者之间只有一条控制通道（`ctl`，master→worker）和一条心跳/上报通道（`hb`，worker→master）。

### 0.2 目录 → 职责

| 目录/文件 | 一句话职责 | 什么时候会读它 |
|---|---|---|
| `cli.py` / `api.py` | 解析参数、装配 `Config`、选择单进程或监督 | 启动 |
| `config/` | `snapshot.py` 不可变快照、`loader.py` 来源合并、`classify.py` 变更分级 | 启动、热重载 |
| `supervisor/arbiter.py` | master 主循环与所有决策 | 启动、信号、重载、关闭 |
| `supervisor/rolling.py` | 滚动替换状态机（纯函数） | 热重载 |
| `supervisor/policy.py` | 健康判定（纯函数） | 每个 tick |
| `supervisor/spawn.py` | fork / Windows spawn，`WorkerSpec` 跨进程传递 | 启动、重启 |
| `supervisor/control.py` | 帧编解码（master↔worker 唯一协议） | 全流程 |
| `runtime/server.py` | accept、连接表、drain、单进程内部端点 | TCP、关闭 |
| `runtime/worker.py` | worker 进程入口、心跳、控制循环、drain | 启动、重载、关闭 |
| `runtime/internal_ep.py` | `/metrics` `/healthz` `/readyz` 的极简 HTTP | 抓指标 |
| `protocol/http1.py` | 连接状态机：收字节、解析、调应用、写响应 | 每个请求 |
| `protocol/cycle.py` | 一次请求的 ASGI 视图（scope/receive/send） | 每个请求 |
| `protocol/writer.py` | 响应头/体/framing，HEAD 处理 | 每个请求 |
| `apps/asgi.py` / `wsgi.py` / `router.py` | 把 cycle 变成对应用的调用 | 每个请求 |
| `obs/` | 指标原语、快照、渲染、访问日志 | 抓指标、每个请求收尾 |
| `watch/watcher.py` | 配置文件/源码 mtime 轮询 | 热重载 |

### 0.3 推荐阅读顺序（跟着事件走）

1. §1 单进程启动 → 建立 `Server` 的形状；
2. §5 HTTP 请求 → 建立 `HTTP1Protocol → RequestCycle → Adapter → Writer` 的主干（最重要）；
3. §8 优雅关闭 → 理解 drain 的语义；
4. §2 监督启动 → 在此基础上加一层进程管理；
5. §3 信号、§4 TCP 接入（两种路径）、§6 热重载、§7 指标抓取 → 按需。

---

## 1. 事件：程序启动（单进程模式）

**触发**：`python -m keel run ... --single-process`，或库调用 `keel.run(...)`（默认 `workers=1`）。
CLI 不带 `--single-process` 时走 §2 的监督路径——即使只有 1 个 worker。

```
① keel/__main__.py                     main()
② keel/cli.py::main()                  build_parser() → 把 args 收成 options → run(app, **options)
③ keel/api.py::run()                   keel.config.loader::build() 得到 Config
④                                       workers <= 1 → asyncio.run(_serve(cfg, app))
⑤ keel/api.py::_serve()                setup_logging → import_app（有 [[apps]] 时跳过）
⑥ keel/importer.py::import_app()       "module:attr" / "module:factory()" / 直接对象
⑦ keel/runtime/server.py::Server.__init__()
                                          · AccessLogger（config.access_log 为真时起 flusher 线程）
                                          · build_adapter() 或 build_router()
                                          · MetricsRegistry
⑧ keel/api.py::_serve()                装 SIGINT/SIGTERM/SIGBREAK → server.serve()
⑨ keel/runtime/server.py::serve()      start() → wait_stopped() → shutdown()
```

**`Server.start()` 内部**（`runtime/server.py::start`）：

```
① router 存在 → router.startup()（每个 app：adapter.startup() → lifespan.startup()）
   否则      → adapter.startup()（WSGI 在这里建线程池）→ lifespan.startup()
② _create_listener(loop)               ← 见下方分支
③ log("listening on ...")
④ _start_internal()                    单进程才有：起 /metrics 的 asyncio 端点
```

**`_create_listener` 的五个分支**（`runtime/server.py::_create_listener`）：

| 条件 | 走哪条 |
|---|---|
| `self.listener is not None` 且 Windows | 起 accept 线程（`_start_acceptor_thread`），**返回 None** |
| `self.listener is not None`（POSIX） | `loop.create_server(self._factory, sock=listener)` |
| `config.fd is not None` | 用继承来的 fd 建 socket 再 `create_server` |
| `config.uds` | `loop.create_unix_server` |
| 其它 | `loop.create_server(host, port, reuse_address=True)` |

`self._factory` 就是 `Server._factory() → HTTP1Protocol(self)`：**每来一个连接，新建一个 `HTTP1Protocol` 实例**，它同时是"连接状态机"和 asyncio 的 protocol。

**`build_adapter` 如何决定 ASGI/WSGI**（`apps/factory.py::build_adapter`）：
`apps/detect.py::resolve_interface` → 协程函数或 3 个必填位置参数 → `asgi`；2 个 → `wsgi`；其余报错要求显式 `--interface`。ASGI 额外可能建 `LifespanManager`。

**关键数据结构**：`Config`（frozen dataclass；单进程模式下 `Server` 自己 bind，监督模式下 bind 由 master 完成并继承 fd；`config.digest` 用来判断"配置真的变了"）。

**分支/坑**：
- `Server.start()` 里 `config.workers != 1 and listener is None` 会直接抛 `ConfigError`——单进程不能伪装成 worker。
- `_serve` 的退出码：`AppStartupError → 3`、`BindError → 5`、其它 `KeelError → exc.exit_code`。

---

## 2. 事件：程序启动（监督模式）

**触发**：`keel run`（任何 `--workers`，含 1 和不传），或库调用传 `supervise=True` / `workers > 1`。
CLI 把 `supervise=True` 显式传给 `api.run`，这就是"1 个 worker 也有 master"的原因：SIGHUP、配置监听、崩溃替换都在 master 里。

```
① keel/api.py::run()                    cfg.workers > 1 → _run_supervised(cfg, app)
② keel/api.py::_run_supervised()        注意：这里没有 asyncio，master 全程不持有事件循环
③ keel/supervisor/arbiter.py::Arbiter.run()
      · setup_logging + set_log_prefix("master")
      · _boot()
      · _boot_workers()
      · _main_loop()
      · finally: _shutdown()
```

**`_boot()`（master 的"一次性初始化"，只做这八件事）**

```
① net/listener.py::create_listener(cfg)     master 只 bind 一次，所有 worker 继承这个 fd
② supervisor/spawn.py::create_spawner()     POSIX → ForkSpawner；Windows → ProcessSpawner
③ _prepare_app()                            决定谁 import 应用
       · app 是字符串 且 --preload：master 内 import（线程数 >1 时降级）
       · app 是对象：POSIX 记下来给 fork 用；Windows 直接报错
       · app 为 None（有 [[apps]]）：什么都不做，worker 各自建 router
④ supervisor/signals.py::SignalHub.install() 装 handler + 自管道，fd 登记到 spawner 的"子进程要关掉"清单
⑤ selectors.DefaultSelector()               注册 wakeup 管道（data="wakeup"）
⑥ _start_endpoint()                         InternalEndpoint 绑 metrics_bind，fd 也注册进同一个 selector
⑦ _start_watcher()                          有 config_path 或 reload_dirs 才生效
⑧ log("master started (pid=..., workers=..., addr)")
```

**`_boot_workers()` → 第一个 worker 是怎么起来的**

```
① _fill_capacity(now)                      missing = cfg.workers - len(table.live())
②   _spawn_one(now)
       · table.next_identity() → (wid, generation)，wid 永不复用
       · WorkerSpec(wid, generation, config=cfg.to_dict(), config_path, app=字符串或None, master_pid)
       · spawner.spawn(spec, preloaded_app)   ← fork 或 subprocess
       · WorkerHandle(..., config_version=self._config_version)
       · table.add(handle)
③ 循环 _poll_once(min(master_tick, 0.05)) 直到 ready >= workers 或超时 → exit 3
```

**worker 进程侧**（新进程从 `spawn.py` 指定的入口开始）：

```
① keel/runtime/worker.py::worker_main(spec, app_obj, listener, ctl_sock, hb_sock)
      · config_from_spec(spec) → Config（含 config_path 回填）
      · ignore_console_events()：控制台事件由 master 转发，worker 不自己响应
② keel/runtime/worker.py::_run(coro, shared_listener)
      · Windows + 共享 listener → 强制 SelectorEventLoop（proactor 无法多进程共享 socket）
③ keel/runtime/worker.py::_serve() → WorkerRuntime(...).run()
④ WorkerRuntime.run()
      · 起三个任务：_heartbeat_loop / _control_loop / _parent_watchdog
      · await server.start()            ← 和 §1 的 Server.start() 完全同一段代码
      · _send(hb, Message.READY, {...}) 
      · await self._stop.wait()         ← 之后进入 _drain()（见 §8）
```

**master 侧如何知道 worker 就绪**

```
_select → _tick → _read_pipes(now) → channel.hb.recv() 拿到帧
   → _handle_frame(handle, frame, now)
      · HELLO      → 校验 proto/wid，不符就 SIGKILL
      · READY      → handle.mark_ready(now)，日志 "worker N ready"
      · HEARTBEAT  → decode_heartbeat → _apply_heartbeat（更新 last_seen/inflight/lag）
      · BOOT_FAILED→ 记录 boot_error
      · DRAIN_ACK  → 打印 in-flight 与连接数
      · CONFIG_ACK → handle.acked_version = version
      · METRICS    → _apply_metrics（见 §7）
```

**分支/坑**：
- `config.to_dict()` 会整份传给 worker（含 `overrides`）——所以 worker 的 `Config` 与 master 一致，除了 `config_path` 需要回填。
- `WorkerHandle.config_version` 是**创建时**写入的；`acked_version` 才是 HOT-W 回执。两者别混（见 §6 的坑）。
- Windows 上 `_run` 用 SelectorEventLoop 是硬要求，否则第 2 个 worker 起不来（`WinError 87`）。

---

## 3. 事件：收到信号

### 3.1 master（POSIX）

```
① handler：keel/supervisor/signals.py::SignalHub._handle
      · 把信号号 append 进 deque（满了计 overflowed）
      · 往自管道写 1 个字节（EAGAIN 被忽略：说明管道里已有一个未读唤醒）
② select 被唤醒 → arbiter.py::_poll_once → key.data == "wakeup" → _hub.poll()（只读干管道）
③ arbiter.py::_tick() → _drain_signals(now) → _hub.drain() 返回信号列表
④ 按信号分派（_drain_signals 里的 if/elif 链）：
      SIGTERM / SIGINT / SIGQUIT / SIGBREAK → _request_stop(reason)
              · 第二个 SIGINT → self._force = True（跳过 drain 预算）
      SIGHUP                                  → _request_reload("SIGHUP")     → §6
      SIGWINCH                                → _request_reload(..., force_rollout=True) → §6
      SIGUSR1                                 → _broadcast_reopen()（logrotate 重开日志）+ _dump_state()
      SIGTTIN / SIGTTOU                       → 仅日志（动态扩缩容未实现）
```

**为什么用自管道**：Python 的 signal handler 在主线程的字节码边界执行，不能在里面做决策（不能分配、不能加锁、不能等）。handler 只做最安全的两件事：记录 + 写字节；真正的处理在 tick 里。

### 3.2 master（Windows）

只有 `SIGINT` / `SIGBREAK` 可用（`_default_signals` 决定）。**没有 SIGHUP**，所以热重载在 Windows 上只能走"配置文件变化"（§6）。

### 3.3 worker

```
① keel/runtime/worker.py::_install_signals()   loop.add_signal_handler(SIGTERM/SIGINT/SIGBREAK) → _on_stop_signal
② _on_stop_signal(signum)                     设置 _stop（幂等），等待 _drain()
```

**分支/坑**：worker 故意忽略控制台事件（`ignore_console_events()`）——一次 Ctrl-Break 会广播给整个控制台，worker 若自行响应会缩短自己的 drain 并与 master 抢时序。

---

## 4. 事件：TCP 连接建立

同一个"连接到达"有两条完全不同的路径，取决于**是否共享监听 socket**。

### 4.1 单进程 / POSIX worker（asyncio 自己 accept）

```
① loop.create_server(factory, ...)    （§1 或 §2 中建立）
② asyncio 内部 accept → 调用 factory() → 新建 HTTP1Protocol
③ keel/protocol/http1.py::connection_made(transport)
      · self.parser = create_parser(config)       按 config.parser 选后端：
              auto → 装了 httptools 就用 httptools_impl.HttptoolsParser，否则 h11_impl.H11Parser
      · _arm_timer(header_timeout, _on_header_timeout)
      · metrics: keel_connections_total{proto}++ / keel_connections_active++
      · server._register(self)                    进入 Server._connections
```

### 4.2 Windows 监督（专用 accept 线程）

原因：共享监听 socket 上 `accept()` 可能在内核里停住，若发生在 loop 线程，整个 worker 冻结（心跳停、DRAIN 读不到）。

```
① runtime/server.py::_start_acceptor_thread()   起名为 "keel-accept" 的 daemon 线程
② 线程内 accept_forever()
      · listener.accept() 阻塞
      · BlockingIOError → stop.wait(0.01) 后重试（不空转）
      · 拿到 conn → loop.call_soon_threadsafe(self._adopt, conn)
③ loop 线程：runtime/server.py::_adopt(conn) → create_task(_adopt_connection(conn))
④ _adopt_connection(conn)
      · await loop.connect_accepted_socket(self._factory, conn)   → 触发 connection_made（同 4.1 ③）
      · 若此时 _shutting_down：protocol.begin_drain(idle_grace=...) ← 服务完这一个请求再关
```

**分支/坑**：
- **停止期间也必须把手上已 accept 的连接交给 loop**。早期实现里直接 `close()`，结果每个被替换的 worker 稳定丢 1 个请求（客户端看到 `ECONNRESET`）。见 `01-architecture.md` §11.8。
- `_connections` 里没有"正在 adopt"的连接，所以 `Server.shutdown()` 还要等 `_adopting` 任务集合。

---

## 5. 事件：HTTP 请求到达（主干，最重要的一节）

### 5.1 从字节到"该谁处理"

```
① keel/protocol/http1.py::data_received(data)
      · 若上一条请求已结束且无 in-flight：重新 arm 更严格的 header_timeout
      · parser.feed_data(data)
      · self._data_event.set()           唤醒等待中的 wait_data()
      · _ensure_processing() → create_task(_process())
② keel/protocol/http1.py::_process()     连接级循环，一个 task 串行处理该连接上所有请求
      · parser.next_event() 直到 NEED_DATA / PAUSED / 错误
      · RequestStart → await _handle_request(event)
      · BodyChunk/BodyComplete（应用提前响应后的残留 body）→ 计 _drained，超过 max_drain_bytes 就 close
③ _handle_request(start)
      a. _read_head()                收齐 header（必要时 await wait_data）
      b. _cancel_timer()             清掉 header/idle 定时器
      c. _keep_alive = complete.keep_alive and not self._draining
      d. _resolve_request_id(headers)  采信 X-Request-ID 或生成（见 obs/access.py::new_request_id）
      e. _resolve_mount(start, headers) 有 router 时 router.match(host, path)
              · 返回 _NO_MATCH → await _not_found(start) → 直接 404，**不进入任何应用**
      f. writer = ResponseWriter(self, head_request=method == HEAD)
      g. cycle  = RequestCycle(self, start, headers, writer, expect_continue, mount)
      h. self._cycle = cycle; self._inflight += 1
      i. await _run_app(cycle)
```

### 5.2 `RequestCycle` 构造时会做什么

`keel/protocol/cycle.py::RequestCycle.__init__` → `_build_scope()`：

- 决定 `root_path` / `adapter`：有 `mount` 用 mount 的（并 `strip_mount` 掉前缀），否则用 `server.config.root_path` / `server.adapter`；
- 组装 ASGI `scope`：`type/method/scheme/path/raw_path/query_string/headers/client/server/state/extensions`；`state` 来自 `server.scope_state(mount)`（lifespan 产出的只读副本）。

**即使应用是 WSGI，也先建 ASGI scope**——`build_environ` 复用它（`cycle.headers`、`cycle.request`）。

### 5.3 进入应用：两条分支

**ASGI**（`apps/asgi.py::ASGIAdapter.handle`）：

```
await app(cycle.scope, cycle.receive, cycle.send)
   · cycle.receive()  → 从 parser 取 body；首次调用顺带发 100-continue；body 读完后再调用会阻塞到断开
   · cycle.send()     → start_response() / write_body() / end_response()
```

**WSGI**（`apps/wsgi.py::WSGIAdapter.handle`）——同一份 cycle，换一种驱动方式：

```
① 准备：OutputBridge(loop) + BodyPipe(loop) + WSGIResponder + build_environ(cycle, pipe)
② has_body（看 content-length / transfer-encoding）
      · 有 body：pipe.set_on_first_read(start_pump)，应用第一次读时才启动 body pump
      · 无 body：pipe.feed_eof()，不启动 pump
③ pool.submit(self._thread_main, responder, environ, bridge, state)
      · 池满 → PoolSaturated → 503 + Retry-After（客户端还在，直接拒绝）
④ 线程侧 _thread_main：app(environ, start_response) → responder.send(iterable)
      · 每次产出 chunk → bridge.emit()（信用窗口，满则阻塞）
      · 结束 → bridge.finish(error)（总是发 END，即使应用抛异常）
⑤ loop 侧 _drive → bridge.pump(on_head, on_body)
      · on_head → cycle.start_response(status, headers)
      · on_body → cycle.write_body(chunk, more=True)
      · 返回 True 表示正常结束
⑥ body pump（`_pump_body`）：cycle.receive() → pipe.feed()（有界，反压）
⑦ 收尾：cycle.end_response()；未读完的 body 走 _discard_remaining()，超过预算则 close_after_response()
```

### 5.4 请求收尾（两条分支汇合）

`_handle_request` 的 `finally`：

```
① self._inflight -= 1
② await cycle.finish()              · 没开始响应 → 写 500
                                    · 开始了没写完 → writer.finish()
③ self._cycle = None
④ _record_request(start, cycle, started)
      · metrics: keel_requests_total{method,route,status}++ / keel_request_duration_seconds
      · access log: server.access.record(...)（只入队；flusher 线程按 100ms/1000 条批量写到 stderr 或 access_log_file）
⑤ 决定连接去留：
      · self._draining → return False → _process 里 close()
      · _keep_alive    → arm idle_timeout，return True（继续处理下一条）
```

### 5.5 异常与降级路径（都在 `_handle_request` / `_run_app` 里）

| 情况 | 位置 | 结果 |
|---|---|---|
| 应用超时 | `_run_app`：`asyncio.wait(task, timeout)` → cancel → `raise TimeoutError` | `cycle.timed_out=True`；`finish()` 在未开始响应时写 500（已开始则什么都不做） |
| 应用抛异常（未开始响应） | `except Exception: log.exception + 5xx` | `finish()` 写 500 |
| 应用抛异常（已开始响应，**有 Content-Length**） | `writer.finish()` 检测 `bytes_sent != content_length` | `abort()`，客户端看到截断 + 连接断 |
| 应用抛异常（已开始响应，**chunked**） | `writer.finish()` 直接 `encode_end()` | 客户端看到"完整但偏短"的响应——见 §9.5 ① |
| 客户端断开 | `ClientDisconnected` | 指标 `client_disconnects{phase}`，不 5xx |
| 请求行/头非法 | `_process` 里 `ParseError` → `_fail(status, msg)` | 400/408/413/414/431 |
| 无 router 匹配 | `_resolve_mount` 返回 `_NO_MATCH` | `_not_found` 直接 404（含访问日志） |
| 残留 body 过大 | `_process` 的 `_drained > max_drain_bytes` | `close()`（不缓冲别人的错误） |

**分支/坑**：
- `_process` 是**每连接一个 task**、串行处理；不要以为并发是靠多个 task。
- `parser.next_event()` 返回 `PAUSED` 表示 h11 缓冲已达上限，此时并非 body 结束（`cycle.receive` 里的处理是保守近似，见 `01-architecture.md` §8 的说明）。
- `expect_continue` 的 100 只在**第一次 `receive()`/`read()`** 时发出；应用不读 body 就永远不发——这是刻意的。

---

## 6. 事件：配置文件被修改（热重载）

### 6.1 触发与门禁

```
① 两种触发：
     · POSIX：SIGHUP → §3 的 _request_reload("SIGHUP")
     · 任意平台：master tick → _run_timers(now) → self._watcher.poll(now) 为真 → _request_reload("file change")
② watch/watcher.py::ConfigWatcher.poll(now)
     · 到 reload_interval 才 _scan()：比对 {path: (mtime_ns, size)}
     · 变更后进入 _pending_since；静默 reload_debounce 秒才返回 True
     · 首次扫描只建立基线（不会一启动就 reload）
③ arbiter.py::_request_reload(reason)
     · _throttled(now)：窗口内超过 reload_throttle_max 次 → 冷却 reload_cooldown 秒，计 failed{reason=throttled}
     · 记一次 reload 时间戳 → _reload(reason)
④ _reload 开头的门禁：若 rollout 还在跑 → 计 failed{reason=in_progress}，放弃本次（避免两个 rollout 抢同一张表）
```

### 6.2 加载 → 分级 → 决定动作

```
⑤ _reload(reason) 主体
      a. _load_candidate() → config/loader.py::build(path, **overrides)
            · 解析/校验失败 → 计 failed{reason=parse}，日志 "keeping vN"，**旧配置继续生效**
            · 没有 config_path（全靠 CLI）→ 直接放弃
      b. config/classify.py::diff(self.cfg, fresh) → ChangeSet
            · is_empty → "configuration is unchanged"
            · blocked（immut 非空）→ 计 failed{reason=immutable}，打印字段名，放弃
      c. HOT-M 立即生效：self.cfg = fresh；重建 HealthPolicy / FlapDetector；backlog 变化则 listener.listen()
      d. HOT-W：_broadcast_config(fresh)（见 6.3）
      e. self._config_version += 1
      f. changes.needs_rollout 或 force_rollout → _start_rollout()；否则直接记 reloads_ok
```

`diff` 的分级规则在 `config/classify.py`：`_MASTER` / `_WORKER` / `_IMMUTABLE` / `_ROLL` 四个集合；**没列进任何集合的字段按 ROLL 处理**（宁可多重启一个 worker，也不要静默忽略）。

### 6.3 HOT-W：广播 + 回执

```
① arbiter.py::_broadcast_config(fresh)
      · ctl.send_json(Message.CONFIG, {"version": v+1, "config": fresh.to_dict()})  ← 全量而非 patch
      · 记 _ack_deadline[wid]；ChannelFull → 计 failed{reason=ack}（该 worker 继续跑旧值）
② worker：runtime/worker.py::_control_loop → _handle_control → _apply_config(frame)
      · Config(**payload["config"]) + validate()（不信任 master，自己再校验一次）
      · self.config = fresh
      · server.apply_config(fresh)：换 log_level、开关/改采样访问日志、替换 self.config
      · hb.send_json(Message.CONFIG_ACK, {"version": v, "pid": ...})
③ master：_handle_frame → CONFIG_ACK → handle.acked_version = v
```

### 6.4 ROLL / 数量变化：滚动替换（tick 驱动，不阻塞）

```
① _start_rollout(fresh, started)
      · target = fresh.workers
      · min_healthy = max(1, int(target * min_healthy_ratio))，再与 target 取 min
      · surge = max(1, ceil(target * 0.25))；max_draining = max(1, target // 4)
      · self._rollout = Rollout(target, version=self._config_version, ...)
② 每个 tick：_run_timers → _drive_rollout(now)
      · Rollout.step(live=table.live(), now, boot_timeout) 返回 (Step, handle)
③ Step 含义：
      SPAWN  → _spawn_one(now)                 新 worker 带新 config_version 启动
      DRAIN  → _send_drain(handle, "reload") + handle.begin_drain(now)；_replaced_total++
      WAIT   → 本 tick 不做决策
      FAILED → 中止：计 failed{reason=roll}，日志说明"已替换的保留新配置，其余保留旧配置"
      FINISHED → _config_version_gauge = version；reloads_ok++；日志 "configuration reloaded (vN, ...)"
④ 阶段顺序（supervisor/rolling.py::Rollout.step）：
      SCALE_UP  → 先起够 min_healthy 个新 worker（第一个新 worker 的成败就是"预检"）
      DRAIN_OLD → 逐个淘汰旧 worker（最老的先走），每次 drain 前检查 keep >= min_healthy
      TRIM      → 数量超出 target 就杀**最新**的新 worker
```

### 6.5 被淘汰的 worker 如何优雅退出

```
① master _send_drain → ctl 帧 DRAIN{deadline_ms, reason}（发不出去则 SIGTERM 兜底）
② worker _control_loop → _handle_control(DRAIN) → 记 _drain_deadline，self._stop.set()
③ WorkerRuntime.run 的 `await self._stop.wait()` 返回 → _drain()
      · hb: DRAIN_ACK{inflight, conns}
      · budget = min(graceful_timeout, 剩余 drain 预算) * DRAIN_SAFETY
      · server.shutdown(timeout=budget)          ← 见 §8
      · _send_metrics(final=True)                ← 让 master 把计数器"退役累加"，见 §7
      · hb.flush()；按结果返回 OK / DRAIN_TIMEOUT / MASTER_LOST
④ master _reap_children → _record_exit → metrics.retire(wid)（计数器不回退）+ 从 pending collect 中剔除
```

### 6.6 与设计不同的地方（实现取舍）

- 没有独立"预检 worker"：`SCALE_UP` 阶段本身就是预检——新 worker 起不来时旧 worker 全在，失败不触及流量。
- 文件监听是 **mtime 轮询**（`reload_interval`），不是 inotify/kqueue：master 不能有线程，接口留在 `ConfigWatcher`。
- `reload_mode=restart`（exec 自重启）未实现，记警告后按 `strict` 处理。

**坑（两个真实 bug，读这段代码时注意）**：
1. `WorkerHandle.config_version` 只能由 `_spawn_one` 写。若让 `CONFIG_ACK` 也写它，HOT-W 回执会让旧 worker 在 rollout 眼里变成"新 worker"，于是 rollout 判定"无需替换"直接完成——日志说 reloaded、版本号前进，但旧代码还在跑。
2. `Rollout` 的容量下限是 `min_healthy` 而不是 `target`；`target=2` 时 `min_healthy` 默认是 1，替换期间允许只剩 1 个 ready 的 worker。

---

## 7. 事件：有人抓 `/metrics`

### 7.1 监督模式（数据在 master，进程在 worker）

```
① select 唤醒 → arbiter._poll_once → key.data 是元组 → InternalEndpoint.on_event(key, mask)
② runtime/internal_ep.py::on_event
      · "listen" → _accept()：非阻塞 accept，直到 MAX_CONNECTIONS(8)，注册读写事件
      · "conn"   → _READ：_fill() 收字节；_WRITE：_flush() 继续写
③ _fill → 收到 \r\n\r\n → _dispatch(conn)
      · 只允许 GET/HEAD；路径分发到 /metrics /healthz /readyz /debug/state
④ _start_collect(conn)
      · provider.collect() → arbiter._begin_collect()
            · 对每个 live worker：ctl.send_json(Message.COLLECT, {"id": token})（满则跳过该 worker）
            · 记 _collect_pending[token] = 待回执的 wid 集合、_collect_deadline[token]
      · 全部已回执 → 立即 _respond_body(render)
      · 否则 conn.state = _WAIT，把 socket 从 selector 摘掉，**等 tick 兜底**
⑤ worker：_control_loop → _handle_control(COLLECT) → _send_metrics(id)
      · server.metrics.export() → obs/snapshot.py::Snapshot
      · 超过 48KB 就整族丢弃并标 truncated
      · hb.send_json(Message.METRICS, {"id", "wid", "snapshot"})
⑥ master：_tick → _read_pipes → _handle_frame(METRICS) → _apply_metrics
      · decode_snapshot → metrics_hub.MetricHub.update(wid, snapshot, now)
      · _collect_pending[token].discard(wid)
      · payload["final"] → metrics.retire(wid)
⑦ 下一个 tick：endpoint.tick(now) → _provider.collected(token) 为真（或到 deadline）
      → _respond_body(200, text/plain, provider.render())
      → arbiter._render_metrics() → hub.render(now, max_age, extra=_master_metrics())
              · 退役累加：retired + Σ live（counter/histogram）；gauge 只算 live
              · 附 keel_metrics_snapshot_age_seconds / keel_metrics_partial
              · extra：keel_workers / keel_config_version / 重载与重试计数等 master 自有指标
⑧ 渲染文本：obs/snapshot.py::render_prometheus（bucket 展开、escaped labels）
```

**降级**：某个 worker 超时没回 → 用它上一次快照 + `keel_metrics_partial 1` + 该 worker 的 age 指标。

### 7.2 单进程（数据就在本进程）

```
runtime/internal_ep.py::serve_internal_async（Server._start_internal 里启动）
   → asyncio 收请求 → build_response(method, path, render=..., ready=..., health=..., debug_state=...)
   → render 直接是 registry.render_prometheus()（无 collect、无聚合）
```

### 7.3 另外三个端点

| 路径 | 数据来源（监督模式） | 单进程 |
|---|---|---|
| `/healthz` | `arbiter._healthz()`：uptime/pid/worker 数 | `Server._debug_state` 旁的 lambda |
| `/readyz` | `arbiter._readyz()`：ready >= workers 且未在关闭 → 200，否则 503 + 每个 worker 明细 | 恒 200（`mode: in-process`） |
| `/debug/state` | `arbiter._debug_state_dump()`，需 `--enable-debug-endpoints` | `Server._debug_state` |

**坑**：`/metrics` 的等待发生在**连接**上，不在 tick 上——这正是"抓取慢不会拖慢监督"的原因。改动这里时不要引入阻塞等待。

---

## 8. 事件：优雅关闭

### 8.1 master

```
① _request_stop(reason)（来自信号或致命错误）→ self._stopping = True
② _main_loop 退出 → finally: _shutdown()
③ _shutdown()
      a. 对每个 live worker：_send_drain(deadline_ms=graceful_timeout*1000) + handle.begin_drain(now)
      b. while table.live() and now < deadline: _poll_once(0.05)     ← 仍在跑完整 tick
      c. 超时未退 → spawner.interrupt(pid)（SIGTERM），再等 _TERM_GRACE(2s)
      d. 仍未退 → spawner.terminate(pid)（SIGKILL），再等 _KILL_GRACE(5s)
      e. 仍然活着 → 记 error、关通道、从表里移除（内核资源耗尽才会到这）
      f. _cleanup()：关 endpoint、关 selector、恢复信号处理器、关 listener
```

`_force`（第二个 SIGINT）会跳过 b 的预算，直接进入 c/d。

### 8.2 worker

```
① _drain()（见 §6.5 ③）
② server.shutdown(timeout=budget)：
      a. _server.close()（释放 accept）；_stop_acceptor()
      b. 每个连接：conn.begin_drain(idle_grace=drain_idle_grace)
             · 无 in-flight → 挂一个 grace 定时器后关闭（给"刚 accept、请求在途"的连接机会）
      c. drain 循环：等 _connections 与 _adopting 都空，且连续 quiet(≤50ms) 无新连接
      d. 超时 → conn.abort() 强制关闭并记 forced_close
      e. access.close()：flush 访问日志、停 flusher 线程
      f. _internal_server.close()（单进程才有）
      g. router.shutdown() 或 lifespan.shutdown() + adapter.shutdown()（WSGI 线程池在这里关）
```

**分支/坑**：
- worker 内部截止时间必须**严格早于** master 的强杀时间（`DRAIN_SAFETY = 0.9`）。
- `begin_drain` 的 `idle_grace` 与 drain 循环的"静默窗口"是两件不同的事：前者救"已 accept、请求在路上"的连接，后者救"正在 adopt"的连接。
- 关闭期间 `/metrics` 仍然可抓（`_tick` 在 `_stopping` 时也会 `endpoint.tick`），便于观察关闭过程。

---

## 9. 附录

### 9.1 一页纸调用链（贴在显示器旁边那种）

```
启动（单进程）  cli.main → api.run → asyncio.run(_serve) → Server.start → adapter.startup → _create_listener
启动（监督）    api.run → Arbiter.run → _boot → _boot_workers → (_spawn_one → spawner.spawn → worker_main → Server.start)
TCP 到达        data_received → _ensure_processing → _process
HTTP 请求       _process → _handle_request → RequestCycle → adapter.handle
   ASGI         ASGIAdapter.handle → app(scope, receive, send)
   WSGI         WSGIAdapter.handle → pool.submit(_thread_main) → app(environ, start_response) → OutputBridge → pump
请求收尾        cycle.finish → _record_request（指标 + 访问日志）→ keep-alive 或 close
信号            SignalHub._handle → 自管道 → _poll_once → _tick → _drain_signals
热重载          watcher.poll/SIGHUP → _request_reload → _reload → diff → CONFIG 广播 / Rollout → _drive_rollout
抓指标          InternalEndpoint.on_event → _start_collect → COLLECT → worker._send_metrics → METRICS → hub.update → render
关闭            _request_stop → _shutdown → DRAIN → worker._drain → server.shutdown → 逐级 SIGTERM/SIGKILL
```

### 9.2 结构速查

| 结构 | 位置 | 关键字段/语义 |
|---|---|---|
| `Config` | `config/snapshot.py` | frozen；`digest` 判断"真变了"；`overrides` 让 CLI 优先于文件 |
| `ChangeSet` | `config/classify.py` | `hot_m/hot_w/roll/immut` + `worker_count`；`needs_rollout` |
| `WorkerHandle` | `supervisor/worker_table.py` | `state`、`config_version`(spawn 时)、`acked_version`(HOT-W)、`inflight` |
| `Rollout` | `supervisor/rolling.py` | `step()` 每 tick 一个决策；`is_new()` 用 `config_version` |
| `RequestCycle` | `protocol/cycle.py` | 一次请求的 ASGI 视图；`mount`/`root_path`/`adapter` 在构造时确定 |
| `ResponseWriter` | `protocol/writer.py` | 头只写一次；`bytes_sent`；HEAD 抑制 body |
| `Snapshot`/`Family` | `obs/snapshot.py` | 传输单位；counter/gauge/histogram 三种 row 形状 |
| `MetricHub` | `supervisor/metrics_hub.py` | `live` + `retired`；gauge 不退役 |
| `BodyPipe` | `apps/wsgi_input.py` | loop→线程有界交接；`feed()/read()` |
| `OutputBridge` | `apps/wsgi_output.py` | 信用窗口；`emit()` 满则阻塞；`abort()` 让线程可退出 |
| `_Conn` | `runtime/internal_ep.py` | 端点连接状态机：`_READ/_WAIT/_WRITE` |

### 9.3 最容易看漏的七处

1. **`call_soon_threadsafe` 是唯一合法的跨线程入口**：accept 线程→loop（`_adopt`）、WSGI 线程→loop（`OutputBridge._signal`、`start_pump`）。在线程里直接 `create_task` 不会唤醒 loop，表现为"请求永远不返回"。
2. **`_processing` 标志**让每条连接只有一个处理 task；`_ensure_processing` 是幂等的。
3. **`PAUSED` 不等于 body 结束**：h11 缓冲到上限时会返回它。
4. **`cycle.send` 与 `cycle.start_response/write_body/end_response` 是同一套状态机**，WSGI 走后者；不要在两处各写一套响应状态。
5. **`server.adapter` 在 router 模式下是 `None`**：请求走 `cycle.adapter`（由 `mount` 决定）。
6. **`_fill_capacity` 在有 rollout 时被跳过**：容量由 rollout 独占，否则两者抢 surge 预算。
7. **访问日志不记请求头、path 不含 query**：这是安全选择，不是遗漏。

### 9.4 断点建议（一次看清大部分路径）

| 想看什么 | 断在哪 |
|---|---|
| 启动与装配 | `api.run`、`Server.start`、`Arbiter._boot` |
| 请求全流程 | `http1.data_received`、`_handle_request`、`ASGIAdapter.handle` / `WSGIAdapter._thread_main` |
| 响应写回 | `writer.write_head`、`writer.write_body`、`cycle.finish` |
| 进程管理 | `arbiter._tick`（一个 tick 里能看到所有决策）、`_handle_frame` |
| 热重载 | `_reload`、`Rollout.step`、`_drive_rollout` |
| 指标 | `MetricHub.update`、`MetricHub.render`、`InternalEndpoint._start_collect` |

想要"最小可读路径"，建议先按 §1 → §5 → §8 读一遍（约 900 行），剩下的都是在这个主干上挂分支。

### 9.5 已知取舍（读代码时会觉得"这里怪怪的"）

① **ASGI 应用在响应中途抛异常时，chunked 响应会被"正常收尾"。**
`cycle.finish()` 在响应已开始时只调 `writer.finish()`；若应用没设 `Content-Length`，`writer.finish()` 会直接 `encode_end()` 发出结束块，客户端于是看到"200 + 比预期短"的完整消息，而不是截断。
有 `Content-Length` 时 `writer.finish()` 会发现长度不符并 `abort()`，这是正确行为。
WSGI 路径不这样：`WSGIAdapter` 在 headers 已发时会显式 `cycle.writer.abort()`（见 `apps/wsgi.py` 的错误处理）。**两条路径对"中途失败"的处置不一致，是一个值得后续统一的点**（建议 ASGI 侧改为 headers 已发就 abort）。

② **`cycle.receive()` 把 `PAUSED` 当成 body 结束。**
h11 缓冲到上限时返回 `PAUSED`，此时并非真的到 EOF。当前实现按"结束"处理（`_body_done = True`），对超大且分片极碎的 body 有截断风险；实际服务的请求里很难触发（h11 会先把能出的事件都出完）。

③ **`reload_mode = "restart"` 只记一条警告。**
`_reload` 里判断后按 `strict` 继续；exec 自重启（§11.7 的 USR2 路径）没有实现。

④ **单 worker 的 reload 是无损的（已实测），但前提是新 worker 能起来。**
`surge = 1` 让替换顺序变成"先起新的、READY 之后再 drain 旧的"，所以 target=1 时也不会出现没有健康副本的窗口（实测 2995 请求 0 失败）。真正会中断的是"新代码起不来"——那时中止 rollout，旧 worker 继续跑。

⑤ **`/debug/state` 与 `/metrics` 共用端口**，默认只绑 `127.0.0.1`；一旦 `metrics_bind` 配成 `0.0.0.0` 就会把内部拓扑暴露出去。
