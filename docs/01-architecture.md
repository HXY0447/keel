# 01 · 整体架构与设计

> 项目代号：**Keel** · 文档版本：Draft v0.1 · 状态：待评审 · 关联文档：`00-research-and-prior-art.md`、`02-modules-and-interfaces.md`

---

## 1. 设计目标与非目标

### 1.1 目标

| #  | 目标                       | 可验收的判据                                                                       |
| -- | ------------------------ | ---------------------------------------------------------------------------- |
| G1 | 同一进程内同时服务 WSGI 与 ASGI 应用 | 同一 worker 可挂载多个 app，按 host/path 路由分发；两者共享同一连接管理、超时、指标管道                      |
| G2 | 生产级 Master/Worker 监督     | worker 崩溃 3s 内恢复；假死（event loop 阻塞）可被检测并在 `heartbeat_timeout + 2×drain` 内替换   |
| G3 | 原生可观测性                   | 无需任何应用侧代码或第三方库，`/metrics` 即可给出连接级、请求级、进程级、事件循环级四层指标                          |
| G4 | 配置热重载不丢请求                | 修改 `workers`/`log_level`/`timeout` 等参数，P99 无 5xx，容量不低于 `min_healthy`         |
| G5 | 优雅退出语义正确                 | `SIGTERM` 后：不再接新连接 → 在途请求完成 → 空闲 keep-alive 关闭 → `lifespan.shutdown` → 退出码 0 |
| G6 | 纯 Python，零强制依赖           | `pip install keel-server` 后无 C 扩展也能跑；`httptools`/`uvloop` 为可选加速              |
| G7 | 故障可诊断                    | 任一异常路径都有结构化日志 + 指标 + 明确的退出码，不出现"静默卡住"                                        |

### 1.2 非目标（v1 明确不做）

- **不做反向代理**：不实现 upstream/负载均衡/缓存/静态文件服务（可用中间件或前置 Nginx）。
- **不做 HTTP/3**：v1 不做，架构上不预留（QUIC 需要完全不同的传输抽象）。
- **不做进程内多 event loop**：一个 worker 一个 loop、一个线程跑 IO。多 loop 带来的跨 loop 同步复杂度远超收益。
- **不做应用层框架集成**：不内置 Django/FastAPI 专用适配，只通过标准接口对接。
- **不追求 benchmark 第一名**：目标是与 uvicorn 同量级（≥85%），把预算花在正确性和观测上。

### 1.3 设计原则

1. **Master 绝不阻塞、绝不拥有业务逻辑**。Master 只做进程与配置的状态机，任何可能耗时 > 1ms 的操作都要异步化或下放给 worker。
2. **Master 单线程、无 event loop**。用 `selectors` 手写事件循环，避免 asyncio 在 fork 场景下的状态污染（详见 §12.1）。
3. **信号只入队，不执行**。所有信号处理器只做 `queue.append(sig)` + 写 self-pipe，实际动作在主循环里串行执行。
4. **配置是不可变快照**。运行期不存在"可变配置对象"，只有 `ConfigSnapshot(version=N)`，替换即生效。
5. **所有时间用 `time.monotonic()`**。绝不使用 `time.time()` 做超时判定（NTP 跳变会导致批量误杀）。
6. **热路径零分配优先**。per-request 对象能复用就复用，能 `__slots__` 就 `__slots__`。
7. **失败必须可见**。任何 `except` 都必须至少计数一次；不允许裸 `pass`。

---

## 2. 总体架构

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                              Master (Arbiter)                                │
│  单线程 · selectors 事件循环 · 无 asyncio · 无业务代码                          │
│                                                                              │
│  ┌────────────┐ ┌────────────┐ ┌────────────┐ ┌────────────┐ ┌────────────┐  │
│  │ SignalHub  │ │ WorkerTable│ │ HealthMon  │ │ ConfigMgr  │ │ MetricHub  │  │
│  │ self-pipe  │ │ pid→Worker │ │ 心跳/超时   │ │ 快照+diff  │ │ 聚合/退役   │  │
│  └────────────┘ └────────────┘ └────────────┘ └────────────┘ └────────────┘  │
│  ┌────────────┐ ┌────────────┐ ┌────────────┐ ┌──────────────────────────┐  │
│  │ ListenerSet│ │ FileWatch  │ │ InternalEP │ │ LifecycleFSM (全局状态机) │  │
│  │ TCP/UDS/FD │ │ inotify/   │ │ /metrics   │ │ BOOT→RUN→DRAIN→EXIT      │  │
│  │            │ │ kqueue     │ │ /healthz   │ │                          │  │
│  └────────────┘ └────────────┘ └────────────┘ └──────────────────────────┘  │
└───────┬──────────────┬───────────────┬──────────────┬───────────────┬────────┘
        │ listen fd    │ 心跳 pipe      │ 控制 pipe     │ 信号           │ 配置
        │ (继承)        │ (每 worker)    │ (每 worker)   │               │
┌───────▼──────────────▼───────────────▼──────────────▼───────────────▼────────┐
│                            Worker × N (fork/spawn)                           │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │ asyncio event loop (uvloop 可选)                                        │  │
│  │                                                                        │  │
│  │  Listener ──► ConnectionPool ──► HTTP/1.1 Protocol ──► Dispatcher      │  │
│  │  (accept)     (限流/配额)        (sans-IO Parser)      (路由/中间件)     │  │
│  │                                                          │             │  │
│  │                                        ┌─────────────────┴──────────┐  │  │
│  │                                        ▼                            ▼  │  │
│  │                                  ASGIAdapter                   WSGIAdapter│
│  │                                  (原生 await)              (线程池+信用)  │  │
│  │                                        │                            │  │  │
│  │                                        └──────────┬─────────────────┘  │  │
│  │                                                   ▼                    │  │
│  │                                          ResponseWriter              │  │
│  │                                          (背压/分块/keep-alive)        │  │
│  │                                                                        │  │
│  │  ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌─────────────┐  │  │
│  │  │ Metrics  │ │ AccessLog│ │ Lifespan │ │ Watchdog │ │ Heartbeat   │  │  │
│  │  │ Registry │ │ (ring)   │ │ Manager  │ │ (loop    │ │ Sender      │  │  │
│  │  │ (striped)│ │          │ │          │ │  lag)    │ │             │  │  │
│  │  └──────────┘ └──────────┘ └──────────┘ └──────────┘ └─────────────┘  │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│  ThreadPool (仅 WSGI 用, 默认 threads=8)                                      │
└──────────────────────────────────────────────────────────────────────────────┘
```

### 2.1 职责边界（一句话版）

| 组件                    | 只做                                 | 绝不做                              |
| --------------------- | ---------------------------------- | -------------------------------- |
| Master                | 进程生命周期、socket 持有、配置分发给、指标聚合        | 解析 HTTP、调用应用、创建 asyncio loop、起线程 |
| Worker                | 接入连接、解析协议、调用应用、产出响应、上报指标           | fork 子进程、读写配置文件、决定自身重启策略         |
| WSGI 线程池              | 执行同步应用代码                           | 直接读写 socket（必须经由 loop 的信用机制）     |
| InternalEP (Master 内) | 应答 `/metrics` `/healthz` `/readyz` | 处理业务请求、长连接                       |

---

## 3. 进程与线程模型

### 3.1 为什么 Master 不用 asyncio

三个理由：

1. **fork 安全**：Master 若持有 asyncio loop，fork 出来的子进程会继承 loop 的 self-pipe、selector、以及可能存在的 `ThreadPoolExecutor`。Python 3.12+ 明确对多线程 fork 告警。
2. **可预测性**：Master 的控制逻辑是低频状态机（tick 100–250ms），用 `selectors` + 显式状态机比 asyncio 的隐式调度更容易推理、更容易写单元测试。
3. **启动顺序**：监听 socket 必须在 fork 之前创建，而 `loop.create_server()` 会把 socket 交给 loop 管理。用裸 `socket` 对象可以完全掌控生命周期。

Master 的主循环形如：

```python
def run(self):
    self._boot()                       # 建 listener、装信号、fork 首批 worker
    while not self._should_exit():
        timeout = self._next_deadline()          # 自适应：min(所有定时器) - now, 夹在 [0.05, 1.0]
        events = self._selector.select(timeout)  # 被 self-pipe 唤醒则立即返回
        self._drain_wakeup()
        self._dispatch(events)                   # fd → handler
        self._reap_children()                    # 必须在 dispatch 之后，避免信号饥饿
        self._tick()                             # 定时任务：健康检查、指标截止、reload 防抖
```

**关键约束**：单次 `_tick()` 执行时间必须 < 50ms。为此所有可能慢的操作（读配置、DNS、写日志到磁盘）都必须拆分或延后。若检测到 tick 超时，记录 `master_tick_overrun_seconds`。

### 3.2 Worker 内部线程清单

| 线程               | 数量          | 用途                                 | 可否省略            |
| ---------------- | ----------- | ---------------------------------- | --------------- |
| Main（loop）       | 1           | 全部 IO 与协议                          | 否               |
| WSGI ThreadPool  | `threads` 个 | 执行同步应用                             | 纯 ASGI 时为 0     |
| Log flusher      | 1           | 访问日志批量落盘                           | 可（同步写 stderr 时） |
| Metrics exporter | 0           | 指标全部 push 给 Master，worker 内无后台上报线程 | —               |

> 注意：worker 内的线程是安全的（fork 已完成）。但**任何线程都不得在 fork 之前存在于 Master 中**。

### 3.3 进程树与 fd 继承

```
systemd (PID 1) ── Master (持有 listen fd, pidfile, inotify fd)
                     ├── Worker 0  fds: [listen, hb_pipe_w, ctl_pipe_rw, stdio]
                     ├── Worker 1  fds: 同上
                     └── Worker N
```

fork 后子进程立即执行 `_sanitize_fds(keep={...})`：遍历 `/proc/self/fd`（Linux）或 `fcntl(F_GETFD)` 扫描（不超过 `RLIMIT_NOFILE` 上限，用二分探测），关闭白名单之外的所有 fd。**必须关闭 Master 的 self-pipe 与 inotify fd**，否则子进程会继承一个永远不会被读的 inotify 队列。

---

## 4. 启动时序（Boot Sequence）

```
[0] 解析 CLI/env/配置文件 → ConfigSnapshot v1（校验失败 → exit 2）
[1] 初始化日志（此时还不知道 worker 数，先写 stderr）
[2] 写 pidfile（O_EXCL，已存在且进程活着 → exit 1）
[3] 创建 ListenerSet
      - TCP: socket(AF_INET6/AF_INET, SOCK_STREAM|SOCK_NONBLOCK|SOCK_CLOEXEC)
             SO_REUSEADDR / 可选 SO_REUSEPORT / backlog / TCP_NODEFER
      - UDS: bind + chmod + 检测残留 socket 文件
      - FD: 从 systemd LISTEN_FDS 或 --fd 继承
      - 失败 → exit 5
[4] --preload 时：在 Master 内 import 应用模块（仅 import，不调用 factory）
      检测 threading.active_count() > 1 → 告警，降级为非 preload
[5] 启动 InternalEP（/metrics /healthz），默认 127.0.0.1:9100，失败 → 告警但继续
[6] 安装信号处理器（TERM/INT/QUIT/HUP/USR1/USR2/WINCH/TTIN/TTOU/CHLD）
[7] fork 首批 workers（默认 workers = min(2*CPU+1, 32)）
[8] 等待全部 worker 报告 READY（受 boot_timeout 约束，默认 30s）
      任一 worker exit code 3/4 → Master exit 3/4（不重试）
      超时 → 标记该 worker UNRESPONSIVE，SIGKILL 后重试一次；再失败 → exit 3
[9] 切换到 RUNNING，写 "ready" 到 sd_notify（若可用）
[10] 进入主循环，开始 tick
```

**启动期间的状态可见性**：`/healthz` 从 [5] 起就返回 200（进程活着）；`/readyz` 在 [8] 完成前返回 503 并带 `{"reason": "workers_booting", "ready": 0, "expected": 4}`。这正是 K8s readiness probe 需要的语义。

**为什么 [8] 要等全部 READY 而不是第一个 READY**：等到全部 ready 才开始接流量，可以避免"部分 worker 冷启动中、其余 worker 被瞬间打满"的雪崩。代价是启动慢一点。提供 `--partial-ready` 开关允许第一个 worker ready 即放行（适合超大集群快速扩容）。

---

## 5. 连接与请求生命周期


### 5.1 连接级状态机

```
                   accept()
                      │
                      ▼
              ┌───────────────┐  header 超时
              │  READING_HEAD │ ──────────────► 408 + close
              └───────┬───────┘
                      │ 完整 header
                      ▼
              ┌───────────────┐  超限
              │  DISPATCHING  │ ──────────► 431/414/400
              └───────┬───────┘
                      │ 应用开始响应
                      ▼
       ┌──────────────┴──────────────┐
       ▼                             ▼
┌──────────────┐             ┌──────────────┐
│  STREAMING   │             │   WAITING    │  (WSGI: 线程池排队)
│  (写响应)     │             │   _WORKER    │
└──────┬───────┘             └──────┬───────┘
       │ 响应完成                     │
       ▼                             ▼
┌──────────────┐             ┌──────────────┐
│  KEEPALIVE   │◄────────────┘  (回到 READING_HEAD)
│  (空闲等待)   │
└──────┬───────┘
       │ keepalive 超时 / 客户端关闭 / drain 信号
       ▼
    CLOSED
```

**状态机的实现位置**：`ConnectionState` 是一个 `__slots__` 类，持有 `parser / transport / inflight / last_activity / requests_served`。所有状态迁移都通过 `_transition(new_state)` 单点执行，并在其中更新指标 —— 保证不会漏计。

### 5.2 一次请求的完整路径（ASGI）

```
1. loop 收到 readable → conn.data_received(bytes)
2. parser.feed(data) → 产出 (method, target, headers) 或 NEED_MORE
3. 配额检查：header 数/大小、URI 长度、方法合法性 → 不合规直接构造错误响应
4. 构造 scope dict（含 client/server/scheme/http_version/headers/state）
5. 构造 receive 队列（body 分片 / disconnect 事件）
6. await app(scope, receive, send)   ← 由 Dispatcher 包裹超时与并发槽
7. send({"type":"http.response.start"}) → ResponseWriter.write_head()
8. send({"type":"http.response.body"}) → ResponseWriter.write_body() → drain
9. 响应结束 → 记录指标/访问日志 → 若 keep-alive 则重置 parser 回到 1
```

### 5.3 一次请求的完整路径（WSGI）

```
1-5 同上（scope 阶段不同：构造 environ 而非 scope）
6. 提交到线程池（提交前检查队列深度，超限 → 503 而非排队）
7. 线程：result = app(environ, start_response)
       start_response 记录 status/headers 到 _WSGIResponseState
       返回 iterable
8. 线程拉取 iterable 的每个 chunk，通过「信用窗口」交给 loop
9. loop 侧 write_head（首次 chunk 时）+ write_body + drain
10. 线程结束 → 调用 iterable.close() → 通知 loop 响应完成
```

**为什么 WSGI 不能简单地 `await to_thread(app)`**：那样必须把整个响应缓冲在内存里才能写出，大文件/流式响应会 OOM。必须做成**边生产边消费**的信用机制（详见 §8）。

---

## 6. 协议层设计

### 6.1 sans-IO 核心

```
HTTPParser (ABC)
  ├── H11Parser      (纯 Python, 默认兜底)
  └── HttptoolsParser(llhttp 绑定, 默认加速)
       ▲
       │ 只能通过 feed() 喂字节，通过事件回调产出结构化事件
       │ 绝不直接碰 socket
```

事件类型（`ParseEvent`）：

```python
RequestStart(method: bytes, target: bytes, version: str)
Header(name: bytes, value: bytes)          # 原始 bytes, 不做解码
HeadersComplete(keep_alive: bool, chunked: bool, content_length: int|None)
BodyChunk(data: memoryview)
BodyComplete()
ParseError(kind: ErrorKind, detail: str)
```

把"解析"和"IO"分离，带来三个好处：

1. **可测试**：用固定字节序列喂进去即可断言事件流，无需 socket。
2. **可配额**：每产出一个事件就检查资源上限（header 数、总字节数），可以在超限时立刻中止，而不是等解析完再判断。
3. **可替换**：h11 与 httptools 的差异被隔离在一个薄适配层里。

### 6.2 必须显式处理的协议边角

| 场景                                          | 处理方式                                    | 理由                   |
| ------------------------------------------- | --------------------------------------- | -------------------- |
| `Content-Length` 与 `Transfer-Encoding` 同时存在 | **400 + 立即关闭**（RFC 7230 §3.3.3）         | 请求走私（smuggling）的主要载体 |
| 多个 `Content-Length` 值不一致                    | 400                                     | 同上                   |
| 多个 `Transfer-Encoding` 且末位非 `chunked`       | 400                                     | 同上                   |
| `Transfer-Encoding: chunked` 出现在 HTTP/1.0   | 400                                     | 1.0 不支持              |
| 请求行 > `max_request_line`（默认 8KB）            | 414 + close                             | 防内存放大                |
| header 总数 > 100 或总字节 > 16KB                 | 431 + close                             | 同上                   |
| header 名含非法 token 字符                        | 400                                     | 防注入                  |
| header 值含裸 CR/LF                            | 400                                     | 防响应拆分                |
| obs-fold（续行，以 SP/HT 开头）                     | 400（严格模式）/ 替换为 SP（宽松模式）                 | RFC 7230 已废弃         |
| `Host` 缺失（HTTP/1.1）                         | 400                                     | RFC 强制               |
| 绝对形式 URI（`GET http://host/path`）            | 提取 path 部分，`Host` 以 URI 为准              | 代理场景                 |
| `Expect: 100-continue`                      | 在应用读取 body 前发 `HTTP/1.1 100 Continue`   | 否则客户端等 1s 才发 body    |
| 客户端在响应前断开                                   | 取消 task，计数 `client_disconnect_total`    | 避免无谓计算               |
| pipelining（同连接连续请求）                         | 串行处理，不并发（RFC 允许但实践中罕见）                  | 并发会破坏响应顺序            |
| `HEAD` 请求                                   | 正常走应用，但**丢弃 body**，保留 `Content-Length`  | 常见 bug 来源            |
| `101 Switching Protocols`                   | 交给 upgrade 处理器（WebSocket），连接脱离 HTTP 状态机 |                      |

### 6.3 错误响应策略

服务器自己生成的错误响应（400/408/413/414/431/501/505/503）必须：

- 只用一个极小的静态模板（不调用应用），避免应用本身出错时无响应；
- 带 `Connection: close`；
- 计入 `keel_http_errors_total{code, phase}`，`phase ∈ {parse, limit, dispatch, app, write}`；
- 若 `--error-pages` 配置了自定义目录，则读文件（带缓存），否则用内置。

---

## 7. ASGI 适配器

### 7.1 scope 构造

```python
scope = {
    "type": "http",
    "asgi": {"version": "3.0", "spec_version": "2.3"},
    "http_version": "1.1",
    "method": "GET",
    "scheme": "https" if tls else "http",
    "path": "/api/users/42",           # percent-decoded, UTF-8
    "raw_path": b"/api/users/42",      # 原始字节，未解码
    "query_string": b"a=1&b=2",        # 原始字节，不解析
    "root_path": config.root_path,
    "headers": [(b"host", b"..."), ...],  # 小写 name，保持顺序，重复 header 保留多份
    "client": ("1.2.3.4", 51234),
    "server": ("0.0.0.0", 8000),
    "state": {},                        # 每连接独享，用于中间件传递状态
    "extensions": {"http.response.trailers": {}},
}
```

**`state` 的语义**：ASGI 规范中 `scope["state"]` 是**连接级**的（lifespan 产生的 `state` 是深拷贝的基底）。本项目实现为：lifespan 结束时生成 `lifespan_state`，每个新连接 `copy()` 一份作为 `scope["state"]`。这样中间件可以往里塞每连接的数据而不会串。

### 7.2 receive 状态机

```
状态：EXPECT_BODY → BODY_READING → BODY_DONE → (DISCONNECTED)

receive():
  if 队列非空: return 队列头
  if 请求 body 未读完:
      await body_queue.get()          # 由协议层在收到 data 时 push
  else:
      # body 读完，进入"等待断开"语义
      await disconnect_event.wait()   # 不返回空 body，符合规范
      return {"type": "http.disconnect"}
```

**关键点**：body 读完后 `receive()` **必须挂起**而不是立即返回 `http.disconnect`。很多实现（包括早期 uvicorn）在这里做错，导致长轮询应用误判客户端已断开。

**背压**：`body_queue` 有界（默认 4 个分片或 256KB）。队列满时协议层**暂停读取 socket**（`transport.pause_reading()`），从而把压力反推到 TCP 窗口。这是端到端背压的唯一正确做法。

### 7.3 send 状态机

```
状态：PRE_START → STREAMING → DONE → (ERROR)

send({"http.response.start"}):
    PRE_START → 校验 status 范围、header 合法性、Content-Length 与 body 一致性
    → 写出状态行 + headers（若 body 允许流式则不写 CL）
    → STREAMING

send({"http.response.body", "body": b"..."}):
    PRE_START 时先隐式 start（200）
    → write(body) → 若 more_body=False 则 DONE

send({"http.response.body", "body": ..., "more_body": True}):
    → write(body) → await drain()   # 写缓冲高水位时挂起，形成背压

DONE 之后再 send → RuntimeError（规范推荐）
```

**应用未发送 `http.response.start` 就返回**：视为协议违规，服务器补一个 500 并记录 `keel_app_protocol_errors_total{kind="missing_start"}`。

**应用抛异常时**：

- 若还在 `PRE_START`：可以写 500（若配置 `--catch-app-errors`，默认 true），并把 traceback 打到 error log。
- 若已 `STREAMING`：**无法补救**，只能 `transport.abort()`，让客户端看到连接中断而不是"看似完整但被截断"的响应（后者更危险）。

### 7.4 超时与取消

三种超时，互相独立：

| 超时                | 计量起点        | 默认      | 超时行为                  |
| ----------------- | ----------- | ------- | --------------------- |
| `header_timeout`  | accept 后    | 5s      | 408 + close           |
| `request_timeout` | header 解析完成 | 30s（可关） | 取消 task；若已开始响应则 abort |
| `idle_timeout`    | 上一个响应完成     | 5s      | 静默 close（不发 408）      |

**取消语义**：`request_timeout` 触发时，向处理该请求的 task 调用 `cancel()`。应用必须在 `except asyncio.CancelledError` 中清理并 `raise`。若应用吞掉了 `CancelledError`（常见的坏习惯），服务器在 `cancel_timeout`（默认 1s）后再 `transport.abort()` 并计数 `keel_app_cancelled_ignored_total` —— 这个指标能直接定位"吞取消"的库。

---

## 8. WSGI 适配器（最复杂的部分）

### 8.1 线程模型与队列

```
           loop 线程                              worker 线程池
    ┌────────────────────┐                  ┌─────────────────────┐
    │ Dispatcher         │  run_in_executor │  thread-1           │
    │  ├─ 检查队列深度     │ ───────────────► │  app(environ, sr)   │
    │  └─ future          │                  │  for chunk in it:   │
    │                     │  ◄───────────────│    credit.acquire() │
    │  ResponseWriter     │   (queue.Queue)  │    out_q.put(chunk) │
    │  out_q.get() → write│                  │  it.close()         │
    └────────────────────┘                  └─────────────────────┘
```

**线程池**：`ThreadPoolExecutor(max_workers=threads, thread_name_prefix="keel-wsgi")`。  
**为什么不用 `asyncio.to_thread`**：无法控制队列深度（默认无界），无法在线程池饱和时快速失败，也无法在 shutdown 时拒绝新任务。必须自建 `BoundedExecutor`：

```python
class BoundedExecutor:
    def __init__(self, max_workers, queue_limit):
        self._sem = threading.Semaphore(max_workers + queue_limit)
    def submit(self, fn, *a):
        if not self._sem.acquire(blocking=False):
            raise PoolSaturated()          # → 503 + Retry-After
        ...
```


### 8.2 信用背压（核心难点）

线程是同步的，loop 是异步的。线程要往 socket 写数据，但写操作只能由 loop 执行，且写不完时必须**阻塞线程**而不是缓冲到内存爆炸。

**错误做法**：线程 `loop.call_soon_threadsafe(queue.put_nowait, chunk)`，队列无界 → 内存暴涨。  
**错误做法**：线程 `asyncio.run_coroutine_threadsafe(q.put(chunk), loop).result()` → 每次 chunk 一次跨线程调度，吞吐暴跌，且在 loop 已关闭时会永久挂起。

**本项目的做法 —— 信用窗口（credit window）**：

```
共享状态（每请求一个）：
    credit: int = 4                      # 允许在途的 chunk 数
    credit_cv: threading.Condition       # 线程侧等待
    out_queue: queue.Queue(maxsize=4)    # 线程 → loop
    error_flag: threading.Event          # loop 侧通知线程中止

线程侧（生产者）：
    while True:
        with credit_cv:
            while credit <= 0 and not error_flag.is_set():
                credit_cv.wait(timeout=0.1)      # 带超时，便于响应中止
            if error_flag.is_set(): raise ClientGone()
            credit -= 1
        out_queue.put(chunk)                      # 不会阻塞（容量=初始 credit）

loop 侧（消费者）：
    while True:
        chunk = await loop.run_in_executor(None, out_queue.get)   # 或用 call_soon 轮询
        await writer.write(chunk)
        await writer.drain()                       # 真正的背压点
        with credit_cv:
            credit += 1
            credit_cv.notify()
```

**为什么 `out_queue.put` 不会阻塞**：`maxsize == 初始 credit`，而线程在 put 之前必须先拿到 credit。不变式保证 put 永远有空间。这样避免了"put 阻塞导致 credit 永远不归还"的死锁。

**取消路径**：客户端断开/请求超时 → loop 侧设 `error_flag` + `credit_cv.notify_all()` → 线程从 `wait` 返回并抛 `ClientGone` → 线程跳出循环、执行 `close()`、正常返回 → loop 侧丢弃剩余 chunk。这条路径**必须**保证线程能退出，否则线程池会被僵尸请求占满。

**`out_queue.get()` 为什么用 executor**：`queue.Queue.get()` 是阻塞的，不能在 loop 里直接调。用 `run_in_executor(None, ...)` 会占用默认 executor 的线程 —— 这会与 WSGI 线程池争抢。替代方案：给每个请求用 `loop.call_soon` 轮询 + 小睡（实现简单但不优雅），或使用 `janus` 类库（新增依赖）。  
**决策**：用一个专用的 1 线程 `bridge_executor` 专门做"阻塞 get → 转 future"，避免污染默认 executor，也避免轮询。这个线程的职责极简，不会成为瓶颈（每请求最多一次阻塞等待，且唤醒即返回）。

### 8.3 environ 构造（逐字段）

| Key                               | 来源                   | 注意                                                 |
| --------------------------------- | -------------------- | -------------------------------------------------- |
| `REQUEST_METHOD`                  | 解析结果                 | 大写                                                 |
| `SCRIPT_NAME`                     | `config.script_name` | 空串或 `/prefix`，不带尾斜杠                                |
| `PATH_INFO`                       | target 的 path        | **percent-decode 后**再 `decode('latin-1')`；空则为 `''` |
| `QUERY_STRING`                    | target 的 `?` 之后      | **原样**，不解码，不含 `?`                                  |
| `RAW_URI` / `REQUEST_URI`         | 完整 target            | 非标准但被广泛依赖（Django 的 `request.get_full_path` 会用）     |
| `SERVER_PROTOCOL`                 | 版本                   | `HTTP/1.1`                                         |
| `CONTENT_TYPE` / `CONTENT_LENGTH` | header               | 无则**不设**（不是设为空串）                                   |
| `HTTP_*`                          | 其余 header            | `-`→`_`，大写；同名 header 用 `, ` 连接                     |
| `wsgi.version`                    | `(1, 0)`             |                                                    |
| `wsgi.url_scheme`                 | `http`/`https`       |                                                    |
| `wsgi.input`                      | `InputStream` 实例     | 见 §8.4                                             |
| `wsgi.errors`                     | 绑定到 error logger 的流  | 必须 `.write()`/`.flush()` 可用                        |
| `wsgi.multithread`                | `threads > 1`        |                                                    |
| `wsgi.multiprocess`               | `workers > 1`        |                                                    |
| `wsgi.run_once`                   | `False`              |                                                    |
| `SERVER_NAME` / `SERVER_PORT`     | 实际监听地址               | UDS 时用 `localhost`/`''`                            |

**`PATH_INFO` 的编码陷阱**：PEP 3333 要求值是 `str`，且必须能编码回原始字节（latin-1 往返）。所以流程是 `raw_path.decode('latin-1')` 得到"看起来像乱码"的字符串，框架（Django/Werkzeug）再用 `latin-1` 编码回去按 UTF-8 解码。**如果我们提前用 UTF-8 解码，就会破坏这个往返**，导致非 ASCII URL 404。

### 8.4 `wsgi.input` 实现要点

```python
class InputStream(io.RawIOBase):
    def read(self, size=-1): ...        # size=-1 读到 EOF(即 CONTENT_LENGTH 边界)
    def readline(self, limit=-1): ...   # 必须支持，Django 的表单解析依赖它
    def readlines(self, hint=-1): ...
    def __iter__(self): ...             # 逐行迭代
```

- **绝不越过 `CONTENT_LENGTH`**：内部维护 `remaining`，`read()` 返回 `min(size, remaining)`。多读会吃掉下一个 pipelined 请求。
- **`CONTENT_LENGTH` 缺失时**：视为 0（GET 无 body），不尝试读 chunked（WSGI 不支持 chunked 输入，需在分发前把 chunked body 解好并合成 `CONTENT_LENGTH`，或直接 411）。
- **阻塞语义**：`read()` 在线程里阻塞等待 loop 喂数据。内部用一个 `queue.Queue` + `Condition`，与 §8.2 的信用机制对称（方向相反）。
- **`Expect: 100-continue`**：应用第一次 `read()` 时才发 `100 Continue`（延迟发送，避免"应用根本不读 body"时白送 100）。

### 8.5 `start_response` 与迭代器

```python
def start_response(status, headers, exc_info=None):
    if exc_info is not None:
        try:
            if headers_sent:
                raise exc_info[1].with_traceback(exc_info[2])   # 必须重新抛出
        finally:
            exc_info = None
    elif headers_set:
        raise AssertionError("start_response called twice without exc_info")
    headers_set = (status, headers)
    return write   # 返回 write(body) 可调用对象，兼容老式应用
```

- `status` 形如 `"200 OK"`，必须解析出整数码，非法则 500。
- header 值不得含 CR/LF，否则 500（防响应拆分）。
- 应用可能用返回的 `write()` 直接写 body（老式 API）—— 必须支持，且与迭代器输出**按调用顺序**混排。
- 迭代器为空（0 个 chunk）时仍需发送 header（`Content-Length: 0` 若未指定）。
- `len(iterable) == 1` 且是 `bytes` → 可一次性写（快路径）。
- **`close()` 必须在 `finally` 中调用**，包括客户端断开、超时、异常路径。

### 8.6 无法优雅处理的情况（必须写进文档）

1. **线程无法被取消**。`request_timeout` 到期时，Python 线程不能被安全杀死。策略：设置 `abandon` 标志，让线程在下一个信用点或 iterator 边界自然退出；若线程在 `time.sleep(600)` 里，只能等它。此时：
   - 连接已经被 abort，客户端已收到错误；
   - 线程仍在占用池位，计入 `keel_wsgi_abandoned_threads`；
   - 若 `abandoned > threads * 0.5`，worker 主动 `SIGTERM` 自己（退出码 6），由 Master 换一个新 worker —— **用进程替换来回收泄漏的线程**。这是唯一可靠的方案。
2. **`sys.settrace`/`faulthandler` dump**：提供 `--dump-stacks-on-timeout`，在放弃线程前把该线程栈打到 error log，便于定位卡在哪一行。

### 8.7 M2 实现修订（与上面设计不同的三处）

实现时有三处按实测调整，理由都不是"实现方便"，而是设计里的另一个方案有硬伤：

| 设计                                                         | 实现                                                                                   | 原因                                                                                                                                       |
| ---------------------------------------------------------- | ------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------- |
| loop 侧用专用 `bridge_executor` 线程阻塞 `out_queue.get()` 取 chunk | 线程 `put` 后 `loop.call_soon_threadsafe(wake)`，loop 醒来一次批量取空                           | 专用线程的阻塞 get 无法多路复用：N 个并发流式响应就要 N 个被占住的 bridge 线程，等于把线程数翻倍。而"提醒一次"不需要往返，不存在设计里担心的跨线程调度开销（那是 `run_coroutine_threadsafe(...).result()` 的问题） |
| `Expect: 100-continue` 由应用第一次 `read()` 触发                  | 由"第一次 `read()` → 启动 body pump"这条链自然触发                                                | pump 的第一件事就是 `cycle.receive()`，而 `receive()` 本身负责发 100；把 pump 延迟到首次 read 就同时满足了"惰性"和"不读就不发"                                              |
| 未读完的请求 body：直接关闭连接                                         | 先用 `max_drain_bytes` + 1s 上限**丢弃**剩余 body，才决定是否关闭；声明长度超限时提前在响应头写 `Connection: close` | 应用经常不读 body（GET 带 body、提前返回的鉴权中间件）。为此关掉每个 keep-alive 会把吞吐砍一半；而丢字节比关连接贵得多，所以设上限                                                           |

另外：**线程池的饱和语义是"提交时拒绝"而不是"排队"**，`BoundedExecutor` 用信号量把 `max_workers + wsgi_queue_limit` 作为硬上限，满了直接 503 + `Retry-After`。

---

## 9. 应用路由（同 worker 多 app）

```toml
[[apps]]
name    = "api"
module  = "myapp.asgi:app"
interface = "asgi"
mount   = "/api"

[[apps]]
name    = "legacy"
module  = "myapp.wsgi:application"
interface = "wsgi"
mount   = "/"
```

匹配规则（按优先级）：

1. `Host` 精确匹配（`hosts = ["api.example.com"]`）
2. `mount` 前缀最长匹配（`/api` 优先于 `/`）
3. 无匹配 → 404（由服务器直接返回，不进应用）

**每次请求只调用一个 app**。`SCRIPT_NAME`/`root_path` 会设为 mount 前缀，`PATH_INFO`/`path` 去掉前缀 —— 使 Django 的 `FORCE_SCRIPT_NAME` 与 FastAPI 的 `root_path` 行为一致。

**lifespan 的归属**：每个 app 独立 lifespan。启动顺序按配置数组顺序，关闭逆序。任一 app 的 startup 失败 → 整个 worker 启动失败（退出码 3），除非该 app 标记 `optional = true`。

### 9.1 实现说明（M2）

- **挂载即剥离**：`mount` 前缀会被去掉后再交给应用——ASGI 侧 `path` 去掉前缀、`root_path` 设为前缀；WSGI 侧 `PATH_INFO` 去前缀、`SCRIPT_NAME` 设为前缀。这样 Starlette/FastAPI 的 `root_path` 与 Django 的 `SCRIPT_NAME` 语义一致，应用不需要知道自己被挂在哪里。
- 只有 `[[apps]]` 参与了路由时才会剥离。未配置 `[[apps]]` 时，`--root-path` 仅作为 `root_path` 告知 ASGI（与 uvicorn 一致），对 WSGI 则作为 `SCRIPT_NAME` 并从 `PATH_INFO` 剥离（与 gunicorn `--script-name` 一致）。
- **未匹配即 404**，由协议层直接返回，不进入任何应用，也不读 body；响应后关闭连接（无法安全复用一条 body 未知的连接）。
- `optional = true` 的应用 import 失败或 startup 失败时只记 warning 并跳过；非 optional 的失败会让整个 worker 起不来（exit 3），且已启动的 app 会按逆序回滚。

---

## 10. Master 监督子系统（核心）

### 10.1 数据结构

```python
@dataclass
class WorkerHandle:
    wid: int                      # 单调递增，永不复用（避免 generation 混淆）
    pid: int
    generation: int               # = wid，用于指标退役累加
    state: WorkerState            # SPAWNED/BOOTING/READY/DRAINING/UNRESPONSIVE/EXITED
    spawned_at: float             # monotonic
    ready_at: float | None
    last_seen: float              # 心跳最后到达时刻 (monotonic)
    hb_seq: int                   # 收到的最新序号，用于检测丢包/乱序
    restart_count: int
    exit_code: int | None
    exit_signal: int | None
    roles: frozenset[str]         # {"http"} / {"http","metrics-exporter"}
```

**为什么 `wid` 永不复用**：指标聚合用 `(wid, generation)` 做键。如果 pid 复用（Linux 常见），用 pid 做键会把新旧 worker 的计数混在一起。

### 10.2 主循环 tick 的精确顺序

顺序不能随意调换，每一步都依赖前一步的结果：

```
tick():
  1. drain_signals()        # 把 SIG_QUEUE 里的信号按到达顺序处理
  2. reap_children()        # waitpid 循环 → 更新 state=EXITED，记退出码
  3. read_pipes()           # 读所有 worker 的心跳/控制消息（非阻塞）
  4. evaluate_health()      # 基于 last_seen / state 产出"意图"(intent)
  5. execute_intents()      # 真正 kill/spawn（可能是多个，需合并）
  6. run_timers()           # reload 防抖到期、metrics 抓取超时、pidfile 刷新
```

**为什么 `reap_children` 在 `read_pipes` 之前**：worker 可能"发完最后一个心跳就退出"。先 reap 可以避免读到已死进程的残留数据后误判为"还活着"，从而多等一个心跳周期。

**为什么 `evaluate_health` 与 `execute_intents` 分离**：健康判断是纯函数（输入 WorkerTable 快照 + 当前时间 → 输出意图列表），可以单测、可以 dry-run。执行阶段才碰 `os.kill`。这也避免了"边遍历边修改字典"的经典 bug。

### 10.3 信号处理与 self-pipe

```python
def _on_signal(self, signum, frame):
    if len(self._sig_queue) < 64:          # 有界，防止信号风暴打爆内存
        self._sig_queue.append(signum)
    try:
        os.write(self._wakeup_w, b"\x00")  # 非阻塞；EAGAIN 说明管道满，已有待处理唤醒
    except OSError:
        pass
```

- self-pipe 设为 `O_NONBLOCK` + `O_CLOEXEC`。
- `selectors` 注册读端；唤醒后 `os.read(fd, 4096)` 直到 `EAGAIN`（**必须读空**，否则 level-triggered 下会反复唤醒）。
- **信号合并语义**：`SIGTERM` 重复到达只处理一次；`SIGHUP` 重复到达合并为一次 reload（防抖见 §11.5）；`SIGCHLD` 不排队，直接触发一次 `reap_children`（信号可能合并，但 `waitpid` 循环能兜住）。


### 10.4 SIGCHLD 竞态与 phantom worker

这是 supervisor 最容易写错的地方。四个必须处理的场景：

| 场景                           | 表现                                       | 处理                                                 |
| ---------------------------- | ---------------------------------------- | -------------------------------------------------- |
| 信号在 `fork()` 返回前到达           | `waitpid` 拿到一个还没入表的 pid                  | `WORKERS.pop(pid, None)`；不认识就只记日志，不抛异常             |
| 一次 SIGCHLD 对应多个子进程退出         | 只 reap 了一个，剩下的变僵尸                        | `while True: waitpid(-1, WNOHANG)` 直到返回 `(0, 0)`   |
| 没有子进程时收到 SIGCHLD             | `waitpid` 抛 `ChildProcessError` (ECHILD) | 捕获并视为正常                                            |
| worker 自己 `os._exit()` 而没写心跳 | `last_seen` 停在旧值，可能先被判"假死"再被 reap        | 先 `read_pipes` 拿到 EOF（`read() == b""`），立刻标记 EXITED |

**EOF 即死亡**：worker 心跳管道的读端返回空字节，是比 `waitpid` 更早、更可靠的死亡信号（`waitpid` 可能因为主循环被占用而延迟）。设计上：**EOF → 立即标记 EXITED 并触发补位**，`waitpid` 只用于回收资源与取退出码。

### 10.5 心跳协议

```
Frame (16 bytes, little-endian):
  u32 seq        # 单调递增，从 0 开始
  u8  state      # 0=BOOTING 1=READY 2=DRAINING 3=DEGRADED
  u8  flags      # bit0=event_loop_lagging bit1=threadpool_saturated bit2=accept_paused
  u16 inflight   # 在途请求数（饱和到 65535）
  u32 loop_lag_ms
  u32 rss_kb     # 可选，0 表示未采集
```

- 发送频率：`heartbeat_interval`（默认 2s），且**仅在 loop 空闲时**通过 `loop.call_later` 调度。
- 写入非阻塞；`EAGAIN` → 丢弃本帧并 `keel_heartbeat_dropped_total += 1`（说明 Master 卡住了，这本身是个强信号）。
- Master 侧 `last_seen` 更新条件：`seq > hb_seq`（防乱序/重放）。序号回退 → 计数 `keel_heartbeat_out_of_order_total`，不更新 `last_seen`。
- **心跳不替代等待确认**：Master 不需要 ack。单向流足够，避免双向死锁。

### 10.6 健康判定与分级处置

```
                     ┌──────────────────────────────────────────┐
                     │ state == BOOTING                         │
                     │   now - spawned_at > boot_timeout        │
                     │   → INTENT: kill(SIGKILL), 重启计数 +1    │
                     └──────────────────────────────────────────┘

                     ┌──────────────────────────────────────────┐
                     │ state == READY                           │
                     │   now - last_seen > heartbeat_timeout    │
                     │   → 先 INTENT: probe (发 SIGUSR1 请求dump)│
                     │     再等 probe_grace (默认 1s)            │
                     │   → 仍无心跳: state=UNRESPONSIVE          │
                     │     INTENT: terminate(SIGTERM)            │
                     └──────────────────────────────────────────┘

                     ┌──────────────────────────────────────────┐
                     │ state == UNRESPONSIVE                    │
                     │   now - unresponsive_since > drain_grace │
                     │   → INTENT: kill(SIGKILL)                │
                     └──────────────────────────────────────────┘
```

**`heartbeat_timeout` 默认值**：`max(3 * heartbeat_interval, 10s)`。  
**为什么不用 gunicorn 的 `timeout`（30s）**：30s 意味着一个卡死的 worker 要背 30 秒的流量。10s + 分级处置能把 MTTR 压到 12s 左右，同时不至于误杀（心跳间隔 2s，容忍 5 次丢失）。

**误杀防护**：连续 3 次心跳丢失才判 UNRESPONSIVE（而不是 1 次）。且若同一时刻 > 50% 的 worker 同时失去心跳，判定为"Master 自身被挂起（如 cgroup CPU throttling）"而不是"worker 集体假死"，此时**只告警不杀**，避免把整个集群清空。这个判断非常关键 —— 容器 CPU quota 打满时会出现所有 worker 心跳同时延迟的假象。

### 10.7 重启策略与熔断

```
backoff(n) = min(base * 2**(n-1), cap) * (0.5 + random())
base = 0.5s, cap = 30s, jitter ∈ [0.5, 1.5]
```

| 场景                                      | 是否重启  | 退避               | 备注                                                          |
| --------------------------------------- | ----- | ---------------- | ----------------------------------------------------------- |
| worker 被 OOM killer 杀（SIGKILL, exit -9） | 是     | 是                | 记录 `worker_oom_killed_total`（读 cgroup memory.events 佐证）     |
| worker 正常退出（exit 0，如 max_requests 到期）   | 是     | 否（立即）            | 属于计划内回收                                                     |
| worker exit 6（drain 超时自杀）               | 是     | 是                | 说明应用有卡死请求，需告警                                               |
| worker exit 7（max_requests）             | 是     | 否                |                                                             |
| worker exit 3/4（boot/app load 失败）       | **否** | —                | Master 直接 `exit 3/4`，避免无限重启刷日志                              |
| 1 分钟内重启 > 5 次（flapping）                 | 是，但降级 | 是，且 `cap` 提到 60s | 打 `keel_worker_flapping` 告警                                 |
| 全部 worker 都在 flapping                   | **否** | —                | Master `exit 1`，交给 systemd/K8s 的重启策略处理（避免 supervisor 层无限循环） |

**熔断的意义**：如果代码有 import 期错误，每 0.5s 重启一次 worker 会瞬间刷满日志和 CPU。检测到 `boot_error` 立即整体退出，是唯一正确的反应。

### 10.8 孤儿防护

```
Linux:   prctl(PR_SET_PDEATHSIG, SIGTERM)  ── fork 后立刻设置
         紧接着检查 os.getppid() != expected_master_pid → 立即 exit
macOS:   kqueue EVFILT_PROC / NOTE_EXIT 监听父 pid（在 worker 的 loop 里注册）
通用:    每次心跳前检查 getppid()，连续 2 次异常 → exit(1)
Windows: Job Object（JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE），Master 创建 job 并 AssignProcessToJobObject
```

**三层防护的理由**：`PR_SET_PDEATHSIG` 只覆盖"父进程死亡"，不覆盖"父进程被 SIGSTOP"；`getppid` 轮询覆盖容器内 PID namespace 的边界情况；kqueue 覆盖 macOS 无 prctl 的场景。

---

## 11. 配置系统与热重载（核心）

### 11.1 配置来源与优先级

```
默认值 < 配置文件 < 环境变量(KEEL_*) < 命令行参数
```

- 配置文件支持 TOML（默认，标准库 `tomllib` 只读）与 YAML（可选依赖）。
- **不用 Python 配置文件**（gunicorn 的做法）：Python 配置文件无法安全地"校验后再应用"，且 reload 时 exec 任意代码风险高。
- 环境变量映射规则：`KEEL_WORKERS=4` → `workers`；嵌套用双下划线 `KEEL_METRICS__ENABLED=false`。

### 11.2 不可变快照

```python
@dataclass(frozen=True, slots=True)
class ConfigSnapshot:
    version: int
    digest: str                  # 内容哈希，用于判断"真的变了"
    workers: int
    ...
```

- Master 持有 `self._config`（当前生效）与 `self._pending`（正在应用）。
- **worker 不读配置文件**。它只从控制管道接收 `config_update` 消息（序列化后的差异或全量快照）。
- 每次 reload 生成新 `version`，日志与指标都带上版本号，便于确认"新配置是否真的生效"。

### 11.3 变更分级（这是热重载的核心设计）

| 类别        | 含义                      | 应用方式                             | 示例                                                                                                                      |
| --------- | ----------------------- | -------------------------------- | ----------------------------------------------------------------------------------------------------------------------- |
| **HOT-M** | Master 本地参数             | 直接替换快照字段                         | `heartbeat_timeout`、`backlog`（仅新连接）、`pidfile` 路径、`max_restarts`                                                         |
| **HOT-W** | 需广播给 worker，worker 原地生效 | 发 `config_update`，worker 更新运行时参数 | `log_level`、`access_log`、`keepalive_timeout`、`request_timeout`、`max_requests`、`metrics.*`、`error_pages`、`proxy_headers` |
| **ROLL**  | 需重建 worker 内部结构         | 滚动替换 worker                      | `threads`、`interface`、`app` 模块、`loop=uvloop`、`parser=h11`、`tls.*`（证书可 HOT-W，但协议栈参数需重建）                                  |
| **IMMUT** | 无法在不重启 Master 的情况下改变    | 拒绝 + 告警（或 `auto_restart`）        | `bind`、`uds`、`fd`、`workers` 的**策略**（注意：数量是 HOT-M，策略不是）、`preload`、`root_path`（会影响已建 scope）                               |

> `workers` 单独说明：数量变化属于 **HOT-M**（滚动增删），但 `worker_class`/`interface` 属于 ROLL。

### 11.4 reload 流程（原子性与回滚）

```
SIGHUP / 文件变更（防抖后）
  │
  ▼
[1] load() → 新 ConfigSnapshot(v=n+1)
      语法错误/校验失败 → 记 config_reload_failed_total{reason="parse"}，保留 v=n，结束
  │
  ▼
[2] diff(v=n, v=n+1) → ChangeSet{hot_m, hot_w, roll, immut}
  │
  ├─ immut 非空 且 mode=strict（默认）
  │     → 记 failed{reason="immutable_changed"}，打印哪几项变了，结束（服务不受影响）
  │
  ├─ immut 非空 且 mode=restart
  │     → 走 exec 自重启（保留 listen fd，USR2 路径），结束
  │
  ▼
[3] 预检（Preflight）
      - ROLL 类变更：在 fork 出的"试探 worker"里 import 新 app / 建新线程池，
        成功报告 READY_PROBE 后立即退出；失败 → 回滚，不发生产流量
      - 预检超时（boot_timeout）→ 回滚
  │
  ▼
[4] 应用 HOT-M：替换 self._config（Master 内部，瞬时）
  │
  ▼
[5] 广播 HOT-W：向所有 worker 发 config_update{version, patch}
      等待 ack（超时 2s）；超时的 worker 标 DEGRADED（不影响流量，但计入指标）
  │
  ▼
[6] 执行 ROLL：滚动替换（算法见 §11.6）
      任一环节失败 → 中止 → 已替换的保留（它们跑的是新配置），未替换的继续跑旧配置
                    → 记 failed{reason="roll_abort"}，但**不整体回滚**（回滚会更糟）
  │
  ▼
[7] 提交：self._config = v=n+1，写 "configuration reloaded (v=n+1)" 日志
```

**为什么 [6] 失败不整体回滚**：已经用新配置起来的 worker 是健康的，把它们再杀掉换回旧配置，会造成二次容量损失。正确做法是"停在半新半旧"，告警，让人介入。文档必须写清这个取舍。

**为什么需要"试探 worker"**：这是本项目相对 gunicorn/uvicorn 的一个改进。传统做法是直接替换，如果新代码 import 就报错，会进入 flapping。预检把这个失败提前到"还没影响任何流量"的阶段。

### 11.5 文件监听

| 平台      | 机制                      | 实现                                                        |                                                                     |
| ------- | ----------------------- | --------------------------------------------------------- | ------------------------------------------------------------------- |
| Linux   | inotify                 | `ctypes` 调 \`inotify_init1(IN_NONBLOCK                    | IN_CLOEXEC)`+`inotify_add_watch\`，fd 注册到 Master 的 selector。**不用线程** |
| macOS   | kqueue                  | `select.kqueue()` + `EVFILT_VNODE`，同样注册到 selector         |                                                                     |
| Windows | `ReadDirectoryChangesW` | 需线程 → **违规**（Master 不能有线程）。降级为：轮询 mtime（仅开发模式），生产模式禁用文件监听 |                                                                     |
| 兜底      | 轮询                      | `stat()` 每 2s，仅当上述都不可用时启用                                 |                                                                     |

**监听范围**：配置文件本身 + `reload_dirs`（默认 `["."]`）+ `reload_includes`/`reload_excludes` 正则。

**过滤规则（必须）**：

- 忽略 `__pycache__`、`*.pyc`、`*.swp`、`*~`、`.git/`、`.venv/`、`node_modules/`
- 忽略目录事件，只处理 `IN_CLOSE_WRITE` / `IN_MOVED_TO`（编辑器常写临时文件再 rename）
- 同一路径 300ms 内的多次事件合并（防抖），用 Master 的定时器实现，不用 `sleep`

**reload 风暴抑制**：如果 10s 内触发 > 3 次 reload，进入"冷却"状态 30s，并记 `reload_throttled_total`。这在 `git checkout` 切换分支时会真实发生。


### 11.6 滚动替换算法（Rolling Replace）

目标：在把 worker 从旧配置换成新配置的过程中，**健康副本数不低于 `min_healthy`**，且总量不超过 `target + surge`。

```
输入：target(新 worker 数), surge = max(1, ceil(target * 0.25)), min_healthy
状态：旧 worker 集合 O（READY），新 worker 集合 N（READY 或 BOOTING）

loop:
    # 阶段 A：先扩容，直到有足够的新副本
    while len(N_ready) < min(target, min_healthy) and len(N) < target + surge:
        spawn_new()                       # 带新的 ConfigSnapshot version
        wait_ready(timeout=boot_timeout)  # 任一新 worker 失败 → abort

    # 阶段 B：淘汰旧 worker（最老的优先）
    while O 非空:
        if len(N_ready) + len(O_ready) - 1 < min_healthy:
            spawn_new(); continue         # 容量不够，先补
        victim = oldest(O)
        send_drain(victim)                # 优雅：不再接新连接，等在途完成
        wait_exit(victim, timeout=graceful_timeout)

    # 阶段 C：对齐数量
    while len(N_ready) > target:
        send_drain(newest(N_ready))       # 缩容杀最新的（它最少处理过请求）
```

**并发度**：阶段 B 同时最多有 `max(1, target // 4)` 个 worker 处于 DRAINING。太激进会导致瞬时容量不足，太保守会让 reload 拖到几分钟。

**`min_healthy` 默认值**：`max(1, target // 2)`。单 worker 场景下 `min_healthy = 1`，但 `surge = 1` 让替换仍然是先起新 worker 再淘汰旧的，因此**实测单 worker 的 reload 也是无损的**（`workers=1`、改 `threads`，3 线程持续压测 2995 个请求 0 失败，旧 worker 在新 worker READY 之后才收到 DRAIN）。真正的约束是"新 worker 必须能启动"——启动失败时没有第二份代码在跑，中止后仍由旧 worker 继续服务。

**可观测**：`keel_config_reload_duration_seconds{phase}`、`keel_config_version`（gauge）、`keel_workers_replaced_total`。

### 11.7 与 `USR2`（二进制热升级）的关系
`SIGUSR2` 走的是完全不同的路径：**exec 自身**，用环境变量把 listen fd 传下去。

```
旧 Master:
  1. pidfile 改名为 <pidfile>.oldbin
  2. fork + execvpe(sys.executable, argv, env={KEEL_FD: "3,4", KEEL_MASTER_PID: old_pid})
  3. 新 Master 启动，接管 fd，spawn 自己的 worker
  4. 旧 Master 收到新 Master 的 READY 通知（通过一个临时 UDS 或信号 SIGWINCH）
  5. 旧 Master 优雅退出其 worker，但**保留自身**（便于回滚）
  6. 人工确认后 kill -QUIT 旧 Master；或 kill -HUP 旧 Master 回滚
```

这是唯一能升级"解释器版本/依赖版本"的方式，v1 必须实现（运维强需求），但可以放到 M5。

---

## 12. 生命周期与优雅退出（核心）

### 12.1 全局状态机（Master）

```
        ┌──────────┐   boot ok    ┌──────────┐   SIGTERM     ┌──────────┐
        │ BOOTING  │ ───────────► │ RUNNING  │ ────────────► │ DRAINING │
        └────┬─────┘              └────┬─────┘               └────┬─────┘
             │ boot fail               │ USR2                     │ 全部 worker 退出
             ▼                         ▼                          ▼
        ┌──────────┐              ┌──────────┐               ┌──────────┐
        │  FAILED  │              │ REEXECING│               │ STOPPING │
        │ exit 3/4 │              └──────────┘               └────┬─────┘
        └──────────┘                                              ▼
                                                             ┌──────────┐
                                                             │  EXITED  │
                                                             └──────────┘
```

### 11.8 M4 实现修订（含一个只有压测才能发现的丢请求 bug）

| 设计 | 实现 | 原因 |
|---|---|---|
| Linux `inotify` / macOS `kqueue` 注册进 Master selector | 统一 **mtime 轮询**（默认 1s），`reload_dirs` 默认为空 | Master 不能有线程，而 inotify 要写三份平台代码。轮询的成本是每秒 N 次 `stat`，且只在显式开启目录监听（开发模式）时才有意义。`ConfigWatcher` 接口不变，inotify 是后续替换实现 |
| 独立的"预检 worker"（READY_PROBE 后退出） | 不设独立阶段：滚动替换**先扩容**，第一个新 worker 起不来就直接中止，此时旧 worker 全在跑 | 扩容阶段本身就是预检，而且真正满足"失败不触及流量"。独立预检 worker 还要额外回答"它自己会不会接流量"，复杂度换不来收益 |
| `reload_mode=restart` 走 exec 自重启 | 只实现 `strict`；`restart` 记一条警告后按 strict 处理 | §11.7 的 exec 路径要传 listen fd、做 pidfile `.oldbin` 交接、新 Master READY 通知，是独立一块。半实现的 exec 比不做更危险 |
| 用阻塞的 `wait_ready` / `wait_exit` 实现滚动 | 改成 tick 驱动的 `Rollout.step()`，每 tick 最多一个决策 | Master 阻塞等待会积压心跳，健康 worker 被判 unresponsive——正是 §10.2 要避免的事 |
| 无 | 新增 `drain_idle_grace`（默认 250ms） | 见下 |

**那个丢请求的 bug**：滚动替换第一次在有损检测下跑就暴露了——每个被 drain 的 worker 稳定丢 1 个请求，客户端看到 `ECONNRESET`。两层原因：

1. 接受线程（Windows，见 §16.1）在收到停止标志时，把手上**刚 accept 到、请求还在路上**的连接直接 `close()`；
2. 已交给 loop 的连接要经过 `connect_accepted_socket()` 才进入 `_connections`，而 `Server.shutdown()` 只等 `_connections` 为空，检查完之后才被 adopt 的连接会随 `os._exit` 一起消失。

修法三件套：接受线程无论如何都把手上的连接交给 loop（停止期间交过去会被标记为 drain，服务完这一个请求再关）；`shutdown()` 的 drain 循环同时等 `_connections` **和**在途的 adopt 任务；连续 50ms 没有新连接才认为排空完成。

这条 bug 在"改配置、去请求一次、看起来正常"的验证里完全不可见——它需要**持续压测 + 断言零失败**。这也是 M4 唯一一处改变 M1 关停语义的地方（关停多花 50ms，换来不丢请求）。

**第二个 bug：`CONFIG_ACK` 污染了"新旧"判定。** 滚动替换靠 `WorkerHandle.config_version`（spawn 时写入）区分新旧 worker，而 HOT-W 的 ACK 处理最初也写这个字段——于是"同时改 `log_level` 和 `workers`"时，两个旧 worker 回执后立刻被当成新 worker，rollout 判定"没有旧 worker 需要替换"直接完成：日志说 reloaded、版本号前进、但 `keel_workers_replaced_total` 是 0，旧代码一直在跑。修法是把两个语义拆成两个字段：`config_version`（启动时用哪份配置，rollout 只读）与 `acked_version`（原地应用到的版本，仅作观测）。这条只有把"替换了几个 worker"当成断言（而不是看日志）才会暴露。



| 信号         | Master 行为                   | 退出码     | 用途                       |
| ---------- | --------------------------- | ------- | ------------------------ |
| `SIGTERM`  | 优雅：drain → 等 → 强杀           | 0       | 标准停机（systemd/docker/K8s） |
| `SIGINT`   | 同 TERM，但第二次 INT 立即强杀        | 0 / 130 | 前台 Ctrl-C                |
| `SIGQUIT`  | 快速：立即 SIGTERM 所有 worker，不等待 | 0       | 紧急停止                     |
| `SIGHUP`   | 配置重载（§11）                   | —       |                          |
| `SIGUSR1`  | 重开日志文件（logrotate）           | —       |                          |
| `SIGUSR2`  | 二进制热升级                      | —       |                          |
| `SIGTTIN`  | worker +1                   | —       |                          |
| `SIGTTOU`  | worker -1                   | —       |                          |
| `SIGWINCH` | 优雅重启所有 worker（不重读配置）        | —       |                          |

### 12.3 优雅退出时间预算

这是最容易被做错的地方。核心原则：**worker 的内部截止时间必须严格早于 Master 的外部强杀时间**，否则 worker 永远没机会写"我为什么没退干净"的日志。

```
t=0                t=0.85T            t=T                t=T+2s
 │                    │                │                   │
 ▼                    ▼                ▼                   ▼
[停止 accept]  [排空在途]  [lifespan.shutdown]  [Master: SIGKILL]
 │                    │                │
 │◄── T = graceful_timeout (默认 30s) ──►│
 │                                     │
 worker 内部:                            │
   phase1 (0 ~ 0.6T): 等待在途请求自然完成
   phase2 (0.6T ~ 0.85T): 对未完成请求发 cancel()，等 CancelledError 传播
   phase3 (0.85T ~ 0.95T): lifespan.shutdown（独立 5s 预算）
   phase4 (> 0.95T): 强制 os._exit(6)，Master 记 worker_forced_exit_total
```

具体步骤（worker 侧，由控制管道消息 `drain` 或 `SIGTERM` 触发）：

```
1. state = DRAINING；停止 accept
     - shared 模式：listener.close()（关闭自己的 fd 副本，不影响其他 worker）
     - reuseport 模式：listener.close()（从内核 reuseport 组移除，新连接不再路由过来）
2. 标记所有空闲 keep-alive 连接为 "close after current response"
     实现：设置 conn.close_after_response = True；空闲中的连接直接 close
3. 对新响应注入 "Connection: close"（HTTP/1.1）
     HTTP/2 场景：发送 GOAWAY(last_stream_id=已处理的最大 stream)，新 stream 拒绝
4. 等待 inflight == 0，轮询间隔 50ms，直到 phase1 截止
5. 对剩余 task 逐个 cancel()，等 gather(return_exceptions=True)，直到 phase2 截止
6. 若配置了 lifespan：await lifespan.shutdown()（独立超时 lifespan_timeout=5s）
7. 关闭线程池：executor.shutdown(wait=False, cancel_futures=True)
8. flush 访问日志、把最终指标快照推给 Master（best-effort，带 200ms 超时）
9. flush 日志 → os._exit(0)
```

**为什么 [8] 要"推最终快照"**：worker 退出前的最后一批计数（尤其是"被强制关闭的连接数"）如果不推，Master 只能靠退役累加拿到"最后一次成功抓取"的值，会丢失尾部数据。这个 delta 推送是精确统计的关键。

**`os._exit()` 而不是 `sys.exit()`**：`sys.exit()` 会触发 `atexit` 与解释器清理，可能因为有非 daemon 线程而挂住。worker 的所有清理已在 1–8 步显式完成，最后必须硬退。

### 12.4 Master 侧的关闭流程

```
1. state = DRAINING；/readyz 立即返回 503（K8s 会先把 Pod 从 Service 摘除）
2. 关闭 InternalEP 的 /metrics? 不 —— 保持可抓取直到最后，便于观察关闭过程
3. 向所有 worker 发控制消息 drain（不是信号，信号留给强制阶段）
4. 等所有 worker 退出，最长 graceful_timeout
5. 对仍未退出的 worker：SIGTERM，再等 2s
6. 仍未退出：SIGKILL
7. 回收所有子进程（waitpid 直到 ECHILD）
8. 关闭 listener（UDS 则 unlink 路径文件）
9. 删除 pidfile（仅当 pidfile 里的 pid == 自己）
10. flush 日志 → exit 0
```

### 12.5 与 K8s 的配合（必须写进文档，否则用户一定踩坑）

| K8s 参数                          | 建议值                                    | 原因                                           |
| ------------------------------- | -------------------------------------- | -------------------------------------------- |
| `terminationGracePeriodSeconds` | `graceful_timeout + 10`                | 留出 preStop 与进程实际退出的余量                        |
| `preStop` hook                  | `sleep 5` 或 `curl /readyz` 轮询失败后 sleep | 让 Endpoint 摘除先于 SIGTERM 生效（kube-proxy 有传播延迟） |
| `readinessProbe`                | `GET /readyz`，`periodSeconds: 5`       | drain 时立即 503，加速摘除                           |
| `livenessProbe`                 | `GET /healthz`，`failureThreshold: 3`   | 不能用 `/readyz`，否则 reload 期间会被重启               |

**顺序陷阱**：K8s 在发 SIGTERM 的同时开始摘除 Endpoint，两者是并行的。如果进程收到 SIGTERM 立刻停止 accept，而 iptables 规则还没更新，会有几百毫秒的新连接打到已停止 accept 的 socket 上 → 连接被拒。所以 `preStop: sleep 5` 是必要的，不是"保险起见"。

---

## 13. 并发控制与背压（端到端）

### 13.1 三层限流

| 层        | 参数                          | 超限行为                                         | 目的      |
| -------- | --------------------------- | -------------------------------------------- | ------- |
| 连接       | `max_connections`（每 worker） | accept 后立即返回 503 + `Retry-After: 1`，然后 close | 防 fd 耗尽 |
| 请求       | `max_inflight`（每 worker）    | 503                                          | 防内存耗尽   |
| WSGI 线程池 | `threads + queue_limit`     | 503（不排队）                                     | 防延迟雪崩   |

**为什么连接层是"接受再拒绝"而不是"停止 accept"**：停止 accept 会让连接堆在内核 backlog 里，客户端看到的是超时（30s+），而且无法观测。接受后立即 503，客户端 1ms 内就知道要重试，且服务器能计数。代价是多消耗一次 accept + 一次 write。

**例外**：当 `EMFILE`（fd 耗尽）时，**必须**停止 accept 并进入退避（否则 accept 会疯狂失败刷日志）。实现：`listener.pause()`，同时保留一个"应急 fd"（启动时打开 `/dev/null` 占位），关闭它腾出一个 fd 来 accept 并立即 close 掉新连接，避免 backlog 里堆积。这是 nginx 的经典技巧。

### 13.2 写侧背压

```
transport.write(data)
if transport.get_write_buffer_size() > high_watermark:
    await transport.drain()      # asyncio 原生背压
```

`high_watermark` 默认 64KB。**必须**在每次大 chunk 写入后 `drain()`，否则慢客户端会让 worker 内存暴涨。指标：`keel_connection_write_buffer_bytes`（直方图）。

### 13.3 读侧背压

- ASGI：`body_queue` 有界 → 满了 `transport.pause_reading()`。
- WSGI：`wsgi.input` 的队列有界 → 满了同样 `pause_reading()`。
- **统一抽象**：`FlowControlledReader`，`pause()/resume()` 幂等，内部维护引用计数（多个消费者可能同时要求暂停）。

### 13.4 慢客户端防护（Slowloris）

| 攻击              | 防护                                                                       |
| --------------- | ------------------------------------------------------------------------ |
| 只发 header 不发完   | `header_timeout`（5s）+ 最小读取速率检查（`min_read_rate`，默认 100B/s，连续 3 个窗口不达标则断开） |
| 只发 body 不发完     | `body_timeout`（30s，独立于 `request_timeout`）                                |
| 只读不写（慢接收）       | 写缓冲水位 + `send_timeout`（30s 无进展则 abort）                                   |
| 大量空闲 keep-alive | `max_keepalive_connections` + `idle_timeout`（5s）+ LRU 淘汰                 |

---

## 14. 可观测性架构（核心差异化）

### 14.1 四层指标体系

```
L1 连接层（协议栈内部）
   accept_total, connection_active, connection_duration_seconds,
   keepalive_reuse_total, client_disconnect_total, write_buffer_bytes

L2 请求层（分发器）
   requests_total{method,route,status}, request_duration_seconds{method,route},
   request_body_bytes, response_body_bytes, inflight_requests,
   queue_wait_seconds（线程池排队时间）

L3 应用层（适配器）
   app_errors_total{kind}, app_cancelled_ignored_total, lifespan_state,
   wsgi_threads_active, wsgi_threads_abandoned, wsgi_pool_saturated_total

L4 进程/运行时层（worker 自监控）
   worker_up, worker_restarts_total, worker_generation,
   event_loop_lag_seconds, gc_collections_total, gc_pause_seconds,
   rss_bytes, cpu_seconds, open_fds, uptime_seconds,
   heartbeat_dropped_total, master_tick_overrun_seconds
```

**L2 的 `route` 标签是唯一的高基数风险点**，必须做归一化（§14.5）。

### 14.2 指标类型与存储结构

```python
class Counter:
    # 分片（striped）设计：按线程 id 取模落到 N 个 int64 槽
    # 读写都无锁；读取时求和
    _stripes: list[int]        # 长度 = 8（固定）

class Histogram:
    # 固定桶（默认 14 个指数桶：0.5ms ~ 30s）+ count + sum
    # 同样分片；每片独立桶数组 → 无锁
    _stripes: list[list[int]]

class Gauge:
    # 双缓冲：写侧累加增量，读侧原子交换为 0
    # 避免"读的时候正好被改"导致的抖动
```

**为什么用分片而不是锁**：WSGI 线程池有 8+ 线程同时 `counter.add()`，`threading.Lock` 会在 GIL 之上再叠加竞争。分片让每个线程写自己的槽，Python 的 `list[i] += 1` 在 GIL 保护下本身是原子的（对 int 而言），所以**完全无锁**。

**为什么 Histogram 用固定桶而不是 t-digest/DD-sketch**：多进程合并要求可结合性（associativity），固定桶天然可加，且导出为 Prometheus 时零转换。分位数由 Prometheus 服务端算（`histogram_quantile`），不在服务器内算 —— 这是正确的分工。


### 14.3 多进程聚合（本项目最关键的设计之一）

```
                 ┌──────────────── Master ────────────────┐
                 │  MetricHub                             │
   worker0 ──hb/c─►  ┌──────────────┐                     │
   worker1 ──────►   │ live_shards  │  wid → Snapshot     │
   worker2 ──────►   │ retired      │  (wid,gen) → totals │
                     └──────┬───────┘                     │
                            │ merge()                     │
                            ▼                             │
                     /metrics (Prometheus 文本)            │
                 └────────────────────────────────────────┘
```

**抓取流程（拉模式，异步聚合）**：

```
GET /metrics 到达 Master 的 InternalEP
  │
  ├─ 1. 生成 collect_id，向所有 worker 的控制管道写 {type:"collect", id, deadline}
  │       （单帧 ≤ 64 字节，非阻塞写；管道满则跳过该 worker，标记 stale）
  │
  ├─ 2. InternalEP 不阻塞主循环：把该 HTTP 请求挂起（状态 PENDING_COLLECT）
  │       主循环继续 tick，每轮检查收集进度
  │
  ├─ 3. worker 在 loop 里收到 collect → 序列化自己的 registry 快照
  │       （只发"绝对值和直方图桶"，不发 label 描述 —— label schema 在注册时已同步过）
  │       分帧发送（每帧 ≤ 32KB），最后一帧带 fin 标志
  │
  ├─ 4. 全部到齐 或 deadline(500ms) 到期 → merge
  │
  └─ 5. 渲染 Prometheus 文本 → 写回 → 关闭连接
```

**降级**：若某 worker 超时，用它**上一次**的快照，并输出：

- `keel_metrics_snapshot_age_seconds{worker="3"} 2.4`
- `keel_metrics_partial 1`  
  这样告警规则可以据此判断"指标是否可信"，而不是拿到一个静默偏小的值。

**为什么是"拉"而不是"worker 主动推"**：主动推会在 worker 数量 × 指标数量上产生持续的管道流量与 CPU 开销；拉模式只在被抓取时才有成本，且天然与 Prometheus 的 scrape 模型对齐。代价是抓取时有 500ms 的聚合延迟，可接受。

### 14.4 Counter 的单调性（多进程最难的坑）

问题：worker #3 重启后，新进程的 `requests_total` 从 0 开始。如果简单相加，Prometheus 会看到计数器下降，`rate()` 出现负值/尖峰。

解决：**退役累加（retired accumulation）**。

```python
# Master 侧
retired: dict[frozenset_labels, float] = {}     # 已退出 worker 的最终绝对值之和
live: dict[wid, Snapshot] = {}

def export_counter(name, labels):
    return retired.get((name, labels), 0.0) + sum(
        s.counters.get((name, labels), 0.0) for s in live.values()
    )
```

- worker 正常退出 → Master 在收到"最终快照"后，把该 worker 的所有 counter 绝对值并入 `retired`。
- worker 异常退出（SIGKILL，无最终快照）→ 用**最后一次成功抓取的快照**并入 `retired`（损失最后一个抓取周期内的增量，可接受，且有 `keel_metrics_lost_estimate` 提示）。
- `wid` 永不复用（§10.1），所以 `retired` 的键不会冲突。
- **`retired` 会无限增长**吗？键是 `(metric_name, label_tuple)`，与 worker 数量无关，只与基数有关，所以有界。

**Gauge 不做退役累加**：`inflight_requests` 应反映"当前活着的 worker 的总和"，死 worker 的残值必须丢弃。

**Histogram 同理**：退役时把桶数组逐桶相加，`sum` 相加，`count` 相加。

### 14.5 基数控制（生产环境的生死线）

三层防护：

1. **路由模板化**：优先用应用提供的模板（ASGI `scope["route"].path`，Starlette/FastAPI 会填），其次用配置的正则规则，最后回退到 `__unmatched__`。
   ```toml
   [[metrics.route_rules]]
   pattern = "^/api/users/\\d+$"
   template = "/api/users/{id}"
   ```
2. **label 白名单**：只允许 `method/route/status/worker/app` 等固定集合，应用自定义 label 必须显式注册。
3. **基数预算**：每个 metric family 的 series 上限（默认 2000）。超限时新 series 落到 `__other__`，并记 `keel_metrics_cardinality_overflow_total{metric}`。

**`status` 标签的陷阱**：不要用原始状态码（`200/201/204/...` 已经 60+ 个），用 `2xx/3xx/4xx/5xx` 聚合版本，另配一个精确的直方图或日志。默认 `status_class`。

### 14.6 内部端点

| 路径              | 端口                                    | 内容                                                                    |
| --------------- | ------------------------------------- | --------------------------------------------------------------------- |
| `/metrics`      | `metrics_bind`（默认 `127.0.0.1:9100`）   | Prometheus 文本格式（`text/plain; version=0.0.4`），支持 `?format=openmetrics` |
| `/healthz`      | 同上                                    | 进程活着即 200，`{"status":"ok","uptime":123}`                              |
| `/readyz`       | 同上                                    | 全部 worker READY 才 200，否则 503 + 明细                                     |
| `/debug/state`  | 同上（默认关闭，需 `--enable-debug-endpoints`） | JSON dump：worker 表、配置版本、连接数、队列深度                                      |
| `/debug/config` | 同上（默认关闭）                              | 当前生效配置（脱敏后）                                                           |

**为什么默认独立端口**：业务端口通常暴露给公网/Ingress，`/metrics` 会泄露内部拓扑（worker 数、路由列表）。独立端口默认只绑 `127.0.0.1`，由 Prometheus 直接抓或 sidecar 转发。

**InternalEP 的实现约束**：Master 单线程，不能用 asyncio。实现一个**极简 HTTP/1.1 响应器**：只支持 `GET`、不支持 keep-alive、最多同时 8 个连接、每个连接 2s 超时。状态机只有 4 个状态（READ_REQUEST → WAIT_COLLECT → WRITE → CLOSE）。这是 Master 里唯一"像服务器"的部分，必须限制在 300 行以内。

### 14.7 日志

**结构化 JSON（默认）**：

```json
{"ts":"2026-12-03T21:30:00.123Z","level":"info","logger":"keel.access",
 "request_id":"01HQ...","trace_id":"4bf92f...","method":"GET","path":"/api/users/42",
 "route":"/api/users/{id}","status":200,"dur_ms":12.4,"bytes":842,
 "client":"1.2.3.4","worker":3,"app":"api","proto":"HTTP/1.1"}
```

- **访问日志异步化**：worker 内 `collections.deque(maxlen=10000)` + 专用 flusher 线程，每 100ms 或满 1000 条批量写。队列满时**丢弃并计数**（`keel_access_log_dropped_total`），绝不阻塞请求。
- **落点**：默认 stderr；`access_log_file` 可指向文件。文件以 `O_APPEND` 打开、每批次一次 `write`（POSIX 原子追加），并每 0.5s `stat` 比对 inode 以跟随外部轮转；`access_log_max_bytes` 支持进程内按大小轮转（`<file>.lock` 保证同一时刻一个 worker 在轮转）。`SIGUSR1` = 立即重开（logrotate 的 postrotate 钩子），master 转发 `REOPEN_LOG`。写失败只计数并尝试重开，不影响请求路径。
- **采样**：`access_log_sample_rate`（默认 1.0），只对 2xx 采样，4xx/5xx 始终记录。
- `request_id`：若请求带 `X-Request-ID` 则沿用（需配置 `trust_request_id`），否则生成 ULID。
- **脱敏**：`Authorization`/`Cookie`/`X-Api-Key` 默认打码。

### 14.8 追踪

- 从 `traceparent`（W3C）提取上下文，无则生成新的 trace_id（采样决策：`parentbased_traceidratio`）。
- 服务器侧生成一个 `SERVER` span，属性：`http.method/url/status_code/route/user_agent/client.address`。
- **如何传给应用**：ASGI 没有标准字段，本项目把上下文注入 `scope["state"]["trace_context"]`（非标准但安全，不会污染 `scope` 顶层），同时提供 `keel.instrumentation.current_span()` 供中间件使用。
- 导出：OTLP/HTTP（batch，1s 或 512 span 触发），失败时丢入有界缓冲，满了丢弃并计数。

### 14.9 M3 实现修订

实现与设计不同的五处，其中前两处是刻意简化，后三处是被实测逼出来的：

| 设计                                           | 实现                                      | 原因                                                                                       |
| -------------------------------------------- | --------------------------------------- | ---------------------------------------------------------------------------------------- |
| collect 后 worker 分帧（每帧 ≤32KB + fin 标志）流式回传快照 | 单帧 JSON，超过 48KB 时**整族丢弃**并置 `truncated` | 分帧需要把 JSON 编码器改成流式，而 registry 已有基数预算；真正会超限的部署本身就该被预算治理。丢族比丢随机字节更可解释，且 master 侧能报 partial |
| `/metrics` 期间挂起请求，等所有 worker 或 500ms         | 同样挂起，但**只有连接被挂起**，tick 不等待              | 这是设计原本的意思；实现上把等待放在端点状态机里（`_WAIT`），`tick()` 每轮检查一次，master 的一致性巴士不参与                       |
| 基数预算在"新 series 写入时"折叠                        | 一致；`__other__` 占用预算之外的**一个额外** series   | 硬上限会让 limit=1 的族寸草不生；预算指"独立 label 组合数"，溢出桶另算，文档与测试都按这个语义写                                |
| 访问日志对 `Authorization`/`Cookie` 脱敏            | **不记录任何请求头**                            | 不存在的字段不会泄漏。脱敏是"记得脱敏"的承诺，白名单字段是结构性保证                                                      |
| 访问日志的 path 含 query                           | 只记录 path                                | query 里普遍有 token（`?access_token=`），而 access log 会被转发到第三方日志系统                             |

**追踪（§14.8）不在 M3 范围内**：它需要 OTLP 导出、采样决策和 ASGI 侧的 span 生命周期，是独立的一块。M3 只保证"指标与日志能对上"：访问日志带 `request_id`，同样的 id 可以由 `X-Request-ID` 传入。

**master 侧的时钟**：M3 用 `time.monotonic()` 算快照年龄（`keel_metrics_snapshot_age_seconds`），访问日志用 `time.time()` 打墙钟。两者不能混用——前者要抗时钟跳变，后者要能被人类和日志系统排序。

---

## 15. 安全设计

| 面              | 措施                                                                       |
| -------------- | ------------------------------------------------------------------------ |
| 请求走私           | 严格 RFC 7230 §3.3.3；CL+TE 共存即 400                                         |
| 响应拆分           | header 值禁止 CR/LF；状态码白名单；header 名 token 校验                                |
| 缓冲放大           | header/body/URI 三重硬上限，且**在解析过程中**检查（不是解析完）                               |
| 目录穿越           | 本服务器不服务静态文件，天然免疫                                                         |
| TLS            | 最低 TLS 1.2；禁用压缩（CRIME）；ALPN 仅 h2/http1.1；证书热加载（HOT-W）；支持 SNI 多证书         |
| 代理头伪造          | `proxy_headers` 默认关闭；开启时必须配置 `trusted_proxies` CIDR，否则忽略 `X-Forwarded-*` |
| PROXY protocol | 显式开启（`proxy_protocol = true`），v1/v2 均支持；解析失败即断开                          |
| 权限             | 支持 `user`/`group`（bind 后 setuid/setgid）、`umask`；UDS 权限位                  |
| fd 继承          | 白名单关闭；`O_CLOEXEC` 全量设置                                                   |
| DoS            | 见 §13.4；另加"每 IP 并发连接上限"（可选，默认关闭，避免误伤 NAT）                                |
| 依赖             | 零强制依赖；可选依赖用 `extras` 隔离；`pip-audit` 进 CI                                 |

---

## 16. 跨平台策略

| 平台       | 进程创建                         | 监听 socket 共享                                   | 文件监听         | 孤儿防护               |
| -------- | ---------------------------- | ---------------------------------------------- | ------------ | ------------------ |
| Linux    | `os.fork()`                  | 继承 fd / SO_REUSEPORT                           | inotify      | `PR_SET_PDEATHSIG` |
| macOS    | `os.fork()`（Master 无锁无线程，安全） | 继承 fd / SO_REUSEPORT                           | kqueue       | `EVFILT_PROC`      |
| Windows  | `subprocess` + `spawn`       | `socket.share()` 复制句柄，子进程 `socket.fromshare()` | 轮询（dev only） | Job Object         |
| 其他 POSIX | fork                         | 继承 fd                                          | 轮询           | `getppid` 轮询       |

**Windows 的特殊处理**：

- 无 `fork` → 启动开销大（重新 import），因此 CLI 默认只起 1 个 worker；但**仍然经过 master**（进程数 2），以便保留信号处理、配置监听与崩溃替换。不想要 master 时用 `--single-process`。
- 无 `SIGTERM` → 用 `CTRL_BREAK_EVENT` + 一个"控制管道发 drain 消息"的双保险。
- 无 `SO_REUSEPORT` → 只能 shared 模式。
- `os.kill(pid, 0)` 在 Windows 上语义不同，进程存活检测改用 `OpenProcess` + `GetExitCodeProcess`。

**代码组织**：所有平台差异收敛在 `keel/_platform/` 下的 4 个模块（`linux.py`/`darwin.py`/`windows.py`/`posix.py`），上层通过 `PlatformOps` 接口调用，**不允许在业务代码里出现 `sys.platform` 判断**。


### 16.1 M1 实现修订（实测后定稿）

设计阶段的若干假设在真机上被推翻，实现按以下结论调整。这些不是"实现细节"，而是平台约束，后续里程碑不得回退：

| 设计假设                                             | 实测结果                                                                                                                                                                                                                                                                                       | M1 的结论                                                                                                                                                                               |
| ------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Windows 用 `subprocess` + `socket.share()`        | `multiprocessing`（spawn）可以直接把 `socket` 对象作为参数传给子进程，句柄由 `WSADuplicateSocket` 复制，无需手写 `share`/`fromshare`                                                                                                                                                                                    | 使用 `multiprocessing.get_context("spawn")`，子进程 `daemon=True` 作为 Job Object 的等价物（父进程正常退出时由 mp 终止子进程；`TerminateProcess` 场景由控制管道 EOF 兜底）                                                 |
| Windows 可用默认的 Proactor 事件循环                      | **不可用**。Proactor 把监听 socket 注册到自己的 IOCP，而一个 socket 只能属于一个完成端口，第二个 worker 的 `CreateIoCompletionPort` 直接失败（`WinError 87`），且**心跳仍在报 READY** —— 表面健康、实际不 accept                                                                                                                                | 共享监听的 worker 在 Windows 上强制使用 `SelectorEventLoop`（`select()` 允许多进程等待同一 socket）。代价是每 worker 512 fd 上限，可接受                                                                              |
| 非阻塞监听 socket 上的 `accept()` 一定返回 `WSAEWOULDBLOCK` | **在 Windows 上不成立**。多进程共享同一监听套接字时，一个连接到达会唤醒所有进程；抢输的进程若 `accept()` 停在内核里（观测到：Python 层 `getblocking()` 仍为 `False`、`select()` 报不可读、线程栈停在 `socket.accept()`），而 asyncio 是在**事件循环线程**里调用 `accept()` 的，于是该 worker 的心跳、DRAIN、所有在途请求一起停滞。表现为：关停时随机有 worker 收不到 DRAIN，5s 后被 SIGTERM；只在有真实请求时复现（约 30%） | worker **不再把共享监听交给事件循环**。Windows 上由专用接受线程调用阻塞 `accept()`（阻塞在那边无害），通过 `loop.call_soon_threadsafe` + `loop.connect_accepted_socket()` 把连接收编进 loop。POSIX 保持 asyncio 原生 accept 路径（无额外线程） |
| 控制/心跳通道用 `os.pipe()`                             | `os.pipe()` 在 Windows 上不可 select                                                                                                                                                                                                                                                           | 统一改用 `socket.socketpair()`，两端 `O_NONBLOCK`：POSIX 是 AF_UNIX，Windows 是回环 AF_INET，语义一致（含 EOF）                                                                                           |
| worker 用 `loop.add_reader()` 读控制通道               | Proactor 不支持 `add_reader`                                                                                                                                                                                                                                                                  | 统一用 `loop.sock_recv()` 协程，两种 loop 都支持                                                                                                                                                |
| fork 前用 `/proc/self/fd` 全量扫描关 fd                 | 无差别扫描会关掉 preload 应用自己打开的 fd（数据库连接等）                                                                                                                                                                                                                                                        | 只关闭 Master 明确登记的 fd（self-pipe、其他 worker 的通道端），并在通道关闭时立刻 `forget`。**登记表必须只含当前打开的 fd**：fd 号会被内核复用，否则子进程会误关自己的通道                                                                        |
| `SIGCHLD` 触发回收                                   | POSIX 上 `waitpid(-1, WNOHANG)` 循环即可；Windows 无 `SIGCHLD`，且不能 `waitpid` mp 子进程                                                                                                                                                                                                               | `Spawner.reap()` 抽象：POSIX 走 waitpid 循环，Windows 轮询 `Process.exitcode`                                                                                                                 |

---

## 17. 性能设计

| 优化点          | 做法                                                      | 预期收益             |
| ------------ | ------------------------------------------------------- | ---------------- |
| 避免 bytes 复制  | `memoryview` 切片传给 parser；body 只在需要时物化                   | 减少 30–50% 分配     |
| buffer 复用    | 每连接一个 `bytearray` 读缓冲，`readinto()` 直接写入                 | 消除 per-read 分配   |
| 对象复用         | `ConnectionState` 用 `__slots__`；错误响应预编码为常量 bytes        | 减少 GC 压力         |
| 批量写          | header + 首个 body chunk 用 `transport.writelines()` 一次写出  | 少一次 syscall      |
| 延迟 header 构造 | 只在需要时把 `list[tuple]` 转成 wire format                     |                  |
| 跳过日志         | `log_level > INFO` 时不做任何字符串格式化（用 `logger.isEnabledFor`） | 高 QPS 下显著        |
| 时间缓存         | 每 tick 更新一次 `now`，请求内复用（避免每次 `time.monotonic()`）        | 少 2 次 syscall/请求 |
| uvloop       | 可选，配置 `loop = "uvloop"`                                 | +10–20%          |

**基准目标**（与 uvicorn 同机对比，4C8G，wrk 100 并发，keep-alive）：

| 场景                          | 目标                            |
| --------------------------- | ----------------------------- |
| ASGI hello world            | ≥ 85% of uvicorn              |
| WSGI hello world（threads=8） | ≥ 90% of gunicorn gthread     |
| P99 延迟（1k QPS 混合负载）         | ≤ 1.2× uvicorn                |
| 内存（idle，4 worker）           | ≤ 1.3× uvicorn（多出的部分是指标与监控结构） |
| 优雅退出丢请求数                    | 0                             |

---


## 18. 失败模式与降级表

| 故障                 | 检测                             | 自动行为                   | 人工可见性                                            |
| ------------------ | ------------------------------ | ---------------------- | ------------------------------------------------ |
| worker 崩溃          | SIGCHLD / 管道 EOF               | 指数退避重启                 | `worker_restarts_total{reason}`                  |
| worker 假死（loop 阻塞） | 心跳超时                           | SIGTERM → SIGKILL → 重启 | `worker_unresponsive_total`                      |
| worker OOM         | exit -9                        | 重启 + 退避加倍              | `worker_oom_killed_total` + 建议降低 `workers`       |
| 应用 import 失败       | exit 3                         | **不重启**，Master exit 3  | 错误日志 + `boot_failures_total`                     |
| 端口被占用              | bind 失败                        | Master exit 5          | 明确错误信息                                           |
| 配置写错               | reload 校验失败                    | 保留旧配置                  | `config_reload_failed_total{reason}`             |
| 新代码有 bug 导致启动失败    | 预检 worker 失败                   | 中止 reload，保留旧 worker   | `config_reload_failed_total{reason="preflight"}` |
| fd 耗尽              | `EMFILE`                       | 暂停 accept + 退避 + 应急 fd | `accept_errors_total{errno="EMFILE"}`            |
| 磁盘满                | 日志写失败                          | 降级到 stderr，不崩溃         | `log_write_errors_total`                         |
| Master 被 SIGKILL   | worker 侧 `getppid` / PDEATHSIG | worker 自杀，端口释放         | 系统日志                                             |
| 时钟跳变               | —                              | 全部用 monotonic，无影响      | —                                                |
| 指标管道阻塞             | 写管道 EAGAIN                     | 丢弃本次快照，标记 stale        | `metrics_collect_dropped_total`                  |

---

## 19. 里程碑

| 里程碑         | 内容                                             | 验收                                                                                      |
| ----------- | ---------------------------------------------- | --------------------------------------------------------------------------------------- |
| **M0** 骨架   | 单进程、h11 解析、ASGI、`serve()` API                  | 能跑 Hello World；h11 conformance 通过 ✅ **已完成**（48 测试通过，见 `README.md`）                      |
| **M1** 监督   | fork、WorkerTable、心跳、重启、优雅退出                    | kill -9 worker 后 3s 内恢复；SIGTERM 零丢请求 ✅ **已完成**（136 测试通过；Windows 用 spawn 实现，见 §16 的实现修订） |
| **M2** 双协议  | WSGI 适配器、线程池、信用背压、多 app 路由                     | Django/Flask 跑通；大文件流式响应内存平稳 ✅ **已完成**（197 测试通过；Flask 3.1 端到端，见 §8.7、§9.1）               |
| **M3** 可观测  | 指标框架、聚合、`/metrics`、访问日志、`/readyz`              | 与 Prometheus 对接；counter 重启后仍单调 ✅ **已完成**（232 测试通过；杀 worker 后 counter 不回退有独立用例，见 §14.9）  |
| **M4** 热重载  | 配置分类、滚动替换、文件监听、预检                              | 改 `workers`/`log_level` 无 5xx；坏配置自动回滚 ✅ **已完成**（258 测试通过；3 线程持续压测下改配置 0 失败，见 §11.8） |
| **M5** 生产加固 | TLS/SNI、HTTP/2、USR2 热升级、Windows                | h2spec 通过；证书热加载不中断                                                                      |
| **M6** 生态   | gevent/eventlet 适配、OTel 导出、Django/FastAPI 集成示例 | —                                                                                       |

---

## 20. 待评审的开放问题

以下是需要 reviewer 拍板的决策点，已在文档中给出建议，但**尚未定稿**：

| #  | 问题                                     | 建议                       | 备选                                          |
| -- | -------------------------------------- | ------------------------ | ------------------------------------------- |
| Q1 | Master 是否允许有 1 个辅助线程（用于 Windows 文件监听）？ | 不允许，Windows 降级为轮询        | 允许，但用 `os.register_at_fork` 严格隔离            |
| Q2 | 是否内建 HTTP/2？                           | M5 做，用 `h2` 库            | 永不做，交给前置代理                                  |
| Q3 | WSGI 默认线程数？                            | 8（与 gunicorn gthread 一致） | 按 CPU 核数 ×2                                 |
| Q4 | 指标默认端口是否与业务端口合并？                       | 分离（9100）                 | 合并，用路径前缀保护                                  |
| Q5 | 是否支持 `--preload`？                      | 支持，但默认关闭（fork 安全优先）      | 默认开启（省内存）                                   |
| Q6 | 单 worker 是否禁用无损 reload？                | 是，明确报错并提示                | **实现为无损**：surge=1 先起新再淘汰旧（实测 0 失败）           |
| Q7 | 项目名                                    | Keel                     | Janus / Vigil / Argus / Loom（发布前需查 PyPI 冲突） |
