# 02 · 模块划分与接口定义

> 项目代号：**Keel** · 文档版本：Draft v0.1 · 状态：待评审
> 本文档只定义**边界与契约**，不包含实现。所有签名均为目标 API，评审通过后冻结 v1.0 接口。

---

## 1. 包结构

```
keel/
├── __init__.py                  # 公开 API 导出：run, Config, Server, __version__
├── __main__.py                  # python -m keel 入口
├── _typing.py                   # 内部类型别名（Scope, Message, Headers...）
│
├── cli.py                       # CLI 解析（argparse）→ Config
├── errors.py                    # 异常层级 + 退出码常量
│
├── config/
│   ├── __init__.py
│   ├── schema.py                # 配置项声明（name/type/default/scope/reloadable）
│   ├── loader.py                # TOML/YAML/env/CLI → 原始 dict
│   ├── snapshot.py              # ConfigSnapshot（frozen dataclass）
│   ├── diff.py                  # ChangeSet 计算 + 分类（HOT-M/HOT-W/ROLL/IMMUT）
│   └── validate.py              # 语义校验（端口冲突、路径存在、正则合法）
│
├── supervisor/                  # ── Master 侧，无 asyncio ──
│   ├── __init__.py
│   ├── arbiter.py               # 主循环：select + tick
│   ├── signals.py               # SignalHub（self-pipe + 有界队列）
│   ├── worker_table.py          # WorkerHandle / WorkerTable / 状态迁移
│   ├── policy.py                # RestartPolicy / HealthPolicy / FlapDetector（纯函数）
│   ├── spawn.py                 # fork / spawn 适配，fd 清理，preload
│   ├── control.py               # WorkerChannel（Master 端）：帧编解码 + 发送队列
│   ├── rolling.py               # 滚动替换算法
│   ├── lifecycle.py             # MasterLifecycleFSM（BOOT/RUN/DRAIN/STOP）
│   ├── internal_ep.py           # 极简 HTTP 服务器（/metrics /healthz /readyz）
│   └── pidfile.py
│
├── net/
│   ├── __init__.py
│   ├── listener.py              # Listener 抽象 + TCPListener/UDSListener/FDListener
│   ├── reuseport.py             # SO_REUSEPORT 策略
│   └── sockopts.py              # 平台 socket 选项（TCP_NODELAY/DEFER_ACCEPT...）
│
├── protocol/
│   ├── __init__.py
│   ├── events.py                # ParseEvent 联合类型
│   ├── parser.py                # HTTPParser ABC + ParserFactory
│   ├── h11_impl.py              # 参考实现：解析 + 响应状态机都由 h11 负责
│   ├── httptools_impl.py        # C 快路径：llhttp 解析，事件桥接成 pull 接口
│   ├── framer.py                # httptools 模式下的响应 framing（对齐 h11 字节）
│   ├── http1.py                 # HTTP1Protocol（asyncio.Protocol）
│   ├── connection.py            # ConnectionState 状态机
│   ├── writer.py                # ResponseWriter（head/body/drain/keep-alive）
│   ├── errors.py                # 协议错误 → 状态码映射
│   └── h2/                      # M5
│       ├── http2.py
│       └── flow.py
│
├── apps/
│   ├── __init__.py
│   ├── router.py                # host + mount 前缀匹配
│   ├── asgi.py                  # ASGIAdapter
│   ├── wsgi.py                  # WSGIAdapter
│   ├── wsgi_input.py            # InputStream（PEP 3333）
│   ├── wsgi_output.py           # start_response + 信用窗口桥接
│   ├── lifespan.py              # LifespanManager
│   └── threadpool.py            # BoundedExecutor + bridge_executor
│
├── obs/
│   ├── __init__.py
│   ├── registry.py              # MetricsRegistry（注册、schema、基数控制）
│   ├── metric.py                # Counter/Histogram/Gauge（分片实现）
│   ├── snapshot.py              # Snapshot 序列化/反序列化
│   ├── aggregate.py             # MetricHub：merge + retired 累加
│   ├── render.py                # Prometheus / OpenMetrics 文本渲染
│   ├── access_log.py            # 异步访问日志
│   ├── tracing.py               # W3C traceparent + span
│   └── exporter.py              # Exporter 协议 + OTLP/StatsD 实现
│
├── runtime/
│   ├── __init__.py
│   ├── worker.py                # WorkerMain：建 loop、装信号、跑 server
│   ├── server.py                # WorkerServer（asyncio 服务主体）
│   ├── health.py                # HeartbeatSender + LoopLagMonitor
│   ├── drain.py                 # DrainController（分阶段退出）
│   └── control.py               # WorkerChannel（Worker 端）
│
├── watch/
│   ├── __init__.py
│   ├── base.py                  # FileWatcher ABC
│   ├── inotify.py               # ctypes 实现，无依赖
│   ├── kqueue.py
│   └── poll.py                  # 兜底
│
└── _platform/
    ├── __init__.py              # PlatformOps 选择
    ├── linux.py
    ├── darwin.py
    ├── windows.py
    └── posix.py
```

### 1.1 依赖规则（CI 强制）

```
cli → config → (无内部依赖)
supervisor → config, net, obs.snapshot, supervisor.*
runtime → config, net, protocol, apps, obs, runtime.*
protocol → obs.metric, _typing        (禁止 import apps)
apps → obs.metric, _typing            (禁止 import protocol)
obs → 无内部依赖（除 _typing）          (禁止 import 任何运行时)
_platform → 无内部依赖
```

**理由**：`obs` 必须能在 Master 与 Worker 两侧复用，且不能反向依赖运行时；`protocol` 与 `apps` 解耦，才能独立做 conformance 测试。

### 1.2 M1/M2 实现现状（与上表的差异）

以下模块**尚未创建**，属后续里程碑：`supervisor/rolling.py`、`lifecycle.py`、`internal_ep.py`、`pidfile.py`、`net/reuseport.py`、`net/sockopts.py`、`obs/*`（除 `metric.py`/`registry.py`）、`watch/*`。

M2 已落地 `apps/wsgi.py`、`apps/wsgi_input.py`、`apps/wsgi_output.py`，另加了三个上表没有的文件（`detect.py` 接口探测、`factory.py` 适配器选择、`pool.py` 有界线程池）和 `router.py`（多 app 路由，对应 §9）。

M3 新增：`obs/snapshot.py`（快照模型 + JSON 编解码 + Prometheus 渲染）、`obs/access.py`（访问日志）、`supervisor/metrics_hub.py`（live + retired 聚合）、`runtime/internal_ep.py`（`/metrics` `/healthz` `/readyz`）。`obs/registry.py` 增加 `export()` 与基数预算，`report` 之外的渲染统一走 `snapshot.render_prometheus`。

M4 新增：`config/classify.py`（HOT-M / HOT-W / ROLL / IMMUT 分级 diff）、`supervisor/rolling.py`（tick 驱动的滚动替换状态机）、`watch/watcher.py`（配置文件与源码的 mtime 轮询 + 防抖）。`supervisor/arbiter.py` 增加 `_reload()` 管线，`runtime/worker.py` 增加 CONFIG 帧处理，`runtime/server.py` 增加 `apply_config()`。

已落地但目录位置与上表不同，均为**有意为之**：

| 差异 | 原因 |
|---|---|
| 帧编解码放在 `supervisor/control.py`，`runtime/control.py` 只做 re-export | 两端必须逐字节一致，复制两份必然漂移。worker 仍然只 import `runtime.control`，依赖方向不变 |
| `_platform` 是单文件而非 `linux/darwin/windows/posix` 四件套 | M1 只需 `can_fork` / `set_parent_death_signal` / `send_signal` / `process_alive` 四个函数；按平台拆文件在只有四个分支时只是把 `if` 换成了 import |
| 没有 `lifecycle.py` | Master 状态机只有 BOOTING → RUNNING → DRAINING → STOPPED 三档，写在 `arbiter.py` 里 30 行，抽成独立类反而增加跳转 |
| `supervisor/spawn.py` 内含 `WorkerSpec` / `ExitInfo` / `SpawnResult` | 三个类型只服务于 spawner 的契约，放在一起才看得出"worker 身份如何跨进程传递" |
| `runtime/server.py` 在 Windows 上多一个接受线程 | 共享监听套接字的 `accept()` 在 Windows 上可能停在内核里；如果它发生在 loop 线程，整个 worker 冻结（心跳停、DRAIN 读不到）。接受线程承接这个阻塞调用，loop 只做 `connect_accepted_socket()` 收编。POSIX 不启用 |
| `AppAdapter` 从"只有 `handle`"扩为 `startup`/`shutdown`/`supports_lifespan` | WSGI 的线程池需要在 accept 之前建好、在连接排空之后关掉；`Server` 不该知道哪条路径有资源 |
| `RequestCycle` 增加 `start_response`/`write_body`/`end_response`/`close_after_response`，并携带 `mount`/`adapter` | WSGI 不能走 ASGI 消息字典，但两条路径必须落到同一个响应状态机上，否则 `cycle.finish()` 会重复发 500；`mount` 让 scope 与 environ 各自取到剥离后的路径 |
| 路由放在 `apps/router.py`，而 §9 写在架构文档 | 它是应用层的事（import、挂载、lifespan），不是协议层的事；协议层只调用 `server.route(host, path)` 拿一个 `Mount` |

---

## 2. 公开 API

### 2.1 顶层入口

```python
# keel/__init__.py
from keel.api import run, Server
from keel.config.snapshot import Config

__all__ = ["run", "Server", "Config", "__version__"]
__version__: str
```

### 2.2 `run()` —— 阻塞式入口

```python
def run(
    app: str | Callable | None = None,
    *,
    interface: Literal["auto", "asgi", "wsgi"] = "auto",
    host: str = "0.0.0.0",
    port: int = 8000,
    uds: str | None = None,
    fd: int | None = None,
    workers: int | None = None,
    threads: int = 8,
    config: str | Path | None = None,
    supervise: bool | None = None,
    **overrides: Any,
) -> int:
    """启动服务并阻塞到退出。

    supervise=None（默认）：workers > 1 时走 Master+Worker，否则在本进程内
    起 Server（库调用/notebook 友好，但不处理 SIGHUP、不监听配置文件）。
    supervise=True：始终走 Master+Worker（CLI 就是这么传的，所以 --workers 1
    也有 master）；supervise=False 配合 workers > 1 会直接报错。
    app 为 str 时形如 "module:attr" 或 "module:factory()"。
    overrides 中的键必须是 Config 的合法字段，优先级最高。
    退出码见 errors.ExitCode。
    """
```

### 2.3 `Server` —— 可编程控制

```python
class Server:
    """非阻塞控制器。用于测试、嵌入式、以及需要运行时干预的场景。"""

    def __init__(self, config: Config) -> None: ...

    # ---- 生命周期 ----
    def start(self) -> None:                     # 同步返回，后台跑 Master 循环
    def wait(self, timeout: float | None = None) -> int:   # 阻塞至退出，返回退出码
    def stop(self, *, graceful: bool = True, timeout: float | None = None) -> None: ...
    def reload(self) -> ReloadResult:            # 等价于 SIGHUP
    def upgrade(self) -> None:                   # 等价于 SIGUSR2

    # ---- 运行时控制 ----
    def scale(self, workers: int) -> None:       # 等价于 TTIN/TTOU 批量版
    @property
    def state(self) -> ServerState: ...
    @property
    def workers(self) -> tuple[WorkerInfo, ...]: ...
    def metrics_snapshot(self) -> "MetricFamily": ...

    # ---- 观测钩子 ----
    def on(self, event: str, callback: Callable[..., None]) -> None: ...
```

### 2.4 钩子事件（同步调用，在 Master 线程执行）

| 事件 | 时机 | 回调签名 | 约束 |
|---|---|---|---|
| `master.starting` | listener 建好、fork 之前 | `(server) -> None` | **禁止**起线程（fork 安全） |
| `worker.ready` | 某 worker READY | `(server, worker) -> None` | 同上 |
| `worker.exited` | 某 worker 退出 | `(server, worker, status) -> None` | 同上 |
| `config.reloaded` | reload 成功提交 | `(server, old, new) -> None` | 同上 |
| `server.draining` | 开始 drain | `(server) -> None` | 同上 |
| `server.stopped` | 即将退出 | `(server) -> None` | 同上 |

> 钩子里抛异常只记日志，**不中断**主循环。这是刻意的：用户钩子不该能搞垮 supervisor。

---

## 3. 核心数据类型

```python
# keel/config/snapshot.py
@dataclass(frozen=True, slots=True)
class ConfigSnapshot:
    version: int
    digest: str                         # sha256(canonical_json)[:16]
    created_at: float                   # time.time()，仅用于展示
    source_path: Path | None

    # 绑定
    host: str
    port: int
    uds: str | None
    fd: int | None
    backlog: int                        # 2048
    reuseport: bool                     # False
    sockopts: Mapping[str, int | bool]  # {"tcp_nodelay": True, ...}

    # 进程
    workers: int
    threads: int                        # WSGI 线程数
    preload: bool                       # False
    worker_start_method: Literal["fork", "spawn"]
    max_requests: int | None            # None=不限
    max_requests_jitter: int            # 0

    # 超时（秒）
    header_timeout: float               # 5.0
    body_timeout: float                 # 30.0
    request_timeout: float | None       # 30.0
    idle_timeout: float                 # 5.0
    send_timeout: float                 # 30.0
    graceful_timeout: float             # 30.0
    boot_timeout: float                 # 30.0
    heartbeat_interval: float           # 2.0
    heartbeat_timeout: float            # 10.0
    lifespan_timeout: float             # 5.0

    # 限制
    max_connections: int                # 1000 / worker
    max_inflight: int                   # 1000 / worker
    max_request_line: int               # 8192
    max_header_size: int                # 16384
    max_header_count: int               # 100
    max_body_size: int | None           # None
    wsgi_queue_limit: int               # 128

    # 协议
    parser: Literal["auto", "httptools", "h11"]
    http1: bool
    http2: bool
    root_path: str
    server_header: str | None           # "keel/0.1"
    error_pages_dir: Path | None

    # TLS
    tls: TLSConfig | None

    # 观测
    metrics: MetricsConfig
    access_log: AccessLogConfig
    tracing: TracingConfig

    # 应用
    apps: tuple[AppSpec, ...]

    # 行为
    reload_mode: Literal["strict", "restart"]   # strict
    min_healthy_ratio: float                     # 0.5
    restart_backoff_base: float                  # 0.5
    restart_backoff_cap: float                   # 30.0
    enable_debug_endpoints: bool                 # False
```

```python
@dataclass(frozen=True, slots=True)
class AppSpec:
    name: str
    module: str                       # "myapp.asgi:app"
    interface: Literal["asgi", "wsgi", "auto"]
    mount: str                        # "/api"
    hosts: tuple[str, ...]            # ()
    optional: bool                    # False
    factory: bool                     # False
    lifespan: bool                    # True（仅 asgi）
    env: Mapping[str, str]            # {}
```

```python
# keel/supervisor/worker_table.py
class WorkerState(enum.Enum):
    SPAWNED = 0
    BOOTING = 1
    READY = 2
    DRAINING = 3
    UNRESPONSIVE = 4
    EXITED = 5

@dataclass(slots=True)
class WorkerHandle:
    wid: int
    pid: int
    state: WorkerState
    spawned_at: float
    ready_at: float | None
    last_seen: float
    hb_seq: int
    restart_count: int
    exit_code: int | None
    exit_signal: int | None
    inflight: int
    loop_lag_ms: int
    flags: int
```

```python
# keel/protocol/connection.py
class ConnState(enum.Enum):
    READING_HEAD = auto()
    READING_BODY = auto()
    DISPATCHING = auto()
    WAITING_WORKER = auto()
    STREAMING = auto()
    KEEPALIVE = auto()
    CLOSING = auto()
    CLOSED = auto()

@dataclass(slots=True)
class ConnectionState:
    state: ConnState
    transport: asyncio.Transport
    parser: HTTPParser
    buffer: bytearray
    requests_served: int
    inflight: int
    last_activity: float
    close_after_response: bool
    write_buffer_size: int
```

---

## 4. 关键抽象接口

### 4.1 `Listener`

```python
class Listener(ABC):
    """监听器抽象。Master 创建，Worker 使用。"""

    @abstractmethod
    def bind(self) -> None: ...
    @abstractmethod
    def fileno(self) -> int: ...
    @abstractmethod
    def accept(self) -> tuple[socket.socket, tuple[str, int] | None]: ...
    @abstractmethod
    def close(self) -> None: ...
    @abstractmethod
    def duplicate(self) -> "Listener":
        """为 reuseport 模式复制一个独立监听器（重新 bind）。"""

    @property
    @abstractmethod
    def address(self) -> str: ...
    @property
    @abstractmethod
    def is_shared(self) -> bool: ...
```

实现：`TCPListener`、`UDSListener`、`InheritedFDListener`（systemd `LISTEN_FDS`）。

### 4.2 `HTTPParser`（sans-IO）

```python
class HTTPParser(ABC):
    @abstractmethod
    def feed(self, data: memoryview) -> Iterable[ParseEvent]: ...
    @abstractmethod
    def set_body_mode(self, *, chunked: bool, content_length: int | None) -> None: ...
    @abstractmethod
    def should_keep_alive(self) -> bool: ...
    @abstractmethod
    def reset(self) -> None:
        """复用 parser 处理下一个请求（keep-alive）。必须清空所有状态。"""
    @abstractmethod
    def is_upgrade(self) -> bool: ...
```

`ParseEvent` 定义见架构文档 §6.1。**契约**：`feed()` 必须是纯函数式的（除内部状态外无副作用），不抛异常，错误通过 `ParseError` 事件返回。

### 4.3 `AppAdapter`

```python
class AppAdapter(ABC):
    interface: ClassVar[Literal["asgi", "wsgi"]]

    @abstractmethod
    async def startup(self) -> None:
        """lifespan.startup / 线程池预热。失败抛 AppStartupError。"""

    @abstractmethod
    async def shutdown(self) -> None: ...

    @abstractmethod
    async def handle(self, ctx: RequestContext) -> None:
        """处理一次请求；负责写响应（通过 ctx.writer）。"""

    @abstractmethod
    def supports_lifespan(self) -> bool: ...
```

```python
@dataclass(slots=True)
class RequestContext:
    method: bytes
    raw_path: bytes
    query_string: bytes
    http_version: str
    headers: list[tuple[bytes, bytes]]
    client: tuple[str, int] | None
    server: tuple[str, int] | None
    scheme: str
    scope_state: dict[str, Any]
    body_reader: FlowControlledReader
    writer: ResponseWriter
    metrics: RequestMetrics
    app: AppSpec
    deadline: float | None
```

### 4.4 `ResponseWriter`

```python
class ResponseWriter:
    def write_head(self, status: int, headers: list[tuple[bytes, bytes]],
                   *, reason: bytes | None = None) -> None: ...
    async def write_body(self, data: bytes | memoryview, *, more: bool = True) -> None: ...
    def write_continue(self) -> None: ...          # 100-continue
    async def write_trailers(self, trailers: list[tuple[bytes, bytes]]) -> None: ...
    async def finish(self) -> None: ...            # 收尾：补 CL、写 trailer、flush
    def abort(self, *, code: int | None = None, reason: str = "") -> None: ...

    @property
    def headers_sent(self) -> bool: ...
    @property
    def bytes_sent(self) -> int: ...
```

**契约**：
- `write_head()` 之后 `headers_sent == True`，再调用抛 `RuntimeError`。
- `write_body()` 内部做背压（`await drain()`），调用方无需关心。
- `finish()` 必须幂等。
- 所有写操作在连接已关闭时抛 `ClientDisconnected`，调用方必须处理。

### 4.5 `MetricsRegistry` / `Exporter`

```python
class MetricsRegistry:
    def counter(self, name: str, *, labels: Sequence[str] = (),
                help: str = "", unit: str = "") -> Counter: ...
    def histogram(self, name: str, *, buckets: Sequence[float] | None = None,
                  labels: Sequence[str] = (), help: str = "") -> Histogram: ...
    def gauge(self, name: str, *, labels: Sequence[str] = (),
              multiprocess_mode: Literal["sum", "max", "min", "last"] = "sum") -> Gauge: ...

    def snapshot(self) -> MetricSnapshot: ...
    def apply_schema(self, schema: Mapping[str, MetricMeta]) -> None:
        """worker 启动时接收 Master 下发的 metric 元数据（保证跨进程一致）。"""


class Exporter(Protocol):
    name: str
    def render(self, families: Iterable[MetricFamily]) -> tuple[bytes, str]:
        """返回 (payload, content_type)。"""
    async def push(self, families: Iterable[MetricFamily]) -> None: ...
```

内置 exporter：`PrometheusTextExporter`、`OpenMetricsExporter`、`JsonExporter`、`OTLPMetricExporter`（可选依赖）。

### 4.6 `FileWatcher`

```python
class FileWatcher(ABC):
    @abstractmethod
    def register(self, paths: Iterable[Path], *, recursive: bool = True) -> None: ...
    @abstractmethod
    def poll(self, timeout: float) -> list[WatchEvent]:
        """返回自上次调用以来合并后的事件。timeout=0 表示非阻塞。"""
    @abstractmethod
    def fileno(self) -> int | None:
        """可注册到 selector 的 fd；None 表示需要轮询模式。"""
    @abstractmethod
    def close(self) -> None: ...
```

### 4.7 `PlatformOps`

```python
class PlatformOps(Protocol):
    def fork(self) -> int: ...
    def set_pdeathsig(self) -> None: ...
    def parent_alive(self, expected_ppid: int) -> bool: ...
    def kill(self, pid: int, sig: int) -> None: ...
    def waitpid_nohang(self) -> tuple[int, int] | None: ...
    def share_socket(self, sock: socket.socket, pid: int) -> bytes: ...
    def inherit_socket(self, blob: bytes) -> socket.socket: ...
    def supports_reuseport(self) -> bool: ...
    def emergency_fd(self) -> int: ...
```

---

## 5. Master ↔ Worker IPC 协议

### 5.1 通道布局

每个 worker 有**两条**独立管道（单向，避免双向死锁）：

```
Master ──ctl_w──► [ctl pipe] ──ctl_r──► Worker     控制命令（drain/config/collect）
Worker ──hb_w───► [hb pipe]  ──hb_r───► Master     心跳 + 控制回执 + 指标快照
```

**为什么分两条**：如果共用一个双向通道，一方写满会导致自己阻塞，而对方可能正在等自己的写完成 → 死锁。单向通道 + 非阻塞写 + 丢弃策略，天然无死锁。

### 5.2 帧格式

```
┌────────┬────────┬────────┬──────────────┬─────────┐
│ magic  │ type   │ flags  │ length         │ payload │
│ 1B 0xK │ 1B     │ 1B     │ 4B (LE, ≤64K)  │ N B     │
└────────┴────────┴────────┴──────────────┴─────────┘
```

- `magic = 0x4B`（'K'），用于检测管道错位（cgroup/容器里 fd 被误用）。
- `payload` 编码：**JSON（UTF-8）**。理由：可读、零依赖、便于排障；指标快照用紧凑数组格式（见 5.4）避免 JSON 体积过大。CBOR 留作后续优化。
- 单帧上限 64KB。大消息分片（`flags & 0x01 = MORE`）。
- **版本协商**：worker 的第一帧是 `HELLO{proto_version, pid, wid, capabilities}`。版本不匹配 → Master 立即 SIGKILL 并报错。

### 5.3 消息类型表

| type | 方向 | payload | 说明 |
|---|---|---|---|
| `0x01 HELLO` | W→M | `{proto_version, wid, pid, python, platform, supports:{h2,tls}}` | 首帧 |
| `0x02 READY` | W→M | `{listen_fd, apps:[{name,state}], boot_ms}` | lifespan 完成 |
| `0x03 BOOT_FAILED` | W→M | `{app, error, traceback}` | Master 据此 exit 3 |
| `0x10 HEARTBEAT` | W→M | 16B 二进制（见架构 §10.5） | 独立帧类型，不走 JSON |
| `0x11 DRAIN` | M→W | `{deadline_ms, reason}` | 开始优雅退出 |
| `0x12 DRAIN_ACK` | W→M | `{inflight, started_at}` | |
| `0x13 SHUTDOWN_NOW` | M→W | `{}` | 跳过排空，直接退 |
| `0x20 CONFIG_UPDATE` | M→W | `{version, patch:{...}}` | HOT-W 变更 |
| `0x21 CONFIG_ACK` | W→M | `{version, applied:[...], rejected:[...]}` | |
| `0x22 CONFIG` | M→W | `{version, config:{...全量快照...}}` | **实现**：HOT-W 下发全量而非 patch |
| `0x23 CONFIG_ACK` | W→M | `{version, pid}` | **实现**：worker 原地生效后回执 |
| `0x30 COLLECT` | M→W | `{id, deadline_ms, families:[...]}` | 请求指标快照 |
| `0x31 SNAPSHOT` | W→M | 紧凑格式（见 5.4），`flags&MORE` 分片 | |
| `0x32 COLLECT_DONE` | W→M | `{id, frames, dropped}` | |
| `0x40 LOG_BATCH` | W→M | `{records:[...]}` | 可选（默认直写 stderr） |
| `0x50 RELOAD_HINT` | W→M | `{paths:[...]}` | worker 发现代码变了（可选） |
| `0x60 STATS` | W→M | `{inflight, conns, threads_active, ...}` | 低频（10s），供 /debug/state |

### 5.4 指标快照的紧凑格式

JSON 存指标会因 label 重复而膨胀 3–5 倍。定义紧凑格式：

```json
{
  "id": 17,
  "schema_version": 1,
  "counters": [
    ["keel_requests_total", [[["GET","/api/users/{id}","2xx"], 18432]]],
    ["keel_bytes_out_total", [[[], 99887766]]]
  ],
  "gauges": [
    ["keel_inflight_requests", [[[], 3]]],
    ["keel_rss_bytes", [[[], 52428800]]]
  ],
  "histograms": [
    ["keel_request_duration_seconds",
     [[["GET","/api/users/{id}"], [12, 0.35, [0,1,3,8,12,0,0,0,0,0,0,0,0,0]]]]]
  ]
}
```

- 每个 family 只出现一次名字，series 是 `[labels, value]` 的数组。
- histogram 的 value 是 `[count, sum, buckets...]`，桶边界由**注册时的 schema** 决定（Master 下发，保证跨进程一致）。
- **不发 label 名与 help**：这些在 worker 启动时通过 `HELLO` 的能力协商 + 首次 `COLLECT` 的 schema 交换完成。若 Master 发现未知 family（worker 版本不一致），记 `metrics_schema_mismatch_total` 并丢弃该 family。

### 5.5 发送侧的非阻塞保证

```python
class WorkerChannel:
    def send(self, msg: Message) -> bool:
        """非阻塞。返回 False 表示被丢弃（管道满）。
        绝不阻塞调用方（可能是事件循环线程）。
        """
```

- 内部维护 `deque` 发送队列 + `loop.add_writer()`。队列上限 1024 帧。
- 队列满：**丢弃最旧的非关键帧**（心跳、STATS），保留关键帧（READY/BOOT_FAILED/DRAIN_ACK）。
- 若关键帧也发不出去（Master 卡死）→ worker 判定 Master 异常，走孤儿逻辑自杀。

---

## 6. 配置项全表

> `Scope`：M=Master only，W=每 worker，MW=两者。`Reload`：HOT-M / HOT-W / ROLL / IMMUT（定义见架构 §11.3）

### 6.1 绑定与网络

| 配置 | 类型 | 默认 | Scope | Reload |
|---|---|---|---|---|
| `host` | str | `"0.0.0.0"` | M | IMMUT |
| `port` | int | `8000` | M | IMMUT |
| `uds` | str? | `None` | M | IMMUT |
| `fd` | int? | `None` | M | IMMUT |
| `backlog` | int | `2048` | M | HOT-M（仅影响新 listen，实际不重建 socket 则不生效）→ **实为 IMMUT** |
| `reuseport` | bool | `false` | M | IMMUT |
| `tcp_nodelay` | bool | `true` | W | ROLL |
| `tcp_defer_accept` | int | `0` | W | ROLL |
| `proxy_protocol` | bool | `false` | W | HOT-W |
| `proxy_headers` | bool | `false` | W | HOT-W |
| `trusted_proxies` | list[str] | `["127.0.0.1","::1"]` | W | HOT-W |

### 6.2 进程

| 配置 | 类型 | 默认 | Scope | Reload |
|---|---|---|---|---|
| `workers` | int | `min(2*cpu+1, 32)` | M | HOT-M |
| `threads` | int | `8` | W | ROLL |
| `preload` | bool | `false` | M | IMMUT |
| `max_requests` | int? | `None` | W | HOT-W |
| `max_requests_jitter` | int | `0` | W | HOT-W |
| `worker_start_method` | `fork\|spawn` | 平台默认 | M | IMMUT |
| `restart_backoff_base` | float | `0.5` | M | HOT-M |
| `restart_backoff_cap` | float | `30.0` | M | HOT-M |
| `max_restart_burst` | int | `5` | M | HOT-M |

### 6.3 超时

| 配置 | 类型 | 默认 | Scope | Reload |
|---|---|---|---|---|
| `header_timeout` | float | `5.0` | W | HOT-W |
| `body_timeout` | float | `30.0` | W | HOT-W |
| `request_timeout` | float? | `30.0` | W | HOT-W |
| `idle_timeout` | float | `5.0` | W | HOT-W |
| `send_timeout` | float | `30.0` | W | HOT-W |
| `graceful_timeout` | float | `30.0` | M+W | HOT-W（下次 drain 生效） |
| `boot_timeout` | float | `30.0` | M | HOT-M |
| `heartbeat_interval` | float | `2.0` | MW | HOT-W |
| `heartbeat_timeout` | float | `max(3*interval,10)` | M | HOT-M |
| `lifespan_timeout` | float | `5.0` | W | HOT-W |

### 6.4 限制

| 配置 | 类型 | 默认 | Scope | Reload |
|---|---|---|---|---|
| `max_connections` | int | `1000` | W | HOT-W |
| `max_inflight` | int | `1000` | W | HOT-W |
| `max_request_line` | int | `8192` | W | HOT-W |
| `max_header_size` | int | `16384` | W | HOT-W |
| `max_header_count` | int | `100` | W | HOT-W |
| `max_body_size` | int? | `None` | W | HOT-W |
| `wsgi_queue_limit` | int | `128` | W | ROLL |
| `min_read_rate` | int | `100` | W | HOT-W |

### 6.5 协议与应用

| 配置 | 类型 | 默认 | Scope | Reload |
|---|---|---|---|---|
| `parser` | `auto\|httptools\|h11` | `auto` | W | ROLL |

`parser` 的实现约定（M2 补齐）：

- `h11`：参考实现，纯 Python、零可选依赖，永远可用；错误信息最精确。
- `httptools`：C 解析器（llhttp），`create_parser` 时才 import；未安装时 `Config.validate()` 直接以退出码 2 失败，并提示 `pip install httptools`。
- `auto`（默认）：装了 httptools 就用它，否则回退 h11。
- 两种后端必须产生**相同的事件序列与相同的响应字节**（`tests/test_httptools_parser.py` 做差分测试）。已知差异都在适配层吸收：h11 会把 header 名统一小写、强制 HTTP/1.1 必须有 `Host`、用 `PAUSED` 做缓冲保护；httptools 保留原始大小写、不校验 Host、无缓冲保护——前者由 `httptools_impl` 显式补齐，后者体现为"超过 `max_header_size` 由回调计数拦截"。
- 想把整套测试跑在指定后端上：`KEEL_TEST_PARSER=h11 python -m unittest discover -s tests -t .`
| `http1` | bool | `true` | W | ROLL |
| `http2` | bool | `false` | W | ROLL |
| `root_path` | str | `""` | W | IMMUT（影响已建 scope） |
| `server_header` | str? | `"keel/x.y"` | W | HOT-W |
| `error_pages_dir` | str? | `None` | W | HOT-W |
| `apps` | list[AppSpec] | — | M+W | ROLL（增删改模块）；仅 `mount` 变化可视为 ROLL |
| `reload_mode` | `strict\|restart` | `strict` | M | HOT-M |
| `min_healthy_ratio` | float | `0.5` | M | HOT-M |

### 6.6 TLS

| 配置 | 类型 | 默认 | Scope | Reload |
|---|---|---|---|---|
| `tls.certfile` | str? | `None` | W | HOT-W（重载证书） |
| `tls.keyfile` | str? | `None` | W | HOT-W |
| `tls.ciphers` | str? | `None`（用安全默认） | W | ROLL |
| `tls.min_version` | str | `"TLSv1.2"` | W | ROLL |
| `tls.alpn` | list[str] | `["h2","http/1.1"]` | W | ROLL |
| `tls.sni` | list[{host,cert,key}] | `[]` | W | HOT-W |

### 6.7 可观测性

| 配置 | 类型 | 默认 | Scope | Reload |
|---|---|---|---|---|
| `metrics.enabled` | bool | `true` | MW | HOT-W |
| `metrics.bind` | str | `"127.0.0.1:9100"` | M | IMMUT |
| `metrics.path` | str | `"/metrics"` | M | HOT-M |
| `metrics.collect_timeout` | float | `0.5` | M | HOT-M |
| `metrics.max_series` | int | `2000` | W | HOT-W |
| `metrics.status_label` | `class\|code` | `class` | W | HOT-W |
| `metrics.route_rules` | list[Rule] | `[]` | W | HOT-W |
| `access_log.enabled` | bool | `true` | W | HOT-W |
| `access_log.format` | `json\|text\|custom` | `json` | W | HOT-W |
| `access_log.sample_rate` | float | `1.0` | W | HOT-W |
| `access_log.file` | str | `""` | W | HOT-W |
| `access_log.max_bytes` | int | `0` | W | HOT-W |
| `access_log.backups` | int | `3` | W | HOT-W |

M4 的 reload 相关配置（扁平实现名）：

| 扁平键 | 默认 | 说明 |
|---|---|---|
| `reload_interval` | `1.0` | 文件轮询间隔（0 关闭监听） |
| `reload_dirs` | `()` | 额外监听的目录（开发模式用） |
| `reload_debounce` | `0.3` | 一次保存可能产生多个事件，静默这么久才 reload |
| `reload_mode` | `strict` | `restart` 记警告后按 strict 处理（未实现 exec 自重启） |
| `reload_throttle_window` / `reload_throttle_max` / `reload_cooldown` | `10.0` / `3` / `30.0` | 风暴抑制：窗口内超过 N 次就冷却 |
| `min_healthy_ratio` | `0.5` | 滚动替换期间健康副本下限（`max(1, target*ratio)`） |
| `drain_idle_grace` | `0.25` | 连接开始 drain 后的宽限，避免把"刚 accept、请求在途"的连接关掉 |

访问日志的落盘语义（M3 之后的补充）：

- 默认写 **stderr**，容器/守护进程本来就收集它；配置 `access_log_file` 才写文件。
- 文件以 `O_APPEND` 打开，**一个批次一次 `write`**：POSIX 上这一对是原子的，N 个 worker 只会交错批次、不会切断行；Windows 的 CRT 是"先 seek 再 write"，所以那里额外用**同名互斥量**串行化（不加互斥时实测三进程压测会出现拼接坏行）。
- **每个批次写入之前**先 `stat` 比对 inode（不是写完再查）：文件被外部改名（logrotate `create` 模式）时，下一批会写进新文件而不是已经改名的旧 inode；不需要信号也会自动重开，`SIGUSR1` 仍然支持并要求立即重开（master 转发 `REOPEN_LOG` 帧）
- `access_log_max_bytes > 0` 时自行按大小轮转（同样在写之前判断，所以触发阈值的那一批会进新文件），用 `<file>.lock` 保证同一时刻只有一个 worker 在轮转；轮转是**保留策略**，最旧的记录会被删掉。
  多 worker 写同一个文件时，轮转瞬间落在旧 inode 上的批次会进到 `.1`，读侧需按 `ts` 排序（启动时会打印一条警告建议改用 logrotate + `SIGUSR1`）。
- Windows 上文件用 `CreateFileW(FILE_APPEND_DATA, SHARE_READ|WRITE|DELETE)` 打开：没有 `FILE_SHARE_DELETE` 时，任何其他 worker 持有同一个文件都会让 `os.replace` 失败，轮转在多人进程下永远不生效（这是实测发现的）。
- 写失败（磁盘满、fd 失效）只累加 `write_errors` 并尝试重开，**绝不把异常抛回请求路径**，也不会让 flusher 线程死掉

**M3 实现说明**：上面是设计里的嵌套键，实现按 M0 以来一致的扁平风格落地，TOML 与 CLI 都用扁平名：

| 扁平键 | CLI | 说明 |
|---|---|---|
| `metrics_enabled` | `--no-metrics` | 关掉内部端点 |
| `metrics_bind` | `--metrics-bind 127.0.0.1:9100` | `off`/空串也可关闭 |
| `enable_debug_endpoints` | `--enable-debug-endpoints` | 额外开放 `/debug/state` |
| `access_log` | `--no-access-log` | 开关 |
| `access_log_file` | `--access-log-file /var/log/keel/access.log` | 空串 = stderr（默认）；父目录不存在时配置校验失败 |
| `access_log_max_bytes` | `--access-log-max-bytes 104857600` | 0 = 不在进程内轮转（交给 logrotate + `SIGUSR1`） |
| `access_log_backups` | `--access-log-backups 5` | 保留 `access.log.1 … .N` |
| `access_log_sample_rate` | `--access-log-sample-rate 0.1` | 只对 2xx 生效，4xx/5xx 必记 |
| `trust_request_id` | — | 是否采信 `X-Request-ID`（默认开） |

`metrics.path`/`metrics.format`/`access_log.format` 未实现：路径写死 `/metrics`（Prometheus 默认值），格式固定 JSON——可配置格式在没有第二种格式时只是增加分支。
| `access_log.buffer_size` | int | `10000` | W | ROLL |
| `tracing.enabled` | bool | `false` | W | HOT-W |
| `tracing.exporter` | `otlp\|none` | `none` | W | ROLL |
| `tracing.endpoint` | str? | `None` | W | HOT-W |
| `tracing.sample_ratio` | float | `0.01` | W | HOT-W |
| `log_level` | str | `"info"` | MW | HOT-W |

---

## 7. 指标清单（v1 必交付）

### 7.1 连接层

| 指标 | 类型 | Labels | 单位 |
|---|---|---|---|
| `keel_connections_total` | counter | `proto` | 次 |
| `keel_connections_active` | gauge | `state` | 个 |
| `keel_connection_duration_seconds` | histogram | `proto` | s |
| `keel_keepalive_reuse_total` | counter | — | 次 |
| `keel_client_disconnect_total` | counter | `phase` | 次 |
| `keel_accept_errors_total` | counter | `errno` | 次 |
| `keel_connection_write_buffer_bytes` | histogram | — | B |

### 7.2 请求层

| 指标 | 类型 | Labels | 单位 |
|---|---|---|---|
| `keel_requests_total` | counter | `method,route,status` | 次 |
| `keel_request_duration_seconds` | histogram | `method,route` | s |
| `keel_request_body_bytes` | histogram | — | B |
| `keel_response_body_bytes` | histogram | — | B |
| `keel_inflight_requests` | gauge | `app` | 个 |
| `keel_queue_wait_seconds` | histogram | `pool` | s |
| `keel_http_errors_total` | counter | `code,phase` | 次 |
| `keel_rejected_total` | counter | `reason` | 次 |

### 7.3 应用层

| 指标 | 类型 | Labels | 单位 |
|---|---|---|---|
| `keel_app_errors_total` | counter | `app,kind` | 次 |
| `keel_app_cancelled_ignored_total` | counter | `app` | 次 |
| `keel_app_lifespan_state` | gauge | `app,state` | 枚举 |
| `keel_wsgi_threads_active` | gauge | `app` | 个 |
| `keel_wsgi_threads_abandoned` | gauge | `app` | 个 |
| `keel_wsgi_pool_saturated_total` | counter | `app` | 次 |

### 7.4 进程/运行时层

| 指标 | 类型 | Labels | 单位 |
|---|---|---|---|
| `keel_worker_up` | gauge | `worker` | 0/1 |
| `keel_worker_restarts_total` | counter | `worker,reason` | 次 |
| `keel_worker_uptime_seconds` | gauge | `worker` | s |
| `keel_worker_forced_exit_total` | counter | `worker` | 次 |
| `keel_event_loop_lag_seconds` | histogram | `worker` | s |
| `keel_gc_pause_seconds` | histogram | `generation` | s |
| `keel_process_rss_bytes` | gauge | `worker` | B |

**M3 实际输出的进程/聚合指标**（实现名，Prometheus 文本已验证）：

| 指标 | 类型 | Labels | 来源 | 说明 |
|---|---|---|---|---|
| `keel_workers` | gauge | `state` | master | 各状态 worker 数（`booting/ready/draining/unresponsive`） |
| `keel_worker_restarts_total` | counter | — | master | 累计 respawn 次数（不含首次启动） |
| `keel_master_uptime_seconds` | gauge | — | master | master 进程存活时间 |
| `keel_master_tick_overruns_total` | counter | — | master | tick 超过 50ms 的次数（master 被饿死的早期信号） |
| `keel_metrics_snapshot_age_seconds` | gauge | `worker` | master | 该 worker 最后一次快照距今多久 |
| `keel_metrics_partial` | gauge | — | master | 1 表示至少一个 worker 的快照已过期 |
| `keel_access_log_dropped_total` | counter | — | worker | 访问日志队列满而丢弃的条数 |
| `keel_config_version` | gauge | — | master | 当前生效的配置版本（rollout 完成后才前进） |
| `keel_config_reloads_total` | counter | — | master | 成功完成的 reload 次数 |
| `keel_config_reload_failed_total` | counter | `reason` | master | 失败原因：`parse` / `immutable` / `roll` / `throttled` / `in_progress` / `ack` |
| `keel_config_last_reload_seconds` | gauge | — | master | 上一次成功 reload 的耗时 |
| `keel_workers_replaced_total` | counter | — | master | 滚动替换中被淘汰的 worker 数 |
| `keel_reload_throttled_total` | counter | — | master | 被风暴抑制挡下的 reload 次数 |

`keel_worker_up` 未单独实现：`keel_workers{state="ready"}` 已经表达了同样的信息，多一个 0/1 序列只是同一事实的两种写法。
| `keel_process_open_fds` | gauge | `worker` | 个 |
| `keel_heartbeat_dropped_total` | counter | `worker` | 次 |

### 7.5 控制面

| 指标 | 类型 | Labels | 单位 |
|---|---|---|---|
| `keel_config_version` | gauge | — | 版本号 |
| `keel_config_reload_total` | counter | `result` | 次 |
| `keel_config_reload_duration_seconds` | histogram | `phase` | s |
| `keel_master_tick_overrun_seconds` | histogram | — | s |
| `keel_metrics_partial` | gauge | — | 0/1 |
| `keel_metrics_snapshot_age_seconds` | gauge | `worker` | s |
| `keel_metrics_cardinality_overflow_total` | counter | `metric` | 次 |

---

## 8. 异常层级与退出码

```python
class KeelError(Exception): ...

# 配置类 → 退出码 2
class ConfigError(KeelError): ...
class ConfigParseError(ConfigError): ...
class ConfigValidationError(ConfigError): ...
class ImmutableConfigChanged(ConfigError): ...

# 启动类 → 退出码 3/4/5
class BootError(KeelError): ...          # 3
class AppLoadError(BootError): ...       # 4
class BindError(KeelError): ...          # 5

# 运行期（不导致退出）
class AppStartupError(KeelError): ...
class AppProtocolError(KeelError): ...
class ClientDisconnected(KeelError): ...
class PoolSaturated(KeelError): ...
class DrainTimeout(KeelError): ...
```

| 退出码 | 含义 | Master 行为 |
|---|---|---|
| `0` | 正常退出 | — |
| `1` | 未分类的致命错误（含全部 worker flapping） | — |
| `2` | 配置错误（CLI/文件/校验） | 不 fork |
| `3` | worker 启动失败（boot 超时/READY 前退出） | 整体退出，**不重试** |
| `4` | 应用加载失败（import/factory/lifespan.startup） | 整体退出，**不重试** |
| `5` | 绑定失败（端口占用/权限） | 不 fork |
| `6` | worker drain 超时被强制退出（**worker 退出码**） | 视为异常，重启 + 告警 |
| `7` | worker 达到 max_requests 自愿退出（**worker 退出码**） | 立即补位 |
| `8` | worker 检测到 Master 失联（**worker 退出码**） | — |
| `9` | worker 自我替换：WSGI 线程无法回收（**worker 退出码**，M2 新增） | 视为异常，重启 + 告警 |
| `75` | `EX_TEMPFAIL`：可达性检查失败（预留） | — |
| `130` | 被 SIGINT 中断 | — |

---

## 9. 扩展点

| 扩展点 | 机制 | 注册方式 |
|---|---|---|
| 自定义 Exporter | 实现 `Exporter` 协议 | `config.metrics.exporters = ["module:Class"]` |
| 自定义路由归一规则 | `RouteRule(pattern, template)` | 配置文件 |
| 自定义错误页 | 目录下 `404.html` 等 | `error_pages_dir` |
| 应用工厂 | `module:factory()` | `AppSpec.factory = true` |
| Master 钩子 | `Server.on(event, cb)` | 编程式 |
| 自定义中间件 | **不做**（用 ASGI 中间件 / WSGI 中间件） | — |
| 自定义协议 | 实现 `HTTPParser` | `config.parser = "module:Class"`（高级） |

> **刻意不做的扩展点**：不提供"服务器级中间件"抽象。历史证明这类抽象会与框架自己的中间件体系冲突（gunicorn 从未提供，是正确的）。需要横切逻辑就用标准 ASGI middleware。

---

## 10. 测试接口

### 10.1 内存传输（无 socket 单测）

```python
class MemoryTransport(asyncio.Transport):
    """把写入的字节收集到 buffer，支持注入读数据与断开。"""
    def feed(self, data: bytes) -> None: ...
    def getvalue(self) -> bytes: ...
    def inject_disconnect(self) -> None: ...
```

用途：协议解析、ASGI/WSGI 适配器的单元测试，**不启进程、不占端口**，可在 CI 里跑上万次。

### 10.2 Conformance Harness

```python
class ConformanceCase(NamedTuple):
    name: str
    raw_request: bytes
    expect: ExpectedBehaviour   # status / headers / body / connection_closed

def run_conformance(cases: Iterable[ConformanceCase], parser: str) -> Report: ...
```

必须覆盖：CL+TE 冲突、重复 CL、超长 header、obs-fold、`Expect: 100-continue`、HEAD、chunked、pipelining、提前断开。

### 10.3 Chaos 钩子

| 故障注入 | 实现 |
|---|---|
| worker 随机 SIGKILL | `KeelChaos.kill_worker()` |
| worker 假死（阻塞 loop） | `KeelChaos.freeze_worker(seconds)` → `time.sleep()` 在 loop 里 |
| 缓慢客户端 | `SlowClient(bytes_per_sec)` |
| 配置文件半写入 | `KeelChaos.torn_write(path)` |
| 管道阻塞 | `KeelChaos.block_master_pipe()` |

---

## 11. 兼容性矩阵

| 维度 | v1 支持 | 备注 |
|---|---|---|
| Python | 3.11 / 3.12 / 3.13 / 3.14 | 3.11 为最低（需要 `TaskGroup`、`ExceptionGroup`） |
| 平台 | Linux (glibc/musl) / macOS / Windows | Windows 功能子集（无 reuseport、无 fork） |
| 框架（ASGI） | Starlette / FastAPI / Quart / Litestar / Django 4.2+ (ASGI) | 用官方 conformance 用例验证 |
| 框架（WSGI） | Django 3.2+ / Flask / Pyramid / Bottle | |
| 代理 | Nginx / Envoy / Traefik / HAProxy | 需验证 `X-Forwarded-*` 与 PROXY protocol |
| 编排 | systemd (`sd_notify` + socket activation) / K8s / Docker | |
| Prometheus | 2.x / 3.x，OpenMetrics 1.0 | |

---

## 12. 评审检查清单

请 reviewer 重点确认：

- [ ] §3 `ConfigSnapshot` 的字段是否覆盖了你的部署场景（尤其 TLS 与多 app）
- [ ] §5.2 用 JSON 做 IPC 编码是否可接受（vs CBOR/msgpack）
- [ ] §5.5 的"关键帧/非关键帧"丢弃策略是否足够
- [ ] §6 配置项的 Reload 分类是否有异议（特别是 `backlog` 我归为 IMMUT）
- [ ] §7 指标清单是否有遗漏或命名不符合你们的规范（`keel_` 前缀）
- [ ] §8 退出码是否与你们的编排系统约定冲突
- [ ] 架构文档 §20 的 7 个开放问题
