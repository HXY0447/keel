# 00 · 调研报告与竞品拆解

> 项目代号：**Keel**（暂定，意为"龙骨/keel"，指船体承受结构应力的主梁 —— 对应 Master 是整个服务端的结构脊梁）
> 目标：一个同时支持 WSGI + ASGI、原生内建 Metrics 与可观测性、生产级 Master/Worker 监督能力的**纯 Python** HTTP 服务器。
> 版本：Draft v0.1 · 2026-12-03 · 状态：待评审

---

## 1. 调研范围

| 维度 | 调研对象 |
|---|---|
| 进程模型 | Gunicorn Arbiter、Uvicorn Multiprocess Manager、Nginx master/worker、Unicorn、systemd socket activation |
| 协议实现 | httptools(llhttp)、h11、h2、uvloop、asyncio 原生 transport |
| 应用接口 | PEP 3333、ASGI 3.0（含 lifespan / http / websocket 扩展） |
| 同赛道竞品 | Gunicorn、Uvicorn、Hypercorn、Granian、Waitress、Daphne、Bjoern/Meinheld、Cheroot |
| 可观测性 | prometheus_client multiprocess 模式、OpenTelemetry Python、StatsD、OpenMetrics 规范 |
| 运行时约束 | CPython 3.11–3.14 fork 语义变化、signal 语义、SO_REUSEPORT、EPOLLEXCLUSIVE、PR_SET_PDEATHSIG |

---

## 2. 竞品拆解

### 2.1 Gunicorn —— 监督模型的黄金标准，但接口与观测能力停在上一代

**架构**：`Arbiter`（master）创建监听 socket → fork N 个 Worker → Worker 继承 socket 各自 accept。Arbiter 主循环 `select()` 在一个 self-pipe 上等待，超时 1s，处理信号队列、`reap_workers()`、`manage_workers()`、`murder_workers()`。

**值得抄的部分**：

- **信号即队列**：信号处理器只做 `SIG_QUEUE.append(sig)` + 写 self-pipe 一个字节，真正的业务逻辑全部在主循环里串行执行。这消除了"在信号处理器里做重活"导致的竞态。这是本项目 Master 的基础范式。
- **`reap_workers()` 的 ECHILD 处理**：`while True: pid, status = waitpid(-1, WNOHANG)`，`pid == 0` 退出循环，`OSError.errno == ECHILD` 视为正常终止。同时必须容忍「pid 不在 WORKERS 字典里」的情况（`WORKERS.pop(wpid, None)`)—— 这是著名的 phantom worker 崩溃来源。
- **退出码即语义**：`WORKER_BOOT_ERROR = 3`、`APP_LOAD_ERROR = 4`。Arbiter 看到 worker 以 3 退出时**不再重启**，而是自己 `HaltServer` 退出 —— 因为继续重启只会无限循环刷日志。这个"熔断"设计必须保留。
- **`USR2` 二进制热升级**：fork 一个新 master → `execvpe` 自身 → 旧 master 改名 `Master` 为 `old`，pidfile 变 `.oldbin` → `WINCH` 让旧 worker 优雅退出。这是唯一能做到"不中断升级解释器/依赖版本"的方案。
- **`manage_workers()` 的 worker age 排序**：缩容时杀最老的 worker，天然对齐"最先加载旧代码的进程先退休"。

**明确要改掉的部分**：

1. **心跳用临时文件 mtime**（`WorkerTmp` + `os.stat().st_mtime`）。问题：容器里 `/tmp` 常是 tmpfs 或 overlayfs，mtime 粒度可能是 1s 甚至更粗；NFS 上更糟；`stat` 是系统调用开销；文件可能被外部清理；且**它只能证明"某个线程写了文件"，不能证明事件循环还在跑**。
   → 本项目改为 **每个 worker 一条专用 pipe + 单调递增 seq**，Master 端记录 `last_seen_monotonic`。零文件系统依赖，且能携带状态位。
2. **`timeout/2` 作为心跳间隔**且不区分"启动中"和"运行中"，导致慢启动应用（大模型加载、Django 迁移检查）被误杀。
   → 区分 `boot_timeout` 与 `heartbeat_timeout`，并引入 `booting` 状态。
3. **超时即 `SIGABRT`**：对 asyncio 程序来说 `SIGABRT` 会触发 core dump 或直接死，无法执行协程级清理。
   → 分级：`SIGTERM`（触发优雅排空）→ 等 `drain_timeout` → `SIGKILL`。
4. **只有 WSGI**。ASGI 要靠 `uvicorn-worker` 外挂，两套配置体系打架，`--limit-concurrency` 之类的参数在 gunicorn 模式下直接失效（官方文档明确承认）。
5. **零内建指标**。想拿 worker 数、请求延迟、队列深度，只能用 `gunicorn --statsd-host`（只有极少数计数），或者在外面挂 sidecar。

### 2.2 Uvicorn —— 协议与生命周期做得好，监督能力是后补的

**关键演进**：0.30.0 起新增内建 multiprocess manager 并 **deprecate `uvicorn.workers`**（`UvicornWorker` 迁移到独立 `uvicorn-worker` 包）。官方文档写明：与 gunicorn 不同，uvicorn **使用 spawn 而非 pre-fork**，因此 Windows 也可用；manager 通过管道监控子进程，"当子进程意外卡住时，通过不可屏蔽的系统信号或接口杀掉"；`SIGHUP` 逐个优雅重启 worker；`SIGTTIN`/`SIGTTOU` 增减排 worker。

**值得抄的部分**：

- **spawn 而非 fork** 的跨平台收益：Windows 可用、不受 fork+threads 限制。代价是启动慢、不能共享 preload 的内存。
- **`exit code 3` 约定**：启动失败（import 错误、端口占用、lifespan 失败）以 3 退出，supervisor 停止重试而不是无限重启。业界已经形成事实标准，本项目应对齐。
- **`timeout_graceful_shutdown`**：0 表示无限等待，非 0 表示超时后强杀 —— 语义清晰。
- **lifespan 作为一等公民**：startup 失败必须让进程以非零码退出，而不是"假装启动成功然后 502"。

**明确要改掉的部分**：

1. **spawn 模型的固有成本**：每次重启都要重新 import 整个应用（Django 冷启动 1–3s），无法 `--preload` 共享只读内存，RSS 随 worker 数线性增长。
   → 本项目 **POSIX 默认 fork + 可选 `--preload`**，Windows 走 spawn + `socket.share()`。
2. **HTTP/1.1 only**（HTTP/2 需要前置代理）。虽然 v1 可以不追，但架构上必须为 h2 留好 ALPN 与 stream 复用的位置。
3. **无内建指标**，同样需要 `prometheus-fastapi-instrumentator` 之类的应用层中间件 —— 但应用层中间件看不到**连接级**指标（accept 队列、keep-alive 复用率、被客户端提前断开的请求），也测不到 WSGI 线程池饱和度。
4. **每个 worker 一个 loop，但没有 worker 级自监控**：事件循环被同步代码卡住 3 秒，外部只能看到"延迟变高"，看不到"loop lag"。

### 2.3 Hypercorn —— 唯一同时支持 asyncio/trio 与 HTTP/2、HTTP/3 的纯 Python 实现

支持 ASGI + WSGI（通过 `WsgiMiddleware`），支持 h11/h2/httptools 三种实现，支持 trio。**但它本身没有生产级多进程监督**：`--workers` 是进程 fork 但没有心跳、没有熔断、没有滚动重启，官方建议前面挂 Gunicorn 或 systemd。

**可借鉴**：协议层与事件循环解耦的抽象（`hypercorn.protocol`），以及 `WSGIResponder` 里对 `start_response` 的处理细节。**要避免**：配置对象在运行期被到处读，导致无法做原子 reload —— 本项目用不可变快照。

### 2.4 Granian —— 最强的"竞品"，但它不是纯 Python

Rust（Tokio + Hyper）实现，单个二进制同时跑 **ASGI / WSGI / RSGI** 三种接口，原生 HTTP/2、TLS/mTLS、WebSocket，内建 worker（进程）× runtime-threads（Rust 线程）二维模型，内建 reload（inotify + exec，<100ms），内建 Prometheus 指标。安装是平台 wheel，不是纯 Python；官方不支持 Windows（需 WSL2）。

**它的存在恰好证明了这个方向的需求真实存在** —— "别再让我用 Gunicorn + Uvicorn 拼装"。但它留下了三个空位：

| 空位 | 说明 |
|---|---|
| 纯 Python / 可审计 | 很多受监管行业、嵌入式、PyPy、Alpine/musl、无 wheel 的架构（如某些 ARM 板）装不了 |
| 可扩展的观测 | Granian 的 metrics 是固定集合，无法注入自定义 exporter / OTel span 语义 |
| WSGI 的语义完整性 | 跨语言桥接对 PEP 3333 的边角（`wsgi.file_wrapper`、`close()`、`exc_info`、`wsgi.input` 的 `readline` 语义）通常实现得比较粗糙 |

> 结论：**不在吞吐上跟 Rust 拼**，而是拼"语义正确性 + 可观测性深度 + 运维可预测性"。

### 2.5 其余

- **Waitress**：纯 Python WSGI，纯线程模型，单进程无监督，无 ASGI，无指标。它的价值是证明了"纯 Python 也能扛住中等流量"，以及 `wsgi.input` 的若干正确实现细节。
- **Daphne**：Twisted，ASGI 原生，HTTP/2，随 Django Channels 分发；无内建多进程、无 reload、无指标。
- **Cheroot / Bjoern / Meinheld**：C 扩展，性能好但无监督、无 ASGI、维护不活跃。可参考其 accept 与 buffer 复用策略。

---

## 3. 规范层面的硬约束（决定了接口设计的形状）

### 3.1 PEP 3333 的坑（必须在适配器里逐条处理）

| 约束 | 后果 |
|---|---|
| `environ` 的值必须是 `str`，且**只能包含 latin-1 可编码的字符**（"bytes-as-str"） | 路径、header 都必须 `decode('latin-1')`；任何 UTF-8 解码都会在非 ASCII URL 上炸 |
| `PATH_INFO` 必须是**已 percent-decode** 的，`QUERY_STRING` 必须**保持原始未解码** | 二者规则相反，容易搞反 |
| `wsgi.input` 必须支持 `read(size)`、`readline()`、`readlines()`、`__iter__`，且**不得读取超过 `CONTENT_LENGTH`** | 多读一个字节就会吞掉下一个 pipelined 请求 |
| `start_response(status, headers, exc_info)` 可能被调用**两次**（第二次带 `exc_info` 表示"我错了，请丢弃已发出的头"） | 若响应头已 flush 到 socket，必须重新抛出 `exc_info[1]` |
| 应用返回的 iterable **必须调用 `.close()`**，即使发生异常或客户端断开 | 否则数据库连接、文件句柄泄漏 |
| `wsgi.multithread` / `wsgi.multiprocess` 必须如实声明 | 很多框架据此决定是否加锁 |
| 服务器应在客户端断开时**尽快**停止拉取 iterable | 否则后台还在拼命生成没人要的字节 |

### 3.2 ASGI 3.0 的坑

- `receive()` 在客户端断开后必须持续返回 `{"type": "http.disconnect"}`（而不是阻塞或抛异常）。
- `send()` 在响应已完成后再被调用，应当抛 `RuntimeError`（规范推荐），而不是静默丢弃。
- `lifespan` 是可选协议：应用可能直接对 `lifespan` scope 抛异常表示"我不支持"。服务器必须**优雅降级**为"无 lifespan"，而不是启动失败。
- `lifespan.startup.failed` 必须携带 `message`，服务器应打印并**以非零码退出**。
- `http.response.start` 之前应用崩溃 → 服务器可以返回 500；之后崩溃 → 只能断开连接（无法改状态码）。
- WebSocket 的 `websocket.disconnect` 与 `http.disconnect` 语义不同（前者带 `code`）。

### 3.3 协议解析库选型

| 库 | 语言 | 模式 | 结论 |
|---|---|---|---|
| `httptools` | C (llhttp) | 回调式，绑定 loop | **默认加速路径**。性能最好，但错误信息粗糙，且回调式难以做严格的资源配额 |
| `h11` | 纯 Python | sans-IO 状态机 | **默认兜底 + 测试基准**。可完整控制 buffer 与配额，错误分类精确 |
| `h2` | 纯 Python | sans-IO | v2 里程碑使用 |
| `uvloop` | C (libuv) | 替换 loop | 可选加速，不作为依赖 |

设计决策：**核心是 sans-IO 的 `HTTPParser` 抽象**，`httptools` 与 `h11` 是两个实现，可在配置中切换；默认按"装了 httptools 就用，否则 h11"自动选择，并允许强制指定（便于排障与一致性测试）。

---

## 4. 关键机制的先例与教训

### 4.1 Worker 心跳：为什么不能用文件

Gunicorn 的 `WorkerTmp` 每 `timeout/2` 秒 `os.utime()` 一次临时文件，Master 用 `os.stat().st_mtime` 判断。踩过的坑在社区里有大量记录：容器 tmpfs 的 mtime 粒度、`/tmp` 被清理、NFS、以及"心跳线程活着但业务线程全卡死"的误判。

**本项目的方案**：每个 worker 在 fork 时继承一条 `os.pipe()` 的写端，Master 持有读端并注册到 selector。
- worker 每 `heartbeat_interval` 写 8 字节：`[u32 seq][u8 state][u8 load_pct][u16 reserved]`。
- 管道**非阻塞**；写失败（EAGAIN，说明 Master 没在读）直接跳过并计数，绝不阻塞事件循环。
- Master 读到数据即更新 `last_seen`，并根据 `state` 位区分 `BOOTING / READY / DRAINING`。
- 管道满/断（EPIPE）说明 Master 已死或 worker 异常 —— 双向探测。

**优点**：无文件系统依赖、可携带状态、Master 侧零 `stat`、跨平台（Windows 用匿名管道，语义一致）。

### 4.2 accept 惊群与 SO_REUSEPORT

- **共享 socket + 多进程 accept**：Linux 上所有 worker 的 epoll 都监听同一个 fd，新连接到达会唤醒全部（thundering herd）。asyncio 不暴露 `EPOLLEXCLUSIVE`，无法从 Python 层精细控制。实践中由于 accept 后立即 EAGAIN，损失可接受，但在高连接率（>50k/s）下会明显。
- **SO_REUSEPORT**：每个 worker 独立 bind 同一地址，内核做哈希分流，**彻底消除惊群**。代价：
  - 分流不均（哈希碰撞、长短连接混合时方差大）；
  - 优雅退出时，worker 必须**关闭自己的监听 socket**，否则新连接继续被投递到正在排空的进程；
  - 连接迁移能力丧失（无法把积压连接转给空闲 worker）；
  - Windows 没有等价物（`SO_REUSE_UNICASTPORT` 语义不同）。
- **决策**：默认 `shared`（简单、可控、跨平台），提供 `reuseport` 策略供高吞吐场景；两者通过同一个 `Listener` 抽象暴露，上层无感。

### 4.3 fork 安全性（2026 年必须正视）

- Python 3.12 起，**多线程进程中调用 `os.fork()` 会发 `DeprecationWarning`**（CPython 能检测到线程数 > 1）。
- Python 3.14 起，Linux 上 `multiprocessing` 的**默认 start method 从 `fork` 改为 `forkserver`**。
- 根本原因：`fork()` 只复制调用线程，其他线程持有的锁（malloc arena 锁、logging 锁、import 锁）在子进程里是"已加锁但无人解锁"的状态 → 子进程随机死锁。

**对本项目的直接约束（架构级，不是编码规范）**：

1. **Master 进程必须单线程**。任何后台线程（文件监听、日志 flush、指标上报）都不允许存在于 Master。
   → 文件监听用 inotify fd 直接注册到 Master 的 selector；macOS 用 kqueue；实在不行用**独立子进程**而不是线程。
2. 必须在 `os.register_at_fork(after_in_child=...)` 里重置：日志锁、随机数状态、Master 继承来的 selector/pipe、`os.urandom` 缓存、以及 `asyncio` 相关的一切。
3. 子进程第一件事是**关闭 Master 的所有 fd 白名单之外的东西**（self-pipe、inotify fd、其他 worker 的管道），只保留：监听 socket、自己的心跳管道、控制管道、stdout/stderr。
4. `--preload` 时，应用在 Master 里 import；这意味着**应用代码可能在 import 期起线程**（比如某些 APM agent、grpc、boto3）。必须提供 `--preload-strict` 检测：fork 前 `threading.active_count() > 1` 则告警并降级为不 preload。

### 4.4 孤儿 worker

如果 Master 被 `SIGKILL`，worker 会继续持有监听端口并对外服务，导致"重启后端口被占"或"新旧两套 worker 同时服务"。Gunicorn 靠 worker 检测 `getppid() == 1` 自杀（部分版本）。更可靠的是：

- Linux：`prctl(PR_SET_PDEATHSIG, SIGTERM)`，并在 fork 后立刻检查 `getppid()` 是否仍等于预期 master pid（**必须在 prctl 之后、且在 fork 与 prctl 之间存在竞态窗口**）。
- macOS/BSD：`kqueue` 的 `EVFILT_PROC + NOTE_EXIT` 监听父进程。
- 兜底：worker 每次心跳时检查 `os.getppid()`，连续两次不等于 master pid 则自杀。

### 4.5 多进程指标聚合：prometheus_client 的教训

`prometheus_client` 的 multiprocess 模式要求设置 `PROMETHEUS_MULTIPROC_DIR`，每个进程往目录里写 mmap 文件，collector 在抓取时把同类文件相加。已知问题：

1. **必须**在进程启动前设置环境变量，且目录必须清空 —— 否则残留文件导致指标翻倍。
2. `Gauge` 需要显式指定 `multiprocess_mode`（`all/liveall/min/max/livesum/livesum` 等），语义极易搞错；`livesum` 需要调用 `mark_process_dead()`，否则死进程的 gauge 永远残留。
3. **Counter 无法处理"进程重启后归零"**：新进程从 0 开始，抓取侧看到 `rate()` 出现负值/尖峰，必须靠 `increase()` 的 reset 检测兜底。
4. 文件句柄与 inode 在大量 worker 反复重启后会累积。
5. 不支持 exemplars、不支持 native histogram。

**本项目的方案**：不依赖 `prometheus_client` 的存储层，自己实现「**分片 + 快照 + 退役累加**」模型（详见架构文档 §14）。核心是解决 #3：Master 为每个 `(worker_id, generation)` 维护 `retired_totals`，worker 正常退出时把它的最终绝对值并入退役池，新 worker 的绝对值从 0 起算 —— 导出的 counter = `retired + Σ(live)`，**永远单调递增**。

### 4.6 热重载的两种语义（经常被混为一谈）

| | 代码热重载（dev） | 配置热重载（prod） |
|---|---|---|
| 触发 | 文件变更 | `SIGHUP` / 文件变更 |
| 行为 | 全量重启 worker（新代码必须重新 import） | 大部分参数原地生效，少数需滚动重启 worker |
| 风险 | 低（开发环境） | 高（错配会导致容量骤降或全体 502） |
| 关键设计 | 防抖、忽略 `__pycache__`、重启风暴抑制 | **变更分级 + 滚动替换 + 校验失败回滚** |

Gunicorn 的 `SIGHUP` 是"重读配置 + 全部 worker 重新 spawn"（`self.spawn_worker()` 循环），过程中**不保证容量**（先杀后起，有一段所有 worker 都是新的、还没 ready 的窗口）。Uvicorn 的 `SIGHUP` 是"逐个替换，先起后杀"。后者是正确的方向，本项目采用并强化为**带 surge 上限与健康门禁的滚动替换**。

---

## 5. 市场空位与差异化定位

### 5.1 现有组合的能力矩阵

| 能力 | Gunicorn | Uvicorn | Hypercorn | Granian | **Keel（目标）** |
|---|---|---|---|---|---|
| WSGI | ✅ 原生 | ❌ | ⚠️ 中间件 | ✅ | ✅ 原生 |
| ASGI | ⚠️ 外挂 worker | ✅ 原生 | ✅ | ✅ | ✅ 原生 |
| 纯 Python | ✅ | ✅ | ✅ | ❌ Rust | ✅ |
| Windows | ⚠️ 部分 | ✅ | ✅ | ❌ | ✅（spawn 模式） |
| 内建多进程监督 | ✅ 成熟 | ⚠️ 后补 | ❌ | ✅ | ✅ |
| Worker 心跳/假死检测 | ⚠️ 文件 mtime | ⚠️ 管道 | ❌ | ✅ | ✅ 管道 + 状态位 |
| 配置热重载（不重启进程） | ❌ 全量重启 | ❌ | ❌ | ⚠️ | ✅ 分级热更新 |
| 优雅退出（协程级） | ⚠️ 信号级 | ✅ | ✅ | ✅ | ✅ 分阶段预算 |
| 内建 Prometheus 指标 | ❌ | ❌ | ❌ | ✅ 固定集 | ✅ 可扩展 + 正确聚合 |
| 连接级指标（accept 队列/复用率） | ❌ | ❌ | ❌ | ⚠️ | ✅ |
| OTel 追踪 | ❌ | ❌ | ❌ | ❌ | ✅ |
| HTTP/2 | ❌ | ❌ | ✅ | ✅ | 🔜 M3 |

### 5.2 目标用户（按痛感排序）

1. **Django（WSGI）+ FastAPI（ASGI）共存的组织**：现在必须维护两套部署配置、两套监控埋点、两套优雅退出参数。
2. **不想在应用里塞 `prometheus_client` 的团队**：尤其是不想让业务代码感知"指标"这件事，且需要连接级/进程级指标。
3. **K8s 上被终止期问题折磨的团队**：`SIGTERM` 后请求被截断、readiness 与 drain 不同步、`terminationGracePeriodSeconds` 与 `graceful_timeout` 打架。
4. **受监管/受限环境**：不能引入 Rust 二进制、需要审计全部代码路径。

### 5.3 一句话定位

> **Keel 是唯一一个把"双协议 + 进程监督 + 原生可观测性"做进同一个纯 Python 进程模型里的服务器。**

---

## 6. 风险登记（Top 8）

| # | 风险 | 影响 | 缓解 |
|---|---|---|---|
| R1 | WSGI 同步应用的线程池成为瓶颈，吞吐不如 gthread | 高 | 提供 `threads` 参数 + 线程池饱和度指标 + 可选 gevent/eventlet 适配层（M4） |
| R2 | 纯 Python 解析性能不如 httptools 直连 | 中 | 默认走 httptools；h11 仅作兜底；基准门槛定为 uvicorn 的 85% |
| R3 | Master 单线程成为控制面瓶颈（100+ worker） | 中 | tick 合并、批量 `waitpid`、指标走 mmap 旁路；上限先定 64 worker |
| R4 | 热重载期间的容量抖动导致 5xx | 高 | surge + 健康门禁 + 最小可用副本数 + 失败自动回滚 |
| R5 | 跨平台（Windows spawn）语义差异导致行为不一致 | 中 | 统一 `WorkerChannel` 抽象；Windows 用 `socket.share` + 命名管道；CI 覆盖 |
| R6 | 指标高基数打爆内存 | 高 | route 模板归一 + label 白名单 + 基数预算 + 超限降级为 `__other__` |
| R7 | fork 与用户应用线程冲突 | 高 | Master 强制单线程 + `register_at_fork` + preload 线程检测 |
| R8 | 与现有生态（`uvicorn-worker`、ASGI 中间件）不兼容 | 中 | 严格实现规范；提供 conformance 测试套件；不发明私有 scope 字段 |

---

## 7. 参考资料

- PEP 3333 — Python Web Server Gateway Interface v1.0.1
- ASGI Specification 3.0（`asgi.readthedocs.io`），HTTP & Lifespan 章节
- Gunicorn `arbiter.py` / `workers/base.py`（信号队列、`reap_workers`、`murder_workers`、`WORKER_BOOT_ERROR=3`）
- Uvicorn 0.30.0 release notes（multiprocess manager、`uvicorn.workers` 弃用）；Uvicorn Deployment 文档（spawn、SIGHUP、exit code 3）
- Hypercorn 源码 `hypercorn/protocol/`、`hypercorn/middleware/wsgi.py`
- Granian 文档与 benchmark（Rust/Tokio/Hyper、RSGI、workers×runtime-threads）
- `prometheus_client` multiprocess 模式文档与其 issue 区（gauge 语义、死进程清理）
- CPython 文档：`os.fork()` 的多线程弃用告警（3.12）、`multiprocessing` 默认 start method 变更（3.14）
- OpenMetrics 1.0 规范（exemplars、native histograms）
