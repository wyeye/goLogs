# SDK 设计

目标：业务代码改动最小；**绝不影响业务**（不阻塞、不抛未捕获异常、不撑爆内存）。各语言（Go / Java / Python / Node.js）行为一致，协议见 [protocol.md](protocol.md)。

## 1. 共同行为规范

### 1.1 管线

```
日志框架 Handler/Appender → 级别过滤 → 采集字段(trace/span/caller/error) → 脱敏 → 有界队列 → 批处理线程 → gzip → HTTP 发送 → 重试
```

### 1.2 配置项（环境变量与各语言配置同名映射）

| 配置 | 环境变量 | 默认 | 说明 |
|---|---|---|---|
| endpoint | `GOLOG_ENDPOINT` | 必填 | Collector 地址，如 `https://logs.example.com` |
| api_key | `GOLOG_API_KEY` | 必填 | 写入 Key |
| service | `GOLOG_SERVICE` | 必填 | 服务名（`[A-Za-z0-9._-]{1,128}`，不得为 `.` 或 `..`） |
| instance | `GOLOG_INSTANCE` | 主机名 | 实例名 |
| env / version | `GOLOG_ENV` / `GOLOG_VERSION` | 空 | 环境、版本 |
| min_level | `GOLOG_MIN_LEVEL` | `INFO` | 低于该级别不上报 |
| batch_max_records | `GOLOG_BATCH_MAX_RECORDS` | 500 | 每批条数 |
| batch_max_bytes | `GOLOG_BATCH_MAX_BYTES` | 1 MiB | 每批未压缩字节 |
| flush_interval | `GOLOG_FLUSH_INTERVAL` | 1s | 定时刷新 |
| queue_size | `GOLOG_QUEUE_SIZE` | 10000 | 队列容量（条） |
| compress | `GOLOG_COMPRESS` | `gzip` | `gzip`/`none` |
| timeout | `GOLOG_TIMEOUT` | 5s | 单次 HTTP 超时 |
| max_retries / max_retry_age | `GOLOG_MAX_RETRIES` / `GOLOG_MAX_RETRY_AGE` | 5 / 2min | 超过则丢弃该批 |
| trace_sample_ratio | `GOLOG_TRACE_SAMPLE_RATIO` | 1.0（建议生产 0.1） | 头部采样比例 |
| always_report_error_spans | `GOLOG_ALWAYS_REPORT_ERROR_SPANS` | true | 错误 span 即使未采样也上报 |
| mask_keys | `GOLOG_MASK_KEYS` | `password,passwd,secret,token,authorization,card` | 字段名脱敏（不区分大小写，值替换为 `***`） |
| enabled | `GOLOG_ENABLED` | true | 总开关（出现问题可远程置 false 重启） |

### 1.3 队列与丢弃策略

- 有界队列，入队**非阻塞**（无锁或短临界区）。
- 队列满：
  - `DEBUG/INFO`：直接丢弃并计数；
  - `WARN` 及以上：可使用额外 10% 预留容量；仍满则丢弃并计数；
- 丢弃计数通过自监控日志周期性输出（每 60s，使用 stderr，避免回路），并以 `fields.dropped` 附在下一批的一条 WARN 日志中。

### 1.4 发送与重试

- 单个批处理线程（Go 为 goroutine）顺序发送；失败的批留在重试序列（有界）。
- 退避：`200ms × 2^n`，抖动 ±20%，封顶 30s；遵循 `Retry-After`（同样封顶 30s）。
- 状态码处理见 [protocol.md](protocol.md) §4.2：400/401/403 丢批不重试；408/429/5xx/网络错误重试；其他 4xx（404/405/415/422 等）视为拒绝，丢批不重试；413 拆半。
- 重试窗口：若 `now + 退避（含 Retry-After）` 超过 `created + max_retry_age`，立即丢弃该批（不再做无用的等待）。
- 超过 `max_retries` 或批龄超过 `max_retry_age` → 丢弃并计数。
- 内存上限：队列 + 重试序列的总字节数不超过 `queue_size × 平均条大小 × 2`，超限丢最旧的重试批。
- v1 **不做磁盘溢写**；如需“Collector 长时间不可用也不丢”，后续版本增加可选本地 spill 文件。

### 1.5 生命周期

- 提供 `Flush(timeout)` 与 `Close(timeout)`：停止接收新日志，尽力发送队列内剩余数据，超时即放弃。
- `Flush(timeout)` 以“调用时已入队的记录至少被尝试一次”为完成条件，不要求重试成功；超时后撤销该排空请求，不再因它的存在强制重试。
- 运行时关停钩子自动注册（Go：由使用者 `defer Close()`；Java：JVM shutdown hook + Spring `DisposableBean`；Python：`atexit`）。
- 进程崩溃时队列内数据会丢失（已接受的取舍）。

### 1.6 Trace 上下文

- 生成：`trace_id` 128 位随机，`span_id` 64 位随机（均非全零）。
- 传播：W3C `traceparent`（[protocol.md](protocol.md) §7）；`tracestate` 原样透传（不解析、不修改）。
- 日志自动携带当前 `trace_id/span_id`；日志框架 MDC/context 键名固定为 `trace_id`、`span_id`，便于用户的本地日志格式也输出它们。
- 单调时钟计算 `duration_us`，墙钟记录 `start_us`。

### 1.7 caller 与错误

- `caller`：`文件:行号`（Go）、`类.方法:行号`/`文件:行号`（Java）、`文件:行号`（Python）。获取调用栈有开销：默认对 `WARN+` 开启，`INFO` 以下默认关闭，可配置 `capture_caller`。
- 异常：`error.type`、`error.message`、`error.stack`（`error.message`/`error.stack` 截断到 32KiB，`error.type` 截断到 255 字节）。Java 对 cause 链完整输出，Python 使用 `traceback.format_exception`。

### 1.8 自监控

暴露计数：`enqueued, dropped_queue, dropped_retry, dropped_rejected, internal_errors, sent_batches, sent_records, retry_count, last_error`。Go 提供 `Stats()`，Java 提供 Micrometer 绑定（可选）与 JMX，Python 提供 `golog.stats()`。

`internal_errors` 统计 SDK 自身编码/内部错误（例如无法序列化的字段），与队列满导致的 `dropped_queue` 分开，便于判断是采集端过载还是 SDK 缺陷。

### 1.9 协议一致性测试

`sdk/testdata/protocol/*.json` 为统一用例（期望的请求体），四种语言 SDK（Go / Java / Python / Node.js）的单测都以其为基准，保证字段、级别映射、时间单位一致。

### 1.10 HTTP 语义属性与中间件边界

- SERVER/CLIENT span 统一记录 `http.method`、`http.target`、`http.route`（有路由模板时）、`http.status_code`（协议约定见 [protocol.md](protocol.md) §3）。
- 出站 `CLIENT` span 还必须记录 `net.peer.name`（仅主机名：小写、无 userinfo/端口/路径/query，IPv6 不带方括号）与显式端口 `net.peer.port`（int，URL 未写端口时省略），控制台据此展示“下游 X 未上报”。显式 `peer.service` 覆盖约定：调用方设置后原样保留，SDK 不做推断、不覆盖；Go 为 `WrapTransport(..., WithPeerService(name))`，Python 出站适配器的 `instrument(peer_service=...)` / `trace_config(peer_service=...)`，Java starter 出站组件接受可选 `peerService`，其余场景由用户在自建 span 上手动 `setAttribute("peer.service", ...)`。
- `http.target` **只记录请求路径**（如 `/orders/12345`），**绝不记录 query string**：query 常带 `token`/`api_key`/`password` 与个人信息，而且该值会随 span 持久化、也会进 panic 日志。Go `net/http` 中间件、Go `WrapTransport`（httpclient）、Java servlet Filter 与 Python 的 wsgi/flask/django/starlette/aiohttp/requests/httpx 适配器行为一致（R3-003）；区分查询参数请用 `http.route` 或业务字段，不要放回 target。
- **传输异常文本也要脱敏**（R3-003b）：`error.message`/`status_message` 在 Go/Python/Java SDK 写入前都会剔除 URL 的 query、fragment 与 userinfo password（例如 Go `*url.Error` 的 `Get "http://h/p?token=…"`、requests 的 `Max retries exceeded with url: /p?token=…`）；保留异常类型与包装的 cause，只对消息做 URL 清理。
- Go 中间件的 panic 边界：普通 panic 记 ERROR span + 堆栈日志，并按配置决定是否写 500 后恢复；`http.ErrAbortHandler` 是 net/http 的“静默中止响应”约定（客户端断开/超时/主动中止），中间件**只结束 span 并原样再 panic**，不写 500、不记错误（R3-007）。中止时只有当响应头确实已写出（`rw.wroteHeader`）才记录 `http.status_code`：writer 的默认状态是 200，未写任何内容就中止不应伪造状态码。

## 2. Go SDK（`github.com/wyeye/goLogs/sdk/go`）

```go
cl, err := golog.New(golog.Config{
    Endpoint: "https://logs.example.com", APIKey: os.Getenv("GOLOG_API_KEY"),
    Service: "order-svc", Env: "prod", Version: "1.4.2",
})
if err != nil { /* 仅配置错误才返回；运行期不返回错误 */ }
defer cl.Close(5 * time.Second)

slog.SetDefault(slog.New(cl.Handler()))             // 兼容 log/slog
ctx, span := golog.StartSpan(ctx, "createOrder")    // 新建子 span
defer span.End()
slog.ErrorContext(ctx, "create order failed", "err", err, "order_id", id)   // 自动带 trace_id/span_id
```

- `Handler()` 实现 `slog.Handler`；`WithAttrs/WithGroup` 正确处理；`ctx` 来自 `*Context` 方法时附带 trace。
- 中间件：`golog/middleware/nethttp`（服务端提取 `traceparent`、创建 SERVER span、回写 `X-Trace-Id`、捕获 panic 记录为 ERROR span；`http.target` 仅路径、`http.ErrAbortHandler` 原样再 panic，见 §1.10）；`golog/middleware/gin`（独立 Go module `github.com/wyeye/goLogs/sdk/go/middleware/gin`，包名 `gologgin`，路由名取 `c.FullPath()`，未匹配路由统一记为 `unmatched`，避免核心模块引入 gin 依赖）；路由名低基数依赖 `http.Request.Pattern`（Go 1.23+），因此 `sdk/go` 模块要求 `go 1.23`，非 `ServeMux` 路由须用 `WithRouteFunc`；客户端 `golog.WrapTransport(http.RoundTripper)` 注入 `traceparent` 并创建 CLIENT span。
- 无第三方依赖（仅标准库），以便业务引入无冲突。

## 3. Java SDK（Maven 多模块，包名 `cn.wyeye.golog`，groupId `io.github.wyeye`）

| 模块 | 内容 | 依赖 |
|---|---|---|
| `golog-core` | 模型、有界队列、批处理、HTTP 传输（`HttpURLConnection`/JDK11 `HttpClient` 自适应）、重试、TraceContext、Span、自带轻量 JSON 序列化 | 无（零第三方，避免冲突） |
| `golog-logback` | `GologAppender`：读 MDC `trace_id/span_id`、采集 caller/异常 | logback-classic（provided） |
| `golog-log4j2` | Log4j2 `Appender` 插件 | log4j-core（provided） |
| `golog-log4j1` | log4j 1.2 传统 `Appender`（仅用 1.2.11 起就有的 API，读 MDC、采集 caller/异常） | log4j 1.x（provided） |
| `golog-servlet-javax` / `golog-servlet-jakarta` | `Filter`：提取/生成 `traceparent`，写 MDC，创建 SERVER span，响应头 `X-Trace-Id`，异常记录；**覆盖传统 Spring MVC（web.xml/注册 Filter）** | servlet-api（provided） |
| `golog-all` | 单 jar（core + logback/log4j2/log4j1 appender + javax filter，仅含自有类）；供拷贝 jar 到 `WEB-INF/lib` 的传统部署、以及非 Boot / Boot 1.x 的 Maven 项目作为唯一依赖使用（发布 POM 去传递依赖） | 无（日志后端/servlet API 由应用提供） |
| `golog-spring-boot2-starter` / `golog-spring-boot3-starter` | 自动配置（`golog.*` 属性）、自动注册 Filter、`RestTemplate`/`WebClient`/`Feign`/`OkHttp` 出站拦截、`@Traced` 注解（AOP）、`DisposableBean` 关停 flush | Spring Boot（provided） |
| `golog-otel-bridge`（可选，**未实现**，当前无计划） | 直接使用 OTel Agent 时无需此模块；仅用于自研 Span API 与 OTel 并存的场景 | — |

- 字节码目标 **Java 8**（兼容 JDK 8/11/17/21）；Boot 2.x（`javax.servlet`，JDK8+）与 Boot 3.x（`jakarta.servlet`，JDK17+，字节码 17）分别发布模块（`*-javax`/`*-boot2-*` 与 `*-jakarta`/`*-boot3-*`）。全部模块用 JDK17 编译，Java 8 目标使用 `--release 8`，并在 JDK8 上跑 Java 8 模块的测试。
- 非 Spring 项目：只依赖 `golog-core` + `golog-logback` + `golog-servlet-*`，在 `logback.xml` 配置 Appender，Filter 在 `web.xml` 注册；只有 log4j 1.x 的老系统用 `golog-log4j1`，`log4j.properties` 原样保留、只追加一个 appender。
- **零代码方案**：OpenTelemetry Java Agent + OTLP 导出到 Collector（[protocol.md](protocol.md) §8），推荐作为 Spring 应用的首选接入路径；自研 Starter 用于需要精简依赖或统一日志格式的场景。
- 依赖冲突：`core` 不引入第三方；如后续引入，使用 shade + relocate。

`logback.xml` 示例：

```xml
<appender name="GOLOG" class="cn.wyeye.golog.logback.GologAppender">
  <endpoint>${GOLOG_ENDPOINT}</endpoint>
  <apiKey>${GOLOG_API_KEY}</apiKey>
  <service>order-svc</service>
  <minLevel>INFO</minLevel>
</appender>
<root level="INFO"><appender-ref ref="GOLOG"/></root>
```

Spring Boot 示例：

```yaml
golog:
  endpoint: ${GOLOG_ENDPOINT}
  api-key: ${GOLOG_API_KEY}
  service: order-svc
  trace-sample-ratio: 0.1
```

## 4. Python SDK（包 `golog`，Python ≥3.8，适配 Flask / Django / FastAPI）

```python
import golog, logging

golog.init(endpoint="https://logs.example.com", api_key="...", service="order-svc")
logging.getLogger().addHandler(golog.Handler(level=logging.INFO))

with golog.start_span("create_order"):
    logging.getLogger(__name__).error("create order failed", exc_info=True, extra={"order_id": 1})
```

- `golog.Handler`（`logging.Handler`）：后台线程批量上报；通过 `logging.Filter` 注入 `trace_id/span_id`；`extra` 字典进入 `fields`。
- 上下文使用 `contextvars`（兼容 asyncio、线程）；跨线程池需 `contextvars.copy_context()`（提供 `golog.wrap_executor`）。
- 框架适配：Flask（`before/after_request` 扩展）、Django（中间件）、FastAPI/Starlette（ASGI 中间件）；出站：`requests` Adapter、`httpx` Transport/Hook、`aiohttp` TraceConfig。
- 多进程（gunicorn/uvicorn workers）：每个进程独立初始化 `init()`（建议在 worker 启动钩子，避免 fork 前后线程失效）；`instance` 默认 `主机名-pid`。SDK 也注册了 `os.register_at_fork` 钩子：fork 后在子进程重建锁、ULID 随机状态与发送线程，父进程持有的锁不会导致子进程死锁，同一毫秒 fork 的多个 worker 也不会产生重复的 `batch_id`。
- 依赖：纯标准库实现（`urllib`/`http.client` + `gzip`），httpx/requests 适配为可选 extras。

## 5. 版本与发布

- 每个 SDK 独立语义化版本；文档注明兼容的协议版本；
- 发布渠道：Go 通过 GitHub Tag 与 `proxy.golang.org`（`sdk/go/vX.Y.Z`；gin 适配为独立 module，tag 为 `sdk/go/middleware/gin/vX.Y.Z`，打 tag 前须把其 `require .../sdk/go` 固定到已发布的 `sdk/go` 版本）；Java 发布到 Maven Central（Sonatype Central Portal）；Python 发布到 PyPI（`golog-sdk`，Trusted Publishing OIDC）；Node.js 发布到 GitHub Packages（`@wyeye/golog-sdk`，可选 npmjs）。自动化发布与前置配置见 [release.md](release.md)；
- 变更需通过协议一致性测试（§1.9）与跨语言 demo（`examples/`）。
