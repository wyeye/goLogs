# 上报协议 v1

语言无关的发布语言（Published Language）。Go/Java/Python/Node.js SDK 都是该协议的客户端；Collector 另兼容 OTLP/HTTP（§8）。

## 1. 传输

| 项 | 约定 |
|---|---|
| 协议 | HTTP/1.1 或 HTTP/2，生产经 TLS |
| 日志端点 | `POST /api/v1/ingest/logs` |
| Span 端点 | `POST /api/v1/ingest/spans` |
| 鉴权 | `Authorization: Bearer gl_<env>_<random>`；Key 形如 `gl_<env>_<32 位 base62>`，`env` 为 1~8 位 `[a-z0-9]`（§4.3） |
| 内容类型 | `Content-Type: application/json; charset=utf-8` |
| 压缩 | 可选 `Content-Encoding: gzip`（推荐） |
| 幂等提示 | `X-Golog-Batch-Id: <batch_id>`（与 body 中 `batch_id` 一致） |
| 协议版本 | body 中 `v: 1`；不兼容变更升 `v`，Collector 可同时支持多个版本 |

> 部署在子路径下时（`http.base_path`），端点路径与 SDK 的 `endpoint` 都带该前缀，例如
> `https://xxx/gologs/api/v1/ingest/logs`（SDK 配 `endpoint: https://xxx/gologs`）。
> 见 [operations.md](operations.md) §2.4。

### 1.1 大小限制

| 项 | 上限 | 超限行为 |
|---|---|---|
| 压缩后请求体 | 4 MiB | `413`，SDK 应拆批重试 |
| 解压后请求体 | 16 MiB | `413`（防压缩炸弹，边解压边计数） |
| 每批记录数 | 5000 | `413`（SDK 拆批重试） |
| `msg` | 32 KiB | 截断，置 `flags.truncated` |
| `error.type` | 255 字节 | 截断，置 `flags.truncated` |
| `error.message` | 32 KiB | 截断，置 `flags.truncated` |
| `error.stack` | 32 KiB | 截断，置 `flags.truncated` |
| `fields` 键数 | 64 | 多余丢弃 |
| `fields` 序列化总长 | 16 KiB | 多余丢弃，置 `flags.truncated` |
| `fields` 键名 | 64 字符 | 超长丢弃该字段 |

## 2. 日志批

```json
{
  "v": 1,
  "batch_id": "01J5Z8Y3W4E9Q2K7M6N1V0XABC",
  "resource": {
    "service": "order-svc",
    "instance": "order-svc-7d9f-xk2lp",
    "version": "1.4.2",
    "env": "prod",
    "host": "node-17",
    "lang": "java",
    "sdk": "golog-java/0.1.0"
  },
  "logs": [
    {
      "ts_us": 1735689600123456,
      "level": "ERROR",
      "msg": "create order failed",
      "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
      "span_id": "00f067aa0ba902b7",
      "logger": "com.acme.order.OrderService",
      "thread": "http-nio-8080-exec-3",
      "caller": "OrderService.java:142",
      "fields": { "order_id": 10086, "user": "u-1" },
      "error": {
        "type": "java.sql.SQLTimeoutException",
        "message": "query timed out",
        "stack": "java.sql.SQLTimeoutException: ...\n\tat ..."
      }
    }
  ]
}
```

### 2.1 `resource`（对整批生效）

| 字段 | 必填 | 说明 |
|---|---|---|
| `service` | 是 | 1~128 字节，`[A-Za-z0-9._-]`；服务名大小写敏感；不得为 `.` 或 `..`（它们是对象存储路径保留段） |
| `instance` | 是 | 1~128 字符；建议 `主机名/Pod 名`（进程重启可变） |
| `version` | 否 | 应用版本 |
| `env` | 否 | 环境标签，如 `prod`/`test` |
| `host` | 否 | 主机名 |
| `lang` | 否 | `go`/`java`/`python`/`node`/`other`（服务端只做长度截断，不校验取值） |
| `sdk` | 否 | `<名称>/<版本>` |

### 2.2 `logs[]`

| 字段 | 必填 | 类型 | 说明 |
|---|---|---|---|
| `ts_us` | 是 | int64 | 事件时间，UTC epoch 微秒 |
| `level` | 是 | string | `DEBUG`/`INFO`/`WARN`/`ERROR`/`FATAL`（大小写不敏感；`TRACE` 视为 `DEBUG`） |
| `msg` | 是 | string | 日志正文，可空串 |
| `trace_id` | 否 | string | 32 位小写十六进制 |
| `span_id` | 否 | string | 16 位小写十六进制；有 `span_id` 必须有 `trace_id` |
| `logger` | 否 | string | 记录器名/包名，≤255 |
| `thread` | 否 | string | 线程/协程名，≤128 |
| `caller` | 否 | string | `文件:行号` 或 `类.方法:行号`，≤255 |
| `fields` | 否 | object | 扁平键值，值为 string/number/bool/null；嵌套值序列化为 JSON 字符串 |
| `error` | 否 | object | `type`、`message`、`stack`（均可选，三者至少一个） |

### 2.3 级别映射

| 级别 | 序号 | logback / log4j2 | Python `logging` | Go `slog` |
|---|---|---|---|---|
| DEBUG | 10 | TRACE, DEBUG | DEBUG(10) 及以下 | Level ≤ -1 (Debug) |
| INFO | 20 | INFO | INFO(20) | Info(0) |
| WARN | 30 | WARN | WARNING(30) | Warn(4) |
| ERROR | 40 | ERROR | ERROR(40) | Error(8) |
| FATAL | 50 | （log4j2 FATAL） | CRITICAL(50) | ≥ 12 |

## 3. Span 批

```json
{
  "v": 1,
  "batch_id": "01J5Z8Y3W4E9Q2K7M6N1V0XABD",
  "resource": { "service": "order-svc", "instance": "order-svc-7d9f-xk2lp" },
  "spans": [
    {
      "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
      "span_id": "00f067aa0ba902b7",
      "parent_span_id": "",
      "name": "POST /orders",
      "kind": "SERVER",
      "start_us": 1735689600100000,
      "duration_us": 53456,
      "status": "ERROR",
      "status_message": "SQLTimeoutException",
      "attrs": { "http.method": "POST", "http.status_code": 500 }
    }
  ]
}
```

| 字段 | 必填 | 说明 |
|---|---|---|
| `trace_id` / `span_id` | 是 | 格式同上 |
| `parent_span_id` | 否 | 空或省略表示根 span |
| `name` | 是 | ≤255，建议低基数（路由模板而非具体路径） |
| `kind` | 否 | `INTERNAL`(默认)/`SERVER`/`CLIENT`/`PRODUCER`/`CONSUMER` |
| `start_us` | 是 | 开始时间 µs |
| `duration_us` | 是 | ≥0；SDK 使用单调时钟计算 |
| `status` | 否 | `UNSET`(默认)/`OK`/`ERROR` |
| `status_message` | 否 | ≤512 |
| `attrs` | 否 | 同 `fields`，限额同 §1.1 |

`(trace_id, span_id)` 唯一；重复上报以先到者为准（幂等）。

HTTP 语义属性（约定，SDK 与 Collector 共同遵守）：

| 属性 | 取值 |
|---|---|
| `http.method` | 大写方法名 |
| `http.target` | **仅请求路径**（如 `/orders/12345`），**不含 query string**——query 常带 `token`/`password`/个人信息，且该值会随 span 持久化 |
| `http.route` | 低基数路由模板（如 `/orders/{id}`），有则记录 |
| `http.status_code` | 响应状态码 |
| `net.peer.name` | 出站 `CLIENT` span 记录被调用的**远端主机名**：仅主机名（不含 userinfo、端口、路径、query），小写；IPv6 字面量不带方括号（如 `2001:db8::1`）。用于控制台提示“下游 X 未上报” |
| `net.peer.port` | 只有 URL 显式带端口时才记录，值为整数（如 `8443`）；缺省端口不推断 |
| `peer.service` | 调用方显式给出的下游**逻辑服务名**。SDK 不自动推断；显式设置后原样保留、不被覆盖（Go `WrapTransport` 用 `WithPeerService`，Python 出站适配器用 `peer_service` 参数，Java starter 的出站组件接受可选 `peerService`；否则由用户在自建 span 上 `setAttribute`）。控制台可用它替代 `net.peer.name` 展示 |

`net.peer.name`/`net.peer.port` 只从请求 URL 的 authority 派生，**不改变** `http.target` 与传输异常文本的脱敏规则：query、fragment、userinfo 口令依旧绝不进入 span。没有可用主机名（例如相对 URL）时省略这两个属性。

传输异常写入 `error.message`/`status_message` 前，SDK 必须剔除其中 URL 的 query string、fragment 与 userinfo 口令（R3-003b）：`*url.Error`、requests 的 `Max retries exceeded with url: /p?token=…` 等文本不得把凭据带进 span。

## 4. 响应

### 4.1 `202 Accepted`

```json
{ "accepted": 498, "dropped": 0, "rejected": [ { "index": 12, "reason": "invalid_level" } ] }
```

- `accepted`：已写入持久缓冲的条数；
- `dropped`：因采样规则被主动丢弃的条数（不是错误）；
- `rejected`：校验失败的条目（下标 + 原因），**SDK 不得重试这些条目**。
- 单条非法不影响整批；整批不合法（JSON 错误、缺 `resource`）返回 `400`。

### 4.2 错误响应

| 状态码 | 含义 | SDK 行为 |
|---|---|---|
| 400 | 整批格式非法 | 丢弃该批，自监控计数，不重试 |
| 401 | Key 无效/过期/吊销（含格式不符合 `gl_<env>_<32 base62>` 的 Key：格式预检即拒绝，不查库） | 丢弃该批并计数；发送线程暂停 30s 后再继续（避免打爆鉴权） |
| 403 | 应用被禁用 | 同 401：丢弃该批并暂停发送线程 30s |
| 413 | 体积/条数超限 | 拆半重试；单条仍超限则丢弃 |
| 429 | 限流/配额/背压/鉴权卸载 | 按 `Retry-After`（秒）退避重试，延迟封顶 30s；响应头 `X-Golog-Reason: rate\|quota\|backpressure` |
| 408 | 请求超时 | 指数退避重试 |
| 5xx / 网络错误 | 服务端故障 | 指数退避重试 |
| 其他 4xx | 请求/路由错误（如 404/405/415/422） | 丢批，自监控计数，不重试 |

错误体：`{"error":{"code":"INVALID_JSON","message":"..."}}`。

`413` 的 `code`：请求体/条数超限为 `PAYLOAD_TOO_LARGE`/`BATCH_TOO_LARGE`；单条记录在截断 `msg`/`error.*`/`fields` 之后仍无法装入一个 4 MiB 缓冲条目时为 `BATCH_TOO_LARGE`，属于**不可重试**（整批重发永远失败，SDK 应丢弃并自监控）。

采集侧的 401/429 细节：

- `401` **不查询数据库**：Collector 先按 §4.3 的格式预检 Key，形状不对（缺 `gl_` 前缀、`env` 非法、随机段不是 32 位 base62、超过 256 字节）直接答 401。只有形状合法的 Key 才会进入本地缓存/MySQL 查询。
- `429` 的鉴权卸载：同一节点上“形状合法但库里没有”的未知 Key 查询速率被限制（默认持续 100 次/秒、突发 2 倍）。每次查库前**原子预留**一个令牌；查库命中合法 Key 时**退回**该令牌（合法 Key 不消耗未知 Key 预算），只有查不到才真正扣除，因此并发的未知 Key 也不会突破突发上限。耗尽后该节点对新出现的未知 Key 直接答 `429`，`code=BACKPRESSURE`、`message` 为 `authentication is shedding load, retry later`、`Retry-After: 1`、`X-Golog-Reason: backpressure`，**不查库**。已缓存的合法 Key 不受影响（命中缓存就不会走到令牌桶）；未命中缓存的合法 Key 在洪峰期间也可能被短暂卸载（预留时桶为空，默认最多等 ~10ms 后重试，查到后退回令牌），SDK 按 `Retry-After` 退避重试即可。

### 4.3 API Key 格式

```
gl_<env>_<random>
   │      └── 32 位 base62（[0-9A-Za-z]）
   └───────── 1~8 位 [a-z0-9]（环境段，如 prod、test、dev2）
```

- 明文只在下发时返回一次；服务端只存 SHA-256 哈希与 12 字符展示前缀。
- 展示前缀是明文的前 12 个字符：`gl_<env>_` 加上尽量多的随机字符（`env` 最长 8 位，因此 env 较长时前缀里可能只有环境段）。
- 格式预检是本节的**协议约定**：服务端可以据此拒绝任何不符合该形状的 Key（401），SDK 不应自行构造/拼接 Key，也不要假设别的形状可用。

## 5. 投递语义

- **至少一次**（at-least-once）。SDK 在超时/5xx 后会重发整批，可能产生重复。
- 去重（尽力而为）：Collector 在 10 分钟窗口内按 `(app, batch_id)` 经 Redis `SET NX EX 600` 去重，重复批直接返回 `202`（`accepted` 为首次结果的条数，附 `"duplicate": true`）；下游以记录 ID 幂等。`batch_id` 要求全局唯一（推荐 ULID/UUIDv7）。
- 记录 ID 由 Collector 在接收时分配（雪花），SDK 不提供 ID；跨批重复理论上可能存在，UI 可容忍。
- **顺序**：不保证跨批顺序；查询按事件时间排序，`ts_us` 相同按 `id`。

## 6. 时间语义

- `ts_us` 为事件时间，由 SDK 取本机时钟（UTC，微秒）。
- Collector 以接收时间 `recv_us` 校正：
  - `ts_us < recv_us - 24h`（`ts_past_skew`）或 `ts_us > recv_us + 5min`（`ts_future_skew`）→ 改为 `recv_us`，置 `flags.ts_skewed`；
  - 校正后保证 `recv_us - 24h ≤ ts_us ≤ recv_us + 5min`，这是日表/分段落桶与查询裁剪的前提。
- 部署要求：业务机器与 Collector 做 NTP 同步；漂移超过 5 分钟的主机日志会被标 `ts_skewed`。

## 7. 链路上下文传播

采用 **W3C Trace Context**：

```
traceparent: 00-<trace_id:32hex>-<span_id:16hex>-<flags:2hex>
```

- `flags` 的 bit0 = sampled。
- 入站：有合法 `traceparent` 则沿用其 `trace_id`，新建本服务 span（`parent` = 入站 `span_id`）；无则生成新 `trace_id` 并按采样率决定 sampled。
- 出站：HTTP 客户端注入 `traceparent`；`tracestate` 原样透传。
- 响应头：服务端中间件回写 `X-Trace-Id: <trace_id>`，方便用户从前端/网关拿到 trace_id。
- **采样**：头部采样（根决定，随 `flags` 传播）。日志**始终**记录并携带 `trace_id`，不受 trace 采样影响；span 仅在 sampled 时上报，SDK 可配置 `always_report_error_spans`（错误 span 即使未采样也上报，可能形成不完整链路，查询侧会标注）。
- 消息队列等非 HTTP 场景：`traceparent` 放入消息头/属性，键名相同。

## 8. OTLP/HTTP 兼容（防腐层）

Collector 提供 `POST /v1/logs`、`POST /v1/traces`（OTLP/HTTP，`application/x-protobuf` 与 `application/json`），内部翻译为本协议模型。鉴权同样使用 `Authorization: Bearer`。

| OTLP | 本协议 |
|---|---|
| `resource.attributes["service.name"]` | `resource.service`（缺失则拒绝） |
| `service.instance.id` / `host.name` | `instance` / `host`（`instance` 缺失用 `host.name`，再缺失用 `unknown`） |
| `service.version` / `deployment.environment` | `version` / `env` |
| `LogRecord.timeUnixNano`（缺失用 `observedTimeUnixNano`） | `ts_us`（÷1000） |
| `severityNumber` 1-8 / 9-12 / 13-16 / 17-20 / 21-24 | DEBUG / INFO / WARN / ERROR / FATAL |
| `body`（string） | `msg`（非 string 序列化为 JSON） |
| `traceId` / `spanId`（十六进制） | `trace_id` / `span_id`（全零视为空） |
| `attributes` | `fields`；`exception.type/message/stacktrace` → `error.*`；`code.filepath`+`code.lineno` → `caller` |
| Span `kind` / `status.code` | `kind` / `status`（UNSET/OK/ERROR） |
| Span `startTimeUnixNano`、`endTimeUnixNano` | `start_us`、`duration_us` |
| Span `attributes` | `attrs`；`events`/`links` v1 暂不保留 |

Java 可使用 OpenTelemetry Java Agent（零代码）：设置 `OTEL_EXPORTER_OTLP_ENDPOINT`、`OTEL_EXPORTER_OTLP_HEADERS=Authorization=Bearer ...`。

### 8.1 资源校验与幂等 id

- `resource` 与原生端点完全一致（§2.1）：`service.name` 必须匹配 `[A-Za-z0-9._-]`（`utf8mb4` 下按字节计不超过 128，不含 `.`/`..`），`service.instance.id`/`host.name` 缺失用 `unknown` 且长度不超过 128；`service.version`/`deployment.environment`/`host.name`/`telemetry.sdk.*` 超长按原生规则截断。校验失败的 resource 下的记录**不会写入**，计入 `partial_success.rejectedLogRecords`/`rejectedSpans`，错误消息里以 `invalid_resource` 计数；缺 `service.name` 计为 `missing_resource`。
- OTLP 导出器没有 `batch_id`，ACL 按请求体哈希派生幂等 id（`h<hex>-<索引>`，取请求体 SHA-256 的前 16 字节 = 32 位十六进制加批次序号），同一导出重发会命中去重而不重复入库。若客户端带了 `X-Golog-Batch-Id`，第 1 个（索引 0）resource 的批次沿用该 id，其后的批次使用 `<id>-<索引>`（超出 64 字节限制时改用哈希派生），保证同一导出内的多个 resource 不会因共享 id 被误判为重复而静默丢弃。

**已知限制（body 哈希去重）**：没有 `X-Golog-Batch-Id` 时，去重 id 只取决于请求体字节与批次序号，而 Redis 去重标记保留 **10 分钟**（§5）。因此在 10 分钟内**字节完全相同**的两次导出（例如同一批 OTLP 数据在同一毫秒时间戳下被两个采集进程重发、或压测中重复发送同一 fixture）会被当作重复：第二次仍返回成功响应（HTTP 200，无 `rejectedLogRecords`/`rejectedSpans`），但**不会再次入库**，也不会再出现在 Live Tail。若需要每次都入库，导出器应设置 `X-Golog-Batch-Id`（每次导出一个唯一值），或让导出的数据本身带可区分的字段（时间戳/批次属性）。

## 9. 查询响应的完整性提示

上报协议之外的查询/管理 API 见 [api.md](api.md)。与本文相关的两个完整性提示：

- `GET /logs` 的 `recent_gap` 警告/对象：窗口触及最近未封存区间时，低于 `retention.hot_min_level` 的记录可能缺失；对象给出 `[from_us, to_us)` 与 `min_level`（公式见 [api.md](api.md) §3.1）；
- 采集侧的 401/429/5xx 行为见 §4.2；客户端不要把“查询侧完整性提示”当成上报失败。

## 10. 兼容性策略

- 新增字段向后兼容，Collector 忽略未知字段；
- 删除/语义变更必须升 `v`；
- 每个 SDK 版本文档注明支持的协议版本；
- 协议一致性测试向量放在 `sdk/testdata/protocol/`（同一份 JSON 供四种语言 SDK 的单测引用）。
