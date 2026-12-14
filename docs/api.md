# 查询与管理 API v1

所有路径前缀 `/api/v1`。鉴权：`Authorization: Bearer <console_token>`（见 [architecture.md](architecture.md) §8）。

> 部署在子路径下时（`http.base_path`，如 `https://xxx/gologs`），本文所有路径都相对该前缀：`/gologs/api/v1/logs`。见 [operations.md](operations.md) §2.4。

## 1. 通用约定

- **数据查询必带时间**：凡查询日志、span、链路、统计的接口，`from`/`to` 必填。元数据/配置类接口（应用、Key、规则）不属于数据查询，不受此约束。
- 时间参数：RFC3339（如 `2025-01-01T10:00:00+08:00`）或 epoch 毫秒整数；区间为 `[from, to)`。响应中的时间统一为 epoch 微秒 `ts_us`。
- 记录 `id` 为字符串。
- 响应 `Content-Type: application/json`；时间窗内无数据返回空数组，不是错误。

### 1.1 错误响应

```json
{ "error": { "code": "TIME_RANGE_TOO_LARGE", "message": "...", "details": { "max_window_seconds": 86400 } } }
```

| HTTP | code | 说明 |
|---|---|---|
| 400 | `INVALID_PARAM` | 参数缺失/格式错误 |
| 400 | `TIME_RANGE_REQUIRED` | 缺少 `from` 或 `to` |
| 400 | `TIME_RANGE_INVALID` | `from ≥ to`、无法解析 |
| 400 | `TIME_RANGE_TOO_LARGE` | 超出该查询的窗口上限，`details.max_window_seconds` |
| 400 | `TIME_RANGE_OUT_OF_RETENTION` | 窗口完全早于保留期，`details.retention_from_us` |
| 400 | `SCAN_BUDGET_EXCEEDED` | 预估扫描量超预算，`details.estimated_bytes/segments`，提示缩小条件 |
| 400 | `INVALID_CURSOR` | 游标非法或过期 |
| 401 | `UNAUTHORIZED` | 令牌缺失/无效 |
| 403 | `FORBIDDEN` | 无权限 |
| 404 | `NOT_FOUND` | 资源不存在 |
| 409 | `CONFLICT` | 乐观并发冲突（同一资源被另一请求修改，见 §6）或唯一约束冲突（如应用名/Key 重复） |
| 429 | `RATE_LIMITED` | 查询限流 |
| 429 | `QUERY_BUSY` | 冷路径在 `query.queue_timeout` 内没拿到进程级读闸槽位（`query.global_concurrency` 饱和），**未读取任何分段**；响应带 `Retry-After: 1`，可直接重试 |
| 503 | `BACKEND_UNAVAILABLE` | 关系库/S3 不可用 |
| 503 | `TOO_MANY_STREAMS` | 本节点 Live Tail 并发流达到 `query.max_streams`（响应带 `Retry-After`，`details.max_streams`） |
| 504 | `QUERY_TIMEOUT` | 超过 `query_timeout` |

窗口部分早于保留期时**不报错**：自动裁剪到保留期，响应 `window.clamped=true` 并在 `warnings` 提示。

## 2. 窗口策略（QueryWindowPolicy）

“窗口”指 `to - from` 的**大小**；可回溯范围由保留期决定（热 `hot_days`，全量 `cold_days`）。因此冷查询虽然每次最多 24h，但可以回溯到 90 天前的任意 24h。

| 场景 | 数据路径 | 窗口上限 |
|---|---|---|
| `level_min ≥ hot_min_level`（默认 WARN），无 `q` | 热表 | `hot_days`（默认 15d） |
| `level_min ≥ hot_min_level`，有 `q` | 热表（`(ts_us,id)` 索引分批读取 + 分词精筛，受扫描行数预算约束） | 24h |
| 其他（含 DEBUG/INFO，或 `level_min` 未指定） | S3 分段 | 24h；**未指定 `service` 时 6h** |
| 带 `trace_id`（无 `q`） | 热表 + S3 Bloom 裁剪 | 24h；若 `level_min ≥ hot_min_level` 则 `hot_days` |
| `GET /traces`（链路列表） | 热表 span | 7d |
| `GET /traces/{id}` | 热表 + S3 | 24h |
| `GET /stats/*` | `usage_hourly` | 31d |

上限均可配置；窗口策略由 `QueryWindowPolicy` 判定并统一返回 `TIME_RANGE_TOO_LARGE`。

只走热表的查询（`level_min ≥ hot_min_level`、热表关键字查询，以及 `GET /traces` 列表）的**可回溯范围也止于 `hot_days`**：窗口完全早于 `now - hot_days` 返回 `TIME_RANGE_OUT_OF_RETENTION`（`details.retention_from_us`），部分跨越则自动裁到该下界并返回 `window_clamped`。冷路径与 `GET /traces/{id}` 仍按 `cold_days` 保留。

另有**扫描预算**（冷路径）：先用清单估算分段数与压缩字节数，超过 `scan_budget_*` 返回 `SCAN_BUDGET_EXCEEDED`。

热表关键字查询也有**行数预算**（`query.max_keyword_scan_rows`，默认 20000 行/日表，见 [operations.md](operations.md) §2）：关键字匹配由应用层分词精筛完成，SQL 仅按 `(ts_us, id)` 索引顺序分批读取（每页 `LIMIT`，无 `LIKE` 谓词——带谓词的 `LIMIT` 无法限制数据库实际扫描的行数，且 `MAX_EXECUTION_TIME` 在 GoldenDB 上不可用）。预算耗尽即停止扫描并返回 `stats.scan_truncated=true` 与 `warnings: ["scan_truncated"]`，同时累加 `golog_hot_scan_truncated_total{table}`。

> **续扫游标（K-03）**：多个日表并行扫描，各表停下的位置（扫描前沿）不同。预算耗尽时，只返回**所有日表都已扫描到的前缀**，更靠后的命中被扣下，并返回一个从“最落后的扫描前沿”继续的 `next_cursor`——即使本页 `items` 为空，客户端沿 `next_cursor` 继续翻页即可无遗漏地走完稀疏命中（每页重新获得完整预算）。仍需用真实样本压测调优 `query.max_keyword_scan_rows`（20000 行在 200~500 万行/天的日表上只覆盖几分钟到十几分钟，窗口较大时会翻很多页）；`stats.scan_truncated=true` 表示本页由预算而非命中数结束。

## 3. 日志

### 3.1 `GET /logs`

| 参数 | 必填 | 说明 |
|---|---|---|
| `from`, `to` | 是 | 时间窗 |
| `service` | 否 | 精确匹配；可重复传多个（OR，≤10） |
| `app_id` | 否 | 应用 ID（十进制正整数）。展开为该应用在 Catalog 中登记的服务集合；与 `service` 同时给出时取交集。详见下方「应用过滤」 |
| `instance` | 否 | 精确匹配 |
| `level_min` | 否 | `DEBUG`~`FATAL`，默认 `DEBUG` |
| `q` | 否 | 关键字，语法见 §3.2 |
| `trace_id` | 否 | 32 位十六进制 |
| `span_id` | 否 | 需同时提供 `trace_id` |
| `order` | 否 | `desc`（默认）/ `asc` |
| `limit` | 否 | 1~1000，默认 100（有效上限 = `min(query.max_limit, 1000)`；`/traces` 相同） |
| `cursor` | 否 | 上一页返回的 `next_cursor` |

**应用过滤（`app_id`，`/logs`、`/traces`、`/logs/stream` 通用）**：日志与 span 记录本身不带应用 ID，因此 `app_id` 由服务端展开为该应用名下的服务名后再查询（等价于传入这些 `service`）。

- 只给 `app_id`：使用该应用的全部服务；若服务数超过该接口的 `service` 上限（日志/链路 10、Live Tail 15），返回 400 `INVALID_PARAM`（`details.param=app_id`），需用 `service` 收窄，不会静默截断。
- 同时给 `service`：只保留属于该应用的服务；交集为空时 `/logs`、`/traces` 返回空 `items`（不会退化为“全部服务”），`/logs/stream` 返回 400。
- 应用不存在或尚无服务：同样视为空结果。
- 不同应用下存在同名服务时，日志层无法区分归属，过滤结果包含该服务名的全部日志（并集语义，与 MCP 作用域一致）。
- `app_id` 非正整数：400 `INVALID_PARAM`。

响应：

```json
{
  "items": [
    { "id": "7280000000000001", "ts_us": 1735689601000000, "level": "ERROR",
      "service": "order-svc", "instance": "pod-1",
      "trace_id": "4bf9...", "span_id": "00f0...",
      "logger": "c.a.O", "caller": "O.java:1", "msg": "...", "fields": {},
      "error": { "type": "", "message": "", "stack": "" }, "flags": {} }
  ],
  "next_cursor": "eyJ...",
  "window": { "from_us": 1, "to_us": 2, "clamped": false },
  "stats": { "path": "cold", "scanned_segments": 12, "scanned_bytes": 83886080, "pruned_segments": 340, "skipped_segments": 0, "elapsed_ms": 820, "scan_truncated": false },
  "warnings": []
}
```

- `stats.path`：`hot` / `cold` / `mixed`。
- `stats.scan_truncated=true`：因预算/超时提前停止，结果可能不完整（UI 必须提示）。
- `warnings` 取值：`window_clamped`（窗口被裁到保留期）、`recent_gap`（窗口包含最近 ~5 分钟，S3 尚未封存，该段仅含 WARN 及以上，见 [architecture.md](architecture.md) §4）、`scan_truncated`（预算/超时提前停止，见 `stats.scan_truncated`）、`segments_skipped`（有分段无法读取——对象损坏/被提前清理——已被跳过，结果可能不完整，数量见 `stats.skipped_segments`）。
- `recent_gap` 对象（**附加字段，向后兼容**）：当且仅当 `warnings` 含 `recent_gap` 时出现，给出“低于热表级别、可能缺失”的精确区间；`warnings` 数组本身保持不变。

  ```json
  "warnings": ["recent_gap"],
  "recent_gap": { "from_us": 1735689000000000, "to_us": 1735689600000000, "min_level": "WARN" }
  ```

  - `to_us = min(请求 to, now)`，`from_us = max(请求 from, now - 2 × query.seal_lag)`；
  - `min_level` 为 `retention.hot_min_level`（默认 `WARN`）：`[from_us, to_us)` 内**低于**该级别的记录可能尚未进入 S3；
  - 公式说明：分段在 `chunker.segment_max_age`（默认等于 `query.seal_lag`，均为 5 分钟）后被封存，再经过一次 `query.seal_lag` 的提交/清单可见延迟，因此 `2 × seal_lag` 是保守且正确的下界；更早的区间已封存，冷路径可完整读取。
  - 该字段只描述完整性，不改变查询结果；UI 应提示“最近 N 分钟 DEBUG/INFO 可能缺失”，且仍以 `warnings` 判断兼容性。
- `stats.skipped_segments`：被跳过的不可读分段数。单个分段损坏**不会**让整个查询失败（通过冷读端的 `OnSegmentError` 钩子按 `reason` 计数——观测层映射为 `golog_cold_segment_error_total{reason}`——并给出 `segments_skipped` 警告）；只有全部分段都不可读或请求被取消时才返回错误。
- `trace_id` 查询走 `mixed` 路径：热表给出 WARN+ 的即时结果，S3 给出全量，按 `id` 去重合并。

**分页**：游标不透明（HMAC 签名的 base64url JSON，含 `last_ts_us`、`last_id`、`from`、`to` 与过滤条件摘要）。翻页时窗口以游标中的为准，**不随时间推移而变化**；过滤条件与游标不符返回 `INVALID_CURSOR`。游标有效期 15 分钟。

### 3.2 关键字语法 `q`

| 写法 | 含义 |
|---|---|
| `timeout order` | 所有 token 都出现（AND） |
| `"query timed out"` | 短语：token 依序连续出现 |
| `-keyword` | 不含该 token（NOT，仅用于精筛，不参与 Bloom 裁剪；至少需一个正向词） |
| `contains:foo` | 子串匹配（不走 Bloom，仅限已被 service + 时间裁剪后扫描，预算更严格） |

- 匹配对象：`msg`、`error.type`、`error.message`；大小写不敏感；
- `contains:` 不走 token Bloom，冷路径只能靠 `service` + 时间窗裁剪，因此**必须同时提供 `service`**；否则返回 `400 INVALID_PARAM`，`details.required = ["service"]`；
- 分词规则见 [glseg.md](glseg.md) §6，热表与冷路径语义一致（热表按 `(ts_us, id)` 索引分批读取原始行，应用层用同一分词器精筛；冷路径用 token Bloom 裁剪 + 逐行精筛）。

### 3.3 `GET /logs/{id}`

按 ID 取单条（点查，不是范围查询，因此不受窗口上限约束）。雪花 ID 内含接收时间，服务端据此定位日表与小时桶。

| 参数 | 说明 |
|---|---|
| `service`、`ts_us` | 提示参数：热表（WARN+）按主键直接查，不需要；**冷日志（INFO/DEBUG）必填**——ID 不含服务名，需用 `service` 定位分段、`ts_us` 定位块，从而只读一个块。`ts_us` 必须与 `from`/`to` 的整数时间范围一致（epoch 微秒，`10^14`~`8.64×10^18`），否则返回 `400 INVALID_PARAM` |

查找顺序：热表 → 若未命中且提供了 `service`+`ts_us` → 冷路径单块查找。未命中返回 `404`，若缺少提示参数且热表未命中，返回 `400 INVALID_PARAM`（`details` 说明需要提供 `service` 与 `ts_us`）。UI 的列表结果已带这两个字段，跳转时自动携带。已超过全量保留期的 ID 返回 `404`。

### 3.4 `GET /logs/{id}/context`

| 参数 | 说明 |
|---|---|
| `service`、`ts_us` | 同 §3.3（冷日志必填） |
| `before` / `after` | 前后各取多少条，`1`~`200`，默认 20；显式传 `0` 是非法参数（`400 INVALID_PARAM`），省略才使用默认值 |
| `scope` | `instance`（默认，同服务同实例）/ `service` / `trace` |

在日志时间附近 ±5 分钟内取邻近记录（窗口固定，不接受自定义）；走冷路径，故 `scope=service` 在高流量服务上可能受扫描预算限制。

### 3.5 `GET /logs/stream`（Live Tail，SSE）

| 参数 | 说明 |
|---|---|
| `service`（可重复，≤15；与 `app_id` 至少给一个） | 限定服务（与 `app_id` 同时给出时取交集） |
| `app_id` | 展开为该应用的全部服务，语义同 §3.1「应用过滤」；服务数 >15 时需用 `service` 收窄 |
| `level_min` | 默认 INFO |
| `q` | 同 §3.2（不含 `contains:`） |

- 事件类型：`log`（数据）、`heartbeat`（15s）、`lagged`（客户端过慢被丢弃了 N 条）。缓冲区满时心跳直接丢弃而不是挤掉日志；`lagged` 只统计被丢弃的日志，被挤掉的 `lagged` 帧会把其 `dropped` 计数并回待上报值。
- 数据来自 Collector 发布到 Redis Pub/Sub（`golog:tail:{service}`）的实时流，延迟 <1s，**不保证全量**（订阅断开期间的数据不补发）；不带时间窗，也不能回溯历史。
- Query 节点订阅所需 service 的频道，并写 `golog:tail:watch:{service}`（TTL 30s，持续续期）告知 Collector 开始发布；无订阅者时 Collector 不发布。
- 每次写+flush 都带 `query.stream_write_timeout`（默认 30s）的写超时；客户端停止读取时写会失败并释放订阅（心跳间隔 15s，健康空闲流总能写出）。单节点并发流上限为 `query.max_streams`（默认 256），超出返回 `503 TOO_MANY_STREAMS` + `Retry-After`，不会创建新订阅。
- **投递语义（best effort / 抽样窗口，不是保证）**：Collector 只在请求路径上把**本请求本次实际追加**的记录发布出去，且：
  - 一批最多发布**最新的 2000 条**（超出部分不发——Live Tail 是抽样窗口，不是全量副本）；
  - 整批发布带 **2s 超时**，失败只记 debug 日志，不影响采集结果（客户端仍收到 202）；
  - 发布用 Redis pipeline：每 **500 条一个往返**（`PublishMany`），而不是每条一次 `PUBLISH`；
  - 采集侧 Redis 不可用/订阅断开/客户端过慢（`lagged`）都会丢帧，不补发。需要完整日志时按时间窗查 `GET /logs`（注意最近 5 分钟的 `recent_gap`）。

## 4. 链路

### 4.1 `GET /traces`（链路列表）

按**根 span** 列出链路。

| 参数 | 必填 | 说明 |
|---|---|---|
| `from`, `to` | 是 | 窗口 ≤7d |
| `service` | 否 | **根 span** 所属服务（可重复，OR，≤10 个） |
| `app_id` | 否 | 应用 ID，限定根 span 服务属于该应用；语义同 §3.1「应用过滤」（不影响 `involved_service`） |
| `involved_service` | 否 | 窗口内**任一 span** 属于所列服务（可重复且可用逗号分隔，OR，≤10 个） |
| `name` | 否 | span 名称前缀 |
| `status` | 否 | 根 span 状态 `ERROR`/`OK`/`UNSET` |
| `min_duration_ms` | 否 | 最小耗时 |
| `sort` | 否 | `start_desc`（默认）/ `duration_desc` |
| `limit`, `cursor` | 否 | 同日志 |

响应项：`trace_id, root_service, root_name, start_us, duration_us, status`，以及可选的
`span_count`（窗口内该链路的 span 数）、`services`（这些 span 的去重服务名，升序，最多 20 个）和
`error_count`（其中状态为 `ERROR` 的 span 数）。仅包含热表中的 span（被采样或错误的链路）。

- `service` 与 `involved_service` 同时给出时取**与**：前者仍只匹配根 span，后者匹配链路的任意 span。
  例：`?service=gateway&involved_service=inventory-svc` = 根在 gateway、且链路经过 inventory-svc 的链路。
- `involved_service` 跨窗口内的**所有热表日表**做半连接：同一 trace 的 span 可能因接收时间跨日而落在不同的
  `span_hot_YYYYMMDD` 表中（见 [storage.md](storage.md) §3.3），因此按“该服务在窗口内发射过至少一个 span”判断，
  而不是只看根 span 所在日表。已被保留策略 `DROP` 的日表不参与（其中的数据已不存在）。
- 列表仍是**一条链路一项**，`root_*`/`start_us`/`duration_us`/`status` 仍来自根 span（`status` 不因下游 span
  为 `ERROR` 而改变；要看下游错误用 `error_count`）。
- `span_count`/`services`/`error_count` 只对**当前页**的根 span 计算：每个窗口内热表日表各一次聚合查询，均以页内
  `trace_id` 列表为键并限定同一窗口（无逐条 N+1），因此代价与页大小成正比。数据只存在于冷分段（热表无该链路的 span）或聚合查询失败时，
  这三个字段**整体省略**（不是填 0/空数组）；聚合失败只记 WARN 日志，不影响列表本身。

### 4.2 `GET /traces/{trace_id}`

| 参数 | 必填 | 说明 |
|---|---|---|
| `from`, `to` | 是 | 窗口 ≤24h；UI 从日志跳转时以日志时间 ±15min 为默认 |

响应：

```json
{
  "trace_id": "4bf9...",
  "start_us": 1735689600100000,
  "duration_us": 53456,
  "span_count": 17,
  "services": ["gateway", "order-svc", "pay-svc"],
  "status": "ERROR",
  "incomplete": false,
  "orphan_count": 0,
  "spans": [
    { "span_id": "00f0...", "parent_span_id": "", "service": "order-svc", "instance": "pod-1",
      "name": "POST /orders", "kind": "SERVER", "start_us": 1735689600100000,
      "duration_us": 53456, "self_us": 12000, "offset_us": 0, "depth": 0,
      "status": "ERROR", "status_message": "...", "attrs": {} }
  ],
  "service_stats": [
    { "service": "gateway", "span_count": 1, "error_count": 0, "busy_us": 9001 },
    { "service": "order-svc", "span_count": 12, "error_count": 2, "busy_us": 22110 },
    { "service": "inventory-svc", "span_count": 4, "error_count": 1, "busy_us": 8120 }
  ],
  "edges": [
    { "from": "gateway", "to": "order-svc", "calls": 1, "errors": 0, "total_us": 50000 },
    { "from": "order-svc", "to": "inventory-svc", "calls": 4, "errors": 1, "total_us": 9000 }
  ],
  "unreported_calls": [
    { "span_id": "00f1...", "service": "order-svc", "name": "GET /pay", "peer": "pay-svc" }
  ],
  "stats": { "path": "mixed", "scanned_segments": 30, "elapsed_ms": 640 }
}
```

- `spans` 已按先序排列，带 `depth`、`offset_us`（相对 trace 起点）、`self_us`（自耗时 = 自身耗时 - 子 span 并集）。
- 跨服务视图（均为附加字段，单服务链路下为 `[]`）：
  - `service_stats`：每个服务一条，`span_count`/`error_count` 为该服务的 span 数与 ERROR 数，`busy_us` 为该服务
    span 的 `self_us` 之和（即服务自身忙时，不含等待下游）；按该服务**最早 span 的 `start_us`** 排序（同起点按名字）。
  - `edges`：所有**父 span 与子 span 服务不同**的父子对按 `from → to` 聚合，`calls` 为父子对数量，`errors` 为其中
    子 span 状态为 ERROR 的数量，`total_us` 为子 span 耗时之和；同一服务内的父子对不产生边，按 `(from, to)` 升序。
    孤儿 span（父 span 不在链路内）不产生边。
  - `unreported_calls`：自认为是远程调用、但链路内**没有任何子 span** 的 `CLIENT` span（下游未上报/采样丢弃）。
    远程调用判定：属性中存在 `http.method` 或 `rpc.system`；其它 CLIENT span（例如只有 `db.system` 的数据库调用）
    **不会**被列出。`peer` 依次取属性 `peer.service`、`net.peer.name`，都没有时为空串；按 `(start_us, span_id)` 排序。
  - `service_stats`/`edges`/`unreported_calls` 由组装结果（含 span `attrs`，仅详情路径加载）在查询时计算，不落库。
- `incomplete=true`：存在父 span 缺失（采样/丢失/未到达）；缺失父节点的 span 作为孤儿根挂出，`orphan_count` 给出数量。
- **span 上限**：单条链路最多返回 50000 个 span（`query.max_spans_per_trace` 约束冷路径与组装上限，`query.max_by_trace_spans` 约束热表 `ByTrace` 的行数）。超过时只返回最早的 span，`incomplete=true`，并在 `warnings` 中给出 `spans_truncated`；`span_count` 为实际返回数。assembly 为迭代实现（深度不受调用栈限制）。
- 可选附加字段：`stats.skipped_segments`（冷路径跳过的不可读 span 分段数）与 `warnings`（`window_clamped` / `cold_unavailable` / `scan_truncated` / `segments_skipped` / `spans_truncated`；UI 忽略未知值）。
- 冷路径失败时的降级：热表已有该链路的 span 时返回热表结果并给出 `cold_unavailable`；若热表也没有 span，则**不返回 404**，而是按冷路径错误返回 `503 BACKEND_UNAVAILABLE`（S3 不可用）或 `400 SCAN_BUDGET_EXCEEDED`（预算超限）。只有冷路径成功且确实没有该链路时才返回 `404 NOT_FOUND`。**例外**：冷路径因进程级读闸饱和没能拿到槽位（`429 QUERY_BUSY`）时**不降级**——数据根本没读，热表结果会掩盖缺口，因此直接返回错误并允许重试。
- span 关联日志：调用 `GET /logs?trace_id=...&span_id=...&from=&to=`。

## 5. 服务与统计

| 接口 | 说明 |
|---|---|
| `GET /services?from=&to=[&app_id=]` | 服务列表（可选 `app_id` 只列该应用的服务） + 窗口内日志量/错误数/最近上报时间（来自 `usage_hourly`，窗口 ≤31d）。`instance_count` 为该服务历史登记过的实例总数；附加字段 `active_instance_count` 为**窗口内**有上报的实例数（K8s 下实例名/pod 名会变化，UI 以该字段展示“活跃实例”） |
| `GET /services/{name}/instances` | 实例列表（版本、语言、SDK、最近上报） |
| `GET /stats/overview?from=&to=&service=&step=` | 按小时（`step=1h`）的日志量、字节、WARN/ERROR 数时间序列 |

## 6. 管理（非时间窗类）

| 接口 | 说明 |
|---|---|
| `GET/POST /apps`，`GET/PATCH /apps/{id}` | 应用管理（含 `quota`） |
| `POST /apps/{id}/keys`、`DELETE /apps/{id}/keys/{keyId}` | 签发/吊销 Key（明文仅创建时返回一次） |
| `GET/PUT /apps/{id}/sampling-rules` | 采样规则（整体替换，校验优先级唯一、WARN+ 不可 DROP 等领域不变式） |
| `GET/PUT /retention-policies` | 保留策略 |
| `GET /ops/chunks?service=&from=&to=` | 查看清单（运维用，需时间窗） |
| `GET /ops/ddl-plan?days=` | 返回需 DBA 创建/清理的表清单（等价于 `golog-ddl` 输出） |
| `GET /system/info` | 当前节点的版本、角色、时间与保留/封存参数（见 §6.4） |
| `GET /storage/usage[?refresh=true]` | 存储用量：关系库（MySQL/GoldenDB/PostgreSQL）与对象存储（S3/本地目录）、Redis 内存各用了多少，以及按应用、服务的分布（见 §6.5） |
| `GET /healthz`、`/readyz`、`/metrics` | 运维 |

应用 Key 的 JSON 包含 `id`、`app_id`、`prefix`、`status`、`expires_us`（无过期时间为 `null`）、`created_us`、`revoked_us`、`last_used_us`；每个应用同时有效的 Key 最多 5 个，超出时签发返回 400 `INVALID_PARAM`（并发签发也同样成立）。

`last_used_us` 是最近一次**成功鉴权**的时间（UTC 微秒），从未使用过的 Key 为 `null`（`GET /apps` 的 Key 列表中省略）。它由 Collector 在鉴权成功后异步、尽力而为地写入：每个 Key 最多每 60 秒落库一次，写入失败不影响请求（下次重试），因此重启或数据库故障时最近一次使用时间可能丢失；管理面的列表/详情在写入后的下一次读取即可见。

### 6.1 乐观并发（`PATCH /apps/{id}`）

应用修改采用**乐观并发**：请求基于客户端读到的应用状态，服务端在提交时检查该应用是否已被其它请求改过。两个并发的 PATCH（例如两个 UI 标签页同时改配额/状态）只有一个成功，第二个返回：

```json
{ "error": { "code": "CONFLICT",
             "message": "... application 1001 was modified concurrently (updated_us …, expected …)" } }
```

（HTTP `409`；`message` 说明是并发修改，具体时间戳仅供排障。）客户端的处理：**重新 `GET /apps/{id}` 拿到最新状态，合并自己的变更后重试**，不要盲目重发旧 body（会把对方的修改覆盖回去）。

### 6.2 审计日志

管理面的写操作都会输出一条结构化 INFO 日志（不进入日志存储，只写进程 stdout）：

```
msg="access audit: <op>"  op=register application|update application|issue api key|revoke api key|set sampling rules
                          app_id=…  [app_name=…] [fields=name,quota] 
                          [key_id=… key_prefix=… env=… expires_us=…] [rule_count=…]
```

- 至少包含 `op`、`app_id`；与 Key 相关的操作还带 `key_id`、`key_prefix`（展示前缀）、`env`、`expires_us`；
- **绝不**包含 Key 明文或哈希（明文只在签发响应里出现一次）；
- 查找方式见 [operations.md](operations.md) §6。

### 6.3 节点租约丢失时的管理写入

如果本节点丢了雪花节点位租约（Redis 不可用超过 TTL，[architecture.md](architecture.md) §2.2），需要**新分配雪花 ID** 的管理写操作（注册应用、签发 Key、写入新采样规则）不再假装是参数错误，而是返回 `503 BACKEND_UNAVAILABLE`（`message` 说明暂时无法分配 ID、可重试）并写一条 ERROR 日志；读操作与不需要新 ID 的写操作不受影响。进程会在租约丢失后自行退出，重启并重新认领节点位即恢复。

客户端一律按 5xx 退避重试；不要把 503 当成“参数不对”去改请求体。注意注册应用/签发 Key 不是幂等的：重试前先 `GET` 确认上一次是否已经成功。

### 6.4 `GET /system/info`

返回当前进程的构建与配置信息，供 UI 显示节点状态和解释查询完整性。与其它 `/api/v1` 控制台接口使用**同一套 console token 鉴权**（`Authorization: Bearer <console_token>`，缺失/错误返回 `401 UNAUTHORIZED`）；响应不含任何令牌、DSN 或对象存储凭据。

```json
{
  "version": "1.4.0",
  "node_id": "collector-1",
  "roles": ["collector", "chunker", "indexer", "compactor", "retention", "query"],
  "server_time_us": 1735689600000000,
  "bucket_tz": "Asia/Shanghai",
  "retention": { "hot_days": 15, "cold_days": 180, "hot_min_level": "WARN" },
  "query": { "seal_lag_seconds": 300 },
  "chunker": { "segment_max_age_seconds": 300 }
}
```

- `version`：二进制构建版本（`-ldflags -X main.version=...`，本地默认为 `dev`）；
- `node_id`：配置的 `node.id`（不是雪花节点号租约）；
- `roles`：本节点加载的 `roles`（未启用的角色不会出现，但配置中的 retention/chunker/query 数值仍照常返回）；
- `server_time_us`：服务端当前时间（UTC 微秒），用于 UI 校准相对时间；
- `bucket_tz` / `retention` / `query` / `chunker`：直接来自已校验的配置，`*_seconds` 为整数秒。

### 6.5 `GET /storage/usage`

存储用量报告，供控制台“存储”页使用；与其它 `/api/v1` 控制台接口使用同一套 console token 鉴权。结果在服务端缓存 60 秒；`?refresh=true` 强制重算（距上次计算不足 10 秒时仍返回缓存，防止刷新风暴）。所有大小单位为字节。

```json
{
  "generated_us": 1735689600000000,
  "totals": { "database_bytes": 2147483648, "object_store_bytes": 8589934592, "total_bytes": 10737418240,
             "redis_memory_bytes": 536870912 },
  "database": {
    "available": true, "dialect": "mysql",
    "total_bytes": 2147483648, "data_bytes": 1610612736, "index_bytes": 536870912,
    "hot_logs":  { "tables": 15, "rows": 1000, "total_bytes": 1610612736 },
    "hot_spans": { "tables": 15, "rows": 500,  "total_bytes": 429496730 },
    "meta":      { "tables": 9,  "rows": 80,   "total_bytes": 107374182 },
    "tables": [ { "name": "log_hot_20250101", "kind": "hot_log", "rows": 1000,
                  "data_bytes": 1073741824, "index_bytes": 214748364, "total_bytes": 1288490188 } ]
  },
  "object_store": {
    "available": true, "type": "s3",
    "stored_bytes": 7516192768, "raw_bytes": 75161927680, "segments": 42, "rows": 123456,
    "pending_delete_bytes": 1073741824, "pending_delete_segments": 3,
    "logs":  { "stored_bytes": 6442450944, "raw_bytes": 64424509440, "segments": 30, "rows": 100000 },
    "spans": { "stored_bytes": 1073741824, "raw_bytes": 10737418240, "segments": 12, "rows": 23456 },
    "disk": { "total_bytes": 500000000000, "free_bytes": 300000000000 }
  },
  "redis": {
    "available": true,
    "used_bytes": 536870912, "rss_bytes": 644245094, "peak_bytes": 751619276, "max_bytes": 2147483648,
    "keys": 1234, "stream_bytes": 429496730, "stream_entries": 99, "other_bytes": 107374182,
    "streams": [ { "stream": "buf", "partition": 3, "entries": 99, "bytes": 429496730 } ]
  },
  "apps": [ { "app_id": "1001", "name": "acme-mall",
              "object_bytes": 6442450944, "pending_delete_bytes": 0, "object_segments": 30,
              "db_bytes": 1073741824, "total_bytes": 7516192768,
              "services": [ { "service": "order-svc", "object_bytes": 6442450944, "object_raw_bytes": 64424509440,
                              "object_segments": 30, "object_rows": 100000, "pending_delete_bytes": 0,
                              "db_bytes": 1073741824, "db_rows": 800, "total_bytes": 7516192768 } ] } ],
  "unattributed": { "app_id": "", "name": "", "services": [ ] },
  "warnings": []
}
```

- **关系库（`database`）**：每张表的 `data_length + index_length`（PostgreSQL 为 `pg_table_size` / `pg_indexes_size`）。这是引擎统计信息，行数与大小是**估算值**，可能滞后（MySQL 8 的 `information_schema` 统计默认缓存 24 小时，`information_schema_stats_expiry`）。`hot_logs`/`hot_spans` 是 `log_hot_YYYYMMDD`/`span_hot_YYYYMMDD` 日表，`meta` 是其余全部表（应用、Key、服务目录、`usage_hourly`、`chunk_manifest` 等）。分布式库（GoldenDB）的统计口径以其自身实现为准，不可用时 `available=false`。
- **对象存储（`object_store`）**：来自分段清单 `chunk_manifest` 的汇总，**不**列举 bucket（对 S3 代价高）。`stored_bytes` 是存活（COMMITTED）对象的实际大小，`raw_bytes` 是压缩前大小；`pending_delete_*` 是已被合并替代、等待 Janitor 宽限期后删除的旧分段。不在清单里的对象（如手工上传、`dead-letter/` 前缀）不计入。本地模式（`storage.type: local`）时 `type=local`，并带 `disk`（所在文件系统的容量与可用空间，仅 Unix）。
- **Redis（`redis`）**：`used_bytes`/`rss_bytes`/`peak_bytes`/`max_bytes`/`keys` 来自 `INFO memory` 与 `INFO keyspace`（整个实例；Redis Cluster 时对各 master 求和），`max_bytes=0` 表示不限。`streams` 是持久缓冲的 Stream（`buf:{N}`、`hot:{N}`）：key 名由命名规则直接算出，用 `XLEN` 取条目数、`MEMORY USAGE`（默认抽样）取大小，空的/不存在的流跳过——**全程不使用 `KEYS`、`SCAN` 等遍历键空间的命令**。`other_bytes = used_bytes − stream_bytes`，包含去重、配额、Live Tail、租约等键、Redis 自身开销，以及共用该实例的其它业务；这些键不逐个枚举。Redis 是内存而非持久存储：`totals.redis_memory_bytes` 与 `total_bytes`（数据库 + 对象存储）并列，**不**计入后者，也**不**按应用拆分（缓冲流里混合了所有应用的记录）。
- **按应用/服务（`apps[].services[]`）**：分段与热表行只带服务名、不带应用 id，所以通过服务目录（`service` 表）把服务归到应用。`object_*` 是精确值；`db_bytes` 是**估算**：每张热日表（或热链路表）的大小按该表内各服务的行数占比分摊（行数由 `SELECT service, COUNT(*) … GROUP BY service` 精确统计，结果随报告一起缓存）。应用的 `total_bytes` = 对象存储 + 待删除 + 热表估算，不含共享的 `meta` 表。
- **`unattributed`**：服务名未在任何应用下注册（例如应用已被清理），或同一服务名注册在多个应用下（`shared_by_apps > 1`）的用量，无法归属，单独列出。
- 任一部分失败不会让整个请求失败：该部分 `available=false` 且 `error` 给出简短原因（详情只写服务端日志），`totals` 只累计可用部分；Redis 读取失败时 `redis.available=false`（只有流大小失败时保留实例内存并在 `error` 说明）；`warnings` 列出降级原因（`catalog_unavailable`、`hot_table_count_failed`、`hot_tables_truncated`）。
- 在只有 `query` 角色、没有对象存储的节点上不加载分段清单，`object_store.available=false`。

## 7. UI 对 API 的使用约定

- 全局时间选择器默认最近 15 分钟，相对时间在发请求时转换为绝对时间，URL 中只保存绝对时间；
- 日志 → 链路：`GET /traces/{id}?from=日志时间-15min&to=日志时间+15min`；
- 收到 `TIME_RANGE_TOO_LARGE` 时，使用 `details.max_window_seconds` 提示并提供“缩小到上限”按钮；
- 收到 `scan_truncated=true` 或 `SCAN_BUDGET_EXCEEDED` 时，提示增加 `service`/`level` 或缩小时间窗。
