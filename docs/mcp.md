# MCP 只读查询服务

[English](mcp.en.md) | 简体中文

`query` 角色可选挂载一个面向 AI Agent 的 **MCP（Model Context Protocol）Streamable HTTP** 端点
`POST /mcp`。它让 Agent 以与 Web 页面**完全相同的查询语义**读取日志与链路：同一批 application
服务、同一套参数解析、同一套窗口策略/游标/响应结构，只是额外支持按令牌做 **service 范围过滤**。

设计取舍：

- **无状态、无会话**：不要求 `Mcp-Session-Id`，不提供 SSE 流（`GET /mcp` 返回 405）；
- **只读**：不提供 Live Tail、管理（app/key/规则）与 `/ops` 接口；
- **零新增依赖**：手写最小 JSON-RPC 2.0；
- 与页面共用服务实例，`query.mcp.enabled=false` 时完全不存在该端点。

## 1. 端点

| 项 | 值 |
|---|---|
| 路径 | `POST /mcp`（其他方法 405，响应带 `Allow: POST`）。配置 `http.base_path` 时为 `<base_path>/mcp`，如 `/gologs/mcp`（[operations.md](operations.md) §2.4） |
| 鉴权 | `Authorization: Bearer <query.mcp.tokens[].token>`（缺失/错误 401 `UNAUTHORIZED`） |
| 会话 | 无（不返回也不校验 `Mcp-Session-Id`） |
| Content-Type | `application/json`（不支持 `text/event-stream`） |
| 请求体上限 | 4 MiB |

该端点**不经过控制台令牌中间件**，只认 `query.mcp.tokens`；反之控制台令牌也不能调用它。

### 1.1 Origin 校验（防 DNS rebinding）

请求带 `Origin` 头时：`Origin` 的 host 必须等于请求的 `Host`，或出现在
`query.mcp.allowed_origins` 中（可写 `https://ui.example` 或裸 host），否则 403。
不带 `Origin` 的请求（curl、Agent SDK、非浏览器客户端）直接放行。

## 2. 协议

JSON-RPC 2.0。支持单个请求与 **batch 数组**；通知（无 `id`）不产生响应体，整个 payload 只有通知时
返回 `202 Accepted`（空响应体）。

| 方法 | 说明 |
|---|---|
| `initialize` | 协商 `protocolVersion`（支持 `2025-06-18`、`2025-03-26`；其他值回落到 `2025-06-18`），返回 `capabilities:{tools:{}}`、`serverInfo`、`instructions` |
| `notifications/initialized` | 通知，返回 202 |
| `ping` | 返回 `{}` |
| `tools/list` | 返回工具清单（含 JSON Schema 与 `annotations.readOnlyHint=true`） |
| `tools/call` | `params:{name, arguments}` |

JSON-RPC 错误码仅用于**协议级**问题：

| code | 场景 |
|---|---|
| `-32700` | JSON 非法 / 空请求体 |
| `-32600` | 不是合法 JSON-RPC 2.0 请求、空 batch |
| `-32601` | 未知方法 |
| `-32602` | `tools/call` 缺 `name`、未知工具、`params` 结构非法 |

**业务错误不是协议错误**：它们作为工具结果返回，`isError:true`，内容与页面错误体完全一致：

```json
{"content":[{"type":"text","text":"{\"error\":{\"code\":\"TIME_RANGE_TOO_LARGE\",\"message\":\"…\",\"details\":{\"max_window_seconds\":21600}}}"}],
 "structuredContent":{"error":{"code":"TIME_RANGE_TOO_LARGE","message":"…","details":{"max_window_seconds":21600}}},
 "isError":true}
```

成功结果同时返回 `content:[{type:"text",text:<紧凑 JSON>}]` 与 `structuredContent`（同一个对象）。

## 3. 工具

工具与页面接口一一对应，参数名、含义、校验、窗口上限、游标、响应结构与 `docs/api.md` 完全一致。
时间参数为 **RFC3339（带偏移）或 epoch 毫秒**；响应里的时间统一为 epoch 微秒。

| 工具 | 页面接口 | 参数 |
|---|---|---|
| `search_logs` | `GET /api/v1/logs` | `from`,`to`（必填）、`app_id`、`service[]`(≤10)、`instance`、`level_min`、`q`、`trace_id`、`span_id`、`order`、`limit`、`cursor` |
| `get_log` | `GET /api/v1/logs/{id}` | `id`（必填）、`service`、`ts_us` |
| `get_log_context` | `GET /api/v1/logs/{id}/context` | `id`（必填）、`service`、`ts_us`、`before`、`after`、`scope` |
| `search_traces` | `GET /api/v1/traces` | `from`,`to`（必填）、`app_id`、`service[]`、`involved_service[]`、`name`、`status`、`min_duration_ms`、`sort`、`limit`、`cursor` |
| `get_trace` | `GET /api/v1/traces/{trace_id}` | `trace_id`,`from`,`to`（必填） |
| `list_services` | `GET /api/v1/services` | `from`,`to`（必填）、`app_id` |
| `list_service_instances` | `GET /api/v1/services/{name}/instances` | `name`（必填） |
| `stats_overview` | `GET /api/v1/stats/overview` | `from`,`to`（必填）、`service`、`step`（仅 `1h`） |
| `get_server_time` | ——（唯一新增） | 无 |

各工具的 `description` 写明了热/冷窗口差异（热表 WARN+ 即时完整；冷路径每次 ≤24h，无 `service` 时
≤6h）与 `recent_gap` 的含义：窗口包含最近约 5 分钟时可能出现 `warnings:["recent_gap"]`，该区间内
低于 `recent_gap.min_level` 的记录可能尚未进入 S3。

### 3.0 应用过滤（`app_id`）

`search_logs`、`search_traces`、`list_services` 支持可选的 `app_id`（十进制字符串或整数），但两者的过滤路径不同：

- `search_logs`、`search_traces`：解析与展开使用与页面接口**同一份实现**（`queryparams.ResolveAppFilter`），
  规则见 `docs/api.md` §3.1「应用过滤」：`app_id` 展开为该应用在 Catalog 中登记的服务，与 `service` 同时给出时
  取交集，应用无服务时返回空结果，服务数超过 10 且未用 `service` 收窄时返回 `400 INVALID_PARAM`。展开后的
  服务名与显式传入的 `service` 一样经过 §4.2 的范围校验，因此对受限 token，应用里含范围外服务时返回
  `403 FORBIDDEN_SERVICE`（用 `service` 收窄到范围内即可），MCP 没有额外的特殊处理。
- `list_services`：`app_id` 直接按应用过滤 Catalog 服务列表，再由 §4.2 的令牌范围装饰器取交集；不展开成
  `service` 列表，也不触发上述 `400`/`403`，成功时返回 `200`，结果只包含该应用且在令牌范围内的服务
  （应用无服务或全部越权时返回空列表）。

### 3.1 MCP 特有的三处差异

1. **默认页大小**：`search_logs`/`search_traces` 省略 `limit` 时使用 `query.mcp.default_limit`
   （默认 20）。显式传值时与页面一致（有效上限 `min(query.max_limit, 1000)`）。
2. **结果字节上限**：`query.mcp.max_result_bytes`（默认 65536）。超限时从 `items`/`series`/`spans`
   尾部裁剪，并加上 `truncated:true` 与 `hint`（提示用 `cursor` 翻页或缩小条件）。这是 MCP 对结果
   唯一的改写。
3. **`get_server_time`**：返回服务端时钟 `{now: RFC3339, now_ms, timezone}`，供 Agent 计算相对时间。

## 4. 鉴权、范围与限流

### 4.1 配置

```yaml
query:
  mcp:
    enabled: true                 # 默认 false
    max_result_bytes: 65536       # 默认 65536
    default_limit: 20             # 默认 20
    rate_limit_per_min: 60        # 每 token 每分钟 tools/call 次数，0 = 不限
    allowed_origins: []           # 额外的浏览器 origin（默认仅同源）
    tokens:
      - name: ci-agent            # 审计日志里的名字（不打印令牌）
        token: "…"                # 至少 16 字符，不得含 change-me 占位符
        # token_file: /etc/golog/mcp-agent.token   # 或从文件读取（二选一）
        apps: ["order-platform"]  # app 名称，展开成该 app 下的服务名
        services: ["pay-svc"]     # 额外显式服务名；与 apps 取并集
      - name: read-everything
        token_file: /etc/golog/mcp-all.token
        apps: ["*"]               # 全部权限（不注入过滤）
```

`apps` 与 `services` **至少要填一个**；两者都不写是配置错误（防止漏填变成“全权限”）。
`enabled: true` 且没有 `tokens`（且未设置 `http.auth_disabled`）同样是配置错误。
`http.auth_disabled: true` 时与现有控制台行为一致：视为全权限主体（仅开发环境）。
所有令牌以脱敏形式出现在启动日志与 `config-check` 输出中。

令牌比较使用 SHA-256 + 常量时间比较；每次 `tools/call` 记录一条结构化审计日志
（`access audit: mcp tools/call`），含 token 名、工具名、参数摘要、返回条数、耗时、
`denied`/`truncated` 计数，**不含令牌本身**。

### 4.2 service 范围规则

范围实现为 application 层的装饰器，app 名通过 `service` 表展开成服务名，结果缓存约 30s。

| 工具 | 规则 |
|---|---|
| `search_logs` | 带 `service`：逐个校验，越权返回 `403 FORBIDDEN_SERVICE`（`details.services` 列出可用服务，≤50）；不带：以允许集合作为过滤；允许集合 >10（`MaxQueryServices`）且未指定 `service` 时返回 `400 INVALID_PARAM`（`details.required=["service"]` 并列出可用服务） |
| `search_traces` | `service`/`involved_service` 同样逐个校验；不带 `service` 时以允许集合作为**根 span 的 `service` 过滤**（只列出根在范围内的链路）；列表项的 `services` 裁到集合内，裁掉了范围外服务（或已到 20 个上限）时 `span_count`/`error_count` 一并省略；集合 >10 且无 `service` 时同上要求指定 `service` |
| `get_log` / `get_log_context` | 取回记录后若其 service 不在集合内 → `404 NOT_FOUND`（不泄露存在性）；`get_log_context` 在 `scope=trace` 时会丢弃范围外服务的邻居记录 |
| `get_trace` | 去掉集合外服务的 span 并按剩余 span 重算 `services`/`span_count`/`service_stats`/`edges`/`unreported_calls` 等，附加 `redacted_spans: N`；全部被去掉 → `404 NOT_FOUND` |
| `list_services` | 只返回集合内服务 |
| `list_service_instances` | `name` 不在集合内 → `404 NOT_FOUND` |
| `stats_overview` | 带 `service` 时校验在集合内；不带时把范围内各服务的 `usage_hourly` 序列按小时相加（范围 >50 个服务需显式指定 `service`）；范围内没有服务时返回空序列 |
| `apps: ["*"]` | 完全透传，不注入、不校验 |

### 4.3 限流

按 token 的固定窗口（1 分钟）限流，默认 60 次/分钟，`0` 表示不限。超限时返回**工具结果**
`isError:true`，`error.code=RATE_LIMITED`，`details.retry_after_seconds` 给出重试等待。

## 5. Agent 配置示例

### 5.1 Claude Code

```bash
claude mcp add --transport http golog https://golog.example.com/mcp \
  --header "Authorization: Bearer <mcp_token>"
```

### 5.2 通用 JSON（`.mcp.json` / Cursor / 其他客户端）

```json
{
  "mcpServers": {
    "golog": {
      "type": "http",
      "url": "https://golog.example.com/mcp",
      "headers": { "Authorization": "Bearer <mcp_token>" }
    }
  }
}
```

建议在 Agent 指令里先调用 `get_server_time`，再以 `from/to` 绝对时间查询；遇到
`TIME_RANGE_TOO_LARGE` 用 `details.max_window_seconds` 收窄窗口，遇到 `truncated:true` 用
`next_cursor` 翻页。

## 6. 安全提示

- **令牌即权限**：持有令牌即可读取该范围**所有**日志与链路，日志中含业务数据与可能的敏感字段
  （手机号、身份证、密钥等）。请按服务拆分令牌、设置较短的 `rate_limit_per_min`，并像对待控制台
  令牌一样保管（`token_file` + 0600 权限，或密钥管理系统注入）。
- 该端点没有写操作，也不能访问管理接口；但仍应只在内网或经过鉴权的网关上暴露。
- `http.auth_disabled: true` 会让 `/mcp` 变成**完全匿名全权限**端点，仅限本地开发。
- 定期轮换令牌（删掉旧条目重启即可生效）。

## 7. 已知限制

- 无 SSE / Live Tail / 会话：每次查询都是独立的 HTTP 请求，不保证推送。
- 范围集合 >10 个服务时，列表类查询必须显式指定 `service`（页面接口一次最多 10 个服务名）。
- `stats_overview` 不带 `service` 时的范围内聚合最多对 50 个服务逐服务查询后求和；超过 50 个
  服务需指定 `service`。
- 同名服务跨多个 app 时无法区分：范围是这些 app 的并集（启动/首次解析时打印 WARN），不会阻断请求。
- `search_traces` 的范围语义是“**根 span 在范围内**”：受限令牌只列出根 span 属于范围内服务的链路。
  根在范围外、仅下游经过范围内服务的链路不会出现在列表中（`involved_service` 只是在根过滤之上再收窄）；
  但已知 `trace_id` 时仍可 `get_trace`，响应会被脱敏。列表项的 `services` 会裁到集合内；一旦裁掉了
  范围外服务（或 `services` 已达 20 个上限、无法判断是否还含范围外服务），该链路的聚合含无法读取的
  span，因而 `span_count`/`error_count` 一并省略（与页面“聚合缺失”时省略同样两个字段的语义一致）。
- `get_trace` 打码后 `depth`/`offset_us` 仍相对原始 trace 起点；若根 span 本身在范围外，响应从最早的
  剩余 span 开始，并置 `incomplete:true`、`redacted_spans>0`。
- 结果字节上限只裁剪列表尾部；单条记录（`get_log`）或单条链路对象超过上限时保留完整内容，仅附加
  `truncated:true`。
