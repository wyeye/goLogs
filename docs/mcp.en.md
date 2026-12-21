# MCP Read-Only Query Service

English | [简体中文](mcp.md)

The `query` role can optionally mount an AI-agent-facing **MCP (Model Context Protocol) Streamable HTTP** endpoint at `POST /mcp`. It lets agents read logs and traces with the **exact same query semantics** as the Web Console — the same application services, parameter parsing, window policies, cursors, and response shapes — plus per-token **service scope filtering**.

Design trade-offs:

- **Stateless, sessionless**: does not require `Mcp-Session-Id` and does not serve SSE streams (`GET /mcp` returns `405`).
- **Read-only**: does not expose Live Tail, admin endpoints (apps/keys/rules), or `/ops` endpoints.
- **Zero extra dependencies**: minimal hand-written JSON-RPC 2.0 implementation.
- Shares the same service instances as the Web Console; when `query.mcp.enabled=false`, the endpoint is not mounted at all.

## 1. Endpoint

| Item | Value |
|---|---|
| Path | `POST /mcp` (other methods return `405` with `Allow: POST`). When `http.base_path` is set, mounted at `<base_path>/mcp`, e.g. `/gologs/mcp` ([operations.md](operations.md) §2.4). |
| Authentication | `Authorization: Bearer <query.mcp.tokens[].token>` (missing/invalid returns `401 UNAUTHORIZED`). |
| Session | None (neither returns nor validates `Mcp-Session-Id`). |
| Content-Type | `application/json` (`text/event-stream` is not supported). |
| Max Request Body | 4 MiB |

This endpoint **bypasses the console token middleware** and only accepts `query.mcp.tokens`; conversely, console tokens cannot call `/mcp`.

### 1.1 Origin Validation (DNS Rebinding Protection)

When a request includes an `Origin` header, its host must match the request's `Host` header or appear in `query.mcp.allowed_origins` (either a full origin such as `https://ui.example` or a bare host); otherwise the server responds with `403`. Requests without an `Origin` header (curl, agent SDKs, non-browser clients) are allowed.

## 2. Protocol

JSON-RPC 2.0. Supports both single requests and **batch arrays**. Notifications (requests without `id`) produce no response item; if the entire payload consists only of notifications, the server returns `202 Accepted` with an empty body.

| Method | Description |
|---|---|
| `initialize` | Negotiates `protocolVersion` (supports `2025-06-18` and `2025-03-26`; other values fall back to `2025-06-18`), returns `capabilities:{tools:{}}`, `serverInfo`, and `instructions`. |
| `notifications/initialized` | Notification; returns `202`. |
| `ping` | Returns `{}`. |
| `tools/list` | Returns the tool list (including JSON Schemas and `annotations.readOnlyHint=true`). |
| `tools/call` | `params:{name, arguments}`. |

JSON-RPC error codes are used strictly for **protocol-level** errors:

| Code | Condition |
|---|---|
| `-32700` | Invalid JSON / empty request body |
| `-32600` | Invalid JSON-RPC 2.0 request / empty batch |
| `-32601` | Unknown method |
| `-32602` | `tools/call` missing `name`, unknown tool, or invalid `params` structure |

**Application/business errors are not protocol errors**: they are returned as tool results with `isError:true` and the exact same error payload as the HTTP API:

```json
{"content":[{"type":"text","text":"{\"error\":{\"code\":\"TIME_RANGE_TOO_LARGE\",\"message\":\"…\",\"details\":{\"max_window_seconds\":21600}}}"}],
 "structuredContent":{"error":{"code":"TIME_RANGE_TOO_LARGE","message":"…","details":{"max_window_seconds":21600}}},
 "isError":true}
```

Successful results return both `content:[{type:"text",text:<compact JSON>}]` and `structuredContent` (the same object).

## 3. Tools

Each tool maps 1-to-1 to a Web Console HTTP endpoint with identical parameter names, semantics, validation, window caps, cursors, and response structures (see [docs/api.md](api.md)). Time parameters accept **RFC3339 (with offset) or epoch milliseconds**; timestamps in responses are epoch microseconds.

| Tool | HTTP Endpoint | Parameters |
|---|---|---|
| `search_logs` | `GET /api/v1/logs` | `from`, `to` (required), `app_id`, `service[]` (≤10), `instance`, `level_min`, `q`, `trace_id`, `span_id`, `order`, `limit`, `cursor` |
| `get_log` | `GET /api/v1/logs/{id}` | `id` (required), `service`, `ts_us` |
| `get_log_context` | `GET /api/v1/logs/{id}/context` | `id` (required), `service`, `ts_us`, `before`, `after`, `scope` |
| `search_traces` | `GET /api/v1/traces` | `from`, `to` (required), `app_id`, `service[]`, `involved_service[]`, `name`, `status`, `min_duration_ms`, `sort`, `limit`, `cursor` |
| `get_trace` | `GET /api/v1/traces/{trace_id}` | `trace_id`, `from`, `to` (required) |
| `list_services` | `GET /api/v1/services` | `from`, `to` (required), `app_id` |
| `list_service_instances` | `GET /api/v1/services/{name}/instances` | `name` (required) |
| `stats_overview` | `GET /api/v1/stats/overview` | `from`, `to` (required), `service`, `step` (`1h` only) |
| `get_server_time` | — (only MCP-specific tool) | None |

Each tool's `description` documents the hot/cold window differences (hot tables have immediate complete `WARN+` logs; cold queries are capped at ≤24h per query, or ≤6h without `service`) and the meaning of `recent_gap`: when the queried window includes roughly the last 5 minutes, `warnings:["recent_gap"]` may appear to indicate that records below `recent_gap.min_level` may not yet be sealed to S3.

### 3.0 Application Filter (`app_id`)

`search_logs`, `search_traces`, and `list_services` accept an optional `app_id` (decimal string or integer), but they filter along different paths:

- `search_logs` and `search_traces`: parsing and expansion share the **exact same implementation** (`queryparams.ResolveAppFilter`) as the HTTP API (see [docs/api.md](api.md) §3.1): `app_id` expands to the services registered under that app in the Catalog, intersects with `service` if both are given, returns an empty result if the app has no services, and returns `400 INVALID_PARAM` if the expanded list exceeds 10 services without narrowing via `service`. Expanded service names pass through the same §4.2 scope check as explicitly provided `service` values: for a scoped token, if an app contains out-of-scope services, the call returns `403 FORBIDDEN_SERVICE` (narrow with `service` to stay within scope) — MCP applies no special exception.
- `list_services`: `app_id` filters the Catalog service list directly by application, and the §4.2 token-scope decorator then intersects the result with the allowed service set. It does not expand into a `service` list and does not trigger the `400`/`403` rules above; it returns `200` containing only services of that app that are also in token scope (an empty list when the app has no services or none are in scope).

### 3.1 Three MCP-Specific Differences

1. **Default page size**: when `search_logs`/`search_traces` omits `limit`, `query.mcp.default_limit` (default `20`) is used. Explicit values follow the HTTP API cap (`min(query.max_limit, 1000)`).
2. **Result byte cap**: `query.mcp.max_result_bytes` (default `65536`). When exceeded, list results are trimmed from the tail of `items`/`series`/`spans` and annotated with `truncated:true` and a `hint` (suggesting pagination via `cursor` or narrowing filters). This is the only rewrite MCP performs on query results.
3. **`get_server_time`**: returns the server clock `{now: RFC3339, now_ms, timezone}` so agents can compute relative time windows reliably.

## 4. Authentication, Scoping & Rate Limiting

### 4.1 Configuration

```yaml
query:
  mcp:
    enabled: true                 # default false
    max_result_bytes: 65536       # default 65536
    default_limit: 20             # default 20
    rate_limit_per_min: 60        # tools/call per token per minute, 0 = unlimited
    allowed_origins: []           # extra browser origins (same-origin only by default)
    tokens:
      - name: ci-agent            # audit log identifier (never prints the token)
        token: "…"                # at least 16 chars, must not contain "change-me"
        # token_file: /etc/golog/mcp-agent.token   # or load from file (mutually exclusive)
        apps: ["order-platform"]  # app names expanded to their registered services
        services: ["pay-svc"]     # extra explicit services; unioned with apps
      - name: read-everything
        token_file: /etc/golog/mcp-all.token
        apps: ["*"]               # full read access (no scope filter injected)
```

At least one of `apps` or `services` **must be set**; omitting both is a configuration error (preventing accidental full access). Setting `enabled: true` with no `tokens` (unless `http.auth_disabled: true`) is also a configuration error. When `http.auth_disabled: true` (development only), `/mcp` treats callers as full-access principals, matching the Web Console behavior. All tokens are redacted in startup logs and `config-check` output.

Token comparison uses SHA-256 + constant-time comparison. Every `tools/call` emits a structured audit log entry (`access audit: mcp tools/call`) recording the token name, tool name, argument summary, returned item count, latency, and `denied`/`truncated` flags — **never the token itself**.

### 4.2 Service Scope Rules

Scoping is enforced as an application-layer decorator. App names are expanded into service names via the `service` table and cached for ~30s.

| Tool | Rule |
|---|---|
| `search_logs` | With `service`: each value is checked; unauthorized services return `403 FORBIDDEN_SERVICE` (`details.services` lists up to 50 allowed services). Without `service`: the allowed set is injected as the filter; if the allowed set has >10 services (`MaxQueryServices`), returns `400 INVALID_PARAM` (`details.required=["service"]` plus allowed services). |
| `search_traces` | `service` and `involved_service` are checked item by item. Without `service`, the allowed set filters the **root span's `service`** (only traces whose root is in scope are listed). Each item's `services` list is trimmed to the allowed set; if any out-of-scope service was trimmed (or the 20-service cap was reached), `span_count` and `error_count` are omitted. Allowed sets >10 require an explicit `service`. |
| `get_log` / `get_log_context` | After fetching, if the record's service is outside the allowed set → `404 NOT_FOUND` (does not leak existence). `get_log_context` with `scope=trace` drops neighbor records from out-of-scope services. |
| `get_trace` | Strips spans from out-of-scope services and recomputes `services`, `span_count`, `service_stats`, `edges`, `unreported_calls`, etc. from the remaining spans, adding `redacted_spans: N`. If all spans are stripped → `404 NOT_FOUND`. |
| `list_services` | Returns only services in the allowed set. |
| `list_service_instances` | If `name` is outside the allowed set → `404 NOT_FOUND`. |
| `stats_overview` | With `service`: checks membership in the allowed set. Without `service`: sums per-hour `usage_hourly` series across all allowed services (if >50 services are in scope, an explicit `service` is required); returns an empty series if no services are in scope. |
| `apps: ["*"]` | Full pass-through — no filter injected, no scope check. |

### 4.3 Rate Limiting

Fixed 1-minute window per token, defaulting to 60 `tools/call` requests/minute (`0` disables the limit). When exceeded, returns a **tool result** with `isError:true`, `error.code=RATE_LIMITED`, and `details.retry_after_seconds`.

## 5. Agent Client Examples

### 5.1 Claude Code

```bash
claude mcp add --transport http golog https://golog.example.com/mcp \
  --header "Authorization: Bearer <mcp_token>"
```

### 5.2 Generic JSON (`.mcp.json` / Cursor / Other Clients)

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

Recommended agent prompt guidance: call `get_server_time` first to establish absolute `from`/`to` timestamps; on `TIME_RANGE_TOO_LARGE`, narrow the window using `details.max_window_seconds`; on `truncated:true`, paginate using `next_cursor`.

## 6. Security Notes

- **Tokens grant read access to log payloads**: anyone holding a token can read **all** logs and traces within its scope, which may contain business data or sensitive fields (phone numbers, IDs, credentials, etc.). Issue least-privilege per-service tokens, keep `rate_limit_per_min` tight, and protect tokens just like console tokens (`token_file` with `0600` permissions or secret manager injection).
- The endpoint has no write operations and cannot access admin APIs, yet it should still only be exposed on private networks or behind an authenticated gateway.
- `http.auth_disabled: true` turns `/mcp` into an **anonymous full-access** endpoint — local development only.
- Rotate tokens periodically (remove the old entry and restart to take effect).

## 7. Known Limitations

- No SSE / Live Tail / sessions: every call is an independent HTTP request with no server push.
- When a token's allowed scope exceeds 10 services, list queries must pass `service` explicitly (the HTTP API allows at most 10 services per query).
- Unscoped `stats_overview` aggregates up to 50 services by querying each service and summing hourly buckets; scopes >50 services require an explicit `service`.
- Identical service names shared across multiple apps cannot be disambiguated: the scope is the union of those apps (a `WARN` is logged at startup/first resolution; requests are not blocked).
- `search_traces` scoping uses **"root span in scope"**: a scoped token only lists traces whose root span belongs to an allowed service. Traces whose root is out of scope and that only pass through an allowed service downstream are not listed (`involved_service` only narrows further on top of the root filter). However, if the `trace_id` is already known, `get_trace` still works and redacts out-of-scope spans. Each list item's `services` is trimmed to the allowed set; whenever out-of-scope services are trimmed (or the 20-service cap is hit so out-of-scope membership cannot be ruled out), `span_count` and `error_count` are omitted (matching the Web Console behavior when aggregate stats are incomplete).
- After `get_trace` redaction, `depth` and `offset_us` remain relative to the original trace start; if the root span itself was out of scope, the response starts at the earliest remaining span with `incomplete:true` and `redacted_spans>0`.
- `max_result_bytes` only trims list tails; if a single record (`get_log`) or single trace object exceeds the cap, its full content is preserved with `truncated:true` attached.
