package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/wyeye/goLogs/server/internal/platform/httpx"
	"github.com/wyeye/goLogs/server/internal/query/application/scope"
	"github.com/wyeye/goLogs/server/internal/query/interfaces/queryerror"
)

// JSON-RPC 2.0 error codes used by this transport. Business errors are NOT
// reported here: they travel as a tool result with isError=true (docs/mcp.md
// §2). Only structural problems (bad JSON, unknown method, unknown tool,
// malformed params) use a protocol error.
const (
	codeParseError     = -32700
	codeInvalidRequest = -32600
	codeMethodNotFound = -32601
	codeInvalidParams  = -32602
	codeInternalError  = -32603
	codeRateLimited    = -32000
)

// Transport bounds: a batch may carry at most maxBatchItems requests and the
// whole response may not exceed maxBatchResponseBytes.
const (
	maxBatchItems         = 20
	maxBatchResponseBytes = 1 << 20
)

// rpcRequest is one JSON-RPC request or notification.
type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

// isNotification reports a request without an id.
func (r rpcRequest) isNotification() bool { return len(r.ID) == 0 }

// rpcResponse is one JSON-RPC response.
type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

// rpcError is the JSON-RPC error object.
type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

// handle decodes and serves one payload (single request or batch). It reports
// false when the payload produced no response body at all (notifications only).
func (h *Handler) handle(ctx context.Context, body []byte) (json.RawMessage, bool) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return mustMarshal(h.errorResponse(nil, codeParseError, "empty request body", nil)), true
	}
	if trimmed[0] == '[' {
		var raws []json.RawMessage
		if err := json.Unmarshal(trimmed, &raws); err != nil {
			return mustMarshal(h.errorResponse(nil, codeParseError, "invalid JSON: "+err.Error(), nil)), true
		}
		if len(raws) == 0 {
			return mustMarshal(h.errorResponse(nil, codeInvalidRequest, "an empty batch is not a valid request", nil)), true
		}
		if len(raws) > maxBatchItems {
			return mustMarshal(h.errorResponse(nil, codeInvalidRequest,
				fmt.Sprintf("batch has %d requests, limit is %d", len(raws), maxBatchItems), nil)), true
		}
		out := make([]json.RawMessage, 0, len(raws))
		totalBytes := 2 // '[' and ']'
		for _, raw := range raws {
			resp, ok := h.handleOne(ctx, raw)
			if ok {
				totalBytes += len(resp)
				if len(out) > 0 {
					totalBytes++ // comma
				}
				if totalBytes > maxBatchResponseBytes {
					return mustMarshal(h.errorResponse(nil, codeInternalError,
						fmt.Sprintf("batch response exceeds %d bytes", maxBatchResponseBytes), nil)), true
				}
				out = append(out, resp)
			}
		}
		if len(out) == 0 {
			return nil, false
		}
		return mustMarshal(out), true
	}
	return h.handleOne(ctx, trimmed)
}

// handleOne decodes and serves a single JSON-RPC request.
func (h *Handler) handleOne(ctx context.Context, raw json.RawMessage) (json.RawMessage, bool) {
	var req rpcRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		// Valid JSON with a field of the wrong type (jsonrpc/method number,
		// object, array, ...) is a structurally invalid request (-32600), not a
		// JSON syntax error (-32700).
		var typeErr *json.UnmarshalTypeError
		if errors.As(err, &typeErr) {
			return mustMarshal(h.errorResponse(nil, codeInvalidRequest, "invalid JSON-RPC request: "+err.Error(), nil)), true
		}
		return mustMarshal(h.errorResponse(nil, codeParseError, "invalid JSON: "+err.Error(), nil)), true
	}
	if req.JSONRPC != "2.0" || req.Method == "" {
		return mustMarshal(h.errorResponse(req.ID, codeInvalidRequest, `not a JSON-RPC 2.0 request (want jsonrpc:"2.0" and a method)`, nil)), true
	}
	// Rate-limit every JSON-RPC method, not only tools/call (which keeps its
	// tool-result RATE_LIMITED response so agents see the page error envelope).
	if req.Method != "tools/call" {
		principal, _ := scope.PrincipalFrom(ctx)
		if retry, ok := h.limits.allow(principal.Name, h.cfg.Clock.Now()); !ok {
			if req.isNotification() {
				return nil, false
			}
			return mustMarshal(h.errorResponse(req.ID, codeRateLimited,
				"the MCP token reached query.mcp.rate_limit_per_min; retry shortly",
				map[string]any{"retry_after_seconds": retry, "limit_per_min": h.cfg.RateLimitPerMin})), true
		}
	}
	switch req.Method {
	case "initialize":
		result, rerr := h.initialize(req.Params)
		return h.finish(req, result, rerr)
	case "notifications/initialized":
		// A notification carries no id; a client that sends an id anyway gets an
		// empty result instead of silence.
		if req.isNotification() {
			return nil, false
		}
		return h.finish(req, nil, nil)
	case "notifications/cancelled":
		return nil, false
	case "ping":
		return h.finish(req, json.RawMessage(`{}`), nil)
	case "tools/list":
		return h.finish(req, mustMarshal(map[string]any{"tools": h.toolDefinitions()}), nil)
	case "tools/call":
		return h.callTool(ctx, req)
	default:
		if req.isNotification() {
			return nil, false
		}
		return mustMarshal(h.errorResponse(req.ID, codeMethodNotFound, "unknown method: "+req.Method,
			map[string]any{"method": req.Method})), true
	}
}

// finish renders a successful response (or the protocol error rerr). A
// notification never produces a response.
func (h *Handler) finish(req rpcRequest, result json.RawMessage, rerr *rpcError) (json.RawMessage, bool) {
	if req.isNotification() {
		return nil, false
	}
	if rerr != nil {
		return mustMarshal(&rpcResponse{JSONRPC: "2.0", ID: req.ID, Error: rerr}), true
	}
	return mustMarshal(&rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: result}), true
}

// initializeResult is the MCP initialize result.
type initializeResult struct {
	ProtocolVersion string         `json:"protocolVersion"`
	Capabilities    map[string]any `json:"capabilities"`
	ServerInfo      serverInfo     `json:"serverInfo"`
	Instructions    string         `json:"instructions"`
}

// serverInfo identifies this server.
type serverInfo struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

// initializeParams is the client half of initialize.
type initializeParams struct {
	ProtocolVersion string          `json:"protocolVersion"`
	Capabilities    json.RawMessage `json:"capabilities"`
	ClientInfo      json.RawMessage `json:"clientInfo"`
}

// instructions tells the agent how to use the tools (docs/mcp.md §2).
const instructions = `goLogs read-only log/trace query API.
Order of use: call get_server_time first to learn the server clock, then compute absolute windows.
Times: RFC3339 with an offset (2025-01-01T10:00:00+08:00) or epoch milliseconds; a query requires from and to ([from,to)).
Every data tool mirrors the Web UI: same parameters, same window limits, same errors. On an isError result read error.code/error.message/error.details and act on it (e.g. TIME_RANGE_TOO_LARGE -> use details.max_window_seconds; SCAN_BUDGET_EXCEEDED -> add a service or narrow the window).
Hot (WARN+) data is complete immediately; cold (S3) segments are sealed with a lag, so a window that reaches into the last ~5 minutes may carry warnings=["recent_gap"] and recent_gap{from_us,to_us,min_level}: records below min_level in that interval may be missing. stats.scan_truncated=true or warnings=["scan_truncated"] means the result may be incomplete.
Pagination: pass next_cursor as cursor with the SAME filters; cursors expire after 15 minutes.
A result with truncated=true was cut by query.mcp.max_result_bytes: page with cursor (logs/traces) or narrow the filters.`

// initialize negotiates the protocol version and advertises the tools
// capability.
func (h *Handler) initialize(raw json.RawMessage) (json.RawMessage, *rpcError) {
	var p initializeParams
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &p); err != nil {
			return nil, &rpcError{Code: codeInvalidParams, Message: "invalid initialize params: " + err.Error()}
		}
	}
	version := LatestProtocolVersion
	switch p.ProtocolVersion {
	case ProtocolVersion20250618, ProtocolVersion20250326:
		version = p.ProtocolVersion
	}
	serverVersion := h.cfg.Version
	if serverVersion == "" {
		serverVersion = "dev"
	}
	return mustMarshal(initializeResult{
		ProtocolVersion: version,
		Capabilities:    map[string]any{"tools": map[string]any{}},
		ServerInfo:      serverInfo{Name: ServerName, Version: serverVersion},
		Instructions:    instructions,
	}), nil
}

// callResult is one tools/call result.
type callResult struct {
	Content           []content       `json:"content"`
	StructuredContent json.RawMessage `json:"structuredContent,omitempty"`
	IsError           bool            `json:"isError,omitempty"`
}

// content is a text content block.
type content struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// callParams is the tools/call request payload.
type callParams struct {
	Name      string                     `json:"name"`
	Arguments map[string]json.RawMessage `json:"arguments"`
}

// callTool implements tools/call (docs/mcp.md §3).
func (h *Handler) callTool(ctx context.Context, req rpcRequest) (json.RawMessage, bool) {
	var p callParams
	if len(req.Params) > 0 {
		if err := json.Unmarshal(req.Params, &p); err != nil {
			return mustMarshal(h.errorResponse(req.ID, codeInvalidParams, "invalid tools/call params: "+err.Error(), nil)), true
		}
	}
	if p.Name == "" {
		return mustMarshal(h.errorResponse(req.ID, codeInvalidParams, "tools/call requires a tool name", nil)), true
	}
	t := h.tools[p.Name]
	if t == nil {
		return mustMarshal(h.errorResponse(req.ID, codeInvalidParams, "unknown tool: "+p.Name,
			map[string]any{"tool": p.Name})), true
	}
	if req.isNotification() {
		// A tools/call is never a notification; ignore one that carries no id
		// instead of running a query whose result nobody reads.
		return nil, false
	}
	principal, _ := scope.PrincipalFrom(ctx)
	if retry, ok := h.limits.allow(principal.Name, h.cfg.Clock.Now()); !ok {
		h.audit(ctx, principal, p.Name, argsSummary(p.Arguments), 0, 0, true, 0)
		return h.finish(req, mustMarshal(h.errorToolResult(&queryerror.Error{
			Status:  429,
			Code:    httpx.CodeRateLimited,
			Message: "the MCP token reached query.mcp.rate_limit_per_min; retry shortly",
			Details: map[string]any{"retry_after_seconds": retry, "limit_per_min": h.cfg.RateLimitPerMin},
		})), nil)
	}

	v, aerr := decodeArgs(t.args, p.Arguments)
	if aerr != nil {
		elapsed := h.cfg.Clock.Now().Sub(h.cfg.Clock.Now())
		h.audit(ctx, principal, p.Name, argsSummary(p.Arguments), 0, 0, true, elapsed)
		return h.finish(req, mustMarshal(h.errorToolResult(aerr)), nil)
	}

	started := h.cfg.Clock.Now()
	callCtx, cancel := context.WithTimeout(ctx, h.cfg.QueryTimeout)
	defer cancel()
	value, aerr := t.call(h, callCtx, v)
	elapsed := h.cfg.Clock.Now().Sub(started)
	if aerr != nil {
		h.audit(ctx, principal, p.Name, argsSummary(p.Arguments), 0, 0, true, elapsed)
		return h.finish(req, mustMarshal(h.errorToolResult(aerr)), nil)
	}
	raw, err := json.Marshal(value)
	if err != nil {
		internal := queryerror.Map(fmt.Errorf("query/mcp: marshal %s result: %w", p.Name, err))
		h.audit(ctx, principal, p.Name, argsSummary(p.Arguments), 0, 0, true, elapsed)
		return h.finish(req, mustMarshal(h.errorToolResult(internal)), nil)
	}
	raw, truncated := h.fitResult(raw)
	h.audit(ctx, principal, p.Name, argsSummary(p.Arguments), countResultItems(raw), truncated, false, elapsed)
	return h.finish(req, mustMarshal(h.okToolResult(raw)), nil)
}

// errorResponse builds one JSON-RPC error response.
func (h *Handler) errorResponse(id json.RawMessage, code int, message string, data any) *rpcResponse {
	if id == nil {
		id = json.RawMessage("null")
	}
	return &rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: code, Message: message, Data: data}}
}

// mustMarshal marshals v, panicking only on an impossible encoding error (all
// values are JSON-safe structs built by this package).
func mustMarshal(v any) json.RawMessage {
	data, err := json.Marshal(v)
	if err != nil {
		panic("query/mcp: marshal response: " + err.Error())
	}
	return data
}

// formatInt renders an int for url.Values.
func formatInt(v int) string { return strconv.Itoa(v) }
