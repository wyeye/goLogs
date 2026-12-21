// Package mcp serves the Agent-facing MCP endpoint of the query role
// (docs/mcp.md): a stateless, session-less MCP Streamable HTTP transport at
// POST /mcp with hand-written JSON-RPC 2.0.
//
// Every tool maps to the same use cases the Web UI calls through
// interfaces/http: the JSON arguments become url.Values, go through the shared
// queryparams parser and hit the very same LogsAPI/TracesAPI/CatalogAPI
// instances (optionally decorated with the token's service scope). Parameters,
// validation, window policy, cursors and response shapes therefore match the
// page exactly; only the server clock tool, the default page size and the result
// byte cap are MCP-specific.
//
// The transport is deliberately minimal: no SSE, no stdio proxy, no sessions.
package mcp

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/wyeye/goLogs/server/internal/platform/httpx"
	"github.com/wyeye/goLogs/server/internal/query/application/scope"
	queryhttp "github.com/wyeye/goLogs/server/internal/query/interfaces/http"
	"github.com/wyeye/goLogs/server/internal/query/interfaces/queryparams"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Path is the mount point of the MCP endpoint.
const Path = "/mcp"

// Protocol versions this server speaks (newest first). A client that asks for
// any other version is answered with the newest one, per the MCP negotiation
// rules.
const (
	ProtocolVersion20250618 = "2025-06-18"
	ProtocolVersion20250326 = "2025-03-26"
	LatestProtocolVersion   = ProtocolVersion20250618
	// ServerName is the MCP serverInfo name.
	ServerName = "golog-query"
)

// maxBodyBytes bounds one JSON-RPC request body.
const maxBodyBytes = 4 << 20

// Defaults of the transport (docs/mcp.md §4).
const (
	// DefaultMaxResultBytes bounds one tool result.
	DefaultMaxResultBytes = 65536
	// DefaultLimit is the page size used when a tool call omits `limit`.
	DefaultLimit = 20
	// DefaultQueryTimeout bounds one tool call.
	DefaultQueryTimeout = 30 * time.Second
)

// Token is one MCP credential with its service scope.
type Token struct {
	// Name identifies the token in the audit log.
	Name string
	// Token is the Bearer token (min 16 characters, no placeholder).
	Token string
	// Apps are the application names whose services the token may read; the
	// single value "*" means every service.
	Apps []string
	// Services are explicit service names merged into the resolved scope.
	Services []string
}

// Config configures the MCP handler. Zero values fall back to the documented
// defaults.
type Config struct {
	// Tokens are the accepted Bearer tokens (at least one unless AuthDisabled).
	Tokens []Token
	// AuthDisabled accepts every request as an unrestricted principal
	// (http.auth_disabled; development only).
	AuthDisabled bool
	// AllowedOrigins lists the extra browser origins accepted by the Origin
	// check.
	AllowedOrigins []string
	// DefaultLimit is the page size of search_logs/search_traces when `limit`
	// is omitted (default 20).
	DefaultLimit int
	// MaxLimit caps `limit` exactly like the page API (query.max_limit).
	MaxLimit int
	// MaxResultBytes bounds one tool result (default 65536).
	MaxResultBytes int
	// RateLimitPerMin bounds tools/call per token per minute (0 disables).
	RateLimitPerMin int
	// QueryTimeout bounds one tool call (default 30s).
	QueryTimeout time.Duration
	// Version is reported as serverInfo.version.
	Version string
	// Logger is the structured logger (nil means a discarding logger).
	Logger *slog.Logger
	// Clock is the time source of get_server_time, the rate limiter and the
	// audit log (nil means kernel.SystemClock).
	Clock kernel.Clock
}

// Deps are the query use cases behind the tools. They are the same interfaces
// the HTTP page handlers use, usually decorated by application/scope.
type Deps struct {
	Logs    queryhttp.LogsAPI
	Traces  queryhttp.TracesAPI
	Catalog queryhttp.CatalogAPI
	// Apps expands the app_id argument of search_logs and search_traces into
	// service names, exactly like the page API (optional: without it app_id
	// answers BACKEND_UNAVAILABLE).
	Apps queryparams.AppServices
}

// The service-scope decorators implement exactly the page use-case interfaces,
// so one decorated instance can serve the page (unscoped: no principal in the
// context) and the MCP endpoint (scoped).
var (
	_ queryhttp.LogsAPI    = (*scope.Logs)(nil)
	_ queryhttp.TracesAPI  = (*scope.Traces)(nil)
	_ queryhttp.CatalogAPI = (*scope.Catalog)(nil)
)

// Handler serves POST /mcp. It is safe for concurrent use.
type Handler struct {
	cfg    Config
	deps   Deps
	tools  map[string]*tool
	order  []*tool
	tokens []tokenEntry
	limits *rateLimiter
}

// tokenEntry is one hashed credential.
type tokenEntry struct {
	name      string
	sum       [sha256.Size]byte
	principal scope.Principal
}

// New validates the configuration and returns the handler.
func New(cfg Config, deps Deps) (*Handler, error) {
	switch {
	case deps.Logs == nil:
		return nil, errors.New("query/mcp: nil LogsAPI")
	case deps.Traces == nil:
		return nil, errors.New("query/mcp: nil TracesAPI")
	case deps.Catalog == nil:
		return nil, errors.New("query/mcp: nil CatalogAPI")
	}
	if cfg.MaxLimit < 0 {
		return nil, fmt.Errorf("query/mcp: MaxLimit must be >= 0, got %d", cfg.MaxLimit)
	}
	if cfg.MaxLimit == 0 {
		cfg.MaxLimit = queryhttp.DefaultMaxLimit
	}
	if cfg.MaxLimit > queryhttp.DefaultMaxLimit {
		cfg.MaxLimit = queryhttp.DefaultMaxLimit
	}
	if cfg.DefaultLimit < 0 {
		return nil, fmt.Errorf("query/mcp: DefaultLimit must be >= 0, got %d", cfg.DefaultLimit)
	}
	if cfg.DefaultLimit == 0 {
		cfg.DefaultLimit = DefaultLimit
	}
	if cfg.DefaultLimit > cfg.MaxLimit {
		return nil, fmt.Errorf("query/mcp: DefaultLimit must be in [1,%d], got %d", cfg.MaxLimit, cfg.DefaultLimit)
	}
	if cfg.MaxResultBytes < 0 {
		return nil, fmt.Errorf("query/mcp: MaxResultBytes must be >= 0, got %d", cfg.MaxResultBytes)
	}
	if cfg.MaxResultBytes == 0 {
		cfg.MaxResultBytes = DefaultMaxResultBytes
	}
	if cfg.RateLimitPerMin < 0 {
		return nil, fmt.Errorf("query/mcp: RateLimitPerMin must be >= 0, got %d", cfg.RateLimitPerMin)
	}
	if cfg.QueryTimeout < 0 {
		return nil, fmt.Errorf("query/mcp: QueryTimeout must be >= 0, got %s", cfg.QueryTimeout)
	}
	if cfg.QueryTimeout == 0 {
		cfg.QueryTimeout = DefaultQueryTimeout
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	if cfg.Clock == nil {
		cfg.Clock = kernel.SystemClock{}
	}
	h := &Handler{
		cfg:    cfg,
		deps:   deps,
		tools:  make(map[string]*tool),
		limits: newRateLimiter(cfg.RateLimitPerMin),
	}
	for _, tok := range cfg.Tokens {
		name := strings.TrimSpace(tok.Name)
		token := strings.TrimSpace(tok.Token)
		if token == "" {
			return nil, fmt.Errorf("query/mcp: token %q is empty", name)
		}
		if name == "" {
			return nil, errors.New("query/mcp: a token has an empty name")
		}
		h.tokens = append(h.tokens, tokenEntry{
			name: name,
			sum:  sha256.Sum256([]byte(token)),
			principal: scope.Principal{
				Name:     name,
				Apps:     append([]string(nil), tok.Apps...),
				Services: append([]string(nil), tok.Services...),
			},
		})
	}
	if len(h.tokens) == 0 && !cfg.AuthDisabled {
		return nil, errors.New("query/mcp: at least one token is required unless AuthDisabled is set")
	}
	h.registerTools()
	return h, nil
}

// allowedOrigins normalises the configured origins for comparison.
func (h *Handler) allowedOrigins() []string {
	out := make([]string, 0, len(h.cfg.AllowedOrigins))
	for _, raw := range h.cfg.AllowedOrigins {
		if origin := strings.TrimSpace(raw); origin != "" {
			out = append(out, origin)
		}
	}
	return out
}

// ServeHTTP implements the MCP Streamable HTTP transport (docs/mcp.md §2).
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		h.writeHTTPError(w, http.StatusMethodNotAllowed, httpx.CodeInvalidParam,
			"the MCP endpoint accepts POST only (Streamable HTTP, no SSE)", nil)
		return
	}
	if !h.originAllowed(r) {
		h.writeHTTPError(w, http.StatusForbidden, httpx.CodeForbidden,
			"cross-origin request rejected by the MCP origin check", nil)
		return
	}
	principal, ok := h.authenticate(r)
	if !ok {
		w.Header().Set("WWW-Authenticate", `Bearer realm="golog-mcp"`)
		h.writeHTTPError(w, http.StatusUnauthorized, httpx.CodeUnauthorized,
			"the MCP token is missing or invalid", map[string]any{"hint": "send Authorization: Bearer <mcp_token>"})
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes+1))
	if err != nil {
		h.writeHTTPError(w, http.StatusBadRequest, httpx.CodeInvalidParam, "cannot read the request body", nil)
		return
	}
	if len(body) > maxBodyBytes {
		h.writeHTTPError(w, http.StatusRequestEntityTooLarge, httpx.CodeInvalidParam,
			"the JSON-RPC request body is too large", map[string]any{"max_bytes": maxBodyBytes})
		return
	}
	ctx := scope.WithPrincipal(r.Context(), principal)
	payload, ok := h.handle(ctx, body)
	if !ok {
		// Only notifications and responses: 202 with no body.
		w.WriteHeader(http.StatusAccepted)
		return
	}
	w.Header().Set("Content-Type", httpx.ContentTypeJSON)
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(payload)
}

// authenticate resolves the Bearer token to a principal. Every configured token
// is compared in constant time, without an early exit.
func (h *Handler) authenticate(r *http.Request) (scope.Principal, bool) {
	if h.cfg.AuthDisabled {
		return scope.Principal{Name: "auth-disabled", Apps: []string{"*"}}, true
	}
	token, ok := bearerToken(r.Header.Get("Authorization"))
	if !ok {
		return scope.Principal{}, false
	}
	sum := sha256.Sum256([]byte(token))
	idx := -1
	for i := range h.tokens {
		if subtle.ConstantTimeCompare(sum[:], h.tokens[i].sum[:]) == 1 {
			idx = i
		}
	}
	if idx < 0 {
		return scope.Principal{}, false
	}
	return h.tokens[idx].principal, true
}

// originAllowed enforces the DNS-rebinding protection of the MCP transport: a
// request that carries an Origin header must be same-origin (Origin host equals
// the request Host) or be listed in query.mcp.allowed_origins. Requests without
// an Origin header (curl, agents, non-browser clients) are accepted.
func (h *Handler) originAllowed(r *http.Request) bool {
	raw := strings.TrimSpace(r.Header.Get("Origin"))
	if raw == "" {
		return true
	}
	origin, err := url.Parse(raw)
	if err != nil || origin.Host == "" {
		return false
	}
	if strings.EqualFold(origin.Host, r.Host) {
		return true
	}
	for _, allowed := range h.allowedOrigins() {
		if strings.EqualFold(allowed, raw) {
			return true
		}
		if !strings.Contains(allowed, "://") && strings.EqualFold(allowed, origin.Host) {
			return true
		}
	}
	return false
}

// writeHTTPError writes a transport-level error envelope (docs/api.md §1.1).
func (h *Handler) writeHTTPError(w http.ResponseWriter, status int, code, message string, details any) {
	httpx.JSONError(w, status, code, message, details)
}

// bearerToken parses `Authorization: Bearer <token>` (scheme case-insensitive).
func bearerToken(header string) (string, bool) {
	scheme, rest, ok := strings.Cut(strings.TrimSpace(header), " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return "", false
	}
	token := strings.TrimSpace(rest)
	if token == "" {
		return "", false
	}
	return token, true
}

// audit records one tools/call (docs/mcp.md §4). It never logs the token: only
// its configured name.
func (h *Handler) audit(ctx context.Context, principal scope.Principal, toolName, args string, items, truncated int, denied bool, elapsed time.Duration) {
	h.cfg.Logger.InfoContext(ctx, "access audit: mcp tools/call",
		"token", principal.Name,
		"tool", toolName,
		"args", args,
		"items", items,
		"truncated", truncated,
		"denied", denied,
		"elapsed_ms", elapsed.Milliseconds(),
	)
}

// argsSummary renders the JSON arguments of one call for the audit log, bounded
// to a short string (no token can appear in tool arguments).
func argsSummary(raw map[string]json.RawMessage) string {
	if len(raw) == 0 {
		return "{}"
	}
	const max = 512
	data, err := json.Marshal(raw)
	if err != nil {
		return "{}"
	}
	if len(data) > max {
		return string(data[:max]) + "…"
	}
	return string(data)
}

// countResultItems reports how many items a tool result carries (1 for single
// objects such as get_log/get_trace).
func countResultItems(raw []byte) int {
	var obj map[string]json.RawMessage
	if json.Unmarshal(raw, &obj) != nil {
		return 1
	}
	for _, key := range []string{"items", "series", "spans"} {
		if arr, ok := obj[key]; ok {
			var list []json.RawMessage
			if json.Unmarshal(arr, &list) == nil {
				return len(list)
			}
		}
	}
	return 1
}
