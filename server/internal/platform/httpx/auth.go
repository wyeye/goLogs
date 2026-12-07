package httpx

import (
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
	"strings"
)

// ConsoleAuth protects the console/query APIs with one of the configured
// deployment tokens (docs/architecture.md §8: the first release authenticates
// the UI and the API with a static console token).
//
// The token is expected in `Authorization: Bearer <token>`. Tokens are compared
// in constant time against every configured value (the loop never exits early).
// An empty token list rejects every request with 401 unless AuthDisabled is
// used for local development.
func ConsoleAuth(tokens []string, opts ...AuthOption) func(http.Handler) http.Handler {
	cfg := authConfig{}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	for _, raw := range tokens {
		token := strings.TrimSpace(raw)
		if token == "" {
			continue
		}
		cfg.hashes = append(cfg.hashes, sha256.Sum256([]byte(token)))
	}
	return func(next http.Handler) http.Handler {
		if next == nil {
			next = http.NotFoundHandler()
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if cfg.disabled {
				next.ServeHTTP(w, r)
				return
			}
			token, ok := cfg.acceptedToken(r)
			if !ok {
				unauthorized(w, "console token is missing")
				return
			}
			if !cfg.matches(token) {
				unauthorized(w, "console token is invalid")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// AuthOption customises ConsoleAuth.
type AuthOption func(*authConfig)

type authConfig struct {
	// disabled turns authentication off (development / single-user setups).
	disabled bool
	// hashes holds the SHA-256 digests of the configured tokens.
	hashes [][sha256.Size]byte
	// queryTokenPrefixes lists the path prefixes that also accept `?token=`.
	queryTokenPrefixes []string
}

// AuthDisabled disables authentication entirely. It exists for local
// development only; never enable it in production (docs/architecture.md §8).
func AuthDisabled() AuthOption {
	return func(c *authConfig) { c.disabled = true }
}

// AllowQueryToken additionally accepts the console token as the `token` query
// parameter for GET requests whose path starts with one of the given prefixes.
// It exists because the browser EventSource API cannot set request headers, so
// the live-tail SSE endpoint (docs/api.md §3.5) has no other way to
// authenticate. Tokens accepted this way are stripped from the request logs.
func AllowQueryToken(pathPrefix ...string) AuthOption {
	return func(c *authConfig) {
		for _, p := range pathPrefix {
			if p = strings.TrimSpace(p); p != "" {
				c.queryTokenPrefixes = append(c.queryTokenPrefixes, p)
			}
		}
	}
}

// acceptedToken extracts the token from the request, falling back to the
// `?token=` parameter for GET requests on an AllowQueryToken prefix. The
// fallback token is a credential too: RequestLog strips it from every logged
// query string (see redactQuery).
func (c authConfig) acceptedToken(r *http.Request) (string, bool) {
	if token, ok := bearerToken(r.Header.Get("Authorization")); ok {
		return token, true
	}
	if r.Method != http.MethodGet || !c.allowsQueryToken(r.URL.Path) {
		return "", false
	}
	token := strings.TrimSpace(r.URL.Query().Get(QueryTokenParam))
	if token == "" {
		return "", false
	}
	return token, true
}

// allowsQueryToken reports whether path is covered by an AllowQueryToken prefix.
func (c authConfig) allowsQueryToken(path string) bool {
	for _, prefix := range c.queryTokenPrefixes {
		if strings.HasPrefix(path, prefix) {
			return true
		}
	}
	return false
}

// matches reports whether token equals one of the configured tokens. Every
// digest is compared (constant time, no short circuit on a match).
func (c authConfig) matches(token string) bool {
	sum := sha256.Sum256([]byte(token))
	matched := 0
	for _, want := range c.hashes {
		matched |= subtle.ConstantTimeCompare(sum[:], want[:])
	}
	return matched == 1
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

// unauthorized writes the 401 envelope of docs/api.md §1.1.
func unauthorized(w http.ResponseWriter, message string) {
	w.Header().Set("WWW-Authenticate", `Bearer realm="golog-console"`)
	JSONError(w, http.StatusUnauthorized, CodeUnauthorized, message,
		map[string]any{"hint": "send Authorization: Bearer <console_token>"})
}

// QueryTokenParam is the query parameter that may carry the console token for
// header-less clients (see AllowQueryToken).
const QueryTokenParam = "token"
