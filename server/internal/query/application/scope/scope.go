// Package scope enforces the per-token service scope of the MCP endpoint
// (docs/mcp.md): decorators with the same method sets as the query use cases
// wrap LogsAPI, TracesAPI and CatalogAPI, resolve the services a principal may
// read through the ServiceScope port and filter or reject the request.
//
// The decorators stay in the application layer (no HTTP knowledge). A request
// without a principal — every Web UI request, which authenticated with the
// console token — passes through unchanged, so the page and the MCP endpoint
// share the very same service instances.
package scope

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"strings"

	queryapp "github.com/wyeye/goLogs/server/internal/query/application"
)

// MaxDetailsServices bounds the service list attached to an error (docs/mcp.md
// §4: at most 50 names).
const MaxDetailsServices = 50

// Principal is the identity behind one MCP token (query.mcp.tokens[]).
type Principal struct {
	// Name is the token name used in the audit log (never the token itself).
	Name string
	// Apps are the application names whose services the token may read; the
	// single value "*" means every application (full access).
	Apps []string
	// Services are explicit service names merged into the resolved set.
	Services []string
}

// All reports whether the principal is unrestricted.
func (p Principal) All() bool {
	for _, app := range p.Apps {
		if strings.TrimSpace(app) == "*" {
			return true
		}
	}
	return false
}

// ServiceScope resolves the services a principal may read.
//
// all=true means "no restriction" (the "*" app scope); otherwise allowed is the
// exact set of readable service names and every out-of-set access is denied.
type ServiceScope interface {
	// AllowedServices returns the readable service names of principal.
	AllowedServices(ctx context.Context, principal Principal) (allowed map[string]struct{}, all bool, err error)
}

// principalKey is the context key of the authenticated principal.
type principalKey struct{}

// WithPrincipal returns ctx carrying p.
func WithPrincipal(ctx context.Context, p Principal) context.Context {
	return context.WithValue(ctx, principalKey{}, p)
}

// PrincipalFrom returns the principal stored in ctx.
func PrincipalFrom(ctx context.Context) (Principal, bool) {
	p, ok := ctx.Value(principalKey{}).(Principal)
	return p, ok
}

// ForbiddenServiceError reports a query for a service outside the token scope.
// The transport renders it as HTTP 403 FORBIDDEN_SERVICE (docs/mcp.md §4).
type ForbiddenServiceError struct {
	// Services lists the services the token may read (sorted, ≤ 50).
	Services []string
	// Requested is the out-of-scope service (empty when the token has no
	// services at all).
	Requested string
}

// Error implements error.
func (e *ForbiddenServiceError) Error() string {
	if e.Requested == "" {
		return "the token has no services in scope"
	}
	return "service " + e.Requested + " is outside the scope of this token"
}

// ServiceRequiredError reports that the token scope spans more services than a
// single query may name (MaxQueryServices), so the request must pass `service`.
// The transport renders it as HTTP 400 INVALID_PARAM with details.required =
// [service].
type ServiceRequiredError struct {
	// Services lists the services the token may read (sorted).
	Services []string
}

// Error implements error.
func (e *ServiceRequiredError) Error() string {
	return "this token can read more services than one query may name; specify service explicitly"
}

// available renders the service set of an error (sorted, capped).
func available(set map[string]struct{}) []string {
	out := make([]string, 0, len(set))
	for name := range set {
		out = append(out, name)
	}
	sort.Strings(out)
	if len(out) > MaxDetailsServices {
		out = out[:MaxDetailsServices]
	}
	return out
}

// sortedNames returns the sorted service names of set.
func sortedNames(set map[string]struct{}) []string {
	out := make([]string, 0, len(set))
	for name := range set {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// inSet reports whether name is in set.
func inSet(set map[string]struct{}, name string) bool {
	_, ok := set[name]
	return ok
}

// firstOutOfScope returns the first service of services that is not in set.
func firstOutOfScope(services []string, set map[string]struct{}) string {
	for _, name := range services {
		if !inSet(set, name) {
			return name
		}
	}
	return ""
}

// scopeOf resolves the readable set of ctx. It reports all=true for a request
// without a principal (the Web UI) or for an unrestricted token.
func scopeOf(ctx context.Context, resolver ServiceScope) (map[string]struct{}, bool, error) {
	p, ok := PrincipalFrom(ctx)
	if !ok {
		return nil, true, nil
	}
	if p.All() {
		return nil, true, nil
	}
	if resolver == nil {
		return nil, false, errors.New("query/mcp: no ServiceScope configured")
	}
	return resolver.AllowedServices(ctx, p)
}

// loggerOrDiscard returns l or a discarding logger.
func loggerOrDiscard(l *slog.Logger) *slog.Logger {
	if l != nil {
		return l
	}
	return slog.New(slog.DiscardHandler)
}

// errNotFound wraps queryapp.ErrNotFound for a redacted resource, so the
// transport answers 404 exactly like a missing record (no existence leak).
func errNotFound(what, name string) error {
	return &notFoundError{what: what, name: name}
}

type notFoundError struct {
	what string
	name string
}

func (e *notFoundError) Error() string {
	return e.what + " " + e.name + ": " + queryapp.ErrNotFound.Error()
}

func (e *notFoundError) Unwrap() error { return queryapp.ErrNotFound }
