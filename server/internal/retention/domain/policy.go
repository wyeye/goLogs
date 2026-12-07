// Package domain (retention) holds the Retention bounded context: the
// RetentionPolicy aggregate with its invariants and the scope resolution rules
// (docs/domain-model.md §2 RetentionPolicy, docs/api.md §6).
package domain

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Built-in defaults used when no policy matches (docs/architecture.md §9,
// docs/decisions.md D-15).
const (
	// DefaultHotDays is the built-in hot (relational day tables) retention.
	DefaultHotDays = 15
	// DefaultColdDays is the built-in cold (S3 segment) retention.
	DefaultColdDays = 180
	// DefaultHotMinLevel is the built-in minimum level indexed into the hot
	// tables.
	DefaultHotMinLevel = kernel.LevelWarn
	// MaxRetentionDays caps both retention windows (guards against typos).
	MaxRetentionDays = 3650
	// MaxServiceLen is the width of retention_policy.service.
	MaxServiceLen = 128
	// DayUS is one day in microseconds.
	DayUS int64 = 24 * 3600 * 1_000_000
)

var (
	// ErrNotFound is returned when a policy does not exist.
	ErrNotFound = errors.New("retention: not found")
	// ErrInvalidPolicy is wrapped by every policy validation failure.
	ErrInvalidPolicy = errors.New("retention: invalid policy")
	// ErrConflict reports a write that lost a concurrent race (duplicate scope)
	// and must be retried by the caller (HTTP 409).
	ErrConflict = errors.New("retention: conflict")
)

// RetentionPolicy is one row of the retention_policy table. AppID 0 means
// "global scope", Service "" means "every service in the scope".
type RetentionPolicy struct {
	ID          int64
	AppID       int64
	Service     string
	HotDays     int
	ColdDays    int
	HotMinLevel kernel.Level
	CreatedUS   int64
	UpdatedUS   int64
}

// IsGlobal reports whether the policy is the global default (app 0, all
// services).
func (p RetentionPolicy) IsGlobal() bool { return p.AppID == 0 && p.Service == "" }

// Scope renders the policy scope for logs and error messages.
func (p RetentionPolicy) Scope() string {
	switch {
	case p.IsGlobal():
		return "global"
	case p.Service == "":
		return fmt.Sprintf("app:%d", p.AppID)
	case p.AppID == 0:
		return fmt.Sprintf("service:%s", p.Service)
	default:
		return fmt.Sprintf("app:%d/service:%s", p.AppID, p.Service)
	}
}

// Validate checks the invariants of docs/domain-model.md §2 RetentionPolicy:
// 1 <= hot_days <= cold_days and hot_min_level >= DEBUG.
func (p RetentionPolicy) Validate() error {
	if v := p.violations(); len(v) > 0 {
		return &ValidationError{Violations: v}
	}
	return nil
}

// violations returns the list of invariant violations of the policy.
func (p RetentionPolicy) violations() []Violation {
	var out []Violation
	if p.AppID < 0 {
		out = append(out, Violation{Index: -1, Field: "scope.app_id", Message: "app_id must be >= 0 (0 = global)"})
	}
	if len(p.Service) > MaxServiceLen {
		out = append(out, Violation{Index: -1, Field: "scope.service", Message: fmt.Sprintf("service must be <= %d bytes", MaxServiceLen)})
	}
	if strings.ContainsFunc(p.Service, func(r rune) bool { return r < 0x20 || r == 0x7f }) {
		out = append(out, Violation{Index: -1, Field: "scope.service", Message: "service must not contain control characters"})
	}
	if p.HotDays < 1 {
		out = append(out, Violation{Index: -1, Field: "hot_days", Message: "hot_days must be >= 1"})
	}
	if p.ColdDays < 1 {
		out = append(out, Violation{Index: -1, Field: "cold_days", Message: "cold_days must be >= 1"})
	}
	if p.HotDays >= 1 && p.ColdDays >= 1 && p.HotDays > p.ColdDays {
		out = append(out, Violation{Index: -1, Field: "cold_days", Message: "1 <= hot_days <= cold_days is required"})
	}
	if p.HotDays > MaxRetentionDays {
		out = append(out, Violation{Index: -1, Field: "hot_days", Message: fmt.Sprintf("hot_days must be <= %d", MaxRetentionDays)})
	}
	if p.ColdDays > MaxRetentionDays {
		out = append(out, Violation{Index: -1, Field: "cold_days", Message: fmt.Sprintf("cold_days must be <= %d", MaxRetentionDays)})
	}
	if !p.HotMinLevel.Valid() {
		out = append(out, Violation{Index: -1, Field: "hot_min_level", Message: "hot_min_level must be a valid level (DEBUG..FATAL)"})
	}
	return out
}

// Violation is one policy invariant violation, reported to the UI as
// details.violations[] (docs/api.md §1.1).
type Violation struct {
	Index   int    `json:"index"`
	Field   string `json:"field"`
	Message string `json:"message"`
}

// ValidationError aggregates the violations of one or more policies.
type ValidationError struct {
	Violations []Violation
}

// Error implements error.
func (e *ValidationError) Error() string {
	if e == nil || len(e.Violations) == 0 {
		return "retention: invalid policy"
	}
	parts := make([]string, 0, len(e.Violations))
	for _, v := range e.Violations {
		parts = append(parts, v.Field+": "+v.Message)
	}
	return "retention: invalid policy: " + strings.Join(parts, "; ")
}

// Unwrap lets errors.Is(err, ErrInvalidPolicy) succeed.
func (e *ValidationError) Unwrap() error { return ErrInvalidPolicy }

// ValidatePolicies validates a whole policy set, filling in the item index of
// every violation (the PUT /retention-policies contract). A scope may appear at
// most once: (app_id, service) is unique in retention_policy.
func ValidatePolicies(ps []RetentionPolicy) error {
	var all []Violation
	seen := make(map[string]int, len(ps))
	for i, p := range ps {
		for _, v := range p.violations() {
			v.Index = i
			all = append(all, v)
		}
		key := p.Scope()
		if first, ok := seen[key]; ok {
			all = append(all, Violation{Index: i, Field: "scope",
				Message: fmt.Sprintf("duplicate scope %s (already defined by item %d)", key, first)})
			continue
		}
		seen[key] = i
	}
	if len(all) > 0 {
		return &ValidationError{Violations: all}
	}
	return nil
}

// DefaultPolicy returns the built-in policy used when nothing is configured.
func DefaultPolicy() RetentionPolicy {
	return RetentionPolicy{
		HotDays:     DefaultHotDays,
		ColdDays:    DefaultColdDays,
		HotMinLevel: DefaultHotMinLevel,
	}
}

// Resolve precedence ranks, most specific first. "service > app > global"
// (docs/domain-model.md §2); a service-scoped global policy (app 0 + service)
// ranks between an application's service policy and its app-wide policy,
// because it is more specific than "all services of an app".
const (
	// rankGlobalAll is the least specific match (the global default policy).
	rankGlobalAll = iota + 1
	// rankAppAll matches every service of one application.
	rankAppAll
	// rankGlobalService matches one service name in every application.
	rankGlobalService
	// rankAppService is the most specific match (one service of one app).
	rankAppService
)

// rank returns how specifically p matches (appID, service); 0 means "no match".
func (p RetentionPolicy) rank(appID int64, service string) int {
	hasService := service != "" && p.Service == service
	switch {
	case hasService && appID != 0 && p.AppID == appID:
		return rankAppService
	case hasService && p.AppID == 0:
		return rankGlobalService
	case appID != 0 && p.AppID == appID && p.Service == "":
		return rankAppAll
	case p.IsGlobal():
		return rankGlobalAll
	}
	return 0
}

// Resolve returns the policy applying to (appID, service): the most specific
// match wins (see the rank constants), and the built-in defaults are returned
// when nothing matches. The returned policy is a copy; ID is 0 for defaults.
func Resolve(policies []RetentionPolicy, appID int64, service string) RetentionPolicy {
	best := DefaultPolicy()
	bestRank := 0
	for _, p := range policies {
		r := p.rank(appID, service)
		if r == 0 || r < bestRank {
			continue
		}
		if r == bestRank {
			// Duplicate scope (a Repository invariant): keep it deterministic
			// by preferring the most recently updated row.
			if p.UpdatedUS <= best.UpdatedUS {
				continue
			}
		}
		best = p
		bestRank = r
	}
	return best
}

// Sort orders policies by scope: app-wide before service-scoped, then by id.
func Sort(policies []RetentionPolicy) {
	sort.SliceStable(policies, func(i, j int) bool {
		if policies[i].AppID != policies[j].AppID {
			return policies[i].AppID < policies[j].AppID
		}
		if policies[i].Service != policies[j].Service {
			return policies[i].Service < policies[j].Service
		}
		return policies[i].ID < policies[j].ID
	})
}

// ColdCutoffUS returns the bucket cutoff (in UTC µs) below which segments are
// expired: now - ColdDays days. Receiving buckets at or after the cutoff are
// kept; earlier ones are deleted (docs/storage.md §5).
func (p RetentionPolicy) ColdCutoffUS(nowUS int64) int64 {
	if p.ColdDays < 1 {
		return nowUS - DefaultColdDays*DayUS
	}
	return nowUS - int64(p.ColdDays)*DayUS
}

// HotCutoffUS returns the day-table cutoff (in UTC µs) below which hot day
// tables are expired: now - HotDays days.
func (p RetentionPolicy) HotCutoffUS(nowUS int64) int64 {
	if p.HotDays < 1 {
		return nowUS - DefaultHotDays*DayUS
	}
	return nowUS - int64(p.HotDays)*DayUS
}

// RetentionPolicyRepository persists retention policies.
type RetentionPolicyRepository interface {
	// List returns every policy ordered by (app_id, service).
	List(ctx context.Context) ([]RetentionPolicy, error)
	// Upsert inserts or updates the policy of its (app_id, service) scope and
	// returns the stored row (id and timestamps filled in).
	Upsert(ctx context.Context, p RetentionPolicy) (RetentionPolicy, error)
	// Replace atomically replaces the whole policy set, keeping the id and
	// created_us of scopes that already exist (PUT /retention-policies).
	Replace(ctx context.Context, ps []RetentionPolicy) ([]RetentionPolicy, error)
}
