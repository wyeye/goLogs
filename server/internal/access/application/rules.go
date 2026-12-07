package application

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/wyeye/goLogs/server/internal/access/domain"
	ingestiondomain "github.com/wyeye/goLogs/server/internal/ingestion/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Sampling rule cache defaults.
const (
	// DefaultRuleTTL is how long an application's sampling rules are cached.
	DefaultRuleTTL = 10 * time.Second
	// DefaultRuleMaxApps bounds the number of cached applications.
	DefaultRuleMaxApps = 10_000
)

// RuleSourceConfig configures a RuleSource.
type RuleSourceConfig struct {
	// Repository loads the rules (required).
	Repository domain.SamplingRuleRepository
	// Clock is the time source (default kernel.SystemClock).
	Clock kernel.Clock
	// TTL is the cache lifetime (default 10s).
	TTL time.Duration
	// MaxApps bounds the number of cached applications (default 10000).
	MaxApps int
}

// ruleEntry is one cached rule set.
type ruleEntry struct {
	rules   []ingestiondomain.SamplingRule
	expires time.Time
}

// RuleSource implements ingestion/domain.SamplingRuleSource over the Access
// repository. It returns only enabled rules sorted by ascending priority and
// caches them per application for a short TTL, so the Sampler does not query
// MySQL for every batch.
//
// Consistency: admin mutations on this node invalidate the entry immediately
// (Service's Invalidator hooks); other nodes converge within the TTL (10s).
type RuleSource struct {
	repo    domain.SamplingRuleRepository
	clock   kernel.Clock
	ttl     time.Duration
	maxApps int

	mu      sync.Mutex
	entries map[int64]ruleEntry
}

var _ ingestiondomain.SamplingRuleSource = (*RuleSource)(nil)

// NewRuleSource validates the configuration and builds an empty cache.
func NewRuleSource(cfg RuleSourceConfig) (*RuleSource, error) {
	if cfg.Repository == nil {
		return nil, errors.New("access/application: nil sampling rule repository")
	}
	clock := cfg.Clock
	if clock == nil {
		clock = kernel.SystemClock{}
	}
	ttl := cfg.TTL
	if ttl <= 0 {
		ttl = DefaultRuleTTL
	}
	maxApps := cfg.MaxApps
	if maxApps <= 0 {
		maxApps = DefaultRuleMaxApps
	}
	return &RuleSource{
		repo:    cfg.Repository,
		clock:   clock,
		ttl:     ttl,
		maxApps: maxApps,
		entries: make(map[int64]ruleEntry),
	}, nil
}

// Rules returns the enabled sampling rules of an application sorted by ascending
// priority.
func (r *RuleSource) Rules(ctx context.Context, appID int64) ([]ingestiondomain.SamplingRule, error) {
	if ctx == nil {
		return nil, errors.New("access/application: nil context")
	}
	now := r.clock.Now()
	r.mu.Lock()
	if e, ok := r.entries[appID]; ok {
		if now.Before(e.expires) {
			out := cloneRules(e.rules)
			r.mu.Unlock()
			return out, nil
		}
		delete(r.entries, appID)
	}
	r.mu.Unlock()

	rows, err := r.repo.ListByApp(ctx, appID)
	if err != nil {
		return nil, fmt.Errorf("access: sampling rules of application %d: %w", appID, err)
	}
	mapped := make([]ingestiondomain.SamplingRule, 0, len(rows))
	for _, row := range rows {
		if !row.Enabled {
			continue
		}
		// Defence in depth for the ingestion contract: never hand a rule that
		// drops WARN or above to the Sampler, even if a row bypassed the domain
		// validation (e.g. a manual DBA insert).
		if row.Action == domain.SamplingDrop && row.LevelMax >= kernel.LevelWarn {
			continue
		}
		rule := ingestiondomain.SamplingRule{
			Service:  row.Service,
			LevelMin: row.LevelMin,
			LevelMax: row.LevelMax,
			Action:   toIngestionAction(row.Action),
			Priority: row.Priority,
		}
		if row.RatioPPM != nil {
			rule.RatioPPM = *row.RatioPPM
		}
		mapped = append(mapped, rule)
	}
	sort.SliceStable(mapped, func(i, j int) bool {
		if mapped[i].Priority != mapped[j].Priority {
			return mapped[i].Priority < mapped[j].Priority
		}
		return mapped[i].Service < mapped[j].Service
	})

	r.mu.Lock()
	if len(r.entries) >= r.maxApps {
		r.evictLocked(now)
	}
	r.entries[appID] = ruleEntry{rules: mapped, expires: now.Add(r.ttl)}
	r.mu.Unlock()
	return cloneRules(mapped), nil
}

// Invalidate drops the cached rules of an application.
func (r *RuleSource) Invalidate(appID int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.entries, appID)
}

// CacheSize returns the number of cached applications (diagnostics and tests).
func (r *RuleSource) CacheSize() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.entries)
}

// evictLocked drops expired entries and then arbitrary entries until there is
// room. Callers must hold r.mu.
func (r *RuleSource) evictLocked(now time.Time) {
	for appID, e := range r.entries {
		if !now.Before(e.expires) {
			delete(r.entries, appID)
		}
	}
	if len(r.entries) < r.maxApps {
		return
	}
	victims := len(r.entries)/8 + 1
	for appID := range r.entries {
		if victims == 0 {
			break
		}
		delete(r.entries, appID)
		victims--
	}
}

// toIngestionAction maps the Access action to the ingestion contract without
// relying on the numeric values being identical.
func toIngestionAction(a domain.SamplingAction) ingestiondomain.SamplingAction {
	switch a {
	case domain.SamplingKeep:
		return ingestiondomain.SamplingKeep
	case domain.SamplingDrop:
		return ingestiondomain.SamplingDrop
	case domain.SamplingSample:
		return ingestiondomain.SamplingSample
	}
	return ingestiondomain.SamplingKeep
}

// cloneRules copies a rule slice so callers cannot mutate the cache.
func cloneRules(rules []ingestiondomain.SamplingRule) []ingestiondomain.SamplingRule {
	if rules == nil {
		return nil
	}
	out := make([]ingestiondomain.SamplingRule, len(rules))
	copy(out, rules)
	return out
}
