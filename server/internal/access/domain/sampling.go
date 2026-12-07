package domain

import (
	"fmt"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Sampling policy limits (docs/domain-model.md §2).
const (
	// MaxRulesPerApp is the maximum number of sampling rules of one application.
	MaxRulesPerApp = 200
	// MaxServiceLen is the maximum service selector length ('' = all services).
	MaxServiceLen = 128
	// MaxRatioPPM is the exclusive upper bound of a SAMPLE ratio in parts per
	// million.
	MaxRatioPPM = 1_000_000
	// MaxPriority is the largest sampling rule priority. The column is a MySQL
	// INT (sampling_rule.priority), so a larger value is rejected here as an
	// input error (400 INVALID_PARAM) instead of overflowing in the INSERT and
	// surfacing as a 500.
	MaxPriority = 1<<31 - 1
)

// SamplingAction is what a rule does with a matching log record. The numeric
// values are stored in sampling_rule.action and must not change.
type SamplingAction uint8

const (
	// SamplingKeep keeps the record.
	SamplingKeep SamplingAction = 1
	// SamplingDrop drops the record.
	SamplingDrop SamplingAction = 2
	// SamplingSample keeps the record with probability RatioPPM/1e6.
	SamplingSample SamplingAction = 3
)

// String returns "KEEP", "DROP" or "SAMPLE".
func (a SamplingAction) String() string {
	switch a {
	case SamplingKeep:
		return "KEEP"
	case SamplingDrop:
		return "DROP"
	case SamplingSample:
		return "SAMPLE"
	}
	return fmt.Sprintf("ACTION(%d)", uint8(a))
}

// Valid reports whether a is a defined action.
func (a SamplingAction) Valid() bool {
	switch a {
	case SamplingKeep, SamplingDrop, SamplingSample:
		return true
	}
	return false
}

// ParseSamplingAction parses "KEEP"/"DROP"/"SAMPLE" case-insensitively.
func ParseSamplingAction(s string) (SamplingAction, bool) {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "KEEP":
		return SamplingKeep, true
	case "DROP":
		return SamplingDrop, true
	case "SAMPLE":
		return SamplingSample, true
	}
	return 0, false
}

// SamplingRule is one rule of an application's SamplingPolicy. Service "" matches
// every service. Rules are evaluated in ascending Priority; the first matching
// rule wins and no match means keep (docs/domain-model.md §2).
type SamplingRule struct {
	// ID is the rule id (snowflake).
	ID int64
	// AppID is the owning application.
	AppID int64
	// Service is the service selector ('' = all services).
	Service string
	// Priority orders the rules; unique per (application, service).
	Priority int
	// LevelMin and LevelMax form the inclusive matched level range.
	LevelMin kernel.Level
	LevelMax kernel.Level
	// Action is KEEP, DROP or SAMPLE.
	Action SamplingAction
	// RatioPPM is the keep probability for SAMPLE, in parts per million. It must
	// be nil for KEEP/DROP.
	RatioPPM *int
	// Enabled excludes the rule from evaluation when false.
	Enabled bool
	// CreatedUS is the creation time (UTC µs).
	CreatedUS int64
	// UpdatedUS is the last mutation time (UTC µs).
	UpdatedUS int64
}

// RuleViolation is one structured validation finding, shaped for the HTTP error
// envelope (details.violations, docs/api.md §1.1).
type RuleViolation struct {
	// Index is the index of the offending rule (-1 for a list-level violation).
	Index int `json:"index"`
	// Field is the offending field name.
	Field string `json:"field"`
	// Message is a human readable explanation.
	Message string `json:"message"`
	// Err is the sentinel error for the violation, e.g. ErrDropWarnForbidden.
	Err error `json:"-"`
}

// Error implements error.
func (v RuleViolation) Error() string { return v.Message }

// RuleViolationError reports every invariant violation of a rule list. It
// unwraps to ErrInvalid and to each violation's sentinel error, so callers can
// use errors.Is(err, ErrDropWarnForbidden) etc.
type RuleViolationError struct {
	// Violations are the findings, in discovery order.
	Violations []RuleViolation
}

// Error implements error.
func (e *RuleViolationError) Error() string {
	if e == nil || len(e.Violations) == 0 {
		return ErrInvalid.Error()
	}
	parts := make([]string, 0, len(e.Violations))
	for _, v := range e.Violations {
		parts = append(parts, v.Message)
	}
	return fmt.Sprintf("%s: %s", ErrInvalid.Error(), strings.Join(parts, "; "))
}

// Unwrap returns ErrInvalid plus every violation sentinel.
func (e *RuleViolationError) Unwrap() []error {
	if e == nil {
		return nil
	}
	out := make([]error, 0, len(e.Violations)+1)
	out = append(out, ErrInvalid)
	for _, v := range e.Violations {
		if v.Err != nil {
			out = append(out, v.Err)
		}
	}
	return out
}

// ruleKey identifies the uniqueness scope of a priority: (service, priority),
// matching sampling_rule.uk_rule_prio (app_id, service, priority).
type ruleKey struct {
	service  string
	priority int
}

// ValidateRules checks every SamplingPolicy invariant:
//
//   - at most MaxRulesPerApp rules;
//   - priority in [0, MaxPriority] and unique per service scope;
//   - service at most MaxServiceLen characters;
//   - level_min/level_max are defined levels with level_min <= level_max;
//   - a valid action; SAMPLE requires 0 < ratio_ppm < 1_000_000;
//   - DROP is forbidden when level_max >= WARN (ErrDropWarnForbidden).
//
// All violations are collected and returned as a *RuleViolationError.
func ValidateRules(rules []SamplingRule) error {
	var violations []RuleViolation
	if len(rules) > MaxRulesPerApp {
		violations = append(violations, RuleViolation{
			Index:   -1,
			Field:   "rules",
			Message: fmt.Sprintf("an application may have at most %d sampling rules", MaxRulesPerApp),
			Err:     ErrTooManyRules,
		})
	}
	seen := make(map[ruleKey]int, len(rules))
	for i, r := range rules {
		where := fmt.Sprintf("rules[%d]", i)
		if utf8.RuneCountInString(r.Service) > MaxServiceLen {
			violations = append(violations, RuleViolation{
				Index: i, Field: "service",
				Message: fmt.Sprintf("%s: service must be at most %d characters", where, MaxServiceLen),
				Err:     ErrInvalidService,
			})
		}
		if r.Priority < 0 || r.Priority > MaxPriority {
			violations = append(violations, RuleViolation{
				Index: i, Field: "priority",
				Message: fmt.Sprintf("%s: priority must be in [0, %d]", where, MaxPriority),
				Err:     ErrInvalidPriority,
			})
		} else {
			key := ruleKey{service: r.Service, priority: r.Priority}
			if first, ok := seen[key]; ok {
				violations = append(violations, RuleViolation{
					Index: i, Field: "priority",
					Message: fmt.Sprintf("%s: priority %d is not unique for service %q (also rules[%d])", where, r.Priority, r.Service, first),
					Err:     ErrDuplicatePriority,
				})
			} else {
				seen[key] = i
			}
		}
		levelOK := r.LevelMin.Valid() && r.LevelMax.Valid() && r.LevelMin <= r.LevelMax
		if !levelOK {
			violations = append(violations, RuleViolation{
				Index: i, Field: "level_range",
				Message: fmt.Sprintf("%s: level_min must be a valid level <= level_max", where),
				Err:     ErrInvalidLevelRange,
			})
		}
		if !r.Action.Valid() {
			violations = append(violations, RuleViolation{
				Index: i, Field: "action",
				Message: fmt.Sprintf("%s: action must be KEEP, DROP or SAMPLE", where),
				Err:     ErrInvalidAction,
			})
			continue
		}
		switch r.Action {
		case SamplingSample:
			if r.RatioPPM == nil || *r.RatioPPM <= 0 || *r.RatioPPM >= MaxRatioPPM {
				violations = append(violations, RuleViolation{
					Index: i, Field: "ratio_ppm",
					Message: fmt.Sprintf("%s: SAMPLE requires 0 < ratio_ppm < %d", where, MaxRatioPPM),
					Err:     ErrInvalidRatio,
				})
			}
		case SamplingDrop:
			if levelOK && r.LevelMax >= kernel.LevelWarn {
				violations = append(violations, RuleViolation{
					Index: i, Field: "level_range",
					Message: fmt.Sprintf("%s: WARN and above must not be dropped", where),
					Err:     ErrDropWarnForbidden,
				})
			}
		}
	}
	if len(violations) > 0 {
		return &RuleViolationError{Violations: violations}
	}
	return nil
}

// SortRules orders rules by ascending priority, then service, matching the
// evaluation order of the Sampler.
func SortRules(rules []SamplingRule) {
	sort.SliceStable(rules, func(i, j int) bool {
		if rules[i].Priority != rules[j].Priority {
			return rules[i].Priority < rules[j].Priority
		}
		return rules[i].Service < rules[j].Service
	})
}

// SamplingPolicy is the per-application set of sampling rules
// (docs/domain-model.md §2). Rules are replaced as a whole (SetRules): there is
// no per-rule add/remove command in the aggregate.
type SamplingPolicy struct {
	// AppID is the owning application.
	AppID int64
	// Rules are the current rules in storage order (priority ascending).
	Rules []SamplingRule
}

// NewSamplingPolicy creates a validated policy.
func NewSamplingPolicy(appID int64, rules []SamplingRule) (*SamplingPolicy, error) {
	p := &SamplingPolicy{AppID: appID}
	if err := p.SetRules(rules); err != nil {
		return nil, err
	}
	return p, nil
}

// SetRules validates rules and replaces the policy's rule set atomically (the
// field is only touched when validation succeeds). AppID is stamped on every
// rule, the ratio is cleared for non-SAMPLE actions, and pointers are copied so
// the aggregate does not alias the caller's data.
func (p *SamplingPolicy) SetRules(rules []SamplingRule) error {
	next := make([]SamplingRule, len(rules))
	for i, r := range rules {
		r.AppID = p.AppID
		r.RatioPPM = cloneInt(r.RatioPPM)
		if r.Action != SamplingSample {
			r.RatioPPM = nil
		}
		next[i] = r
	}
	if err := ValidateRules(next); err != nil {
		return err
	}
	p.Rules = next
	return nil
}

// Validate re-checks the current rules.
func (p *SamplingPolicy) Validate() error { return ValidateRules(p.Rules) }

// EnabledRules returns the enabled rules sorted by ascending priority.
func (p *SamplingPolicy) EnabledRules() []SamplingRule {
	out := make([]SamplingRule, 0, len(p.Rules))
	for _, r := range p.Rules {
		if r.Enabled {
			out = append(out, r)
		}
	}
	SortRules(out)
	return out
}

// cloneInt copies an int pointer.
func cloneInt(p *int) *int {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}
