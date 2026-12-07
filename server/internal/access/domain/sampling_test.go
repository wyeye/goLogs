package domain_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/access/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

func ratio(v int) *int { return &v }

func rule(priority int, service string, action domain.SamplingAction, min, max kernel.Level) domain.SamplingRule {
	r := domain.SamplingRule{
		ID:       int64(1000 + priority),
		Service:  service,
		Priority: priority,
		LevelMin: min,
		LevelMax: max,
		Action:   action,
		Enabled:  true,
	}
	if action == domain.SamplingSample {
		r.RatioPPM = ratio(100_000)
	}
	return r
}

func TestSamplingPolicyValid(t *testing.T) {
	rules := []domain.SamplingRule{
		rule(10, "search-svc", domain.SamplingSample, kernel.LevelDebug, kernel.LevelWarn),
		rule(20, "", domain.SamplingDrop, kernel.LevelDebug, kernel.LevelInfo),
		rule(30, "", domain.SamplingKeep, kernel.LevelWarn, kernel.LevelFatal),
		rule(10, "other-svc", domain.SamplingKeep, kernel.LevelInfo, kernel.LevelError),
	}
	p, err := domain.NewSamplingPolicy(7, rules)
	require.NoError(t, err)
	require.Equal(t, int64(7), p.AppID)
	for _, r := range p.Rules {
		require.Equal(t, int64(7), r.AppID)
	}
	require.Equal(t, ratio(100_000), p.Rules[0].RatioPPM)
	// Non-SAMPLE rules never keep a ratio.
	require.Nil(t, p.Rules[1].RatioPPM)

	enabled := p.EnabledRules()
	require.Len(t, enabled, 4)
	require.Equal(t, 10, enabled[0].Priority)
	require.Equal(t, "other-svc", enabled[0].Service) // priority tie sorted by service
	require.Equal(t, "search-svc", enabled[1].Service)
	require.Equal(t, 10, enabled[1].Priority)
	require.Equal(t, 20, enabled[2].Priority)
	require.Equal(t, 30, enabled[3].Priority)
}

func TestSamplingPolicyEnabledFilter(t *testing.T) {
	rules := []domain.SamplingRule{
		rule(2, "", domain.SamplingKeep, kernel.LevelWarn, kernel.LevelFatal),
		rule(1, "", domain.SamplingKeep, kernel.LevelWarn, kernel.LevelFatal),
	}
	rules[0].Enabled = false
	p, err := domain.NewSamplingPolicy(1, rules)
	require.NoError(t, err)
	enabled := p.EnabledRules()
	require.Len(t, enabled, 1)
	require.Equal(t, 1, enabled[0].Priority)
}

func TestSamplingPolicyValidation(t *testing.T) {
	tests := []struct {
		name    string
		rules   []domain.SamplingRule
		wantErr error
		field   string
	}{
		{
			name:    "duplicate priority same service",
			rules:   []domain.SamplingRule{rule(10, "svc", domain.SamplingKeep, kernel.LevelInfo, kernel.LevelInfo), rule(10, "svc", domain.SamplingKeep, kernel.LevelWarn, kernel.LevelWarn)},
			wantErr: domain.ErrDuplicatePriority,
			field:   "priority",
		},
		{
			name:    "duplicate priority global scope",
			rules:   []domain.SamplingRule{rule(10, "", domain.SamplingKeep, kernel.LevelInfo, kernel.LevelInfo), rule(10, "", domain.SamplingKeep, kernel.LevelWarn, kernel.LevelWarn)},
			wantErr: domain.ErrDuplicatePriority,
			field:   "priority",
		},
		{
			name:    "negative priority",
			rules:   []domain.SamplingRule{rule(-1, "", domain.SamplingKeep, kernel.LevelInfo, kernel.LevelInfo)},
			wantErr: domain.ErrInvalidPriority,
			field:   "priority",
		},
		{
			name:    "invalid action",
			rules:   []domain.SamplingRule{{Priority: 1, LevelMin: kernel.LevelInfo, LevelMax: kernel.LevelInfo, Action: 9, Enabled: true}},
			wantErr: domain.ErrInvalidAction,
			field:   "action",
		},
		{
			name:    "unknown level",
			rules:   []domain.SamplingRule{{Priority: 1, LevelMin: 0, LevelMax: kernel.LevelInfo, Action: domain.SamplingKeep, Enabled: true}},
			wantErr: domain.ErrInvalidLevelRange,
			field:   "level_range",
		},
		{
			name:    "inverted levels",
			rules:   []domain.SamplingRule{{Priority: 1, LevelMin: kernel.LevelError, LevelMax: kernel.LevelInfo, Action: domain.SamplingKeep, Enabled: true}},
			wantErr: domain.ErrInvalidLevelRange,
			field:   "level_range",
		},
		{
			name:    "sample without ratio",
			rules:   []domain.SamplingRule{{Priority: 1, LevelMin: kernel.LevelInfo, LevelMax: kernel.LevelInfo, Action: domain.SamplingSample, Enabled: true}},
			wantErr: domain.ErrInvalidRatio,
			field:   "ratio_ppm",
		},
		{
			name:    "sample ratio zero",
			rules:   []domain.SamplingRule{{Priority: 1, LevelMin: kernel.LevelInfo, LevelMax: kernel.LevelInfo, Action: domain.SamplingSample, RatioPPM: ratio(0), Enabled: true}},
			wantErr: domain.ErrInvalidRatio,
			field:   "ratio_ppm",
		},
		{
			name:    "sample ratio max",
			rules:   []domain.SamplingRule{{Priority: 1, LevelMin: kernel.LevelInfo, LevelMax: kernel.LevelInfo, Action: domain.SamplingSample, RatioPPM: ratio(1_000_000), Enabled: true}},
			wantErr: domain.ErrInvalidRatio,
			field:   "ratio_ppm",
		},
		{
			name:    "drop warn forbidden",
			rules:   []domain.SamplingRule{rule(1, "", domain.SamplingDrop, kernel.LevelInfo, kernel.LevelWarn)},
			wantErr: domain.ErrDropWarnForbidden,
			field:   "level_range",
		},
		{
			name:    "drop error forbidden",
			rules:   []domain.SamplingRule{rule(1, "", domain.SamplingDrop, kernel.LevelError, kernel.LevelFatal)},
			wantErr: domain.ErrDropWarnForbidden,
			field:   "level_range",
		},
		{
			name:    "long service",
			rules:   []domain.SamplingRule{rule(1, strings.Repeat("s", 129), domain.SamplingKeep, kernel.LevelInfo, kernel.LevelInfo)},
			wantErr: domain.ErrInvalidService,
			field:   "service",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := domain.NewSamplingPolicy(1, tc.rules)
			require.Error(t, err)
			require.ErrorIs(t, err, tc.wantErr)
			require.ErrorIs(t, err, domain.ErrInvalid)
			var ve *domain.RuleViolationError
			require.ErrorAs(t, err, &ve)
			require.NotEmpty(t, ve.Violations)
			require.Equal(t, tc.field, ve.Violations[0].Field)
			require.NotEmpty(t, ve.Violations[0].Message)
			require.NotNil(t, ve.Violations[0].Err)
		})
	}
}

func TestDropOnlyBelowWarnAllowed(t *testing.T) {
	p, err := domain.NewSamplingPolicy(1, []domain.SamplingRule{
		rule(10, "", domain.SamplingDrop, kernel.LevelDebug, kernel.LevelInfo),
	})
	require.NoError(t, err)
	require.Len(t, p.Rules, 1)
}

func TestMaxRulesPerApp(t *testing.T) {
	rules := make([]domain.SamplingRule, domain.MaxRulesPerApp+1)
	for i := range rules {
		rules[i] = rule(i, "", domain.SamplingKeep, kernel.LevelInfo, kernel.LevelInfo)
	}
	_, err := domain.NewSamplingPolicy(1, rules)
	require.ErrorIs(t, err, domain.ErrTooManyRules)
	var ve *domain.RuleViolationError
	require.ErrorAs(t, err, &ve)
	require.Equal(t, -1, ve.Violations[0].Index)

	rules = rules[:domain.MaxRulesPerApp]
	_, err = domain.NewSamplingPolicy(1, rules)
	require.NoError(t, err)
}

func TestSetRulesReplacesOnlyOnSuccess(t *testing.T) {
	p, err := domain.NewSamplingPolicy(1, []domain.SamplingRule{
		rule(10, "", domain.SamplingKeep, kernel.LevelInfo, kernel.LevelInfo),
	})
	require.NoError(t, err)

	bad := []domain.SamplingRule{rule(1, "", domain.SamplingDrop, kernel.LevelWarn, kernel.LevelFatal)}
	require.Error(t, p.SetRules(bad))
	require.Len(t, p.Rules, 1)
	require.Equal(t, 10, p.Rules[0].Priority)

	require.NoError(t, p.SetRules(nil))
	require.Empty(t, p.Rules)
}

func TestValidateRulesCollectsAllViolations(t *testing.T) {
	rules := []domain.SamplingRule{
		{Priority: -1, LevelMin: kernel.LevelError, LevelMax: kernel.LevelDebug, Action: 0},
		{Priority: -1, LevelMin: kernel.LevelInfo, LevelMax: kernel.LevelInfo, Action: domain.SamplingSample},
	}
	err := domain.ValidateRules(rules)
	var ve *domain.RuleViolationError
	require.ErrorAs(t, err, &ve)
	// negative priority, inverted levels, invalid action, negative priority,
	// missing ratio.
	require.Len(t, ve.Violations, 5)
	require.Contains(t, err.Error(), "rules[0]")
	require.True(t, errors.Is(err, domain.ErrInvalidRatio))
}

func TestSortRules(t *testing.T) {
	rules := []domain.SamplingRule{
		{Priority: 30, Service: "b"}, {Priority: 10, Service: "z"},
		{Priority: 20, Service: "a"}, {Priority: 10, Service: "a"},
	}
	domain.SortRules(rules)
	got := make([]string, 0, len(rules))
	for _, r := range rules {
		got = append(got, fmt.Sprintf("%d/%s", r.Priority, r.Service))
	}
	require.Equal(t, []string{"10/a", "10/z", "20/a", "30/b"}, got)
}
