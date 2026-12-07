package application

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	querydomain "github.com/wyeye/goLogs/server/internal/query/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

func TestNewLogsServiceValidation(t *testing.T) {
	base := func() Config {
		cfg := DefaultConfig()
		cfg.CursorSecret = []byte("secret")
		cfg.HotLogs = newFakeHotLogs()
		cfg.ColdLogs = newFakeColdLogs()
		return cfg
	}

	svc, err := NewLogsService(base())
	require.NoError(t, err)
	require.NotNil(t, svc.Policy())
	// The documented default window policy is used when none is configured.
	require.Equal(t, 15, svc.Policy().HotDays())
	require.Equal(t, 180, svc.Policy().ColdDays())
	require.Equal(t, kernel.LevelWarn, svc.Policy().HotMinLevel())

	_, err = NewLogsService(Config{})
	require.Error(t, err, "missing cursor secret and ports")

	cfg := base()
	cfg.CursorSecret = nil
	_, err = NewLogsService(cfg)
	require.Error(t, err)

	cfg = base()
	cfg.HotLogs = nil
	_, err = NewLogsService(cfg)
	require.Error(t, err)

	cfg = base()
	cfg.ColdLogs = nil
	_, err = NewLogsService(cfg)
	require.Error(t, err)

	cfg = base()
	cfg.SealLag = -time.Second
	_, err = NewLogsService(cfg)
	require.Error(t, err)

	cfg = base()
	cfg.CursorTTL = -time.Second
	_, err = NewLogsService(cfg)
	require.Error(t, err)

	// Zero knobs fall back to the documented defaults.
	cfg = base()
	cfg.SealLag = 0
	cfg.CursorTTL = 0
	cfg.Budget = kernel.ScanBudget{}
	cfg.Clock = nil
	cfg.Logger = nil
	_, err = NewLogsService(cfg)
	require.NoError(t, err)
}

func TestNewTraceServiceValidation(t *testing.T) {
	cfg := DefaultConfig()
	cfg.CursorSecret = []byte("secret")
	_, err := NewTraceService(cfg)
	require.Error(t, err, "HotSpanRepository is required")

	cfg.HotSpans = newFakeHotSpans()
	svc, err := NewTraceService(cfg)
	require.NoError(t, err)
	require.NotNil(t, svc.Policy())
	require.Equal(t, querydomain.MaxTraceSpans, svc.maxSpans, "query.max_spans_per_trace defaults to MaxTraceSpans")

	// The cold span reader is optional.
	cfg.ColdSpans = newFakeColdSpans()
	_, err = NewTraceService(cfg)
	require.NoError(t, err)
}

func TestNewCatalogFacadeValidation(t *testing.T) {
	_, err := NewCatalogFacade(DefaultConfig())
	require.Error(t, err, "CatalogQueries is required")

	cfg := DefaultConfig()
	cfg.CatalogQueries = &fakeCatalogQueries{}
	_, err = NewCatalogFacade(cfg)
	require.NoError(t, err)
}

func TestNewTailServiceValidation(t *testing.T) {
	_, err := NewTailService(DefaultConfig())
	require.Error(t, err, "TailSource is required")

	cfg := DefaultConfig()
	cfg.TailSource = newFakeTailSource()
	_, err = NewTailService(cfg)
	require.NoError(t, err)

	cfg.TailBuffer = -1
	_, err = NewTailService(cfg)
	require.Error(t, err)

	cfg = DefaultConfig()
	cfg.TailSource = newFakeTailSource()
	cfg.HeartbeatInterval = -time.Second
	_, err = NewTailService(cfg)
	require.Error(t, err)
}

func TestWindowPolicyKnobsAreWired(t *testing.T) {
	cfg := DefaultConfig()
	cfg.CursorSecret = []byte("secret")
	cfg.HotLogs = newFakeHotLogs()
	cfg.ColdLogs = newFakeColdLogs()
	cfg.Policy = querydomainMustPolicy(t, 3, 30, kernel.LevelError)
	svc, err := NewLogsService(cfg)
	require.NoError(t, err)
	require.Equal(t, 3, svc.Policy().HotDays())
	require.Equal(t, 30, svc.Policy().ColdDays())
	require.Equal(t, kernel.LevelError, svc.Policy().HotMinLevel())
}

// querydomainMustPolicy builds a WindowPolicy for the configuration tests.
func querydomainMustPolicy(t *testing.T, hotDays, coldDays int, min kernel.Level) *querydomain.WindowPolicy {
	t.Helper()
	p, err := querydomain.NewWindowPolicy(querydomain.WindowPolicyConfig{
		HotDays:     hotDays,
		ColdDays:    coldDays,
		HotMinLevel: min,
	})
	require.NoError(t, err)
	return p
}
