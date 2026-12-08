package application

import (
	"errors"
	"fmt"
	"log/slog"
	"time"

	loggingdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	querydomain "github.com/wyeye/goLogs/server/internal/query/domain"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Defaults of the Query application layer (docs/architecture.md §9,
// docs/api.md §2, §3.5).
const (
	// DefaultBudgetBytes is the default cold scan byte budget (5 GiB).
	DefaultBudgetBytes int64 = 5 << 30
	// DefaultBudgetSegments is the default cold scan segment budget.
	DefaultBudgetSegments = 5000
	// DefaultSealLag is how long a segment needs to be sealed and committed
	// (segment_max_age, docs/architecture.md §4).
	DefaultSealLag = 5 * time.Minute
	// DefaultTailBuffer is the per-subscriber live-tail buffer; when it is full
	// the oldest event is dropped and a lagged event is emitted.
	DefaultTailBuffer = 128
	// DefaultWatchTTL is the TTL of the collector watch marker (docs/api.md §3.5).
	DefaultWatchTTL = 30 * time.Second
	// DefaultWatchRenewInterval is how often the watch markers are renewed.
	DefaultWatchRenewInterval = 10 * time.Second
	// DefaultHeartbeatInterval is the live-tail heartbeat interval
	// (docs/api.md §3.5).
	DefaultHeartbeatInterval = 15 * time.Second
	// MaxTailServices is the largest number of services of one SSE stream
	// (docs/api.md §3.5). It mirrors the HTTP transport cap so direct callers of
	// TailService cannot exceed it either.
	MaxTailServices = 15
)

// Ticker abstracts *time.Ticker so tests can drive heartbeats and watch
// renewals deterministically.
type Ticker interface {
	// Chan returns the tick channel.
	Chan() <-chan time.Time
	// Stop stops the ticker.
	Stop()
}

type systemTicker struct{ t *time.Ticker }

func (s systemTicker) Chan() <-chan time.Time { return s.t.C }
func (s systemTicker) Stop()                  { s.t.Stop() }

// systemNewTicker returns a Ticker backed by time.NewTicker.
func systemNewTicker(d time.Duration) Ticker { return systemTicker{t: time.NewTicker(d)} }

// Config configures the Query application layer. The same struct is used by all
// constructors; each constructor validates only the dependencies and knobs it
// needs. Zero values fall back to the documented defaults.
type Config struct {
	// Policy is the query window policy (nil means the documented defaults).
	Policy *querydomain.WindowPolicy
	// HotLogs is the hot log day-table port (required by LogsService).
	HotLogs loggingdomain.HotLogRepository
	// ColdLogs is the S3 cold log reader (required by LogsService).
	ColdLogs loggingdomain.ColdLogReader
	// HotSpans is the hot span day-table port (required by TraceService).
	HotSpans tracingdomain.HotSpanRepository
	// ColdSpans is the S3 cold span reader (optional; without it trace details
	// only contain hot spans and carry a cold_unavailable warning).
	ColdSpans tracingdomain.ColdSpanReader
	// CatalogQueries is the Catalog read side (required by CatalogFacade).
	CatalogQueries CatalogQueries
	// CatalogTimezone is bucket_tz used for the /stats/overview hour axis (nil
	// means UTC).
	CatalogTimezone *time.Location
	// TailSource is the live-tail Pub/Sub port (required by TailService).
	TailSource TailSource
	// CursorSecret signs the pagination cursors. Required; must be stable
	// across Query nodes and must never be exposed to clients.
	CursorSecret []byte
	// Clock is the time source (nil means kernel.SystemClock).
	Clock kernel.Clock
	// Logger is the structured logger (nil means a discarding logger).
	Logger *slog.Logger
	// Budget bounds a cold scan (zero means the 5 GiB / 5000 segment defaults).
	Budget kernel.ScanBudget
	// SealLag is the S3 seal lag; a query whose window reaches into
	// [now-SealLag, now) gets the recent_gap treatment (default 5min).
	SealLag time.Duration
	// MaxSpansPerTrace caps the spans assembled by GET /traces/{id}
	// (query.max_spans_per_trace; zero means query/domain.MaxTraceSpans). The
	// earliest spans are kept (docs/api.md §4.2).
	MaxSpansPerTrace int
	// CursorTTL is the cursor lifetime (default 15min).
	CursorTTL time.Duration
	// TailBuffer is the live-tail per-subscriber buffer (default 128).
	TailBuffer int
	// WatchTTL is the collector watch marker TTL (default 30s).
	WatchTTL time.Duration
	// WatchRenewInterval is the watch marker renewal interval (default 10s).
	WatchRenewInterval time.Duration
	// HeartbeatInterval is the live-tail heartbeat interval (default 15s).
	HeartbeatInterval time.Duration
	// NewTicker creates the heartbeat/watch tickers (nil means time.NewTicker).
	NewTicker func(time.Duration) Ticker
}

// DefaultConfig returns a Config with the documented defaults and no
// dependencies.
func DefaultConfig() Config {
	return Config{
		Clock:              kernel.SystemClock{},
		Budget:             kernel.ScanBudget{MaxBytes: DefaultBudgetBytes, MaxSegments: DefaultBudgetSegments},
		SealLag:            DefaultSealLag,
		MaxSpansPerTrace:   querydomain.MaxTraceSpans,
		CursorTTL:          querydomain.DefaultCursorTTL,
		TailBuffer:         DefaultTailBuffer,
		WatchTTL:           DefaultWatchTTL,
		WatchRenewInterval: DefaultWatchRenewInterval,
		HeartbeatInterval:  DefaultHeartbeatInterval,
		NewTicker:          systemNewTicker,
	}
}

// withDefaults returns a copy of c with zero values replaced by defaults.
func (c Config) withDefaults() Config {
	if c.Clock == nil {
		c.Clock = kernel.SystemClock{}
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.DiscardHandler)
	}
	if c.Budget == (kernel.ScanBudget{}) {
		c.Budget = kernel.ScanBudget{MaxBytes: DefaultBudgetBytes, MaxSegments: DefaultBudgetSegments}
	}
	if c.SealLag == 0 {
		c.SealLag = DefaultSealLag
	}
	if c.MaxSpansPerTrace == 0 {
		c.MaxSpansPerTrace = querydomain.MaxTraceSpans
	}
	if c.CursorTTL == 0 {
		c.CursorTTL = querydomain.DefaultCursorTTL
	}
	if c.TailBuffer == 0 {
		c.TailBuffer = DefaultTailBuffer
	}
	if c.WatchTTL == 0 {
		c.WatchTTL = DefaultWatchTTL
	}
	if c.WatchRenewInterval == 0 {
		c.WatchRenewInterval = DefaultWatchRenewInterval
	}
	if c.HeartbeatInterval == 0 {
		c.HeartbeatInterval = DefaultHeartbeatInterval
	}
	if c.NewTicker == nil {
		c.NewTicker = systemNewTicker
	}
	if c.CatalogTimezone == nil {
		c.CatalogTimezone = time.UTC
	}
	return c
}

// policy returns the window policy, building the documented default when none
// was configured.
func (c Config) policy() (*querydomain.WindowPolicy, error) {
	if c.Policy != nil {
		return c.Policy, nil
	}
	p, err := querydomain.NewWindowPolicy(querydomain.WindowPolicyConfig{})
	if err != nil {
		return nil, fmt.Errorf("query: build default window policy: %w", err)
	}
	return p, nil
}

// validateTimings checks the non-negative time knobs of c.
func (c Config) validateTimings() error {
	switch {
	case c.SealLag < 0:
		return fmt.Errorf("query: SealLag must be >= 0, got %s", c.SealLag)
	case c.CursorTTL < 0:
		return fmt.Errorf("query: CursorTTL must be > 0, got %s", c.CursorTTL)
	case c.TailBuffer < 0:
		return fmt.Errorf("query: TailBuffer must be > 0, got %d", c.TailBuffer)
	case c.WatchTTL < 0:
		return fmt.Errorf("query: WatchTTL must be > 0, got %s", c.WatchTTL)
	case c.WatchRenewInterval < 0:
		return fmt.Errorf("query: WatchRenewInterval must be > 0, got %s", c.WatchRenewInterval)
	case c.HeartbeatInterval < 0:
		return fmt.Errorf("query: HeartbeatInterval must be > 0, got %s", c.HeartbeatInterval)
	}
	return nil
}

// requireCursorSecret validates the cursor secret.
func (c Config) requireCursorSecret() error {
	if len(c.CursorSecret) == 0 {
		return errors.New("query: CursorSecret is required")
	}
	return nil
}
