package application_test

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/access/application"
	"github.com/wyeye/goLogs/server/internal/access/domain"
	"github.com/wyeye/goLogs/server/internal/access/infrastructure/memory"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// baseTime is the fixed clock of every unit test.
var baseTime = time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)

// seqIDs is a deterministic kernel.IDGenerator.
type seqIDs struct {
	mu sync.Mutex
	n  int64
}

func (g *seqIDs) Next(time.Time) kernel.RecordID {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.n++
	return kernel.RecordID(1_000_000 + g.n)
}

// zeroIDs is a kernel.IDGenerator that never allocates, like a revoked snowflake
// observed through the plain Next API.
type zeroIDs struct{}

func (zeroIDs) Next(time.Time) kernel.RecordID { return 0 }

// recordingInvalidator counts Invalidate calls.
type recordingInvalidator struct {
	mu    sync.Mutex
	calls []int64
}

func (r *recordingInvalidator) Invalidate(appID int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, appID)
}

func (r *recordingInvalidator) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.calls)
}

type fixture struct {
	store  *memory.Store
	clock  *kernel.FakeClock
	ids    *seqIDs
	inv    *recordingInvalidator
	svc    *application.Service
	cfg    application.ServiceConfig
	ctx    context.Context
	sample application.RegisterApplicationInput
}

// fixtureOption customises the service built by newFixture (repository wrapper,
// id generator, logger). It sees the still-mutable ServiceConfig.
type fixtureOption func(f *fixture, cfg *application.ServiceConfig)

// withRepository replaces the application/key repository of the service.
func withRepository(repo domain.ApplicationRepository) fixtureOption {
	return func(_ *fixture, cfg *application.ServiceConfig) { cfg.Applications = repo }
}

// withIDs replaces the id generator of the service.
func withIDs(ids kernel.IDGenerator) fixtureOption {
	return func(_ *fixture, cfg *application.ServiceConfig) { cfg.IDs = ids }
}

// withLogger sets the audit logger of the service.
func withLogger(l *slog.Logger) fixtureOption {
	return func(_ *fixture, cfg *application.ServiceConfig) { cfg.Logger = l }
}

func newFixture(t *testing.T, opts ...fixtureOption) *fixture {
	t.Helper()
	f := &fixture{
		store: memory.New(),
		clock: kernel.NewFakeClock(baseTime),
		ids:   &seqIDs{},
		inv:   &recordingInvalidator{},
		ctx:   context.Background(),
	}
	f.cfg = application.ServiceConfig{
		Applications: f.store,
		Rules:        f.store,
		Clock:        f.clock,
		IDs:          f.ids,
		Invalidators: []application.Invalidator{f.inv},
		// Keep the audit trail out of the test output; audit_test.go wires a real
		// handler when it asserts on the lines.
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(f, &f.cfg)
		}
	}
	svc, err := application.NewService(f.cfg)
	require.NoError(t, err)
	f.svc = svc
	f.sample = application.RegisterApplicationInput{
		Name:       "acme-mall",
		DailyBytes: int64Ptr(5 << 30),
		RateBps:    int64Ptr(2 << 20),
	}
	return f
}

func (f *fixture) register(t *testing.T) domain.Application {
	t.Helper()
	app, err := f.svc.RegisterApplication(f.ctx, f.sample)
	require.NoError(t, err)
	return app
}

func int64Ptr(v int64) *int64 { return &v }

func intPtr(v int) *int { return &v }

func nowUS(t *testing.T, f *fixture) int64 { t.Helper(); return f.clock.Now().UnixMicro() }
