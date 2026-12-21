package main

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/config"
)

// TestShutdownWaitsForBackgroundFlushWithIndependentBudget: even when the HTTP
// shutdown context is already exhausted, Shutdown waits for the supervised
// background role to finish its internal flush before closing resources.
func TestShutdownWaitsForBackgroundFlushWithIndependentBudget(t *testing.T) {
	appCtx, cancel := context.WithCancel(context.Background())
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := config.Default()

	var (
		mu     sync.Mutex
		events []string
	)
	record := func(e string) {
		mu.Lock()
		events = append(events, e)
		mu.Unlock()
	}

	app := &App{
		cfg:     &cfg,
		log:     logger,
		ctx:     appCtx,
		cancel:  cancel,
		stopped: make(chan struct{}),
		closers: []func(){func() { record("close") }},
	}
	app.sup = newSupervisor(appCtx, cancel, logger)

	started := make(chan struct{})
	app.sup.Go("slow-flush", func(ctx context.Context) error {
		close(started)
		<-ctx.Done()
		// Simulate a role's internal best-effort flush with a fresh context.
		fctx, fcancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer fcancel()
		select {
		case <-time.After(50 * time.Millisecond):
		case <-fctx.Done():
			return fctx.Err()
		}
		record("flush")
		return nil
	})
	<-started

	// The caller context is already expired (as if the HTTP drain consumed it).
	ctx, shCancel := context.WithCancel(context.Background())
	shCancel()
	require.NoError(t, app.Shutdown(ctx))

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []string{"flush", "close"}, events,
		"resources must only be closed after the background flush finished")
}

// TestShutdownDoesNotCloseResourcesWhileTaskIsStillRunning: if the independent
// background budget expires, Shutdown reports the error and leaves middleware
// resources open rather than closing DB/Redis/S3 under a live goroutine.
func TestShutdownDoesNotCloseResourcesWhileTaskIsStillRunning(t *testing.T) {
	appCtx, cancel := context.WithCancel(context.Background())
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := config.Default()
	var (
		mu      sync.Mutex
		closed  bool
		release = make(chan struct{})
	)
	app := &App{
		cfg:               &cfg,
		log:               logger,
		ctx:               appCtx,
		cancel:            cancel,
		stopped:           make(chan struct{}),
		bgShutdownTimeout: 20 * time.Millisecond,
		closers:           []func(){func() { mu.Lock(); closed = true; mu.Unlock() }},
	}
	app.sup = newSupervisor(appCtx, cancel, logger)
	done := make(chan struct{})
	app.sup.Go("stuck", func(ctx context.Context) error {
		<-release
		close(done)
		return nil
	})

	err := app.Shutdown(context.Background())
	require.Error(t, err)
	mu.Lock()
	require.False(t, closed, "middleware resources must not be closed while a background goroutine lives")
	mu.Unlock()
	close(release)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the background task did not finish")
	}
}

// TestBackgroundShutdownBudgetExceedsRoleFlushTimeout pins the invariant that
// the supervisor wait budget is larger than the chunker's 30s internal shutdown
// flush.
func TestBackgroundShutdownBudgetExceedsRoleFlushTimeout(t *testing.T) {
	require.Greater(t, defaultBackgroundShutdownTimeout, 30*time.Second)
}
