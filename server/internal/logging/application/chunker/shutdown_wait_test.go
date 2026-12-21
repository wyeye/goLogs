package chunker

import (
	"context"
	"io"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/objstore"
)

// blockingPutStore blocks Put until release is closed, so a shutdown flush can
// be held in flight deterministically.
type blockingPutStore struct {
	objstore.Store
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *blockingPutStore) Put(ctx context.Context, key string, body io.Reader, size int64, meta map[string]string) error {
	s.once.Do(func() { close(s.started) })
	select {
	case <-s.release:
	case <-ctx.Done():
		return ctx.Err()
	}
	return s.Store.Put(ctx, key, body, size, meta)
}

// TestShutdownWaitsForFlushGoroutineBeforeSpoolCleanup pins the flushWhere/Run
// shutdown hand-off: Run must not return (and remove its private spool
// directory) while a shutdown flush goroutine is still uploading a segment.
func TestShutdownWaitsForFlushGoroutineBeforeSpoolCleanup(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	recv := testStart.UnixMicro()
	env.appendLogs(0, "svc-shutdown-wait", recv, mkLog(1, "svc-shutdown-wait", recv, recv))

	blocking := &blockingPutStore{
		Store:   env.store,
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	cfg := env.config()
	cfg.Store = blocking
	c, err := New(cfg)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()

	var spoolDir string
	waitFor(t, "the builder to open and spool dir to exist", func() bool {
		if c.OpenBuilders() != 1 {
			return false
		}
		c.spoolMu.Lock()
		spoolDir = c.spoolDir
		c.spoolMu.Unlock()
		return spoolDir != ""
	})

	cancel()
	select {
	case <-blocking.started:
	case <-time.After(5 * time.Second):
		t.Fatal("the shutdown flush never started uploading")
	}

	// The flush goroutine is blocked in Put: Run must still be waiting and the
	// spool file/directory must still exist.
	select {
	case err := <-done:
		t.Fatalf("Run returned (%v) while its shutdown flush goroutine was still in Put", err)
	default:
	}
	_, err = os.Stat(spoolDir)
	require.NoError(t, err, "the private spool directory must stay until the flush converged")

	close(blocking.release)
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after the flush completed")
	}
	_, err = os.Stat(spoolDir)
	require.True(t, os.IsNotExist(err), "the spool directory is removed only after all flush goroutines exited")
}
