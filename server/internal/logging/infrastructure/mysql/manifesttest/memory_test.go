package manifesttest_test

import (
	"testing"
	"time"

	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/memory"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/mysql/manifesttest"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// TestMemoryManifestContract proves that the in-memory fake used by other
// packages' unit tests satisfies the same contract as the sqldb repository (no
// infrastructure required).
func TestMemoryManifestContract(t *testing.T) {
	clock := kernel.NewFakeClock(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	repo := memory.NewManifest(func() int64 { return clock.Now().UnixMicro() })
	manifesttest.RunManifestContract(t, repo)
}
