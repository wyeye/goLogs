package compactor

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// stageMetrics records Metrics.StageDone and Metrics.GetsDone calls.
type stageMetrics struct {
	NoopMetrics

	mu       sync.Mutex
	stages   map[string]time.Duration
	calls    map[string]int
	gets     int64
	getsCall int
}

func newStageMetrics() *stageMetrics {
	return &stageMetrics{stages: map[string]time.Duration{}, calls: map[string]int{}}
}

func (m *stageMetrics) StageDone(kind logdomain.SegmentKind, stage string, elapsed time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stages[stage] += elapsed
	m.calls[stage]++
}

func (m *stageMetrics) GetsDone(kind logdomain.SegmentKind, gets int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.gets += gets
	m.getsCall++
}

func (m *stageMetrics) snapshot() (map[string]time.Duration, map[string]int, int64, int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	stages := make(map[string]time.Duration, len(m.stages))
	for k, v := range m.stages {
		stages[k] = v
	}
	calls := make(map[string]int, len(m.calls))
	for k, v := range m.calls {
		calls[k] = v
	}
	return stages, calls, m.gets, m.getsCall
}

// TestMergeReportsStageMetrics pins the C1 stage instrumentation: a successful
// merge reports every stage and the number of object-store GETs it made.
func TestMergeReportsStageMetrics(t *testing.T) {
	m := newStageMetrics()
	f := newFixture(t, func(c *Config) { c.Metrics = m })
	for s := 0; s < 3; s++ {
		recs := make([]logdomain.LogRecord, 0, 10)
		for i := 0; i < 10; i++ {
			recs = append(recs, f.logRec(bucketUS+int64(s*10+i)*secUS, kernel.LevelInfo, svc, fmt.Sprintf("record %d-%d", s, i)))
		}
		f.addLogSegment(svc, bucketUS, recs)
	}
	stats, err := f.c.RunOnce(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, stats.Merged)

	stages, calls, gets, getsCalls := m.snapshot()
	for _, stage := range mergeStages {
		require.Contains(t, stages, stage, "every merge stage must be reported")
		require.Equal(t, 1, calls[stage], "one merge reports each stage once")
	}
	require.Positive(t, stages[stageRead], "the read stage must be measured")
	require.Equal(t, 1, getsCalls)
	// 3 sources: footer + header + block reads each, plus the verification
	// footer read of the merged object.
	require.GreaterOrEqual(t, gets, int64(3), "the merge GETs must be counted")
}

// TestMergeReportsStagesOfAFailedMerge checks the failure path: a merge that
// fails in the manifest stage still reports the stages it ran, so a failing
// compaction can be attributed.
func TestMergeReportsStagesOfAFailedMerge(t *testing.T) {
	m := newStageMetrics()
	f := newFixture(t, func(c *Config) {
		c.Metrics = m
		c.Manifest = &failingManifest{ChunkManifestRepository: c.Manifest, failures: 1}
	})
	for s := 0; s < 3; s++ {
		recs := make([]logdomain.LogRecord, 0, 10)
		for i := 0; i < 10; i++ {
			recs = append(recs, f.logRec(bucketUS+int64(s*10+i)*secUS, kernel.LevelInfo, svc, fmt.Sprintf("record %d-%d", s, i)))
		}
		f.addLogSegment(svc, bucketUS, recs)
	}
	stats, err := f.c.RunOnce(t.Context())
	// A failed group is isolated: the run finishes and counts the error.
	require.NoError(t, err)
	require.Equal(t, 1, stats.Errors)

	stages, _, gets, getsCalls := m.snapshot()
	require.Contains(t, stages, stageRead)
	require.Contains(t, stages, stageManifest)
	require.Positive(t, stages[stageManifest])
	require.Equal(t, 1, getsCalls)
	require.Positive(t, gets)
}
