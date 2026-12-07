package chunker

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
)

// TestQuarantineRetryByteBudget pins WARNING 1: the per-partition quarantine
// retry queue is bounded by payload bytes, not only by the entry count, so a
// burst of maximum-size entries cannot hold tens of MiB per partition outside the
// chunker's memory accounting. A refused entry stays pending in the buffer and
// the queue accepts jobs again once it drained.
func TestQuarantineRetryByteBudget(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	sink := &recordingDeadLetter{}
	cfg := env.config()
	cfg.DeadLetter = sink
	c, err := New(cfg)
	require.NoError(t, err)
	cons, err := env.buf.NewConsumer(GroupName, 0, "budget-test")
	require.NoError(t, err)
	defer func() { require.NoError(t, cons.Close()) }()
	c.setConsumer(0, cons)

	bucket := BucketStart(testStart.UnixMicro(), testTZ)
	half := make([]byte, maxQuarantineRetryBytes/2)
	job := func(id string, payload []byte) quarantineJob {
		return quarantineJob{
			entry:  buffer.Entry{ID: id, Kind: buffer.KindLog, Payload: payload},
			bucket: bucket, kind: domain.SegmentLog,
		}
	}

	c.deferQuarantine(0, job("A", half))
	c.deferQuarantine(0, job("B", half))
	require.Len(t, c.quarantineRetry[0], 2)
	require.Equal(t, int64(maxQuarantineRetryBytes), c.quarantineRetryBytes[0])

	c.deferQuarantine(0, job("C", half[:1]))
	require.Len(t, c.quarantineRetry[0], 2, "the byte budget refuses the next job")
	require.Equal(t, int64(maxQuarantineRetryBytes), c.quarantineRetryBytes[0])

	oversized := make([]byte, maxQuarantineRetryBytes+1)
	c.deferQuarantine(0, job("D", oversized))
	require.Len(t, c.quarantineRetry[0], 2, "a single payload above the budget is never queued")
	require.Equal(t, int64(maxQuarantineRetryBytes), c.quarantineRetryBytes[0])

	// The sink recovered: the retry quarantines and acknowledges both jobs, and
	// the byte accounting is released with them.
	c.retryQuarantines(context.Background(), 0)
	require.Empty(t, c.quarantineRetry[0])
	require.Zero(t, c.quarantineRetryBytes[0])
	require.Len(t, sink.snapshot(), 2)

	c.deferQuarantine(0, job("E", half))
	require.Len(t, c.quarantineRetry[0], 1, "the queue accepts jobs again after it drained")
	require.Equal(t, int64(len(half)), c.quarantineRetryBytes[0])
}
