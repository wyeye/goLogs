package indexer

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/buffer"
)

// TestDeadLetterRetryByteBudget pins WARNING 1: the retry queue is bounded by
// payload bytes, not only by the entry count, so a burst of maximum-size entries
// cannot hold tens of MiB per worker outside the memory accounting. A refused
// entry stays pending in the buffer and the queue accepts jobs again once it
// drained.
func TestDeadLetterRetryByteBudget(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	cons, err := h.buf.NewConsumer(GroupName, 0, "budget-test")
	require.NoError(t, err)
	defer func() { require.NoError(t, cons.Close()) }()
	w := &worker{ix: h.ix, partition: 0, cons: cons}

	half := make([]byte, maxDLQRetryBytes/2)
	job := func(id string, payload []byte) dlqJob {
		return dlqJob{entry: buffer.Entry{ID: id, Kind: buffer.KindLog, Payload: payload}, reason: DeadLetterMalformed}
	}

	w.deferDeadLetter(job("A", half))
	w.deferDeadLetter(job("B", half))
	require.Len(t, w.dlqRetry, 2)
	require.Equal(t, int64(maxDLQRetryBytes), w.dlqRetryBytes)

	w.deferDeadLetter(job("C", half[:1]))
	require.Len(t, w.dlqRetry, 2, "the byte budget refuses the next job")
	require.Equal(t, int64(maxDLQRetryBytes), w.dlqRetryBytes)

	oversized := make([]byte, maxDLQRetryBytes+1)
	w.deferDeadLetter(job("D", oversized))
	require.Len(t, w.dlqRetry, 2, "a single payload above the budget is never queued")
	require.Equal(t, int64(maxDLQRetryBytes), w.dlqRetryBytes)

	// Without a dead-letter sink the payload counts as safe, so the retry drains
	// the queue (and its byte accounting) instead of growing it.
	w.retryDeadLetters(context.Background())
	require.Empty(t, w.dlqRetry)
	require.Zero(t, w.dlqRetryBytes)

	w.deferDeadLetter(job("E", half))
	require.Len(t, w.dlqRetry, 1, "the queue accepts jobs again after it drained")
	require.Equal(t, int64(len(half)), w.dlqRetryBytes, "the byte accounting is reset with the queue")
}

// TestDeadLetterRetryIsBoundedPerPass pins the per-iteration cap: one pass writes
// at most dlqRetryBatch dead letters, so a burst is drained over several
// iterations and the byte accounting follows the queue exactly.
func TestDeadLetterRetryIsBoundedPerPass(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil) // no sink: a quarantine reports success
	cons, err := h.buf.NewConsumer(GroupName, 0, "drain-test")
	require.NoError(t, err)
	defer func() { require.NoError(t, cons.Close()) }()
	w := &worker{ix: h.ix, partition: 0, cons: cons}

	payload := []byte("still not json\n")
	const jobs = 10 // more than one pass can process
	for i := 0; i < jobs; i++ {
		w.deferDeadLetter(dlqJob{
			entry: buffer.Entry{
				ID:      fmt.Sprintf("job-%d", i),
				Kind:    buffer.KindLog,
				Payload: append([]byte(nil), payload...),
			},
			reason: DeadLetterMalformed,
		})
	}
	require.Len(t, w.dlqRetry, jobs)
	require.Equal(t, int64(jobs*len(payload)), w.dlqRetryBytes)

	passes := jobs/dlqRetryBatch + 1
	for pass := 1; pass <= passes; pass++ {
		w.retryDeadLetters(context.Background())
		want := jobs - pass*dlqRetryBatch
		if want < 0 {
			want = 0
		}
		require.Len(t, w.dlqRetry, want, "one pass processes at most dlqRetryBatch jobs")
		require.Equal(t, int64(want*len(payload)), w.dlqRetryBytes)
	}
	require.Empty(t, w.dlqRetry)
	require.Zero(t, w.dlqRetryBytes, "the byte accounting returns to zero with the drained queue")
}
