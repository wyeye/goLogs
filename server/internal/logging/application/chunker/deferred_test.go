package chunker

// Regression tests of the residual fixes:
//
//	FIX 1  an ack that fails outside a builder commit is retried by tick through
//	       the partition's current consumer instead of waiting for the next owner
//	FIX 2  segment spool files live in a private, lock-guarded per-process
//	       directory, so the startup sweep cannot delete a live spool file of
//	       another chunker on the same host

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/buffer"
)

// failFirstAckBuffer wraps a Buffer so the consumers it creates fail their first
// N Ack calls.
type failFirstAckBuffer struct {
	buffer.Buffer
	failures int
}

// NewConsumer implements buffer.Buffer.
func (b *failFirstAckBuffer) NewConsumer(group string, partition int, name string) (buffer.Consumer, error) {
	cons, err := b.Buffer.NewConsumer(group, partition, name)
	if err != nil {
		return nil, err
	}
	return &failFirstAckConsumer{Consumer: cons, remaining: b.failures}, nil
}

// failFirstAckConsumer fails its first N Ack calls.
type failFirstAckConsumer struct {
	buffer.Consumer

	mu        sync.Mutex
	remaining int
}

// Ack implements buffer.Consumer.
func (c *failFirstAckConsumer) Ack(ctx context.Context, ids ...string) error {
	c.mu.Lock()
	fail := c.remaining > 0
	if fail {
		c.remaining--
	}
	c.mu.Unlock()
	if fail {
		return errInjectedStore
	}
	return c.Consumer.Ack(ctx, ids...)
}

// TestDeferredAckRetriesUnknownKindEntry pins FIX 1 for ackNow: a buffer entry of
// an unknown kind produces no rows, and when its immediate ack fails it stays in
// the buffer PEL. The deferred ack set must retry it on the next tick through the
// current consumer, so it does not pin the trim floor until a restart.
func TestDeferredAckRetriesUnknownKindEntry(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	cfg := env.config()
	cfg.Buffer = &failFirstAckBuffer{Buffer: env.buf, failures: 1}
	recv := testStart.UnixMicro()
	env.appendRaw(0, buffer.Kind(250), "svc-unknown", recv, []byte("whatever"), 1)

	c, _ := env.startNew(cfg)
	waitFor(t, "the deferred ack of the unknown-kind entry", func() bool {
		return env.pendingEntries() == 0 && c.DeferredAcks(0) == 0
	})
	require.Zero(t, c.EntryRefs())
}

// TestDeferredAckRetriesRoutingGuard pins FIX 1 for releaseEntryGuard: the
// builder commits during routing, the guard's ack fails, and the entry must be
// acknowledged by the tick retry (not only by the next owner's recovery).
func TestDeferredAckRetriesRoutingGuard(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	cfg := env.config()
	cfg.SegmentTargetRawBytes = 1 // every builder seals while the entry is routed
	cfg.Buffer = &failFirstAckBuffer{Buffer: env.buf, failures: 1}
	recv := testStart.UnixMicro()
	env.appendLogs(0, "svc-guard", recv, mkLog(1, "svc-guard", recv, recv))

	c, _ := env.startNew(cfg)
	waitFor(t, "the deferred guard ack to be retried", func() bool {
		return len(env.manifests()) == 1 && env.pendingEntries() == 0
	})
	waitFor(t, "the deferred ack set to drain", func() bool { return c.DeferredAcks(0) == 0 })
	require.Zero(t, c.EntryRefs())
}

// TestDeferredAcksDroppedWhenPartitionCloses pins that the retry set of a
// partition is dropped when its consumer closes: the next owner's recovery
// re-reads the entries, so keeping stale ids would retry through a dead consumer.
func TestDeferredAcksDroppedWhenPartitionCloses(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	c, err := New(env.config())
	require.NoError(t, err)

	cons, err := env.buf.NewConsumer(GroupName, 0, "owner")
	require.NoError(t, err)
	failing := &ackFailConsumer{Consumer: cons, fail: true}
	c.setConsumer(0, failing)

	c.deferAck(0, "E1")
	c.deferAck(0, "E2")
	require.Equal(t, 2, c.DeferredAcks(0))

	c.closeConsumer(0) // the retry fails through the failing consumer
	require.Zero(t, c.DeferredAcks(0), "closing the partition drops its deferred acks")
}

// TestDeferredAcksDroppedAtShutdown pins that closeConsumers forgets the retry
// sets of every partition.
func TestDeferredAcksDroppedAtShutdown(t *testing.T) {
	env := newTestEnv(t, 2, testStart)
	c, err := New(env.config())
	require.NoError(t, err)

	cons0, err := env.buf.NewConsumer(GroupName, 0, "owner")
	require.NoError(t, err)
	cons1, err := env.buf.NewConsumer(GroupName, 1, "owner")
	require.NoError(t, err)
	c.setConsumer(0, cons0)
	c.setConsumer(1, cons1)
	c.deferAck(0, "E1")
	c.deferAck(1, "E2")

	c.closeConsumers()
	require.Zero(t, c.DeferredAcks(0))
	require.Zero(t, c.DeferredAcks(1))
}

// TestDeferredAckNotRecordedForCommittedBuilder pins that ackCommitted keeps its
// own builder-retry semantics: only an ack outside a builder commit is deferred.
// (The builder path restores the refs and retries the commit itself.)
func TestDeferredAckNotRecordedForCommittedBuilder(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	c, err := New(env.config())
	require.NoError(t, err)

	ack := &recordingAcker{failFirst: true}
	c.refAdd(0, "E1")
	require.ErrorIs(t, c.ackCommitted(context.Background(), 0, ack.ack, []string{"E1"}), errInjectedStore)
	require.Equal(t, 1, c.EntryRefs(), "the reference is restored for the commit retry")
	require.Zero(t, c.DeferredAcks(0), "a builder ack failure is retried by the builder, not deferred")
}
