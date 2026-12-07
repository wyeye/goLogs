package chunker

import (
	"context"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/internal/platform/dlq"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
)

// TestObjectDeadLetterUsesSharedLayout pins the unified dead-letter key layout
// of platform/dlq for the chunker stage: the HotIndexer writes below the same
// "dlq/" prefix with stage=indexer, so an operator finds both under one tree.
func TestObjectDeadLetterUsesSharedLayout(t *testing.T) {
	t.Parallel()
	store := objstore.NewMemory()
	sink := NewObjectDeadLetter(store, "")
	require.Implements(t, (*DeadLetterSink)(nil), sink)

	recv := int64(1735689600000000) // 2025-01-01T00:00:00Z
	q := Quarantine{
		Entry: buffer.Entry{
			ID: "1735689600000-3", Partition: 7, Kind: buffer.KindSpan,
			Service: "order-svc", RecvUS: recv, Count: 2, Payload: []byte("[]\n42\n"),
		},
		Partition:     7,
		BucketStartUS: recv,
		Reason:        "undecodable_lines",
	}
	require.NoError(t, sink.Put(context.Background(), q))

	var keys []string
	require.NoError(t, store.List(context.Background(), dlq.Prefix, func(info objstore.ObjectInfo) error {
		keys = append(keys, info.Key)
		return nil
	}))
	require.Equal(t, []string{
		"dlq/chunker/span/dt=20250101/p7/1735689600000-3-undecodable_lines.ndjson",
	}, keys)

	info, err := store.Head(context.Background(), keys[0])
	require.NoError(t, err)
	require.Equal(t, dlq.StageChunker, info.Meta["golog-dlq-stage"])
	require.Equal(t, "undecodable_lines", info.Meta["golog-dlq-reason"])
	require.Equal(t, q.Entry.ID, info.Meta["golog-entry-id"])
	require.Equal(t, "7", info.Meta["golog-partition"])

	rc, err := store.GetRange(context.Background(), keys[0], 0, -1)
	require.NoError(t, err)
	defer func() { _ = rc.Close() }()
	got, err := io.ReadAll(rc)
	require.NoError(t, err)
	require.Equal(t, q.Entry.Payload, got)

	// A crash replay of the same entry overwrites instead of duplicating.
	require.NoError(t, sink.Put(context.Background(), q))
	count := 0
	require.NoError(t, store.List(context.Background(), dlq.Prefix, func(objstore.ObjectInfo) error {
		count++
		return nil
	}))
	require.Equal(t, 1, count)
}

// TestObjectDeadLetterHonoursPrefix checks the configured chunker.dead_letter_prefix
// is used, with or without a trailing slash.
func TestObjectDeadLetterHonoursPrefix(t *testing.T) {
	t.Parallel()
	for _, prefix := range []string{"quarantine", "quarantine/"} {
		store := objstore.NewMemory()
		sink := NewObjectDeadLetter(store, prefix)
		require.NoError(t, sink.Put(context.Background(), Quarantine{
			Entry:  buffer.Entry{ID: "1-0", Kind: buffer.KindLog, Payload: []byte("x\n")},
			Reason: "undecodable_lines",
		}))
		var keys []string
		require.NoError(t, store.List(context.Background(), "quarantine/", func(info objstore.ObjectInfo) error {
			keys = append(keys, info.Key)
			return nil
		}))
		require.Len(t, keys, 1)
		require.Contains(t, keys[0], "quarantine/chunker/log/")
	}
}

// TestObjectDeadLetterWithoutStoreFailsInsteadOfPanicking documents the
// behaviour of an unwired sink: Put returns an error so the entry stays pending.
func TestObjectDeadLetterWithoutStoreFailsInsteadOfPanicking(t *testing.T) {
	t.Parallel()
	sink := NewObjectDeadLetter(nil, "")
	require.Error(t, sink.Put(context.Background(), Quarantine{Entry: buffer.Entry{ID: "1-0"}}))
}
