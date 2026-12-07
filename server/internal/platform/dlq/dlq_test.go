package dlq

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// recvUS is the receive time of the fixture records: 2025-01-01T03:04:05.006Z.
var recvUS = time.Date(2025, 1, 1, 3, 4, 5, 6_000_000, time.UTC).UnixMicro()

// listKeys returns every stored object key below prefix.
func listKeys(t *testing.T, store objstore.Store, prefix string) []string {
	t.Helper()
	var keys []string
	require.NoError(t, store.List(context.Background(), prefix, func(info objstore.ObjectInfo) error {
		keys = append(keys, info.Key)
		return nil
	}))
	return keys
}

func TestKeyLayout(t *testing.T) {
	t.Parallel()
	store := objstore.NewMemory()
	w, err := NewWriter(store, "")
	require.NoError(t, err)
	require.Equal(t, "dlq/", w.Prefix())

	w, err = NewWriter(store, "quarantine/")
	require.NoError(t, err)
	require.Equal(t, "quarantine/", w.Prefix())

	w, err = NewWriter(store, "")
	require.NoError(t, err)
	require.Equal(t,
		"dlq/chunker/log/dt=20250101/p3/1735.0-0-undecodable_lines.ndjson",
		w.Key(Record{
			Stage: StageChunker, Kind: KindLog, Reason: "undecodable_lines",
			EntryID: "1735.0-0", Partition: 3, RecvUS: recvUS,
		}))

	require.Equal(t,
		"dlq/indexer/span/dt=20250101/p11/9-0-malformed_ndjson.ndjson",
		w.Key(Record{
			Stage: StageIndexer, Kind: KindSpan, Reason: "malformed_ndjson",
			EntryID: "9-0", Partition: 11, RecvUS: recvUS,
		}))

	// Unsafe characters are replaced, the reason/kind fall back sensibly and the
	// partition can be any value.
	require.Equal(t,
		"dlq/indexer/_/dt=20250101/p0/a_b_c_-unknown.ndjson",
		w.Key(Record{Stage: StageIndexer, Kind: "?", Reason: "", EntryID: "a b/c%", RecvUS: recvUS}))
}

func TestKeyUsesClockWithoutReceiveTime(t *testing.T) {
	t.Parallel()
	clock := kernel.NewFakeClock(time.Date(2024, 12, 31, 23, 59, 0, 0, time.UTC))
	w, err := NewWriterWithClock(objstore.NewMemory(), "dlq", clock)
	require.NoError(t, err)
	require.Contains(t, w.Key(Record{Stage: StageChunker, Kind: KindLog, EntryID: "1-0"}), "/dt=20241231/")
}

func TestKeyIsStableAcrossRetries(t *testing.T) {
	t.Parallel()
	store := objstore.NewMemory()
	w, err := NewWriter(store, "")
	require.NoError(t, err)
	r := Record{
		Stage: StageIndexer, Kind: KindLog, Reason: "malformed_ndjson",
		EntryID: "17-4", Partition: 2, RecvUS: recvUS,
		Service: "svc-a", Count: 9, BucketStartUS: recvUS, Payload: []byte("broken\n"),
	}
	require.NoError(t, w.Write(context.Background(), r))
	require.NoError(t, w.Write(context.Background(), r), "a replay must overwrite, not duplicate")

	keys := listKeys(t, store, "dlq/")
	require.Equal(t, []string{
		"dlq/indexer/log/dt=20250101/p2/17-4-malformed_ndjson.ndjson",
	}, keys)

	info, err := store.Head(context.Background(), keys[0])
	require.NoError(t, err)
	require.Equal(t, int64(len("broken\n")), info.Size)
	require.Equal(t, StageIndexer, info.Meta["golog-dlq-stage"])
	require.Equal(t, "malformed_ndjson", info.Meta["golog-dlq-reason"])
	require.Equal(t, "svc-a", info.Meta["golog-service"])
	require.Equal(t, "17-4", info.Meta["golog-entry-id"])
	require.Equal(t, "9", info.Meta["golog-entry-count"])
	require.Equal(t, "2", info.Meta["golog-partition"])
}

func TestWriteKeepsPayloadBytes(t *testing.T) {
	t.Parallel()
	store := objstore.NewMemory()
	w, err := NewWriter(store, "")
	require.NoError(t, err)
	payload := []byte("{\"msg\":\"ok\"}\nnot json\n")
	require.NoError(t, w.Write(context.Background(), Record{
		Stage: StageChunker, Kind: KindLog, Reason: "undecodable_lines",
		EntryID: "42-0", Partition: 0, RecvUS: recvUS, Payload: payload,
	}))
	keys := listKeys(t, store, "dlq/chunker/")
	require.Len(t, keys, 1)
	rc, err := store.GetRange(context.Background(), keys[0], 0, -1)
	require.NoError(t, err)
	defer func() { _ = rc.Close() }()
	got, err := io.ReadAll(rc)
	require.NoError(t, err)
	require.Equal(t, payload, got)
}

// errStore fails every Put.
type errStore struct {
	*objstore.Memory
	err error
}

func (e errStore) Put(context.Context, string, io.Reader, int64, map[string]string) error {
	return e.err
}

func TestWriteReportsStoreFailure(t *testing.T) {
	t.Parallel()
	boom := errors.New("s3 is down")
	w, err := NewWriter(errStore{Memory: objstore.NewMemory(), err: boom}, "")
	require.NoError(t, err)
	err = w.Write(context.Background(), Record{
		Stage: StageChunker, Kind: KindLog, Reason: "undecodable_lines", EntryID: "1-0",
	})
	require.ErrorIs(t, err, boom)
	require.Contains(t, err.Error(), "dlq/chunker/log/")
}

func TestWriteValidation(t *testing.T) {
	t.Parallel()
	_, err := NewWriter(nil, "")
	require.Error(t, err)
	var nilWriter *Writer
	require.Error(t, nilWriter.Write(context.Background(), Record{Stage: StageChunker}))

	w, err := NewWriter(objstore.NewMemory(), "")
	require.NoError(t, err)
	require.Error(t, w.Write(nil, Record{Stage: StageChunker}), "a nil context is a programming error")
	require.Error(t, w.Write(context.Background(), Record{EntryID: "1-0"}), "a record without a stage is refused")
}

// TestConcurrentWrites checks the writer is safe for concurrent use and that
// distinct entries never collide.
func TestConcurrentWrites(t *testing.T) {
	t.Parallel()
	store := objstore.NewMemory()
	w, err := NewWriter(store, "")
	require.NoError(t, err)
	var wg sync.WaitGroup
	for p := 0; p < 4; p++ {
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func(p, i int) {
				defer wg.Done()
				err := w.Write(context.Background(), Record{
					Stage: StageIndexer, Kind: KindLog, Reason: "malformed_ndjson",
					EntryID: "e" + string(rune('a'+i)), Partition: p, RecvUS: recvUS,
					Payload: []byte("x\n"),
				})
				require.NoError(t, err)
			}(p, i)
		}
	}
	wg.Wait()
	require.Len(t, listKeys(t, store, "dlq/indexer/log/"), 32)
}
