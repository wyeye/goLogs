package cold

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// lookupFixture builds three segments of one service and hour with disjoint
// time ranges plus one record whose event time lies 24h before its receive hour.
func lookupFixture(t *testing.T) *fixture {
	t.Helper()
	var first []logdomain.LogRecord
	for i := 0; i < 40; i++ {
		first = append(first, logRec(int64(700000+i), baseUS+int64(i)*30*secUS, kernel.LevelInfo, orderSvc, "pod-1",
			"record of the first block range"))
	}
	second := []logdomain.LogRecord{
		logRec(810001, baseUS+hourUS, kernel.LevelInfo, orderSvc, "pod-1", "second segment one"),
		logRec(810002, baseUS+hourUS+1*secUS, kernel.LevelInfo, orderSvc, "pod-1", "second segment two"),
	}
	// Event time 24h before the receive hour (ts_past_skew, docs/decisions.md D-07):
	// the segment bucket is baseUS + 24h while ts_us is baseUS.
	skewed := logRec(820001, baseUS, kernel.LevelInfo, orderSvc, "pod-1", "skewed event time")
	skewed.RecvUS = baseUS + 24*hourUS
	return newFixture(t, []segSpec{
		{service: orderSvc, bucketUS: baseUS, records: first, blockRawBytes: 2 << 10},
		{service: orderSvc, bucketUS: baseUS + hourUS, records: second, blockRawBytes: 2 << 10},
		{service: orderSvc, bucketUS: baseUS + 24*hourUS, records: []logdomain.LogRecord{skewed}, blockRawBytes: 2 << 10},
	})
}

// TestLookupHit reads records from the first, middle and last block of a segment
// and from other segments, and checks every record is found exactly.
func TestLookupHit(t *testing.T) {
	f := lookupFixture(t)
	cases := []struct {
		name string
		id   kernel.RecordID
		tsUS int64
	}{
		{"first-record", 700000, baseUS},
		{"middle", 700020, baseUS + 20*30*secUS},
		{"last-record", 700039, baseUS + 39*30*secUS},
		{"other-segment", 810002, baseUS + hourUS + 1*secUS},
		{"skewed-event-time", 820001, baseUS},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec, err := f.reader.Lookup(t.Context(), tc.id, orderSvc, tc.tsUS)
			require.NoError(t, err)
			require.NotNil(t, rec)
			require.Equal(t, tc.id, rec.ID)
			require.Equal(t, tc.tsUS, rec.TsUS)
			require.Equal(t, orderSvc, rec.Service)
		})
	}
}

// TestLookupMiss covers unknown ids, wrong hints and missing hints.
func TestLookupMiss(t *testing.T) {
	f := lookupFixture(t)
	cases := []struct {
		name    string
		id      kernel.RecordID
		service string
		tsUS    int64
	}{
		{"unknown-id", 999999, orderSvc, baseUS},
		{"wrong-service", 700020, paySvc, baseUS + 20*30*secUS},
		{"wrong-ts", 700020, orderSvc, baseUS + 39*30*secUS},
		{"ts-outside-any-segment", 700020, orderSvc, baseUS + 10*hourUS},
		{"missing-service", 700020, "", baseUS},
		{"missing-ts", 700020, orderSvc, 0},
		{"zero-id", 0, orderSvc, baseUS},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec, err := f.reader.Lookup(t.Context(), tc.id, tc.service, tc.tsUS)
			require.ErrorIs(t, err, logdomain.ErrNotFound)
			require.Nil(t, rec)
		})
	}
}

// TestLookupReadsOneBlock proves the point lookup only opens the segment holding
// tsUS and, inside it, only the block(s) around tsUS (docs/api.md §3.3).
func TestLookupReadsOneBlock(t *testing.T) {
	f := lookupFixture(t)
	ids := f.segIDList()
	require.Len(t, ids, 3)

	f.store.resetReads()
	f.reader.cache.Reset()
	rec, err := f.reader.Lookup(t.Context(), 700020, orderSvc, baseUS+20*30*secUS)
	require.NoError(t, err)
	require.Equal(t, kernel.RecordID(700020), rec.ID)

	opened := 0
	for _, id := range ids {
		key := f.keyOf(id)
		reads := f.store.readsOf(key)
		if reads == 0 {
			continue
		}
		opened++
		require.GreaterOrEqual(t, reads, 2, "segment %s: footer + one block", key)
		require.LessOrEqual(t, reads, 4, "segment %s: footer + the block(s) around ts_us", key)
	}
	require.Equal(t, 1, opened, "exactly one segment must be opened")
}

// TestLookupDuplicate returns a record that a crash replay stored twice.
func TestLookupDuplicate(t *testing.T) {
	dup := logRec(4242, baseUS+5*secUS, kernel.LevelInfo, orderSvc, "pod-1", "duplicated record")
	f := newFixture(t, []segSpec{
		{service: orderSvc, bucketUS: baseUS, records: []logdomain.LogRecord{dup}},
		{service: orderSvc, bucketUS: baseUS, records: []logdomain.LogRecord{dup}},
	})
	rec, err := f.reader.Lookup(t.Context(), 4242, orderSvc, baseUS+5*secUS)
	require.NoError(t, err)
	require.Equal(t, kernel.RecordID(4242), rec.ID)
}

// TestLookupRecordsMetrics checks the configured Metrics implementation sees the
// lookup.
func TestLookupRecordsMetrics(t *testing.T) {
	m := &recordingMetrics{}
	f := newFixture(t, []segSpec{
		{service: orderSvc, bucketUS: baseUS, records: []logdomain.LogRecord{
			logRec(777, baseUS+secUS, kernel.LevelInfo, orderSvc, "pod-1", "hello"),
		}},
	}, func(c *Config) { c.Metrics = m })
	_, err := f.reader.Lookup(t.Context(), 777, orderSvc, baseUS+secUS)
	require.NoError(t, err)
	require.Equal(t, []string{"lookup"}, m.ops())
	require.Equal(t, 1, m.scannedSegments())
}

// recordingMetrics records the finished cold queries.
type recordingMetrics struct {
	mu   sync.Mutex
	seen []string
	segs int
}

func (m *recordingMetrics) QueryFinished(op string, stats kernel.ScanStats, _ time.Duration, _ error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.seen = append(m.seen, op)
	m.segs += stats.ScannedSegments
}

func (m *recordingMetrics) ops() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.seen...)
}

func (m *recordingMetrics) scannedSegments() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.segs
}

// HI-11: the "all candidates failed" check must count the candidates the lookup
// actually attempted. Candidates dropped by the event-time filter were never
// touched, so one failed footer is fatal instead of being reported as NotFound.
func TestLookupFatalComparesAgainstAttemptedSegments(t *testing.T) {
	f := newFixture(t, []segSpec{
		{service: orderSvc, bucketUS: baseUS, records: []logdomain.LogRecord{
			logRec(990001, baseUS, kernel.LevelInfo, orderSvc, "pod-1", "target"),
		}},
		{service: orderSvc, bucketUS: baseUS + hourUS, records: []logdomain.LogRecord{
			logRec(990002, baseUS+hourUS, kernel.LevelInfo, orderSvc, "pod-1", "other range"),
		}},
	})
	// Break the object of the only segment whose event-time range contains tsUS.
	var target, other string
	for id := range f.keys {
		rec, err := f.manifest.Get(t.Context(), id)
		require.NoError(t, err)
		if rec.MinTsUS <= baseUS && baseUS <= rec.MaxTsUS {
			target = id
		} else {
			other = id
		}
	}
	require.NotEmpty(t, target)
	require.NotEmpty(t, other)
	require.NoError(t, f.store.inner.Delete(t.Context(), f.keys[target]))

	_, err := f.reader.Lookup(t.Context(), 990001, orderSvc, baseUS)
	require.Error(t, err)
	require.NotErrorIs(t, err, logdomain.ErrNotFound, "one failed attempt must be fatal, not an empty lookup")
	require.Contains(t, err.Error(), "could not be read")
}
