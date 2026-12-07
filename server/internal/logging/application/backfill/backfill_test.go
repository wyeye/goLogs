package backfill

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/memory"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

var base = time.Date(2025, 3, 1, 10, 0, 0, 0, time.UTC).UnixMicro()

const minUS = int64(60 * 1_000_000)

type fakeLogs struct {
	logdomain.HotLogRepository
	got []logdomain.LogRecord
	err error
}

func (f *fakeLogs) InsertBatch(_ context.Context, r []logdomain.LogRecord) error {
	if f.err != nil {
		return f.err
	}
	f.got = append(f.got, r...)
	return nil
}

type fakeSpans struct {
	tracingdomain.HotSpanRepository
	got []tracingdomain.Span
}

func (f *fakeSpans) InsertBatch(_ context.Context, s []tracingdomain.Span) error {
	f.got = append(f.got, s...)
	return nil
}

type env struct {
	t        *testing.T
	store    *objstore.Memory
	manifest *memory.Manifest
	logs     *fakeLogs
	spans    *fakeSpans
}

func newEnv(t *testing.T) *env {
	return &env{t: t, store: objstore.NewMemory(), manifest: memory.NewManifest(func() int64 { return base }),
		logs: &fakeLogs{}, spans: &fakeSpans{}}
}

func (e *env) put(kind logdomain.SegmentKind, meta *glseg.Meta, size int64, body []byte) {
	gk := glseg.KindLog
	if kind == logdomain.SegmentSpan {
		gk = glseg.KindSpan
	}
	key := glseg.ObjectKey(gk, meta.Service, kernel.TimeFromMicro(meta.BucketStartUS), time.UTC, meta.SegmentID)
	require.NoError(e.t, e.store.Put(context.Background(), key, bytes.NewReader(body), size, nil))
	require.NoError(e.t, e.manifest.Insert(context.Background(), logdomain.ChunkManifest{
		SegmentID: meta.SegmentID, Kind: kind, Service: meta.Service, BucketStartUS: meta.BucketStartUS,
		MinTsUS: meta.MinTsUS, MaxTsUS: meta.MaxTsUS, MinRecvUS: meta.MinRecvUS, MaxRecvUS: meta.MaxRecvUS,
		RowCount: meta.Rows, RawBytes: meta.RawBytes, StoredBytes: size, S3Key: key, FormatVersion: int(meta.FormatVersion),
		CreatedUS: base,
	}))
}

func (e *env) addLogs(service string, recs ...logdomain.LogRecord) {
	b := glseg.NewLogBuilder(glseg.Options{Service: service, BucketStartUS: base, SegmentID: kernel.NewSegmentID(), BlockRawBytes: 4 << 10, CreatedUS: base})
	for _, r := range recs {
		b.Add(r)
	}
	var buf bytes.Buffer
	meta, size, err := b.Encode(&buf)
	require.NoError(e.t, err)
	e.put(logdomain.SegmentLog, meta, size, buf.Bytes())
}

func (e *env) addSpans(service string, spans ...tracingdomain.Span) {
	b := glseg.NewSpanBuilder(glseg.Options{Service: service, BucketStartUS: base, SegmentID: kernel.NewSegmentID(), BlockRawBytes: 4 << 10, CreatedUS: base})
	for _, s := range spans {
		b.Add(s)
	}
	var buf bytes.Buffer
	meta, size, err := b.Encode(&buf)
	require.NoError(e.t, err)
	e.put(logdomain.SegmentSpan, meta, size, buf.Bytes())
}

func lg(id int64, recv int64, lvl kernel.Level, svc string) logdomain.LogRecord {
	return logdomain.LogRecord{ID: kernel.RecordID(id), TsUS: recv - 1000, RecvUS: recv, Level: lvl, Service: svc, Instance: "i", Msg: "m"}
}

func (e *env) svc() *Service {
	s, err := New(Config{Manifest: e.manifest, Store: e.store, Logs: e.logs, Spans: e.spans})
	require.NoError(e.t, err)
	return s
}

func rangeOf(t *testing.T, from, to int64) kernel.TimeRange {
	r, err := kernel.NewTimeRange(from, to)
	require.NoError(t, err)
	return r
}

func TestBackfillReplaysOnlyHotRowsOfTheInterval(t *testing.T) {
	e := newEnv(t)
	e.addLogs("svc-a",
		lg(1, base+1*minUS, kernel.LevelInfo, "svc-a"),   // below the hot level
		lg(2, base+2*minUS, kernel.LevelWarn, "svc-a"),   // in the interval
		lg(3, base+3*minUS, kernel.LevelError, "svc-a"),  // in the interval
		lg(4, base+20*minUS, kernel.LevelError, "svc-a"), // after the interval
		lg(5, base-5*minUS, kernel.LevelError, "svc-a"),  // before the interval
	)
	e.addSpans("svc-a",
		tracingdomain.Span{TraceID: "0123456789abcdef0123456789abcdef", SpanID: "0000000000000001", Name: "in", RecvUS: base + 2*minUS, StartUS: base + 2*minUS - 100},
		tracingdomain.Span{TraceID: "0123456789abcdef0123456789abcdef", SpanID: "0000000000000002", Name: "out", RecvUS: base + 30*minUS, StartUS: base + 30*minUS},
	)

	// dry run counts but writes nothing
	res, err := e.svc().Run(context.Background(), rangeOf(t, base, base+10*minUS), true)
	require.NoError(t, err)
	require.Equal(t, int64(2), res.LogsSelected)
	require.Equal(t, int64(1), res.SpansSelected)
	require.Empty(t, e.logs.got)
	require.Empty(t, e.spans.got)

	res, err = e.svc().Run(context.Background(), rangeOf(t, base, base+10*minUS), false)
	require.NoError(t, err)
	require.Equal(t, 2, res.Segments)
	require.Equal(t, int64(5), res.LogsScanned)
	require.Len(t, e.logs.got, 2)
	require.ElementsMatch(t, []kernel.RecordID{2, 3}, []kernel.RecordID{e.logs.got[0].ID, e.logs.got[1].ID})
	require.Len(t, e.spans.got, 1)
	require.Equal(t, "in", e.spans.got[0].Name)
}

func TestBackfillHonoursPerServiceHotLevelAndPropagatesMissingTable(t *testing.T) {
	e := newEnv(t)
	e.addLogs("svc-all", lg(1, base+minUS, kernel.LevelDebug, "svc-all"), lg(2, base+2*minUS, kernel.LevelInfo, "svc-all"))
	s, err := New(Config{Manifest: e.manifest, Store: e.store, Logs: e.logs, Spans: e.spans,
		HotLevel: func(_ context.Context, svc string) kernel.Level {
			if svc == "svc-all" {
				return 0 // index every level
			}
			return kernel.LevelWarn
		}})
	require.NoError(t, err)
	_, err = s.Run(context.Background(), rangeOf(t, base, base+10*minUS), false)
	require.NoError(t, err)
	require.Len(t, e.logs.got, 2)

	e.logs.err = &logdomain.TableMissingError{Table: "log_hot_20250301"}
	_, err = s.Run(context.Background(), rangeOf(t, base, base+10*minUS), false)
	var missing *logdomain.TableMissingError
	require.ErrorAs(t, err, &missing)
}
