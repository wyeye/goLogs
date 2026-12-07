package application

import (
	"bytes"
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/logging/application/cold"
	loggingdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/memory"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// TestLogsServiceWithRealColdReader wires the LogsService to the real S3/glseg
// cold reader over an in-memory object store and manifest (no infrastructure
// required). Segment sizes are tiny on purpose (COMMON.md §2b).
func TestLogsServiceWithRealColdReader(t *testing.T) {
	ctx := context.Background()
	const service = "order-svc"
	// A closed hour, safely older than the seal lag.
	bucket := appNow.Truncate(time.Hour).Add(-3 * time.Hour)
	sec := int64(time.Second / time.Microsecond)

	records := []loggingdomain.LogRecord{
		{ID: 1001, TsUS: bucket.UnixMicro() + 10*sec, Level: kernel.LevelInfo, Service: service, Instance: "pod-1", Msg: "request completed"},
		{ID: 1002, TsUS: bucket.UnixMicro() + 20*sec, Level: kernel.LevelDebug, Service: service, Instance: "pod-1", Msg: "cache lookup"},
		{ID: 1003, TsUS: bucket.UnixMicro() + 30*sec, Level: kernel.LevelInfo, Service: service, Instance: "pod-1", Msg: "order request timeout"},
		{ID: 1004, TsUS: bucket.UnixMicro() + 40*sec, Level: kernel.LevelWarn, Service: service, Instance: "pod-1", Msg: "slow query"},
		{ID: 1005, TsUS: bucket.UnixMicro() + 50*sec, Level: kernel.LevelError, Service: service, Instance: "pod-1", Msg: "create order failed"},
	}
	for i := range records {
		records[i].RecvUS = records[i].TsUS + 1000
	}
	records[4].Error = &loggingdomain.ErrorInfo{Type: "SQLTimeoutException", Message: "query timeout after 3000ms"}

	store := objstore.NewMemory()
	manifest := memory.NewManifest(nil)
	opts := glseg.Options{
		Service:       service,
		BucketStartUS: bucket.UnixMicro(),
		SegmentID:     kernel.NewSegmentID(),
		BlockRawBytes: 8 << 10,
		CreatedUS:     bucket.UnixMicro(),
	}
	builder := glseg.NewLogBuilder(opts)
	for _, rec := range records {
		builder.Add(rec)
	}
	var buf bytes.Buffer
	meta, size, err := builder.Encode(&buf)
	require.NoError(t, err)
	key := glseg.ObjectKey(glseg.KindLog, service, bucket, time.UTC, meta.SegmentID)
	require.NoError(t, store.Put(ctx, key, bytes.NewReader(buf.Bytes()), size, map[string]string{"golog-format": "1"}))
	require.NoError(t, manifest.Insert(ctx, loggingdomain.ChunkManifest{
		SegmentID:     meta.SegmentID,
		Kind:          loggingdomain.SegmentLog,
		Service:       service,
		BucketStartUS: meta.BucketStartUS,
		MinTsUS:       meta.MinTsUS,
		MaxTsUS:       meta.MaxTsUS,
		MinRecvUS:     meta.MinRecvUS,
		MaxRecvUS:     meta.MaxRecvUS,
		RowCount:      meta.Rows,
		RawBytes:      meta.RawBytes,
		StoredBytes:   size,
		S3Key:         key,
		FormatVersion: int(meta.FormatVersion),
		CreatedUS:     meta.CreatedUS,
	}))

	reader, err := cold.New(cold.Config{
		Manifest: manifest,
		Store:    store,
		Logger:   slog.New(slog.DiscardHandler),
	})
	require.NoError(t, err)

	cfg := DefaultConfig()
	cfg.HotLogs = newFakeHotLogs()
	cfg.ColdLogs = reader
	cfg.CursorSecret = []byte("t12a-test-cursor-secret")
	cfg.Clock = kernel.NewFakeClock(appNow)
	svc, err := NewLogsService(cfg)
	require.NoError(t, err)

	window := win(bucket.UnixMicro(), bucket.UnixMicro()+3600e6)
	resp, err := svc.Search(ctx, SearchLogsRequest{
		Range:    window,
		Services: []string{service},
		LevelMin: kernel.LevelInfo,
		Limit:    3,
	})
	require.NoError(t, err)
	require.Equal(t, "cold", resp.Stats.Path)
	require.Equal(t, []string{"1005", "1004", "1003"}, itemIDs(resp), "desc, DEBUG filtered out by level_min")
	require.Positive(t, resp.Stats.ScannedSegments)
	require.Positive(t, resp.Stats.ScannedBytes)
	require.Empty(t, resp.Warnings)
	require.NotNil(t, resp.NextCursor)

	// Next page through the same window.
	resp2, err := svc.Search(ctx, SearchLogsRequest{
		Range:    window,
		Services: []string{service},
		LevelMin: kernel.LevelInfo,
		Limit:    3,
		Cursor:   *resp.NextCursor,
	})
	require.NoError(t, err)
	require.Equal(t, []string{"1001"}, itemIDs(resp2))
	require.Nil(t, resp2.NextCursor)

	// Keyword search (token match on msg and error.message).
	kw, err := svc.Search(ctx, SearchLogsRequest{
		Range:    window,
		Services: []string{service},
		LevelMin: kernel.LevelDebug,
		Q:        "timeout",
	})
	require.NoError(t, err)
	require.Equal(t, []string{"1005", "1003"}, itemIDs(kw))

	// GetByID through the cold path (hints locate the block).
	got, err := svc.GetByID(ctx, kernel.RecordID(1003), service, records[2].TsUS)
	require.NoError(t, err)
	require.Equal(t, "1003", got.ID)
	require.Equal(t, "order request timeout", got.Msg)

	// Context around the anchor: two ordered searches plus the anchor.
	around, err := svc.Context(ctx, LogContextRequest{
		ID:      kernel.RecordID(1003),
		Service: service,
		TsUS:    records[2].TsUS,
		Before:  1,
		After:   1,
	})
	require.NoError(t, err)
	require.Equal(t, []string{"1002", "1003", "1004"}, itemIDs2(around))
}
