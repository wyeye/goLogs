package cold

import (
	"bytes"
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/memory"
	"github.com/wyeye/goLogs/server/pkg/kernel"
	"github.com/wyeye/goLogs/server/pkg/textindex"
)

// BenchmarkSearchCold measures a cold search over 50 segments of 2000 records
// each with a level filter and a keyword filter (docs/storage.md §6: a one-hour
// single-service query is expected to stay in the seconds range).
//
// The segments are small (2000 short records each, 32 KiB blocks) because
// COMMON.md §2b warns about large contiguous buffers on this host.
func BenchmarkSearchCold(b *testing.B) {
	ctx := context.Background()
	store := newCountingStore()
	manifest := memory.NewManifest(nil)
	const (
		segments      = 50
		recordsPerSeg = 2000
		blockRawBytes = 32 << 10
	)
	msgs := []string{
		"payment timeout while calling gateway",
		"order created successfully",
		"user login failed: invalid credentials",
	}
	for s := 0; s < segments; s++ {
		bucket := baseUS + int64(s)*60*secUS // one minute apart: one hour group
		builder := glseg.NewLogBuilder(glseg.Options{
			Service:       orderSvc,
			BucketStartUS: bucket,
			SegmentID:     kernel.NewSegmentID(),
			BlockRawBytes: blockRawBytes,
		})
		for i := 0; i < recordsPerSeg; i++ {
			ts := bucket + int64(i)*1000 // 1 ms apart
			level := kernel.LevelDebug
			if i%3 == 0 {
				level = kernel.LevelWarn // the rows the level+keyword filter needs
			}
			builder.Add(logRec(int64(1_000_000+s*recordsPerSeg+i), ts,
				level, orderSvc, "pod-1", msgs[i%len(msgs)]))
		}
		var buf bytes.Buffer
		meta, size, err := builder.Encode(&buf)
		require.NoError(b, err)
		key := glseg.ObjectKey(glseg.KindLog, meta.Service, kernel.TimeFromMicro(meta.BucketStartUS), nil, meta.SegmentID)
		body := buf.Bytes()
		require.NoError(b, store.Put(ctx, key, bytes.NewReader(body), size, nil))
		require.NoError(b, manifest.Insert(ctx, logdomain.ChunkManifest{
			SegmentID:     meta.SegmentID,
			Kind:          logdomain.SegmentLog,
			Service:       meta.Service,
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
	}
	r, err := New(Config{
		Manifest: manifest,
		Store:    store,
		Clock:    kernel.NewFakeClock(kernel.TimeFromMicro(baseUS)),
		Logger:   testLogger(b),
	})
	require.NoError(b, err)
	keywords, err := textindex.ParseKeywords("timeout")
	require.NoError(b, err)
	rng, err := kernel.NewTimeRange(baseUS, baseUS+hourUS)
	require.NoError(b, err)
	q := logdomain.LogQuery{
		Range:    rng,
		LevelMin: kernel.LevelWarn,
		Keywords: keywords,
		Limit:    100,
	}
	// Warm the footer cache once so the benchmark measures the block scan.
	_, _, err = r.Search(ctx, q, kernel.ScanBudget{})
	require.NoError(b, err)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		page, _, err := r.Search(ctx, q, kernel.ScanBudget{})
		if err != nil {
			b.Fatalf("search: %v", err)
		}
		if len(page.Items) == 0 {
			b.Fatal("no rows")
		}
	}
}

// BenchmarkLookupCold measures the single-block point lookup.
func BenchmarkLookupCold(b *testing.B) {
	ctx := context.Background()
	store := newCountingStore()
	manifest := memory.NewManifest(nil)
	builder := glseg.NewLogBuilder(glseg.Options{
		Service:       orderSvc,
		BucketStartUS: baseUS,
		SegmentID:     kernel.NewSegmentID(),
		BlockRawBytes: 32 << 10,
	})
	for i := 0; i < 4000; i++ {
		builder.Add(logRec(int64(2_000_000+i), baseUS+int64(i)*secUS, kernel.LevelInfo, orderSvc, "pod-1",
			"lookup benchmark record"))
	}
	var buf bytes.Buffer
	meta, size, err := builder.Encode(&buf)
	require.NoError(b, err)
	key := glseg.ObjectKey(glseg.KindLog, meta.Service, kernel.TimeFromMicro(meta.BucketStartUS), nil, meta.SegmentID)
	require.NoError(b, store.Put(ctx, key, bytes.NewReader(buf.Bytes()), size, nil))
	require.NoError(b, manifest.Insert(ctx, logdomain.ChunkManifest{
		SegmentID: meta.SegmentID, Kind: logdomain.SegmentLog, Service: meta.Service,
		BucketStartUS: meta.BucketStartUS, MinTsUS: meta.MinTsUS, MaxTsUS: meta.MaxTsUS,
		MinRecvUS: meta.MinRecvUS, MaxRecvUS: meta.MaxRecvUS, RowCount: meta.Rows,
		RawBytes: meta.RawBytes, StoredBytes: size, S3Key: key,
		FormatVersion: int(meta.FormatVersion), CreatedUS: meta.CreatedUS,
	}))
	r, err := New(Config{Manifest: manifest, Store: store, Logger: testLogger(b)})
	require.NoError(b, err)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rec, err := r.Lookup(ctx, kernel.RecordID(2_000_000+i%4000), orderSvc, baseUS+int64(i%4000)*secUS)
		if err != nil {
			b.Fatalf("lookup: %v", err)
		}
		if rec == nil {
			b.Fatal("nil record")
		}
	}
}
