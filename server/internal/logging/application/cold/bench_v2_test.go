package cold

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/memory"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/internal/platform/segread"
	"github.com/wyeye/goLogs/server/pkg/kernel"
	"github.com/wyeye/goLogs/server/pkg/textindex"
)

// BenchmarkColdV2PruningAndCache quantifies glseg v2's block-level inverted
// index, block-level level/instance pruning, columnar pushdown and pure RAM
// SLRU BlockCache on a multi-block merged segment under 30ms injected S3 RTT.
func BenchmarkColdV2PruningAndCache(b *testing.B) {
	const (
		totalRows = 8000
		blockRaw  = 16 << 10 // ~64+ blocks, matching a merged segment's block fan-out
	)
	recs := make([]logdomain.LogRecord, totalRows)
	for i := 0; i < totalRows; i++ {
		ts := baseUS + int64(i)*100_000
		r := logdomain.LogRecord{
			ID:       kernel.RecordID(900_000 + i),
			TsUS:     ts,
			RecvUS:   ts + 500,
			Level:    kernel.LevelInfo,
			Service:  orderSvc,
			Instance: fmt.Sprintf("pod-%d", i%8),
			Logger:   "com.acme.OrderService",
			Thread:   "http-nio-8080-exec-12",
			Caller:   "OrderService.java:142",
			Msg:      fmt.Sprintf("processed order checkout request_id=%d latency_ms=%d status=ok user=u%d", i, 5+i%50, i%1000),
			Fields:   map[string]any{"order_id": i, "region": "cn-east", "retry": 0},
		}
		if i == 3456 {
			r.Level = kernel.LevelError
			r.Instance = "pod-canary"
			r.Msg = "critical deadlock_sentinel_9981 payment gateway timeout"
			r.Error = &logdomain.ErrorInfo{
				Type:    "DeadlockException",
				Message: "lock wait timeout exceeded",
				Stack:   "com.acme.Pay.charge(Pay.java:88)\ncom.acme.Order.run(Order.java:41)",
			}
		}
		recs[i] = r
	}

	lb := glseg.NewLogBuilder(glseg.Options{
		Service:       orderSvc,
		BucketStartUS: baseUS,
		BlockRawBytes: blockRaw,
	})
	for _, r := range recs {
		lb.Add(r)
	}
	var segBuf bytes.Buffer
	meta, size, err := lb.Encode(&segBuf)
	if err != nil {
		b.Fatal(err)
	}

	mem := objstore.NewMemory()
	key := glseg.ObjectKey(glseg.KindLog, orderSvc, kernel.TimeFromMicro(baseUS), time.UTC, meta.SegmentID)
	if err := mem.Put(context.Background(), key, bytes.NewReader(segBuf.Bytes()), size, nil); err != nil {
		b.Fatal(err)
	}
	man := memory.NewManifest(nil)
	if err := man.Insert(context.Background(), logdomain.ChunkManifest{
		SegmentID:     meta.SegmentID,
		Kind:          logdomain.SegmentLog,
		Service:       orderSvc,
		BucketStartUS: baseUS,
		MinTsUS:       meta.MinTsUS,
		MaxTsUS:       meta.MaxTsUS,
		MinRecvUS:     meta.MinRecvUS,
		MaxRecvUS:     meta.MaxRecvUS,
		RowCount:      meta.Rows,
		RawBytes:      meta.RawBytes,
		StoredBytes:   size,
		FooterLen:     meta.FooterLen,
		S3Key:         key,
		FormatVersion: int(meta.FormatVersion),
		CreatedUS:     meta.CreatedUS,
	}); err != nil {
		b.Fatal(err)
	}

	fullRange := kernel.MustTimeRange(baseUS, meta.MaxTsUS+1)
	rareKW, _ := textindex.ParseKeywords("deadlock_sentinel_9981")

	cases := []struct {
		name      string
		query     logdomain.LogQuery
		useCache  bool
		warmFirst bool
	}{
		{
			name:  "rare_keyword_s3_cold_block",
			query: logdomain.LogQuery{Services: []string{orderSvc}, Range: fullRange, Keywords: rareKW, Limit: 50},
		},
		{
			name:  "rare_error_level_s3_cold_block",
			query: logdomain.LogQuery{Services: []string{orderSvc}, Range: fullRange, LevelMin: kernel.LevelError, Limit: 50},
		},
		{
			name:  "rare_instance_s3_cold_block",
			query: logdomain.LogQuery{Services: []string{orderSvc}, Range: fullRange, Instance: "pod-canary", Limit: 50},
		},
		{
			name:      "rare_keyword_warm_ram_blockcache",
			query:     logdomain.LogQuery{Services: []string{orderSvc}, Range: fullRange, Keywords: rareKW, Limit: 50},
			useCache:  true,
			warmFirst: true,
		},
		{
			name:      "unfiltered_page_warm_ram_blockcache",
			query:     logdomain.LogQuery{Services: []string{orderSvc}, Range: fullRange, Limit: 100},
			useCache:  true,
			warmFirst: true,
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			counted := objstore.NewCounting(objstore.NewLatency(mem, objstore.LatencyConfig{
				Base:   30 * time.Millisecond,
				Jitter: 0,
				PerMiB: 3 * time.Millisecond,
				Seed:   1,
			}))
			fc := segread.NewFooterCache(128)
			var bc *segread.BlockCache
			if tc.useCache {
				bc = segread.NewBlockCache(32 << 20)
			}
			r, err := New(Config{
				Manifest:    man,
				Store:       counted,
				FooterCache: fc,
				BlockCache:  bc,
				Concurrency: 8,
			})
			if err != nil {
				b.Fatal(err)
			}
			// Warm footer (with index) so we isolate block pruning & block cache.
			_, _, err = fc.Load(context.Background(), counted, key, meta.SegmentID, size, meta.FooterLen, segread.LoadOpts{NeedIndex: true})
			if err != nil {
				b.Fatal(err)
			}
			if tc.warmFirst {
				if _, _, err := r.Search(context.Background(), tc.query, kernel.ScanBudget{}); err != nil {
					b.Fatal(err)
				}
			}

			counted.Reset()
			b.ReportAllocs()
			b.ResetTimer()
			var totalScannedBytes int64
			for i := 0; i < b.N; i++ {
				page, st, err := r.Search(context.Background(), tc.query, kernel.ScanBudget{})
				if err != nil {
					b.Fatal(err)
				}
				if len(page.Items) == 0 {
					b.Fatal("expected matches")
				}
				totalScannedBytes += st.ScannedBytes
			}
			b.StopTimer()
			b.ReportMetric(float64(meta.BlockCount()), "seg_blocks")
			b.ReportMetric(float64(size), "seg_stored_B")
			b.ReportMetric(float64(counted.GetRanges())/float64(b.N), "s3_gets/op")
			b.ReportMetric(float64(counted.GetBytes())/float64(b.N), "s3_bytes/op")
			b.ReportMetric(float64(totalScannedBytes)/float64(b.N), "scanned_B/op")
		})
	}
}
