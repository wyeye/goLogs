// Package backfill rebuilds hot day-table rows from the committed S3 segments.
//
// It is the recovery path of two situations (docs/storage.md §4.4):
//
//   - the HotIndexer skipped rows because their day table stayed missing for
//     longer than indexer.missing_table_skip_after (K-01): the Indexer records
//     the skipped receive-time interval as a "hot gap" marker in sys_meta and
//     moves on, so one forgotten DBA batch cannot stall the buffer trim and
//     finally every ingest;
//   - an operator needs to repair or re-create hot data (golog-server
//     backfill-hot --from --to).
//
// Every record is stored in S3 by the Chunker independently of the Indexer, so
// nothing is lost by skipping: the segments of the interval hold the complete
// data and this package replays the hot subset (records at or above the
// per-service hot level, all spans) with the same idempotent INSERT IGNORE the
// Indexer uses. Running it twice, or over an interval that is partly indexed, is
// harmless.
package backfill

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/internal/platform/segread"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

const (
	// DefaultBatchRows is the number of rows per hot-table INSERT.
	DefaultBatchRows = 1000
	// maxBlocksPerRead bounds the blocks decoded at once (memory).
	maxBlocksPerRead = 16
	// maxSegments is the largest manifest listing one Run accepts (the MySQL
	// repository caps Find at this value).
	maxSegments = 100000
	// eventSkewPast / eventSkewFuture are the receive-time corrections of the
	// Collector: an event time lies within [recv-24h, recv+5min] (D-07), so the
	// segments of a receive interval are found with the widened event range.
	eventSkewPast   = 24 * 3600 * 1_000_000
	eventSkewFuture = 5 * 60 * 1_000_000
)

// HotLevelFunc resolves the minimum hot level of a service (0 = every level).
type HotLevelFunc func(ctx context.Context, service string) kernel.Level

// Config configures a Service.
type Config struct {
	Manifest logdomain.ChunkManifestRepository
	Store    objstore.Store
	Logs     logdomain.HotLogRepository
	Spans    tracingdomain.HotSpanRepository
	// HotLevel resolves the per-service hot level (nil = WARN).
	HotLevel HotLevelFunc
	// BatchRows is the rows per INSERT (default DefaultBatchRows).
	BatchRows int
	Logger    *slog.Logger
}

// Service replays hot rows from segments.
type Service struct {
	cfg Config
	lvl HotLevelFunc
}

// New validates cfg.
func New(cfg Config) (*Service, error) {
	switch {
	case cfg.Manifest == nil:
		return nil, errors.New("backfill: Manifest is required")
	case cfg.Store == nil:
		return nil, errors.New("backfill: Store is required")
	case cfg.Logs == nil:
		return nil, errors.New("backfill: Logs is required")
	case cfg.Spans == nil:
		return nil, errors.New("backfill: Spans is required")
	}
	if cfg.BatchRows <= 0 {
		cfg.BatchRows = DefaultBatchRows
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	lvl := cfg.HotLevel
	if lvl == nil {
		lvl = func(context.Context, string) kernel.Level { return kernel.LevelWarn }
	}
	return &Service{cfg: cfg, lvl: lvl}, nil
}

// Result summarises one Run.
type Result struct {
	Segments      int   // segments that overlap the interval
	LogsScanned   int64 // log rows decoded
	LogsSelected  int64 // rows inside the interval and at/above the hot level
	SpansScanned  int64
	SpansSelected int64
	DryRun        bool
}

// Run replays the hot rows whose RECEIVE time lies in rng. With dryRun the
// segments are read and counted but nothing is written. A missing day table
// aborts the run with the repository's typed error (create the table, rerun).
func (s *Service) Run(ctx context.Context, rng kernel.TimeRange, dryRun bool) (Result, error) {
	res := Result{DryRun: dryRun}
	event, err := kernel.NewTimeRange(rng.FromUS()-eventSkewPast, rng.ToUS()+eventSkewFuture)
	if err != nil {
		return res, fmt.Errorf("backfill: event range: %w", err)
	}
	for _, kind := range []logdomain.SegmentKind{logdomain.SegmentLog, logdomain.SegmentSpan} {
		segs, err := s.cfg.Manifest.Find(ctx, logdomain.ManifestQuery{Kind: kind, Range: event, Limit: maxSegments})
		if err != nil {
			return res, fmt.Errorf("backfill: list %s segments: %w", kind, err)
		}
		if len(segs) >= maxSegments {
			return res, fmt.Errorf("backfill: more than %d %s segments overlap the interval; run it in smaller slices", maxSegments, kind)
		}
		for _, seg := range segs {
			if seg.MaxRecvUS < rng.FromUS() || seg.MinRecvUS >= rng.ToUS() {
				continue
			}
			res.Segments++
			if err := s.replaySegment(ctx, seg, rng, dryRun, &res); err != nil {
				return res, err
			}
		}
	}
	return res, nil
}

func (s *Service) replaySegment(ctx context.Context, seg logdomain.ChunkManifest, rng kernel.TimeRange, dryRun bool, res *Result) error {
	r := segread.NewObjectReader(s.cfg.Store, seg.S3Key, seg.StoredBytes)
	footer, err := glseg.ReadFooter(ctx, r)
	if err != nil {
		return fmt.Errorf("backfill: segment %s footer: %w", seg.SegmentID, err)
	}
	blocks := footer.AllBlocks()
	levels := map[string]kernel.Level{}
	for i := 0; i < len(blocks); i += maxBlocksPerRead {
		end := min(i+maxBlocksPerRead, len(blocks))
		switch seg.Kind {
		case logdomain.SegmentLog:
			recs, err := glseg.ReadLogBlocks(ctx, r, blocks[i:end])
			if err != nil {
				return fmt.Errorf("backfill: segment %s blocks: %w", seg.SegmentID, err)
			}
			res.LogsScanned += int64(len(recs))
			sel := recs[:0]
			for _, rec := range recs {
				recv := recvOfLog(&rec)
				if recv < rng.FromUS() || recv >= rng.ToUS() {
					continue
				}
				min, ok := levels[rec.Service]
				if !ok {
					min = s.lvl(ctx, rec.Service)
					levels[rec.Service] = min
				}
				if min != 0 && rec.Level < min {
					continue
				}
				sel = append(sel, rec)
			}
			res.LogsSelected += int64(len(sel))
			if dryRun {
				continue
			}
			for j := 0; j < len(sel); j += s.cfg.BatchRows {
				if err := s.cfg.Logs.InsertBatch(ctx, sel[j:min(j+s.cfg.BatchRows, len(sel))]); err != nil {
					return fmt.Errorf("backfill: insert logs of segment %s: %w", seg.SegmentID, err)
				}
			}
		case logdomain.SegmentSpan:
			spans, err := glseg.ReadSpanBlocks(ctx, r, blocks[i:end])
			if err != nil {
				return fmt.Errorf("backfill: segment %s blocks: %w", seg.SegmentID, err)
			}
			res.SpansScanned += int64(len(spans))
			sel := spans[:0]
			for _, sp := range spans {
				recv := recvOfSpan(&sp)
				if recv < rng.FromUS() || recv >= rng.ToUS() {
					continue
				}
				sel = append(sel, sp)
			}
			res.SpansSelected += int64(len(sel))
			if dryRun {
				continue
			}
			for j := 0; j < len(sel); j += s.cfg.BatchRows {
				if err := s.cfg.Spans.InsertBatch(ctx, sel[j:min(j+s.cfg.BatchRows, len(sel))]); err != nil {
					return fmt.Errorf("backfill: insert spans of segment %s: %w", seg.SegmentID, err)
				}
			}
		}
	}
	return nil
}

// recvOfLog mirrors the Indexer/hotlog routing time of a log row.
func recvOfLog(rec *logdomain.LogRecord) int64 {
	if rec.RecvUS > 0 {
		return rec.RecvUS
	}
	if rec.ID > 0 {
		return rec.ID.Time().UnixMicro()
	}
	return rec.TsUS
}

// recvOfSpan mirrors the Indexer/hotspan routing time of a span row.
func recvOfSpan(s *tracingdomain.Span) int64 {
	if s.RecvUS > 0 {
		return s.RecvUS
	}
	return s.StartUS
}
