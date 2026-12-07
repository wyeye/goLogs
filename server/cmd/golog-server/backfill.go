package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/wyeye/goLogs/server/internal/logging/application/backfill"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/hotlog"
	logmysql "github.com/wyeye/goLogs/server/internal/logging/infrastructure/mysql"
	"github.com/wyeye/goLogs/server/internal/platform/config"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	retentionapp "github.com/wyeye/goLogs/server/internal/retention/application"
	retentionmysql "github.com/wyeye/goLogs/server/internal/retention/infrastructure/mysql"
	"github.com/wyeye/goLogs/server/internal/tracing/infrastructure/hotspan"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// backfillOptions are the flags of `golog-server backfill-hot`.
type backfillOptions struct {
	from, to string
	gaps     bool
	dryRun   bool
}

// runBackfill implements `golog-server backfill-hot`: it replays the hot
// (WARN+ logs, all spans) rows of a receive-time interval from the committed S3
// segments into the hot day tables (docs/storage.md §4.4). The day tables must
// exist. With --gaps the intervals recorded by the Indexer when it skipped rows
// of a missing table (K-01) are replayed and, on success, their markers removed.
func runBackfill(ctx context.Context, cfg *config.Config, bo backfillOptions, logger *slog.Logger, stdout io.Writer) error {
	loc, err := time.LoadLocation(cfg.BucketTZ)
	if err != nil {
		return fmt.Errorf("load bucket_tz %q: %w", cfg.BucketTZ, err)
	}
	dbCfg := cfg.ResolveDatabase()
	db, err := sqldb.Open(ctx, sqldb.Config{
		DSN: dbCfg.DSN, Dialect: dbCfg.Driver, Schema: dbCfg.Schema,
		MaxOpenConns: dbCfg.MaxOpenConns, MaxIdleConns: dbCfg.MaxIdleConns,
		ConnMaxLifetime: dbCfg.ConnMaxLifetime.D(), ConnMaxIdleTime: dbCfg.ConnMaxIdleTime.D(),
	})
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer func() { _ = db.Close() }()
	store, err := objstore.NewS3(objstore.Config{
		Endpoint: cfg.S3.Endpoint, AccessKey: cfg.S3.AccessKey, SecretKey: cfg.S3.SecretKey, Region: cfg.S3.Region,
		UseSSL: cfg.S3.UseSSL, PathStyle: cfg.S3.PathStyle, Bucket: cfg.S3.Bucket, CAFile: cfg.S3.CAFile,
		InsecureSkipVerify: cfg.S3.InsecureSkipVerify, Timeout: cfg.S3.Timeout.D(), MaxRetries: cfg.S3.MaxRetries,
	})
	if err != nil {
		return fmt.Errorf("create s3 store: %w", err)
	}
	clock := kernel.SystemClock{}
	ids, err := kernel.NewSnowflake(0) // only used for reads here
	if err != nil {
		return err
	}
	policyRepo, err := retentionmysql.NewPolicyRepository(db, ids, clock)
	if err != nil {
		return err
	}
	policies, err := retentionapp.NewService(retentionapp.ServiceConfig{Clock: clock, Logger: logger}, policyRepo)
	if err != nil {
		return err
	}
	hotLevel, err := retentionapp.NewHotLevelProvider(retentionapp.HotLevelConfig{Clock: clock, Logger: logger}, policies)
	if err != nil {
		return err
	}
	levels := hotLevel.ForService()
	hotLogs, err := hotlog.New(db, hotlog.Options{Location: loc, RetentionDays: cfg.Retention.HotDays, Clock: clock})
	if err != nil {
		return err
	}
	hotSpans, err := hotspan.New(db, hotspan.Options{Location: loc, RetentionDays: cfg.Retention.HotDays, Clock: clock})
	if err != nil {
		return err
	}
	svc, err := backfill.New(backfill.Config{
		Manifest: logmysql.NewManifestRepository(db, clock),
		Store:    store, Logs: hotLogs, Spans: hotSpans,
		HotLevel: levels.HotMinLevel, Logger: logger,
	})
	if err != nil {
		return err
	}

	// Hot data older than the hot retention window has no day table any more.
	// Use the same bucket_tz calendar-day floor as the hot TableRouter
	// (today-hot_days), not a rolling now-hot_days*24h window: a rolling window
	// would skip a gap inside today's still-live day table while its marker is
	// deleted afterwards (N-07).
	oldest := hotWindowStartUS(time.Now(), cfg.Retention.HotDays, loc)

	var ranges []kernel.TimeRange
	var markers []string
	if bo.gaps {
		ranges, markers, err = loadHotGaps(ctx, db, oldest)
		if err != nil {
			return err
		}
		if len(ranges) == 0 {
			// Every marker is truly expired (its day tables are gone): remove
			// those markers and report that nothing was replayed.
			if !bo.dryRun && len(markers) > 0 {
				if err := removeGapMarkers(ctx, db, markers); err != nil {
					return err
				}
			}
			fmt.Fprintln(stdout, "no hot gap markers inside the hot window: nothing to backfill")
			return nil
		}
	} else {
		from, err := parseBackfillTime(bo.from)
		if err != nil {
			return fmt.Errorf("--from: %w", err)
		}
		to, err := parseBackfillTime(bo.to)
		if err != nil {
			return fmt.Errorf("--to: %w", err)
		}
		if from < oldest {
			from = oldest
		}
		r, err := kernel.NewTimeRange(from, to)
		if err != nil {
			return fmt.Errorf("interval: %w", err)
		}
		ranges = []kernel.TimeRange{r}
	}

	var total backfill.Result
	for _, r := range ranges {
		fmt.Fprintf(stdout, "backfilling receive interval [%s, %s)%s\n",
			time.UnixMicro(r.FromUS()).UTC().Format(time.RFC3339), time.UnixMicro(r.ToUS()).UTC().Format(time.RFC3339),
			map[bool]string{true: " (dry run)", false: ""}[bo.dryRun])
		res, err := svc.Run(ctx, r, bo.dryRun)
		total.Segments += res.Segments
		total.LogsScanned += res.LogsScanned
		total.LogsSelected += res.LogsSelected
		total.SpansScanned += res.SpansScanned
		total.SpansSelected += res.SpansSelected
		if err != nil {
			fmt.Fprintf(stdout, "stopped: %v\n", err)
			return err
		}
	}
	fmt.Fprintf(stdout, "done: segments=%d logs scanned=%d replayed=%d spans scanned=%d replayed=%d\n",
		total.Segments, total.LogsScanned, total.LogsSelected, total.SpansScanned, total.SpansSelected)
	if bo.gaps && !bo.dryRun {
		if err := removeGapMarkers(ctx, db, markers); err != nil {
			return err
		}
		fmt.Fprintf(stdout, "removed %d gap marker(s)\n", len(markers))
	}
	return nil
}

// removeGapMarkers deletes the sys_meta hot-gap markers that were replayed (or
// that are truly expired and can never be replayed).
func removeGapMarkers(ctx context.Context, db *sqldb.DB, markers []string) error {
	for _, key := range markers {
		if _, err := db.ExecContext(ctx, "DELETE FROM sys_meta WHERE meta_key = ?", key); err != nil {
			return fmt.Errorf("remove gap marker %q: %w", key, err)
		}
	}
	return nil
}

// hotWindowStartUS returns the bucket_tz midnight of the oldest retained hot
// day: today - hotDays days. It is exactly the floor the hot TableRouter uses
// for its retention clamp (Router.retentionFloorUS), so backfill-hot never
// skips a gap that lives in a still-retained day table (N-07).
func hotWindowStartUS(now time.Time, hotDays int, loc *time.Location) int64 {
	if loc == nil {
		loc = time.UTC
	}
	in := now.In(loc)
	day := time.Date(in.Year(), in.Month(), in.Day(), 0, 0, 0, 0, loc)
	return day.AddDate(0, 0, -hotDays).UnixMicro()
}

// hotGapLikePattern returns the LIKE pattern of the hot-gap markers with the
// '_' of "hot_gap:" escaped: unescaped it is a single-character wildcard and
// would also match unrelated sys_meta keys (N-07).
func hotGapLikePattern() string {
	return strings.ReplaceAll(hotGapPrefix, "_", "!_") + "%"
}

// loadHotGaps reads the hot-gap markers of the Indexer and returns their
// receive-time intervals (merged, clamped to the hot window) and the marker keys.
func loadHotGaps(ctx context.Context, db *sqldb.DB, oldestUS int64) ([]kernel.TimeRange, []string, error) {
	rows, err := db.QueryContext(ctx,
		`SELECT meta_key, meta_value FROM sys_meta WHERE meta_key LIKE ? ESCAPE '!'`, hotGapLikePattern())
	if err != nil {
		return nil, nil, fmt.Errorf("read hot gap markers: %w", err)
	}
	defer func() { _ = rows.Close() }()
	type iv struct{ from, to int64 }
	var ivs []iv
	var keys []string
	for rows.Next() {
		var key, val string
		if err := rows.Scan(&key, &val); err != nil {
			return nil, nil, err
		}
		var g hotGap
		if err := json.Unmarshal([]byte(val), &g); err != nil {
			return nil, nil, fmt.Errorf("marker %q: %w", key, err)
		}
		keys = append(keys, key)
		from, to := g.FromUS, g.ToUS+1 // ToUS is the last skipped receive time
		if to <= oldestUS {
			continue // the day tables are gone anyway
		}
		if from < oldestUS {
			from = oldestUS
		}
		ivs = append(ivs, iv{from, to})
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	sort.Slice(ivs, func(i, j int) bool { return ivs[i].from < ivs[j].from })
	var merged []iv
	for _, v := range ivs {
		if n := len(merged); n > 0 && v.from <= merged[n-1].to {
			if v.to > merged[n-1].to {
				merged[n-1].to = v.to
			}
			continue
		}
		merged = append(merged, v)
	}
	out := make([]kernel.TimeRange, 0, len(merged))
	for _, v := range merged {
		r, err := kernel.NewTimeRange(v.from, v.to)
		if err != nil {
			return nil, nil, err
		}
		out = append(out, r)
	}
	return out, keys, nil
}

// parseBackfillTime accepts RFC3339 or an epoch in milliseconds.
func parseBackfillTime(s string) (int64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, errors.New("required")
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t.UnixMicro(), nil
	}
	var ms int64
	if _, err := fmt.Sscanf(s, "%d", &ms); err == nil && ms > 1e11 {
		return ms * 1000, nil
	}
	return 0, fmt.Errorf("%q is neither RFC3339 nor an epoch in milliseconds", s)
}
