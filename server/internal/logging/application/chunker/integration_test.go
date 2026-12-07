package chunker

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/mysql"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/internal/platform/redisx"
	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Integration identifiers; this worker's isolated resources (COMMON.md §3).
const (
	integrationDBName = "golog_test_t9a"
	integrationBucket = "golog-test-t9a"
)

// TestIntegrationEndToEnd runs the Chunker against the real Redis buffer, the
// real S3 mock and a real MySQL manifest: 3000 log records of three services and
// 300 spans are appended, the chunker seals and commits them, and every record is
// read back through glseg exactly once.
//
// It runs twice: with the R2 hot-stream split off and on. The chunker always reads
// the full stream, so the S3 segments must contain every record either way - the
// hot split must not change what is stored cold (docs/perf-design.md §5 R2).
func TestIntegrationEndToEnd(t *testing.T) {
	redisAddr := os.Getenv("GOLOG_TEST_REDIS_ADDR")
	s3Endpoint := os.Getenv("GOLOG_TEST_S3_ENDPOINT")
	mysqlDSN := os.Getenv("GOLOG_TEST_MYSQL_ROOT_DSN")
	if redisAddr == "" || s3Endpoint == "" || mysqlDSN == "" {
		t.Skip("GOLOG_TEST_REDIS_ADDR/GOLOG_TEST_S3_ENDPOINT/GOLOG_TEST_MYSQL_ROOT_DSN not set; skipping end-to-end test")
	}
	for _, hotSplit := range []bool{false, true} {
		hotSplit := hotSplit
		t.Run(fmt.Sprintf("hot_split=%t", hotSplit), func(t *testing.T) {
			testIntegrationEndToEnd(t, mysqlDSN, s3Endpoint, hotSplit)
		})
	}
}

// testIntegrationEndToEnd is one full chunker round trip.
func testIntegrationEndToEnd(t *testing.T, mysqlDSN, s3Endpoint string, hotSplit bool) {
	ctx := context.Background()

	// --- MySQL manifest -----------------------------------------------------
	db := newIntegrationDB(t, mysqlDSN)
	repo := mysql.NewManifestRepository(db, kernel.SystemClock{})

	// --- Redis buffer -------------------------------------------------------
	client := redisTestClient(t)
	k := redisx.NewKeys(redisTestPrefix)
	buf, err := buffer.NewRedis(client, k, buffer.Config{Partitions: 2, HotSplit: hotSplit})
	require.NoError(t, err)

	// --- S3 mock ------------------------------------------------------------
	cfg := objstore.Config{
		Endpoint:   s3Endpoint,
		AccessKey:  envOr("GOLOG_TEST_S3_ACCESS_KEY", "golog"),
		SecretKey:  envOr("GOLOG_TEST_S3_SECRET_KEY", "gologsecret"),
		Region:     envOr("GOLOG_TEST_S3_REGION", "us-east-1"),
		UseSSL:     envBool(t, "GOLOG_TEST_S3_USE_SSL"),
		PathStyle:  envBool(t, "GOLOG_TEST_S3_PATH_STYLE"),
		Bucket:     integrationBucket,
		Timeout:    30 * time.Second,
		MaxRetries: 3,
	}
	require.NoError(t, objstore.EnsureBucket(ctx, cfg))
	st, err := objstore.NewS3(cfg)
	require.NoError(t, err)
	s3c := s3TestClient(t, cfg)
	emptyBucket(t, s3c, integrationBucket)
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		emptyBucketCtx(t, s3c, integrationBucket)
		if err := s3c.RemoveBucket(cctx, integrationBucket); err != nil {
			t.Logf("remove bucket: %v", err)
		}
	})

	// --- fixture data -------------------------------------------------------
	start := time.Date(2025, 3, 1, 10, 0, 0, 0, testTZ)
	env := &testEnv{
		t:       t,
		buf:     buf,
		store:   st,
		man:     repo,
		clock:   kernel.NewFakeClock(start),
		metrics: &metricsRec{},
		dir:     t.TempDir(),
		logger:  testLogger(),
	}
	const (
		logRecords = 3000
		spans      = 300
		batch      = 50
	)
	services := []string{"order-svc", "pay-svc", "user-svc"}
	recv := start.UnixMicro()
	wantIDs := make([]int64, 0, logRecords)
	for i := 0; i < logRecords; i += batch {
		n := min(batch, logRecords-i)
		for j := 0; j < n; j++ {
			id := int64(i + j + 1)
			wantIDs = append(wantIDs, id)
		}
		svc := services[i%len(services)]
		recs := make([]domain.LogRecord, 0, n)
		for j := 0; j < n; j++ {
			id := int64(i + j + 1)
			// Spread the receive time over ~50 minutes so several segments per
			// hour are needed.
			r := recv + int64(i+j)*int64(time.Second/time.Microsecond)
			rec := mkLog(id, services[(i+j)%len(services)], r, r)
			// A few records are hot (WARN+) so the hot subset of the entry is a
			// proper subset of the full payload (R2).
			if hotSplit && (i+j)%10 == 0 {
				rec.Level = kernel.LevelWarn
			}
			recs = append(recs, rec)
		}
		payload := marshalNDJSON(t, recs)
		part := buffer.PartitionFor(svc, "", buf.Partitions(), false)
		entry := buffer.Entry{
			Kind: buffer.KindLog, Service: svc, RecvUS: recv + int64(i)*int64(time.Second/time.Microsecond),
			Count: n, Payload: payload,
		}
		if hotSplit {
			entry.HotPayload, entry.HotCount = hotSubset(t, recs, func(r domain.LogRecord) bool {
				return r.Level >= kernel.LevelWarn
			})
		}
		_, err := buf.Append(ctx, part, entry)
		require.NoError(t, err)
	}
	for i := 0; i < spans; i += batch {
		n := min(batch, spans-i)
		rows := make([]tracingdomain.Span, 0, n)
		for j := 0; j < n; j++ {
			r := recv + int64(i+j)*int64(time.Second/time.Microsecond)
			rows = append(rows, mkSpan(kernel.NewTraceID(), kernel.NewSpanID(), services[(i+j)%len(services)], r, r))
		}
		payload := marshalNDJSON(t, rows)
		part := buffer.PartitionFor("order-svc", "", buf.Partitions(), false)
		entry := buffer.Entry{
			Kind: buffer.KindSpan, Service: "order-svc", RecvUS: recv + int64(i)*int64(time.Second/time.Microsecond),
			Count: n, Payload: payload,
		}
		if hotSplit {
			// Every span is hot (the HotIndexer indexes all of them).
			entry.HotPayload, entry.HotCount = append([]byte(nil), payload...), n
		}
		_, err := buf.Append(ctx, part, entry)
		require.NoError(t, err)
	}

	// --- run the chunker ----------------------------------------------------
	chunkCfg := Config{
		Buffer:                buf,
		Store:                 st,
		Manifest:              repo,
		NodeID:                "chunker-integration",
		BucketLocation:        testTZ,
		SegmentTargetRawBytes: 16 << 10, // small segments keep S3 objects tiny (COMMON.md §2b)
		SegmentMaxAge:         2 * time.Second,
		BlockRawBytes:         8 << 10,
		MaxOpenRawBytes:       8 << 20,
		ReadBatch:             64,
		ReadBlock:             20 * time.Millisecond,
		TempDir:               env.dir,
		UploadRetries:         3,
		UploadBackoff:         time.Millisecond,
		Clock:                 env.clock,
		Logger:                testLogger(),
		Metrics:               env.metrics,
	}
	c, stop := env.startNew(chunkCfg)

	// Every entry is read by the two partition workers.
	wantEntries := logRecords/batch + (spans+batch-1)/batch
	waitForWithin(t, 120*time.Second, "the chunker to read every entry", func() bool {
		return env.metrics.readCount() == wantEntries
	})
	// The fake clock does not advance, so the last open builders are sealed by
	// the flush (exactly like a shutdown would do it).
	env.flushUntilQuiet(c, 120*time.Second)

	require.ErrorIs(t, stop(), context.Canceled)
	require.Zero(t, env.pendingEntries(), "every entry is acknowledged")

	// With the split on, the hot stream still holds its entries (nothing indexes
	// them here): proof that the chunker consumed the full stream and the hot
	// subset was written beside it, not instead of it.
	bufStats, serr := buf.Stats(ctx)
	require.NoError(t, serr)
	var hotEntries int64
	for _, p := range bufStats.Partitions {
		hot, ok := p.Stream(buffer.StreamHot)
		if hotSplit {
			require.True(t, ok, "the hot stream must exist with the split on")
			hotEntries += hot.Len
			require.Zero(t, p.Streams[buffer.StreamBuf].Groups[buffer.GroupIndexer].Pending,
				"the indexer group is never created on the full stream with the split on")
		} else {
			require.False(t, ok, "no hot stream exists with the split off")
		}
	}
	if hotSplit {
		require.Positive(t, hotEntries, "the hot subset must have been written beside the full stream")
	}

	// --- read everything back ----------------------------------------------
	segments := env.manifests()
	require.NotEmpty(t, segments)
	for _, m := range segments {
		env.footer(m) // checks the manifest row against the segment footer
	}
	logs := env.readLogs()
	require.Len(t, logs, logRecords)
	require.Len(t, uniqueSorted(idsOf(logs)), logRecords,
		"every record is present exactly once (dedupe by id)")
	require.Equal(t, uniqueSorted(wantIDs), uniqueSorted(idsOf(logs)))

	gotSpans := env.readSpans()
	require.Len(t, gotSpans, spans)
	seen := map[kernel.TraceID]struct{}{}
	for _, s := range gotSpans {
		seen[s.TraceID] = struct{}{}
	}
	require.Len(t, seen, spans, "every span is present exactly once")

	// The manifest rows must agree with the segment metadata (also checked by
	// env.footer); spot-check the kind split and the service set.
	kinds := map[domain.SegmentKind]int{}
	for _, m := range segments {
		kinds[m.Kind]++
	}
	require.NotZero(t, kinds[domain.SegmentLog])
	require.NotZero(t, kinds[domain.SegmentSpan])
}

// newIntegrationDB creates integrationDBName and applies the static DDL.
// hotSubset marshals the records keep selects into the NDJSON hot subset of an
// entry (R2). It returns nil and 0 when nothing is hot.
func hotSubset(t *testing.T, recs []domain.LogRecord, keep func(domain.LogRecord) bool) ([]byte, int) {
	t.Helper()
	hot := make([]domain.LogRecord, 0, len(recs))
	for _, r := range recs {
		if keep(r) {
			hot = append(hot, r)
		}
	}
	if len(hot) == 0 {
		return nil, 0
	}
	return marshalNDJSON(t, hot), len(hot)
}

func newIntegrationDB(t *testing.T, rootDSN string) *sqldb.DB {
	t.Helper()
	adminDSN := integrationDSN(t, rootDSN, "")
	admin, err := sql.Open("mysql", adminDSN)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	_, err = admin.ExecContext(ctx, "DROP DATABASE IF EXISTS "+integrationDBName)
	require.NoError(t, err)
	_, err = admin.ExecContext(ctx, "CREATE DATABASE "+integrationDBName+" CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
	require.NoError(t, err)
	require.NoError(t, admin.Close())
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer ccancel()
		a, aerr := sql.Open("mysql", adminDSN)
		if aerr != nil {
			return
		}
		defer func() { _ = a.Close() }()
		_, _ = a.ExecContext(cctx, "DROP DATABASE IF EXISTS "+integrationDBName)
	})

	db, err := sqldb.Open(context.Background(), sqldb.Config{DSN: integrationDSN(t, rootDSN, integrationDBName), Dialect: "mysql"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	require.NoError(t, sqldb.ApplyStaticDDL(ctx, db))
	return db
}

// integrationDSN points dsn at schema ("" = none).
func integrationDSN(t *testing.T, dsn, schema string) string {
	t.Helper()
	cfg, err := mysqldriver.ParseDSN(dsn)
	require.NoError(t, err)
	cfg.DBName = schema
	return cfg.FormatDSN()
}

// s3TestClient builds a minio client for bucket housekeeping in the test.
func s3TestClient(t *testing.T, cfg objstore.Config) *minio.Client {
	t.Helper()
	c, err := minio.New(cfg.Endpoint, &minio.Options{
		Creds:        credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""),
		Secure:       cfg.UseSSL,
		Region:       cfg.Region,
		BucketLookup: minio.BucketLookupPath,
	})
	require.NoError(t, err)
	return c
}

// emptyBucket removes every object of the bucket (test helper).
func emptyBucket(t *testing.T, client *minio.Client, bucket string) {
	t.Helper()
	emptyBucketCtx(t, client, bucket)
}

// emptyBucketCtx removes every object of the bucket.
func emptyBucketCtx(t *testing.T, client *minio.Client, bucket string) {
	t.Helper()
	for obj := range client.ListObjects(context.Background(), bucket, minio.ListObjectsOptions{Recursive: true}) {
		if obj.Err != nil {
			return
		}
		_ = client.RemoveObject(context.Background(), bucket, obj.Key, minio.RemoveObjectOptions{})
	}
}

// envOr returns the environment value or def.
func envOr(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

// envBool parses a boolean environment value (false when unset).
func envBool(t *testing.T, name string) bool {
	t.Helper()
	v := os.Getenv(name)
	if v == "" {
		return false
	}
	b, err := strconv.ParseBool(v)
	require.NoError(t, err)
	return b
}
