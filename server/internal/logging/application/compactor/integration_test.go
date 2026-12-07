package compactor

import (
	"bytes"
	"context"
	"database/sql"
	"io"
	"log/slog"
	"os"
	"strconv"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/require"

	coldlog "github.com/wyeye/goLogs/server/internal/logging/application/cold"
	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/mysql"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	tracingcold "github.com/wyeye/goLogs/server/internal/tracing/infrastructure/cold"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Integration identifiers: this worker's isolated resources (COMMON.md §3).
const (
	integrationDBName = "golog_test_t9b"
	integrationBucket = "golog-test-t9b"
)

// TestIntegrationReaderAndCompactor runs the cold readers and the compactor
// against the real S3 mock and a real MySQL manifest: small segments are stored,
// read, merged and read again, and the result never changes (docs/glseg.md §7).
// It skips when the test infrastructure is not configured.
func TestIntegrationReaderAndCompactor(t *testing.T) {
	mysqlDSN := os.Getenv("GOLOG_TEST_MYSQL_ROOT_DSN")
	s3Endpoint := os.Getenv("GOLOG_TEST_S3_ENDPOINT")
	if mysqlDSN == "" || s3Endpoint == "" {
		t.Skip("GOLOG_TEST_MYSQL_ROOT_DSN/GOLOG_TEST_S3_ENDPOINT not set; skipping cold/compactor integration test")
	}
	ctx := context.Background()

	// --- MySQL manifest -----------------------------------------------------
	db := newIntegrationDB(t, mysqlDSN)
	clock := kernel.NewFakeClock(time.Date(2025, 1, 1, 4, 30, 0, 0, time.UTC))
	manifest := mysql.NewManifestRepository(db, clock)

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
	store, err := objstore.NewS3(cfg)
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

	// --- fixture segments ---------------------------------------------------
	logger := testLogger(t)
	base := bucketUS
	var wantIDs []kernel.RecordID
	var sourceIDs []string
	for s := 0; s < 4; s++ {
		recs := make([]logdomain.LogRecord, 0, 20)
		for i := 0; i < 20; i++ {
			id := int64(1_500_000 + s*20 + i)
			rec := logdomain.LogRecord{
				ID:       kernel.RecordID(id),
				TsUS:     base + int64(s*20+i)*secUS,
				RecvUS:   base + int64(s*20+i)*secUS + secUS,
				Level:    kernel.LevelInfo,
				Service:  svc,
				Instance: "pod-1",
				Msg:      "integration record with keyword timeout",
			}
			recs = append(recs, rec)
			wantIDs = append(wantIDs, kernel.RecordID(id))
		}
		sourceIDs = append(sourceIDs, putLogSegment(t, ctx, store, manifest, svc, base, recs))
	}
	// A replayed duplicate.
	sourceIDs = append(sourceIDs, putLogSegment(t, ctx, store, manifest, svc, base, []logdomain.LogRecord{{
		ID: kernel.RecordID(1_500_003), TsUS: base + 3*secUS, RecvUS: base + 3*secUS + secUS,
		Level: kernel.LevelInfo, Service: svc, Instance: "pod-1", Msg: "integration record with keyword timeout",
	}}))

	for s := 0; s < 3; s++ {
		sourceIDs = append(sourceIDs, putSpanSegment(t, ctx, store, manifest, svc, base, []tracingdomain.Span{
			span(traceA, 1+s, svc, base+int64(s)*secUS),
		}))
	}

	logReader, err := coldlog.New(coldlog.Config{Manifest: manifest, Store: store, Clock: clock, Logger: logger})
	require.NoError(t, err)
	spanReader, err := tracingcold.New(tracingcold.Config{Manifest: manifest, Store: store, Logger: logger})
	require.NoError(t, err)
	c, err := New(Config{
		Manifest:       manifest,
		Store:          store,
		BucketLocation: time.UTC,
		Clock:          clock,
		Logger:         logger,
		TempDir:        t.TempDir(),
		BlockRawBytes:  8 << 10,
	})
	require.NoError(t, err)

	rng := mustRange(t, base-48*hourUS, base+48*hourUS)
	logQuery := logdomain.LogQuery{Range: rng, Keywords: mustKeywords(t, "timeout"), Limit: 100}
	before, statsBefore, err := logReader.Search(ctx, logQuery, kernel.ScanBudget{})
	require.NoError(t, err)
	require.Len(t, before.Items, len(wantIDs))
	require.Equal(t, 5, statsBefore.CandidateSegments)
	spanRng := mustRange(t, base-48*hourUS, base+48*hourUS)
	spansBefore, _, err := spanReader.ByTrace(ctx, traceA, spanRng, kernel.ScanBudget{})
	require.NoError(t, err)
	require.Len(t, spansBefore, 3)

	// --- compact ------------------------------------------------------------
	stats, err := c.RunOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 2, stats.Merged, "one merged log segment and one merged span segment")
	require.Equal(t, 8, stats.SegmentsIn)
	require.Zero(t, stats.Errors)

	after, statsAfter, err := logReader.Search(ctx, logQuery, kernel.ScanBudget{})
	require.NoError(t, err)
	require.Equal(t, 1, statsAfter.CandidateSegments)
	require.Equal(t, len(before.Items), len(after.Items))
	for i := range before.Items {
		require.Equal(t, before.Items[i].ID, after.Items[i].ID)
	}
	spansAfter, _, err := spanReader.ByTrace(ctx, traceA, spanRng, kernel.ScanBudget{})
	require.NoError(t, err)
	require.Len(t, spansAfter, 3)
	for i := range spansBefore {
		require.Equal(t, spansBefore[i].SpanID, spansAfter[i].SpanID)
	}

	// The point lookup works against the real store.
	rec, err := logReader.Lookup(ctx, kernel.RecordID(1_500_042), svc, base+42*secUS)
	require.NoError(t, err)
	require.Equal(t, kernel.RecordID(1_500_042), rec.ID)

	// A second run has nothing to do (idempotent).
	again, err := c.RunOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, Stats{}, again)

	// No orphans exist: every object has a manifest row, so the GC keeps them.
	deleted, err := c.GCOrphans(ctx)
	require.NoError(t, err)
	require.Zero(t, deleted)

	// Every source is COMPACTED; only the merged segment stays COMMITTED (it may
	// be merged again later).
	for _, id := range sourceIDs {
		row, err := manifest.Get(ctx, id)
		require.NoError(t, err)
		require.Equal(t, logdomain.ChunkCompacted, row.State, "source %s", id)
		require.NotEmpty(t, row.SupersededBy)
	}
	rows, err := manifest.ListCompactable(ctx, logdomain.SegmentLog, base+48*hourUS, 100)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, int64(80), rows[0].RowCount)
}

// putLogSegment encodes, uploads and registers one log segment.
func putLogSegment(t *testing.T, ctx context.Context, store objstore.Store, manifest logdomain.ChunkManifestRepository,
	service string, bucket int64, recs []logdomain.LogRecord) string {
	t.Helper()
	b := glseg.NewLogBuilder(glseg.Options{
		Service:       service,
		BucketStartUS: bucket,
		SegmentID:     kernel.NewSegmentID(),
		BlockRawBytes: 4 << 10,
		CreatedUS:     bucket,
	})
	for _, rec := range recs {
		b.Add(rec)
	}
	var buf bytes.Buffer
	meta, size, err := b.Encode(&buf)
	require.NoError(t, err)
	putSegment(t, ctx, store, manifest, logdomain.SegmentLog, meta, size, buf.Bytes())
	return meta.SegmentID
}

// putSpanSegment encodes, uploads and registers one span segment.
func putSpanSegment(t *testing.T, ctx context.Context, store objstore.Store, manifest logdomain.ChunkManifestRepository,
	service string, bucket int64, spans []tracingdomain.Span) string {
	t.Helper()
	b := glseg.NewSpanBuilder(glseg.Options{
		Service:       service,
		BucketStartUS: bucket,
		SegmentID:     kernel.NewSegmentID(),
		BlockRawBytes: 4 << 10,
		CreatedUS:     bucket,
	})
	for _, s := range spans {
		b.Add(s)
	}
	var buf bytes.Buffer
	meta, size, err := b.Encode(&buf)
	require.NoError(t, err)
	putSegment(t, ctx, store, manifest, logdomain.SegmentSpan, meta, size, buf.Bytes())
	return meta.SegmentID
}

// putSegment performs the Chunker commit protocol (upload + manifest insert).
func putSegment(t *testing.T, ctx context.Context, store objstore.Store, manifest logdomain.ChunkManifestRepository,
	kind logdomain.SegmentKind, meta *glseg.Meta, size int64, body []byte) {
	t.Helper()
	key := glseg.ObjectKey(glsegKind(kind), meta.Service, kernel.TimeFromMicro(meta.BucketStartUS), time.UTC, meta.SegmentID)
	require.NoError(t, store.Put(ctx, key, bytes.NewReader(body), size, objectMeta(meta)))
	require.NoError(t, manifest.Insert(ctx, logdomain.ChunkManifest{
		SegmentID:     meta.SegmentID,
		Kind:          kind,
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

// newIntegrationDB creates integrationDBName and applies the static DDL.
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

// s3TestClient builds a minio client for bucket housekeeping.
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

// emptyBucket removes every object of the bucket.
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

// testLogger returns a logger that swallows everything.
func testLogger(t *testing.T) *slog.Logger {
	t.Helper()
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}
