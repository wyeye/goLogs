package objstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/require"
)

// testBucket is this task's isolated bucket (COMMON.md §3).
const testBucket = "golog-test-t3a"

// s3ConfigFromEnv builds a Config from the shared test environment, skipping the
// test when no S3 endpoint is configured so that `go test ./...` works offline.
func s3ConfigFromEnv(t *testing.T) Config {
	t.Helper()
	endpoint := os.Getenv("GOLOG_TEST_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("GOLOG_TEST_S3_ENDPOINT not set; skipping S3 integration test")
	}
	return Config{
		Endpoint:   endpoint,
		AccessKey:  envOr("GOLOG_TEST_S3_ACCESS_KEY", "golog"),
		SecretKey:  envOr("GOLOG_TEST_S3_SECRET_KEY", "gologsecret"),
		Region:     envOr("GOLOG_TEST_S3_REGION", "us-east-1"),
		UseSSL:     envBool(t, "GOLOG_TEST_S3_USE_SSL"),
		PathStyle:  envBool(t, "GOLOG_TEST_S3_PATH_STYLE"),
		Bucket:     testBucket,
		Timeout:    30 * time.Second,
		MaxRetries: 2,
	}
}

func envOr(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func envBool(t *testing.T, name string) bool {
	t.Helper()
	v := os.Getenv(name)
	if v == "" {
		return false
	}
	b, err := strconv.ParseBool(v)
	require.NoErrorf(t, err, "parse %s", name)
	return b
}

// setupS3 ensures the bucket exists, empties it and registers cleanup that
// removes all objects and the bucket again.
func setupS3(t *testing.T) (Store, Config) {
	t.Helper()
	cfg := s3ConfigFromEnv(t)
	require.NoError(t, EnsureBucket(t.Context(), cfg))
	// EnsureBucket is idempotent.
	require.NoError(t, EnsureBucket(t.Context(), cfg))

	client := testClient(t, cfg)
	emptyBucket(t, client, cfg.Bucket)
	t.Cleanup(func() {
		ctx := context.Background()
		emptyBucketCtx(t, ctx, client, cfg.Bucket)
		if err := client.RemoveBucket(ctx, cfg.Bucket); err != nil {
			t.Logf("remove bucket: %v", err)
		}
	})

	st, err := NewS3(cfg)
	require.NoError(t, err)
	return st, cfg
}

func testClient(t *testing.T, cfg Config) *minio.Client {
	t.Helper()
	client, _, err := newMinioClient(cfg)
	require.NoError(t, err)
	return client
}

func emptyBucket(t *testing.T, client *minio.Client, bucket string) {
	t.Helper()
	emptyBucketCtx(t, context.Background(), client, bucket)
}

func emptyBucketCtx(t *testing.T, ctx context.Context, client *minio.Client, bucket string) {
	t.Helper()
	for obj := range client.ListObjects(ctx, bucket, minio.ListObjectsOptions{Recursive: true}) {
		if obj.Err != nil {
			t.Logf("list objects while emptying bucket: %v", obj.Err)
			return
		}
		if err := client.RemoveObject(ctx, bucket, obj.Key, minio.RemoveObjectOptions{}); err != nil {
			t.Logf("remove %s: %v", obj.Key, err)
		}
	}
}

func TestS3Store(t *testing.T) {
	st, _ := setupS3(t)
	runStoreSuite(t, st)
}

func TestS3ListPagination(t *testing.T) {
	st, _ := setupS3(t)
	ctx := t.Context()

	const n = 250
	prefix := fmt.Sprintf("page-%d/", time.Now().UnixNano())
	want := make([]string, 0, n)
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("%s%04d.glt", prefix, i)
		want = append(want, key)
		require.NoError(t, st.Put(ctx, key, bytes.NewReader([]byte("v")), 1, nil))
	}

	var got []string
	require.NoError(t, st.List(ctx, prefix, func(info ObjectInfo) error {
		got = append(got, info.Key)
		return nil
	}))
	require.Len(t, got, n)
	require.Equal(t, want, got, "listing must be lexicographic and complete")

	// The bucket also contains whatever the suite tests left behind, so the
	// prefix filter must actually apply.
	require.NoError(t, st.List(ctx, prefix+"missing", func(info ObjectInfo) error {
		t.Fatalf("unexpected object %q", info.Key)
		return nil
	}))

	// Deleting all keys again keeps the shared bucket clean for other tests.
	for _, key := range want {
		require.NoError(t, st.Delete(ctx, key))
	}
	var after int
	require.NoError(t, st.List(ctx, prefix, func(ObjectInfo) error { after++; return nil }))
	require.Zero(t, after)
}

// TestS3LargeObject exercises a 20 MiB object; it is opt-in because of the host
// memory-copy hazard described in COMMON.md §2b.
func TestS3LargeObject(t *testing.T) {
	if os.Getenv("GOLOG_TEST_LARGE") != "1" {
		t.Skip("set GOLOG_TEST_LARGE=1 to run large-object tests")
	}
	st, _ := setupS3(t)
	ctx := t.Context()

	const size = 20 << 20
	const key = "large/20mib.glt"
	require.NoError(t, st.Put(ctx, key, io.LimitReader(&patternReader{}, size), size, map[string]string{"golog-format": "1"}))

	info, err := st.Head(ctx, key)
	require.NoError(t, err)
	require.Equal(t, int64(size), info.Size)

	rc, err := st.GetRange(ctx, key, 0, -1)
	require.NoError(t, err)
	gotHash := hashReader(t, rc)
	require.NoError(t, rc.Close())
	require.Equal(t, patternDigestAt(t, 0, size), gotHash, "whole object content")

	const tailLen = 4096
	got, err := ReadRangeBytes(ctx, st, key, size-tailLen, tailLen)
	require.NoError(t, err)
	require.Equal(t, patternDigestAt(t, size-tailLen, tailLen), sha256Hex(got), "tail range content")
}

// patternReader streams a deterministic pseudo-random pattern without holding
// it in memory.
type patternReader struct{ x uint32 }

func (r *patternReader) Read(p []byte) (int, error) {
	if r.x == 0 {
		r.x = 0x1234abcd
	}
	for i := range p {
		r.x = r.x*1664525 + 1013904223
		p[i] = byte(r.x >> 24)
	}
	return len(p), nil
}

// next advances the pattern generator one byte.
func (r *patternReader) next() byte {
	if r.x == 0 {
		r.x = 0x1234abcd
	}
	r.x = r.x*1664525 + 1013904223
	return byte(r.x >> 24)
}

// patternDigestAt returns the SHA-256 digest of the pattern bytes [off, off+n).
func patternDigestAt(t *testing.T, off, n int64) string {
	t.Helper()
	r := &patternReader{}
	for i := int64(0); i < off; i++ {
		r.next()
	}
	h := sha256.New()
	buf := make([]byte, 32<<10)
	for remaining := n; remaining > 0; {
		chunk := int64(len(buf))
		if remaining < chunk {
			chunk = remaining
		}
		for i := int64(0); i < chunk; i++ {
			buf[i] = r.next()
		}
		_, _ = h.Write(buf[:chunk])
		remaining -= chunk
	}
	return hex.EncodeToString(h.Sum(nil))
}

// hashReader consumes r in small chunks and returns its SHA-256 digest.
func hashReader(t *testing.T, r io.Reader) string {
	t.Helper()
	h := sha256.New()
	buf := make([]byte, 32<<10)
	_, err := io.CopyBuffer(h, r, buf)
	require.NoError(t, err)
	return hex.EncodeToString(h.Sum(nil))
}

// M8: List applies the request timeout per page instead of to the whole walk, so
// a listing with several pages that each fit the timeout does not fail just
// because their sum exceeds it.
func TestS3ListTimeoutIsPerPage(t *testing.T) {
	const pageKeys = 1000
	totalPages := 3
	var requests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		// Each page is slower than a third of the timeout but faster than the
		// whole timeout: only the old whole-walk context would expire.
		time.Sleep(250 * time.Millisecond)
		page := 0
		if tok := r.URL.Query().Get("continuation-token"); tok != "" {
			switch tok {
			case "p2":
				page = 1
			case "p3":
				page = 2
			default:
				http.Error(w, "bad token", http.StatusBadRequest)
				return
			}
		} else if after := r.URL.Query().Get("start-after"); after != "" {
			// minio-go resumes with StartAfter; the fake S3 ignores the key and
			// just serves the next page of its fixed listing.
			var last int
			if _, err := fmt.Sscanf(after, "page/%d-", &last); err == nil {
				page = last + 1
			}
		}
		if page >= totalPages {
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>golog-test-t3a</Name><Prefix>page/</Prefix><KeyCount>0</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated></ListBucketResult>`)
			return
		}
		truncated := page < totalPages-1
		var b strings.Builder
		b.WriteString(`<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`)
		b.WriteString(`<Name>golog-test-t3a</Name><Prefix>page/</Prefix>`)
		fmt.Fprintf(&b, `<KeyCount>%d</KeyCount><MaxKeys>%d</MaxKeys><IsTruncated>%t</IsTruncated>`, pageKeys, pageKeys, truncated)
		if truncated {
			fmt.Fprintf(&b, `<NextContinuationToken>p%d</NextContinuationToken>`, page+2)
		}
		for i := 0; i < pageKeys; i++ {
			fmt.Fprintf(&b, `<Contents><Key>page/%d-%04d.glt</Key><LastModified>%s</LastModified><ETag>"e"</ETag><Size>1</Size><StorageClass>STANDARD</StorageClass></Contents>`,
				page, i, time.Now().UTC().Format(time.RFC3339))
		}
		b.WriteString(`</ListBucketResult>`)
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(b.String()))
	}))
	defer srv.Close()

	cfg := fakeConfig(srv.URL, 1)
	cfg.Timeout = 600 * time.Millisecond
	st, err := NewS3(cfg)
	require.NoError(t, err)

	count := 0
	require.NoError(t, st.List(t.Context(), "page/", func(ObjectInfo) error {
		count++
		return nil
	}))
	require.Equal(t, pageKeys*totalPages, count)
	require.GreaterOrEqual(t, requests.Load(), int64(totalPages))
}
