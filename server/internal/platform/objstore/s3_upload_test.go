package objstore

// Tests of the explicit multipart layout of a known-size upload
// (docs/perf-design.md §4 C1 item 5).

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestS3UploadLayoutDefaults pins that the store carries an explicit part size
// and part concurrency instead of relying on the library defaults.
func TestS3UploadLayoutDefaults(t *testing.T) {
	st, err := NewS3(fakeConfig("127.0.0.1:19090", 1))
	require.NoError(t, err)
	s3 := st.(*s3Store)
	require.Equal(t, int64(defaultUploadPartSize), s3.partSize)
	require.Equal(t, defaultUploadConcurrency, s3.threads)

	// The defaults of an unset Config are the documented 16MiB / 4.
	cfg := Config{}.withDefaults()
	require.Equal(t, int64(16<<20), cfg.UploadPartSize)
	require.Equal(t, 4, cfg.UploadConcurrency)

	custom := Config{UploadPartSize: int64(32 << 20), UploadConcurrency: 8}.withDefaults()
	require.Equal(t, int64(32<<20), custom.UploadPartSize)
	require.Equal(t, 8, custom.UploadConcurrency)
}

// TestS3UploadLayoutValidation rejects a part size the S3 client would refuse.
func TestS3UploadLayoutValidation(t *testing.T) {
	cfg := fakeConfig("127.0.0.1:19090", 1)
	cfg.UploadPartSize = 1 << 20 // below the 5MiB S3 minimum
	_, err := NewS3(cfg)
	require.Error(t, err)
	require.Contains(t, err.Error(), "upload part size")

	cfg = fakeConfig("127.0.0.1:19090", 1)
	cfg.UploadPartSize = 6 << 30 // above the 5GiB maximum
	_, err = NewS3(cfg)
	require.Error(t, err)
	require.Contains(t, err.Error(), "upload part size")
}

// TestS3PutSmallObjectIsSinglePut pins that an object of at most one part keeps
// the single PUT, so small objects behave exactly as before (no multipart
// request, no behaviour change).
func TestS3PutSmallObjectIsSinglePut(t *testing.T) {
	var mu sync.Mutex
	var requests []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requests = append(requests, r.Method+" "+r.URL.RequestURI())
		mu.Unlock()
		w.Header().Set("ETag", `"d41d8cd98f00b204e9800998ecf8427e"`)
		w.Header().Set("Content-Length", "0")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	st := newFakeS3(t, srv.URL, 1)
	body := bytes.Repeat([]byte("x"), 4<<10)
	require.NoError(t, st.Put(t.Context(), "logs/svc/dt=2025-01-01/hh=00/seg.glt",
		bytes.NewReader(body), int64(len(body)), nil))

	mu.Lock()
	got := append([]string(nil), requests...)
	mu.Unlock()
	require.Len(t, got, 1, "a small object is one PUT, got %v", got)
	require.True(t, strings.HasPrefix(got[0], "PUT "), "got %v", got)
	require.NotContains(t, got[0], "uploads", "no multipart create request")
}
