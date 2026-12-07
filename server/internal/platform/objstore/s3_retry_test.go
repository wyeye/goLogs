package objstore

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestS3RetryBehaviour checks that transient S3 failures (5xx) are retried and
// that missing objects (404) are not, using a fake S3 endpoint.
func TestS3RetryBehaviour(t *testing.T) {
	t.Run("RetriesServerErrors", func(t *testing.T) {
		var mu sync.Mutex
		requests := 0
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			mu.Lock()
			requests++
			n := requests
			mu.Unlock()
			if n <= 2 {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Length", "5")
			w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
			w.Header().Set("ETag", `"d41d8cd98f00b204e9800998ecf8427e"`)
			w.Header().Set("x-amz-meta-golog-format", "1")
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		st := newFakeS3(t, srv.URL, 3)
		info, err := st.Head(t.Context(), "logs/svc/dt=2025-01-01/hh=00/seg.glt")
		require.NoError(t, err)
		require.Equal(t, int64(5), info.Size)
		require.Equal(t, "1", info.Meta["golog-format"])

		mu.Lock()
		got := requests
		mu.Unlock()
		require.GreaterOrEqual(t, got, 3, "500 responses must be retried")
	})

	t.Run("DoesNotRetryNotFound", func(t *testing.T) {
		var mu sync.Mutex
		requests := 0
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			mu.Lock()
			requests++
			mu.Unlock()
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchKey</Code><Message>not found</Message></Error>`))
		}))
		defer srv.Close()

		st := newFakeS3(t, srv.URL, 3)
		_, err := st.Head(t.Context(), "logs/svc/missing.glt")
		require.ErrorIs(t, err, ErrNotFound)

		mu.Lock()
		got := requests
		mu.Unlock()
		require.Equal(t, 1, got, "404 must not be retried")
	})

	t.Run("DoesNotRetryForbidden", func(t *testing.T) {
		var mu sync.Mutex
		requests := 0
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			mu.Lock()
			requests++
			mu.Unlock()
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><Error><Code>AccessDenied</Code><Message>denied</Message></Error>`))
		}))
		defer srv.Close()

		st := newFakeS3(t, srv.URL, 3)
		_, err := st.Head(t.Context(), "logs/svc/forbidden.glt")
		require.Error(t, err)
		require.NotErrorIs(t, err, ErrNotFound)
		require.False(t, IsTransient(err), "403 is not transient")

		mu.Lock()
		got := requests
		mu.Unlock()
		require.Equal(t, 1, got, "403 must not be retried")
	})

	t.Run("TimeoutIsTransient", func(t *testing.T) {
		release := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			<-release
		}))
		defer srv.Close()
		defer close(release)

		cfg := fakeConfig(srv.URL, 1)
		cfg.Timeout = 150 * time.Millisecond
		st, err := NewS3(cfg)
		require.NoError(t, err)
		_, err = st.Head(t.Context(), "logs/svc/slow.glt")
		require.Error(t, err)
		require.True(t, IsTransient(err), "a per-request timeout must be transient: %v", err)
	})
}

func TestS3ConfigValidation(t *testing.T) {
	_, err := NewS3(Config{Bucket: "b"})
	require.Error(t, err, "endpoint is required")
	_, err = NewS3(Config{Endpoint: "127.0.0.1:1"})
	require.Error(t, err, "bucket is required")
	_, err = NewS3(Config{Endpoint: "127.0.0.1:1", Bucket: "b", CAFile: "/nonexistent/ca.pem"})
	require.Error(t, err, "unreadable CA file")
	require.Error(t, EnsureBucket(context.Background(), Config{}), "missing endpoint must fail")
}

func fakeConfig(serverURL string, retries int) Config {
	return Config{
		Endpoint:   strings.TrimPrefix(serverURL, "http://"),
		AccessKey:  "golog",
		SecretKey:  "gologsecret",
		Region:     "us-east-1",
		PathStyle:  true,
		Bucket:     "golog-test-t3a",
		MaxRetries: retries,
		Timeout:    5 * time.Second,
	}
}

func newFakeS3(t *testing.T, serverURL string, retries int) Store {
	t.Helper()
	st, err := NewS3(fakeConfig(serverURL, retries))
	require.NoError(t, err)
	return st
}
