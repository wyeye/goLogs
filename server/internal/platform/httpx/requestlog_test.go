package httpx_test

import (
	"bytes"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/httpx"
)

// newCaptureLogger returns a text logger writing into buf at debug level.
func newCaptureLogger(buf *bytes.Buffer) *slog.Logger {
	return slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

func TestRequestLog(t *testing.T) {
	t.Run("records status, bytes and duration without the token", func(t *testing.T) {
		var buf bytes.Buffer
		logger := newCaptureLogger(&buf)
		h := httpx.Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte("hello"))
		}), httpx.RequestLog(logger))

		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet,
			"/api/v1/logs/stream?service=order-svc&token=super-secret&limit=5", nil)
		h.ServeHTTP(rec, req)

		line := buf.String()
		require.Contains(t, line, "msg=\"http request\"")
		require.Contains(t, line, "method=GET")
		require.Contains(t, line, "path=/api/v1/logs/stream")
		require.Contains(t, line, "status=201")
		require.Contains(t, line, "bytes=5")
		require.Contains(t, line, "duration_ms=")
		require.Contains(t, line, "service=order-svc")
		require.NotContains(t, line, "super-secret", "the console token must never be logged")
		require.NotContains(t, line, "token=")
	})

	t.Run("server errors log at ERROR and 4xx at WARN", func(t *testing.T) {
		var buf bytes.Buffer
		logger := newCaptureLogger(&buf)
		h := httpx.Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			httpx.JSONError(w, http.StatusBadRequest, httpx.CodeInvalidParam, "bad", nil)
		}), httpx.RequestLog(logger))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/logs", nil))
		require.Contains(t, buf.String(), "level=WARN")
		require.Contains(t, buf.String(), "status=400")

		buf.Reset()
		h = httpx.Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			httpx.JSONError(w, http.StatusInternalServerError, httpx.CodeInternal, "boom", nil)
		}), httpx.RequestLog(logger))
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/api/v1/logs", nil))
		require.Contains(t, buf.String(), "level=ERROR")
	})

	t.Run("a written body without WriteHeader logs 200", func(t *testing.T) {
		var buf bytes.Buffer
		h := httpx.Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte("ok"))
		}), httpx.RequestLog(newCaptureLogger(&buf)))
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
		require.Contains(t, buf.String(), "status=200")
		require.Contains(t, buf.String(), "bytes=2")
	})

	t.Run("the request id is logged when present", func(t *testing.T) {
		var buf bytes.Buffer
		h := httpx.Chain(okHandler(), httpx.RequestID(), httpx.RequestLog(newCaptureLogger(&buf)))
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/api/v1/logs", nil)
		req.Header.Set(httpx.RequestIDHeader, "req-1234")
		h.ServeHTTP(rec, req)
		require.Contains(t, buf.String(), "request_id=req-1234")
	})

	t.Run("no query string means no query attribute", func(t *testing.T) {
		var buf bytes.Buffer
		h := httpx.Chain(okHandler(), httpx.RequestLog(newCaptureLogger(&buf)))
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/api/v1/logs", nil))
		require.NotContains(t, buf.String(), "query=")
	})

	t.Run("multiple tokens are all removed", func(t *testing.T) {
		var buf bytes.Buffer
		h := httpx.Chain(okHandler(), httpx.RequestLog(newCaptureLogger(&buf)))
		h.ServeHTTP(httptest.NewRecorder(),
			httptest.NewRequest(http.MethodGet, "/api/v1/logs?token=a&api_key=b&service=s", nil))
		line := buf.String()
		require.NotContains(t, line, "token=")
		require.NotContains(t, line, "api_key=")
		require.Contains(t, strings.ReplaceAll(line, " ", ""), "service=s")
	})
}
