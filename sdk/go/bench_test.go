package golog

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// benchClient returns a client whose sender never interferes with the
// benchmark: a huge queue, a very long flush interval and a large batch size.
func benchClient(b *testing.B) *Client {
	b.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))
	c, err := newClient(Config{
		Endpoint:        srv.URL,
		APIKey:          "gl_bench",
		Service:         "bench-svc",
		Instance:        "bench",
		FlushInterval:   time.Hour,
		BatchMaxRecords: 5000,
		QueueSize:       1000000,
		Logger:          discardLogger(),
	}, testHooks())
	if err != nil {
		b.Fatalf("newClient: %v", err)
	}
	b.Cleanup(func() { c.Close(time.Second) })
	b.Cleanup(srv.Close)
	return c
}

// BenchmarkHandlerInfo measures the hot path: one INFO record with one string
// attribute, both accepted by the queue.
func BenchmarkHandlerInfo(b *testing.B) {
	c := benchClient(b)
	logger := slog.New(c.Handler())
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		logger.Info("hello", "k", "v")
	}
}

// BenchmarkHandlerInfoContext measures the same path with a trace context.
func BenchmarkHandlerInfoContext(b *testing.B) {
	c := benchClient(b)
	logger := slog.New(c.Handler())
	ctx, span := c.StartSpan(context.Background(), "bench")
	defer span.End()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		logger.InfoContext(ctx, "hello", "k", "v")
	}
}

// BenchmarkHandlerWithAttrs measures a logger with pre-resolved attributes and
// a group.
func BenchmarkHandlerWithAttrs(b *testing.B) {
	c := benchClient(b)
	logger := slog.New(c.Handler()).With("service", "bench", "instance", "i-1").WithGroup("http")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		logger.Info("request", "method", "GET", "status", 200, "latency_ms", 12.5)
	}
}

// BenchmarkHandlerError measures the expensive path (ERROR captures a stack).
func BenchmarkHandlerError(b *testing.B) {
	c := benchClient(b)
	logger := slog.New(c.Handler())
	err := errors.New("boom")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		logger.Error("failed", "err", err)
	}
}

// BenchmarkTraceparentParse measures the strict W3C parser.
func BenchmarkTraceparentParse(b *testing.B) {
	const header = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, ok := ParseTraceparent(header); !ok {
			b.Fatal("parse failed")
		}
	}
}
