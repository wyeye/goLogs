package golog

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"
)

// panicky is a user supplied value whose methods panic; it must never make the
// SDK break the application (docs/sdk-design.md §1: the SDK never raises).
type panicky struct{}

func (panicky) String() string               { panic("stringer") }
func (panicky) MarshalJSON() ([]byte, error) { panic("marshaler") }
func (panicky) LogValue() slog.Value         { panic("valuer") }
func (panicky) Error() string                { panic("error") }
func (panicky) Format(s fmtState, verb rune) {}

// fmtState mirrors fmt.State, so panicky implements fmt.Formatter without
// importing fmt (the SDK must not depend on anything but the stdlib, which fmt
// is, but keeping the test free of it documents the intent).
type fmtState interface {
	Write([]byte) (int, error)
	Width() (wid int, ok bool)
	Precision() (prec int, ok bool)
	Flag(c int) bool
}

func TestHandlerSwallowsPanickingAttributes(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	logger := slog.New(c.Handler())

	// Neither the attribute resolution nor a user LogValuer/Formatter may panic
	// into the caller.
	logger.Info("panicking attr", "bad", panicky{})
	logger.With("bad", panicky{}).Info("panicking WithAttrs")
	slog.New(c.Handler().WithAttrs([]slog.Attr{{Key: "bad", Value: slog.AnyValue(panicky{})}})).
		Info("panicking preset attr")
	logger.Error("panicking error", "err", panickyError{})

	// The client is still usable afterwards.
	logger.Info("still alive")
	if err := c.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	_, _ = flushAll(t, c, fc)
	var msgs []string
	for _, r := range fc.requests() {
		if r.path == logsPath {
			for _, record := range r.logs(t) {
				msgs = append(msgs, record["msg"].(string))
			}
		}
	}
	if len(msgs) == 0 {
		t.Fatal("no records reported at all; the handler must stay usable")
	}
	found := false
	for _, msg := range msgs {
		if msg == "still alive" {
			found = true
		}
	}
	if !found {
		t.Fatalf("the record after the panic was lost: %v", msgs)
	}
}

// panickyError is an error whose Error() panics.
type panickyError struct{}

func (panickyError) Error() string { panic("error()") }

func TestSpanSwallowsPanickingValues(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	ctx, span := c.StartSpan(nil, "robust")
	_ = ctx

	span.SetAttr("bad", panicky{})
	span.SetAttr("fine", "value")
	span.RecordError(panickyError{})
	span.End()
	// End is idempotent and must stay a no-op even for panicking values.
	span.End()

	_, spans := flushAll(t, c, fc)
	if len(spans) != 1 {
		t.Fatalf("got %d spans, want 1", len(spans))
	}
	attrs, _ := spans[0]["attrs"].(map[string]any)
	if attrs["fine"] != "value" {
		t.Errorf("attrs = %v", attrs)
	}
}

// TestClientNeverPanicsOnUserValues exercises the log path end to end without a
// collector: a broken endpoint must not leak a panic into the application.
func TestClientNeverPanicsOnUserValues(t *testing.T) {
	c, err := New(Config{
		Endpoint:      "http://127.0.0.1:1",
		APIKey:        "k",
		Service:       "robust-svc",
		Instance:      "i",
		FlushInterval: 10_000_000, // 10ms
		Logger:        discardLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = c.Close(0) }()

	logger := slog.New(c.Handler())
	logger.Warn("bad value", "v", panicky{}, "err", errors.New("plain"))
	_, span := c.StartSpan(context.Background(), "op")
	span.SetAttr("v", panicky{})
	span.End()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	// The endpoint is unreachable: Flush gives up after the timeout instead of
	// blocking the application, and no error reaches the caller's log path.
	_ = c.Flush(ctx)
}
