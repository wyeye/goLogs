package application

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/pkg/kernel"
)

type tailFixture struct {
	svc     *TailService
	source  *fakeTailSource
	clock   *kernel.FakeClock
	tickers *fakeTickers
}

func newTailFixture(t *testing.T, mod func(*Config)) *tailFixture {
	t.Helper()
	clock := kernel.NewFakeClock(appNow)
	source := newFakeTailSource()
	tickers := newFakeTickers()
	cfg := DefaultConfig()
	cfg.TailSource = source
	cfg.Clock = clock
	cfg.NewTicker = tickers.new
	if mod != nil {
		mod(&cfg)
	}
	svc, err := NewTailService(cfg)
	require.NoError(t, err)
	return &tailFixture{svc: svc, source: source, clock: clock, tickers: tickers}
}

// tailJSON builds a collector live-tail payload.
func tailJSON(t *testing.T, id, level, service, msg string, errInfo *LogErrorDTO) string {
	t.Helper()
	payload := map[string]any{
		"id":       id,
		"ts_us":    appNow.UnixMicro(),
		"level":    level,
		"service":  service,
		"instance": "pod-1",
		"msg":      msg,
	}
	if errInfo != nil {
		payload["error"] = errInfo
	}
	b, err := json.Marshal(payload)
	require.NoError(t, err)
	return string(b)
}

func readTailEvent(t *testing.T, ch <-chan TailEvent) TailEvent {
	t.Helper()
	select {
	case ev, ok := <-ch:
		require.True(t, ok, "tail channel closed unexpectedly")
		return ev
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting for a tail event")
		return TailEvent{}
	}
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s", what)
}

func TestTailSubscribeValidation(t *testing.T) {
	f := newTailFixture(t, nil)
	ctx := context.Background()

	tests := []struct {
		name     string
		services []string
		levelMin kernel.Level
		q        string
	}{
		{name: "no service", services: nil, levelMin: kernel.LevelInfo},
		{name: "empty services", services: []string{" ", ""}, levelMin: kernel.LevelInfo},
		{name: "invalid level", services: []string{"a"}, levelMin: kernel.Level(7)},
		{name: "invalid q", services: []string{"a"}, levelMin: kernel.LevelInfo, q: `"unterminated`},
		{name: "contains not supported", services: []string{"a"}, levelMin: kernel.LevelInfo, q: "contains:timeout"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := f.svc.Subscribe(ctx, tc.services, tc.levelMin, tc.q)
			require.ErrorIs(t, err, ErrInvalidRequest)
		})
	}

	// The maximum number of watched services is accepted...
	many := make([]string, MaxTailServices)
	for i := range many {
		many[i] = fmt.Sprintf("svc-%d", i)
	}
	_, cancel, err := f.svc.Subscribe(ctx, many, kernel.LevelInfo, "")
	require.NoError(t, err)
	require.Equal(t, many, f.source.subscribed)
	cancel()

	// ...and one more is rejected.
	tooMany := append(append([]string(nil), many...), "svc-over-limit")
	_, _, err = f.svc.Subscribe(ctx, tooMany, kernel.LevelInfo, "")
	require.ErrorIs(t, err, ErrInvalidRequest)

	// Subscribe failures of the source are reported.
	f.source.subErr = errors.New("redis down")
	_, _, err = f.svc.Subscribe(ctx, []string{"a"}, kernel.LevelInfo, "")
	require.Error(t, err)
	require.Contains(t, err.Error(), "subscribe live tail")
}

func TestTailFiltersHeartbeatAndRenewal(t *testing.T) {
	f := newTailFixture(t, nil)
	ctx, cancelCtx := context.WithCancel(context.Background())
	defer cancelCtx()

	events, cancel, err := f.svc.Subscribe(ctx, []string{"svc", "svc", " other-svc "}, kernel.LevelInfo, "timeout")
	require.NoError(t, err)
	defer cancel()

	f.source.mu.Lock()
	require.Equal(t, []string{"svc", "other-svc"}, f.source.subscribed)
	f.source.mu.Unlock()
	require.Equal(t, 1, f.source.markCount("svc"))
	require.Equal(t, 1, f.source.markCount("other-svc"))

	// A malformed payload is skipped.
	f.source.push("svc", "not json")
	// Filtered: level too low.
	f.source.push("svc", tailJSON(t, "id-debug", "DEBUG", "svc", "timeout", nil))
	// Filtered: keyword miss.
	f.source.push("svc", tailJSON(t, "id-plain", "INFO", "svc", "all good", nil))
	// Kept: keyword in msg.
	f.source.push("svc", tailJSON(t, "id-msg", "INFO", "svc", "query timeout after 3s", nil))
	// Kept: keyword in error.message.
	f.source.push("svc", tailJSON(t, "id-err", "ERROR", "svc", "boom", &LogErrorDTO{Type: "TimeoutError", Message: "upstream timeout"}))

	first := readTailEvent(t, events)
	require.Equal(t, TailEventLog, first.Kind)
	require.NotNil(t, first.Log)
	require.Equal(t, "id-msg", first.Log.ID)
	require.Equal(t, "svc", first.Log.Service)
	require.Equal(t, "pod-1", first.Log.Instance)
	require.Equal(t, "INFO", first.Log.Level)

	second := readTailEvent(t, events)
	require.Equal(t, TailEventLog, second.Kind)
	require.Equal(t, "id-err", second.Log.ID)
	require.NotNil(t, second.Log.Error)
	require.Equal(t, "upstream timeout", second.Log.Error.Message)

	// Heartbeat events carry the clock time.
	f.tickers.ticker(DefaultHeartbeatInterval).tick(appNow)
	var heartbeat TailEvent
	for heartbeat.Kind != TailEventHeartbeat {
		heartbeat = readTailEvent(t, events)
	}
	require.Equal(t, appNow.UnixMicro(), heartbeat.NowUS)

	// Watch markers are renewed every WatchRenewInterval.
	f.tickers.ticker(DefaultWatchRenewInterval).tick(appNow)
	waitUntil(t, "the watch marker renewal", func() bool {
		return f.source.markCount("svc") >= 2 && f.source.markCount("other-svc") >= 2
	})

	// cancel is idempotent and closes the stream exactly once.
	cancel()
	cancel()
	waitUntil(t, "the source subscription to close", func() bool { return f.source.closeCount() == 1 })
	deadline := time.After(3 * time.Second)
	for {
		select {
		case _, ok := <-events:
			if !ok {
				return
			}
		case <-deadline:
			t.Fatal("tail channel was not closed after cancel")
		}
	}
}

func TestTailLaggedSlowConsumer(t *testing.T) {
	f := newTailFixture(t, func(cfg *Config) { cfg.TailBuffer = 2 })
	events, cancel, err := f.svc.Subscribe(context.Background(), []string{"svc"}, kernel.LevelInfo, "")
	require.NoError(t, err)
	defer cancel()

	for i := 0; i < 5; i++ {
		f.source.push("svc", tailJSON(t, fmt.Sprintf("id-%d", i), "INFO", "svc", "message", nil))
	}

	// Act as a slow consumer: do not read until the producer has consumed all
	// published messages and the bounded buffer is full.
	waitUntil(t, "the bounded buffer to fill", func() bool {
		return len(f.source.messages) == 0 && len(events) == 2
	})
	time.Sleep(20 * time.Millisecond)

	var (
		sawLog    bool
		sawLagged bool
		dropped   int
	)
	for len(events) > 0 {
		ev := <-events
		switch ev.Kind {
		case TailEventLog:
			sawLog = true
		case TailEventLagged:
			sawLagged = true
			dropped += ev.Dropped
		}
	}
	require.True(t, sawLog, "some log events must be delivered")
	require.True(t, sawLagged, "the slow-consumer policy must emit a lagged event")
	require.Positive(t, dropped)
}

func TestTailContextCancel(t *testing.T) {
	f := newTailFixture(t, nil)
	ctx, cancelCtx := context.WithCancel(context.Background())
	events, cancel, err := f.svc.Subscribe(ctx, []string{"svc"}, kernel.LevelInfo, "")
	require.NoError(t, err)
	defer cancel()
	cancelCtx()

	deadline := time.After(3 * time.Second)
	for {
		select {
		case _, ok := <-events:
			if !ok {
				return
			}
		case <-deadline:
			t.Fatal("tail channel was not closed after the context was cancelled")
		}
	}
}

func TestTailPushHeartbeatDoesNotEvictLogs(t *testing.T) {
	out := make(chan TailEvent, 1)
	logEvent := TailEvent{Kind: TailEventLog, Log: &LogRecordDTO{ID: "keep"}}
	out <- logEvent
	dropped := 0

	pushTailEvent(out, TailEvent{Kind: TailEventHeartbeat, NowUS: 42}, &dropped)

	require.Len(t, out, 1, "a full buffer must skip the heartbeat instead of evicting a log")
	require.Zero(t, dropped, "a skipped heartbeat is not a dropped log")
	ev := <-out
	require.Equal(t, logEvent.Log.ID, ev.Log.ID)

	// With room the heartbeat is delivered normally.
	pushTailEvent(out, TailEvent{Kind: TailEventHeartbeat, NowUS: 42}, &dropped)
	require.Len(t, out, 1)
	require.Equal(t, TailEventHeartbeat, (<-out).Kind)
}

func TestTailPushEvictionAccounting(t *testing.T) {
	// A full buffer drops its oldest entry. Logs count one drop each; a
	// heartbeat counts none.
	out := make(chan TailEvent, 2)
	out <- TailEvent{Kind: TailEventHeartbeat, NowUS: 1}
	out <- TailEvent{Kind: TailEventLog, Log: &LogRecordDTO{ID: "oldest-log"}}
	dropped := 0

	pushTailEvent(out, TailEvent{Kind: TailEventLog, Log: &LogRecordDTO{ID: "new-log"}}, &dropped)
	require.Zero(t, dropped, "evicting the heartbeat must not count a dropped log")
	require.Equal(t, "oldest-log", (<-out).Log.ID)
	require.Equal(t, "new-log", (<-out).Log.ID)

	// An evicted lagged frame folds its own Dropped into the pending counter
	// instead of being lost or miscounted as one log.
	out = make(chan TailEvent, 2)
	out <- TailEvent{Kind: TailEventLagged, Dropped: 5}
	out <- TailEvent{Kind: TailEventLog, Log: &LogRecordDTO{ID: "log-1"}}
	dropped = 0
	pushTailEvent(out, TailEvent{Kind: TailEventLog, Log: &LogRecordDTO{ID: "log-2"}}, &dropped)
	require.Equal(t, 5, dropped, "the evicted lagged count is folded back")

	// The next log reports the folded drops in a fresh lagged frame.
	pushTailEvent(out, TailEvent{Kind: TailEventLog, Log: &LogRecordDTO{ID: "log-3"}}, &dropped)
	first := <-out
	require.Equal(t, TailEventLagged, first.Kind)
	require.Equal(t, 6, first.Dropped, "5 folded + the evicted log-1")
	require.Equal(t, "log-3", (<-out).Log.ID)
}

func TestTailLaggedFrameEvictionFoldsDrops(t *testing.T) {
	// End-to-end through the loop: a lagged frame that is itself evicted must
	// not lose its Dropped count. The buffer of 2 keeps at most one lagged frame
	// plus one log.
	f := newTailFixture(t, func(cfg *Config) { cfg.TailBuffer = 2 })
	events, cancel, err := f.svc.Subscribe(context.Background(), []string{"svc"}, kernel.LevelInfo, "")
	require.NoError(t, err)
	defer cancel()

	for i := 0; i < 8; i++ {
		f.source.push("svc", tailJSON(t, fmt.Sprintf("id-%d", i), "INFO", "svc", "message", nil))
	}
	waitUntil(t, "the bounded buffer to fill", func() bool {
		return len(f.source.messages) == 0 && len(events) == 2
	})

	// Keep the producer busy until the loop has flushed the pending counter, so
	// every lagged frame in the buffer can be inspected.
	f.source.push("svc", tailJSON(t, "id-final", "INFO", "svc", "message", nil))
	waitUntil(t, "the final event", func() bool { return len(events) == 2 })

	dropped := 0
	for len(events) > 0 {
		ev := <-events
		if ev.Kind == TailEventLagged {
			require.Positive(t, ev.Dropped)
			dropped += ev.Dropped
		}
	}
	require.Positive(t, dropped)
}

func TestTailEventJSON(t *testing.T) {
	logEvent := TailEvent{Kind: TailEventLog, Log: &LogRecordDTO{ID: "1", TsUS: 2, Level: "INFO", Service: "svc", Msg: "hi", Flags: kernel.Flags(0)}}
	b, err := json.Marshal(logEvent)
	require.NoError(t, err)
	require.JSONEq(t, `{"id":"1","ts_us":2,"level":"INFO","service":"svc","instance":"","trace_id":"","span_id":"","msg":"hi","error":null,"flags":{}}`, string(b))

	b, err = json.Marshal(TailEvent{Kind: TailEventHeartbeat, NowUS: 42})
	require.NoError(t, err)
	require.JSONEq(t, `{"now_us":42}`, string(b))

	b, err = json.Marshal(TailEvent{Kind: TailEventLagged, Dropped: 3})
	require.NoError(t, err)
	require.JSONEq(t, `{"dropped":3}`, string(b))

	_, err = json.Marshal(TailEvent{Kind: "bogus"})
	require.Error(t, err)
}
