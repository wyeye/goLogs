package application

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/wyeye/goLogs/server/pkg/kernel"
	"github.com/wyeye/goLogs/server/pkg/textindex"
)

// TailMessage is one live-tail record published by a Collector on
// `golog:tail:{service}` (docs/architecture.md §3.1.1).
type TailMessage struct {
	// Service is the service the record belongs to (from the channel).
	Service string
	// Payload is the compact JSON of the record (ingestion tailRecord).
	Payload []byte
}

// TailSource is the live-tail Pub/Sub port (docs/api.md §3.5). The Redis
// implementation is RedisTail over platform/redisx.Tail; tests use a fake.
type TailSource interface {
	// Subscribe subscribes to the given services and returns the message
	// channel plus an idempotent close function.
	Subscribe(ctx context.Context, services []string) (<-chan TailMessage, func() error, error)
	// MarkWatched refreshes the collector's watch marker of a service.
	MarkWatched(ctx context.Context, service string, ttl time.Duration) error
}

// TailEventKind is the SSE event type of a live-tail event (docs/api.md §3.5).
type TailEventKind string

const (
	// TailEventLog carries one log record.
	TailEventLog TailEventKind = "log"
	// TailEventHeartbeat keeps the stream alive (every 15s).
	TailEventHeartbeat TailEventKind = "heartbeat"
	// TailEventLagged reports that a slow client lost Dropped events.
	TailEventLagged TailEventKind = "lagged"
)

// TailEvent is one event of a live-tail subscription. MarshalJSON returns the
// SSE `data` payload of the event: the log record, {"now_us":...} or
// {"dropped":...}.
type TailEvent struct {
	// Kind is "log", "heartbeat" or "lagged".
	Kind TailEventKind
	// Log is set when Kind == TailEventLog.
	Log *LogRecordDTO
	// NowUS is set when Kind == TailEventHeartbeat.
	NowUS int64
	// Dropped is set when Kind == TailEventLagged.
	Dropped int
}

// MarshalJSON encodes the SSE data payload of the event.
func (e TailEvent) MarshalJSON() ([]byte, error) {
	switch e.Kind {
	case TailEventLog:
		if e.Log == nil {
			return []byte("null"), nil
		}
		return json.Marshal(e.Log)
	case TailEventHeartbeat:
		return json.Marshal(struct {
			NowUS int64 `json:"now_us"`
		}{NowUS: e.NowUS})
	case TailEventLagged:
		return json.Marshal(struct {
			Dropped int `json:"dropped"`
		}{Dropped: e.Dropped})
	}
	return nil, fmt.Errorf("query: unknown tail event kind %q", e.Kind)
}

// tailPayload is the compact record published by the Collector
// (ingestion/application.tailRecord).
type tailPayload struct {
	ID       string         `json:"id"`
	TsUS     int64          `json:"ts_us"`
	Level    string         `json:"level"`
	Service  string         `json:"service"`
	Instance string         `json:"instance"`
	TraceID  string         `json:"trace_id"`
	SpanID   string         `json:"span_id"`
	Msg      string         `json:"msg"`
	Fields   map[string]any `json:"fields"`
	Error    *LogErrorDTO   `json:"error"`
}

// TailService implements GET /logs/stream (docs/api.md §3.5): it subscribes to
// the services' Pub/Sub channels, filters by level and keywords, keeps the
// collector watch markers alive and applies the slow-consumer policy.
type TailService struct {
	source     TailSource
	clock      kernel.Clock
	logger     *slog.Logger
	buffer     int
	watchTTL   time.Duration
	watchRenew time.Duration
	heartbeat  time.Duration
	newTicker  func(time.Duration) Ticker
}

// NewTailService returns the live-tail use-case service.
func NewTailService(cfg Config) (*TailService, error) {
	if cfg.TailSource == nil {
		return nil, errors.New("query: nil TailSource")
	}
	if err := cfg.validateTimings(); err != nil {
		return nil, err
	}
	cfg = cfg.withDefaults()
	return &TailService{
		source:     cfg.TailSource,
		clock:      cfg.Clock,
		logger:     cfg.Logger,
		buffer:     cfg.TailBuffer,
		watchTTL:   cfg.WatchTTL,
		watchRenew: cfg.WatchRenewInterval,
		heartbeat:  cfg.HeartbeatInterval,
		newTicker:  cfg.NewTicker,
	}, nil
}

// Subscribe starts a live-tail subscription. The returned channel is closed
// after cancel (or when the parent context ends); cancel is idempotent and
// releases the Pub/Sub subscription.
//
// services must contain 1..MaxTailServices non-empty names; levelMin 0 means
// INFO (the documented default); q supports the docs/api.md §3.2 grammar except
// contains:.
func (s *TailService) Subscribe(ctx context.Context, services []string, levelMin kernel.Level, q string) (<-chan TailEvent, func(), error) {
	names, err := normalizeTailServices(services)
	if err != nil {
		return nil, nil, err
	}
	if levelMin == 0 {
		levelMin = kernel.LevelInfo
	}
	if !levelMin.Valid() {
		return nil, nil, fmt.Errorf("%w: invalid level_min %d", ErrInvalidRequest, uint8(levelMin))
	}
	var keywords *textindex.KeywordQuery
	if strings.TrimSpace(q) != "" {
		kq, err := textindex.ParseKeywords(q)
		if err != nil {
			return nil, nil, fmt.Errorf("%w: invalid q %q: %v", ErrInvalidRequest, q, err)
		}
		if kq.HasContains() {
			return nil, nil, fmt.Errorf("%w: contains: is not supported in live tail", ErrInvalidRequest)
		}
		keywords = kq
	}

	subCtx, cancelSub := context.WithCancel(ctx)
	messages, closeSource, err := s.source.Subscribe(subCtx, names)
	if err != nil {
		cancelSub()
		return nil, nil, backendError("subscribe live tail", err)
	}
	for _, name := range names {
		if err := s.source.MarkWatched(subCtx, name, s.watchTTL); err != nil {
			s.logger.WarnContext(ctx, "query: live tail watch marker failed", "service", name, "error", err)
		}
	}

	out := make(chan TailEvent, s.buffer)
	done := make(chan struct{})
	var once sync.Once
	cancel := func() {
		once.Do(func() {
			close(done)
			cancelSub()
			if err := closeSource(); err != nil {
				s.logger.DebugContext(context.Background(), "query: close live tail subscription", "error", err)
			}
		})
	}

	watchTicker := s.newTicker(s.watchRenew)
	heartbeatTicker := s.newTicker(s.heartbeat)
	go s.loop(ctx, out, done, messages, names, levelMin, keywords, watchTicker, heartbeatTicker)
	return out, cancel, nil
}

// loop forwards messages, heartbeats and watch renewals until the subscription
// is cancelled. It owns the output channel and closes it on exit.
func (s *TailService) loop(parent context.Context, out chan TailEvent, done <-chan struct{}, messages <-chan TailMessage, services []string, levelMin kernel.Level, keywords *textindex.KeywordQuery, watchTicker, heartbeatTicker Ticker) {
	defer close(out)
	defer watchTicker.Stop()
	defer heartbeatTicker.Stop()

	// dropped counts log events lost to a slow consumer; it is reported in the
	// next lagged event.
	dropped := 0

	for {
		select {
		case <-done:
			return
		case <-parent.Done():
			return
		case <-watchTicker.Chan():
			for _, name := range services {
				if err := s.source.MarkWatched(parent, name, s.watchTTL); err != nil {
					s.logger.DebugContext(parent, "query: live tail watch renewal failed", "service", name, "error", err)
				}
			}
		case <-heartbeatTicker.Chan():
			pushTailEvent(out, TailEvent{Kind: TailEventHeartbeat, NowUS: s.clock.Now().UnixMicro()}, &dropped)
		case msg, ok := <-messages:
			if !ok {
				return
			}
			rec, err := decodeTailRecord(msg)
			if err != nil {
				s.logger.Debug("query: live tail payload dropped", "service", msg.Service, "error", err)
				continue
			}
			if rec == nil || parseLevelOrZero(rec.Level) < levelMin {
				continue
			}
			if keywords != nil {
				errorType, errorMessage := "", ""
				if rec.Error != nil {
					errorType, errorMessage = rec.Error.Type, rec.Error.Message
				}
				if !keywords.Match(rec.Msg, errorType, errorMessage) {
					continue
				}
			}
			row := *rec
			pushTailEvent(out, TailEvent{Kind: TailEventLog, Log: &row}, &dropped)
		}
	}
}

// pushTailEvent delivers ev to the bounded output channel with the live-tail
// slow-consumer policy. Heartbeats are skipped (not queued, never evicting a
// log) when the buffer is full. Evicting a log event counts one drop; evicting
// a pending lagged frame folds its own Dropped count back into the pending
// counter, so drop accounting survives eviction.
func pushTailEvent(out chan TailEvent, ev TailEvent, dropped *int) {
	if ev.Kind == TailEventHeartbeat {
		select {
		case out <- ev:
		default:
		}
		return
	}

	// Report pending drops first, so a slow client learns about them as soon as
	// there is room for a lagged frame.
	for *dropped > 0 {
		for len(out) == cap(out) {
			*dropped += evictedDrops(<-out)
		}
		out <- TailEvent{Kind: TailEventLagged, Dropped: *dropped}
		*dropped = 0
	}

	// Then make room for ev itself. The counter may grow while evicting; it is
	// reported by the next push (the buffer has a positive capacity, so ev fits).
	for len(out) == cap(out) {
		*dropped += evictedDrops(<-out)
	}
	out <- ev
}

// evictedDrops returns how many log events an evicted buffer entry represents.
// Heartbeats and unknown kinds count zero.
func evictedDrops(ev TailEvent) int {
	switch ev.Kind {
	case TailEventLog:
		return 1
	case TailEventLagged:
		return ev.Dropped
	default:
		return 0
	}
}

// parseLevelOrZero parses an already normalized level name; unknown names are
// treated as 0 so they never pass a level filter.
func parseLevelOrZero(name string) kernel.Level {
	l, ok := kernel.ParseLevel(name)
	if !ok {
		return 0
	}
	return l
}

// normalizeTailServices trims and validates the service list of a stream.
func normalizeTailServices(services []string) ([]string, error) {
	seen := make(map[string]struct{}, len(services))
	out := make([]string, 0, len(services))
	for _, raw := range services {
		name := strings.TrimSpace(raw)
		if name == "" {
			continue
		}
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		out = append(out, name)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%w: at least one service is required for live tail", ErrInvalidRequest)
	}
	if len(out) > MaxTailServices {
		return nil, fmt.Errorf("%w: at most %d services are allowed for live tail", ErrInvalidRequest, MaxTailServices)
	}
	return out, nil
}

// decodeTailRecord decodes one published compact record into a DTO.
func decodeTailRecord(msg TailMessage) (*LogRecordDTO, error) {
	var payload tailPayload
	if err := json.Unmarshal(msg.Payload, &payload); err != nil {
		return nil, fmt.Errorf("invalid payload: %w", err)
	}
	if payload.ID == "" {
		return nil, errors.New("missing id")
	}
	service := payload.Service
	if service == "" {
		service = msg.Service
	}
	return &LogRecordDTO{
		ID:       payload.ID,
		TsUS:     payload.TsUS,
		Level:    strings.ToUpper(payload.Level),
		Service:  service,
		Instance: payload.Instance,
		TraceID:  payload.TraceID,
		SpanID:   payload.SpanID,
		Msg:      payload.Msg,
		Fields:   payload.Fields,
		Error:    payload.Error,
		Flags:    kernel.Flags(0),
	}, nil
}
