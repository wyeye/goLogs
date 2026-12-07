package buffer

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

// DefaultTrimInterval is how often the Trimmer removes acknowledged entries
// (docs/architecture.md §3.1: "entries acknowledged by every group are trimmed
// away"; docs/operations.md documents the sizing rule for
// ingest.max_partition_len / buffer.max_len_approx).
const DefaultTrimInterval = 60 * time.Second

// TrimMetrics receives the Trimmer's counters. All methods must be cheap and
// goroutine-safe; a nil value disables the instrumentation.
type TrimMetrics interface {
	// Trimmed counts a successful trim cycle.
	Trimmed()
	// TrimFailed counts a failed trim cycle (Redis error).
	TrimFailed()
	// HardTrimmed reports entries removed by the emergency hard cap and, of
	// those, the ones still pending for some consumer group.
	HardTrimmed(dropped, unacked int64)
}

// TrimmerConfig configures a Trimmer.
type TrimmerConfig struct {
	// Groups are the consumer groups whose acknowledgement floor bounds the
	// trimming (default: the buffer's own configured groups, i.e. chunker +
	// indexer). They are assigned to streams by the buffer: with hot split
	// (Config.HotSplit) enabled the full stream is trimmed by the groups that read
	// it (chunker) and the hot stream by the indexer group, so neither consumer
	// can pin the other stream.
	Groups []string
	// Interval is the trim period (default DefaultTrimInterval).
	Interval time.Duration
	// HardCap is the emergency maximum number of entries per stream (<= 0
	// disables it; the hot stream of a hot-split buffer uses
	// Config.HotMaxLenApprox when that is set). The regular trim is bounded by the groups' pending entries,
	// which can pin a stream forever when a consumer is stuck or a group was
	// removed; the hard cap keeps Redis from filling up in that case. Every
	// entry it drops that a group still needs is counted and logged as ERROR.
	HardCap int64
	// Logger receives trim warnings/errors; optional.
	Logger *slog.Logger
	// Metrics receives the trimmer counters; optional.
	Metrics TrimMetrics
}

// Trimmer removes buffer entries that every consumer group has acknowledged and
// enforces the emergency hard cap (R1-001, R1-012).
//
// It is safe to run in several processes at once (XTRIM MINID and XTRIM MAXLEN
// are idempotent), so it runs as an ordinary supervised loop in every process
// that owns the DurableBuffer; no lease is needed.
type Trimmer struct {
	buf Buffer
	cfg TrimmerConfig
	log *slog.Logger
}

// NewTrimmer returns a Trimmer over buf.
func NewTrimmer(buf Buffer, cfg TrimmerConfig) (*Trimmer, error) {
	if buf == nil {
		return nil, errors.New("buffer: nil buffer in trimmer")
	}
	if cfg.Interval <= 0 {
		cfg.Interval = DefaultTrimInterval
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Trimmer{buf: buf, cfg: cfg, log: cfg.Logger}, nil
}

// Interval returns the configured trim period.
func (t *Trimmer) Interval() time.Duration { return t.cfg.Interval }

// TrimOnce runs one trim cycle: the ack-floor trim first (it never removes
// entries a group still needs), then the hard cap when configured.
func (t *Trimmer) TrimOnce(ctx context.Context) error {
	if err := t.buf.Trim(ctx, t.cfg.Groups...); err != nil {
		if t.cfg.Metrics != nil {
			t.cfg.Metrics.TrimFailed()
		}
		return err
	}
	if t.cfg.Metrics != nil {
		t.cfg.Metrics.Trimmed()
	}
	if t.cfg.HardCap <= 0 {
		return nil
	}
	dropped, unacked, err := t.buf.TrimHard(ctx, t.cfg.HardCap)
	if err != nil {
		if t.cfg.Metrics != nil {
			t.cfg.Metrics.TrimFailed()
		}
		return err
	}
	// A concurrent producer can make a naive length delta negative; treating
	// non-positive counts as "nothing removed" keeps the counters and logs sane
	// (and the prometheus counter from panicking, CR-04).
	if dropped <= 0 {
		return nil
	}
	if unacked < 0 {
		unacked = 0
	}
	if t.cfg.Metrics != nil {
		t.cfg.Metrics.HardTrimmed(dropped, unacked)
	}
	if unacked > 0 {
		t.log.Error("buffer hard cap (buffer.max_len_approx) dropped entries that a consumer group had not acknowledged",
			"dropped", dropped, "unacked", unacked, "cap", t.cfg.HardCap,
			"hint", "a consumer is stuck or a group was removed; raise buffer.max_len_approx or fix the consumer")
		return nil
	}
	t.log.Warn("buffer hard cap trimmed unread entries", "dropped", dropped, "cap", t.cfg.HardCap)
	return nil
}

// Run trims every Interval until ctx is cancelled. Trim errors are logged and
// never fatal: an unavailable Redis is reported by the readiness probe and the
// collectors' 503s, a trimmer must not take the process down.
func (t *Trimmer) Run(ctx context.Context) error {
	ticker := time.NewTicker(t.cfg.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := t.TrimOnce(ctx); err != nil && ctx.Err() == nil {
				t.log.Warn("buffer trim failed", "err", err)
			}
		}
	}
}
