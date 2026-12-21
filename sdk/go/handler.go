package golog

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

// scratch is reused between Handler calls to avoid allocations.
type scratch struct {
	fields []field
}

var scratchPool = sync.Pool{New: func() any { return &scratch{} }}

// handler implements slog.Handler on top of a Client.
type handler struct {
	c      *Client
	prefix string
	attrs  []field
}

// Handler returns a slog.Handler that reports every record at or above
// Config.MinLevel to the goLogs Collector.
func (c *Client) Handler() slog.Handler { return &handler{c: c} }

// Enabled implements slog.Handler.
func (h *handler) Enabled(_ context.Context, level slog.Level) bool {
	c := h.c
	return c != nil && c.accepting() && level >= c.minLevel
}

// Handle implements slog.Handler. It never blocks on the network and never
// panics: a panic raised by a user supplied value (a slog.LogValuer, String(),
// error or MarshalJSON implementation) is swallowed here instead of escaping
// into the application (docs/sdk-design.md §1).
func (h *handler) Handle(ctx context.Context, r slog.Record) error {
	c := h.c
	var droppedMarker uint64
	defer func() {
		if recover() != nil {
			if c != nil {
				c.noteInternalError()
				if droppedMarker > 0 {
					c.restoreDroppedMarker(droppedMarker)
				}
			}
		}
	}()
	if c == nil || !c.accepting() || r.Level < c.minLevel {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ts := r.Time
	if ts.IsZero() {
		ts = time.Now()
	}
	rec := logRecord{
		tsUs:  ts.UnixMicro(),
		level: levelName(r.Level),
		msg:   truncateUTF8(r.Message, MaxMsgBytes),
	}
	if tc, ok := TraceContextFromContext(ctx); ok {
		rec.traceID = tc.TraceID
		rec.spanID = tc.SpanID
	}
	if h.captureCaller(r.Level) {
		rec.caller = callerFromPC(r.PC)
	}

	sc := scratchPool.Get().(*scratch)
	base := append(sc.fields[:0], h.attrs...)
	fs := base
	r.Attrs(func(a slog.Attr) bool {
		fs = appendResolvedAttr(fs, h.prefix, a)
		return true
	})
	fs, rec.err = splitErrorFields(fs, r.Level, r.PC)
	if r.Level >= slog.LevelWarn {
		if dropped := c.takeDroppedMarker(); dropped > 0 {
			droppedMarker = dropped
			fs = prependDroppedField(fs, dropped)
		}
	}
	rec.fields = finalizeFields(fs, c.maskKeys)
	queued := c.submitLog(&rec, r.Level)
	if droppedMarker > 0 {
		if queued {
			droppedMarker = 0
		} else {
			c.restoreDroppedMarker(droppedMarker)
			droppedMarker = 0
		}
	}
	sc.fields = base[:0]
	scratchPool.Put(sc)
	return nil
}

// prependDroppedField puts fields.dropped before user fields so the 64-field
// limit never discards the marker. A user supplied "dropped" field is skipped
// while a marker is attached.
func prependDroppedField(fs []field, dropped uint64) []field {
	out := make([]field, 0, len(fs)+1)
	out = append(out, field{key: "dropped", val: dropped})
	for _, f := range fs {
		if f.key == "dropped" {
			continue
		}
		out = append(out, f)
	}
	return out
}

// WithAttrs implements slog.Handler. Attributes are resolved once, so the
// returned handler is cheap to use. A panicking attribute value never yields a
// nil handler: the receiver (without the new attributes) is returned instead.
func (h *handler) WithAttrs(attrs []slog.Attr) (h2 slog.Handler) {
	if len(attrs) == 0 {
		return h
	}
	h2 = h
	defer func() {
		if recover() != nil {
			h2 = h
			if h.c != nil {
				h.c.noteInternalError()
			}
		}
	}()
	h3 := &handler{c: h.c, prefix: h.prefix}
	h3.attrs = make([]field, len(h.attrs), len(h.attrs)+len(attrs))
	copy(h3.attrs, h.attrs)
	for _, a := range attrs {
		h3.attrs = appendResolvedAttr(h3.attrs, h.prefix, a)
	}
	return h3
}

// WithGroup implements slog.Handler; nested groups become dotted keys.
func (h *handler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	h2 := &handler{c: h.c, prefix: joinKey(h.prefix, name), attrs: h.attrs}
	return h2
}

// captureCaller reports whether the caller should be captured for level.
func (h *handler) captureCaller(level slog.Level) bool {
	if h.c == nil {
		return false
	}
	switch h.c.cfg.CaptureCaller {
	case CallerAlways:
		return true
	case CallerNever:
		return false
	default:
		return level >= slog.LevelWarn
	}
}
