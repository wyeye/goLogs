package httpapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/wyeye/goLogs/server/internal/platform/httpx"
	"github.com/wyeye/goLogs/server/internal/query/interfaces/queryparams"
)

// SSE wire format of docs/api.md §3.5 and web/mock/server.mjs.
const (
	// sseContentType is the Content-Type of a live-tail stream.
	sseContentType = "text/event-stream; charset=utf-8"
	// ssePreamble is the first thing written: an SSE comment plus the client
	// reconnect delay (the EventSource API honours `retry:`).
	ssePreamble = ": golog live tail\nretry: 3000\n\n"
)

// streamLogs implements GET /logs/stream (docs/api.md §3.5): a live tail over
// Server-Sent Events. Each event is `event: <log|heartbeat|lagged>` followed by
// a `data:` JSON payload; the stream is flushed after every event so operators
// see records immediately, and it is torn down (subscription released) as soon
// as the client disconnects.
func (h *Handler) streamLogs(w http.ResponseWriter, r *http.Request) {
	if h.deps.Tail == nil {
		h.writeError(w, r, &apiError{
			Status:  http.StatusServiceUnavailable,
			Code:    httpx.CodeBackendUnavailable,
			Message: "live tail is not available on this node",
		})
		return
	}
	if !httpx.SupportsFlush(w) {
		h.writeError(w, r, &apiError{
			Status:  http.StatusInternalServerError,
			Code:    httpx.CodeInternal,
			Message: "this HTTP transport does not support streaming",
		})
		return
	}
	q := r.URL.Query()
	services, aerr := queryparams.ParseServices(q, StreamServicesLimit)
	if aerr != nil {
		h.writeError(w, r, aerr)
		return
	}
	appID, aerr := queryparams.ParseAppID(q)
	if aerr != nil {
		h.writeError(w, r, aerr)
		return
	}
	if appID != 0 {
		appCtx, cancelApp := h.requestContext(r)
		var empty bool
		services, empty, aerr = h.resolveAppServices(appCtx, appID, services, StreamServicesLimit)
		cancelApp()
		if aerr != nil {
			h.writeError(w, r, aerr)
			return
		}
		if empty {
			h.writeError(w, r, invalidParam("app_id",
				"the application has no matching service to tail", nil))
			return
		}
	}
	if len(services) == 0 {
		h.writeError(w, r, invalidParam("service",
			"at least one service (or app_id) is required for live tail", nil))
		return
	}
	levelMin, aerr := queryparams.ParseLevel("level_min", q.Get("level_min"), 0)
	if aerr != nil {
		h.writeError(w, r, aerr)
		return
	}
	if !h.acquireStream() {
		// Refuse before subscribing: an unbounded number of streams would hold
		// Redis Pub/Sub subscriptions and watch-key renewals per node.
		w.Header().Set("Retry-After", "5")
		h.writeError(w, r, &apiError{
			Status:  http.StatusServiceUnavailable,
			Code:    CodeTooManyStreams,
			Message: "too many concurrent live tail streams on this node; retry later",
			Details: map[string]any{"max_streams": h.cfg.MaxStreams},
		})
		return
	}
	defer h.releaseStream()

	// The subscription is bound to the request context: a client disconnect
	// cancels it. Subscribe validates q/level too, so its errors can still be
	// reported as a normal HTTP error.
	events, cancel, err := h.deps.Tail.Subscribe(r.Context(), services, levelMin, strings.TrimSpace(q.Get("q")))
	if err != nil {
		h.writeError(w, r, h.mapError(err))
		return
	}
	defer cancel()

	header := w.Header()
	header.Set("Content-Type", sseContentType)
	header.Set("Cache-Control", "no-cache")
	header.Set("X-Accel-Buffering", "no")
	header.Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)
	rc := http.NewResponseController(w)
	// The handler owns the write deadline: every write+flush gets a fresh one,
	// so http.write_timeout cannot cut a healthy long-lived stream while a
	// stalled client still times out and releases its subscription.
	if err := h.writeStream(rc, w, ssePreamble); err != nil {
		h.logger().DebugContext(r.Context(), "query: live tail write failed", "error", err)
		return
	}

	h.logger().DebugContext(r.Context(), "query: live tail started", "services", services)
	defer func() {
		h.logger().DebugContext(r.Context(), "query: live tail closed", "services", services)
	}()
	for {
		select {
		case <-r.Context().Done():
			return
		case event, ok := <-events:
			if !ok {
				return
			}
			data, err := json.Marshal(event)
			if err != nil {
				// A malformed event must not kill an otherwise healthy stream.
				h.logger().WarnContext(r.Context(), "query: live tail event dropped",
					"kind", string(event.Kind), "error", err)
				continue
			}
			payload := fmt.Sprintf("event: %s\ndata: %s\n\n", event.Kind, data)
			if err := h.writeStream(rc, w, payload); err != nil {
				h.logger().DebugContext(r.Context(), "query: live tail write failed", "error", err)
				return
			}
		}
	}
}

// writeStream writes one SSE payload with a fresh write deadline and flushes it.
// The deadline is set before every write (preamble, events and heartbeats), so a
// peer that stops reading fails the write instead of blocking Flush forever.
func (h *Handler) writeStream(rc *http.ResponseController, w io.Writer, payload string) error {
	if err := rc.SetWriteDeadline(time.Now().Add(h.cfg.StreamWriteTimeout)); err != nil &&
		!errors.Is(err, http.ErrNotSupported) {
		return err
	}
	if _, err := io.WriteString(w, payload); err != nil {
		return err
	}
	return rc.Flush()
}

// acquireStream reserves one Live Tail slot. It reports false when the node
// already serves MaxStreams streams.
func (h *Handler) acquireStream() bool {
	limit := int64(h.cfg.MaxStreams)
	for {
		current := h.streams.Load()
		if current >= limit {
			return false
		}
		if h.streams.CompareAndSwap(current, current+1) {
			return true
		}
	}
}

// releaseStream returns one Live Tail slot.
func (h *Handler) releaseStream() { h.streams.Add(-1) }
