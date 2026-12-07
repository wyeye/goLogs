// Package eventbus is the in-process control-plane event bus (docs/architecture.md
// §2.1). It carries state-change notifications such as ChunkCommitted or
// QuotaExceeded between components of one golog-server process; log and span data
// never travel through it (that is the DurableBuffer's job).
package eventbus

import (
	"context"
	"log/slog"
	"runtime/debug"
	"sync"
)

// Event is anything publishable on the bus. Topic groups related events; a
// conventional implementation returns a constant string.
type Event interface {
	Topic() string
}

// Handler consumes one event. Handlers are invoked synchronously on the
// goroutine that calls Publish, so they must not block: offload slow work to a
// queue or a goroutine. Handlers must not panic (a panic is recovered and
// logged, other subscribers still run).
type Handler func(ctx context.Context, e Event)

// Bus publishes events to in-process subscribers.
type Bus interface {
	// Publish delivers e to every subscriber of e.Topic() in subscription
	// order. It returns once all handlers ran.
	Publish(ctx context.Context, e Event)
	// Subscribe registers h for topic. The returned func removes the
	// subscription; it is idempotent and safe to call from a handler.
	Subscribe(topic string, h Handler) (unsubscribe func())
}

// inProc is the synchronous in-process Bus implementation.
type inProc struct {
	logger *slog.Logger

	mu   sync.RWMutex
	subs map[string][]*subscription
}

// subscription is one registered handler. removed guards against delivering to
// a handler that already unsubscribed while Publish was running.
type subscription struct {
	h       Handler
	removed bool
}

// NewInProc returns a Bus that invokes every handler synchronously on the
// publishing goroutine, in subscription order. Handler panics are recovered and
// logged with logger (nil means slog.Default()) so one broken subscriber cannot
// break the publisher or its peers.
//
// Publish snapshots the subscriber list under a read lock and calls handlers
// without holding any lock, so handlers may Publish or unsubscribe freely. A
// handler that is unsubscribed during Publish may or may not see the in-flight
// event.
func NewInProc(logger *slog.Logger) Bus {
	if logger == nil {
		logger = slog.Default()
	}
	return &inProc{logger: logger, subs: make(map[string][]*subscription)}
}

// Publish implements Bus.
func (b *inProc) Publish(ctx context.Context, e Event) {
	if e == nil {
		return
	}
	topic := e.Topic()
	if ctx == nil {
		ctx = context.Background()
	}

	b.mu.RLock()
	subs := make([]*subscription, len(b.subs[topic]))
	copy(subs, b.subs[topic])
	b.mu.RUnlock()

	for _, s := range subs {
		b.mu.RLock()
		removed := s.removed
		b.mu.RUnlock()
		if removed {
			continue
		}
		b.invoke(ctx, topic, s.h, e)
	}
}

// invoke runs one handler, recovering panics.
func (b *inProc) invoke(ctx context.Context, topic string, h Handler, e Event) {
	defer func() {
		if r := recover(); r != nil {
			b.logger.Error("eventbus: handler panicked", "topic", topic, "panic", r, "stack", string(debug.Stack()))
		}
	}()
	h(ctx, e)
}

// Subscribe implements Bus.
func (b *inProc) Subscribe(topic string, h Handler) (unsubscribe func()) {
	if h == nil || topic == "" {
		return func() {}
	}
	s := &subscription{h: h}

	b.mu.Lock()
	b.subs[topic] = append(b.subs[topic], s)
	b.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			b.mu.Lock()
			defer b.mu.Unlock()
			s.removed = true
			list := b.subs[topic]
			for i, got := range list {
				if got == s {
					list = append(list[:i], list[i+1:]...)
					break
				}
			}
			if len(list) == 0 {
				delete(b.subs, topic)
				return
			}
			b.subs[topic] = list
		})
	}
}
