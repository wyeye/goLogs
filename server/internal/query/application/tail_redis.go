package application

import (
	"context"
	"errors"
	"time"

	"github.com/wyeye/goLogs/server/internal/platform/redisx"
)

// RedisTail adapts platform/redisx.Tail (Redis Pub/Sub) to the TailSource port.
// It exists so the application layer does not depend on the concrete Redis
// client: the composition root creates redisx.Tail and wraps it with NewRedisTail.
type RedisTail struct {
	tail *redisx.Tail
}

var _ TailSource = (*RedisTail)(nil)

// NewRedisTail wraps a redisx.Tail.
func NewRedisTail(tail *redisx.Tail) (*RedisTail, error) {
	if tail == nil {
		return nil, errors.New("query: nil redisx.Tail")
	}
	return &RedisTail{tail: tail}, nil
}

// Subscribe implements TailSource: the redisx.TailMessage channel is forwarded
// to the application's TailMessage type until the subscription is closed.
func (r *RedisTail) Subscribe(ctx context.Context, services []string) (<-chan TailMessage, func() error, error) {
	messages, closeSubscription, err := r.tail.Subscribe(ctx, services)
	if err != nil {
		return nil, nil, err
	}
	out := make(chan TailMessage, 32)
	go func() {
		defer close(out)
		for msg := range messages {
			select {
			case out <- TailMessage{Service: msg.Service, Payload: msg.Payload}:
			case <-ctx.Done():
				return
			}
		}
	}()
	return out, closeSubscription, nil
}

// MarkWatched implements TailSource.
func (r *RedisTail) MarkWatched(ctx context.Context, service string, ttl time.Duration) error {
	return r.tail.MarkWatched(ctx, service, ttl)
}
