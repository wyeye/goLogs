package eventbus

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

type testEvent struct {
	topic string
	n     int
}

func (e testEvent) Topic() string { return e.topic }

func TestOrdering(t *testing.T) {
	bus := NewInProc(nil)

	var mu sync.Mutex
	var got []string
	for i := 0; i < 3; i++ {
		name := fmt.Sprintf("h%d", i)
		bus.Subscribe("topic", func(_ context.Context, e Event) {
			ev := e.(testEvent)
			mu.Lock()
			got = append(got, fmt.Sprintf("%s:e%d", name, ev.n))
			mu.Unlock()
		})
	}
	bus.Publish(context.Background(), testEvent{topic: "topic", n: 1})
	bus.Publish(context.Background(), testEvent{topic: "topic", n: 2})

	require.Equal(t, []string{"h0:e1", "h1:e1", "h2:e1", "h0:e2", "h1:e2", "h2:e2"}, got)
}

func TestTopicIsolation(t *testing.T) {
	bus := NewInProc(nil)
	var a, b atomic.Int64
	bus.Subscribe("a", func(context.Context, Event) { a.Add(1) })
	bus.Subscribe("b", func(context.Context, Event) { b.Add(1) })
	bus.Subscribe("c", func(context.Context, Event) { t.Error("unexpected delivery") })

	bus.Publish(context.Background(), testEvent{topic: "a"})
	bus.Publish(context.Background(), testEvent{topic: "a"})

	require.Equal(t, int64(2), a.Load())
	require.Equal(t, int64(0), b.Load())
}

func TestUnsubscribe(t *testing.T) {
	bus := NewInProc(nil)
	var first, second atomic.Int64
	unsubFirst := bus.Subscribe("t", func(context.Context, Event) { first.Add(1) })
	bus.Subscribe("t", func(context.Context, Event) { second.Add(1) })

	bus.Publish(context.Background(), testEvent{topic: "t"})
	require.Equal(t, int64(1), first.Load())
	require.Equal(t, int64(1), second.Load())

	unsubFirst()
	unsubFirst() // idempotent
	bus.Publish(context.Background(), testEvent{topic: "t"})
	require.Equal(t, int64(1), first.Load())
	require.Equal(t, int64(2), second.Load())
}

func TestUnsubscribeFromHandler(t *testing.T) {
	bus := NewInProc(nil)
	var calls, other atomic.Int64
	var unsub func()
	unsub = bus.Subscribe("self", func(context.Context, Event) {
		calls.Add(1)
		unsub()
	})
	bus.Subscribe("self", func(context.Context, Event) { other.Add(1) })

	bus.Publish(context.Background(), testEvent{topic: "self"})
	bus.Publish(context.Background(), testEvent{topic: "self"})

	require.Equal(t, int64(1), calls.Load())
	require.Equal(t, int64(2), other.Load())
}

func TestPanicIsolation(t *testing.T) {
	bus := NewInProc(nil)
	var after atomic.Int64
	bus.Subscribe("p", func(context.Context, Event) { panic("boom") })
	bus.Subscribe("p", func(context.Context, Event) { after.Add(1) })

	require.NotPanics(t, func() {
		bus.Publish(context.Background(), testEvent{topic: "p"})
	})
	require.Equal(t, int64(1), after.Load())
}

func TestNilInputs(t *testing.T) {
	bus := NewInProc(nil)
	bus.Publish(context.Background(), nil) // ignored
	bus.Subscribe("", func(context.Context, Event) { t.Error("empty topic must not deliver") })
	noop := bus.Subscribe("t", nil) // no-op subscription
	noop()
	bus.Publish(context.Background(), testEvent{topic: "t"})
}

func TestPublishNilContext(t *testing.T) {
	bus := NewInProc(nil)
	var gotCtx atomic.Value
	bus.Subscribe("t", func(ctx context.Context, _ Event) { gotCtx.Store(ctx) })
	bus.Publish(nil, testEvent{topic: "t"}) //nolint:staticcheck // nil ctx is documented as background
	require.NotNil(t, gotCtx.Load())
}

func TestConcurrency(t *testing.T) {
	bus := NewInProc(nil)

	var delivered atomic.Int64
	bus.Subscribe("c", func(context.Context, Event) { delivered.Add(1) })

	const (
		publishers   = 8
		perPublisher = 50
	)
	var wg sync.WaitGroup
	for i := 0; i < publishers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < perPublisher; j++ {
				bus.Publish(context.Background(), testEvent{topic: "c", n: j})
			}
		}(i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Subscribe/unsubscribe races against publishing.
			for j := 0; j < 20; j++ {
				unsub := bus.Subscribe("c", func(context.Context, Event) {})
				unsub()
			}
		}()
	}
	wg.Wait()

	// Only the permanent subscriber is counted here.
	require.Equal(t, int64(publishers*perPublisher), delivered.Load())
}
