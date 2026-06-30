package bus

import (
	"context"
	"sync"

	"github.com/hchavda/wsfanout/internal/config"
)

func init() { Register("local", newLocal) }

// localBus is an in-process bus for single-node deployments, the demo, and
// tests. Publisher and subscriber live in the same process (the gateway runs an
// embedded simulator when BUS_KIND=local). It still honors per-topic interest
// so the rest of the system behaves identically to the networked transports.
type localBus struct {
	out chan Message

	mu       sync.RWMutex
	interest map[string]struct{}
	closed   bool
}

func newLocal(cfg *config.Config) (Bus, error) {
	return &localBus{
		out:      make(chan Message, 1<<16),
		interest: make(map[string]struct{}),
	}, nil
}

func (b *localBus) Publish(ctx context.Context, m Message) error {
	b.mu.RLock()
	_, want := b.interest[m.Topic]
	closed := b.closed
	b.mu.RUnlock()
	if closed || !want {
		return nil
	}
	// Non-blocking: if the hub's dispatchers fall behind, dropping here is
	// strictly better than stalling the publisher and back-pressuring ingest.
	// In a single-node demo the buffer (65k) makes this effectively never fire.
	select {
	case b.out <- m:
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	return nil
}

func (b *localBus) Subscribe(topic string) error {
	b.mu.Lock()
	b.interest[topic] = struct{}{}
	b.mu.Unlock()
	return nil
}

func (b *localBus) Unsubscribe(topic string) error {
	b.mu.Lock()
	delete(b.interest, topic)
	b.mu.Unlock()
	return nil
}

func (b *localBus) Messages() <-chan Message { return b.out }

func (b *localBus) Close() error {
	b.mu.Lock()
	b.closed = true
	b.mu.Unlock()
	return nil
}
