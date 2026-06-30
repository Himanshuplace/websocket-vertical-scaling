// Package bus is the broadcast backbone: the thing that takes a message
// published anywhere in the fleet and delivers it to every gateway that has an
// interested subscriber.
//
// The hard part of horizontal WebSocket scaling is NOT holding a million
// sockets — it is the fan-out. A tick for INFY may need to reach 50 gateways,
// each of which then fans it out to its local subscribers. The bus is the first
// fan-out hop. Its three properties decide the whole system's behavior:
//
//   - Latency:     publish -> delivered-to-peer. Dominates end-to-end latency.
//   - Ordering:    does the bus preserve per-topic order? (We rely on it.)
//   - Backpressure: what happens when a consumer is slow? (We must never let a
//     slow peer stall the publisher.)
//
// We model the bus as a publish/subscribe interface with *explicit per-topic
// interest*. Expressing interest matters: with thousands of symbols and 50
// gateways, a gateway should only pay for the topics it actually serves. A
// broker like Redis/NATS enforces interest server-side (it never sends you a
// channel you did not SUBSCRIBE to). The stdlib transports here enforce it
// client-side. Either way the contract is identical:
//
//	Publish(topic)  -> goes to the topic globally
//	Subscribe(topic)-> "I want this topic"; Messages() now yields it
//	Messages()      -> only topics this node subscribed to
//
// Implementations: "local" (in-process), "mesh" (stdlib TCP full mesh), and —
// behind build tags — "redis" and "nats". See docs/03-broadcast-bus.md.
package bus

import (
	"context"
	"fmt"

	"github.com/hchavda/wsfanout/internal/config"
)

// Message is one unit on the bus. Seq is the per-topic monotonic sequence
// number assigned at ingest; TsNanos is the ingest timestamp used to measure
// bus latency. Payload is the already-encoded data-plane frame (binary or JSON
// tick) — the bus never inspects it.
type Message struct {
	Topic   string
	Seq     uint64
	TsNanos int64
	Payload []byte
}

// Bus is the broadcast backbone abstraction. All methods are safe for
// concurrent use.
type Bus interface {
	// Publish sends m to topic m.Topic across the fleet.
	Publish(ctx context.Context, m Message) error
	// Subscribe registers interest in a topic. After this returns, Messages()
	// may yield messages for the topic.
	Subscribe(topic string) error
	// Unsubscribe drops interest. Best-effort: a few in-flight messages may
	// still arrive.
	Unsubscribe(topic string) error
	// Messages is the single delivery stream. It is MPMC-safe: the hub runs a
	// pool of dispatcher goroutines that all read from it.
	Messages() <-chan Message
	// Close releases all transport resources.
	Close() error
}

// Constructor builds a Bus from config. Implementations register themselves so
// optional transports (redis/nats) can be compiled in via build tags without
// the core importing them.
type Constructor func(cfg *config.Config) (Bus, error)

var registry = map[string]Constructor{}

// Register wires a transport name to its constructor. Called from impl init().
func Register(kind string, c Constructor) { registry[kind] = c }

// New builds the bus selected by cfg.BusKind.
func New(cfg *config.Config) (Bus, error) {
	c, ok := registry[cfg.BusKind]
	if !ok {
		return nil, fmt.Errorf("bus: kind %q not available in this build "+
			"(redis/nats require -tags redis|nats); registered: %v", cfg.BusKind, registeredKinds())
	}
	return c(cfg)
}

func registeredKinds() []string {
	out := make([]string, 0, len(registry))
	for k := range registry {
		out = append(out, k)
	}
	return out
}
