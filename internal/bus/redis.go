//go:build redis

// Package bus, Redis transport. Compile with: go build -tags redis ./...
// Requires: go get github.com/redis/go-redis/v9
//
// Redis Pub/Sub is the pragmatic default broadcast backbone for most teams: one
// SUBSCRIBE per topic gives server-side interest routing, ordering per channel
// is preserved from a single publisher, and operational familiarity is high.
//
// Know its limits (see docs/03-broadcast-bus.md and docs/09-failures-casestudies-decision.md):
//   - Pub/Sub is FIRE-AND-FORGET. A subscriber that is slow or briefly
//     disconnected misses messages — there is no replay. We compensate with
//     per-topic history + seq-based resume at the gateway.
//   - Pub/Sub traffic is NOT sharded by Redis Cluster the way keyspace is; it
//     is broadcast to all nodes. At very high fan-out, prefer sharded pub/sub
//     (Redis 7 SSUBSCRIBE) or move to NATS/Kafka.
package bus

import (
	"context"
	"encoding/binary"

	"github.com/hchavda/wsfanout/internal/config"
	"github.com/redis/go-redis/v9"
)

func init() { Register("redis", newRedis) }

type redisBus struct {
	client *redis.Client
	pubsub *redis.PubSub
	out    chan Message
	ctx    context.Context
	cancel context.CancelFunc
}

func newRedis(cfg *config.Config) (Bus, error) {
	opt, err := redis.ParseURL(cfg.RedisURL)
	if err != nil {
		return nil, err
	}
	client := redis.NewClient(opt)
	ctx, cancel := context.WithCancel(context.Background())
	if err := client.Ping(ctx).Err(); err != nil {
		cancel()
		return nil, err
	}
	b := &redisBus{
		client: client,
		pubsub: client.Subscribe(ctx), // start with no channels
		out:    make(chan Message, 1<<16),
		ctx:    ctx,
		cancel: cancel,
	}
	go b.readLoop()
	return b, nil
}

func (b *redisBus) readLoop() {
	ch := b.pubsub.Channel()
	for {
		select {
		case <-b.ctx.Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			m := redisDecode(msg.Channel, []byte(msg.Payload))
			select {
			case b.out <- m:
			default: // hub behind: drop, recover via resume
			}
		}
	}
}

func (b *redisBus) Publish(ctx context.Context, m Message) error {
	return b.client.Publish(ctx, m.Topic, redisEncode(m)).Err()
}

func (b *redisBus) Subscribe(topic string) error   { return b.pubsub.Subscribe(b.ctx, topic) }
func (b *redisBus) Unsubscribe(topic string) error { return b.pubsub.Unsubscribe(b.ctx, topic) }
func (b *redisBus) Messages() <-chan Message       { return b.out }

func (b *redisBus) Close() error {
	b.cancel()
	_ = b.pubsub.Close()
	return b.client.Close()
}

// Redis pub/sub payloads are opaque, so we frame seq+ts ahead of the payload.
func redisEncode(m Message) []byte {
	buf := make([]byte, 16+len(m.Payload))
	binary.BigEndian.PutUint64(buf[0:], m.Seq)
	binary.BigEndian.PutUint64(buf[8:], uint64(m.TsNanos))
	copy(buf[16:], m.Payload)
	return buf
}

func redisDecode(channel string, b []byte) Message {
	if len(b) < 16 {
		return Message{Topic: channel, Payload: b}
	}
	return Message{
		Topic:   channel,
		Seq:     binary.BigEndian.Uint64(b[0:]),
		TsNanos: int64(binary.BigEndian.Uint64(b[8:])),
		Payload: b[16:],
	}
}
