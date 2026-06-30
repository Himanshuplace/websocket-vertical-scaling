//go:build nats

// Package bus, NATS transport. Compile with: go build -tags nats ./...
// Requires: go get github.com/nats-io/nats.go
//
// NATS core is, for pure pub/sub fan-out, the best-in-class default: a single
// lightweight binary, subject-based interest with wildcards, microsecond
// in-cluster latency, and a clustering model designed for exactly this. Like
// Redis Pub/Sub it is at-most-once (a slow consumer is a "slow consumer" and
// gets cut); for replay you would add JetStream. We keep core NATS here and use
// the gateway's own history/resume for recovery. See docs/03-broadcast-bus.md.
package bus

import (
	"context"
	"encoding/binary"
	"sync"

	"github.com/hchavda/wsfanout/internal/config"
	"github.com/nats-io/nats.go"
)

func init() { Register("nats", newNATS) }

type natsBus struct {
	nc  *nats.Conn
	out chan Message
	raw chan *nats.Msg

	mu   sync.Mutex
	subs map[string]*nats.Subscription

	ctx    context.Context
	cancel context.CancelFunc
}

func newNATS(cfg *config.Config) (Bus, error) {
	nc, err := nats.Connect(cfg.NATSURL,
		nats.MaxReconnects(-1),       // reconnect forever
		nats.ReconnectBufSize(8<<20), // buffer publishes across a blip
	)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	b := &natsBus{
		nc:     nc,
		out:    make(chan Message, 1<<16),
		raw:    make(chan *nats.Msg, 1<<16),
		subs:   make(map[string]*nats.Subscription),
		ctx:    ctx,
		cancel: cancel,
	}
	go b.convertLoop()
	return b, nil
}

func (b *natsBus) convertLoop() {
	for {
		select {
		case <-b.ctx.Done():
			return
		case msg := <-b.raw:
			m := natsDecode(msg.Subject, msg.Data)
			select {
			case b.out <- m:
			default:
			}
		}
	}
}

func (b *natsBus) Publish(ctx context.Context, m Message) error {
	return b.nc.Publish(m.Topic, natsEncode(m))
}

func (b *natsBus) Subscribe(topic string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.subs[topic]; ok {
		return nil
	}
	sub, err := b.nc.ChanSubscribe(topic, b.raw)
	if err != nil {
		return err
	}
	b.subs[topic] = sub
	return nil
}

func (b *natsBus) Unsubscribe(topic string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if sub, ok := b.subs[topic]; ok {
		delete(b.subs, topic)
		return sub.Unsubscribe()
	}
	return nil
}

func (b *natsBus) Messages() <-chan Message { return b.out }

func (b *natsBus) Close() error {
	b.cancel()
	b.nc.Close()
	return nil
}

func natsEncode(m Message) []byte {
	buf := make([]byte, 16+len(m.Payload))
	binary.BigEndian.PutUint64(buf[0:], m.Seq)
	binary.BigEndian.PutUint64(buf[8:], uint64(m.TsNanos))
	copy(buf[16:], m.Payload)
	return buf
}

func natsDecode(subject string, b []byte) Message {
	if len(b) < 16 {
		return Message{Topic: subject, Payload: b}
	}
	return Message{
		Topic:   subject,
		Seq:     binary.BigEndian.Uint64(b[0:]),
		TsNanos: int64(binary.BigEndian.Uint64(b[8:])),
		Payload: b[16:],
	}
}
