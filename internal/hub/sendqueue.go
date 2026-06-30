package hub

import (
	"sync"

	"github.com/hchavda/wsfanout/internal/metrics"
	"github.com/hchavda/wsfanout/internal/ws"
)

// Policy decides what a per-client send queue does when it overflows. This is
// THE backpressure decision (docs/05-backpressure-resilience.md). The golden rule: a slow
// consumer must never slow down the fan-out or any other consumer. We bound
// every client's memory and we decide, per workload, what to sacrifice when a
// client cannot keep up.
type Policy uint8

const (
	// PolicyConflate keeps only the LATEST message per topic. Ideal for state
	// feeds like prices: a slow client gets fewer updates but always the most
	// recent value, never a stale backlog. This is what exchanges do for
	// throttled/free tiers.
	PolicyConflate Policy = iota
	// PolicyDropOldest is ring-buffer semantics: drop the head to make room.
	// Good when recent data matters more than completeness but messages are not
	// per-topic-collapsible.
	PolicyDropOldest
	// PolicyDisconnect kills the slow consumer. Correct for ordered/lossless
	// feeds (trades, order acks) where a gap is unacceptable: better to force a
	// reconnect+resume than to silently drop.
	PolicyDisconnect
)

// ParsePolicy maps a config string to a Policy.
func ParsePolicy(s string) Policy {
	switch s {
	case "conflate":
		return PolicyConflate
	case "drop_oldest":
		return PolicyDropOldest
	case "disconnect":
		return PolicyDisconnect
	default:
		return PolicyConflate
	}
}

// outItem is one queued outbound frame: a message type plus an already-encoded
// payload. Encoding happens ONCE per message in the hub, and the same []byte is
// shared (read-only) across every client's queue — that is the core fan-out
// optimization (encode once, reference N times).
type outItem struct {
	mt   ws.MessageType
	data []byte
}

// sendQueue is a per-connection, bounded, lock-protected outbound buffer with a
// configurable overflow policy. It has three lanes:
//
//   - ctrl: control frames (welcome/ack/goaway/resume). NEVER dropped or
//     conflated — these are correctness-critical and tiny.
//   - data ring (FIFO modes): a fixed-size ring buffer, no per-item allocation.
//   - conflation map (conflate mode): latest payload per topic + insertion order.
//
// The write pump is woken via a 1-slot `wake` channel: pushes signal it, the
// pump drains a batch. This decouples the (lock-free-ish, never-blocking)
// producer side from the (single-goroutine) socket writer.
type sendQueue struct {
	mu     sync.Mutex
	policy Policy
	cap    int

	ctrl [][]byte // priority lane

	// FIFO ring (PolicyDropOldest / PolicyDisconnect)
	ring  []outItem
	head  int
	count int

	// conflation (PolicyConflate)
	order  []string
	latest map[string]outItem

	dead   bool // set when a disconnect-policy queue overflows
	closed bool

	wake chan struct{}

	m         *metrics.Metrics
	watermark int
	wasSlow   bool
}

func newSendQueue(capacity int, policy Policy, m *metrics.Metrics) *sendQueue {
	if capacity < 1 {
		capacity = 1
	}
	q := &sendQueue{
		policy:    policy,
		cap:       capacity,
		wake:      make(chan struct{}, 1),
		m:         m,
		watermark: capacity * 3 / 4,
	}
	if policy == PolicyConflate {
		q.latest = make(map[string]outItem, capacity)
		q.order = make([]string, 0, capacity)
	} else {
		q.ring = make([]outItem, capacity)
	}
	return q
}

// pushControl enqueues a correctness-critical control frame (always text/JSON).
// Control frames bypass the overflow policy. If a client cannot even drain a
// handful of control frames it is hopelessly stuck, so we cap the lane and mark
// the queue dead past the cap (the pump will close it).
func (q *sendQueue) pushControl(b []byte) {
	q.mu.Lock()
	if q.closed || q.dead {
		q.mu.Unlock()
		return
	}
	if len(q.ctrl) >= 256 {
		q.dead = true
	} else {
		q.ctrl = append(q.ctrl, b)
	}
	q.mu.Unlock()
	q.signal()
}

// pushData enqueues a data-plane frame for a topic, applying the overflow
// policy. It never blocks and never fails — overflow is accounted as a dropped
// message (or, for PolicyDisconnect, marks the queue dead).
func (q *sendQueue) pushData(topic string, mt ws.MessageType, data []byte) {
	q.mu.Lock()
	if q.closed || q.dead {
		q.mu.Unlock()
		return
	}
	switch q.policy {
	case PolicyConflate:
		if _, exists := q.latest[topic]; exists {
			// A pending update for this topic is replaced by a fresher one.
			q.m.MsgDropped.Inc("conflate")
		} else {
			if len(q.order) >= q.cap {
				oldest := q.order[0]
				q.order = q.order[1:]
				delete(q.latest, oldest)
				q.m.MsgDropped.Inc("overflow")
			}
			q.order = append(q.order, topic)
		}
		q.latest[topic] = outItem{mt: mt, data: data}

	case PolicyDropOldest:
		if q.count == q.cap {
			q.head = (q.head + 1) % q.cap // drop oldest
			q.count--
			q.m.MsgDropped.Inc("overflow")
		}
		q.ring[(q.head+q.count)%q.cap] = outItem{mt: mt, data: data}
		q.count++

	case PolicyDisconnect:
		if q.count == q.cap {
			q.dead = true // too slow for a lossless feed: cut it
			q.m.MsgDropped.Inc("slow_disconnect")
			q.mu.Unlock()
			q.signal()
			return
		}
		q.ring[(q.head+q.count)%q.cap] = outItem{mt: mt, data: data}
		q.count++
	}

	q.updateSlowLocked()
	q.mu.Unlock()
	q.signal()
}

// pop drains up to len(batch) items into batch (ctrl frames first), returning
// the count and whether the queue is dead (writer should close the conn).
func (q *sendQueue) pop(batch []outItem) (n int, dead bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.dead {
		return 0, true
	}
	for n < len(batch) {
		switch {
		case len(q.ctrl) > 0:
			batch[n] = outItem{mt: ws.TextMessage, data: q.ctrl[0]}
			q.ctrl = q.ctrl[1:]
			n++
		case q.policy == PolicyConflate && len(q.order) > 0:
			t := q.order[0]
			q.order = q.order[1:]
			batch[n] = q.latest[t]
			delete(q.latest, t)
			n++
		case q.policy != PolicyConflate && q.count > 0:
			batch[n] = q.ring[q.head]
			q.head = (q.head + 1) % q.cap
			q.count--
			n++
		default:
			q.updateSlowLocked()
			return n, false
		}
	}
	q.updateSlowLocked()
	return n, false
}

// updateSlowLocked maintains the slow-consumer gauge with hysteresis so it does
// not flap every push/pop around the threshold.
func (q *sendQueue) updateSlowLocked() {
	d := q.depthLocked()
	if !q.wasSlow && d >= q.watermark {
		q.wasSlow = true
		q.m.SlowConsumers.Inc()
	} else if q.wasSlow && d <= q.watermark/2 {
		q.wasSlow = false
		q.m.SlowConsumers.Dec()
	}
}

func (q *sendQueue) depthLocked() int {
	if q.policy == PolicyConflate {
		return len(q.ctrl) + len(q.order)
	}
	return len(q.ctrl) + q.count
}

func (q *sendQueue) signal() {
	select {
	case q.wake <- struct{}{}:
	default: // already signalled; the pump will see everything pending
	}
}

func (q *sendQueue) close() {
	q.mu.Lock()
	if q.wasSlow {
		q.wasSlow = false
		q.m.SlowConsumers.Dec()
	}
	q.closed = true
	q.mu.Unlock()
	q.signal()
}
