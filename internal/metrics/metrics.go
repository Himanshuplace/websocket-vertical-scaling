// Package metrics is a tiny, allocation-light Prometheus exposition layer built
// on the standard library. It implements exactly the four primitives this
// system needs — Counter, Gauge, Histogram, and a single-label CounterVec — and
// renders them in the Prometheus text exposition format.
//
// Why hand-roll instead of using prometheus/client_golang? To keep the core
// dependency-free and, more importantly, to keep the hot path honest: every
// metric update here is a single atomic instruction with no map lookup, no
// label hashing, and no locks. At millions of fan-out events per second the
// cost of instrumentation has to be ~free, and the only way to be sure is to
// see the instruction.
package metrics

import (
	"math"
	"net/http"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
)

// float64 <-> uint64 bit helpers, so a histogram's running sum can be updated
// with an atomic CompareAndSwap (Go has no atomic float64).
func float64bits(f float64) uint64     { return math.Float64bits(f) }
func float64frombits(u uint64) float64 { return math.Float64frombits(u) }

// ---- primitives -----------------------------------------------------------

// Counter is a monotonically increasing value (atomic, lock-free).
type Counter struct{ v atomic.Uint64 }

func (c *Counter) Inc()          { c.v.Add(1) }
func (c *Counter) Add(n uint64)  { c.v.Add(n) }
func (c *Counter) Value() uint64 { return c.v.Load() }

// Gauge is a value that can go up and down (atomic, lock-free).
type Gauge struct{ v atomic.Int64 }

func (g *Gauge) Set(n int64)  { g.v.Store(n) }
func (g *Gauge) Add(n int64)  { g.v.Add(n) }
func (g *Gauge) Inc()         { g.v.Add(1) }
func (g *Gauge) Dec()         { g.v.Add(-1) }
func (g *Gauge) Value() int64 { return g.v.Load() }

// Histogram is a fixed-bucket cumulative histogram. Bucket counts and the sum
// are updated with atomics so Observe is lock-free on the hot path.
type Histogram struct {
	bounds []float64 // upper bounds, ascending
	counts []atomic.Uint64
	sum    atomic.Uint64 // float64 bits
	total  atomic.Uint64
}

// NewHistogram builds a histogram with the given upper bounds (seconds).
func NewHistogram(bounds []float64) *Histogram {
	return &Histogram{
		bounds: bounds,
		counts: make([]atomic.Uint64, len(bounds)),
	}
}

// Observe records a value (seconds). Linear bucket search is fine: our bucket
// arrays are short (~14) and the branch predictor loves them.
func (h *Histogram) Observe(v float64) {
	for i, b := range h.bounds {
		if v <= b {
			h.counts[i].Add(1)
			break
		}
	}
	h.total.Add(1)
	for {
		old := h.sum.Load()
		nw := float64bits(float64frombits(old) + v)
		if h.sum.CompareAndSwap(old, nw) {
			break
		}
	}
}

// DefaultLatencyBuckets covers 50µs .. 2.5s, the useful range for fan-out and
// end-to-end broadcast latency.
func DefaultLatencyBuckets() []float64 {
	return []float64{
		0.00005, 0.0001, 0.00025, 0.0005,
		0.001, 0.0025, 0.005, 0.01, 0.025, 0.05,
		0.1, 0.25, 0.5, 1, 2.5,
	}
}

// CounterVec is a counter partitioned by a single label value (e.g. drop
// reason, rejection reason, error code). New label values are created lazily.
type CounterVec struct {
	label string
	mu    sync.RWMutex
	m     map[string]*Counter
}

func NewCounterVec(label string) *CounterVec {
	return &CounterVec{label: label, m: make(map[string]*Counter)}
}

func (cv *CounterVec) Inc(value string) { cv.With(value).Inc() }

func (cv *CounterVec) With(value string) *Counter {
	cv.mu.RLock()
	c := cv.m[value]
	cv.mu.RUnlock()
	if c != nil {
		return c
	}
	cv.mu.Lock()
	defer cv.mu.Unlock()
	if c = cv.m[value]; c == nil {
		c = &Counter{}
		cv.m[value] = c
	}
	return c
}

// ---- the concrete metric set ----------------------------------------------

// Metrics is the full set of signals exported by a gateway. It is constructed
// once and injected wherever instrumentation is needed.
type Metrics struct {
	// Connections
	ConnActive   Gauge       // currently open WebSocket connections
	ConnTotal    Counter     // lifetime accepted connections
	ConnRejected *CounterVec // by reason: auth, capacity, origin, draining, upgrade
	ConnClosed   *CounterVec // by reason: client, protocol, slow, error

	// Subscriptions / index
	SubsActive   Gauge // total (client,topic) subscription pairs on this node
	TopicsActive Gauge // distinct topics with >=1 local subscriber

	// Data plane
	MsgFromBus Counter     // messages received from the bus
	MsgFanout  Counter     // per-client deliveries enqueued
	BytesSent  Counter     // application bytes written to client sockets
	MsgDropped *CounterVec // by reason: conflate, overflow, slow_disconnect

	// Backpressure
	SlowConsumers Gauge // clients currently over the slow watermark

	// Resume / recovery
	ResumeReq           Counter
	ResumeGapFilled     Counter
	ResumeUnrecoverable Counter

	// Latency
	FanoutLatency Histogram // bus-receive -> enqueued to all matching clients
	BusLatency    Histogram // publish timestamp -> received from bus

	// Bus health
	BusUp Gauge // 1 if the bus transport is connected, else 0
}

// New constructs the metric set with sensible histogram buckets.
func New() *Metrics {
	return &Metrics{
		ConnRejected:  NewCounterVec("reason"),
		ConnClosed:    NewCounterVec("reason"),
		MsgDropped:    NewCounterVec("reason"),
		FanoutLatency: *NewHistogram(DefaultLatencyBuckets()),
		BusLatency:    *NewHistogram(DefaultLatencyBuckets()),
	}
}

// Handler returns an http.Handler that renders the exposition format.
func (m *Metrics) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		bw := &lineWriter{w: w}
		m.write(bw)
	})
}

func (m *Metrics) write(w *lineWriter) {
	w.gauge("ws_connections_active", "Currently open WebSocket connections.", &m.ConnActive)
	w.counter("ws_connections_total", "Lifetime accepted WebSocket connections.", &m.ConnTotal)
	w.counterVec("ws_connections_rejected_total", "Rejected upgrade attempts by reason.", m.ConnRejected)
	w.counterVec("ws_connections_closed_total", "Closed connections by reason.", m.ConnClosed)

	w.gauge("ws_subscriptions_active", "Active (client,topic) subscription pairs.", &m.SubsActive)
	w.gauge("ws_topics_active", "Distinct topics with at least one local subscriber.", &m.TopicsActive)

	w.counter("ws_messages_from_bus_total", "Messages received from the message bus.", &m.MsgFromBus)
	w.counter("ws_messages_fanout_total", "Per-client message deliveries enqueued.", &m.MsgFanout)
	w.counter("ws_bytes_sent_total", "Application bytes written to client sockets.", &m.BytesSent)
	w.counterVec("ws_messages_dropped_total", "Dropped messages by backpressure reason.", m.MsgDropped)

	w.gauge("ws_slow_consumers", "Clients currently above the slow watermark.", &m.SlowConsumers)

	w.counter("ws_resume_requests_total", "Resume (gap recovery) requests.", &m.ResumeReq)
	w.counter("ws_resume_gap_filled_total", "Resume requests fully served from history.", &m.ResumeGapFilled)
	w.counter("ws_resume_unrecoverable_total", "Resume requests where the gap was evicted.", &m.ResumeUnrecoverable)

	w.histogram("ws_fanout_latency_seconds", "Bus-receive to all-clients-enqueued latency.", &m.FanoutLatency)
	w.histogram("ws_bus_latency_seconds", "Publish to bus-receive latency.", &m.BusLatency)

	w.gauge("ws_bus_up", "1 if the message bus is connected.", &m.BusUp)
}

// ---- exposition rendering -------------------------------------------------

type lineWriter struct {
	w   http.ResponseWriter
	buf []byte
}

func (lw *lineWriter) flush() {
	if len(lw.buf) > 0 {
		_, _ = lw.w.Write(lw.buf)
		lw.buf = lw.buf[:0]
	}
}

func (lw *lineWriter) help(name, help, typ string) {
	lw.buf = append(lw.buf, "# HELP "...)
	lw.buf = append(lw.buf, name...)
	lw.buf = append(lw.buf, ' ')
	lw.buf = append(lw.buf, help...)
	lw.buf = append(lw.buf, "\n# TYPE "...)
	lw.buf = append(lw.buf, name...)
	lw.buf = append(lw.buf, ' ')
	lw.buf = append(lw.buf, typ...)
	lw.buf = append(lw.buf, '\n')
}

func (lw *lineWriter) counter(name, help string, c *Counter) {
	lw.help(name, help, "counter")
	lw.buf = append(lw.buf, name...)
	lw.buf = append(lw.buf, ' ')
	lw.buf = strconv.AppendUint(lw.buf, c.Value(), 10)
	lw.buf = append(lw.buf, '\n')
	lw.flush()
}

func (lw *lineWriter) gauge(name, help string, g *Gauge) {
	lw.help(name, help, "gauge")
	lw.buf = append(lw.buf, name...)
	lw.buf = append(lw.buf, ' ')
	lw.buf = strconv.AppendInt(lw.buf, g.Value(), 10)
	lw.buf = append(lw.buf, '\n')
	lw.flush()
}

func (lw *lineWriter) counterVec(name, help string, cv *CounterVec) {
	lw.help(name, help, "counter")
	cv.mu.RLock()
	keys := make([]string, 0, len(cv.m))
	for k := range cv.m {
		keys = append(keys, k)
	}
	cv.mu.RUnlock()
	sort.Strings(keys)
	for _, k := range keys {
		lw.buf = append(lw.buf, name...)
		lw.buf = append(lw.buf, '{')
		lw.buf = append(lw.buf, cv.label...)
		lw.buf = append(lw.buf, '=', '"')
		lw.buf = append(lw.buf, k...)
		lw.buf = append(lw.buf, '"', '}', ' ')
		lw.buf = strconv.AppendUint(lw.buf, cv.With(k).Value(), 10)
		lw.buf = append(lw.buf, '\n')
	}
	lw.flush()
}

func (lw *lineWriter) histogram(name, help string, h *Histogram) {
	lw.help(name, help, "histogram")
	var cumulative uint64
	for i, b := range h.bounds {
		cumulative += h.counts[i].Load()
		lw.buf = append(lw.buf, name...)
		lw.buf = append(lw.buf, "_bucket{le=\""...)
		lw.buf = strconv.AppendFloat(lw.buf, b, 'g', -1, 64)
		lw.buf = append(lw.buf, "\"} "...)
		lw.buf = strconv.AppendUint(lw.buf, cumulative, 10)
		lw.buf = append(lw.buf, '\n')
	}
	total := h.total.Load()
	lw.buf = append(lw.buf, name...)
	lw.buf = append(lw.buf, "_bucket{le=\"+Inf\"} "...)
	lw.buf = strconv.AppendUint(lw.buf, total, 10)
	lw.buf = append(lw.buf, '\n')

	lw.buf = append(lw.buf, name...)
	lw.buf = append(lw.buf, "_sum "...)
	lw.buf = strconv.AppendFloat(lw.buf, float64frombits(h.sum.Load()), 'g', -1, 64)
	lw.buf = append(lw.buf, '\n')

	lw.buf = append(lw.buf, name...)
	lw.buf = append(lw.buf, "_count "...)
	lw.buf = strconv.AppendUint(lw.buf, total, 10)
	lw.buf = append(lw.buf, '\n')
	lw.flush()
}
