// Package hub is the fan-out engine. It owns:
//
//   - the connection registry (sharded by client id),
//   - the inverted topic index (topic -> subscribers),
//   - per-topic history (for resume),
//   - the dispatch pipeline that turns one bus message into N socket writes.
//
// The end-to-end data path for one tick:
//
//	bus.Messages() --> router --> worker[hash(topic)] --> index.forEach(topic)
//	                                                          --> client.q.pushData
//	                                                          --> client.writePump --> socket
//
// Ordering: the router sends every message for a given topic to the SAME worker,
// so per-topic order is preserved while different topics fan out in parallel
// across all cores. See docs/04-subscriptions-ordering-delivery.md.
package hub

import (
	"context"
	"hash/maphash"
	"log/slog"
	"math/rand/v2"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hchavda/wsfanout/internal/bus"
	"github.com/hchavda/wsfanout/internal/config"
	"github.com/hchavda/wsfanout/internal/metrics"
	"github.com/hchavda/wsfanout/internal/protocol"
	"github.com/hchavda/wsfanout/internal/ws"
)

// Hub is the per-node fan-out engine. One Hub serves all connections on a node.
type Hub struct {
	cfg    *config.Config
	bus    bus.Bus
	m      *metrics.Metrics
	log    *slog.Logger
	policy Policy
	dataMT ws.MessageType // frame type for data ticks (binary or text)

	shards []*clientShard
	idMask uint64

	index   *subIndex
	history *history

	workers   []chan bus.Message
	wrkMask   uint64
	routeSeed maphash.Seed

	nextID atomic.Uint64

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

type clientShard struct {
	mu      sync.RWMutex
	clients map[uint64]*Client
}

// New builds a Hub. Call Run to start the dispatch pipeline.
func New(cfg *config.Config, b bus.Bus, m *metrics.Metrics, log *slog.Logger) *Hub {
	ctx, cancel := context.WithCancel(context.Background())

	dataMT := ws.BinaryMessage
	if cfg.WireFormat == "json" {
		dataMT = ws.TextMessage
	}

	h := &Hub{
		cfg:       cfg,
		bus:       b,
		m:         m,
		log:       log,
		policy:    ParsePolicy(cfg.DropPolicy),
		dataMT:    dataMT,
		idMask:    uint64(cfg.HubShards - 1),
		index:     newSubIndex(cfg.IndexShards),
		history:   newHistory(cfg.IndexShards, cfg.HistoryDepth),
		routeSeed: maphash.MakeSeed(),
		ctx:       ctx,
		cancel:    cancel,
	}
	h.shards = make([]*clientShard, cfg.HubShards)
	for i := range h.shards {
		h.shards[i] = &clientShard{clients: make(map[uint64]*Client)}
	}

	workerCount := nextPow2(maxInt(4, runtimeWorkers()))
	h.workers = make([]chan bus.Message, workerCount)
	h.wrkMask = uint64(workerCount - 1)
	for i := range h.workers {
		h.workers[i] = make(chan bus.Message, 4096)
	}
	return h
}

// Run starts the router, the dispatch workers, and the slow metrics poller.
func (h *Hub) Run() {
	for i := range h.workers {
		ch := h.workers[i]
		h.wg.Add(1)
		go func() {
			defer h.wg.Done()
			for m := range ch {
				h.dispatch(m)
			}
		}()
	}

	// Router: single goroutine so per-topic order is preserved end to end.
	h.wg.Add(1)
	go func() {
		defer h.wg.Done()
		src := h.bus.Messages()
		for {
			select {
			case <-h.ctx.Done():
				return
			case m, ok := <-src:
				if !ok {
					return
				}
				idx := maphash.String(h.routeSeed, m.Topic) & h.wrkMask
				select {
				case h.workers[idx] <- m:
				case <-h.ctx.Done():
					return
				}
			}
		}
	}()

	h.wg.Add(1)
	go h.metricsPoller()
}

func (h *Hub) metricsPoller() {
	defer h.wg.Done()
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-h.ctx.Done():
			return
		case <-t.C:
			h.m.TopicsActive.Set(int64(h.index.topicCount()))
		}
	}
}

// dispatch turns one bus message into per-client enqueues. This is the hot path.
func (h *Hub) dispatch(m bus.Message) {
	recv := time.Now()
	h.m.MsgFromBus.Inc()
	if m.TsNanos > 0 {
		h.m.BusLatency.Observe(recv.Sub(time.Unix(0, m.TsNanos)).Seconds())
	}

	// Retain for resume BEFORE fan-out so a client reconnecting mid-fan-out can
	// still recover this exact frame.
	h.history.append(m.Topic, m.Seq, h.dataMT, m.Payload)

	n := h.index.forEach(m.Topic, func(c *Client) {
		c.q.pushData(m.Topic, h.dataMT, m.Payload)
	})
	if n > 0 {
		h.m.MsgFanout.Add(uint64(n))
	}
	h.m.FanoutLatency.Observe(time.Since(recv).Seconds())
}

// NewClient registers a freshly-upgraded connection and greets it. The caller
// then runs c.Serve().
func (h *Hub) NewClient(conn *ws.Conn, subject string) *Client {
	id := h.nextID.Add(1)
	ctx, cancel := context.WithCancel(h.ctx)
	c := &Client{
		id:        id,
		hub:       h,
		conn:      conn,
		sub:       subject,
		q:         newSendQueue(h.cfg.SendQueueSize, h.policy, h.m),
		subs:      make(map[string]struct{}),
		ctx:       ctx,
		cancel:    cancel,
		writeDone: make(chan struct{}),
	}
	h.register(c)
	h.m.ConnTotal.Inc()
	h.m.ConnActive.Inc()
	c.sendControl(protocol.ServerMessage{
		Op:       protocol.OpWelcome,
		NodeID:   h.cfg.NodeID,
		ServerTs: time.Now().UnixMilli(),
	})
	return c
}

// Serve runs the connection to completion (blocks).
func (c *Client) Serve() { c.serve() }

func (h *Hub) register(c *Client) {
	s := h.shards[c.id&h.idMask]
	s.mu.Lock()
	s.clients[c.id] = c
	s.mu.Unlock()
}

func (h *Hub) unregister(c *Client) {
	s := h.shards[c.id&h.idMask]
	s.mu.Lock()
	if _, ok := s.clients[c.id]; !ok {
		s.mu.Unlock()
		return
	}
	delete(s.clients, c.id)
	s.mu.Unlock()
	h.m.ConnActive.Dec()

	// Remove all of this client's subscriptions from the index, releasing bus
	// interest for any topic that now has zero local subscribers.
	c.mu.Lock()
	topics := make([]string, 0, len(c.subs))
	for t := range c.subs {
		topics = append(topics, t)
	}
	c.subs = nil
	c.mu.Unlock()

	for _, t := range topics {
		if last := h.index.remove(t, c); last {
			_ = h.bus.Unsubscribe(t)
		}
		h.m.SubsActive.Dec()
	}
}

func (h *Hub) subscribe(c *Client, topics []string, reqID string) {
	if len(topics) == 0 {
		c.sendError(protocol.CodeBadRequest, reqID, "no topics")
		return
	}
	added := make([]string, 0, len(topics))
	c.mu.Lock()
	for _, t := range topics {
		if t == "" {
			continue
		}
		if _, ok := c.subs[t]; ok {
			continue
		}
		if len(c.subs) >= h.cfg.MaxTopicsPerConn {
			c.mu.Unlock()
			c.sendError(protocol.CodeTooManyTopics, reqID, "topic limit reached")
			// still register what we added so far
			h.applyAdded(c, added, reqID)
			return
		}
		c.subs[t] = struct{}{}
		added = append(added, t)
	}
	c.mu.Unlock()
	h.applyAdded(c, added, reqID)
}

// applyAdded wires newly-added topics into the index/bus and acks with the
// current per-topic high-water seq so the client knows its starting cursor.
func (h *Hub) applyAdded(c *Client, added []string, reqID string) {
	if len(added) == 0 {
		return
	}
	cursor := make(map[string]uint64, len(added))
	for _, t := range added {
		if first := h.index.add(t, c); first {
			_ = h.bus.Subscribe(t)
		}
		h.m.SubsActive.Inc()
		if _, high, ok := h.history.since(t, ^uint64(0)); ok {
			cursor[t] = high
		}
	}
	c.sendControl(protocol.ServerMessage{
		Op:     protocol.OpAck,
		NodeID: h.cfg.NodeID,
		ReqID:  reqID,
		Topics: added,
		Cursor: cursor,
	})
}

func (h *Hub) unsubscribe(c *Client, topics []string, reqID string) {
	removed := make([]string, 0, len(topics))
	c.mu.Lock()
	for _, t := range topics {
		if _, ok := c.subs[t]; ok {
			delete(c.subs, t)
			removed = append(removed, t)
		}
	}
	c.mu.Unlock()
	for _, t := range removed {
		if last := h.index.remove(t, c); last {
			_ = h.bus.Unsubscribe(t)
		}
		h.m.SubsActive.Dec()
	}
	c.sendControl(protocol.ServerMessage{Op: protocol.OpAck, NodeID: h.cfg.NodeID, ReqID: reqID, Topics: removed})
}

// resume replays the gap between each cursor and the current high-water seq from
// per-topic history. Where the gap is too old to serve, it tells the client to
// re-snapshot that topic.
func (h *Hub) resume(c *Client, cursors map[string]uint64, reqID string) {
	h.m.ResumeReq.Inc()
	if len(cursors) == 0 {
		c.sendError(protocol.CodeBadRequest, reqID, "no cursors")
		return
	}
	newCursor := make(map[string]uint64, len(cursors))
	for topic, cur := range cursors {
		items, high, ok := h.history.since(topic, cur)
		if !ok {
			h.m.ResumeUnrecoverable.Inc()
			c.sendControl(protocol.ServerMessage{
				Op:     protocol.OpSnapshot,
				NodeID: h.cfg.NodeID,
				Topics: []string{topic},
				Code:   protocol.CodeGapUnrecoverable,
				Reason: "gap evicted from history; re-snapshot required",
			})
			continue
		}
		for _, it := range items {
			c.q.pushData(topic, it.mt, it.data)
		}
		h.m.ResumeGapFilled.Inc()
		newCursor[topic] = high
	}
	c.sendControl(protocol.ServerMessage{Op: protocol.OpAck, NodeID: h.cfg.NodeID, ReqID: reqID, Cursor: newCursor})
}

// ConnCount returns the number of active connections (for /readyz admission).
func (h *Hub) ConnCount() int64 { return h.m.ConnActive.Value() }

// Drain notifies every connected client that this node is going away, spreading
// reconnects across [0, jitter) to avoid a synchronized reconnect storm. It does
// NOT close sockets — that happens after the drain window so in-flight frames
// flush and clients have time to reconnect elsewhere first.
func (h *Hub) Drain(jitter time.Duration) {
	jitterMs := int(jitter.Milliseconds())
	if jitterMs < 1 {
		jitterMs = 1
	}
	h.forEachClient(func(c *Client) {
		c.goAway(rand.IntN(jitterMs))
	})
}

// CloseAll force-closes every connection. Called after the drain window.
func (h *Hub) CloseAll() {
	h.forEachClient(func(c *Client) { c.close() })
}

func (h *Hub) forEachClient(fn func(*Client)) {
	for _, s := range h.shards {
		s.mu.RLock()
		for _, c := range s.clients {
			fn(c)
		}
		s.mu.RUnlock()
	}
}

// Stop tears down the dispatch pipeline. Call after CloseAll.
func (h *Hub) Stop() {
	h.cancel()
	for _, ch := range h.workers {
		close(ch)
	}
	h.wg.Wait()
}

// --- small helpers ---------------------------------------------------------

func nextPow2(n int) int {
	p := 1
	for p < n {
		p <<= 1
	}
	return p
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// runtimeWorkers sizes the dispatch worker pool to the available parallelism.
func runtimeWorkers() int { return runtime.GOMAXPROCS(0) }
