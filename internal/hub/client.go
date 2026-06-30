package hub

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/hchavda/wsfanout/internal/protocol"
	"github.com/hchavda/wsfanout/internal/ws"
)

// Client is one end-user WebSocket connection.
//
// It follows the classic, robust two-goroutine model:
//
//	readPump  — the ONLY goroutine that reads the socket. Parses control
//	            messages (subscribe/resume/...) and applies them.
//	writePump — the ONLY goroutine that writes the socket. Drains the send
//	            queue in batches and emits periodic pings.
//
// Two goroutines per connection is simple and correct but costs ~2 stacks of
// memory each; at a few hundred thousand connections per node that is the right
// trade. To push past ~500k/node you switch to an epoll/event-loop model
// (gobwas/ws + a poller) where a small worker pool services millions of fds —
// the hub/index/queue code here is unchanged; only this file's I/O loop is.
// See docs/07-performance-and-internals.md.
type Client struct {
	id   uint64
	hub  *Hub
	conn *ws.Conn
	sub  string // authenticated subject (user id), "" if auth disabled

	q *sendQueue

	mu   sync.Mutex
	subs map[string]struct{} // topics this client is subscribed to

	ctx       context.Context
	cancel    context.CancelFunc
	writeDone chan struct{}
	closeOnce sync.Once
}

// serve runs the connection until it closes. It is called on the HTTP handler's
// goroutine (which already exists), so a connection costs exactly one ADDITIONAL
// goroutine (the write pump).
func (c *Client) serve() {
	go c.writePump()
	c.readPump() // blocks
	c.close()
	<-c.writeDone
}

func (c *Client) readPump() {
	for {
		mt, data, err := c.conn.ReadMessage()
		if err != nil {
			c.recordCloseReason(err)
			return
		}
		// Clients only speak the control plane. A data/binary frame from a
		// client is unexpected; ignore it rather than trust it.
		if mt != ws.TextMessage {
			continue
		}
		c.handleControl(data)
	}
}

func (c *Client) handleControl(data []byte) {
	var msg protocol.ClientMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		c.sendError(protocol.CodeBadRequest, "", "invalid JSON")
		return
	}
	switch msg.Op {
	case protocol.OpSubscribe:
		c.hub.subscribe(c, msg.Topics, msg.ReqID)
	case protocol.OpUnsubscribe:
		c.hub.unsubscribe(c, msg.Topics, msg.ReqID)
	case protocol.OpResume:
		c.hub.resume(c, msg.Cursor, msg.ReqID)
	case protocol.OpPing:
		c.sendControl(protocol.ServerMessage{Op: protocol.OpPong, ReqID: msg.ReqID, NodeID: c.hub.cfg.NodeID})
	default:
		c.sendError(protocol.CodeBadRequest, msg.ReqID, "unknown op")
	}
}

func (c *Client) writePump() {
	defer close(c.writeDone)
	ping := time.NewTicker(c.hub.cfg.PingInterval)
	defer ping.Stop()
	batch := make([]outItem, 64)

	for {
		select {
		case <-c.ctx.Done():
			return
		case <-ping.C:
			if err := c.conn.Ping(); err != nil {
				c.close()
				return
			}
		case <-c.q.wake:
			// Drain everything currently queued into the buffered writer, then
			// flush ONCE. Under load this turns N frames into ~1 syscall; when
			// idle it flushes immediately, so latency is unaffected.
			wrote := false
			for {
				n, dead := c.q.pop(batch)
				if dead {
					// Slow-consumer disconnect (PolicyDisconnect) or queue closed.
					c.hub.m.ConnClosed.Inc("slow")
					c.close()
					return
				}
				if n == 0 {
					break
				}
				for i := 0; i < n; i++ {
					it := batch[i]
					if err := c.conn.WriteMessageNoFlush(it.mt, it.data); err != nil {
						c.close()
						return
					}
					c.hub.m.BytesSent.Add(uint64(len(it.data)))
				}
				wrote = true
			}
			if wrote {
				if err := c.conn.Flush(); err != nil {
					c.close()
					return
				}
			}
		}
	}
}

// --- control-plane senders -------------------------------------------------

func (c *Client) sendControl(m protocol.ServerMessage) {
	b, err := json.Marshal(m)
	if err != nil {
		return
	}
	c.q.pushControl(b)
}

func (c *Client) sendError(code int, reqID, reason string) {
	c.sendControl(protocol.ServerMessage{
		Op:     protocol.OpError,
		Code:   code,
		ReqID:  reqID,
		Reason: reason,
		NodeID: c.hub.cfg.NodeID,
	})
}

// goAway tells the client this node is draining and it should reconnect (the LB
// will route it elsewhere). retryMs carries jittered backoff so the fleet does
// not get a synchronized reconnect storm.
func (c *Client) goAway(retryMs int) {
	c.sendControl(protocol.ServerMessage{
		Op:      protocol.OpGoAway,
		NodeID:  c.hub.cfg.NodeID,
		RetryMs: retryMs,
		Reason:  "server draining",
	})
}

// --- lifecycle -------------------------------------------------------------

func (c *Client) close() {
	c.closeOnce.Do(func() {
		c.cancel()
		c.hub.unregister(c) // removes from registry + index + bus unsubscribe
		c.q.close()
		_ = c.conn.Close(ws.CloseGoingAway, "")
	})
}

func (c *Client) recordCloseReason(err error) {
	switch {
	case errors.Is(err, ws.ErrClosed):
		c.hub.m.ConnClosed.Inc("client")
	default:
		var ce *ws.CloseError
		if errors.As(err, &ce) {
			c.hub.m.ConnClosed.Inc("protocol")
		} else {
			c.hub.m.ConnClosed.Inc("error")
		}
	}
}
