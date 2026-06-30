package bus

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hchavda/wsfanout/internal/config"
)

func init() { Register("mesh", newMesh) }

// meshBus is a zero-dependency broadcast overlay over plain TCP. It is a
// FULL-MESH design and deliberately simple:
//
//   - Each node DIALS every peer in BUS_PEERS; those connections are write-only.
//   - Each node ACCEPTS connections on BUS_ADDR; those connections are read-only.
//   - Publish() delivers locally (if interested) and writes the record to every
//     dialed peer. Received records are delivered locally and NEVER re-forwarded.
//
// Because Publish reaches every node in exactly one hop, there is no relay and
// therefore no possibility of routing loops or duplicate delivery — but it
// REQUIRES full connectivity (N nodes => N*(N-1) connections). That is fine for
// a handful of gateways and a market-data publisher; it does NOT scale to
// hundreds of nodes. At that point use Redis/NATS, which do interest-based
// routing server-side. The mesh exists to prove the architecture end-to-end
// with nothing but the standard library. See docs/03-broadcast-bus.md.
type meshBus struct {
	out chan Message

	mu       sync.RWMutex
	interest map[string]struct{}

	peers []*meshPeer
	ln    net.Listener

	ctx    context.Context
	cancel context.CancelFunc
	log    *slog.Logger

	droppedLocal atomic.Uint64
	droppedPeer  atomic.Uint64
	peersUp      atomic.Int64
}

const (
	meshOutBuffer  = 1 << 16
	meshPeerBuffer = 1 << 14
	meshMaxRecord  = 16 << 20 // hard cap to bound an attacker/garbage peer
)

func newMesh(cfg *config.Config) (Bus, error) {
	ctx, cancel := context.WithCancel(context.Background())
	b := &meshBus{
		out:      make(chan Message, meshOutBuffer),
		interest: make(map[string]struct{}),
		ctx:      ctx,
		cancel:   cancel,
		log:      slog.Default().With("component", "mesh-bus"),
	}

	ln, err := net.Listen("tcp", cfg.BusAddr)
	if err != nil {
		cancel()
		return nil, err
	}
	b.ln = ln
	go b.acceptLoop()

	for _, addr := range cfg.BusPeers {
		p := &meshPeer{addr: addr, send: make(chan []byte, meshPeerBuffer), bus: b}
		b.peers = append(b.peers, p)
		go p.run()
	}

	go b.reportLoop()
	return b, nil
}

func (b *meshBus) Publish(ctx context.Context, m Message) error {
	b.deliverLocal(m)
	rec := encodeRecord(m)
	for _, p := range b.peers {
		select {
		case p.send <- rec:
		default:
			// Peer is slow or disconnected: drop rather than stall the
			// publisher. Lost messages are recovered via seq-based resume.
			b.droppedPeer.Add(1)
		}
	}
	return nil
}

func (b *meshBus) deliverLocal(m Message) {
	b.mu.RLock()
	_, want := b.interest[m.Topic]
	b.mu.RUnlock()
	if !want {
		return
	}
	select {
	case b.out <- m:
	default:
		b.droppedLocal.Add(1)
	}
}

func (b *meshBus) Subscribe(topic string) error {
	b.mu.Lock()
	b.interest[topic] = struct{}{}
	b.mu.Unlock()
	return nil
}

func (b *meshBus) Unsubscribe(topic string) error {
	b.mu.Lock()
	delete(b.interest, topic)
	b.mu.Unlock()
	return nil
}

func (b *meshBus) Messages() <-chan Message { return b.out }

func (b *meshBus) Close() error {
	b.cancel()
	if b.ln != nil {
		_ = b.ln.Close()
	}
	return nil
}

func (b *meshBus) acceptLoop() {
	for {
		conn, err := b.ln.Accept()
		if err != nil {
			if b.ctx.Err() != nil {
				return // closing
			}
			b.log.Warn("accept failed", "err", err)
			time.Sleep(50 * time.Millisecond)
			continue
		}
		tuneTCP(conn)
		go b.handleInbound(conn)
	}
}

func (b *meshBus) handleInbound(conn net.Conn) {
	defer conn.Close()
	br := bufio.NewReaderSize(conn, 64<<10)
	for {
		if b.ctx.Err() != nil {
			return
		}
		m, err := readRecord(br)
		if err != nil {
			if !errors.Is(err, io.EOF) && b.ctx.Err() == nil {
				b.log.Debug("inbound read ended", "peer", conn.RemoteAddr().String(), "err", err)
			}
			return
		}
		b.deliverLocal(m)
	}
}

func (b *meshBus) reportLoop() {
	t := time.NewTicker(30 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-b.ctx.Done():
			return
		case <-t.C:
			dl, dp := b.droppedLocal.Swap(0), b.droppedPeer.Swap(0)
			if dl > 0 || dp > 0 {
				b.log.Warn("mesh drops in last 30s", "local_overflow", dl, "peer_overflow", dp)
			}
		}
	}
}

// PeersUp reports how many dialed peers are currently connected (for /readyz).
func (b *meshBus) PeersUp() int64 { return b.peersUp.Load() }

// ---- dialed peer ----------------------------------------------------------

type meshPeer struct {
	addr string
	send chan []byte
	bus  *meshBus
}

func (p *meshPeer) run() {
	backoff := 250 * time.Millisecond
	const maxBackoff = 5 * time.Second
	for {
		if p.bus.ctx.Err() != nil {
			return
		}
		conn, err := net.DialTimeout("tcp", p.addr, 3*time.Second)
		if err != nil {
			p.bus.log.Debug("peer dial failed", "peer", p.addr, "err", err, "retry_in", backoff)
			if sleepCtx(p.bus.ctx, backoff) {
				return
			}
			backoff = min(backoff*2, maxBackoff)
			continue
		}
		tuneTCP(conn)
		p.bus.peersUp.Add(1)
		p.bus.log.Info("peer connected", "peer", p.addr)
		backoff = 250 * time.Millisecond

		err = p.writeLoop(conn)
		_ = conn.Close()
		p.bus.peersUp.Add(-1)
		if p.bus.ctx.Err() != nil {
			return
		}
		p.bus.log.Warn("peer disconnected", "peer", p.addr, "err", err)
	}
}

// writeLoop drains the send channel onto the socket. It coalesces: after taking
// one record it greedily drains everything else already queued into the bufio
// writer before a single Flush. Under load this batches many records per
// syscall (high throughput); when idle it flushes immediately (low latency).
func (p *meshPeer) writeLoop(conn net.Conn) error {
	bw := bufio.NewWriterSize(conn, 64<<10)
	for {
		select {
		case <-p.bus.ctx.Done():
			return nil
		case rec := <-p.send:
			_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if _, err := bw.Write(rec); err != nil {
				return err
			}
		drain:
			for {
				select {
				case more := <-p.send:
					if _, err := bw.Write(more); err != nil {
						return err
					}
				default:
					break drain
				}
			}
			if err := bw.Flush(); err != nil {
				return err
			}
		}
	}
}

// ---- wire record ----------------------------------------------------------
//
//	[u32 recLen]
//	[u16 topicLen][topic][u64 seq][i64 ts][u32 payloadLen][payload]

func encodeRecord(m Message) []byte {
	recLen := 2 + len(m.Topic) + 8 + 8 + 4 + len(m.Payload)
	buf := make([]byte, 4+recLen)
	binary.BigEndian.PutUint32(buf, uint32(recLen))
	off := 4
	binary.BigEndian.PutUint16(buf[off:], uint16(len(m.Topic)))
	off += 2
	off += copy(buf[off:], m.Topic)
	binary.BigEndian.PutUint64(buf[off:], m.Seq)
	off += 8
	binary.BigEndian.PutUint64(buf[off:], uint64(m.TsNanos))
	off += 8
	binary.BigEndian.PutUint32(buf[off:], uint32(len(m.Payload)))
	off += 4
	copy(buf[off:], m.Payload)
	return buf
}

func readRecord(br *bufio.Reader) (Message, error) {
	var lenbuf [4]byte
	if _, err := io.ReadFull(br, lenbuf[:]); err != nil {
		return Message{}, err
	}
	recLen := int(binary.BigEndian.Uint32(lenbuf[:]))
	if recLen < 2+8+8+4 || recLen > meshMaxRecord {
		return Message{}, errors.New("mesh: record length out of range")
	}
	buf := make([]byte, recLen)
	if _, err := io.ReadFull(br, buf); err != nil {
		return Message{}, err
	}
	off := 0
	topicLen := int(binary.BigEndian.Uint16(buf[off:]))
	off += 2
	if off+topicLen+8+8+4 > recLen {
		return Message{}, errors.New("mesh: malformed record")
	}
	topic := string(buf[off : off+topicLen])
	off += topicLen
	seq := binary.BigEndian.Uint64(buf[off:])
	off += 8
	ts := int64(binary.BigEndian.Uint64(buf[off:]))
	off += 8
	payloadLen := int(binary.BigEndian.Uint32(buf[off:]))
	off += 4
	if off+payloadLen != recLen {
		return Message{}, errors.New("mesh: payload length mismatch")
	}
	payload := buf[off : off+payloadLen] // backed by this record's own buffer
	return Message{Topic: topic, Seq: seq, TsNanos: ts, Payload: payload}, nil
}

// ---- helpers --------------------------------------------------------------

func tuneTCP(conn net.Conn) {
	tc, ok := conn.(*net.TCPConn)
	if !ok {
		return
	}
	// TCP keepalive lets us detect half-open peers (a node that vanished without
	// a FIN — power loss, cable pull, NAT eviction) instead of blocking forever.
	_ = tc.SetKeepAlive(true)
	_ = tc.SetKeepAlivePeriod(15 * time.Second)
	// Inter-node links are latency-sensitive; disable Nagle so small records go
	// out immediately (we do our own batching in writeLoop).
	_ = tc.SetNoDelay(true)
}

// sleepCtx sleeps for d or until ctx is cancelled; returns true if cancelled.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return true
	case <-t.C:
		return false
	}
}
