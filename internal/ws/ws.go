// Package ws is a small, dependency-free RFC 6455 WebSocket implementation.
//
// Why hand-roll it instead of importing gorilla/coder/gobwas?
//
//  1. First principles. A broadcasting gateway lives or dies on how it frames,
//     masks, buffers, and flushes bytes. Owning that code means we can reason
//     about every allocation and every syscall on the hot path.
//  2. Zero dependencies. The whole core compiles and runs on the standard
//     library, which keeps the supply chain tiny and the build verifiable.
//  3. Control. We deliberately do NOT fragment outbound frames, we write the
//     frame header and the (already-encoded) payload back-to-back, and on the
//     server path we never copy the payload — it is written straight to the
//     socket buffer.
//
// Scope: this is a SERVER-first implementation (it also speaks client for the
// load generator and tests). It implements exactly what a broadcasting gateway
// needs: text/binary data frames, fragmentation on read, ping/pong/close
// control frames, strict masking rules, and size/idle limits. It does NOT
// implement permessage-deflate (compression is better handled per-message at
// the application layer — see docs/07-performance-and-internals.md — and RSV
// bits are rejected).
package ws

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// Opcodes (RFC 6455 §5.2).
const (
	opContinuation = 0x0
	opText         = 0x1
	opBinary       = 0x2
	opClose        = 0x8
	opPing         = 0x9
	opPong         = 0xA
)

// MessageType is what ReadMessage reports for a data message.
type MessageType int

const (
	// TextMessage is a UTF-8 payload (we use it for the JSON control plane).
	TextMessage MessageType = 1
	// BinaryMessage is an opaque payload (we use it for market-data ticks).
	BinaryMessage MessageType = 2
)

// Close codes (RFC 6455 §7.4.1).
const (
	CloseNormal          = 1000
	CloseGoingAway       = 1001
	CloseProtocolError   = 1002
	CloseUnsupportedData = 1003
	ClosePolicyViolation = 1008
	CloseMessageTooBig   = 1009
	CloseInternalError   = 1011
)

// ErrClosed is returned by ReadMessage when the peer initiated a clean close
// handshake. Callers should treat it as a normal end-of-stream, not an error.
var ErrClosed = errors.New("ws: connection closed by peer")

// CloseError carries the code/reason from a peer close frame for callers that
// want to log or react to specific close reasons.
type CloseError struct {
	Code   int
	Reason string
}

func (e *CloseError) Error() string {
	return fmt.Sprintf("ws: closed by peer code=%d reason=%q", e.Code, e.Reason)
}

// Conn is a single WebSocket connection. It is safe for ONE reader goroutine
// and ONE writer goroutine to use concurrently (the classic read-pump /
// write-pump split). All write methods are additionally serialized by an
// internal mutex so the read pump can safely emit pong/close control frames
// while the write pump is sending data.
type Conn struct {
	raw net.Conn
	br  *bufio.Reader
	bw  *bufio.Writer

	isServer bool

	maxMessageSize int64
	readTimeout    time.Duration
	writeTimeout   time.Duration

	wmu    sync.Mutex // serializes all writes (data + control)
	closed atomic.Bool

	// fragmentation state (read side only; single reader => no lock needed)
	fragType MessageType
	fragBuf  []byte
}

func newConn(raw net.Conn, br *bufio.Reader, bw *bufio.Writer, server bool, maxMsg int64, rt, wt time.Duration) *Conn {
	if maxMsg <= 0 {
		maxMsg = 1 << 20 // 1 MiB sane default
	}
	return &Conn{
		raw:            raw,
		br:             br,
		bw:             bw,
		isServer:       server,
		maxMessageSize: maxMsg,
		readTimeout:    rt,
		writeTimeout:   wt,
	}
}

// RemoteAddr returns the peer address.
func (c *Conn) RemoteAddr() net.Addr { return c.raw.RemoteAddr() }

// ReadMessage reads the next *data* message, transparently handling control
// frames (it answers pings with pongs, ignores pongs, and performs the close
// handshake). Fragmented messages are reassembled. Any received frame resets
// the read idle deadline, so a peer that is actively sending or ponging stays
// alive.
//
// Returns ErrClosed on a clean peer close, *CloseError if the peer sent a
// close with a non-normal code, or a transport error otherwise.
func (c *Conn) ReadMessage() (MessageType, []byte, error) {
	for {
		fin, opcode, payload, err := c.readFrame()
		if err != nil {
			return 0, nil, err
		}
		switch opcode {
		case opPing:
			// Per RFC, answer with a pong echoing the application data.
			if werr := c.writeControl(opPong, payload); werr != nil {
				return 0, nil, werr
			}
		case opPong:
			// Liveness signal; the deadline was already reset in readFrame.
		case opClose:
			code, reason := parseClose(payload)
			// Echo the close to complete the handshake, then we are done.
			_ = c.writeControl(opClose, payload)
			c.closed.Store(true)
			_ = c.raw.Close()
			if code == CloseNormal || code == CloseGoingAway || code == 0 {
				return 0, nil, ErrClosed
			}
			return 0, nil, &CloseError{Code: code, Reason: reason}

		case opText, opBinary:
			if c.fragBuf != nil {
				return 0, nil, c.fail(CloseProtocolError, "new data frame before continuation finished")
			}
			if fin {
				return MessageType(opcode), payload, nil
			}
			// Start of a fragmented message.
			c.fragType = MessageType(opcode)
			c.fragBuf = append(c.fragBuf[:0], payload...)

		case opContinuation:
			if c.fragBuf == nil {
				return 0, nil, c.fail(CloseProtocolError, "continuation without start frame")
			}
			if int64(len(c.fragBuf))+int64(len(payload)) > c.maxMessageSize {
				return 0, nil, c.fail(CloseMessageTooBig, "fragmented message exceeds limit")
			}
			c.fragBuf = append(c.fragBuf, payload...)
			if fin {
				msg := c.fragBuf
				c.fragBuf = nil
				return c.fragType, msg, nil
			}
		default:
			return 0, nil, c.fail(CloseProtocolError, "unknown opcode")
		}
	}
}

// readFrame reads a single frame, enforcing all framing rules. It resets the
// read deadline before blocking so a silent peer is detected within readTimeout.
func (c *Conn) readFrame() (fin bool, opcode byte, payload []byte, err error) {
	if c.readTimeout > 0 {
		_ = c.raw.SetReadDeadline(time.Now().Add(c.readTimeout))
	}

	var hdr [2]byte
	if _, err = io.ReadFull(c.br, hdr[:]); err != nil {
		return
	}
	b0, b1 := hdr[0], hdr[1]

	fin = b0&0x80 != 0
	if b0&0x70 != 0 {
		// RSV1-3 must be zero: we negotiated no extensions.
		return false, 0, nil, c.fail(CloseProtocolError, "non-zero RSV bits")
	}
	opcode = b0 & 0x0f
	masked := b1&0x80 != 0
	length := int64(b1 & 0x7f)

	switch length {
	case 126:
		var ext [2]byte
		if _, err = io.ReadFull(c.br, ext[:]); err != nil {
			return
		}
		length = int64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err = io.ReadFull(c.br, ext[:]); err != nil {
			return
		}
		u := binary.BigEndian.Uint64(ext[:])
		if u>>63 == 1 {
			return false, 0, nil, c.fail(CloseProtocolError, "frame length high bit set")
		}
		length = int64(u)
	}

	// Control frames must be short and unfragmented (RFC 6455 §5.5).
	if opcode >= opClose {
		if !fin || length > 125 {
			return false, 0, nil, c.fail(CloseProtocolError, "invalid control frame")
		}
	}

	// Masking rules: clients MUST mask, servers MUST NOT (RFC 6455 §5.1).
	if c.isServer && !masked {
		return false, 0, nil, c.fail(CloseProtocolError, "client frame not masked")
	}
	if !c.isServer && masked {
		return false, 0, nil, c.fail(CloseProtocolError, "server frame must not be masked")
	}

	if length > c.maxMessageSize {
		return false, 0, nil, c.fail(CloseMessageTooBig, "frame exceeds max message size")
	}

	var maskKey [4]byte
	if masked {
		if _, err = io.ReadFull(c.br, maskKey[:]); err != nil {
			return
		}
	}

	payload = make([]byte, length)
	if _, err = io.ReadFull(c.br, payload); err != nil {
		return
	}
	if masked {
		// Unmask in place. This XOR loop vectorizes well; for the control
		// plane (tiny frames) it is negligible.
		for i := range payload {
			payload[i] ^= maskKey[i&3]
		}
	}
	return fin, opcode, payload, nil
}

// WriteMessage sends a complete data message as a single unfragmented frame.
// For the server this writes the frame header and the payload back-to-back with
// no payload copy. mt must be TextMessage or BinaryMessage.
func (c *Conn) WriteMessage(mt MessageType, payload []byte) error {
	if c.closed.Load() {
		return net.ErrClosed
	}
	return c.writeFrame(byte(mt), payload, true)
}

// WriteMessageNoFlush writes a data frame into the buffered writer WITHOUT
// flushing to the socket. The write pump uses this to coalesce a whole drained
// batch into the bufio buffer and then call Flush() once — many frames, few
// syscalls under load, while still flushing immediately when idle. Must be
// paired with Flush().
func (c *Conn) WriteMessageNoFlush(mt MessageType, payload []byte) error {
	if c.closed.Load() {
		return net.ErrClosed
	}
	return c.writeFrame(byte(mt), payload, false)
}

// Flush flushes any buffered outbound frames to the socket.
func (c *Conn) Flush() error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	if c.writeTimeout > 0 {
		_ = c.raw.SetWriteDeadline(time.Now().Add(c.writeTimeout))
	}
	return c.bw.Flush()
}

// WriteControl sends a ping or pong control frame.
func (c *Conn) WriteControl(opcode byte, payload []byte) error {
	if opcode != opPing && opcode != opPong {
		return errors.New("ws: WriteControl only supports ping/pong")
	}
	return c.writeControl(opcode, payload)
}

// Ping sends an empty ping frame. The write pump calls this on a ticker; the
// peer's pong resets our read deadline and proves the path is alive end to end.
func (c *Conn) Ping() error { return c.writeControl(opPing, nil) }

func (c *Conn) writeControl(opcode byte, payload []byte) error {
	if len(payload) > 125 {
		payload = payload[:125]
	}
	// Control frames flush immediately — they are correctness-critical and rare.
	return c.writeFrame(opcode, payload, true)
}

// writeFrame is the single funnel for all outbound frames. The mutex makes it
// safe for the read pump (pong/close) and the write pump (data) to call it
// concurrently. When flush is false the bytes are left in the bufio buffer so a
// caller can batch many frames per syscall and flush once (see Flush).
func (c *Conn) writeFrame(opcode byte, payload []byte, flush bool) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()

	if c.writeTimeout > 0 {
		_ = c.raw.SetWriteDeadline(time.Now().Add(c.writeTimeout))
	}

	var hdr [14]byte
	hdr[0] = 0x80 | opcode // FIN set; we never fragment outbound
	n := len(payload)
	idx := 2
	switch {
	case n <= 125:
		hdr[1] = byte(n)
	case n <= 0xFFFF:
		hdr[1] = 126
		binary.BigEndian.PutUint16(hdr[2:], uint16(n))
		idx = 4
	default:
		hdr[1] = 127
		binary.BigEndian.PutUint64(hdr[2:], uint64(n))
		idx = 10
	}

	if c.isServer {
		// Server path: no masking, no payload copy.
		if _, err := c.bw.Write(hdr[:idx]); err != nil {
			return err
		}
		if _, err := c.bw.Write(payload); err != nil {
			return err
		}
		if flush {
			return c.bw.Flush()
		}
		return nil
	}

	// Client path (load generator / tests): RFC requires masking.
	var key [4]byte
	if _, err := io.ReadFull(randReader, key[:]); err != nil {
		return err
	}
	hdr[1] |= 0x80
	copy(hdr[idx:], key[:])
	idx += 4
	if _, err := c.bw.Write(hdr[:idx]); err != nil {
		return err
	}
	masked := make([]byte, n)
	for i := 0; i < n; i++ {
		masked[i] = payload[i] ^ key[i&3]
	}
	if _, err := c.bw.Write(masked); err != nil {
		return err
	}
	if flush {
		return c.bw.Flush()
	}
	return nil
}

// Close performs a best-effort clean close handshake and shuts the socket.
func (c *Conn) Close(code int, reason string) error {
	if c.closed.Swap(true) {
		return nil
	}
	buf := make([]byte, 2+len(reason))
	binary.BigEndian.PutUint16(buf, uint16(code))
	copy(buf[2:], reason)
	_ = c.writeFrame(opClose, buf, true)
	return c.raw.Close()
}

// CloseNow drops the socket immediately without a close handshake. Used when a
// node is being killed and there is no time for graceful teardown.
func (c *Conn) CloseNow() error {
	c.closed.Store(true)
	return c.raw.Close()
}

// fail sends a close frame with the given protocol code and returns an error so
// the read loop unwinds.
func (c *Conn) fail(code int, reason string) error {
	_ = c.Close(code, reason)
	return &CloseError{Code: code, Reason: reason}
}

func parseClose(payload []byte) (int, string) {
	if len(payload) < 2 {
		return 0, ""
	}
	return int(binary.BigEndian.Uint16(payload)), string(payload[2:])
}
