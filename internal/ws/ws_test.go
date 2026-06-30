package ws

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// echoServer upgrades and echoes every data message back.
func echoServer(maxMsg int64) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		c, err := Upgrade(w, r, UpgradeOptions{
			MaxMessageSize: maxMsg,
			ReadTimeout:    3 * time.Second,
			WriteTimeout:   3 * time.Second,
		})
		if err != nil {
			return
		}
		for {
			mt, data, err := c.ReadMessage()
			if err != nil {
				return
			}
			if err := c.WriteMessage(mt, data); err != nil {
				return
			}
		}
	}
}

func wsURL(ts *httptest.Server) string { return strings.Replace(ts.URL, "http", "ws", 1) }

func TestHandshakeAndRoundTrip(t *testing.T) {
	ts := httptest.NewServer(echoServer(1 << 20))
	defer ts.Close()

	conn, err := Dial(wsURL(ts), DialOptions{ReadTimeout: 3 * time.Second, WriteTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.CloseNow()

	// Small text (7-bit length).
	if err := conn.WriteMessage(TextMessage, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	mt, data, err := conn.ReadMessage()
	if err != nil || mt != TextMessage || string(data) != "hello" {
		t.Fatalf("text roundtrip: mt=%d data=%q err=%v", mt, data, err)
	}

	// Large binary (>125 and >65535 to exercise 16/64-bit length paths).
	big := bytes.Repeat([]byte{0x7f}, 70_000)
	if err := conn.WriteMessage(BinaryMessage, big); err != nil {
		t.Fatal(err)
	}
	mt, data, err = conn.ReadMessage()
	if err != nil || mt != BinaryMessage || !bytes.Equal(data, big) {
		t.Fatalf("binary roundtrip failed: mt=%d len=%d err=%v", mt, len(data), err)
	}

	if err := conn.Close(CloseNormal, "bye"); err != nil {
		t.Fatalf("close: %v", err)
	}
}

func TestMaxMessageSizeRejected(t *testing.T) {
	ts := httptest.NewServer(echoServer(10)) // tiny cap
	defer ts.Close()

	conn, err := Dial(wsURL(ts), DialOptions{ReadTimeout: 3 * time.Second, WriteTimeout: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()

	_ = conn.WriteMessage(BinaryMessage, bytes.Repeat([]byte{1}, 20))
	_, _, err = conn.ReadMessage()
	var ce *CloseError
	if !errors.As(err, &ce) || ce.Code != CloseMessageTooBig {
		t.Fatalf("want CloseMessageTooBig, got %v", err)
	}
}

// TestReadFragmented checks that a multi-frame message is reassembled, including
// an interleaved control frame between fragments (allowed by RFC 6455).
func TestReadFragmented(t *testing.T) {
	cli, srv := net.Pipe()
	defer cli.Close()
	// The server answers the interleaved ping with a pong; drain the client side
	// so that write does not block on the synchronous pipe.
	go func() { _, _ = io.Copy(io.Discard, cli) }()
	sc := newConn(srv, bufio.NewReader(srv), bufio.NewWriter(srv), true, 1<<20, 2*time.Second, 2*time.Second)

	type res struct {
		mt   MessageType
		data string
		err  error
	}
	resc := make(chan res, 1)
	go func() {
		mt, data, err := sc.ReadMessage()
		resc <- res{mt, string(data), err}
	}()

	w := bufio.NewWriter(cli)
	w.Write(clientFrame(opText, false, []byte("Hel")))
	w.Write(clientFrame(opPing, true, []byte("x"))) // control frame mid-message
	w.Write(clientFrame(opContinuation, true, []byte("lo")))
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}

	select {
	case r := <-resc:
		if r.err != nil {
			t.Fatalf("read: %v", r.err)
		}
		if r.mt != TextMessage || r.data != "Hello" {
			t.Fatalf("got mt=%d data=%q, want TextMessage 'Hello'", r.mt, r.data)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout")
	}
}

func TestUnmaskedClientFrameRejected(t *testing.T) {
	cli, srv := net.Pipe()
	defer cli.Close()
	// The server replies to the protocol violation with a close frame; drain the
	// client side so that write does not block on the synchronous pipe.
	go func() { _, _ = io.Copy(io.Discard, cli) }()
	sc := newConn(srv, bufio.NewReader(srv), bufio.NewWriter(srv), true, 1<<20, 2*time.Second, 2*time.Second)

	errc := make(chan error, 1)
	go func() {
		_, _, err := sc.ReadMessage()
		errc <- err
	}()

	// Unmasked text frame from a "client": server must reject (RFC 6455 §5.1).
	w := bufio.NewWriter(cli)
	w.Write([]byte{0x81, 0x03, 'a', 'b', 'c'}) // FIN+text, len=3, no mask bit
	w.Flush()

	select {
	case err := <-errc:
		var ce *CloseError
		if !errors.As(err, &ce) || ce.Code != CloseProtocolError {
			t.Fatalf("want CloseProtocolError, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout")
	}
}

// clientFrame builds a masked client->server frame (test helper).
func clientFrame(opcode byte, fin bool, payload []byte) []byte {
	key := [4]byte{0xAA, 0xBB, 0xCC, 0xDD}
	b0 := opcode
	if fin {
		b0 |= 0x80
	}
	out := []byte{b0, byte(len(payload)) | 0x80}
	out = append(out, key[:]...)
	for i, c := range payload {
		out = append(out, c^key[i&3])
	}
	return out
}
