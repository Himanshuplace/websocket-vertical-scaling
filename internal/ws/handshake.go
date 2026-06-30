package ws

import (
	"bufio"
	"crypto/rand"
	"crypto/sha1"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// randReader is the source of masking keys / client nonces. crypto/rand is
// required by RFC 6455 for client masking keys (they must be unpredictable).
var randReader = rand.Reader

// guid is the magic value from RFC 6455 §1.3 used to derive the accept key.
const guid = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

func acceptKey(clientKey string) string {
	h := sha1.New()
	_, _ = h.Write([]byte(clientKey))
	_, _ = h.Write([]byte(guid))
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

// UpgradeOptions tune a server-side upgrade.
type UpgradeOptions struct {
	// Subprotocol, if non-empty, is echoed in Sec-WebSocket-Protocol. The
	// handler is responsible for choosing a value the client actually offered
	// (use RequestedSubprotocols to inspect them) — e.g. carrying a bearer
	// token as a subprotocol is a common browser workaround for the inability
	// to set Authorization headers on a WebSocket.
	Subprotocol    string
	MaxMessageSize int64
	ReadTimeout    time.Duration
	WriteTimeout   time.Duration
}

// RequestedSubprotocols returns the protocols the client offered, in order.
func RequestedSubprotocols(r *http.Request) []string {
	h := r.Header.Get("Sec-WebSocket-Protocol")
	if h == "" {
		return nil
	}
	parts := strings.Split(h, ",")
	for i := range parts {
		parts[i] = strings.TrimSpace(parts[i])
	}
	return parts
}

// Upgrade validates the HTTP/1.1 upgrade request, completes the handshake by
// hijacking the connection, and returns a server-mode Conn.
//
// We use net/http for the handshake (so the same listener can also serve
// /healthz etc. and so L7 load balancers see a normal HTTP request) and then
// hijack the raw socket for framing. The bufio.Reader returned by Hijack is
// reused so any bytes the client pipelined after the handshake are not lost.
func Upgrade(w http.ResponseWriter, r *http.Request, opts UpgradeOptions) (*Conn, error) {
	if r.Method != http.MethodGet {
		return nil, fail(w, http.StatusMethodNotAllowed, "websocket: GET required")
	}
	if !headerContainsToken(r.Header, "Connection", "upgrade") {
		return nil, fail(w, http.StatusBadRequest, "websocket: missing Connection: upgrade")
	}
	if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
		return nil, fail(w, http.StatusBadRequest, "websocket: Upgrade header must be 'websocket'")
	}
	if r.Header.Get("Sec-WebSocket-Version") != "13" {
		w.Header().Set("Sec-WebSocket-Version", "13")
		return nil, fail(w, http.StatusBadRequest, "websocket: unsupported version")
	}
	key := r.Header.Get("Sec-WebSocket-Key")
	if key == "" {
		return nil, fail(w, http.StatusBadRequest, "websocket: missing Sec-WebSocket-Key")
	}

	hj, ok := w.(http.Hijacker)
	if !ok {
		return nil, fail(w, http.StatusInternalServerError, "websocket: response writer is not a Hijacker")
	}
	netConn, brw, err := hj.Hijack()
	if err != nil {
		return nil, fmt.Errorf("websocket: hijack failed: %w", err)
	}

	// Build and flush the 101 response by hand. Keep-alive/idle deadlines are
	// cleared; from here we manage deadlines per frame.
	_ = netConn.SetDeadline(time.Time{})
	var b strings.Builder
	b.WriteString("HTTP/1.1 101 Switching Protocols\r\n")
	b.WriteString("Upgrade: websocket\r\n")
	b.WriteString("Connection: Upgrade\r\n")
	b.WriteString("Sec-WebSocket-Accept: ")
	b.WriteString(acceptKey(key))
	b.WriteString("\r\n")
	if opts.Subprotocol != "" {
		b.WriteString("Sec-WebSocket-Protocol: ")
		b.WriteString(opts.Subprotocol)
		b.WriteString("\r\n")
	}
	b.WriteString("\r\n")
	if _, err := brw.WriteString(b.String()); err != nil {
		_ = netConn.Close()
		return nil, fmt.Errorf("websocket: write handshake: %w", err)
	}
	if err := brw.Flush(); err != nil {
		_ = netConn.Close()
		return nil, fmt.Errorf("websocket: flush handshake: %w", err)
	}

	return newConn(netConn, brw.Reader, brw.Writer, true, opts.MaxMessageSize, opts.ReadTimeout, opts.WriteTimeout), nil
}

// DialOptions tune a client-side dial.
type DialOptions struct {
	MaxMessageSize int64
	ReadTimeout    time.Duration
	WriteTimeout   time.Duration
	DialTimeout    time.Duration
	Header         http.Header // extra request headers (e.g. Authorization)
}

// Dial connects to a ws:// endpoint and returns a client-mode Conn. It exists
// for the load generator and integration tests; it intentionally supports only
// plaintext ws:// (terminate TLS at HAProxy/the LB — see docs/08-observability-and-security.md).
func Dial(rawURL string, opts DialOptions) (*Conn, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, err
	}
	if u.Scheme != "ws" {
		return nil, fmt.Errorf("websocket: only ws:// supported by Dial, got %q", u.Scheme)
	}
	host := u.Host
	if u.Port() == "" {
		host = net.JoinHostPort(u.Hostname(), "80")
	}
	dt := opts.DialTimeout
	if dt == 0 {
		dt = 5 * time.Second
	}
	netConn, err := net.DialTimeout("tcp", host, dt)
	if err != nil {
		return nil, err
	}

	// Client nonce (16 random bytes, base64).
	var nonce [16]byte
	if _, err := randReader.Read(nonce[:]); err != nil {
		_ = netConn.Close()
		return nil, err
	}
	clientKey := base64.StdEncoding.EncodeToString(nonce[:])

	path := u.RequestURI()
	if path == "" {
		path = "/"
	}
	var req strings.Builder
	fmt.Fprintf(&req, "GET %s HTTP/1.1\r\n", path)
	fmt.Fprintf(&req, "Host: %s\r\n", u.Host)
	req.WriteString("Upgrade: websocket\r\n")
	req.WriteString("Connection: Upgrade\r\n")
	fmt.Fprintf(&req, "Sec-WebSocket-Key: %s\r\n", clientKey)
	req.WriteString("Sec-WebSocket-Version: 13\r\n")
	for k, vals := range opts.Header {
		for _, v := range vals {
			fmt.Fprintf(&req, "%s: %s\r\n", k, v)
		}
	}
	req.WriteString("\r\n")

	bw := bufio.NewWriter(netConn)
	if _, err := bw.WriteString(req.String()); err != nil {
		_ = netConn.Close()
		return nil, err
	}
	if err := bw.Flush(); err != nil {
		_ = netConn.Close()
		return nil, err
	}

	br := bufio.NewReader(netConn)
	resp, err := http.ReadResponse(br, &http.Request{Method: "GET"})
	if err != nil {
		_ = netConn.Close()
		return nil, err
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		_ = netConn.Close()
		return nil, fmt.Errorf("websocket: unexpected status %d", resp.StatusCode)
	}
	if got := resp.Header.Get("Sec-WebSocket-Accept"); got != acceptKey(clientKey) {
		_ = netConn.Close()
		return nil, fmt.Errorf("websocket: bad Sec-WebSocket-Accept")
	}

	return newConn(netConn, br, bw, false, opts.MaxMessageSize, opts.ReadTimeout, opts.WriteTimeout), nil
}

// --- small HTTP helpers ----------------------------------------------------

func headerContainsToken(h http.Header, key, token string) bool {
	for _, v := range h.Values(key) {
		for _, part := range strings.Split(v, ",") {
			if strings.EqualFold(strings.TrimSpace(part), token) {
				return true
			}
		}
	}
	return false
}

func fail(w http.ResponseWriter, status int, msg string) error {
	http.Error(w, msg, status)
	return errors.New(msg)
}
