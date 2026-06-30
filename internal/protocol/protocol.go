// Package protocol defines the application-level messages exchanged over the
// WebSocket connection, sitting ON TOP of RFC 6455 frames.
//
// Two planes are intentionally separated:
//
//   - Control plane (client<->server): subscribe / unsubscribe / resume / acks /
//     errors / goaway. Low volume, human-debuggable, always JSON text frames.
//   - Data plane  (server->client): market-data ticks. High volume; carried in
//     WebSocket *binary* frames and encoded as either JSON (debuggable) or a
//     compact fixed-layout binary record (bandwidth/CPU optimal). See codec.go.
//
// Keeping the two planes distinct means we can optimize the 99.99% (ticks)
// aggressively without making the rare control messages unreadable.
package protocol

// ---- Control plane: client -> server --------------------------------------

// Client op codes.
const (
	OpSubscribe   = "subscribe"   // add topics to this connection's interest set
	OpUnsubscribe = "unsubscribe" // remove topics
	OpResume      = "resume"      // replay gap since the given per-topic cursors
	OpPing        = "ping"        // application-level ping (distinct from WS ping)
)

// ClientMessage is the JSON envelope a client sends on the control plane.
//
// We keep it flat and small. ReqID lets a client correlate an Ack/Error with
// the request that caused it (useful for idempotent retries).
type ClientMessage struct {
	Op     string            `json:"op"`
	Topics []string          `json:"topics,omitempty"`
	Cursor map[string]uint64 `json:"cursor,omitempty"` // topic -> last seq the client has
	ReqID  string            `json:"req_id,omitempty"`
}

// ---- Control plane: server -> client --------------------------------------

// Server op codes.
const (
	OpWelcome  = "welcome"  // sent immediately after a successful upgrade
	OpAck      = "ack"      // positive ack for a control request
	OpError    = "error"    // negative ack / protocol error
	OpSnapshot = "snapshot" // tells client the requested gap is gone; re-snapshot
	OpGoAway   = "goaway"   // node is draining; client should reconnect elsewhere
	OpPong     = "pong"     // reply to an application-level ping
)

// Error/close codes carried in ServerMessage.Code. These are application codes,
// distinct from RFC 6455 close codes (which live in the ws package).
const (
	CodeOK               = 0
	CodeBadRequest       = 4000
	CodeUnauthorized     = 4001
	CodeRateLimited      = 4002
	CodeTooManyTopics    = 4003
	CodeGapUnrecoverable = 4004
	CodeInternal         = 5000
)

// ServerMessage is the JSON envelope for every control-plane message the server
// emits. Data-plane ticks do NOT use this envelope (they are binary frames).
type ServerMessage struct {
	Op       string            `json:"op"`
	NodeID   string            `json:"node_id,omitempty"`
	ReqID    string            `json:"req_id,omitempty"`
	Code     int               `json:"code,omitempty"`
	Reason   string            `json:"reason,omitempty"`
	Topics   []string          `json:"topics,omitempty"`
	Cursor   map[string]uint64 `json:"cursor,omitempty"`   // current per-topic high-water seq
	RetryMs  int               `json:"retry_ms,omitempty"` // hint for goaway backoff
	ServerTs int64             `json:"server_ts,omitempty"`
}

// ---- Data plane: the tick -------------------------------------------------

// Tick is one market-data update for a single symbol.
//
// PriceE4 is a FIXED-POINT integer: the real price multiplied by 10_000. We
// never put money in a float64 on the wire: floats are non-associative, their
// decimal representation is lossy, and two languages can disagree on the last
// digit. Fixed-point integers are exact, deterministic, and cheaper to encode.
//
// Seq is the per-symbol monotonic sequence number assigned at ingest. It is the
// backbone of ordering, gap detection, dedup, and resume — see
// docs/04-subscriptions-ordering-delivery.md.
type Tick struct {
	Symbol  string `json:"s"`
	Seq     uint64 `json:"q"`
	PriceE4 int64  `json:"p"` // price * 10_000
	TsNanos int64  `json:"t"` // exchange/ingest timestamp, unix nanos
}

// Price returns the human-readable price as a float (display only — never use
// the float for arithmetic or comparisons).
func (t Tick) Price() float64 { return float64(t.PriceE4) / 10_000 }
