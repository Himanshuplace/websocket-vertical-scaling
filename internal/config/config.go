// Package config centralizes all runtime configuration.
//
// Everything is sourced from environment variables so the same binary can be
// shipped unchanged through dev/staging/prod and configured by Kubernetes
// ConfigMaps/Secrets. There are no flags and no config files on the hot path:
// 12-factor style keeps the container image immutable and the blast radius of a
// bad config small (it lives in the ConfigMap, not the image).
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config is the fully-resolved configuration for one gateway process.
type Config struct {
	// Identity -------------------------------------------------------------
	// NodeID uniquely identifies this gateway instance across the fleet. It is
	// embedded in every server->client control frame so a client (and our logs)
	// can tell which node it is pinned to. In Kubernetes we default it to the
	// pod name via the downward API.
	NodeID string

	// Listeners ------------------------------------------------------------
	WSAddr    string // public WebSocket listener, e.g. ":8080"
	AdminAddr string // private listener for /healthz,/readyz,/metrics, e.g. ":9090"

	// WebSocket tuning -----------------------------------------------------
	ReadTimeout    time.Duration // max idle before we consider a peer dead
	WriteTimeout   time.Duration // max time a single frame write may block
	PingInterval   time.Duration // how often we send WS ping frames
	MaxMessageSize int64         // max inbound frame payload (DoS guard)
	HandshakeTO    time.Duration // max time for the HTTP upgrade handshake

	// Per-connection backpressure -----------------------------------------
	// SendQueueSize bounds the outbound buffer of EACH client. A slow client
	// can never consume more than this much memory, and can never slow the
	// broadcast fan-out (we never block on a slow socket).
	SendQueueSize int
	// DropPolicy decides what happens when a client's queue is full:
	//   "conflate"    -> keep only the latest message per topic (ideal for prices)
	//   "drop_oldest" -> ring-buffer semantics, drop the head
	//   "disconnect"  -> kill the slow consumer (ideal for ordered/lossless feeds)
	DropPolicy string

	// Hub sharding ---------------------------------------------------------
	// Connection and subscription maps are split into this many shards to avoid
	// a single global lock becoming the bottleneck at millions of connections.
	// Should be a power of two and comfortably exceed GOMAXPROCS.
	HubShards   int
	IndexShards int

	// History / resume -----------------------------------------------------
	// We keep the last HistoryDepth messages PER TOPIC so a reconnecting client
	// can replay the gap (seq-based) instead of cold-starting with a snapshot.
	HistoryDepth int

	// Message bus ----------------------------------------------------------
	BusKind  string   // "local" | "mesh" | "redis" | "nats"
	BusPeers []string // for "mesh": addresses of peer gateways' bus ports
	BusAddr  string   // for "mesh": this node's bus listen address, e.g. ":7000"
	RedisURL string   // for "redis"
	NATSURL  string   // for "nats"

	// Wire format ----------------------------------------------------------
	WireFormat string // "json" | "binary" — encoding of market-data ticks

	// Auth -----------------------------------------------------------------
	AuthEnabled bool
	JWTSecret   string // HS256 shared secret
	JWTLeeway   time.Duration
	// AllowedOrigins gates the WebSocket Origin header (browser CSRF defense).
	// Empty = allow any origin (dev only). In prod set to your web origins.
	AllowedOrigins []string

	// SimulateSymbols, when non-empty AND BusKind=local, makes the gateway run
	// an embedded market-data simulator so a single process is a full demo.
	SimulateSymbols []string
	SimulateRate    int // ticks per symbol per second for the embedded simulator

	// Lifecycle ------------------------------------------------------------
	// DrainTimeout is how long we keep serving after SIGTERM before forcing
	// sockets closed. Must be < Kubernetes terminationGracePeriodSeconds.
	DrainTimeout time.Duration
	// GoAwayJitter spreads client-initiated reconnects during drain so the
	// fleet does not get a synchronized reconnect storm (thundering herd).
	GoAwayJitter time.Duration

	// Capacity -------------------------------------------------------------
	// MaxConnections makes /readyz fail once reached so the load balancer stops
	// sending new connections to a saturated node (admission control).
	MaxConnections int
	// MaxTopicsPerConn bounds how many topics a single client may subscribe to,
	// capping the per-connection memory and the cost of its disconnect cleanup.
	MaxTopicsPerConn int
}

// Load reads configuration from the environment, applying production-sane
// defaults. It returns an error only for values that cannot be defaulted
// safely (e.g. auth enabled with no secret).
func Load() (*Config, error) {
	c := &Config{
		NodeID:    envStr("NODE_ID", hostnameOr("gateway")),
		WSAddr:    envStr("WS_ADDR", ":8080"),
		AdminAddr: envStr("ADMIN_ADDR", ":9090"),

		ReadTimeout:    envDur("READ_TIMEOUT", 70*time.Second),
		WriteTimeout:   envDur("WRITE_TIMEOUT", 10*time.Second),
		PingInterval:   envDur("PING_INTERVAL", 30*time.Second),
		MaxMessageSize: int64(envInt("MAX_MESSAGE_SIZE", 64*1024)),
		HandshakeTO:    envDur("HANDSHAKE_TIMEOUT", 5*time.Second),

		SendQueueSize: envInt("SEND_QUEUE_SIZE", 1024),
		DropPolicy:    envStr("DROP_POLICY", "conflate"),

		HubShards:   envInt("HUB_SHARDS", 256),
		IndexShards: envInt("INDEX_SHARDS", 256),

		HistoryDepth: envInt("HISTORY_DEPTH", 1024),

		BusKind:  envStr("BUS_KIND", "local"),
		BusPeers: envCSV("BUS_PEERS"),
		BusAddr:  envStr("BUS_ADDR", ":7000"),
		RedisURL: envStr("REDIS_URL", "redis://127.0.0.1:6379/0"),
		NATSURL:  envStr("NATS_URL", "nats://127.0.0.1:4222"),

		WireFormat: envStr("WIRE_FORMAT", "json"),

		AuthEnabled:    envBool("AUTH_ENABLED", false),
		JWTSecret:      envStr("JWT_SECRET", ""),
		JWTLeeway:      envDur("JWT_LEEWAY", 30*time.Second),
		AllowedOrigins: envCSV("ALLOWED_ORIGINS"),

		SimulateSymbols: envCSV("SIMULATE_SYMBOLS"),
		SimulateRate:    envInt("SIMULATE_RATE", 10),

		DrainTimeout: envDur("DRAIN_TIMEOUT", 25*time.Second),
		GoAwayJitter: envDur("GOAWAY_JITTER", 5*time.Second),

		MaxConnections:   envInt("MAX_CONNECTIONS", 250_000),
		MaxTopicsPerConn: envInt("MAX_TOPICS_PER_CONN", 10_000),
	}

	if err := c.validate(); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *Config) validate() error {
	if c.AuthEnabled && c.JWTSecret == "" {
		return fmt.Errorf("AUTH_ENABLED=true but JWT_SECRET is empty")
	}
	switch c.DropPolicy {
	case "conflate", "drop_oldest", "disconnect":
	default:
		return fmt.Errorf("invalid DROP_POLICY %q", c.DropPolicy)
	}
	switch c.WireFormat {
	case "json", "binary":
	default:
		return fmt.Errorf("invalid WIRE_FORMAT %q", c.WireFormat)
	}
	switch c.BusKind {
	case "local", "mesh", "redis", "nats":
	default:
		return fmt.Errorf("invalid BUS_KIND %q", c.BusKind)
	}
	if c.HubShards <= 0 || (c.HubShards&(c.HubShards-1)) != 0 {
		return fmt.Errorf("HUB_SHARDS must be a positive power of two, got %d", c.HubShards)
	}
	if c.IndexShards <= 0 || (c.IndexShards&(c.IndexShards-1)) != 0 {
		return fmt.Errorf("INDEX_SHARDS must be a positive power of two, got %d", c.IndexShards)
	}
	if c.DrainTimeout <= 0 {
		return fmt.Errorf("DRAIN_TIMEOUT must be > 0")
	}
	return nil
}

// --- small env helpers (stdlib only) ---------------------------------------

func envStr(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	if v, ok := os.LookupEnv(key); ok {
		if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
			return n
		}
	}
	return def
}

func envBool(key string, def bool) bool {
	if v, ok := os.LookupEnv(key); ok {
		if b, err := strconv.ParseBool(strings.TrimSpace(v)); err == nil {
			return b
		}
	}
	return def
}

func envDur(key string, def time.Duration) time.Duration {
	if v, ok := os.LookupEnv(key); ok {
		if d, err := time.ParseDuration(strings.TrimSpace(v)); err == nil {
			return d
		}
	}
	return def
}

func envCSV(key string) []string {
	v, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(v) == "" {
		return nil
	}
	parts := strings.Split(v, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func hostnameOr(def string) string {
	if h, err := os.Hostname(); err == nil && h != "" {
		return h
	}
	return def
}
