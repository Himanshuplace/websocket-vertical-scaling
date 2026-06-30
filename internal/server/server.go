// Package server is the HTTP/WebSocket front door and the process lifecycle
// owner. It exposes two listeners:
//
//   - public  (WS_ADDR):    the /ws upgrade endpoint clients connect to.
//   - admin   (ADMIN_ADDR): /healthz, /readyz, /metrics — scraped by Prometheus
//     and probed by Kubernetes/HAProxy. Kept on a separate port so it is never
//     exposed to the internet and never competes with client traffic.
//
// The lifecycle is the part most systems get wrong. See Shutdown for the
// connection-draining sequence that makes rolling deploys invisible to users.
package server

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"log/slog"

	"github.com/hchavda/wsfanout/internal/auth"
	"github.com/hchavda/wsfanout/internal/bus"
	"github.com/hchavda/wsfanout/internal/config"
	"github.com/hchavda/wsfanout/internal/hub"
	"github.com/hchavda/wsfanout/internal/metrics"
	"github.com/hchavda/wsfanout/internal/ws"
)

// Server wires the listeners to the hub.
type Server struct {
	cfg      *config.Config
	hub      *hub.Hub
	bus      bus.Bus
	m        *metrics.Metrics
	verifier *auth.Verifier
	log      *slog.Logger

	public *http.Server
	admin  *http.Server

	draining atomic.Bool
}

// New constructs the server. The hub must already be Run().
func New(cfg *config.Config, h *hub.Hub, b bus.Bus, m *metrics.Metrics, log *slog.Logger) *Server {
	s := &Server{cfg: cfg, hub: h, bus: b, m: m, log: log}
	if cfg.AuthEnabled {
		s.verifier = auth.NewVerifier(cfg.JWTSecret, cfg.JWTLeeway)
	}

	pubMux := http.NewServeMux()
	pubMux.HandleFunc("/ws", s.handleWS)
	pubMux.HandleFunc("/", s.handleRoot)

	adminMux := http.NewServeMux()
	adminMux.HandleFunc("/healthz", s.handleHealthz)
	adminMux.HandleFunc("/readyz", s.handleReadyz)
	adminMux.Handle("/metrics", m.Handler())

	s.public = &http.Server{
		Addr:    cfg.WSAddr,
		Handler: pubMux,
		// Bound the time a peer may take to send the upgrade request: a cheap
		// Slowloris defense for the handshake (post-upgrade we manage deadlines
		// per frame in the ws package).
		ReadHeaderTimeout: cfg.HandshakeTO,
	}
	s.admin = &http.Server{Addr: cfg.AdminAddr, Handler: adminMux, ReadHeaderTimeout: 5 * time.Second}
	return s
}

// Start begins serving on both listeners. It returns once the listeners are up;
// serve errors are delivered on the returned channel.
func (s *Server) Start() <-chan error {
	errc := make(chan error, 2)
	go func() {
		s.log.Info("admin listener up", "addr", s.cfg.AdminAddr)
		if err := s.admin.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errc <- err
		}
	}()
	go func() {
		s.log.Info("public ws listener up", "addr", s.cfg.WSAddr)
		if err := s.public.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errc <- err
		}
	}()
	return errc
}

// handleWS authenticates, admits, upgrades, and hands the connection to the hub.
// Everything that can reject a client happens BEFORE the upgrade so a rejected
// peer never costs us a goroutine, a buffer, or a hub slot.
func (s *Server) handleWS(w http.ResponseWriter, r *http.Request) {
	if s.draining.Load() {
		s.m.ConnRejected.Inc("draining")
		http.Error(w, "draining", http.StatusServiceUnavailable)
		return
	}
	if s.hub.ConnCount() >= int64(s.cfg.MaxConnections) {
		// Admission control: shed load at the door rather than melt down. The
		// LB should already have stopped routing here via /readyz, but this is
		// the backstop.
		s.m.ConnRejected.Inc("capacity")
		http.Error(w, "at capacity", http.StatusServiceUnavailable)
		return
	}
	if !s.checkOrigin(r) {
		s.m.ConnRejected.Inc("origin")
		http.Error(w, "forbidden origin", http.StatusForbidden)
		return
	}

	subject, subproto, err := s.authenticate(r)
	if err != nil {
		s.m.ConnRejected.Inc("auth")
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	conn, err := ws.Upgrade(w, r, ws.UpgradeOptions{
		Subprotocol:    subproto,
		MaxMessageSize: s.cfg.MaxMessageSize,
		ReadTimeout:    s.cfg.ReadTimeout,
		WriteTimeout:   s.cfg.WriteTimeout,
	})
	if err != nil {
		// Upgrade already wrote an HTTP error response.
		s.m.ConnRejected.Inc("upgrade")
		return
	}

	c := s.hub.NewClient(conn, subject)
	c.Serve() // blocks on this goroutine until the connection ends
}

// authenticate extracts and verifies the bearer token. Browsers cannot set
// custom headers on a WebSocket, so we accept the token three ways:
//   - Authorization: Bearer <jwt>        (non-browser clients)
//   - ?token=<jwt>                        (simple, but tokens can leak in logs)
//   - Sec-WebSocket-Protocol: bearer.<jwt> (the browser-friendly convention)
//
// When the token arrives as a subprotocol we MUST echo that exact subprotocol
// back or the browser fails the handshake.
func (s *Server) authenticate(r *http.Request) (subject, subproto string, err error) {
	if !s.cfg.AuthEnabled {
		return "anonymous", "", nil
	}
	token := ""
	if h := r.Header.Get("Authorization"); strings.HasPrefix(h, "Bearer ") {
		token = strings.TrimPrefix(h, "Bearer ")
	} else if t := r.URL.Query().Get("token"); t != "" {
		token = t
	} else {
		for _, p := range ws.RequestedSubprotocols(r) {
			if strings.HasPrefix(p, "bearer.") {
				token = strings.TrimPrefix(p, "bearer.")
				subproto = p
				break
			}
		}
	}
	if token == "" {
		return "", "", errors.New("no token")
	}
	claims, err := s.verifier.Verify(token, time.Now())
	if err != nil {
		return "", "", err
	}
	return claims.Subject, subproto, nil
}

// checkOrigin enforces the Origin allowlist (browser CSRF defense). A missing
// Origin (non-browser client, e.g. the load generator) is allowed; a present
// but non-allowlisted Origin is rejected.
func (s *Server) checkOrigin(r *http.Request) bool {
	if len(s.cfg.AllowedOrigins) == 0 {
		return true
	}
	o := r.Header.Get("Origin")
	if o == "" {
		return true
	}
	for _, a := range s.cfg.AllowedOrigins {
		if a == o || a == "*" {
			return true
		}
	}
	return false
}

func (s *Server) handleRoot(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain")
	_, _ = w.Write([]byte("wsfanout gateway " + s.cfg.NodeID + "\nconnect to /ws\n"))
}

// handleHealthz is liveness: is the process running? It must NOT depend on
// dependencies (bus, etc.) — a failing liveness probe makes Kubernetes RESTART
// the pod, and you never want a Redis blip to restart every gateway at once.
func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

// handleReadyz is readiness: should the LB send this node NEW connections? It
// returns 503 when draining or at capacity, which removes the node from the LB
// pool WITHOUT killing existing connections. This is the hook that makes rolling
// deploys and graceful drain work.
func (s *Server) handleReadyz(w http.ResponseWriter, _ *http.Request) {
	if s.draining.Load() {
		http.Error(w, "draining", http.StatusServiceUnavailable)
		return
	}
	if s.hub.ConnCount() >= int64(s.cfg.MaxConnections) {
		http.Error(w, "at capacity", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ready"))
}

// Shutdown runs the graceful drain sequence. Ordering is everything:
//
//  1. Flip readiness to 503 so the LB/Kubernetes stop sending NEW connections.
//  2. Stop the public listener (no new upgrades) — existing hijacked conns are
//     untracked by http.Server, so this returns immediately.
//  3. Tell every connected client "goaway, reconnect" with jittered backoff, so
//     they migrate to other nodes BEFORE we cut them (minimal reconnect pain,
//     no synchronized storm).
//  4. Wait up to DrainTimeout for connections to leave on their own.
//  5. Force-close the stragglers, stop the dispatch pipeline, close the bus.
//
// The whole sequence must finish within Kubernetes' terminationGracePeriod.
func (s *Server) Shutdown(ctx context.Context) {
	s.log.Info("shutdown: begin drain")
	s.draining.Store(true)

	// (2) Stop accepting new upgrades. Quick context — hijacked conns untracked.
	quick, cancel := context.WithTimeout(ctx, 2*time.Second)
	_ = s.public.Shutdown(quick)
	cancel()

	// Give the LB a moment to observe the readiness failure before we start
	// telling clients to leave (belt-and-suspenders alongside a preStop hook).
	sleepCtx(ctx, 2*time.Second)

	// (3) Ask clients to reconnect elsewhere, staggered.
	s.log.Info("shutdown: announcing goaway to clients", "active", s.hub.ConnCount())
	s.hub.Drain(s.cfg.GoAwayJitter)

	// (4) Wait for the fleet to migrate them off this node.
	deadline := time.Now().Add(s.cfg.DrainTimeout)
	for time.Now().Before(deadline) {
		if s.hub.ConnCount() == 0 {
			break
		}
		sleepCtx(ctx, 200*time.Millisecond)
		if ctx.Err() != nil {
			break
		}
	}

	// (5) Force-close remaining, tear down.
	remaining := s.hub.ConnCount()
	s.log.Info("shutdown: closing remaining connections", "remaining", remaining)
	s.hub.CloseAll()
	s.hub.Stop()
	_ = s.bus.Close()
	_ = s.admin.Shutdown(ctx)
	s.log.Info("shutdown: complete")
}

func sleepCtx(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
