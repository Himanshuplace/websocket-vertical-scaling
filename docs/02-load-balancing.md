# 02 — Load Balancing WebSockets (HAProxy)

> Scope: how `wsfanout` puts an L7 load balancer in front of a fleet of stateless
> gateways and keeps **millions of long-lived sockets** alive across reloads,
> rollouts, node failures and capacity limits — without dropping a single frame
> it didn't have to.
>
> Ground truth for everything below (read these, not your memory of "how LBs work"):
>
> | File | What it pins down |
> |------|-------------------|
> | `deploy/haproxy/haproxy.cfg` | every LB directive quoted here |
> | `internal/server/server.go` | `/healthz`, `/readyz`, admission, `Shutdown()` drain ordering |
> | `internal/config/config.go` | the timeout/capacity defaults |
> | `internal/ws/handshake.go` | the actual 101 bytes + `acceptKey()` |
> | `internal/ws/ws.go` | per-frame read/write deadlines, ping/pong |
> | `internal/hub/client.go` | the 30s ping ticker, `goAway` |
> | `deploy/k8s/30-gateway.yaml` | k8s probes, `preStop`, `terminationGracePeriod` |
> | `deploy/k8s/10-configmap.yaml` | the **prod** values (which differ from defaults) |

WebSocket load balancing is not "HTTP load balancing with a longer timeout." It
is a different beast because the connection is **born as HTTP and then stops
being HTTP**. Almost every WS-behind-an-LB outage traces to a config that was
correct for request/response HTTP and catastrophic for a connection that lives
for hours. This doc derives each choice from first principles and ties it to a
line in `haproxy.cfg`.

---

## 0. The numbers this system actually runs with

Everything downstream depends on these. Defaults are from `config.go`; the prod
column is from the Kubernetes ConfigMap (`10-configmap.yaml`) — note where they
diverge, because the *prod* number is the one that bites.

| Knob | Env var / directive | Default (`config.go`) | Prod (`configmap`) | Layer |
|------|--------------------|----------------------|--------------------|-------|
| WS listener | `WS_ADDR` | `:8080` | `:8080` | gateway (public) |
| Admin listener | `ADMIN_ADDR` | `:9090` | `:9090` | gateway (private) |
| Handshake timeout | `HANDSHAKE_TIMEOUT` | `5s` | (default) | gateway `ReadHeaderTimeout` |
| App ping interval | `PING_INTERVAL` | `30s` | `30s` | gateway write pump |
| Read idle timeout | `READ_TIMEOUT` | `70s` | `70s` | gateway read pump |
| Write timeout | `WRITE_TIMEOUT` | `10s` | (default) | gateway per-frame |
| Per-pod admission ceiling | `MAX_CONNECTIONS` | `250000` | **`150000`** | gateway `/readyz` |
| Drain window | `DRAIN_TIMEOUT` | `25s` | `25s` | gateway `Shutdown()` |
| Reconnect jitter | `GOAWAY_JITTER` | `5s` | **`8s`** | gateway `Drain()` |
| LB tunnel timeout | `timeout tunnel` | — | **`1h`** | HAProxy |
| LB handshake guard | `timeout http-request` | — | `10s` | HAProxy |
| LB pre-upgrade client/server | `timeout client`/`server` | — | `60s` | HAProxy |
| LB per-backend cap | `default-server maxconn` | — | **`60000`** | HAProxy |
| LB global cap | `maxconn` | — | `200000` | HAProxy |
| LB check cadence | `inter / fall / rise` | — | `2s / 3 / 2` | HAProxy |
| LB warm-up | `slowstart` | — | `30s` | HAProxy |
| k8s grace period | `terminationGracePeriodSeconds` | — | `60` | Pod |
| k8s preStop | `lifecycle.preStop.sleep` | — | `10s` | Pod |

**Read this off the table now, because it's load-bearing for the rest of the
doc:** `timeout tunnel 1h` (3600s) ≫ `PING_INTERVAL 30s`, and `READ_TIMEOUT 70s`
> `2 × PING_INTERVAL`. Those two inequalities are the entire reason idle sockets
don't die. Also note the **two ceilings that don't agree**: HAProxy caps each
backend at `maxconn 60000`, but each gateway will happily admit up to
`MAX_CONNECTIONS 150000`. So at scale the *binding constraint is the LB*, not the
app — see §5 and §12.3.

---

## 1. L4 vs L7 — what each layer can even see

```
        what an L4 (TCP) LB sees            what an L7 (HTTP) LB sees
   ┌───────────────────────────────┐   ┌───────────────────────────────────┐
   │ src ip:port  dst ip:port       │   │ GET /ws HTTP/1.1                    │
   │ TCP flags, seq/ack             │   │ Host: api.example.com              │
   │ raw, possibly-TLS-encrypted    │   │ Upgrade: websocket                 │
   │ payload bytes (opaque)         │   │ Origin: https://app.example.com    │
   │                                │   │ Sec-WebSocket-Key: dGhl...         │
   │   it routes a *flow*           │   │   it routes a *request*            │
   └───────────────────────────────┘   └───────────────────────────────────┘
   knobs: 5-tuple hash, conn count,    knobs: path/header/cookie routing,
   PROXY-protocol, TLS passthrough     Origin ACL, TLS termination, httpchk,
                                       X-Forwarded-For, per-request logging
```

- **L4 (TCP)** operates on the transport layer. It picks a backend at connection
  time from the 5-tuple (and/or current load) and then **shovels bytes** for the
  life of the flow. It cannot read `Origin`, cannot route on `/ws` vs `/admin`,
  cannot speak `option httpchk`, and if TLS is end-to-end it cannot read anything
  at all. Examples: AWS NLB, GCP TCP/UDP LB, HAProxy `mode tcp`, kube-proxy.
- **L7 (HTTP)** parses the request line and headers. It can route on path/host,
  enforce an `Origin` allowlist *at the edge*, rate-limit per source, add
  `X-Forwarded-For`, terminate TLS, do real HTTP health checks, and emit a log
  line per connection. Examples: AWS ALB, HAProxy `mode http` (**this project**),
  Envoy, Nginx, GCP global HTTPS LB.

### Why does this matter *specifically* for WebSocket?

Because a WebSocket starts life as a perfectly ordinary HTTP/1.1 `GET` and an L7
LB **must recognize the `Upgrade` handshake** and then voluntarily stop being an
HTTP proxy and become a dumb tunnel. An L7 LB that doesn't understand `Upgrade`
will try to apply request/response semantics (response buffering, keep-alive
reuse, `timeout server`) to a connection that has none — and kill it. An L4 LB
sidesteps this entirely *because it never understood HTTP in the first place*;
to it, the 101 and everything after is just more bytes.

### Why `wsfanout` runs HAProxy in **`mode http`** (L7)

`haproxy.cfg` line 37: `mode http`. We deliberately pay the L7 tax to buy:

1. **Edge Origin filtering** (CSRF defense) — the commented `acl good_origin`
   block (lines 82–85) can reject forged-origin upgrades *before they ever cost a
   backend a goroutine*. This is belt-and-suspenders with the gateway's own
   `checkOrigin()` (`server.go:178`).
2. **Real readiness checks** — `option httpchk` + `GET /readyz` (lines 104–107).
   An L4 TCP check can only tell you "the port accepts a SYN," which is true of a
   gateway that is *draining* or *at capacity*. We need the LB to read **HTTP
   503**, which is an L7-only capability. (§4.)
3. **Per-source rate limiting** — the `stick-table ... conn_rate(10s)` +
   `deny deny_status 429` (lines 75–77).
4. **TLS termination** — the commented `bind *:443 ssl crt` (line 70). The
   gateways speak **plaintext only** (`haproxy.cfg` line 30: *"termination happens
   here; gateways speak plaintext internally"*; and `ws.Dial` in `handshake.go`
   refuses anything but `ws://`). So today TLS *has* to terminate at L7.

### What you'd give up / gain dropping to L4 for this exact system

| | Gain at L4 | Give up at L4 |
|--|-----------|---------------|
| Scale | ~1 FD/conn at the LB, near-zero per-conn CPU, millions of flows trivially | — |
| TLS | passthrough → LB CPU ≈ 0 | gateways must learn TLS (they don't today; `ws.Dial` is `ws://`-only) |
| Routing | — | no path/Origin/header routing at the edge |
| Health | TCP-connect or scripted `tcp-check` | no `GET /readyz` → can't distinguish "draining" from "alive" without a custom probe |
| Observability | — | no per-connection HTTP log line, no `Origin` in logs |
| Client IP | preserved natively (or PROXY proto) | (this is actually a *gain*) |

The honest read: **for raw connection scale L4 wins; for everything operational
L7 wins.** This project chose L7 because at its current scale (`maxconn 200000`)
the operational wins dominate, and because the gateways are plaintext-only so
*something* upstream must terminate TLS anyway. §5 covers when to flip.

---

## 2. The WebSocket upgrade, byte by byte, through the LB

The upgrade is three things in sequence: (a) an HTTP request the LB *parses*,
(b) a `101 Switching Protocols` the LB *forwards*, (c) an opaque tunnel the LB
*shovels*. Here is the real flow, with the actual bytes `handshake.go` writes:

```
 CLIENT                         HAProxy (mode http, :443→:8080)            GATEWAY (:8080)
   │                                     │                                      │
   │ 1. TLS ClientHello ───────────────► │  (terminates TLS here; commented     │
   │ ◄───────────── TLS handshake ────── │   bind *:443 ssl crt)                │
   │                                     │                                      │
   │ 2. GET /ws HTTP/1.1                 │                                      │
   │    Host: api.example.com            │ parses request line + headers        │
   │    Upgrade: websocket               │ ─ checks conn_rate(0) > 100 ? 429    │
   │    Connection: Upgrade              │ ─ (opt) Origin ACL                   │
   │    Sec-WebSocket-Key: dGhl...==     │ ─ picks backend via *leastconn*      │
   │    Sec-WebSocket-Version: 13   ───► │ ─ adds X-Forwarded-For ─────────────►│ ws.Upgrade() validates:
   │    Origin: https://app...           │   (timeout http-request 10s caps     │   method==GET, Connection:upgrade,
   │                                     │    how long the client may dawdle    │   Upgrade==websocket, Version==13,
   │                                     │    sending THESE headers)            │   Sec-WebSocket-Key present
   │                                     │                                      │   → http.Hijacker.Hijack()
   │                                     │                                      │
   │                                     │ ◄──── 101 Switching Protocols ───────│ writes by hand (handshake.go:96):
   │ ◄──── 101 Switching Protocols ──────│  Upgrade: websocket                  │  "HTTP/1.1 101 Switching Protocols"
   │       Sec-WebSocket-Accept: s3pP... │  Connection: Upgrade                 │  Upgrade: websocket
   │                                     │  Sec-WebSocket-Accept: s3pP...       │  Connection: Upgrade
   │  ===  HAProxy now switches to  ===  │  [Sec-WebSocket-Protocol: bearer.…]  │  Sec-WebSocket-Accept: <acceptKey>
   │  ===  TUNNEL mode; timeout     ===  │                                      │  SetDeadline(zero) — per-frame from here
   │  ===  tunnel (1h) now governs  ===  │                                      │
   │                                     │                                      │
   │ 3. ░░ masked WS frames (sub/resume) ══════════════ opaque bytes ═════════► │ readFrame(): client MUST mask
   │ ◄═══════ unmasked WS data frames (market ticks) ══ opaque bytes ══════════ │ writeFrame(): server MUST NOT mask
   │ ◄═══════ ping (every 30s) / pong ═════════════════════════════════════════ │ keeps tunnel + read deadline warm
```

### `Sec-WebSocket-Accept` — proving the server understood the handshake

This is *not* security; it's a sanity check that the peer is a real WS endpoint
and not a confused HTTP cache replaying a response. The algorithm (RFC 6455 §1.3)
is implemented verbatim in `handshake.go:24`:

```go
const guid = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

func acceptKey(clientKey string) string {
    h := sha1.New()
    h.Write([]byte(clientKey))          // the client's Sec-WebSocket-Key, base64, NOT decoded
    h.Write([]byte(guid))               // append the magic GUID
    return base64.StdEncoding.EncodeToString(h.Sum(nil))  // base64(SHA1(key + guid))
}
```

Worked example (the canonical RFC 6455 vector — you can verify by hand):

```
Sec-WebSocket-Key:    dGhlIHNhbXBsZSBub25jZQ==
        + GUID:       dGhlIHNhbXBsZSBub25jZQ==258EAFA5-E914-47DA-95CA-C5AB0DC85B11
        SHA1:         0xb37a4f2cc0625f3c692c0926f5d5d4e3...
        base64:       s3pPLMBiTxaQ9kYGzzhZRbK+xOo=
Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=
```

The client side (`handshake.go:199`) recomputes `acceptKey(clientKey)` and
**hangs up if it doesn't match** — that's how the load generator detects a proxy
that mangled the handshake.

### Why the LB *must* understand `Upgrade`, and how `timeout tunnel` takes over

Before the 101, HAProxy is a normal HTTP proxy: `timeout http-request 10s`
(`haproxy.cfg` line 48) bounds how long the client may take to deliver the
upgrade headers — a **Slowloris guard on the handshake**. (The gateway has its
*own* guard: `ReadHeaderTimeout: cfg.HandshakeTO` = 5s, `server.go:68` — defense
in depth on the HAProxy→gateway leg.)

The instant HAProxy forwards the `101`, it flips the connection to **tunnel
mode**. From that point:

- `timeout client` / `timeout server` (60s each) **no longer apply** — they
  govern *non-upgraded* HTTP only. This is the #1 misconception: operators set
  `timeout server 60s`, watch every WebSocket die at exactly 60s, and blame the
  app. The fix is understanding that **`timeout tunnel 1h` is the only inactivity
  timeout that matters post-upgrade** (`haproxy.cfg` lines 52–56).
- The connection is now opaque. HAProxy cannot see frames, cannot buffer, cannot
  log per-message. It is a bidirectional `splice()` until one side closes or
  `timeout tunnel` fires.

---

## 3. The options, compared honestly

A WS-aware comparison of everything the team evaluated. "WS-aware" = understands
the `Upgrade` handshake natively without hacks.

| Option | Layer | WS-aware | Idle/timeout behavior | Health-check model | Sticky options | TLS | Cost / ops |
|--------|-------|----------|----------------------|--------------------|----------------|-----|------------|
| **HAProxy** (this project) | L7 (or L4) | Yes (`mode http` auto-tunnels on `Upgrade`) | `timeout tunnel` (we use 1h); fully tunable | `option httpchk` → `GET /readyz`, `inter/fall/rise` | stick-table on src/cookie/hdr | terminate or passthrough | self-run; cheap; superb knobs; ~2 FD/conn |
| **Nginx** | L7 | Yes, with `proxy_set_header Upgrade/Connection` + `proxy_read_timeout` | `proxy_read_timeout` (default 60s — must raise!); `proxy_buffering off` for WS | `ngx_http_upstream` passive; active needs Plus | `ip_hash` / sticky (Plus) | terminate | self-run; the buffering/timeout footguns are infamous |
| **Envoy** | L7 | Yes (`upgrade_configs: websocket`) | `stream_idle_timeout`, `idle_timeout` per route | active + outlier detection (passive) | ring-hash / maglev consistent hash | terminate/passthrough | powerful, heavy; xDS control plane to run |
| **AWS ALB** | L7 | Yes (native WS) | **idle timeout max 4000s**, *not* unlimited; resets on bytes either way | HTTP target-group checks | app cookie / duration cookie | terminate (ACM) | managed; **billed per LCU** incl. active conns — pricey for millions of idle WS |
| **AWS NLB** | L4 | N/A (opaque) | **350s idle timeout** on TCP; no app-level keepalive awareness → app pings mandatory | TCP / HTTP(S) target check | flow hash (5-tuple) | passthrough or TLS-terminate | cheapest at scale; preserves client IP; millions of flows trivially |
| **GCP TCP/UDP LB** (passthrough NLB) | L4 | N/A | connection-oriented; relies on app keepalive | TCP/HTTP health check | client-IP affinity | passthrough | regional, very high scale, low cost |
| **GCP Global HTTPS LB** | L7 | Yes | backend-service timeout = stream timeout for WS | HTTP(S) health check | generated-cookie affinity | terminate (Google-managed certs) | global anycast VIP; great for geo; managed cost |
| **k8s `Service` ClusterIP** | L4 (kube-proxy) | N/A | iptables/IPVS conntrack; no idle mgmt | uses Pod `readinessProbe` for endpoints | `sessionAffinity: ClientIP` only | none | in-cluster only; the `gateway` Service is this (`30-gateway.yaml`) |
| **k8s `NodePort`** | L4 | N/A | as ClusterIP + node hairpin | readinessProbe → endpoints | ClientIP | none | crude edge; rarely the final answer |
| **k8s `LoadBalancer`** | L4 (cloud NLB) | N/A | inherits cloud NLB (350s on AWS) | cloud check + readinessProbe | flow hash | passthrough/terminate at cloud LB | one cloud LB per Service; `externalTrafficPolicy` matters (§10) |

**kube-proxy detail that bites WS:** in **iptables** mode kube-proxy installs
DNAT rules and load-balances *per new connection* with random/round-robin weights
— and crucially it **cannot rebalance an existing connection** and does **not**
honor `leastconn`. In **IPVS** mode you get real algorithms (`rr`, `lc`, `sh`)
and better scaling of rule evaluation, but still L4. For long-lived WS this is
why you usually put a *real* LB (HAProxy/NLB) in front of the Pods rather than
relying on the `Service` to balance — the `gateway` Service here is `ClusterIP`
precisely so HAProxy (or an Ingress) does the real balancing (`30-gateway.yaml`
line 92 comment).

### Opinionated recommendation for *millions* of long-lived WS

There is no free lunch; pick your tier count:

- **Single-tier L7 (what's in the repo today):** HAProxy `mode http`, TLS
  terminate, `leastconn`, `/readyz` checks. Best **observability + edge policy**.
  Ceiling: HAProxy holds ~2 FDs/conn and `maxconn 200000` here → plan vertical/
  horizontal HAProxy scaling past ~150–200k. Great up to low millions across a
  small HAProxy fleet.
- **Two-tier (recommended at true millions):**
  `NLB (L4, TLS passthrough or terminate) → HAProxy fleet (L7) → gateways`.
  The NLB gives you a single, infinitely-scalable, client-IP-preserving entry
  point (use **PROXY protocol v2** to carry the real client IP through HAProxy to
  the gateway), and HAProxy still gives you Origin ACLs, `conn_rate` limiting,
  `/readyz` semantics and per-conn logging. This is the repo's HAProxy config
  *unchanged*, with an NLB added for HA of the HAProxy tier.
- **Pure L4 NLB + TLS passthrough → gateways directly:** absolute cheapest and
  highest scale, but **the gateways do not speak TLS today** (`ws.Dial` is
  `ws://`-only; `haproxy.cfg` line 30). You'd have to add TLS to the Go gateway
  and reimplement edge Origin/rate-limit inside it (the Origin check already
  exists in `checkOrigin()`; `conn_rate` does not). Only do this when the L7 tax
  genuinely hurts.

My default for this codebase: **stay L7 HAProxy, add an L4 NLB in front when you
outgrow one HAProxy.** Don't go passthrough-to-gateway until TLS lives in the
gateway.

---

## 4. Balancing algorithms — and why round-robin is a trap here

```
   balance roundrobin  (WRONG for long-lived conns)        balance leastconn (chosen)
   ───────────────────────────────────────────────         ──────────────────────────
   gw1 ██████████████████  (old, full: 60k)                 gw1 ██████████  ─┐
   gw2 ██████████████████  (old, full: 60k)                 gw2 ██████████  ─┼ new conns
   gw3 ░  (just restarted, empty)                           gw3 ██████████  ─┘ flow to the
                                                                                emptiest node
   RR gives gw3 only 1/3 of NEW conns. But old conns        leastconn sends EVERY new conn
   never leave (they live for hours), so gw1/gw2 stay        to whoever holds the fewest →
   pinned near 60k while gw3 crawls up. gw3 starves;         gw3 fills first and the fleet
   the fleet is permanently lopsided after any restart.      re-levels within minutes.
```

`haproxy.cfg` line 98: **`balance leastconn`**. The reasoning, from first
principles:

- **Round-robin balances arrivals, not residents.** It is correct only when
  connections are short (request/response), so the population turns over fast and
  "who got the last N requests" approximates "who is busiest." WebSockets violate
  the premise: a connection opened at 09:00 is still there at 17:00. After a node
  restart (deploy, crash, scale-up) the recovered node starts at **0 residents**,
  but round-robin still only hands it **1/N of new arrivals** — so it can take
  *hours* to re-level, and in the meantime the old nodes sit at capacity while the
  fresh one idles. That is the **round-robin starvation trap**.
- **`leastconn` balances residents.** New connections go to whoever currently
  holds the fewest, so an empty node is filled *first* and the fleet self-heals
  after restarts and scale-ups. This is exactly the property a long-lived-socket
  fleet needs (`haproxy.cfg` lines 93–97 say this in prose).
- **`source` / consistent-hash** pins a client to a backend by hashing its IP.
  Useful for stickiness (§9) but it **re-creates the starvation problem** (a new
  node gets no existing hash buckets) and concentrates NAT'd client populations
  onto one node. We don't use it; the system is stateless so we don't need it.

### `slowstart 30s` — the necessary partner of `leastconn`

`leastconn` + a freshly-recovered node is a **thundering herd**: the node has 0
connections, so `leastconn` will try to send it *every* new connection at once,
slamming a cold process (cold caches, JIT-less Go is fine but GC/heap is cold,
bus subscriptions warming). `slowstart 30s` (`haproxy.cfg` line 119) ramps the
node's effective weight from 0→100% linearly over 30s *after* it passes health
checks (`rise 2` → ~4s of good checks first), easing it in instead of dumping the
herd. Timeline of a node rejoining:

```
t=0s   node passes 1st /readyz check
t=2s   2nd good check (inter 2s) → rise 2 satisfied → marked UP
t=2s   slowstart window begins: weight ramps 0%→100%
t=17s  ~50% weight  (leastconn still prefers it, but throttled)
t=32s  100% weight  (fully in rotation)
```

---

## 5. Health checks — the liveness/readiness split

There are two orthogonal questions, and conflating them is how you get a Redis
blip restarting your entire fleet:

| Probe | Question | Endpoint | Port | Failure consequence | Depends on bus? |
|-------|----------|----------|------|---------------------|-----------------|
| **Liveness** | "Is the process wedged? Restart it." | `/healthz` | **9090** | k8s **kills + restarts** the pod | **NO** — `handleHealthz` is an unconditional `200` (`server.go:202`) |
| **Readiness** | "Should the LB send NEW conns?" | `/readyz` | **9090** | removed from LB pool / Service endpoints, **conns survive** | NO (only `draining` + `ConnCount`) |

### Active vs passive checks

- **Active** (what we use): HAProxy *initiates* `GET /readyz` every `inter 2s`;
  `fall 3` consecutive failures mark the node DOWN (~6s worst case), `rise 2`
  successes bring it back (~4s) (`haproxy.cfg` line 119). k8s does the same
  independently: `readinessProbe` `periodSeconds: 2`, `failureThreshold: 2`
  (~4s) (`30-gateway.yaml:63`).
- **Passive** (also on): `retries 3` + `option redispatch` (`haproxy.cfg` lines
  41–42). If a *connection attempt* to a backend fails, HAProxy retries and, on
  redispatch, picks a *different* backend. This catches a node that fails between
  active checks. Note this is connection-establishment retry, **not** replay of
  WS payload — once tunneled, HAProxy can't retry frames.

### Why check `/readyz` on the ADMIN port (9090), not the WS port (8080)?

`haproxy.cfg` line 105: `http-check connect port 9090`. Three first-principles
reasons:

1. **The WS port has no honest health endpoint.** A `GET /` on 8080 returns the
   gateway banner (`handleRoot`), and `GET /ws` *expects an `Upgrade`* and will
   400 a plain probe. You don't want health checks generating half-WebSocket
   handshakes, and a 200 on `/` would lie about *readiness* (a draining node still
   serves its banner).
2. **`/readyz` encodes admission + drain state.** It returns **503** when
   `draining` or when `ConnCount() >= MaxConnections` (`server.go:211`). That's an
   L7-only signal the WS data port can't express.
3. **Isolation.** The admin listener is a separate `http.Server` on 9090
   (`server.go:70`), never internet-exposed, so health/scrape traffic never
   competes with client fan-out and is firewalled off (`server.go` package
   comment).

### The crux: 503 removes a node **without killing its tunnels**

This is the single most important interaction in the whole document.

```
   node flips draining → /readyz: 503
            │
            ▼
   HAProxy: 3 failed checks (~6s) → mark gw2 DOWN
            │
            ├─► NEW connections: never assigned to gw2 (leastconn skips DOWN)
            │
            └─► EXISTING tunnels on gw2:  ████ STILL FLOWING ████
                because we DID NOT set  on-marked-down shutdown-sessions
```

`haproxy.cfg` lines 109–113 **deliberately omit** `on-marked-down
shutdown-sessions`. With it set, marking a server down would *also* sever every
established session — which would nuke every in-flight WebSocket the instant a
node started draining, defeating graceful shutdown entirely. By omitting it, a
503 means "stop sending *new* work here" while the node runs its **own** drain on
its own schedule (`Shutdown()` → `goAway` → wait `DrainTimeout` → `CloseAll`,
`server.go:236`). The LB and the app cooperate instead of fighting. This is the
hinge that makes rolling deploys invisible — see **`docs/06-deployment-and-ha.md`**
for the full fleet-level choreography.

---

## 6. Idle timeout & keepalive — the #1 WebSocket-behind-LB bug

A WebSocket can be **alive but silent** for minutes (a quiet symbol overnight).
Every box on the path has an idle timer that wants to reap silent connections.
If any timer is shorter than your keepalive, **every socket dies on a clock**,
healthy or not, and it looks like a mysterious periodic mass-disconnect.

There are **three independent timers** on this path. They must nest correctly:

```
   ┌─────────────────────────────────────────────────────────────────────┐
   │ HAProxy  timeout tunnel = 1h (3600s)   ← reaps tunnel if NO bytes     │
   │          either direction for 1h                                      │
   │   ┌───────────────────────────────────────────────────────────────┐  │
   │   │ Gateway read deadline = READ_TIMEOUT 70s  ← reset on EVERY frame│  │
   │   │ (ws.go readFrame: SetReadDeadline(now+70s) before each read)    │  │
   │   │   ┌─────────────────────────────────────────────────────────┐  │  │
   │   │   │ App ping every PING_INTERVAL = 30s                       │  │  │
   │   │   │ (client.go writePump ticker → conn.Ping())              │  │  │
   │   │   │ peer PONG resets BOTH the 70s read deadline AND          │  │  │
   │   │   │ HAProxy's tunnel idle timer (bytes crossed the wire)     │  │  │
   │   │   └─────────────────────────────────────────────────────────┘  │  │
   │   └───────────────────────────────────────────────────────────────┘  │
   └─────────────────────────────────────────────────────────────────────┘
   correct nesting:  ping (30s)  <  read deadline (70s)  ≪  tunnel (3600s)
```

How it actually works in this codebase:

- **App ping**: the write pump fires a ticker every `PING_INTERVAL` (30s) and
  calls `c.conn.Ping()` (`client.go:92`, `ws.go:287`). An empty ping frame.
- **Read deadline**: *every* `readFrame` call resets the socket read deadline to
  `now + READ_TIMEOUT` (70s) **before** blocking (`ws.go:189`). And `ReadMessage`
  handles a `pong` as a no-op whose only job is *"the deadline was already reset
  in readFrame"* (`ws.go:143`). So **any** inbound byte — a pong, a client
  subscribe, anything — proves liveness and pushes the death clock out 70s.
- **Why 70s > 2 × 30s and not, say, 35s?** Margin for *lost pings*. With 70s you
  tolerate ~2 consecutive missed pongs (at 30s and 60s) before the deadline at
  70s trips; a single dropped ping doesn't kill a healthy connection. Set it to
  35s and one hiccup is a disconnect. The ConfigMap calls this out inline:
  `READ_TIMEOUT: "70s"  # must exceed PING_INTERVAL so pongs keep it alive`.
- **TCP keepalive** (kernel) is a coarse backstop only. After `Upgrade` the
  gateway clears the socket deadline (`handshake.go:94 SetDeadline(zero)`) and
  manages liveness purely via the app-level deadlines above. We do **not** rely
  on TCP keepalive for timely detection — its default period is minutes and it
  can't traverse an L7 proxy's two separate TCP segments anyway. App ping/pong is
  the authoritative liveness mechanism end-to-end.

### Concrete failure: "if tunnel timeout < ping interval, every socket dies on a timer"

Suppose an operator "tidies up" and sets `timeout tunnel 20s` (below the 30s
ping). Now imagine an overnight lull with no market data:

```
t=0s    last byte crossed the wire (a pong)
t=20s   HAProxy tunnel idle timer fires (no bytes for 20s) → RST both legs
t=30s   gateway *would* have sent its next ping … too late, socket is gone
```

**Result: every idle connection dies at ~20s, on the dot, fleet-wide, forever.**
The app is perfectly healthy; HAProxy is reaping faster than the keepalive can
refresh. The fix is the rule baked into `haproxy.cfg` line 56: **`timeout tunnel`
must exceed your app ping interval** — by a wide margin. We use 1h, so the 30s
pings reset HAProxy's idle timer 120× before it would ever fire. Same logic
applies to Nginx `proxy_read_timeout`, ALB idle timeout, and NLB's fixed 350s.

### Proxy buffering pitfall

L7 proxies love to buffer responses (it improves throughput for normal HTTP). For
WebSocket that's poison: a buffered proxy can **withhold frames** until its buffer
fills or flushes, adding latency and breaking the real-time contract. HAProxy in
`mode http` *auto-disables* buffering once it tunnels (it's `splice()`-ing raw
bytes), so we're fine. Nginx is the classic footgun — you must set
`proxy_buffering off` and the `Upgrade`/`Connection` headers on the upstream, or
WS frames stall. This is a big reason the repo standardizes on HAProxy.

---

## 7. Sticky sessions — when you need them, and why this system doesn't

**Stickiness = always route a given client to the same backend.** You need it
when a backend holds **per-client session state** that isn't shared (in-memory
carts, server-side sessions, sticky upload state). `wsfanout` is explicitly
**stateless at the connection layer**: *any gateway can serve any client; there
is no connection-ownership directory.* A client can land on gw1 today and gw3
tomorrow and nothing breaks. So **stickiness is not required for correctness.**

### But stickiness *does* change resume quality

Here's the subtlety, and it's specific to this design. Each node keeps **per-topic
history** locally (`hub.history`, `HISTORY_DEPTH` = 2048 frames/topic in prod) and
only for topics it actually dispatched (interest-routed: a node receives bus
messages for a topic only if it has a local subscriber — `hub.go` `applyAdded` →
`bus.Subscribe`). On reconnect a client sends `resume` with its last seq cursor
(`hub.go:320`):

```
   reconnect to SAME node (sticky)              reconnect to DIFFERENT node (default)
   ────────────────────────────────            ─────────────────────────────────────
   node still has history[topic]               new node may have NO history[topic]
   resume(): replay gap by seq  ✔ clean        (it never subscribed) → resume() returns
   (history.since(topic, cursor))              OpSnapshot / CodeGapUnrecoverable →
                                               client must re-snapshot  ✘ heavier
```

So **stickiness raises the seq-based-resume hit rate** (cheap gap replay) and
lowers the snapshot-fallback rate. The cost: **worse failover smoothness** — if a
sticky node dies, all its pinned clients must re-pin elsewhere *and* take the
snapshot path anyway, so you've paid for stickiness and still hit the cold path
at the worst moment; stickiness also fights `leastconn` and can imbalance the
fleet (a NAT'd population lands on one node).

### How you'd implement stickiness in HAProxy (if you chose to)

Note: the **existing** `stick-table ... store conn_rate(10s)` (`haproxy.cfg:75`)
is for **rate limiting, not persistence** — same primitive, different job. For
persistence you'd add a *second* table:

```haproxy
backend ws_backend
    balance leastconn
    # by source IP:
    stick-table type ip size 1m expire 1h
    stick on src
    # ── or, more robust behind NAT/CGNAT, by a cookie/header the client echoes:
    # stick-table type string len 36 size 1m expire 1h
    # stick on req.cook(gw_affinity)            # or  hdr(X-Client-Id)
```

### Verdict for *this* system

**Default: no stickiness.** Rely on seq-based `resume` with snapshot fallback
(the code already handles both paths gracefully). Stickiness trades failover
smoothness and even load for a resume-efficiency win that the snapshot fallback
already makes non-fatal. Only revisit if snapshot cost (measured via
`ResumeUnrecoverable` / `ResumeGapFilled` metrics) becomes a real bottleneck, and
even then prefer a **shared** history store (Redis) over LB stickiness.

---

## 8. TLS termination vs passthrough

```
   TERMINATE at HAProxy (today)                    PASSTHROUGH (L4 NLB → gateway)
   ─────────────────────────────                   ──────────────────────────────
   client ──TLS──► HAProxy ──plaintext──► gateway  client ──TLS───────────────► gateway
                   ▲ sees Origin, path,            (HAProxy/NLB see ciphertext only)
                     can XFF, can ACL               gateway must terminate TLS itself
```

Where this project terminates: **at HAProxy.** `haproxy.cfg` line 30 ("TLS
termination happens here; gateways speak plaintext internally"), the commented
`bind *:443 ssl crt /etc/haproxy/certs/ wss alpn http/1.1` (line 70), and
`ws.Dial` rejecting non-`ws://` (`handshake.go:137`) all point the same way.

Consequences, tied to two features this system actually has:

- **Origin checks.** `checkOrigin()` (`server.go:178`) needs to read the `Origin`
  header. With **termination**, HAProxy *and* the gateway both see it
  cleartext → you get edge ACL (`acl good_origin`, commented lines 82–85) **plus**
  the gateway's own check. With **passthrough**, HAProxy sees only ciphertext, so
  edge Origin filtering is impossible and you lean entirely on the gateway's
  `checkOrigin()` (which requires the gateway to terminate TLS — which it doesn't
  today).
- **Client IP preservation.** Once HAProxy terminates and re-originates a
  plaintext connection to the gateway, the gateway's `conn.RemoteAddr()` is
  *HAProxy's* IP, not the client's. Two fixes:
  - **L7:** HAProxy injects `X-Forwarded-For` on the upgrade request (visible
    because it's an HTTP request *before* the tunnel). The gateway can trust XFF
    from HAProxy's IP. (Today `server.go` logs `RemoteAddr`; reading XFF is a
    small add when you need real client IPs.)
  - **L4/passthrough:** use **PROXY protocol v2** so the LB prepends the real
    5-tuple ahead of the byte stream; the gateway parses it before the WS bytes.
- **`externalTrafficPolicy` (k8s).** `30-gateway.yaml:92` comment: for a cloud
  NLB use `type: LoadBalancer` + **`externalTrafficPolicy: Local`** to **preserve
  client IPs and skip the extra hop**. `Local` only routes to pods on the node
  that received the packet (no second SNAT hop, real client IP) at the cost of
  needing even pod spreading; `Cluster` (default) SNATs (client IP lost) but
  spreads across all pods. With long-lived WS + `topologySpreadConstraints`
  (`30-gateway.yaml:30`), `Local` is usually the right call.

Rule of thumb: **terminate at L7 when you want edge policy/observability (today);
passthrough to an L4 NLB when you want raw scale and are willing to move TLS +
Origin + rate-limit into the gateway.** See `docs/08-observability-and-security.md`.

---

## 9. HAProxy reload without dropping a single socket

Rolling an LB config change (new backend, new timeout, new cert) must **not**
kill the hundreds of thousands of tunnels HAProxy is holding. The mechanism is in
the `global` section (`haproxy.cfg` lines 16–23):

```haproxy
global
    stats socket /var/run/haproxy.sock mode 660 level admin expose-fd listeners
    master-worker
    hard-stop-after 1h
```

```
   reload:  haproxy -sf $(cat /run/haproxy.pid)
   ┌──────────────────────────────────────────────────────────────────────┐
   │ master process                                                         │
   │   ├── OLD worker:  keeps serving EXISTING tunnels, stops accepting new  │
   │   │                force-quits after hard-stop-after (1h)               │
   │   └── NEW worker:  inherits listening sockets (expose-fd listeners),    │
   │                    accepts ALL new connections immediately              │
   └──────────────────────────────────────────────────────────────────────┘
```

- `master-worker` runs HAProxy as a supervising master with worker children, so
  a reload spawns a *new* worker beside the old one.
- `-sf` ("stop finish") tells the master to **finish** the old worker's existing
  sessions while the new worker takes new ones. `expose-fd listeners` on the stats
  socket lets the new worker **inherit the open listening FDs** (and even
  in-flight connection FDs), so there's no bind race and no dropped SYNs during
  the swap.
- `hard-stop-after 1h` caps how long the old worker may linger — after 1h it
  force-closes any still-open tunnels so a stuck client can't pin an old config
  forever. (Comment, line 23.)

Net effect: a config reload drops **zero** sockets for up to an hour, which is
plenty for clients to migrate naturally. This is the LB-tier analog of the
gateway's graceful drain.

---

## 10. Failure timelines

Concrete, second-by-second, tied to the real timers above.

### 10.1 LB reload / restart (graceful, `-sf`)

```
t=0      operator runs haproxy -sf $(pid)
t=0      NEW worker binds via inherited FDs → accepts new conns instantly
t=0      OLD worker: stops accepting; existing tunnels keep flowing
t=0..1h  clients drift off the old worker naturally (reconnects, app goaways)
t≤1h     hard-stop-after fires → old worker force-closes any stragglers
RESULT   zero new-connection loss; existing tunnels preserved up to 1h
```

A *hard kill* (`SIGKILL`/OOM of HAProxy) is the opposite: every tunnel through it
dies instantly. Clients reconnect; the L4 tier (if two-tier) or DNS spreads them
to a healthy HAProxy. This is why you run **≥2 HAProxies behind an NLB** at scale.

### 10.2 Backend goes unhealthy mid-stream

```
t=0      gw2 process wedges / OOMs
t=0..6s  HAProxy active checks fail; fall 3 @ inter 2s → ~6s to mark gw2 DOWN
         (k8s readinessProbe: failureThreshold 2 @ period 2s → ~4s, independently)
t=0      tunnels that were on gw2: BROKEN (the backend is gone — nothing the LB
         can do; it can't replay frames into a tunnel)
t=0+     those clients detect via read deadline / pong loss and RECONNECT
t=≤6s    HAProxy stops sending NEW conns to gw2 (leastconn skips DOWN node);
         option redispatch + retries 3 send in-flight connects to a live node
t=later  gw2 recovers → rise 2 (~4s) → slowstart 30s ramp → back in rotation
RESULT   only gw2's own clients blip; they re-pin elsewhere within seconds
```

Contrast with a *graceful* drain (§5): there, gw2 returns `/readyz` 503 and keeps
its tunnels alive while it `goAway`s clients — no mid-stream break at all.

### 10.3 Backend at capacity (503 admission control)

```
t=0      gw3 ConnCount reaches MAX_CONNECTIONS (150000)
t=0      /readyz starts returning 503 (server.go:216)
t=0..6s  HAProxy marks gw3 DOWN (fall 3) → no new conns routed there
t=0..6s  race window: any new conn HAProxy already sent to gw3 is rejected at the
         door — handleWS returns 503 "at capacity" (server.go:102) BEFORE spending
         a goroutine/buffer/hub slot; option redispatch retries on gw1/gw2
NOTE     HAProxy's own default-server maxconn 60000 would actually throttle gw3 at
         60k, well before the app's 150k — so today the LB caps first (see §0/§5).
         Reconcile these two ceilings or the app's 150k is unreachable.
RESULT   no meltdown; load sheds at the door; LB stops feeding the full node
```

This is **defense in depth**: `/readyz` is the *primary* mechanism (LB stops
routing); the in-`handleWS` 503 is the *backstop* for the detection-window race.

### 10.4 DNS / resolver failure (k8s `server-template` mode)

Relevant to the commented k8s block (`haproxy.cfg` lines 126–133) and the
`init-addr last,libc,none` on `default-server` (line 119):

```
t=0      kube-dns / CoreDNS becomes unreachable
t=0..10s resolvers "hold valid 10s" → HAProxy keeps LAST-GOOD backend IPs;
         existing tunnels and routing UNAFFECTED during the hold
t>10s    if DNS still down: stale entries age out; server-template slots that
         can't re-resolve go to maintenance/DOWN (no new conns there)
boot     if HAProxy STARTS during a DNS outage: init-addr last,libc,none means
         "try last-known, then libc resolver, then start anyway (none)" → HAProxy
         BOOTS instead of refusing to start, marks unresolved backends down, and
         picks them up when DNS returns. (Commented k8s block uses init-addr none.)
RESULT   a DNS blip degrades gracefully; it does not drop live tunnels and does
         not block an LB restart
```

The static `server gw1/gw2/gw3` list (lines 122–124) sidesteps DNS entirely — at
the cost of editing the file to scale. The `server-template gw 1-50` + `resolvers
k8s` block is how you let pods come and go without touching config; pick per
environment (docker-compose/VMs → static; k8s autoscaling → template).

---

## Key takeaways

- **A WebSocket is HTTP only until the `101`.** After that it's an opaque tunnel,
  so the only LB timeout that matters is `timeout tunnel` (**1h** here) — *not*
  `timeout client`/`server` (60s, which apply to non-upgraded HTTP only). Getting
  this wrong is the #1 WS-behind-LB outage.
- **L7 (HAProxy `mode http`) was chosen for edge Origin ACLs, `conn_rate` limits,
  `GET /readyz` health semantics, TLS termination and per-conn logging.** The
  gateways are plaintext-only (`ws.Dial` is `ws://`), so *something* upstream must
  terminate TLS regardless. Go L4 only when the L7 tax hurts — and then add TLS to
  the gateway first.
- **`balance leastconn`, never round-robin, for long-lived sockets.** RR balances
  arrivals; with hours-long connections that starves a restarted node. `leastconn`
  balances *residents* and self-heals; `slowstart 30s` stops it from herding a
  cold node.
- **Liveness ≠ readiness.** `/healthz` is unconditional `200` and bus-independent
  (a Redis blip must never restart the fleet). `/readyz` returns `503` on
  drain/capacity to pull a node from rotation — both on the **admin port 9090**,
  not the WS port.
- **Omitting `on-marked-down shutdown-sessions` is the linchpin of graceful
  drain.** A 503 stops *new* connections while existing tunnels keep flowing,
  letting the gateway run its own `goAway`→wait→close sequence. (See
  `docs/06-deployment-and-ha.md`.)
- **Nest the timers:** `ping 30s` < `read deadline 70s` ≪ `tunnel 1h`. App
  ping/pong (every frame resets the 70s read deadline) is the authoritative
  liveness mechanism; TCP keepalive is only a coarse backstop.
- **Stateless ⇒ no stickiness required.** Stickiness would raise seq-resume hit
  rate (history is per-node) but hurt failover and load balance; default is **no
  stickiness**, rely on `resume` with snapshot fallback.
- **Two config ceilings disagree:** HAProxy `default-server maxconn 60000` throttles
  a backend before the app's `MAX_CONNECTIONS 150000` ever trips. Reconcile them
  or the app ceiling is dead config.
- **Reload safely:** `master-worker` + `-sf` + `expose-fd listeners` +
  `hard-stop-after 1h` = zero dropped sockets on an LB config change.
- **At true millions:** `NLB (L4) → HAProxy fleet (L7) → gateways`, with PROXY
  protocol v2 for client IP and `externalTrafficPolicy: Local` on the cloud LB.
