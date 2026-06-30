# 05 — Backpressure, Connection Migration & Network Failures

> Covers: per-connection queues, drop policies, ring buffers, conflation
> (backpressure); what happens when a node dies — reconnection, session /
> subscription / auth recovery (connection migration); and the full catalog of
> network failures. (Topics 11, 7, 12; memory bounding here, GC/pooling in
> [doc 07](07-performance-and-internals.md).)

## Part A — Backpressure (Topic 11)

### A.1 The scenario and the golden rule

> One client is on 3G. Others are on fibre. Should the slow client slow everyone?

**No. A slow consumer must never slow the fan-out or any other consumer, and must
never grow unbounded.** This is the single most important resilience property of a
broadcast server. Violate it and one bad client (or one client behind a stalled
TCP connection) takes down the node: the fan-out goroutine blocks on that
client's socket write, the bus consumer backs up, every other client starves, and
memory climbs until OOM. This is the classic "head-of-line blocking via the
slowest consumer" outage.

### A.2 The mechanism: a bounded, non-blocking, per-connection queue

Every connection owns a `sendQueue` (`internal/hub/sendqueue.go`). The fan-out
path calls `pushData`, which:

- is **non-blocking** — it never waits on the socket;
- is **bounded** — at most `SEND_QUEUE_SIZE` (default 1024) pending items, so the
  per-connection memory is capped no matter how slow the client;
- applies an **overflow policy** when full.

```
 dispatch ──pushData(topic, frame)──► [ ctrl lane | data lane ]  ──signal──► writePump ──► socket
   (never blocks)                       bounded; policy on overflow            (the only
                                                                                socket writer)
```

The `writePump` is the *only* goroutine that touches the socket; it drains the
queue in **batches** (up to 64 frames per wake) to amortize syscalls, woken by a
1-slot signal channel. The producer (fan-out) and the consumer (socket) are fully
decoupled: a stalled socket can fill *its own* queue to the bound and no further —
it cannot touch anyone else.

### A.3 Overflow policies (the trade you pick per workload)

| `DROP_POLICY` | On overflow | Loss profile | Best for |
|---|---|---|---|
| **`conflate`** (default) | Keep only the **latest** frame **per topic** (replace pending) | Drops intermediate values; always delivers the freshest | **State feeds / prices** — a slow client gets fewer updates but never a stale backlog. What exchanges do for throttled tiers. |
| **`drop_oldest`** | Ring-buffer: evict the head to make room | Drops oldest; keeps a recent window | Non-collapsible recent data |
| **`disconnect`** | Mark the queue dead; the write pump closes the conn | No silent loss — forces reconnect+resume | **Lossless feeds** (trade acks, balances): a gap is unacceptable, so cut and let resume refill |

Conflation is the star for market data: it's implemented as a `map[topic]frame` +
insertion-order list, so N pending updates for INFY collapse to the latest INFY,
while distinct topics are preserved fairly. The slow client converges to "current
prices" instead of drowning in a backlog. The metric `ws_messages_dropped_total{reason}`
distinguishes `conflate` (a collapse) from `overflow` (capacity drop) from
`slow_disconnect` (cut), so you can *see* backpressure happening.

> **Control frames bypass the policy.** `pushControl` uses a priority lane that is
> never conflated or dropped (welcome/ack/goaway/resume are correctness-critical).
> A client so slow it can't drain even control frames is hopeless and is cut.

### A.4 Slow-consumer visibility & hysteresis

The queue maintains a slow-consumer gauge (`ws_slow_consumers`) with hysteresis:
it trips when depth crosses 75% of capacity and clears at 37.5%, so the signal
doesn't flap every push/pop. Operationally this is your early warning that a
cohort of clients (or a network path) is degrading *before* drops spike.

### A.5 Why bounded queues are also the memory-safety story (Topic 15, in part)

Per-connection memory is now **provably bounded**: `SEND_QUEUE_SIZE × avg_frame`.
At 1024 × ~32 B binary ticks that's ~32 KB worst-case per slow client; a million
clients can't blow past `1M × 32 KB = 32 GB` *even in the worst case*, and in
practice queues sit near-empty. This is the difference between "one slow client
risks the node" and "the node's memory is a function we can compute". Deeper
memory/GC/pooling/zero-copy treatment is in [doc 07](07-performance-and-internals.md).

## Part B — Connection migration & failover (Topic 7)

### B.1 What happens to clients when a gateway dies?

Because gateways are **stateless** ([doc 01](01-architecture-overview.md)), a node
death is not a data-loss event — it's a reconnect event. Timeline for an
*ungraceful* crash (power loss, OOM, kernel panic):

```
 t0   gateway-2 dies. Its TCP sockets are gone (RST or silent).
 t0   HAProxy health check to gw2:/readyz starts failing.
 t0   Clients on gw2 see the socket drop (TCP RST) OR detect it via missed
      pongs within READ_TIMEOUT (70s) if it died silently (half-open) — see B.4.
 t1   HAProxy marks gw2 DOWN after `fall 3` failed checks (~6s) — stops routing
      new connections there. (Existing-but-dead connections were already gone.)
 t1+  Each client reconnects (exponential backoff + jitter). The LB places it on
      gw1/gw3 via leastconn.
 t2   On the new node the client RE-ESTABLISHES state (auth, subscriptions),
      then RESUMES from its per-symbol cursors. Gap filled or snapshot requested.
```

The user feels a sub-second-to-few-seconds blip, then the stream continues from
where it left off. No message is lost from the client's perspective.

### B.2 The four recoveries (and how the protocol makes each cheap)

On reconnect the client must restore four things. The control protocol
(`internal/protocol`) is designed so each is one message:

1. **Connection** — just reconnect; the LB picks a healthy node. A `welcome`
   frame returns the new `node_id`.
2. **Authentication** — the client re-presents its JWT on the new handshake; it's
   verified *before* upgrade (`internal/server/server.go`). If the access token
   expired during the outage, the client refreshes it first (token-refresh flow
   in [doc 08](08-observability-and-security.md)). Auth state is **not** migrated
   between nodes — it's re-derived from the token, which is the whole point of
   stateless tokens.
3. **Subscriptions** — the client re-sends `{"op":"subscribe","topics":[...]}`.
   The new node rebuilds the inverted-index entries and (on 0→1) bus interest.
   The client is the source of truth for what it wants — no subscription state
   needs to survive the crash.
4. **Session / data continuity** — `{"op":"resume","cursor":{"INFY":12345,...}}`.
   The new node serves the gap from its per-topic **history**
   (`internal/hub/history.go`); if the gap is still retained it replays exactly
   the missed frames (`ws_resume_gap_filled_total`); if it's been evicted it
   returns `OpSnapshot` telling the client to re-fetch a full snapshot from the
   REST snapshot service (`ws_resume_unrecoverable_total`), then continue live.

```
 client                         new gateway
   │── GET /ws (JWT) ───────────►│  verify token (re-auth)
   │◄── welcome{node_id} ────────│
   │── subscribe[INFY,TCS] ─────►│  index.add → bus.Subscribe
   │◄── ack{cursor:{INFY:high}} ─│
   │── resume{INFY:12345} ──────►│  history.since(INFY,12345)
   │◄── (frames 12346..high) ────│  gap filled   ← or ── snapshot{INFY} (re-snapshot)
   │◄== live ticks continue ====►│
```

### B.3 Why this avoids the thundering herd

A naive design re-snapshots every client on every reconnect — and when a whole
node dies, *all* its clients re-snapshot *simultaneously*, hammering your snapshot
service into the ground (a self-inflicted DDoS). Two defenses:

- **Resume replaces snapshot** for the common case — a few hundred bytes of gap
  vs a full book. History depth (`HISTORY_DEPTH`, default 1024/topic) sizes how
  large a gap (how long an outage) can be filled without a snapshot.
- **Staggered reconnect.** On *graceful* drain the server sends `goaway` with a
  jittered `retry_ms` (`hub.Drain`, `GOAWAY_JITTER`), and clients add their own
  backoff jitter (`web/index.html`, `cmd/loadgen`). Reconnects spread over a
  window instead of arriving as a spike. (Ungraceful crashes can't pre-stagger,
  but client-side backoff jitter still smears the herd.)

### B.4 Half-open detection (the silent-death case)

If a node vanishes without sending a FIN/RST (cable pull, power loss, NAT
eviction), the client's socket looks *open* but is dead — a **half-open
connection**. Detection:

- **App-level heartbeat:** the gateway sends WS pings every `PING_INTERVAL`
  (30s); any frame (incl. pong) resets the read deadline. If no frame arrives
  within `READ_TIMEOUT` (70s > ping, so a healthy peer always refreshes it), the
  read fails and the connection is reaped (`internal/ws/ws.go`).
- **TCP keepalive** on inter-node mesh links (`internal/bus/mesh.go`, 15s).
- Clients run the same logic in reverse (the browser/loadgen notice missed data
  and the socket close), so both ends converge on "this is dead" within the
  heartbeat window.

The heartbeat interval is the knob that trades **detection speed** vs **overhead
+ battery** (mobile). 30s ping / 70s timeout is a reasonable default for feeds;
chat/mobile often go longer.

## Part C — Network failures (Topic 12)

A field guide. For each: what it is, how it manifests here, and the defense.

| Failure | What happens | Defense in this system |
|---|---|---|
| **Packet loss** | TCP retransmits; latency spikes, throughput dips | TCP handles it transparently; for the *client*, lost app data shows as a seq gap → resume. We don't fight TCP. |
| **TCP retransmission / head-of-line blocking** | A lost segment stalls everything behind it on that connection | Inherent to TCP-over-one-connection. Mitigate by **conflation** (a stalled client's backlog collapses to latest on recovery) and by not multiplexing unrelated high-rate streams on one socket. (QUIC/HTTP-3 would remove HoL across streams — a future option.) |
| **Half-open connections** | Socket looks open but peer is gone | Ping/pong + read deadline (B.4) + TCP keepalive |
| **Broken NAT / firewall idle timeout** | Middlebox silently drops the mapping after ~30–120s idle | Pings keep the mapping warm (traffic every 30s < typical NAT idle) and detect the drop when it happens |
| **LB restart / reload** | Could drop all connections | HAProxy **seamless reload** (`master-worker`, `-sf`, `hard-stop-after`): old worker keeps existing tunnels until they drain while the new one accepts new ones ([doc 02](02-load-balancing.md)). A hard LB crash → clients reconnect (B.1). |
| **DNS failure** | Clients can't resolve the endpoint; backends can't be resolved by the LB | Client: cache last-good + retry/backoff; multiple A records. LB: `init-addr last,libc,none` + `resolvers` so a transient DNS miss doesn't drop the backend ([doc 02](02-load-balancing.md)). |
| **Network partition** | Two halves of the fleet can't talk; bus split | Gateways are stateless and independent — each half keeps serving its clients from the bus partition it can reach. The danger is the *bus*: a partitioned Redis/NATS may deliver to only one side. Recovery: when healed, clients resume gaps. Crucially, **we keep no cross-node consensus on the data path**, so a partition degrades (some clients miss some ticks, then resume) rather than corrupts. |
| **Split brain** | Two nodes both think they're the leader / the publisher | Only relevant where we *elect* (e.g., the single-publisher-per-symbol guarantee). Enforce with a real lease/lock (etcd/Redlock) and **fence** the old leader; never rely on two publishers self-organizing ([doc 06](06-deployment-and-ha.md)). For the stateless gateways there is no leader, so no split brain. |
| **Clock skew** | Latency metrics use `TsNanos`; skewed clocks → bogus/negative latencies | We tolerate it: the client ignores negative computed latency; ordering uses **logical seq, not wall-clock**, so correctness never depends on synchronized clocks. Run NTP/PTP for *metrics* accuracy, not for correctness. |

> The throughline: **make correctness depend on logical constructs (seq,
> interest, reconnect+resume), not on the network behaving.** TCP, NAT, DNS, and
> clocks are all allowed to misbehave; the worst outcome is a detectable,
> recoverable gap — never silent corruption or a stalled fleet.

## Key takeaways

- Bound **every** consumer with a non-blocking queue; a slow client may only ever
  hurt itself. Pick the overflow policy per workload: **conflate** for prices,
  **disconnect+resume** for lossless feeds.
- Statelessness makes node death a **reconnect**, not a data loss. Restore
  auth/subscriptions from the client and **data from seq-based resume**.
- Defeat the thundering herd with **resume instead of re-snapshot** + **jittered
  staggered reconnect**.
- Detect silent death with **ping/pong + read deadline + keepalive**.
- Engineer so correctness rests on **logical seq + reconnect/resume**, letting
  the network (TCP/NAT/DNS/clocks) fail without corrupting anything.
