# 08 — Observability and Security

> Scope: how you *see* this gateway in production (Part 1) and how you *defend*
> it (Part 2). Every claim below is tied to a real file, metric name, or
> `config.go` default. Where the code is missing something an SRE will want,
> this document says so plainly rather than pretending the system is complete.

The two topics share one root cause: **a fan-out gateway multiplies everything**.
One bus message becomes N socket writes (`ws_messages_fanout_total /
ws_messages_from_bus_total`); one abusive client can multiply itself across
10,000 topics; one log line per event becomes millions of lines per second. Both
observability and security are exercises in *not letting the multiplier run
away* — by sampling/aggregating signals, and by rejecting work as early and as
cheaply as possible.

---

# Part 1 — Observability

## 1.1 The three pillars, and why metrics dominate here

| Pillar | Question it answers | Cost model | Role in this gateway |
|---|---|---|---|
| **Metrics** | "How many? How fast? How full?" (aggregate state over time) | O(1) per event — a single atomic add | **Primary.** The whole `internal/metrics/metrics.go` exporter exists for this. |
| **Tracing** | "What happened to *this one* request, across hops?" | O(1) per *span* — alloc + context propagation + export | **Sampled / control-plane only.** Per-tick tracing is infeasible. |
| **Logging** | "What exactly happened at instant T, in detail?" | O(1) per *line* — alloc + serialize + I/O | **Lifecycle + exceptions only.** Never per-tick. |

The economics decide the mix. Consider the hot path in `hub.dispatch`
(`internal/hub/hub.go:159`): it does `MsgFromBus.Inc()`, `history.append`,
`index.forEach(... pushData)`, then `FanoutLatency.Observe(...)`. At a target of
millions of fan-out events/second:

- A **metric** update is `c.v.Add(1)` — one atomic instruction, no map lookup,
  no label hashing, no lock. That is *why* the exporter is hand-rolled rather
  than `prometheus/client_golang`: the file's own header says it keeps "the hot
  path honest … the only way to be sure is to see the instruction"
  (`metrics.go:1-12`). `Counter` is an `atomic.Uint64`, `Gauge` an
  `atomic.Int64`, and even the `Histogram` sum is updated with a
  `CompareAndSwap` loop on `float64` bits because "Go has no atomic float64"
  (`metrics.go:23-26, 73-79`).
- A **log line** at the same rate is a heap allocation + JSON encode + a write
  syscall (buffered or not). At 2M ticks/s that is gigabytes/s of logs and a
  GC catastrophe. So there is, correctly, **no logging in `dispatch`**.
- A **span** per tick is worse — it adds an allocation and trace-context
  plumbing to a path engineered to be copy-free (`encode once, reference N
  times`, `sendqueue.go:47-54`).

The disciplined frame for *what* to measure:

- **RED** (Rate, Errors, Duration) for the request-like surfaces: the WS
  handshake (`ws_connections_total`, `ws_connections_rejected_total`,
  handshake timing) and the control plane.
- **USE** (Utilization, Saturation, Errors) for the resources: connection slots
  vs `MAX_CONNECTIONS`, send-queue saturation (`ws_slow_consumers`), drop
  errors (`ws_messages_dropped_total`).

## 1.2 Every exported metric, and the operational question it answers

All names below are exactly as emitted by `Metrics.write` (`metrics.go:179-203`).
The exposition is rendered in Prometheus text format `version=0.0.4`
(`metrics.go:173`) on the **admin port only** (`/metrics`, default `:9090`,
`server.go:60`) — never on the public WS port.

### Connection metrics — "who is connected, who got turned away, and why"

| Metric | Type | Source | Answers |
|---|---|---|---|
| `ws_connections_active` | gauge | `ConnActive`, inc in `NewClient`, dec in `unregister` (`hub.go:197,225`) | Current load on this node. Drives admission (`ConnCount()` reads this gauge, `hub.go:350`) and capacity dashboards. |
| `ws_connections_total` | counter | `ConnTotal.Inc()` in `NewClient` | Lifetime accepts. `rate(...)` = **new-connection rate ≈ reconnect rate** (there is no dedicated reconnect counter — see §1.4). |
| `ws_connections_rejected_total{reason}` | counterVec | `server.handleWS` | Pre-upgrade rejects. `reason ∈ {draining, capacity, origin, auth, upgrade}` (`server.go:98,106,111,118,131`). The single most security-relevant series. |
| `ws_connections_closed_total{reason}` | counterVec | `client.go` | Why live connections ended. `reason ∈ {client, protocol, error, slow}` (`recordCloseReason` `client.go:175-187`; `slow` from the disconnect-policy path `client.go:112`). |

> **Honest gap:** the brief lists an `idle` close reason, but `client.go` has no
> such label — a read-idle-deadline expiry (`ws.go:189-191`, `READ_TIMEOUT=70s`)
> surfaces as a transport error and is counted as `error`. If you want to
> distinguish "peer went silent" from "peer sent garbage", add an `idle` branch
> keyed on `os.ErrDeadlineExceeded` in `recordCloseReason`.

### Subscription / index metrics — "how much interest does this node hold"

| Metric | Type | Source | Answers |
|---|---|---|---|
| `ws_subscriptions_active` | gauge | `SubsActive`, inc/dec in `applyAdded`/`unsubscribe`/`unregister` (`hub.go:284,312,241`) | Total `(client,topic)` pairs = the size of the inverted index = fan-out work per matching message. |
| `ws_topics_active` | gauge | `TopicsActive.Set(...)` in `metricsPoller` **every 5s** (`hub.go:144-156`) | Distinct topics with ≥1 local subscriber. **Sampled, lags up to 5s** — do not alert on sub-5s spikes here. |

`ws_subscriptions_active / ws_connections_active` = average topics per client; a
sudden climb is the early signature of a subscription-bomb (§2.5).

### Data-plane throughput — "is data actually moving"

| Metric | Type | Source | Answers |
|---|---|---|---|
| `ws_messages_from_bus_total` | counter | `MsgFromBus.Inc()` (`hub.go:161`) | Ingress rate from the bus. The denominator of fan-out amplification. |
| `ws_messages_fanout_total` | counter | `MsgFanout.Add(n)` where `n` = matched clients (`hub.go:173-175`) | Per-client deliveries *enqueued*. The numerator of amplification. |
| `ws_bytes_sent_total` | counter | `BytesSent.Add(len(it.data))` after each `WriteMessage` (`client.go:125`) | Egress **payload** bytes (excludes frame headers). `rate(...)` = bytes/s for capacity/billing. |

**Fan-out amplification** = `ws_messages_fanout_total / ws_messages_from_bus_total`.
This is *the* defining number of a broadcast system: it tells you the leverage
(1 in → 5,000 out) and, when it spikes, that someone fanned interest wide.

### Backpressure — "who can't keep up, and what are we sacrificing"

| Metric | Type | Source | Answers |
|---|---|---|---|
| `ws_messages_dropped_total{reason}` | counterVec | `sendQueue.pushData` (`sendqueue.go:135-181`) | Lossy backpressure events. `reason ∈ {conflate, overflow, slow_disconnect}`. |
| `ws_slow_consumers` | gauge | `updateSlowLocked` with hysteresis (`sendqueue.go:219-228`) | Clients currently above the slow watermark = `SEND_QUEUE_SIZE*3/4` (768 at the default 1024); cleared below `watermark/2` (384). |

The three drop reasons are **not equivalent**, and conflating them in alerts is
the most common mistake here:

- `conflate` — under `DROP_POLICY=conflate` (the default), a newer tick for a
  topic *replaces* a pending older one (`sendqueue.go:143-146`). **This is
  by-design and expected** for price feeds; a steady `conflate` rate is healthy,
  not an incident.
- `overflow` — the queue is full of *distinct* topics and the oldest is dropped
  (`sendqueue.go:151,161`). This is real loss: the client is genuinely behind.
- `slow_disconnect` — under `DROP_POLICY=disconnect`, the client is killed for a
  lossless feed (`sendqueue.go:169`). Each one is also a `ws_connections_closed_total{reason="slow"}`.

> **Honest gap — queue depth.** The user asked for "queue depth"; the system
> does **not** export it directly. `ws_slow_consumers` is a *thresholded* view
> (count of queues past 75%), not the distribution. If you need true depth,
> add a `Histogram` observed from `sendQueue.depthLocked()` (`sendqueue.go:230`)
> in `pop`. Until then, depth is inferred from slow-consumer count + drop rate.

### Resume / recovery — "are reconnecting clients healing or losing data"

| Metric | Type | Source | Answers |
|---|---|---|---|
| `ws_resume_requests_total` | counter | `ResumeReq.Inc()` (`hub.go:321`) | How often clients reconnect and ask to replay a gap. A proxy for reconnect churn. |
| `ws_resume_gap_filled_total` | counter | per-topic on the served path (`hub.go:343`) | Gaps fully recovered from history — the happy path. |
| `ws_resume_unrecoverable_total` | counter | when `history.since` returns `ok=false` (`hub.go:330`) | **Data-loss events.** The gap was evicted from the `HISTORY_DEPTH=1024` ring (`history.go:97-113`); the client must re-snapshot. |

A rising `ws_resume_unrecoverable_total / ws_resume_requests_total` ratio means
`HISTORY_DEPTH` is too shallow for your message rate, or clients reconnect too
slowly. It directly predicts user-visible gaps.

### Latency histograms — "broadcast latency, end to end, at P99"

Both histograms use `DefaultLatencyBuckets()` = `{50µs, 100µs, 250µs, 500µs,
1ms, 2.5ms, 5ms, 10ms, 25ms, 50ms, 100ms, 250ms, 500ms, 1s, 2.5s}` — 15
explicit bounds plus `+Inf` (`metrics.go:84-90`). The range is deliberately
biased to the low end because in-node fan-out should be **sub-millisecond**.

| Metric | Span measured | Source |
|---|---|---|
| `ws_bus_latency_seconds` | publish timestamp → received from bus | `BusLatency.Observe(recv.Sub(Unix(0, m.TsNanos)))`, **only when `TsNanos>0`** (`hub.go:162-164`) |
| `ws_fanout_latency_seconds` | bus-receive → **all matching clients enqueued** | `FanoutLatency.Observe(time.Since(recv))` (`hub.go:160,176`) |

**The critical caveat that prevents a misdiagnosis:** `ws_fanout_latency_seconds`
ends at `pushData` (enqueue), **not** at the socket write. It measures the hub's
own dispatch cost — `history.append` + index traversal + N enqueues — and is
blind to slow clients (a full queue still returns from `pushData` instantly,
`sendqueue.go:135`). So:

- High `ws_fanout_latency_seconds` p99 ⇒ the **hub** is the bottleneck (index
  lock contention, GC pause, a topic with a huge subscriber list).
- Slow *clients* never appear here — they appear in `ws_slow_consumers` and
  `ws_messages_dropped_total`. The two are independent diagnoses.
- True end-to-end client latency = bus + fanout + (unmeasured) socket-write +
  network. The on-box approximation is `bus_p99 + fanout_p99`.

### Bus health

| Metric | Type | Answers |
|---|---|---|
| `ws_bus_up` | gauge (1/0) | Is the message-bus transport connected? `0` = the data plane is dead even if sockets are open. |

> **Honest gap — readiness vs. bus.** `handleReadyz` (`server.go:211-222`) checks
> only `draining` and `capacity`; it does **not** consult `ws_bus_up`. A node
> with `ws_bus_up==0` still passes `/readyz`, so HAProxy keeps routing
> connections to a node that can never deliver data. Either wire `BusUp` into
> `/readyz` or make `ws_bus_up==0` a hard page (see alerts).

## 1.3 PromQL for the dashboards that matter

```promql
# Fan-out p99 (the headline broadcast-latency SLI), per node
histogram_quantile(0.99, sum by (le, instance) (rate(ws_fanout_latency_seconds_bucket[5m])))

# Bus delivery p99 (publish -> received). Add to fanout p99 for an end-to-end proxy.
histogram_quantile(0.99, sum by (le, instance) (rate(ws_bus_latency_seconds_bucket[5m])))

# Real backpressure pain — EXCLUDE conflate (by-design lossy), include the rest
sum by (instance) (rate(ws_messages_dropped_total{reason=~"overflow|slow_disconnect"}[1m]))

# Slow consumers as a fraction of the fleet on this node
ws_slow_consumers / clamp_min(ws_connections_active, 1)

# Rejections by reason (auth spikes = attack signal; capacity = need to scale)
sum by (reason) (rate(ws_connections_rejected_total[5m]))

# Connections per node (USE: utilization vs the 250k ceiling)
ws_connections_active / 250000

# Fan-out amplification (1 bus msg -> N deliveries)
rate(ws_messages_fanout_total[5m]) / clamp_min(rate(ws_messages_from_bus_total[5m]), 1)

# Reconnect / new-connection rate (no dedicated counter exists)
rate(ws_connections_total[5m])

# Data-loss ratio for reconnecting clients
rate(ws_resume_unrecoverable_total[5m]) / clamp_min(rate(ws_resume_requests_total[5m]), 1)

# Egress throughput
rate(ws_bytes_sent_total[5m])
```

## 1.4 Mapping the user's asks to reality

| Asked for | Provided by | Status |
|---|---|---|
| Connection metrics | `ws_connections_active/total/rejected/closed` | ✅ first-class |
| Broadcast latency | `ws_fanout_latency_seconds` (+ `ws_bus_latency_seconds`) | ✅ (enqueue-bounded — see caveat) |
| P99 latency | `histogram_quantile(0.99, ...)` over the `_bucket` series | ✅ |
| Dropped packets | `ws_messages_dropped_total{reason}` | ✅ split by reason |
| Queue depth | `ws_slow_consumers` (thresholded proxy) | ⚠️ no true depth histogram — recommend adding |
| Reconnect count | `rate(ws_connections_total)` + `ws_resume_requests_total` | ⚠️ derived, no dedicated counter |
| Per-symbol latency | — | ❌ not exported (cardinality) — see §1.6 strategy |
| CPU / Memory / GC | — | ❌ not in the custom exporter — see §1.7 |

## 1.5 Recommended alerts

| Alert | Expression (abbrev.) | For | Sev | Reasoning |
|---|---|---|---|---|
| **BusDown** | `ws_bus_up == 0` | 30s | page | Data plane dead; `/readyz` won't catch it (§1.2). |
| **NoIngressWhileConnected** | `rate(ws_messages_from_bus_total[5m]) == 0 and ws_connections_active > 0` | 2m | page | Publishers stalled or bus subscribed to nothing. |
| **GenuineDropsSustained** | `sum(rate(ws_messages_dropped_total{reason=~"overflow|slow_disconnect"}[5m])) > 0` | 10m | warn | Excludes `conflate` (expected). Sustained loss = undersized `SEND_QUEUE_SIZE` or sick clients. |
| **SlowConsumersHigh** | `ws_slow_consumers / clamp_min(ws_connections_active,1) > 0.01` | 5m | warn | >1% of clients can't keep up → network or fan-out width problem. |
| **FanoutP99High** | `histogram_quantile(0.99, sum by(le)(rate(ws_fanout_latency_seconds_bucket[5m]))) > 0.05` | 10m | warn | Hub dispatch >50ms p99 (bucket `0.05`). Index contention / GC. `>0.25` ⇒ page. |
| **CapacityNearLimit** | `ws_connections_active / 250000 > 0.85` | 5m | warn | Scale out before `capacity` rejects start. |
| **CapacityRejecting** | `rate(ws_connections_rejected_total{reason="capacity"}[5m]) > 0` | 2m | page | Node saturated; LB backstop firing → users turned away. |
| **AuthRejectSpike** | `rate(ws_connections_rejected_total{reason="auth"}[5m]) > 3*<baseline>` | 5m | warn | Credential stuffing, expired-token storm, or a broken client release. |
| **ResumeLossHigh** | `rate(ws_resume_unrecoverable_total[5m]) / clamp_min(rate(ws_resume_requests_total[5m]),1) > 0.05` | 10m | warn | `HISTORY_DEPTH` too shallow → user-visible gaps. |
| **ReadinessFlapping** | `changes(up{job="wsfanout",port="9090"}[10m]) > 3` | — | warn | Drain/capacity oscillation → reconnect storms across the fleet. |

## 1.6 Tracing

Per-message distributed tracing is **architecturally impossible** at this volume:
one span per tick at millions/s would (a) drown any trace backend, and (b)
defeat the copy-free hot path with per-span allocations. Trace the *rare and
valuable* instead:

- **Control-plane ops** — `subscribe` / `unsubscribe` / `resume` (`client.go:78-89`).
  Low volume, high diagnostic value (especially `resume`, which touches history).
- **Ingest → publish** on the *publisher* side (upstream of the bus), where
  volume is the symbol count, not the connection count.
- **Sampled data paths** — 1-in-N ticks, or Prometheus **exemplars** attached to
  `ws_fanout_latency_seconds` buckets so a p99 spike links to a real trace.

**Correlation IDs already in the protocol** — you do not need to invent one:

- `ReqID` (`protocol.go:34`) — client-supplied, echoed verbatim in `ack`/`error`
  and the `resume` ack (`hub.go:289-295, 346`). The natural key to stitch a
  control request to its response and to a server-side span.
- `NodeID` (`config.go:25`) — stamped into **every** server control frame
  (`welcome`, `ack`, `goaway`, `error`: `hub.go:200, 291; client.go:148, 158`).
  This is what pins a client session to a specific pod across logs, metrics
  (`instance` label), and traces. Defaulted to the pod name via the downward API.
- `ServerTs` in `welcome` (`hub.go:201`) — lets clients align clocks, which is
  what makes a client-measured end-to-end latency trustworthy.

To bridge to W3C tracing, carry `traceparent` as a header at connect (pre-upgrade,
where headers still flow) or inside `ReqID`, and propagate `node_id`+`req_id`
into the `slog` logger.

## 1.7 Logging, per-symbol latency, and the CPU/Mem/GC gap

**Structured logging** uses `log/slog` (`server.go:21`, `*slog.Logger` threaded
through `Server` and `Hub`). The existing lifecycle logs are exactly right — they
are *transitions*, not *events*:

```
"admin listener up" / "public ws listener up"   (server.go:79,85)
"shutdown: begin drain"                          (server.go:237)
"shutdown: announcing goaway to clients" active=N(server.go:250)
"shutdown: closing remaining connections" remaining=N (server.go:267)
```

**Do log:** connection lifecycle transitions; rejects (sampled — see below);
drain progress; and above all `resume_unrecoverable` (a silent data-loss event
that today is *only* a counter — add a sampled `slog.Warn` with `node_id`,
`subject`, `topic`).
**Do NOT log:** anything per-tick or per-fan-out. There is correctly zero
logging in `dispatch`/`pushData`. Rejects at the door can themselves be a flood
under attack, so log them **sampled** (1/N) or rely on
`ws_connections_rejected_total` for the count and log only a periodic summary.

**Per-symbol latency** — deliberately *not* a per-symbol histogram. With
thousands of symbols, `ws_fanout_latency_seconds{symbol=...}` would explode
Prometheus cardinality (series = symbols × buckets). Strategy instead:
1. **Exemplars** on the existing global histogram, tagged `symbol`, so a p99
   outlier names the offending symbol without a per-symbol series.
2. **Sampled spans** tagged `symbol` for 1-in-N ticks.
3. A bounded **top-N slowest-symbol** tracker logged every 5s (piggyback on
   `metricsPoller`, `hub.go:144`).

**CPU / Memory / GC — the biggest observability gap.** The custom exporter has
**no** process/runtime collectors: no `go_goroutines`, no `go_memstats_*`, no
`go_gc_duration_seconds`, no `process_cpu_seconds_total`. For a memory-bound,
goroutine-per-connection box this is the gap that will hurt first. Recommended
additions (all stdlib via `runtime/metrics`, rendered through the same
`lineWriter`):

| Signal | Why it is load-bearing *here* |
|---|---|
| `go_goroutines` | The model is **~2 goroutines/connection** — `serve()` runs the read pump on the handler goroutine and spawns one write pump (`client.go:46-54`). At `MAX_CONNECTIONS=250000` that is **~500k goroutines**. This is your truest saturation gauge and should track `2 × ws_connections_active`. |
| `go_memstats_heap_inuse_bytes` / `/memory/classes` | Memory is the real ceiling: `SEND_QUEUE_SIZE×conns` + `HISTORY_DEPTH×topics×frame` (history alone ≈ 160MB at 5k topics × 1024 × 32B, `history.go:17-21`). |
| `go_gc_duration_seconds`, `/gc/pauses` | GC stop-the-world is the hidden source of `ws_fanout_latency_seconds` p99 spikes. |
| `GOMEMLIMIT` / `GOGC` visibility | A soft memory limit is the safety net against OOM-kill on a box whose footprint scales with connections; you cannot tune what you cannot see. |

## Key takeaways — Observability

1. **Metrics are the load-bearing pillar**; the exporter is hand-rolled so each
   update is one atomic instruction (`metrics.go:1-12`). Logging and tracing are
   reserved for lifecycle and sampled/control-plane work — never per-tick.
2. **`ws_fanout_latency_seconds` measures enqueue, not delivery.** High p99 = hub
   bottleneck; slow clients live in `ws_slow_consumers` + `ws_messages_dropped_total`.
   Treat them as independent diagnoses.
3. **Split drops by reason.** `conflate` is healthy by design; alert only on
   `overflow`/`slow_disconnect`.
4. **Known gaps to close:** no true queue-depth metric, no `idle` close reason,
   `/readyz` ignores `ws_bus_up`, and — most importantly — **no CPU/mem/GC/goroutine
   metrics**. Add `runtime/metrics` collectors; `go_goroutines ≈ 2× connections`
   is the saturation signal this system is currently flying without.

---

# Part 2 — Security

## 2.1 Authentication at the edge: verify *before* the upgrade

The single most important security decision is **where** auth happens.
`server.handleWS` (`server.go:96-137`) runs every rejection gate *before*
`ws.Upgrade`:

```
draining? ──► capacity? ──► origin OK? ──► authenticate ──► UPGRADE ──► hub.NewClient
  (503)        (503)          (403)          (401)
```

This is **DoS economics**. A rejected peer (`server.go:117-121`) costs one cheap
HTTP 401 and nothing else — *no goroutine, no send queue, no hub slot, no history
retention*. Contrast with auth-after-upgrade, where every unauthenticated
attacker would first cost you a hijacked socket, two goroutines (`client.go`),
and a `SEND_QUEUE_SIZE`-sized buffer before you reject them. Authenticating first
makes flooding the door arbitrarily cheap *for us* and useless *for them*.

### Walking `auth.go`

`Verifier.Verify` (`auth.go:72-122`) does, in order:

1. Split on `.`; require exactly 3 parts (`auth.go:73-76`) — else `ErrMalformed`.
2. Decode the header and **explicitly require `alg == HS256`**, case-insensitively
   (`auth.go:87-89`). This one check is the entire defense against two classic
   attacks (§2.2).
3. Recompute `HMAC-SHA256(secret, header "." payload)` and compare with
   **`hmac.Equal`** — constant time (`auth.go:96-104`).
4. Decode claims; enforce `exp` and `nbf` with **leeway** (`JWT_LEEWAY`, default
   30s, `config.go:134`): expired if `now-leeway ≥ exp`; not-yet-valid if
   `now+leeway < nbf` (`auth.go:115-120`).

`Claims` (`auth.go:28-36`) are `sub, exp, nbf, iat, iss, tier`. `tier` is the
hook for per-class limits (max topics, rate) "without a DB hit" — i.e.
authorization decisions ride in the signed token. The `Verifier` is immutable
after construction and therefore concurrency-safe (`auth.go:51-56`).

### HS256 vs RS256/ES256

| | HS256 (this system) | RS256 / ES256 |
|---|---|---|
| Key | One **shared secret** (`JWT_SECRET`, `config.go:73`) | Private key signs; gateways hold only the **public** key |
| Trust domain | **Single org** — auth service + gateways operated together | Issuer is **not fully trusted** by the verifier |
| Cost | HMAC: fast, allocation-free, ~constant time | Asymmetric verify: slower |
| Risk | Secret is on every gateway → blast radius if leaked | Public key leaking is harmless |

The code's own comment (`auth.go:6-12`) states the rule: HS256 for one trust
domain; switch to RS256/ES256 and distribute only the public key if gateways
must verify tokens from a party they don't fully trust — "only the Verify step
changes." For a fintech fan-out where the same org runs everything, HS256 is the
right, faster call **provided the secret is a real Kubernetes Secret and rotated**.

### The two attacks this code blocks

| Attack | Mechanism | How `auth.go` blocks it |
|---|---|---|
| **`alg: none` forgery** | Attacker sets header `{"alg":"none"}` and sends an empty signature; naive libraries "verify" with no key. | `strings.EqualFold(h.Alg,"HS256")` rejects anything that isn't HS256 (`auth.go:87`). |
| **RS256→HS256 key confusion** | Server expects RS256 (public key). Attacker signs an HS256 token using the **public key as the HMAC secret**; a library that picks the algorithm from the header verifies it. | Same explicit `alg` pin — the algorithm is never taken from the token. The secret is HMAC-only and never an RSA public key. |

Plus the timing channel: `hmac.Equal` (`auth.go:102`) prevents an attacker from
recovering a signature byte-by-byte via comparison timing.

### The three token-delivery methods and their trade-offs

`authenticate` (`server.go:147-173`) accepts the token three ways, in priority
order:

| Method | Code | Use case | Security trade-off |
|---|---|---|---|
| `Authorization: Bearer <jwt>` | `server.go:152-153` | Non-browser clients (services, load generator) | **Best.** Header isn't logged by default, not in URL, not in Referer. |
| `?token=<jwt>` | `server.go:154-155` | Quick/simple clients | **Worst.** Query strings **leak into access logs, proxy logs, and `Referer`** (`server.go:142` warns this). Tokens are credentials — treat a leaked URL as a leaked password. |
| `Sec-WebSocket-Protocol: bearer.<jwt>` | `server.go:156-163` | **Browsers** (the only header JS can set on a WS) | Acceptable workaround. The server **must echo the exact subprotocol** back or the handshake fails (`server.go:145-146, 123-124`). Avoids the query-string leak. |

**Opinion:** disable the `?token=` path in production, or accept it only over
TLS *and* scrub it from logs at the edge. The browser-subprotocol method exists
precisely so you don't have to.

> **Critical default-open footgun:** `AUTH_ENABLED` defaults to **`false`**
> (`config.go:132`), and when off, `authenticate` returns `"anonymous"` with no
> verification (`server.go:148-150`). Production **must** set `AUTH_ENABLED=true`
> (then `validate()` requires a non-empty `JWT_SECRET`, `config.go:154-156`).

## 2.2 Token refresh & re-auth on reconnect

The fundamental tension: **tokens are short-lived; WebSockets are long-lived.**
HAProxy's `timeout tunnel 1h` (`haproxy.cfg:56`) lets a single socket live an
hour; a 5-minute access token will expire 55 minutes into that connection.

**What this code does today:** `Verify` is called **exactly once**, at connect
(`server.go:168`). There is **no** periodic re-validation and **no** revocation
check. A connection that authenticated successfully **outlives its token** until
it disconnects.

| Strategy | Fit with this system |
|---|---|
| Short-lived access token, verified at connect | ✅ Already the model. Keep `exp` short (minutes). |
| **Re-auth on every reconnect** | ✅ Natural fit — the resume/migration flow (`goaway` → reconnect, `client.go:155`) already forces a fresh handshake, and `MAX_CONNECTIONS`/drain cause frequent reconnects. Each reconnect re-runs `Verify`, so token lifetime effectively caps at the reconnect interval. |
| Periodic re-validation mid-connection | ❌ **Not implemented.** Add a per-connection ticker that re-verifies a refreshed token the client pushes on the control plane, closing with `CodeUnauthorized` (`protocol.go:54`) on failure. |
| Revocation: deny-list or `token version` in claims | ❌ Not implemented. For instant revocation, add a `ver`/`jti` claim and check it against a small in-memory deny-list refreshed from the bus. |
| Token expires mid-connection | ⚠️ Today: nothing happens until reconnect. Decide policy: hard-close on `exp`, or grace until next reconnect. |

**Recommendation:** rely on short `exp` + re-auth-on-reconnect as the baseline
(cheap, already wired), and add a lightweight `ver`-claim deny-list for the
"revoke a compromised user *now*" requirement. Without one, your revocation SLA
is "whenever the socket happens to drop."

## 2.3 Replay & idempotency

- **Token replay** — a stolen token is a bearer credential: anyone holding it is
  authenticated until `exp`. Mitigations are short `exp`, TLS (so it can't be
  sniffed, §2.6), and revocation (§2.2). `nbf`/`iat` narrow the window; they do
  not stop replay within it.
- **Message replay** — the protocol's per-symbol monotonic `Seq` (`protocol.go:87-91`)
  plus client-side dedup ("ignore `seq ≤ last_seq`") makes replayed *data* frames
  idempotent, and `ReqID` (`protocol.go:34`) makes control retries idempotent.
- **But dedup is a correctness control, not an auth control.** Seq-dedup
  prevents *double-processing*; it does nothing against an attacker who holds a
  valid token. Don't confuse "exactly-once delivery" with "authenticated."

## 2.4 DDoS & layered rate limiting

Defense in depth, outermost to innermost:

| Layer | Control | Concrete directive / default |
|---|---|---|
| L3/L4 | Cloud scrubbing / SYN-flood protection | (upstream of HAProxy — out of repo scope) |
| Edge L7 | **Per-source connection-rate limit** | HAProxy stick-table: `stick-table type ip size 1m expire 10s store conn_rate(10s)` + `http-request deny deny_status 429 if { sc_conn_rate(0) gt 100 }` — **deny a source IP opening >100 conns/10s** (`haproxy.cfg:75-77`). |
| Edge L7 | Handshake slow-loris | `timeout http-request 10s` (`haproxy.cfg:48`). |
| Node admission | **Capacity shedding** | `ConnCount() >= MAX_CONNECTIONS` → **503** + `ConnRejected{capacity}` (`server.go:102-108`); `MAX_CONNECTIONS=250000` (`config.go:143`). `/readyz` also 503s so the LB stops routing first (`server.go:216`). |
| Node admission | Drain shedding | `draining` → 503 `{draining}` (`server.go:97-100`). |
| Per-connection | Handshake slow-loris (in-process) | `ReadHeaderTimeout = HANDSHAKE_TIMEOUT` (5s, `server.go:68`, `config.go:114`) bounds time to send the upgrade request. Post-upgrade, per-frame deadlines take over. |
| Per-connection | Idle / slow-loris post-upgrade | read idle deadline reset each frame, `READ_TIMEOUT=70s` (`ws.go:189-191`, `config.go:110`). |
| Per-connection | Oversized payload | `MAX_MESSAGE_SIZE=64KiB` (§2.7). |
| Per-connection | **Subscription bomb** | `MAX_TOPICS_PER_CONN=10000` (§2.5). |

The key design property: **admission control sheds load at the door rather than
melting down** (`server.go:103-105`). The LB should have already stopped routing
via `/readyz`; the in-handler `capacity` check is the backstop for the race
window. Note the edge limiter is **per-IP** — a distributed flood from many IPs
needs the L3/L4 layer; HAProxy's `conn_rate` only stops a single abusive source.

## 2.5 Subscription-bomb & amplification abuse

A broadcast gateway has a unique abuse vector: **one client subscribing to
everything**. Because fan-out cost is `O(subscribers per topic)`, a client that
subscribes to thousands of topics inflates `ws_subscriptions_active`, the index
size, and — on disconnect — the cleanup cost (`unregister` iterates `c.subs`,
`hub.go:229-243`).

Control: `MAX_TOPICS_PER_CONN` (default **10000**, `config.go:144`), enforced in
`subscribe` (`hub.go:259-264`) — exceeding it returns `CodeTooManyTopics` (4003)
and registers only what fit. The `tier` claim (`auth.go:35`) is the intended
lever to set this **per class** (e.g. free tier = 50 topics, pro = 10k).

**Opinion:** the 10,000 default is generous — fine as a memory backstop, too
loose as an abuse control. Drive the effective cap from `tier` so a free account
can't pin 10k topics. Watch `ws_subscriptions_active / ws_connections_active`
and the amplification ratio (§1.2) as the early-warning signals.

## 2.6 TLS termination & internal mTLS

- **Where:** TLS terminates at **HAProxy**; gateways speak **plaintext
  internally** (`haproxy.cfg:30`). The prod bind is `bind *:443 ssl crt
  /etc/haproxy/certs/ wss alpn http/1.1` with an HTTP→HTTPS redirect
  (`haproxy.cfg:69-71`, currently commented for local/dev which binds `*:80`).
- **Cipher / version floor:** `ssl-default-bind-ciphers
  ECDHE-…-AES128-GCM-SHA256`, `ssl-default-bind-options ssl-min-ver TLSv1.2
  no-tls-tickets` (`haproxy.cfg:32-33`). TLS 1.2 floor + forward-secret ECDHE
  suites + ticket reuse disabled. **Opinion:** raise the floor to TLS 1.3 where
  your client base allows; it removes whole categories of downgrade/renegotiation
  risk and is faster.
- **`wss`** is just WebSocket-over-TLS — the same `:443` bind, signalled by
  `alpn http/1.1`. Clients connect to `wss://`.
- **Internal hop:** the LB→gateway and gateway→bus/publisher links are plaintext
  inside the cluster. For a fintech workload that is a real residual risk:
  **enable mTLS** on the bus/publisher links (`BusKind` ∈ `mesh|redis|nats`,
  `config.go:62-66`) and use a service mesh or cluster NetworkPolicy so the
  cleartext hop is not reachable laterally.

## 2.7 WAF, Origin validation, and Cross-Site WebSocket Hijacking

**The attack (CSWSH):** WebSocket handshakes are ordinary HTTP GETs and **are
not subject to the Same-Origin Policy** — a malicious page `evil.com` can open
`wss://your-gateway/ws` and the victim's browser will **attach their cookies/
ambient credentials automatically**. If the server authenticates by cookie/
session alone, the attacker now has an authenticated socket to your data. This is
CSRF for WebSockets.

**Two independent defenses, both required:**

1. **`Origin` allowlist.** `checkOrigin` (`server.go:178-192`): if
   `ALLOWED_ORIGINS` is set, a present-but-non-allowlisted `Origin` is rejected
   with `403` + `ConnRejected{origin}`. Semantics: empty list → allow any
   (**dev only**, `config.go:75-77`); **missing** `Origin` → allowed (so
   non-browser clients like the load generator still work); present + mismatched
   → rejected. A browser cannot forge `Origin`, so the allowlist defeats CSWSH.
2. **Token auth** (§2.1). Because a *missing* Origin is allowed (for non-browser
   clients), Origin alone is not sufficient — a non-browser attacker simply omits
   it. The bearer token is what stops that. This system uses a token (not ambient
   cookies), which is itself the strongest CSWSH mitigation; Origin is the
   belt-and-suspenders for browser flows.
3. **Edge ACL (defense in depth).** HAProxy can reject forged origins *before*
   they reach a backend: `acl good_origin hdr(Origin) -i https://app.example.com`
   + `http-request deny if is_websocket !good_origin` (`haproxy.cfg:82-85`,
   commented). Enabling it means a bad-origin request never costs a gateway a
   cycle. A WAF at the edge complements this for signature-based filtering.

## 2.8 Input validation & resource limits as security

In `internal/ws/ws.go`, validation *is* a DoS control — every limit caps memory
or CPU an attacker can force you to spend:

| Control | Enforcement | Threat blocked |
|---|---|---|
| **Max message size** | `length > c.maxMessageSize` → close `1009`; fragmented total checked too (`ws.go:171-173, 242-244`). `MAX_MESSAGE_SIZE=64KiB` (`config.go:113`). | Memory-exhaustion via one huge frame or endless fragments (`payload = make([]byte, length)`). |
| **Masking rules** | Client→server frames **must** be masked; server frames must **not** be (`ws.go:235-240`). | Protocol-confusion / proxy cache-poisoning that relies on mismatched masking (RFC 6455 §5.1). |
| **RSV bits zero** | `b0&0x70 != 0` → protocol error (`ws.go:200-203`). | Smuggling via unnegotiated extensions. |
| **Control-frame limits** | Control frames must be FIN and ≤125 bytes (`ws.go:228-231`). | Oversized/fragmented control frames as a parser-abuse vector. |
| **Length high-bit** | 64-bit length with top bit set → reject (`ws.go:221-223`). | Malicious length integer overflow. |
| **JSON bomb** | Only the **control plane** is JSON, capped at 64KiB; data ticks from clients are ignored entirely (`client.go:64-67`). | Deeply-nested/huge JSON CPU blowup — bounded by the 64KiB cap. **Opinion:** the control plane could use a *smaller* cap than 64KiB since `subscribe`/`resume` are tiny. |

## 2.9 Threat model

| Threat | Control in this system | Residual risk |
|---|---|---|
| `alg:none` token forgery | Explicit `alg==HS256` (`auth.go:87`) | None for this vector. |
| RS256→HS256 key confusion | Same `alg` pin; secret is HMAC-only | None for this vector. |
| Signature timing side-channel | `hmac.Equal` constant-time (`auth.go:102`) | None. |
| Stolen-token replay | Short `exp`+leeway, re-auth on reconnect | **Valid until `exp`; no revocation** — add `ver`/`jti` deny-list (§2.2). |
| Token leak via URL | Bearer/subprotocol methods exist | `?token=` still accepted (`server.go:154`) → leaks in logs/Referer. Disable in prod. |
| Mid-connection token expiry | — | **Not enforced**; socket outlives token until reconnect. |
| CSWSH (cross-site WS hijack) | `checkOrigin` allowlist + token; edge ACL available | Missing-`Origin` allowed → relies on token for non-browser; enable edge ACL. |
| Connection flood (single IP) | HAProxy `conn_rate` >100/10s → 429 (`haproxy.cfg:77`) | Per-IP only. |
| Connection flood (distributed) | `MAX_CONNECTIONS`→503 + `/readyz` shedding | Needs L3/L4 scrubbing upstream. |
| Slow-loris (handshake) | `ReadHeaderTimeout=5s` + edge `http-request 10s` | Low. |
| Slow consumer / mem exhaustion | Bounded `SEND_QUEUE_SIZE` + drop policy (`sendqueue.go`) | `conflate` loses data **by design**; per-conn memory bounded. |
| Oversized frame / fragments | `MAX_MESSAGE_SIZE=64KiB` (`ws.go:242`) | 64KiB still parsed (CPU); shrink control-plane cap. |
| Subscription bomb / amplification | `MAX_TOPICS_PER_CONN=10000` (`hub.go:259`) | Default high; drive from `tier`. |
| Protocol/masking abuse | Strict masking + RSV + control-frame checks (`ws.go`) | Low. |
| Eavesdropping / MITM | TLS termination at HAProxy, TLS1.2+, ECDHE (`haproxy.cfg:32-33`) | **Cleartext LB→gw→bus hop** inside cluster — add mTLS/NetworkPolicy. |
| Admin/metrics exposure | Separate admin port `:9090`, never public (`server.go:1-7`) | Port itself is **unauthenticated** — enforce via NetworkPolicy/firewall. |
| Auth disabled by misconfig | `validate()` requires secret *if* enabled | `AUTH_ENABLED=false` default → **open gateway** if forgotten (`config.go:132`). |

## Key takeaways — Security

1. **Auth before upgrade is the keystone** (`server.go:96-137`): a rejected peer
   costs an HTTP 401 and zero resources. This is what makes flooding pointless.
2. **One explicit line — `alg==HS256` (`auth.go:87`) — plus `hmac.Equal`**
   neutralizes `alg:none`, RS256→HS256 key confusion, and the timing channel.
   HS256 is the correct choice for a single trust domain; the path to RS256 is a
   one-function change.
3. **The token-lifetime gap is the top thing to fix.** Auth is checked **once**,
   at connect; there is no mid-connection re-validation or revocation. Pair
   short `exp` + re-auth-on-reconnect with a `ver`-claim deny-list.
4. **Defense is layered and mostly already present** — HAProxy `conn_rate`,
   `MAX_CONNECTIONS` admission, `MAX_MESSAGE_SIZE`, `MAX_TOPICS_PER_CONN`,
   strict framing, Origin allowlist. The job is to **turn on the defaults that
   ship off**: `AUTH_ENABLED=true`, `ALLOWED_ORIGINS=<your origins>`, the edge
   Origin ACL, TLS bind, and internal mTLS.
5. **CSWSH is real for WebSockets** — Origin allowlist *and* token are both
   required, because each covers the other's blind spot.
