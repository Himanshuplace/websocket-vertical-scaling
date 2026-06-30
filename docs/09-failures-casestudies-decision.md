# 09 — Failure Scenarios, Case Studies & Decision Matrix

> Covers: step-by-step failure timelines; how large systems (NSE, Binance,
> Coinbase, Discord, Slack, WhatsApp, Zerodha) likely scale WebSockets; a
> full comparison of complete architectures; and the decision matrix.
> (Topics 22, 24, 25, 26.)

## Part A — Failure scenarios, step by step (Topic 22)

For each: the timeline, what the user experiences, and why the system survives.
The recurring theme — **degrade and recover via seq+resume, never corrupt or
stall.**

### A.1 Redis crashes (the bus is Redis Pub/Sub)

```
 t0  Redis primary dies.
 t0  Gateways' bus subscriptions error; ws_bus_up should drop; no new ticks flow.
 t0  Clients still CONNECTED (sockets are on the gateways, not Redis) — the feed
     just pauses. This is the key point: a bus outage is a DATA STALL, not a
     mass disconnect.
 t1  Redis Sentinel/managed failover promotes a replica (~1–10s).
 t1  Gateways' redis client auto-reconnects, re-SUBSCRIBEs all active topics
     (the gateway re-issues interest from its index).
 t2  Ticks resume. Clients detect the seq gap over the stall window and request
     resume; gateway history fills it (or snapshot if the stall exceeded history
     depth).
```

User experience: a brief freeze in prices, then a catch-up. No reconnect, no
crash. **Mitigation built-in:** liveness (`/healthz`) deliberately does NOT depend
on Redis, so a bus blip never makes K8s restart the whole fleet (which would turn
a data stall into a connection storm). Async replication means the last few
published messages may be lost on failover — recovered by resume.

### A.2 Kafka crashes (Kafka is the durable spine)

Kafka is a *log*, not the push edge ([doc 03](03-broadcast-bus.md)), so it sits
behind a fan-out service feeding the pub/sub bus.

```
 t0  A Kafka broker dies. Partitions it led are re-elected to in-sync replicas
     (seconds). Producers/consumers retry; nothing is lost (replication factor ≥3).
 t0  The fan-out service's consumer rebalances to the new leaders; a brief pause.
 t1  Fan-out resumes from its committed offset — EXACTLY where it left off
     (this is Kafka's superpower). Downstream pub/sub + gateway resume cover the
     gap to clients.
```

User experience: same brief stall as A.1. Kafka's durability means even a total
cluster restart loses nothing on disk — the feed replays from the last offset.

### A.3 NATS crashes (the bus is NATS)

```
 t0  A NATS server in the cluster dies.
 t0  Clients (our gateways) using nats.go auto-reconnect to another cluster node
     (MaxReconnects(-1)); the ReconnectBufSize buffers publishes across the blip.
 t1  Subscriptions are re-established on the new node; ticks resume.
```

NATS clustering is designed for this — subject interest is propagated across the
cluster, so any node can serve any subject. Core NATS is at-most-once, so the
blip's messages are recovered by gateway resume (or use JetStream for durability).

### A.4 One WebSocket gateway crashes (ungraceful)

```
 t0  gw2 OOM/panic/power-loss. Its sockets die (RST) or go silent (half-open).
 t0  HAProxy /readyz checks to gw2 fail.
 t0  Clients on gw2: see RST immediately, OR detect via missed pongs within
     READ_TIMEOUT (70s) if silent.
 t1  HAProxy marks gw2 DOWN after `fall 3` (~6s) → no new routing there.
 t1+ Clients reconnect (backoff+jitter) → leastconn → gw1/gw3 → re-auth →
     re-subscribe → resume from cursors.
```

User experience: sub-second to a few seconds blip, then continues from `lastSeq`.
Survivors must have N−1 headroom; `MAX_CONNECTIONS` sheds load if a survivor
fills. (Full detail: [doc 05](05-backpressure-resilience.md) §B.)

### A.5 Entire Kubernetes node dies

```
 t0  Node fails. All pods on it (maybe several gateways) vanish at once.
 t0  Node NotReady; after the node-eviction timeout, pods are rescheduled
     elsewhere.
 t1  This is a multi-gateway loss → a larger reconnect wave. Defenses:
       - topologySpreadConstraints kept gateways on DIFFERENT nodes, so one node
         holds only a fraction of the fleet (bounds blast radius).
       - PDB + spread mean not everything is co-located.
       - Client backoff jitter smears the reconnect wave; survivors admit-control
         with 503 if briefly overloaded.
 t2  Rescheduled pods become Ready; leastconn refills them; HPA may scale up.
```

User experience: a blip for the fraction of users on that node; resume continues
them. The architectural defense is **spreading** so "a node" is never "the fleet".

### A.6 Load balancer dies

```
 t0  An HAProxy instance dies. (You run ≥2 behind a VIP/Anycast/cloud LB.)
 t0  Its in-flight tunnels drop → those clients reconnect.
 t1  DNS/Anycast/keepalived routes new connections to the surviving LB(s).
 t1+ Reconnecting clients land on a healthy LB → a gateway → resume.
```

Mitigation: **never one LB.** Multiple HAProxy nodes behind a cloud L4 LB / VIP
with health-checked failover. A *reload* (not a crash) drops nothing thanks to
seamless reload ([doc 02](02-load-balancing.md)).

### A.7 Network partition

```
 t0  The fleet splits: some gateways + part of the bus on each side.
 t0  Each side keeps serving its connected clients from the bus partition it can
     reach. Gateways are independent and stateless — neither side needs the other
     to function.
 t1  The risk is the BUS: a partitioned Redis/NATS may deliver to only one side,
     so clients on the "wrong" side see a tick gap.
 t2  Heal → bus reconverges → clients resume gaps.
```

Because **no consensus is on the data path**, a partition causes *gaps* (detected,
recovered), not corruption or a wedged fleet. The only place to be careful is any
*singleton* (the single-writer publisher): use leases + fencing so a partition
can't create two writers for one symbol ([doc 06](06-deployment-and-ha.md) §B.3).

### A.8 Client reconnects to another server

This is the **designed-for** path, not a failure: re-auth (token) → re-subscribe
(client states its topics) → resume (cursor → history gap fill, or snapshot). No
server-side migration of state is needed because there is no authoritative
per-connection state to migrate. ([doc 01](01-architecture-overview.md),
[doc 05](05-backpressure-resilience.md).)

### A.9 Duplicate packets arrive

The client's `seq <= lastSeq` rule drops them; application state is never
double-applied (**effectively-once**, [doc 04](04-subscriptions-ordering-delivery.md)).
Duplicates are *expected* during resume overlap and are harmless by construction.

### A.10 Messages arrive out of order

Within a symbol this shouldn't happen (single sequencer + order-preserving bus +
topic-affine dispatch). If it ever did (e.g., misconfigured dual publishers), the
client sees a seq gap or a stale seq: it drops the stale one and requests resume,
so it **never applies out-of-order data**. The contract to the client is
"monotonic per symbol; anomalies are detectable and recoverable".

### Failure-handling summary

| Failure | Connections | Data | Recovery mechanism | User impact |
|---|---|---|---|---|
| Redis/NATS down | survive | stall | failover + re-subscribe + resume | brief freeze |
| Kafka down | survive | stall | offset replay + resume | brief freeze |
| Gateway crash | drop (that node) | safe | reconnect + resume | sub-sec–few-sec blip |
| K8s node dies | drop (fraction) | safe | spread + reschedule + resume | partial blip |
| LB dies | drop (that LB) | safe | multi-LB failover + reconnect | blip |
| Partition | survive | gaps | heal + resume; fence singletons | partial gaps |
| Reconnect elsewhere | by design | safe | re-auth/sub/resume | seamless |
| Duplicate / reorder | n/a | safe | seq dedup / gap+resume | none |

## Part B — How the big systems likely do it (Topic 24)

Architecture patterns (public talks/engineering blogs), not proprietary internals.

- **Binance / Coinbase (crypto exchanges).** Stateless WS edge fleets behind L4
  LBs; a matching engine produces a sequenced feed; an internal fan-out tier
  (often a fast pub/sub or custom multicast) pushes to edge nodes; edges fan out
  to subscribers. Heavy use of **conflation/throttling tiers** (free users get
  coarser/diff-depth book updates), **per-stream sequence numbers** with REST
  snapshot + WS diff resync (Binance's documented "get a depth snapshot, then
  apply diffs by `U`/`u` sequence" is *exactly* the snapshot+resume model here).
  Regional clusters for latency.
- **NSE / Zerodha / Upstox (Indian market data).** Exchange multicasts a
  sequenced binary feed (low-latency, UDP multicast on the co-lo network) to
  brokers; brokers run a **ticker/fan-out service** that ingests the multicast,
  and a **stateless WebSocket tier** that fans out compact **binary** ticks to
  retail clients (Zerodha's Kite Ticker is a binary WS protocol with subscribe
  modes — LTP/quote/full — i.e., bandwidth tiers, same idea as our wire format +
  conflation). Snapshot via REST + live via WS.
- **Discord.** **Stateful, partitioned** core (guilds sharded across processes
  in Elixir/Erlang — the BEAM is built for millions of cheap processes ≈
  goroutines), with a **stateless WS gateway** in front. Sessions are resumable
  (`RESUME` with a sequence number + session id replays missed events — again the
  resume model). Heavy fan-out optimization for huge guilds.
- **Slack.** WebSocket gateway ("flannel"/edge) that holds connections and a
  **per-connection cache** to fan out workspace events; presence and channel
  state are partitioned services behind it. Reconnect with a `last_event_ts` /
  sequence to catch up.
- **WhatsApp.** Famous for **millions of connections per box** on FreeBSD/Erlang
  via an epoll/event-loop process model (not goroutine/thread-per-conn) — the
  scaling lesson that motivates our "switch to epoll past ~250K/node"
  ([doc 07](07-performance-and-internals.md)). Persistent connections, efficient
  binary protocol, aggressive kernel tuning.

The cross-cutting pattern everyone converges on: **stateless (or cheap-process)
connection edge + a sequenced feed + snapshot/resync by sequence + binary wire +
conflation/tiers + regional clusters.** This project implements that pattern in
miniature.

## Part C — Comparing complete architectures (Topic 25)

Six end-to-end designs, each evaluated on the same axes.

### 1) LB → WS servers → Redis Pub/Sub  *(this repo's `redis` mode)*
- **Advantages:** dead simple, ubiquitous ops knowledge, server-side interest
  routing, fine latency. Fast to build.
- **Disadvantages:** at-most-once (needs resume layer); classic Pub/Sub doesn't
  shard in Cluster; Redis single-threaded core caps one instance.
- **Latency:** bus ~0.1–0.5 ms; end-to-end dominated by client RTT.
- **Scalability:** to large fleets with sharded pub/sub or a dedicated instance.
- **Ops complexity:** low. **Cost:** low.
- **Failure handling:** Sentinel/managed failover + gateway resume (A.1).
- **Best for:** most teams; market data, notifications, dashboards. **The default.**

### 2) LB → WS servers → NATS
- **Advantages:** lowest-latency mainstream pub/sub (~50–250µs), native
  clustering, subject wildcards, single lightweight binary; great fan-out.
- **Disadvantages:** core is at-most-once (JetStream for durability adds ops);
  smaller operational familiarity than Redis.
- **Latency:** bus tens–hundreds of µs.
- **Scalability:** excellent (clustering + leaf nodes for geo).
- **Ops complexity:** low–medium. **Cost:** low.
- **Failure handling:** auto-reconnect + cluster failover + resume (A.3).
- **Best for:** latency-sensitive feeds, gaming state, multi-region (leaf nodes).

### 3) LB → Kafka → WS servers
- **Advantages:** durable, replayable, decouples producers/consumers, perfect for
  audit/late-joiners/reprocessing; ordering per partition.
- **Disadvantages:** pull-based + batched ⇒ higher latency; **wrong as the last
  hop** to gateways; heavy ops (partitions, ZK/KRaft).
- **Latency:** ~2–10 ms (tunable down with throughput cost).
- **Scalability:** massive throughput; consumer-group fan-out (not push).
- **Ops complexity:** high. **Cost:** medium–high.
- **Failure handling:** best-in-class (offset replay, replication) (A.2).
- **Best for:** the **durable spine** behind a pub/sub edge — not the edge itself.
  Use as Kafka→fan-out→Redis/NATS→gateways.

### 4) LB → Aeron Cluster
- **Advantages:** µs-and-below latency, reliable UDP (unicast/multicast),
  flow-control + NAKs, replay via archive; HFT-grade determinism.
- **Disadvantages:** specialist complexity; JVM-centric tooling; overkill once the
  last hop is the public internet.
- **Latency:** single-digit µs internally.
- **Scalability:** excellent on a controlled network.
- **Ops complexity:** high (expertise-gated). **Cost:** high (people, not boxes).
- **Failure handling:** built-in reliability + cluster consensus.
- **Best for:** exchange-core fan-out / internal ultra-low-latency tiers, *behind*
  a WS edge — not the client-facing hop.

### 5) LB → Custom UDP multicast
- **Advantages:** theoretically optimal fan-out (one send → N receivers via the
  network), µs latency.
- **Disadvantages:** you build reliability (seq + NAK + gap-fill), needs
  multicast-capable network (not available in most clouds/public internet), no
  durability.
- **Latency:** µs.
- **Scalability:** superb *internally* on supporting networks.
- **Ops complexity:** high (you reinvent a reliability protocol). **Cost:** medium.
- **Failure handling:** your problem (NAK/retransmit/snapshot).
- **Best for:** on-prem/co-lo internal feed distribution (e.g., exchange→brokers),
  never the client edge.

### 6) LB → Shared Memory + Local Fan-out
- **Advantages:** ~100 ns intra-host hand-off, zero network for co-located
  producer+gateways.
- **Disadvantages:** **single host only** — doesn't solve horizontal scale by
  itself; needs a network bus to cross hosts.
- **Latency:** nanoseconds (same box).
- **Scalability:** vertical only; combine with a network bus to go horizontal.
- **Ops complexity:** medium. **Cost:** low.
- **Failure handling:** host loss = total loss for that host.
- **Best for:** the intra-host leg of a hybrid (ingest + gateways co-located, mmap
  ring feeds local fan-out; a network bus replicates across hosts).

```
 latency:   shared-mem < UDP-mcast/Aeron < NATS < Redis < RabbitMQ < Kafka
 durability:        Kafka > Streams/JetStream > (everything ephemeral)
 simplicity:        Redis ≈ NATS > mesh > Kafka > Aeron/UDP/ZeroMQ
 client-edge fit:   NATS/Redis  ✓ ;  Kafka/Aeron/UDP/shmem ✗ (use behind the edge)
```

## Part D — Decision matrix (Topic 26)

| Use case | Recommended architecture | Why |
|---|---|---|
| **Stock-market broadcasting** | LB → stateless WS edge → **NATS or Redis Pub/Sub**, with **Kafka/Streams as durable spine**, **binary** wire, **conflation** tiers, **per-symbol seq + snapshot/resume**, regional clusters | Fan-out-heavy, latency-sensitive, ordering per symbol, must survive bus blips. Exactly this project's shape. |
| **Chat / messaging** | Stateless WS edge → **partitioned channel/room service** (consistent-hash by room) + **durable log** (Kafka) for history; resume by message id | Needs server-side per-room membership/history and durable backfill; unicast/presence → directory. (Discord/Slack shape.) |
| **Gaming (real-time state)** | **NATS** (or custom UDP/Aeron internally) for µs fan-out; **authoritative state partitioned by match/room**; often **UDP/WebTransport** to clients for loss-tolerant low latency | Latency + per-room authority dominate; some loss is acceptable (interpolation) so at-most-once + state snapshots beat lossless. |
| **IoT telemetry** | **MQTT** (or WS+MQTT bridge) → **Kafka** for durable ingest; topic hierarchy (trie), QoS levels, huge device fan-in | Millions of intermittent devices, hierarchical topics, store-and-forward, QoS — MQTT is purpose-built; Kafka durably absorbs the firehose. |
| **Notifications / presence** | LB → stateless WS edge → **Redis Pub/Sub** (per-user topic) + Redis for presence/registry; at-least-once with client dedup | Low rate, fan-out per user, simple; per-user topic = unicast without a directory ([doc 01]). |

### What I would build today, and why

For a **high-frequency market-data broadcaster** (the prompt's target), today I'd
build **exactly this project's architecture**, with these concrete choices:

1. **Stateless Go WS gateways** behind **HAProxy (L7) → cloud L4 NLB** at the edge
   (L7 for upgrade/health/observability; NLB for raw connection scale + TLS).
2. **NATS** as the push bus (lowest mainstream latency, native clustering + leaf
   nodes for geo) — or **Redis Pub/Sub** if the team's ops gravity is Redis.
   Server-side interest, per-topic subscribe on 0→1.
3. **Kafka** (or Redis Streams) as the **durable spine** behind a fan-out service,
   so I get replay/audit/late-joiners without paying log latency on the hot path.
4. **Per-symbol sequence numbers** assigned by a **single writer per symbol**
   (consistent-hash partitioned, lease+fencing for HA) → ordering + dedup +
   resume for free.
5. **Compact binary wire** + **conflation** drop policy (latest-price-wins) for
   the default tier; **disconnect+resume** for lossless topics (order acks).
6. **Per-topic history + seq-based resume** at the gateway, REST snapshot
   fallback → reconnects cost bytes, not stampedes.
7. **Graceful drain** (readiness-503 → goaway+jitter → wait → close) + **preStop**
   + **PDB** + **topology spread** so deploys/crashes are invisible.
8. **Epoll/event-loop I/O** (gobwas/ws + poller) per node once past ~250K conns —
   the rest of the architecture is unchanged.
9. **Regional clusters** with GeoDNS/Anycast, replicate the **feed** not the
   connections, sequence at the source.
10. **Observability-first** (the metrics in [doc 08]): fan-out p99, drop rate,
    slow-consumers, rejects-by-reason, reconnect rate — canary deploys gated on
    them.

The reason is the thesis of this whole review: **holding the sockets is easy; the
wins are in fan-out efficiency (inverted index, encode-once), correctness under
failure (seq + resume), and never letting one slow consumer or one dependency
blip become a fleet event.** This architecture optimizes precisely those, and
degrades — never corrupts, never wedges — under every failure in Part A.

## Key takeaways

- Every failure resolves to **degrade + recover via seq/resume**; nothing on the
  data path needs consensus, so partitions cause gaps, not corruption.
- The big players converge on the same pattern: **stateless/cheap-process edge +
  sequenced feed + snapshot/resync-by-seq + binary + conflation/tiers + regional**.
- **Redis/NATS at the edge, Kafka as the spine.** Aeron/UDP/shared-memory are
  internal ultra-low-latency tools, not the client hop.
- The decision matrix is workload-shaped: fan-out→pub/sub; rooms/history→
  partitioned+log; gaming→UDP/Aeron+authority; IoT→MQTT+Kafka; notifications→
  per-user-topic pub/sub.
