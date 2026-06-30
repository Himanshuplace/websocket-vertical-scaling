# 03 — The Broadcast Bus

> Covers: the broadcast backbone (Redis Pub/Sub, Redis Streams, NATS, Kafka,
> RabbitMQ, ZeroMQ, Aeron, Chronicle Queue, UDP multicast, shared memory/IPC),
> each on latency / ordering / backpressure / scalability / failure recovery /
> fan-out / memory; plus distributed-cache / Redis scaling. (Topics 4 and 17.)

## 1. Why the bus is the highest-leverage decision

A tick produced once must reach every gateway that has an interested subscriber.
That is the **first fan-out hop**, and it sets the floor for three things you can
never get back later:

- **Latency floor** — end-to-end latency ≥ publish→bus→gateway time.
- **Ordering** — if the bus reorders a topic, the gateways inherit the mess.
- **Loss semantics** — fire-and-forget vs durable replay decides whether "zero
  message loss" is even achievable, and where you must add recovery.

This system abstracts the bus behind one interface (`internal/bus/bus.go`) with
**explicit per-topic interest** so the rest of the code is identical regardless
of transport:

```go
Publish(ctx, Message{Topic, Seq, TsNanos, Payload})
Subscribe(topic)    // "I want this topic"; a broker enforces it server-side
Unsubscribe(topic)
Messages() <-chan Message   // only topics this node subscribed to
```

Implementations shipped: `local` (in-process), `mesh` (stdlib TCP full-mesh),
`redis` and `nats` (build tags). The interface deliberately matches how a real
broker thinks (SUBSCRIBE/PUBLISH/channel), so swapping transports is a config
change (`BUS_KIND`), not a rewrite.

> **Interest matters.** With thousands of symbols and 50 gateways, a gateway
> should pay only for the topics it actually serves. `Subscribe` is called on the
> 0→1 local-subscriber transition and `Unsubscribe` on 1→0
> (`internal/hub/hub.go` → `internal/hub/index.go`). A broker (Redis/NATS) honors
> this server-side and never sends you a channel you didn't subscribe to. The
> stdlib `mesh` does it client-side (it still receives everything and filters),
> which is the main reason mesh doesn't scale to large fleets.

## 2. The contenders, head to head

The first split is **bus (pub/sub, ephemeral) vs log (durable, replayable)** —
they solve different halves of "zero loss + low latency".

| Transport | Model | In-cluster latency | Per-topic ordering | Backpressure model | Fan-out | Replay / durability | Memory | Ops |
|---|---|---|---|---|---|---|---|---|
| **Redis Pub/Sub** | pub/sub (ephemeral) | ~0.1–0.5 ms | Yes (per channel, single publisher) | **None** — slow subscriber's output buffer fills, Redis disconnects it | O(subscribers) in Redis, single-threaded core | **None** (fire-and-forget) | Low (no retention) | Trivial; everyone knows it |
| **Redis Streams** | log (durable) | ~0.3–1 ms | Yes (per stream) | Consumer pulls; lag bounded by `MAXLEN` | Consumer groups | **Yes** (retained, replay by ID) | Grows with retention | Easy; same server |
| **NATS (core)** | pub/sub (ephemeral) | **~50–250 µs** | Yes (per subject, single pub) | Slow consumer → cut (configurable buffers) | Excellent, subject wildcards, built for fan-out | None (core) | Low | One static binary; clustering built-in |
| **NATS JetStream** | log (durable) | ~0.3–1 ms | Yes | Flow control + acks | Consumer groups | **Yes** | Grows with retention | Slightly more than core |
| **Kafka** | log (durable, partitioned) | ~2–10 ms (batched) | Yes **within a partition** | Consumer pull; lag is first-class | High, but consumer-pull not push | **Yes** (the gold standard) | Disk-backed, huge retention | Heaviest; ZK/KRaft, partitions |
| **RabbitMQ** | broker queues/exchanges | ~1–5 ms | Per-queue | Per-queue, credit-based flow control, can block publisher | Fan-out exchange OK, not for millions | Yes (durable queues) | Moderate | Mature but queue-centric |
| **ZeroMQ** | brokerless library | **~10–50 µs** | You build it | You build it (HWM drop) | PUB/SUB pattern, you own topology | No (it's a socket library) | You manage | You build the "system" |
| **Aeron** | UDP + reliable + IPC | **single-digit µs** | Yes (per stream) | Flow control + NAKs, term buffers | Excellent (UDP multicast or unicast) | Replay via archive | Preallocated buffers | Specialist; HFT-grade |
| **Chronicle Queue** | memory-mapped log (JVM) | **sub-µs (same host)** | Yes | Reader-paced (mmap) | Same-host readers | **Yes** (persisted mmap) | mmap files | JVM, same-host focus |
| **Custom UDP multicast** | multicast | **µs** | No (you add seq + gap-fill) | None (you add NAK/retransmit) | **Best possible** (one send → N receivers via NIC/switch) | No (you build it) | Low | You build reliability; needs multicast-capable network |
| **Shared memory / IPC** | same-host ring buffer | **~100 ns** | Yes | Reader-paced ring | Same-host only | Optional | Fixed ring | Only solves intra-host |

A few non-obvious truths behind the table:

- **Pub/sub buys latency by giving up loss guarantees.** Redis Pub/Sub and core
  NATS are *at-most-once*: a subscriber that's slow or briefly disconnected
  **misses messages with no replay**. That's not a bug; it's the trade for
  speed. To get "zero loss" you either (a) use a log (Streams/Kafka/JetStream) or
  (b) add application-level recovery — which this system does via **per-topic
  history + seq-based resume** ([doc 05](05-backpressure-resilience.md)). The
  recovery layer means you can run the *fast* fire-and-forget bus and still not
  lose messages from the client's perspective.
- **Kafka is a log, not a low-latency push bus.** It's superb for durability,
  replay, and decoupling producers from consumers, but it's *pull-based* and
  batches for throughput — wrong as the *last hop* to latency-sensitive gateways.
  The right pattern is **Kafka as the durable spine, a fast pub/sub as the push
  edge**: ingest → Kafka (durable, replayable) → a fan-out service → Redis/NATS →
  gateways. ([doc 09](09-failures-casestudies-decision.md) architecture #3.)
- **Aeron/ZeroMQ/Chronicle/UDP-multicast/shared-memory** are the µs-and-below
  tier. You reach for them when the *network/serialization* path itself is your
  latency budget (HFT, exchange matching-engine fan-out). They push complexity
  (reliability, gap-fill, backpressure) onto you. For a WebSocket gateway whose
  last hop is the public internet (tens of ms of RTT), shaving the bus from
  300µs to 5µs is **invisible to the client** — don't pay that complexity tax
  unless the *internal* budget demands it.
- **Backpressure direction is the subtle killer.** RabbitMQ and Kafka can slow
  the *producer* when consumers lag (credit/lag). For market data that is
  **wrong**: you must never let one slow gateway back-pressure the exchange feed.
  Pub/sub (Redis/NATS) "solves" this by cutting slow consumers — which is exactly
  what we want, *combined with* resume to recover the gap. We also back-pressure
  defensively at every layer: the mesh bus drops to a slow peer rather than
  block the publisher (`internal/bus/mesh.go`), and each client has a bounded
  ring buffer ([doc 05](05-backpressure-resilience.md)).

## 3. The transports in this repo

### `local` (in-process) — `internal/bus/local.go`
Single process: the gateway runs an embedded simulator and consumes its own
publishes. Honors interest so the rest of the system behaves identically to the
networked transports. For single-node demos and the test suite.

### `mesh` (stdlib TCP full-mesh) — `internal/bus/mesh.go`
Zero-dependency broadcast overlay, deliberately simple and **loop-free by
construction**:

```
 publisher ──dials──► gw1 (accepts, delivers locally if interested)
        │  ─────────► gw2
        └  ─────────► gw3
 Each node DIALS peers (write-only) and ACCEPTS peers (read-only).
 Publish() = deliver-locally(if interested) + write to every dialed peer.
 A received record is delivered locally and NEVER re-forwarded.
```

Because `Publish` reaches everyone in **one hop**, there is no relay and thus no
routing loop or duplicate. The price: **full connectivity** (N nodes → N·(N−1)
links) — fine for a handful of gateways + a publisher, wrong for hundreds of
nodes. Per-peer writes go through a buffered channel with a coalescing
`writeLoop` (batch many records per syscall under load, flush immediately when
idle) and **drop-to-slow-peer rather than block the publisher**. TCP keepalive
is on for half-open detection. It exists to prove the architecture end-to-end
with nothing but the standard library.

### `redis` — `internal/bus/redis.go` (build tag `redis`)
`SUBSCRIBE`/`UNSUBSCRIBE` per topic (server-side interest), `PUBLISH` per topic.
Seq+timestamp are framed ahead of the payload (Redis payloads are opaque). The
pragmatic default for most teams.

### `nats` — `internal/bus/nats.go` (build tag `nats`)
Per-subject `ChanSubscribe` into a shared channel; `Publish` per subject.
Reconnect-forever with a reconnect buffer. The best-in-class default for pure,
low-latency pub/sub fan-out.

## 4. Distributed cache / Redis scaling (Topic 17)

Redis shows up twice in these systems: as the **bus** (Pub/Sub) and as a
**shared cache/registry** (snapshots, presence, rate-limit counters). Scaling
each is different.

**When a single Redis is enough.** Pub/sub is CPU-bound on Redis's single main
thread and network-bound on fan-out. A single modern Redis handles ~hundreds of
thousands of PUBLISH/s and high subscriber fan-out comfortably; for many feeds
that's plenty. Keep it simple until metrics say otherwise.

**Replication & failover.** A primary with one or more replicas + **Redis
Sentinel** (or managed failover) gives HA: Sentinel detects primary death, elects
a replica, and clients follow the new primary. Note: replication is *asynchronous*
— a primary crash can lose the last few writes. For pub/sub that's acceptable
(it's ephemeral anyway, and resume recovers gaps); for a durable registry, design
for it.

**When you need Redis Cluster (sharding).** Cluster shards the **keyspace** by
hash slot across primaries — great for cache capacity and key throughput. But the
catch for *our* use: **classic Pub/Sub is not sharded** — `PUBLISH` is broadcast
to *every* node in the cluster so any subscriber on any node can receive it. That
makes the whole cluster's pub/sub throughput bounded by the busiest node and adds
inter-node traffic. Two fixes:

- **Sharded Pub/Sub (Redis 7, `SSUBSCRIBE`/`SPUBLISH`)** — pub/sub messages are
  confined to the shard owning the channel's slot, so pub/sub scales with shards.
  Requires publishers/subscribers to agree on slot placement (channel name →
  slot).
- **Don't put pub/sub on the cache cluster at all** — run pub/sub on a dedicated
  Redis (or NATS), and use Redis Cluster purely for the cache/registry. Cleaner
  separation of failure domains.

**Memory fragmentation & big fan-out.** Pub/sub buffers per-subscriber output;
a slow subscriber inflates Redis memory until it's cut (watch
`client-output-buffer-limit pubsub`). Monitor `mem_fragmentation_ratio`; pin with
`jemalloc` tuning or `activedefrag` if it drifts. For the cache side, watch
eviction policy (`allkeys-lru` vs `noeviction`) — `noeviction` + full memory =
writes start failing, which can cascade.

**Pub/Sub scaling summary:** scale pub/sub by (1) sharded pub/sub, (2) a
dedicated pub/sub cluster, or (3) graduating to NATS (clustered subject routing)
or Kafka (partitioned log) — see the decision matrix in
[doc 09](09-failures-casestudies-decision.md).

## 5. Choosing — the short answer

- **Most teams, most feeds:** start with **Redis Pub/Sub** (or NATS if you want
  lower latency and native clustering). Add the gateway's history+resume so
  fire-and-forget doesn't mean client-visible loss.
- **Need durability/replay/decoupling (audit, late joiners, reprocessing):** put
  **Kafka or Redis Streams / NATS JetStream** as the durable spine; keep a fast
  pub/sub as the push edge to gateways.
- **Internal latency budget is µs (exchange core):** **Aeron** (or
  shared-memory/UDP-multicast on a controlled network). Overkill once the last
  hop is the public internet.
- **A few nodes / a demo / no broker allowed:** the stdlib **mesh**.

## Key takeaways

- The bus sets the latency floor, the ordering contract, and the loss semantics —
  choose it first and deliberately.
- Pub/sub (Redis/NATS) is fast and fire-and-forget; **pair it with seq-based
  resume** to get client-visible zero-loss without paying log latency on the hot
  path.
- Logs (Kafka/Streams/JetStream) are for durability/replay, not for the
  latency-sensitive last hop — use them as the spine, not the edge.
- Never let a slow consumer back-pressure ingest; cut + resume, and bound every
  layer.
- For Redis specifically: classic Pub/Sub doesn't shard — use sharded pub/sub, a
  dedicated pub/sub instance, or NATS/Kafka when one node isn't enough.
