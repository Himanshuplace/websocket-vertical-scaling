# 04 — Subscriptions, Ordering & Delivery

> Covers: subscription storage & indexing, avoiding the O(N) broadcast scan,
> ordering guarantees, and exactly-once vs at-least-once / dedup / ACKs.
> (Topics 5, 6, 9, 10.)

## Part A — Subscription storage & the broadcast index (Topics 5, 6)

### A.1 The problem stated precisely

> Client A subscribes to RELIANCE, INFY, TCS. There are 1,000,000 clients. A tick
> for INFY arrives and only 500 clients want it. How do we deliver to exactly
> those 500 without touching the other 999,500?

There are two directions of mapping, and you need both:

1. **client → topics** — for cleanup on disconnect ("remove this client from all
   its topics") and for enforcing per-client limits. Stored per connection:
   `Client.subs map[string]struct{}` (`internal/hub/client.go`).
2. **topic → clients** — the **inverted index**, the thing that makes fan-out
   `O(subscribers_of_topic)`. Stored in `internal/hub/index.go` as
   `topic → set<*Client>`.

The naive design keeps only (1) and, to broadcast INFY, iterates **all** clients
asking "do you want INFY?" — `O(1,000,000)` per tick. At even 10k ticks/s that's
10^10 checks/s. Dead on arrival. The inverted index turns that into 500 map
iterations.

### A.2 What data structure should `topic → clients` be? (the options, with complexity)

| Structure | Lookup "subscribers of T" | Add/Remove sub | Memory | Wildcards / prefixes | Verdict for this system |
|---|---|---|---|---|---|
| **Hash map `topic → set`** (chosen) | **O(1)** avg to the set, then O(k) to iterate k subscribers | O(1) avg | O(total subscription pairs) | No (exact match) | **Right default.** Symbols are exact keys; fan-out is O(subscribers). |
| **In-memory only vs Redis-backed** | In-mem: ns. Redis: network RTT per op | — | — | — | Subscriptions are **per-connection, per-node** state → keep them **in the node's memory**. Putting them in Redis adds an RTT to the fan-out hot path for zero benefit (the node that holds the socket is the only one that fans out to it). |
| **Trie / Radix tree** | O(len(topic)) | O(len(topic)) | Compact for shared prefixes | **Yes** — prefix/hierarchical (`md.NSE.INFY.*`) | Use **only if** you need hierarchical topics/wildcards (MQTT-style). For flat symbols it's slower and heavier than a hash map. |
| **Bitmap** (topic → bitset of clientIDs) | O(N/64) to scan bits | O(1) set/clear | Dense: 1 bit/client/topic | No | Brilliant when **client IDs are dense small ints and topics are few** (e.g., "which of my 64k clients want channel X"). A 1M-client bitmap is 125 KB *per topic*; with 10k topics that's 1.25 GB and you iterate bits even for sparse topics. Wrong here (sparse). |
| **Consistent hash / hash ring** | Locates the **owning node**, not subscribers | O(log V) | O(V) vnodes | No | This answers a *different* question (which node owns an entity), used for partitioning/presence — see [doc 06](06-deployment-and-ha.md). Not a per-node subscription index. |
| **Bloom filter** | Probabilistic "might T have subscribers?" | O(1) | Tiny | No | A **pre-filter**, not the index. Useful to cheaply skip topics this node definitely doesn't serve (no false negatives) before consulting the real map / before `bus.Subscribe`. Optional optimization. |

**Decision:** sharded **hash map `topic → set<*Client>`**, sharded by topic hash
(default 256 shards) so fan-out of different topics runs in parallel and
subscribe/unsubscribe rarely contend. Code: `subIndex` with `add` / `remove` /
`forEach` / `count`. Add/remove are O(1) average; `forEach` is O(subscribers).

### A.3 The 0→1 / 1→0 trick (cross-node optimization)

`index.add(topic, c)` returns `first=true` when it created the topic's set (the
**first** local subscriber); `index.remove` returns `last=true` when it deleted
an empty set (the **last** local subscriber). The hub uses these to call
`bus.Subscribe(topic)` / `bus.Unsubscribe(topic)` exactly on those transitions
(`internal/hub/hub.go`). Effect: **a node receives a topic from the bus only
while it has ≥1 local subscriber.** With 5,000 symbols spread across 50 gateways,
each gateway pulls only its working set, not all 5,000 — the difference between
linear and constant inter-node traffic growth.

### A.4 Fan-out path, end to end

```
bus delivers INFY ──► router hashes "INFY" ──► worker[h] ──► history.append(INFY,seq,frame)
                                                              │
                                                              └─► index.forEach("INFY", enqueue)
                                                                     for each of the 500 subscribers:
                                                                        client.q.pushData(INFY, frame)   // O(1), non-blocking
```

Two micro-decisions that matter at volume:

- **Encode once, reference N times.** The frame bytes are encoded a single time
  (by the publisher / on first need) and the *same* `[]byte` is handed to all 500
  queues read-only. Fan-out is pointer copies, not 500 serializations.
- **`forEach` holds the shard read-lock while enqueuing.** Enqueue is O(1) and
  never blocks (the queue drops under backpressure rather than waiting), so the
  lock-hold is bounded. A pathologically popular topic (1M local subscribers)
  holds its shard's read-lock for the duration of 1M enqueues — acceptable
  because (a) it's a read-lock (concurrent fan-out of the same topic is fine) and
  (b) sharding means only that topic's shard is affected. If you truly have
  mega-topics, snapshot-and-release or split the topic across shards.

## Part B — Ordering guarantees (Topic 9)

### B.1 What ordering do you actually need?

> Packets are 1,2,3,4. Multiple servers receive 3 before 2. How is order kept?

First, **scope the guarantee** — global total order is expensive and usually
unnecessary:

| Guarantee | Meaning | Cost | Needed for |
|---|---|---|---|
| **Per-symbol (per-key) order** | All updates for INFY are delivered in produce order; INFY vs TCS may interleave | Cheap (single sequencer per key) | **Market data, order books** — this is what you want |
| **Global total order** | Every message across all symbols in one order | Expensive (a single sequencer / consensus chokepoint) | Rarely; some ledgers/audit logs |
| **Causal order** | If A caused B, everyone sees A before B | Vector clocks, metadata overhead | Collaborative editing, some chat |
| **No order** | Any order | Free | Idempotent state where only latest matters (with conflation) |

This system guarantees **per-symbol order**, which is the correct, affordable
choice for broadcasting.

### B.2 How per-symbol order is actually held

Three mechanisms compose:

1. **Single sequencer per symbol at ingest** (`internal/marketdata/sequencer.go`).
   Each symbol's `seq` is assigned by exactly one writer with a monotonic atomic
   counter. *This is the crux:* per-symbol order is guaranteed **iff a single
   process assigns seq for that symbol.** With one publisher that's automatic;
   with many you must partition symbols across publishers (consistent hashing,
   [doc 06](06-deployment-and-ha.md)) so no symbol is ever sequenced by two
   processes. Two writers on one symbol = two competing sequence streams =
   unrecoverable reordering.
2. **Order-preserving bus per topic.** Redis (per channel), NATS (per subject),
   and the mesh (per-peer FIFO from a single publisher) all preserve the order of
   a single publisher's messages on a given topic.
3. **Topic-affine dispatch on the gateway** (`internal/hub/hub.go`). A *single
   router* reads `bus.Messages()` and routes by `hash(topic)` to a fixed worker.
   **All messages for one topic always hit the same worker**, which processes them
   FIFO. Different topics fan out on different workers in parallel. This is how we
   get per-symbol order *and* multi-core throughput simultaneously.

```
            ┌── worker0 (FIFO) ── topics whose hash→0   (order preserved)
 router ────┼── worker1 (FIFO) ── topics whose hash→1
 (1 gor.,   ├── worker2 (FIFO) ── ...
  reads bus)└── workerK (FIFO)
```

> **Why not multiple routers / a worker pool reading one queue?** Then INFY#2 and
> INFY#3 could be picked by different goroutines and enqueued in either order —
> reordering. The single router + topic-affine workers is the cheapest structure
> that preserves per-key order.

### B.3 The clock zoo — when each applies

- **Sequence numbers (what we use):** a per-key counter. Total order *within a
  key* from a single assigner. Simplest, fastest, sufficient for per-symbol.
- **Lamport clocks:** a scalar logical clock giving a *consistent total order*
  across events without synchronized wall-clocks, but **cannot tell concurrency
  from causality**. Useful when you need a deterministic tie-break order across
  many producers and don't need to detect concurrency.
- **Vector clocks:** one counter per node; can detect *concurrent* vs *causal*
  events. Needed for conflict detection (CRDTs, multi-master). Overhead is O(nodes)
  per message — too heavy for a high-frequency tick and unnecessary when a single
  sequencer owns each key.
- **Partition ordering (Kafka model):** order within a partition only; you get
  parallelism across partitions. Identical idea to our topic-affine workers —
  pick the partition key = the ordering key (symbol).
- **Global ordering:** funnel everything through one sequencer/partition. A
  throughput chokepoint and a single failure point. Avoid unless a regulator
  makes you.

### B.4 "3 arrived before 2" — what actually happens here

If, despite the above, a gateway ever observed INFY#3 before INFY#2 (e.g., two
publishers misconfigured on one symbol, or a bus that doesn't preserve order):

- The **client** detects it: it tracks `lastSeq[symbol]`. `3 != last+1` ⇒ a
  **gap** is recorded (`ws_resume...`, and the loadgen/browser client count
  gaps). The client requests **resume** from `lastSeq`, and the gateway replays
  from history in seq order.
- A late **#2** arriving after #3 is processed is dropped as a **duplicate/old**
  (`seq <= lastSeq`) — see Part C. The client never *applies* out-of-order data.

So the *contract* we expose to clients is: **monotonic per symbol, gaps are
detectable and recoverable, stale/duplicate is dropped.** That is what
"deterministic ordering where required" means in practice.

## Part C — Exactly-once vs at-least-once (Topic 10)

### C.1 The honest truth about "exactly once"

True end-to-end exactly-once delivery over an unreliable network is, in the
strict sense, **impossible** (two-generals). What real systems ship is one of:

- **at-most-once** — fire and forget (raw Redis/NATS pub/sub). Fast, may lose.
- **at-least-once** — retry until acknowledged. Never loses, **may duplicate**.
- **effectively-once** — at-least-once delivery + **idempotent application** via a
  dedup key, so duplicates are harmless. *This is the achievable goal* and what
  this system implements.

### C.2 How seq gives us effectively-once

The per-symbol `seq` is the **idempotency key**. The client keeps `lastSeq[symbol]`
and applies this rule:

```
on tick(symbol, seq):
    if seq <= lastSeq[symbol]:  drop        # duplicate or stale  → idempotent
    elif seq >  lastSeq[symbol]+1: gap!      # request resume(lastSeq) then continue
    else:                          apply; lastSeq = seq
```

This is implemented in both clients (`web/index.html` `onTick`, `cmd/loadgen`
`checkOrder`). Consequences:

- **Duplicate packets** (e.g., a resume replay overlapping live delivery, or a
  bus redelivery) are dropped — no double-apply.
- **Packet replay** for recovery is *safe by construction*: resume re-sends
  frames the client may already have; dedup makes the overlap harmless.
- **Sequence tracking** *is* the dedup mechanism — no separate dedup cache of
  message IDs is needed for ordered per-symbol streams. (For *unordered* unique
  events you'd keep a bounded seen-set / bloom filter of message IDs instead.)

### C.3 ACKs — and why this feed mostly doesn't need them

ACK/retransmit (à la TCP, AMQP, Kafka commits) guarantees the *producer* knows
the *consumer* got it. For a **broadcast price feed**, per-message client ACKs are
the wrong tool: with millions of clients you can't track per-client ACKs without
recreating a per-client queue (the very state we avoid), and a stale price is
worthless anyway — you want the *latest*, not a guaranteed-delivered *old* one.
So:

- **Data plane (ticks):** no per-message ACK. Loss is detected by the client (seq
  gap) and repaired by **pull-based resume** — the client asks for what it missed
  when it notices, which is far cheaper than the server tracking every client's
  high-water mark.
- **Control plane (subscribe/unsubscribe/resume):** **is** acked
  (`OpAck`/`OpError` with the request's `ReqID`, `internal/hub/hub.go`) so the
  client can confirm/retry idempotently. TCP already gives reliable, ordered
  bytes on a single connection, so control acks are about *application* outcome,
  not byte delivery.
- **When you DO want delivery ACKs:** lossless event streams (trade
  confirmations, order acks, balance changes). There, switch that topic to
  `DROP_POLICY=disconnect` (never silently drop — [doc 05](05-backpressure-resilience.md)),
  back it with a **durable log** (Kafka/Streams), and have the client commit an
  offset it can resume from. Different topic, different contract — and the
  sequence-cursor model already supports it.

### C.4 "Zero message loss" — where it's actually enforced

Loss can happen at: ingest, the bus, the gateway queue, or the socket. Defenses:

| Loss point | Defense |
|---|---|
| Bus drops (slow node, pub/sub miss) | Per-topic **history** on the gateway + client **resume** recover the gap |
| Gateway queue overflow (slow client) | **Policy**: conflate (latest-wins, acceptable for prices) or disconnect+resume (for lossless feeds) — never a silent partial |
| Socket break / node crash | Reconnect → resume from `lastSeq`; if history evicted → `OpSnapshot` (re-snapshot from REST) |
| Ingest reorder/dup | Single sequencer + client dedup |

The combination makes the system **client-visibly lossless** while running on a
*lossy, fast* pub/sub bus — you get speed and correctness instead of trading one
for the other.

## Key takeaways

- Keep **both** maps: `client→topics` (cleanup/limits) and the **inverted index**
  `topic→clients` (O(subscribers) fan-out). A sharded hash map is the right index
  for flat symbols; tries/bitmaps/blooms are situational.
- Subscribe to the **bus** only on the 0→1 local transition so inter-node traffic
  scales with working set, not total topics.
- Want **per-symbol order**, not global. Get it with a **single sequencer per
  symbol** + an order-preserving bus + **topic-affine dispatch**.
- Aim for **effectively-once**: at-least-once + **seq as idempotency key**.
  Duplicates and replays become harmless; gaps become detectable and recoverable.
- Don't ACK every tick to millions of clients — use **pull-based resume**; reserve
  ACK/durable-log semantics for genuinely lossless topics.
