# 01 — Architecture Overview & Connection Model

> Covers: horizontal scaling architectures (stateless/stateful, sticky/non-sticky,
> shared/distributed state), **connection ownership**, the end-to-end data path,
> and the sharded hub. (Requirement topics 1 and 3.)

## 1. First principles: what is hard about scaling WebSockets?

A WebSocket is a **long-lived, stateful, bidirectional** TCP connection. That one
sentence is the whole problem:

- **Long-lived** → you can't load-balance per-request; a connection lands on one
  node and stays for minutes to days. Classic stateless-HTTP scaling intuition
  (any request to any node) does not transfer.
- **Stateful** → the node holds per-connection state: the socket, buffers, the
  subscription set, sequence cursors. Lose the node, lose the state.
- **Bidirectional** → the server must *push*. There is no "client polls and any
  node answers". The node that holds the socket is the only one that can write to
  that client.

So the three questions that define the architecture are:

1. **Where does a connection live, and who is allowed to push to it?** (ownership)
2. **When a message is produced anywhere, how does it reach the node that owns
   the interested connections?** (fan-out / the bus — [doc 03](03-broadcast-bus.md))
3. **When a node dies, what happens to its connections and their state?**
   (failover / resume — [doc 05](05-backpressure-resilience.md))

This document answers (1) and frames (2) and (3).

## 2. The data path (the whole system on one page)

```
 INGEST (one writer per symbol)                 EDGE (stateless, many)               CLIENTS
 ──────────────────────────────                 ─────────────────────────            ───────
                                          ┌───────────────── gateway N ─────────────────┐
 ┌──────────┐   per-symbol     ┌───────┐  │  bus.Messages()                              │
 │ exchange │──► seq assign ──►│ BUS   │──┼─► router (1 goroutine, hashes topic)         │
 │  feed    │   (sequencer)    │ pub/  │  │     │  preserves per-topic order             │
 └──────────┘                  │ sub   │  │     ▼                                         │
                               └───────┘  │  worker[hash(topic)]  (N = ~GOMAXPROCS)      │
                                  ▲        │     │                                         │
                                  │        │     ▼                                         │
                          (Redis/NATS/     │  history.append(topic,seq,frame)  (resume)   │
                           mesh/local)     │     │                                         │
                                           │     ▼                                         │
                                           │  index.forEach(topic) ── O(subscribers) ──┐  │
                                           │                                           ▼  │
                                           │   client.q.pushData (bounded ring) ─► writePump ─► socket ─► client
                                           └──────────────────────────────────────────────┘
```

Code map: `internal/bus` (BUS), `internal/marketdata/sequencer.go` (seq),
`internal/hub/hub.go` (router + workers + dispatch), `internal/hub/index.go`
(inverted index), `internal/hub/history.go` (resume), `internal/hub/sendqueue.go`
(ring buffer), `internal/hub/client.go` (write pump), `internal/ws` (framing).

Key property: **a message is encoded once and the same bytes are referenced by
every client queue** (`dispatch` passes `m.Payload` to every `pushData`). Fan-out
is pointer copies, not byte copies.

## 3. Stateless vs stateful gateways

Both terms are overloaded. Be precise about *which* state.

| State | Where it lives here | Is the gateway "stateful"? |
|---|---|---|
| The TCP socket + framing buffers | On the node, unavoidably | Yes — physically |
| Subscription set per connection | On the node (`Client.subs`) | Yes — but rebuildable from the client |
| Per-topic history (for resume) | On the node, in memory | Yes — but best-effort, evictable |
| **Routing/ownership directory** ("user X is on node 7") | **Nowhere** | **No** |
| **Application/session truth** (positions, balances) | External DB/cache | **No** |

The distinction that matters: **we keep zero authoritative cross-node state.**
A gateway is "stateful" only in the sense that it holds the sockets currently
attached to it; it holds nothing that another node or the client cannot
reconstruct. We call this a **stateless gateway** because:

- losing a gateway loses no source of truth — only sockets, which reconnect;
- you never have to keep a distributed directory consistent;
- any client can be served by any node (the bus delivers every topic everywhere
  it's wanted), so the LB is free to place a (re)connection anywhere.

### The stateful alternative (and why we rejected it for this workload)

A **stateful/partitioned** design assigns *ownership* of entities to nodes:
"connections for users whose id hashes to shard 3 live on node 3", or "symbol
INFY is owned by node 5". Used by systems that need **server-side per-entity
state** (a game room's authoritative simulation, a chat channel's membership and
history, a matching engine's order book).

| | Stateless gateway (this project) | Stateful/partitioned |
|---|---|---|
| Connection placement | Any node (LB chooses) | Must reach the owning node |
| Cross-node directory | None | Required (who owns what) — must stay consistent |
| Failover | Reconnect → LB picks a node → resume | Re-elect/transfer ownership, then reconnect |
| Hot entity | Spreads naturally (all nodes serve INFY) | Hotspot pins to one node (see [doc 06](06-deployment-and-ha.md) consistent hashing) |
| Server-side per-entity logic | Awkward (no single home) | Natural (entity has an owner) |
| Best for | **Broadcast/fan-out** (market data, feeds) | Rooms, authoritative game state, presence |

**Rule of thumb:** if the server's job is mostly *push the same data to many*,
go stateless + bus (this project). If the server must *own and mutate per-entity
state*, partition and route to the owner. Many real systems are hybrid: stateless
fan-out edge in front of a partitioned core (Discord does exactly this — see
[doc 09](09-failures-casestudies-decision.md)).

## 4. Connection ownership: "Server A owns 100,000 clients — how does Server B know?"

The trick is: **for broadcasting, Server B does not need to know.** This is the
single most clarifying realization in the whole design.

Walk the scenario the question implies — a tick for INFY arrives at the ingest
side and must reach all INFY subscribers, some on A, some on B:

1. The publisher publishes `INFY` to the **bus** (it does not know or care which
   node holds which client).
2. Every gateway that has **at least one** local INFY subscriber has issued
   `bus.Subscribe("INFY")` (this happens on the 0→1 transition in
   `internal/hub/index.go`; see [doc 04](04-subscriptions-ordering-delivery.md)).
   The bus therefore delivers `INFY` to A and B (and only to nodes that want it).
3. A fans out to its INFY subscribers; B fans out to its INFY subscribers. Each
   used its **local** inverted index — `O(subscribers_on_this_node)`.

No node ever asks "which node owns client 12345?" Ownership is **implicit and
local**: a node owns the sockets attached to it, full stop. The global question
"who has INFY subscribers?" is answered by **bus interest**, not a directory.

### When you *do* need an ownership directory (and the designs)

You need to address a *specific connection/user* across the fleet for:
**unicast** ("send THIS message to user 42 wherever they are"), **presence**
("is user 42 online, and where?"), or **single-session enforcement** ("kick
user 42's old connection when they reconnect").

Here are the designs, with honest trade-offs:

| Design | How "where is user 42?" is answered | Consistency | Failure behavior | Use when |
|---|---|---|---|---|
| **Implicit / none** (this project) | You don't ask; you broadcast on a topic the user subscribes to (e.g. topic `user.42`) and let bus interest route it | N/A | Trivial — nothing to be stale | Unicast can be modeled as a per-user topic; **default** |
| **Central registry in Redis** | `SET conn:42 → nodeID` on connect, `DEL` on disconnect; sender does `GET conn:42` then forwards to that node | Eventually consistent; stale on crash (Dd entries) until TTL | Stale pointer → forward fails → fall back to broadcast or drop; needs TTL + heartbeat | Moderate scale, need targeted unicast/presence |
| **Consistent hashing / DHT** | `node = hashring.locate(userID)`; the owning node holds the session; sender routes by hashing, no lookup | Strong-ish (ring is the source of truth) but **rebalances on membership change** (see [doc 06](06-deployment-and-ha.md)) | Node loss → its keys move to neighbors; in-flight sessions reconnect to the new owner | Stateful partitioning, presence at scale |
| **Gossip / in-memory replicated table** | Each node broadcasts its local connection set; everyone has a (lossy) map | Eventually consistent, O(N²) chatter | Self-heals; bounded staleness | Small fleets, presence where some staleness is fine |
| **Pure in-memory, per-node only** | Node only knows its own connections | Perfect locally, blind globally | No cross-node addressing at all | Pure broadcast (no unicast/presence) |

**This project's stance:** model unicast as a **per-user topic** (`user.<id>`).
The client subscribes to its own user topic; "send to user 42" becomes "publish
to topic `user.42`". This reuses the exact same bus + inverted-index machinery,
needs **no directory**, and inherits ordering/resume for free. You only graduate
to a Redis registry or a hash ring when you need authoritative presence or
single-session enforcement — and [doc 06](06-deployment-and-ha.md) covers the
consistent-hashing mechanics for that case.

> The cost of a directory is **consistency under failure**: every crash leaves
> stale pointers. The most reliable distributed state is the state you don't
> keep. We keep none for routing.

## 5. Sticky vs non-sticky sessions

- **Non-sticky (default here):** the LB may place each (re)connection on any node
  (`balance leastconn`). Works because gateways are stateless and the bus makes
  every topic available everywhere. Best for even load and smooth failover.
- **Sticky:** the LB pins a client to the same node across reconnects (cookie,
  source-IP hash, or a routing key). The *only* thing stickiness buys this system
  is a higher **resume-from-history hit rate**: history is per-node and in-memory,
  so reconnecting to the *same* node means the gap is more likely still cached
  (no re-snapshot). The cost is worse load balancing and that a node failure
  forces those clients to a cold node anyway.

We choose **non-sticky** and make reconnect cheap via **seq-based resume with a
snapshot fallback** ([doc 05](05-backpressure-resilience.md)): if you land on a
node that lacks your history, it tells you to re-snapshot — correct, just slightly
more expensive. Stickiness is an optimization, not a correctness requirement.
HAProxy stickiness mechanics are in [doc 02](02-load-balancing.md).

## 6. Shared state vs distributed state

Two different needs, often conflated:

- **Shared *transient* state — the bus.** "What was just published?" This is not
  stored; it flows. Redis Pub/Sub / NATS / mesh. Covered in [doc 03](03-broadcast-bus.md).
- **Shared *durable* state — the database/cache.** "What is the user's balance /
  position / last-acknowledged offset?" This lives in your system of record
  (Postgres, a durable cache, Kafka as a log). Gateways are **read-mostly clients**
  of it and never the source of truth.

Anti-pattern we avoid: putting authoritative state *in the gateways* and then
needing a consensus protocol to keep gateways agreeing. We keep gateways
disposable; consensus is pushed to systems built for it (etcd/your DB — see
[doc 06](06-deployment-and-ha.md)), and most of the time we don't need it at all.

## 7. The sharded hub (per-node internals)

Within a node, the naive design — one global `map[id]*Client` + one mutex — makes
the lock the bottleneck at high connection churn and high fan-out. The hub
(`internal/hub/hub.go`) shards three structures by hash:

```
Hub
├── shards[256]                connection registry, sharded by client-id  (register/unregister)
├── index  (subIndex)          topic -> {clients}, sharded by topic-hash   (subscribe/fan-out)
├── history (history)          topic -> ring of recent frames, sharded     (resume)
└── workers[~GOMAXPROCS]       dispatch goroutines, keyed by topic-hash     (ordering + parallelism)
```

Why each is sharded:

- **Registry shards** spread `register`/`unregister` (connect/disconnect churn)
  across locks so a reconnect storm doesn't serialize on one mutex.
- **Index shards** let fan-out of topic A and topic B proceed in parallel; only
  same-shard topics contend, and there are 256 shards (`HUB_SHARDS`/`INDEX_SHARDS`).
- **Dispatch workers** are keyed by `hash(topic)` so **all messages for one topic
  go to one worker** — this is how per-symbol order is preserved while different
  symbols fan out concurrently across all cores (details in
  [doc 04](04-subscriptions-ordering-delivery.md)).

The connection I/O model is **goroutine-per-connection** (one read pump + one
write pump, `internal/hub/client.go`). It is clean and correct to ~250K
connections/node; past that, the goroutine-stack memory wall forces an
**epoll/event-loop** model — but only `client.go`'s I/O loop changes; the hub,
index, queues, and protocol are untouched. The arithmetic is in
[doc 07](07-performance-and-internals.md).

## Key takeaways

- A WebSocket's long-lived, stateful, push nature is the entire challenge;
  everything follows from it.
- **Make gateways stateless** (no authoritative cross-node state). Failover
  becomes "reconnect"; the LB can place connections anywhere.
- **Connection ownership is implicit and local** for broadcasting — Server B
  never needs to know what Server A holds; **bus interest** does the routing.
- Only introduce an ownership directory for unicast/presence/single-session, and
  prefer modeling unicast as a **per-user topic** to avoid a directory entirely.
- **Non-sticky** sessions + **seq-based resume** beat stickiness for correctness;
  stickiness is just a resume-cache optimization.
- Inside a node, **shard everything** and **partition dispatch by topic** to get
  both lock-free-ish parallelism and per-topic ordering.
