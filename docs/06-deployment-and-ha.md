# 06 — Deployment & High Availability

> Covers: rolling deployments, connection draining, graceful shutdown, SIGTERM,
> Kubernetes termination, blue/green, canary; high availability, leader election,
> consensus (Raft, ZooKeeper, etcd, Redis Sentinel); consistent hashing; geo
> distribution. (Topics 8, 16, 18, 19.)

## Part A — Rolling deployment without dropping users (Topic 8)

### A.1 The core problem

A deploy replaces every gateway. Each gateway holds thousands of long-lived
sockets. Done naively, every deploy = every user disconnected at once = a
fleet-wide reconnect storm + snapshot stampede several times a day. The goal:
**make a deploy indistinguishable from background noise.** The lever is
**connection draining**: stop taking new connections, let existing ones leave
gracefully, *then* exit.

### A.2 The graceful-drain sequence (implemented in `server.Shutdown`)

Order is everything. `internal/server/server.go` does exactly this on SIGTERM:

```
 1. draining = true
        └─ /readyz now returns 503  ──►  LB/K8s stop routing NEW connections here
 2. stop the public listener (no new upgrades). Hijacked WS conns are untracked
    by net/http, so this returns immediately and does NOT cut them.
 3. (brief pause) let the LB observe the readiness failure  (belt-and-suspenders
    with the K8s preStop hook).
 4. hub.Drain(jitter): send every client a `goaway{retry_ms}` with jittered
    backoff  ──►  clients reconnect ELSEWHERE, staggered (no herd).
 5. wait up to DRAIN_TIMEOUT (25s) for connections to leave on their own
    (poll ConnCount → 0).
 6. force-close stragglers, stop the dispatch pipeline, close the bus.
```

```
 SIGTERM
   │  readyz=503        public listener closed       goaway+jitter        force close
   ▼      │                    │                          │                    │
   ●──────●────────────────────●──────────────────────────●───── drain window ─●──► exit
          └ LB stops new ───────┘  └ clients migrate to gw1/gw3, resume ┘  (<= DRAIN_TIMEOUT)
```

Why each step:

- **Readiness-first (503), not liveness.** Liveness failing makes K8s *restart*
  the pod (violent). Readiness failing just removes it from the LB pool while it
  keeps serving — exactly what draining needs. (`/healthz` vs `/readyz` split,
  [doc 08](08-observability-and-security.md).)
- **`goaway` with jitter** tells clients to leave *before* we cut them, spread
  over `GOAWAY_JITTER` so the fleet doesn't get a synchronized reconnect spike.
  Clients resume from their seq cursors on the new node — a few hundred bytes, not
  a full snapshot ([doc 05](05-backpressure-resilience.md)).
- **DRAIN_TIMEOUT must be < terminationGracePeriodSeconds** or K8s SIGKILLs you
  mid-drain. We set drain 25s, grace 60s.

### A.3 SIGTERM & Kubernetes termination order (the part everyone gets wrong)

When a pod is deleted, two things happen **concurrently**, and the race is the
bug:

```
 (A) kubelet sends SIGTERM (then preStop) to the container
 (B) the pod is removed from Service EndpointSlices → kube-proxy/LB stop routing
```

(B) is **eventually consistent** — it propagates through the control plane and the
LB. If SIGTERM (A) wins the race, the app starts draining and returns 503 while
the LB *still* sends it new connections for a second or two → those clients get
rejected. The fix is the **`preStop` hook**:

```yaml
lifecycle:
  preStop:
    sleep: { seconds: 10 }     # k8s >= 1.29 native sleep handler
terminationGracePeriodSeconds: 60
```

`preStop` runs **before** SIGTERM. The pod sleeps 10s, during which endpoint
removal propagates and the LB stops routing, *then* SIGTERM fires and our drain
begins against a backend that's already out of rotation. (Distroless has no
shell, hence the native `sleep` handler; older clusters use an exec sleep with a
shell-bearing image.) This is in `deploy/k8s/30-gateway.yaml`.

The full budget: `preStop(10s) + DRAIN_TIMEOUT(25s) + flush slack < grace(60s)`.

### A.4 RollingUpdate, Blue/Green, Canary

| Strategy | How | Pros | Cons | Fit for WS gateways |
|---|---|---|---|---|
| **RollingUpdate** (chosen) | Replace pods incrementally; `maxUnavailable: 0, maxSurge: 1` = bring up a new Ready pod, then drain one old pod | Cheap, no double fleet, gradual | Two versions coexist briefly (keep the protocol back/forward compatible) | **Default.** With graceful drain, each replaced pod just migrates its clients. |
| **Blue/Green** | Stand up a full new fleet (green), flip the LB, drain blue | Instant rollback (flip back) | 2× capacity cost; the flip migrates *all* connections ~at once unless you drain blue slowly | Use for risky/breaking changes; **drain blue gradually**, don't hard-flip millions of sockets |
| **Canary** | Route a small % to the new version, watch metrics, ramp | Catches regressions on real traffic with small blast radius | Needs traffic-splitting (mesh/Ingress) + good metrics | Great with the metrics in [doc 08]; canary on `ws_messages_dropped_total`, fan-out p99, reconnect rate |

A protocol-compatibility note: because two versions run together during any
rolling/canary deploy, keep the wire protocol **additive** (new optional fields,
never repurpose `op` codes), so a v1 client on a v2 node and vice-versa both work.

### A.5 PodDisruptionBudget

`maxUnavailable: 1` (`deploy/k8s/50-gateway-pdb.yaml`) bounds *voluntary*
disruptions (node drains, cluster upgrades). Even though each eviction is
graceful, the PDB stops a node-pool upgrade from evicting many gateways at once
(which would still be a large, if graceful, simultaneous migration).

## Part B — High availability & consensus (Topic 16)

### B.1 "10 gateways, 2 die — how does the system continue?"

For the **stateless gateways**, HA is *structural*, not consensual:

- The 2 dead nodes' clients reconnect; the LB places them on the 8 survivors
  (`leastconn` rebalances). Survivors must have headroom — capacity-plan for N−2
  (or N−zone) so a failure doesn't cascade into overload.
- `MAX_CONNECTIONS` admission control means a survivor that fills up returns 503
  rather than melting — load sheds instead of tipping over.
- No election, no quorum, no consensus is needed, because **no gateway owns
  anything another needs.** This is the payoff of statelessness ([doc 01]).

Spread pods across nodes/zones (`topologySpreadConstraints`) so a single node or
AZ failure can't take a disproportionate share — **no single point of failure**.

### B.2 Where consensus *is* actually needed

Consensus is needed only for things that must have **exactly one truth**:

- **Single-publisher-per-symbol** (the ordering guarantee, [doc 04]). If you run
  HA publishers, exactly one must own each symbol at a time.
- **Leadership** for any singleton job (a snapshot compactor, a partition owner).
- **Membership/config** that all nodes must agree on.

The tools, and when to reach for each:

| System | Model | Use it for | Notes |
|---|---|---|---|
| **etcd** (Raft) | Strongly-consistent KV + leases + watch | Leader election (lease + fencing token), service discovery, config. **Default** in k8s land. | What Kubernetes itself uses. Lease TTL + compare-and-swap = clean leader election. |
| **ZooKeeper** (ZAB) | Strongly-consistent, ephemeral znodes + watches | Same niche, older; Kafka's classic dependency | Battle-tested; heavier ops than etcd |
| **Consul** | Raft + health + DNS | Discovery + KV + health in one | Nice if you want service mesh-ish features |
| **Redis Sentinel** | Monitors Redis, fails over primary | **Redis HA specifically** (the bus/cache) | Not general consensus; for promoting a Redis replica |
| **Redlock** | Redis-based distributed lock | Coarse mutual exclusion | Controversial for strict correctness; fine for advisory locks, *not* for fencing money |
| **Raft (in-process)** | Embed the algorithm | Build your own replicated state machine | Only if you genuinely need a custom RSM |

### B.3 Leader election done correctly (fencing)

The subtle, must-get-right detail: **leases plus a fencing token**.

```
 publisher-A acquires lease "owner:INFY" in etcd (TTL 10s), gets fencing token = 42
 publisher-A publishes INFY ticks ... (renews lease)
 publisher-A's GC pauses 12s → lease EXPIRES → etcd grants lease to publisher-B (token 43)
 publisher-A wakes, thinks it's still leader, tries to publish INFY  ← SPLIT BRAIN risk
 → the bus/sink REJECTS token 42 < 43 (fencing): A is fenced off. B is the only writer.
```

Without fencing, a paused-then-resumed old leader produces a *second* sequence
stream for INFY and corrupts ordering. The lease alone is not enough; the
**downstream must reject stale tokens**. This is why "just use a Redis lock" is
dangerous for the single-writer-per-symbol invariant. (See split-brain in
[doc 05](05-backpressure-resilience.md).)

## Part C — Consistent hashing (Topic 18)

### C.1 Why and where it appears here

Consistent hashing answers "**which node owns key K?**" while **minimizing
movement** when nodes join/leave. In this system it's the tool for:

- **Partitioning symbols across HA publishers** (each symbol → exactly one
  publisher) to preserve single-writer ordering at ingest scale.
- **Stateful partitioning / presence directories** if you add unicast at scale
  ([doc 01]).
- It is *not* used for the per-node subscription index (that's a local hash map,
  [doc 04]).

### C.2 The mechanics

Naive `node = hash(key) % N` remaps **almost every key** when N changes
(`% 10` → `% 11` moves ~90% of keys). Catastrophic: every publisher would suddenly
re-own different symbols and ordering breaks fleet-wide.

Consistent hashing places nodes and keys on a ring `[0, 2^64)`; a key is owned by
the **next node clockwise**. Add/remove a node and only the keys between it and
its predecessor move — `~K/N` keys, not `~K`.

```
        ring [0 .. 2^64)
   ┌───────●nodeC──────────┐
   │                        ●keyX → owned by next node clockwise (nodeA)
 ●nodeB                    │
   │        ●keyY          ●nodeA
   └────────────────────────┘
 add nodeD between B and A → only keys in (B, D] move to D. Everyone else stays.
```

### C.3 Virtual nodes, hotspots, rebalancing

- **Virtual nodes (vnodes):** each physical node is placed at *many* points
  (e.g., 100–200) so the ring is even. Without vnodes, 3 random points give wildly
  unequal arcs (one node owns 50%). Vnodes also make removal smooth: a dead
  node's load spreads across *many* successors, not dumped on one neighbor.
- **Hotspots:** consistent hashing balances *keys*, not *load*. One symbol
  (NIFTY on expiry day) can be 1000× another. Fixes: (a) for *fan-out* this is a
  non-issue because gateways are stateless and **every** node serves the hot
  symbol (load spreads naturally — the big reason we don't partition the read
  path); (b) for *ingest*, give a hot symbol its own dedicated publisher; (c)
  bounded-load consistent hashing caps any node's share.
- **Rebalancing:** when ownership moves, the new owner must take over cleanly —
  for a publisher that means the new owner continues the seq stream. In practice
  you snapshot the last seq via the durable spine / a coordination key so the new
  owner doesn't reset to 1. Movement is minimal (~K/N) which keeps rebalancing
  cheap and rare.

## Part D — Geo distribution (Topic 19)

### D.1 The scenario

Users in India, Singapore, London, US. A single region means a London user pays
~250ms RTT to Mumbai on **every** interaction and an entire region outage takes
everyone down. The architecture must become **regional**.

### D.2 The pattern: independent regional clusters + global entry

```
                         ┌─ GeoDNS / Anycast global LB (latency/geo routing) ─┐
                         │                 │                  │                │
                    ap-south-1         ap-southeast-1     eu-west-2        us-east-1
                  ┌───────────┐       ┌───────────┐     ┌───────────┐   ┌───────────┐
                  │ HAProxy   │       │ HAProxy   │     │ HAProxy   │   │ HAProxy   │
                  │ gateways  │       │ gateways  │     │ gateways  │   │ gateways  │
                  │ regional  │       │ regional  │     │ regional  │   │ regional  │
                  │   bus     │       │   bus     │     │   bus     │   │   bus     │
                  └─────┬─────┘       └─────┬─────┘     └─────┬─────┘   └─────┬─────┘
                        └───────── cross-region replication of the feed ──────┘
                                 (one source of truth → fan to each region)
```

Principles:

- **Each region is a full, independent stack** (LB + gateways + regional bus).
  A user connects to the **nearest** region → low RTT, and a region failure is
  contained (clients fail over to the next-nearest region, reconnect+resume).
- **Route users to the nearest region** with **GeoDNS** (resolve by client geo)
  and/or **Anycast** (same IP announced from many regions; BGP routes to the
  closest) for the global LB. Add **edge termination** (terminate TLS at a PoP
  near the user, ride the provider backbone inward) to cut handshake RTT.
- **Replicate the feed, not the connections.** The market data is generated once
  (say, co-located with the exchange) and **cross-region replicated** to each
  region's bus (Kafka MirrorMaker / NATS leafnodes/superclusters / a replication
  service). Each region then fans out **locally** — you never send a tick across
  an ocean once per *client*, only once per *region*.
- **Keep per-symbol ordering across regions** by keeping the **single sequencer
  at the source**; regions receive an already-sequenced stream, so order is
  preserved everywhere and clients dedup/resume identically.
- **Latency optimization:** the dominant cost is geography (speed of light). The
  wins are: nearest-region routing, edge TLS, regional fan-out (above), binary
  wire format ([doc 07]), and *not* doing cross-region round-trips on the hot
  path. Accept that London↔Mumbai is ~120ms one-way physics — put London users on
  London infra.

### D.3 The hard part: consistency across regions

Cross-region replication is **asynchronous** (CAP: you can't have low latency and
strong consistency across oceans). So a region can lag the source by tens of ms,
and during a partition two regions can diverge briefly. We tolerate it the same
way as everywhere else: **logical seq + resume**. A client that fails over from
London to Frankfurt resumes from its cursor; if Frankfurt is slightly behind, the
client simply doesn't advance until it catches up; if ahead, dedup drops the
overlap. Correctness rides on seq, not on the regions being in lockstep.

## Key takeaways

- **Drain, don't drop:** readiness-503 → stop new → `goaway`+jitter → wait → close,
  all inside the K8s grace period, with a `preStop` sleep to beat the
  endpoint-propagation race. Deploys become invisible.
- Prefer **RollingUpdate** (`maxUnavailable:0, maxSurge:1`); keep the protocol
  additive so versions coexist; use **canary** gated on drop/latency metrics.
- Stateless gateways make **HA structural** — no consensus on the data path; size
  for N−zone. Use consensus (etcd/ZK) **only** for singletons (single-writer
  publisher), and always **fence** the leader.
- **Consistent hashing + vnodes** minimizes key movement for ingest partitioning;
  for the read path, statelessness spreads hot symbols for free.
- Go **regional**: independent stacks, GeoDNS/Anycast to the nearest, replicate
  the **feed** not the connections, sequence at the source, and let **resume**
  paper over async-replication lag.
