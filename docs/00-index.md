# wsfanout — Architecture Review

A first-principles treatment of **horizontally scaling WebSockets** for
high-frequency broadcasting (market data, crypto, betting, gaming, notifications).
Every document is grounded in the accompanying implementation: where a claim maps
to code, the file and symbol are named.

The requirements this architecture is held to:

> millions of concurrent connections · multiple server instances · zero message
> loss · extremely low latency · deterministic ordering where required · high
> throughput · horizontal scalability · no single point of failure · fast
> failover · minimal reconnects · zero duplicates where possible · rolling
> deployments · graceful crash handling.

## Read in order

| Doc | Covers |
|---|---|
| [01 — Architecture Overview & Connection Model](01-architecture-overview.md) | Stateless vs stateful, sticky vs not, shared/distributed state, **connection ownership**, the end-to-end data path, the sharded hub. |
| [02 — Load Balancing (HAProxy)](02-load-balancing.md) | L4 vs L7, the WS upgrade through an LB, Nginx/HAProxy/Envoy/ALB/NLB/GCP/k8s, health checks, idle/tunnel timeouts, sticky sessions. |
| [03 — The Broadcast Bus](03-broadcast-bus.md) | Redis Pub/Sub, Redis Streams, NATS, Kafka, RabbitMQ, ZeroMQ, Aeron, Chronicle, UDP multicast, shared memory — latency/ordering/backpressure/fanout/recovery. Plus Redis scaling. |
| [04 — Subscriptions, Ordering & Delivery](04-subscriptions-ordering-delivery.md) | Subscription storage & indexing (trie/bitmap/bloom/hash), avoiding the O(N) scan, sequence/Lamport/vector clocks, per-symbol vs global order, exactly-once vs at-least-once, dedup, ACKs. |
| [05 — Backpressure, Memory & Resilience](05-backpressure-resilience.md) | Per-connection queues, drop policies, ring buffers, conflation; connection migration, session/subscription/auth recovery; network failures (TCP, half-open, NAT, partitions, clock skew). |
| [06 — Deployment & High Availability](06-deployment-and-ha.md) | Rolling deploys, draining, SIGTERM, blue/green, canary; leader election, Raft, etcd/ZooKeeper, Redis Sentinel; consistent hashing; geo distribution. |
| [07 — Performance & Kernel Internals](07-performance-and-internals.md) | Serialization (JSON/Protobuf/FlatBuffers/SBE/…), memory/GC/pooling/zero-copy, epoll/io_uring/SO_REUSEPORT/NUMA/DPDK, capacity model 100K→10M. |
| [08 — Observability & Security](08-observability-and-security.md) | Metrics/tracing/logging, the exported signals, PromQL, alerts; JWT, token refresh, replay, DDoS, rate limiting, TLS, origin validation. |
| [09 — Failures, Case Studies & Decision Matrix](09-failures-casestudies-decision.md) | Step-by-step failure timelines; how NSE/Binance/Discord/Slack/WhatsApp likely do it; full architecture comparison + the decision matrix. |

## The one-paragraph thesis

Holding a million sockets is the easy part; the hard part is **fan-out** and
**correctness under failure**. We make gateways **stateless** so failover is
trivial, push the fan-out problem onto a **purpose-chosen message bus**, make
per-node fan-out **O(subscribers) via an inverted index**, assign every message a
**per-symbol sequence number** (which buys ordering + dedup + resume for free),
bound **every** consumer with a ring buffer so one slow client can't hurt anyone,
and make deploys/crashes invisible through **graceful drain + seq-based resume**.
Everything else is detail — important detail, covered here.
