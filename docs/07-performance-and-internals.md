# 07 — Performance, Serialization, and Kernel Internals

> Scope: this document reasons from first principles about how **wsfanout**
> (`github.com/hchavda/wsfanout`) spends bytes, CPU cycles, RAM, syscalls, and
> NIC bandwidth — and where each of those runs out as you climb from 100K to
> 10M concurrent connections. Every number is tied to code you can read:
>
> | Claim anchored to | File |
> |---|---|
> | Zero-copy server write, coalesced flush per batch, no outbound fragmentation | `internal/ws/ws.go` (`writeFrame`, `WriteMessageNoFlush`, `Flush`) |
> | Binary tick layout `25+L`, encode-into-caller-buffer | `internal/protocol/codec.go` (`EncodeTickBinary`, `BinarySize`) |
> | Fixed-point money, 1-char JSON tags, two-plane split | `internal/protocol/protocol.go` (`Tick`) |
> | `outItem`=32 B, 1024-deep ring pre-allocated per conn | `internal/hub/sendqueue.go` (`newSendQueue`, `outItem`) |
> | 2-goroutine-per-conn, batch=64, 1-slot wake | `internal/hub/client.go` (`serve`, `writePump`) |
> | Encode-once / reference-N, O(subs) fan-out, sharded | `internal/hub/hub.go` (`dispatch`), `internal/hub/index.go` |
> | 1 atomic op per hot-path metric | `internal/metrics/metrics.go` |
> | Defaults: queue 1024, history 1024, max 250K, shards 256 | `internal/config/config.go` |
> | Full-mesh bus, NODELAY, coalescing writeLoop | `internal/bus/mesh.go` |
>
> **The regime we are in.** This is a Go (`go 1.26`), garbage-collected,
> kernel-TCP, epoll-via-netpoller server with a microsecond-to-millisecond
> latency budget (measured: avg 3 ms, max 11 ms end-to-end). It is **not** an
> HFT data plane (nanosecond budget, kernel-bypass, no GC). Almost every
> "should we use X?" answer below turns on that distinction, so we make it
> explicit each time.

---

## 0. TL;DR numbers (so you can sanity-check the rest)

```
Per binary tick "INFY":   29 B payload + 2 B WS header        = 31 B on wire
Per JSON tick "INFY":     58 B payload (1-char tags) + 2 B    = 60 B on wire
Realized serialization win:  ~2.0x bytes (NOT 3x; see Part A)  + ~5-10x fewer allocs
Per-connection RAM (default config):  ~80 KiB all-in   (32 KiB is the send ring)
Per-connection RAM (tuned):           ~32 KiB all-in
The memory wall:  2 goroutine stacks/conn  ->  forces epoll model past ~250-500K/node
The syscall win:  write pump coalesces a 64-batch into ~1 write() (D.5)  -> ~64x fewer syscalls
Measured: 1 node, 300 conns, 45,000 deliveries/s, avg 3 ms / max 11 ms, 0 gaps
          => 150 deliveries/s/conn  (the per-conn rate we extrapolate from)
```

---

# PART A — Serialization

## A.1 The two-plane decision (why JSON *and* binary coexist)

`internal/protocol/protocol.go` deliberately splits traffic into two planes:

```
            CONTROL PLANE (client <-> server)      DATA PLANE (server -> client)
            subscribe / ack / resume / goaway       market-data ticks
   volume:  ~1 per session lifecycle event          99.99% of all bytes
   format:  JSON text frame (ServerMessage)         binary frame (Tick, compact)
    why:    rare, human-debuggable, evolvable        hot, must be tiny + alloc-free
```

This is the correct shape. You pay JSON's verbosity exactly where volume is
near-zero and debuggability is priceless (you can `tcpdump` a `subscribe` and
read it), and you pay binary's opacity exactly where volume is everything. A
single format for both would be a mistake in either direction: binary control
frames would be undebuggable for no throughput gain; JSON ticks would triple
the bandwidth bill of the only thing that has volume.

`internal/config/config.go` lets the data plane fall back to JSON
(`WIRE_FORMAT=json`, the default) precisely so you can eyeball the hot path in
dev and flip to `binary` in prod — same code path, the hub just sets
`dataMT = ws.BinaryMessage` (`hub.go:New`).

## A.2 The binary layout, byte for byte

From `codec.go` (`EncodeTickBinary`), big-endian, no reflection, no allocation:

```
 offset  size  field        encoding
 ------  ----  -----------  -----------------------------------------
   0      1    symLen L     uint8        (1..255)
   1      L    symbol       ASCII bytes
  1+L     8    seq          uint64  BE
  9+L     8    priceE4      int64   BE  (two's complement)
 17+L     8    tsNanos      int64   BE
 ------  ----
 total = 25 + L bytes        (binaryFixedOverhead = 1+8+8+8 = 25)
```

`BinarySize(t) = 25 + len(Symbol)`. So:

```
 "INFY"     L=4  -> 29 B payload
 "NIFTY"    L=5  -> 30 B
 "RELIANCE" L=8  -> 33 B
```

**Reconciling "~31 bytes for INFY."** The payload is 29 B. The server WebSocket
frame header (`ws.go:writeFrame`) is **2 bytes** for any payload ≤125 B
(`hdr[0]`=FIN|opcode, `hdr[1]`=length; no mask on the server path, no extended
length). So `INFY` on the wire = `29 + 2 = 31 B`. That is the "31" — it is the
*framed* size, and it only holds for payloads ≤125 B. A `RELIANCE` tick (33 B)
is still 2-byte-framed = 35 B; you only pay the 4-byte extended header above
125 B, which a single tick never reaches.

## A.3 Size math vs JSON — and an honest correction to "3x"

`Tick` uses **1-character JSON tags** (`protocol.go`: `s,q,p,t`). That makes the
JSON path far leaner than the usual strawman, so let's compute the real ratio
instead of quoting a slogan. Take a concrete tick — `INFY`, seq `1042`, price
`$1523.45` (`priceE4=15234500`), `tsNanos=1700000000123456789`:

```
shipped JSON (1-char tags):
{"s":"INFY","q":1042,"p":15234500,"t":1700000000123456789}
= 58 bytes        (count it: 1 + 10 + 1 + 8 + 1 + 12 + 1 + 23 + 1)

verbose JSON (human field names), what most people picture:
{"symbol":"INFY","seq":1042,"price":15234500,"ts":1700000000123456789}
= 70 bytes

binary: 29 bytes
```

| Encoding | bytes (INFY) | vs binary |
|---|---:|---:|
| binary (shipped) | 29 | 1.00x |
| JSON, 1-char tags (shipped) | 58 | **2.00x** |
| JSON, verbose tags | 70 | 2.41x |
| JSON, verbose + wide ints/long symbol | 85–95 | ~2.9–3.3x |

**So the realized data-plane win is ~2.0x on bytes, not 3x.** The "3x" headline
is real only if you compare against *verbose-tag* JSON with full-width
integers. The shipped codec already chose 1-char tags, which quietly closes
most of the gap — so the binary format's true value is **less about raw bytes
and more about CPU and allocations** (next section). Be precise about this when
someone justifies the codec purely on "3x smaller": on *this* code it's 2x.

Where binary always wins disproportionately is the wide integers: `tsNanos` is
19 ASCII digits in JSON but a fixed 8 bytes in binary; `seq` grows unbounded in
JSON but is fixed 8 bytes. The more those fields dominate, the better binary
looks — and for ticks they dominate.

## A.4 Why money is `int64` fixed-point, never `float64`

`Tick.PriceE4 int64 = price × 10_000` (`protocol.go`). Three first-principles
reasons, all of which matter to a *broadcasting* system specifically:

1. **Exactness.** `0.1 + 0.2 != 0.3` in IEEE-754. A price of `1523.45` is not
   representable in binary float; you get `1523.4499999…`. Fan that out to a
   million clients and a million of them render a wrong last digit.
2. **Determinism across languages.** A Go gateway, a C++ feed handler, and a
   JS browser must agree on the *bytes*. Two languages can and do disagree on
   the last float digit and on float→string formatting. An `int64` is the same
   8 bytes everywhere; there is nothing to disagree about.
3. **Cheaper encode.** Formatting a float to decimal (or even `PutUint64` of
   its bits) is strictly more work than `binary.BigEndian.PutUint64(int64)`.
   Integers also compare and hash trivially, which matters for dedup and
   ordering (`docs/04`).

`Tick.Price()` exists only to render a `float64` for display and is explicitly
documented "never use the float for arithmetic." That is the right boundary:
fixed-point on the wire and in logic, float only at the glass.

## A.5 "Encode once, fan out read-only" — the optimization that actually pays

This is the single most important serialization decision, and it lives in the
*absence* of code on the hot path. Trace one tick through `hub.go:dispatch`:

```
bus.Message{Payload: <already-encoded []byte>}     // encoded ONCE at ingest
        |
   history.append(topic, seq, mt, m.Payload)        // retains the SAME bytes
        |
   index.forEach(topic, func(c){                     // O(subscribers), sharded
        c.q.pushData(topic, dataMT, m.Payload)       // stores a SLICE HEADER,
   })                                                //   not a copy
```

`sendQueue.pushData` (`sendqueue.go`) stores `outItem{mt, data}` where `data`
is the *same* `[]byte` for every one of the N subscribers. `outItem` is 32 B
(an 8-byte `int` message-type + a 24-byte slice header `{ptr,len,cap}`). The
payload bytes are referenced N times, never copied. The write pump
(`ws.go:writeFrame`, server branch) then does:

```go
c.bw.Write(hdr[:idx])   // 2-byte frame header (per-conn, tiny)
c.bw.Write(payload)     // the SHARED bytes, straight to the socket buffer
c.bw.Flush()
```

No payload copy anywhere from ingest to kernel.

**The arithmetic.** Suppose a hot topic has fan-out N = 50,000 local
subscribers and a 29-byte payload.

```
copy-per-subscriber model:  50,000 × 29 B  = 1.45 MB copied + 50,000 allocs   PER TICK
reference model (shipped):  50,000 × 32 B  = 1.6  MB of slice headers, ZERO payload copy,
                                              ZERO payload allocs, 1 shared backing array
```

At 50K ticks/s of such topics the copy model burns ~70 GB/s of memcpy and
floods the allocator; the reference model touches only the 32-byte queue slots
it already owns. The catch — and it is a real one — is that the shared bytes are
**read-only by contract**: nothing may mutate `m.Payload` after `dispatch`
hands it out, and nothing does (the write path only reads it). This is the
classic "encode once, reference N" pattern and it is why a single node can do
45K deliveries/s at 3 ms without the allocator showing up in a profile.

## A.6 The full serialization landscape (and when to leave this codec)

| Format | Encode CPU | Decode CPU | Size | Zero-copy read? | Schema evolution | Cross-lang | Debuggable |
|---|---|---|---|---|---|---|---|
| **JSON** | high | high | 1.0 (baseline, verbose) | no | excellent (add fields) | universal | **excellent** |
| **MessagePack** | med | med | ~0.6 | no | good | wide | poor (binary) |
| **Protobuf** | med | med | ~0.4 | no (must decode) | **excellent** (field tags) | excellent | poor (needs schema) |
| **FlatBuffers** | med-high | **~0** (access in place) | ~0.5 | **yes** | good (vtables) | good | poor |
| **Cap'n Proto** | low-med | **~0** (in place) | ~0.5 | **yes** | good | good | poor |
| **SBE** | **lowest** | **~0** (fixed offsets) | **~0.35** | **yes** | versioned, additive | good (codegen) | poor |
| **raw binary struct (this project)** | **lowest** | low (fixed offsets) | **~0.35** | **partial** | **none/manual** | manual | poor (but trivial layout) |

Notes that matter for *this* system:

- **This project's codec is "SBE-lite hand-rolled."** Fixed offsets, no
  reflection, encode-into-caller-buffer (`EncodeTickBinary(dst, t)`) = the same
  mechanical sympathy SBE sells, minus the schema-compiler and minus formal
  versioning. For a single-team, single-message-shape feed, the schema compiler
  buys little and costs a build dependency — so skipping it is defensible. The
  honest downside: **zero schema evolution.** Adding a field means a coordinated
  flag-day or a version byte you have to add yourself. Protobuf would give you
  that for free; you traded it away for simplicity and the last few ns.
- **FlatBuffers / Cap'n Proto / SBE win when you can *skip deserialization
  entirely*.** Their payoff is "access field at fixed offset without parsing,"
  which collapses decode CPU to ~0 and — crucially for HFT — makes decode
  latency *deterministic* (no allocation, no branch on data, no GC). If you are
  reading 10M msg/s on a hot core with a nanosecond budget, that determinism is
  the whole game.
- **Why most teams (and this gateway) don't need them.** The gateway is a
  *fan-out* box: it **never decodes the tick** on the hot path (see A.5 — it
  forwards `m.Payload` opaquely). Decode happens only at the *client* and at
  *ingest*, both off the million-deliveries-per-second path. A format whose
  entire pitch is "fast/zero decode" gives this server almost nothing, because
  this server doesn't decode. The raw struct's *encode* speed and *fixed size*
  are what it actually uses, and it already has both.
- **Protobuf** is the right default for a control plane that must evolve across
  many client versions — but this control plane is JSON precisely because it is
  low-volume and benefits more from human-debuggability than from 2x size.

**Decision rule for this repo:** keep JSON on the control plane; keep the raw
binary codec on the data plane; reach for SBE/FlatBuffers only if you later put
a *latency-critical decode* on a hot core (e.g., a co-located matching/risk
consumer), and reach for Protobuf only if the data-plane schema starts changing
across independently-deployed consumers.

---

# PART B — Memory & GC (the allocation story; backpressure/ring policy is `docs/05`)

## B.1 What one connection actually costs

Tally it from the structs, default config (`SEND_QUEUE_SIZE=1024`):

```
 component                                    bytes      source
 -------------------------------------------  ---------  ----------------------------------
 write-pump goroutine stack (initial 2 KiB,   ~8 KiB     client.go: go c.writePump()
   grows under bufio/syscall work)
 read-pump/handler goroutine stack            ~8 KiB     client.go: serve() reuses the
   (the HTTP handler goroutine IS the                      http handler goroutine for readPump
   read pump — see note below)
 bufio.Reader (from http.Hijacker, reused)    ~4 KiB     ws.go: c.br
 bufio.Writer (from http.Hijacker, reused)    ~4 KiB     ws.go: c.bw
 send-queue ring  1024 × 32 B (outItem)       32 KiB     sendqueue.go: make([]outItem,cap)
 Client + sendQueue structs, subs map,        ~1-2 KiB   client.go / hub.go
   wake chan(1), shard map entry
 -------------------------------------------  ---------
 Go-heap subtotal                             ~58 KiB
 kernel: struct sock/tcp_sock + tuned         ~16-24 KiB sysctl tcp_rmem/tcp_wmem (B.5/C)
   sndbuf/rcvbuf (8 KiB / 16 KiB)
 -------------------------------------------  ---------
 ALL-IN (default, tuned kernel buffers)       ~80 KiB / conn
```

Two findings jump out:

1. **The 32 KiB send ring is the single largest line item, and it is
   pre-allocated.** `newSendQueue` does `make([]outItem, capacity)` *eagerly*
   for the FIFO policies; every connection pays 32 KiB whether its queue ever
   holds one message or not. That is `1024 × 32 B`. At 1M connections that is
   **32 GB of empty ring buffers.** `SEND_QUEUE_SIZE` is therefore the most
   powerful single RAM knob in the system — dropping it to 256 saves 24 KiB/conn
   (24 GB at 1M). (Conflate mode is different: it lazily fills a
   `map[string]outItem` sized to `cap` plus an `order []string` — comparable
   order-of-magnitude, but allocated as it grows rather than all at once.)
2. **The handler-goroutine reuse is a genuine, clever saving.**
   `client.go:serve()` runs `readPump()` *on the existing HTTP handler
   goroutine* and spawns only `writePump`. The comment is precise: "a connection
   costs exactly one ADDITIONAL goroutine." You still have two stacks live
   (the handler's + the write pump's), so the accounting below is unchanged, but
   you avoid a third goroutine and a handoff.

## B.2 The goroutine-stack wall (why 2 goroutines × millions ends the model)

Go's minimum goroutine stack is **2 KiB** (`runtime._StackMin`), growing in
powers of two as the stack deepens. A read pump (frame parse, `io.ReadFull`)
and a write pump (bufio, syscalls) realistically settle around 4–8 KiB each.

```
 model            stacks/conn   bytes/conn (grown)   at 1M conns   at 10M conns
 ---------------  -----------   ------------------   -----------   ------------
 goroutine/conn   2             ~16 KiB (8+8)        ~16 GB        ~160 GB
   (this repo)                  ~4  KiB floor (2+2)  ~4 GB         ~40 GB
 epoll event-loop O(GOMAXPROCS) ~0 (amortized)       ~MBs          ~MBs
```

At 10M connections the *stacks alone* are 40–160 GB — before a single byte of
payload, ring, or kernel buffer. **This is the wall**, and it is a property of
"one goroutine per concurrent I/O wait," not of anything wsfanout does wrong.
The fix is to stop blocking a goroutine per fd: service many fds from a small
worker pool driven by `epoll_wait` directly (`gobwas/ws` + a poller).
`client.go` and `internal/ws/ws.go` document this exact transition, and the
architecture is built to make it cheap — see B.6 and C.9.

## B.3 Pooling, buffer reuse, and where allocations still hide

What is already alloc-free on the hot path:

- **Encode buffer reuse.** `EncodeTickBinary(dst, t)` writes into a
  caller-supplied buffer; the codec comment commits to "callers reuse a pooled
  buffer so the hot path performs zero heap allocations." Encoding happens once
  per tick at ingest, not per delivery.
- **Write-pump batch buffer reuse.** `client.go:writePump` allocates
  `batch := make([]outItem, 64)` **once per connection** and refills it every
  wake via `q.pop(batch)`. No per-message slice churn on the drain side.
- **Zero-copy frame write.** `ws.go:writeFrame` (server) writes a stack-local
  14-byte `hdr` and then the shared payload directly — no intermediate buffer,
  no payload copy. (Contrast the *client* branch, used only by the load
  generator/tests, which must allocate `masked := make([]byte, n)` to apply the
  RFC-mandated mask — fine, because clients are not the million-fanout path.)

Where allocations still live (and whether to care):

- **`readFrame` allocates per inbound frame:** `payload = make([]byte, length)`.
  For *this* server that is nearly free, because clients only ever send tiny,
  infrequent control frames (`client.go:readPump` ignores non-text frames). If
  you ever invert the traffic (high-rate inbound), this is the first place to
  add a `sync.Pool[[]byte]` or a per-conn reusable read buffer.
- **Control-plane `json.Marshal`** (`client.go:sendControl`) allocates per
  control message. Low volume by design; leave it.

**On `sync.Pool` specifically:** it is the right tool for *transient,
same-sized, hot* buffers (encode scratch, read scratch). It is the *wrong* tool
for the connection-lifetime objects above (ring, stacks, structs) — those are
long-lived, not churned, so a pool buys nothing and adds a footgun (pooled
objects pin memory and confuse the GC's live-set accounting). Arena-style reuse
(one big slab carved into per-conn slices) would cut allocation count further
but Go's arenas are experimental/removed; the pragmatic equivalent here is
exactly what the code does — pre-allocate the ring once and reuse it for the
connection's life.

## B.4 Go GC under millions of live objects

Go's GC is concurrent, tri-color **mark-sweep**, **non-moving**, with no
generations. The cost that matters at this scale is **mark**: the collector must
trace every reachable pointer every cycle. Two structures dominate the live
pointer set:

```
 hub.go:   shards[]  ->  map[uint64]*Client            // millions of *Client
 index.go: shards[]  ->  map[string]map[*Client]struct{} // pointer-heavy, per subscription
 sendqueue: ring []outItem  ->  each outItem.data is a []byte (a pointer)
```

**Pointer-count arithmetic.** At 1M connections with the default 1024-slot ring,
the rings alone contain `1M × 1024 = ~1.07e9` slice headers. Even though most
slots are nil or share backing arrays, the GC still scans the slots that are
populated, plus 1M `*Client` registry entries, plus every `(topic,*Client)`
subscription pair in the index. Tracing on the order of `10^8`–`10^9` pointers
is *seconds* of CPU if done naively; concurrently it shows up as a steady
**5–15% CPU tax** and as GC-assist latency on allocating goroutines.

What the architecture already does to fight this, and what to add:

- **Sharding (256 shards) parallelizes the *locking*, not the *scanning*.** It
  keeps the maps from being a single mutex bottleneck, but every shard's
  pointers are still live and still scanned. Sharding is necessary but not
  sufficient for GC.
- **Value types beat pointers for scan cost.** A `map[uint64]*Client` forces the
  GC to scan a pointer per entry; a `map[uint64]int` index into a flat
  `[]Client` slab would let the GC scan one slice instead of millions of map
  pointers. This is the standard "index, don't point" move and is the highest-
  leverage GC change if mark CPU becomes the bottleneck.
- **`GOMEMLIMIT` is the load-bearing knob, not `GOGC`.** `GOGC=100` (default)
  triggers a cycle when the heap doubles since the last live set. With a ~20 GB
  live set that means the heap is allowed to balloon to ~40 GB before
  collecting — an OOM risk on a 32 GB node. Set `GOMEMLIMIT` to a soft cap
  (e.g. `GOMEMLIMIT=26GiB` on a 32 GB node) so the runtime paces GC against a
  memory ceiling instead of a growth multiple. Optionally lower `GOGC` (e.g.
  50) to trade more frequent, cheaper cycles for a smaller peak — but measure;
  more frequent marking of a large live set can *raise* total GC CPU.
- **Long-lived connection maps are exactly the GC's worst case** (large,
  pointer-rich, survives every cycle, so re-scanned every cycle with no
  generational shortcut). Minimizing pointers per connection (B.3, value-typed
  registries) is the durable fix; tuning is the stopgap.

## B.5 Compression: don't (and here is the RAM arithmetic for why)

`ws.go` **rejects** RSV bits and does not implement `permessage-deflate` (it
says so in the package doc). For a high-frequency, small-message feed this is
the correct default, and the reason is memory, not CPU:

- **Per-connection compressor state is catastrophic at scale.** `deflate` with
  context-takeover keeps a **32 KiB sliding window per direction per
  connection**. At 1M connections that is **32 GB just for compression
  windows** — as much as the entire send-ring budget, for a feature that barely
  helps. Disabling context-takeover avoids the window but resets the dictionary
  every message, which on a 29-byte payload compresses to *larger* than the
  input (deflate's block overhead exceeds any redundancy in 29 bytes).
- **Tiny messages don't compress.** A 29–58 byte tick has almost no intra-
  message redundancy; deflate's minimum block/header overhead means small
  frames frequently *expand*. You'd spend CPU to make the payload bigger.
- **The CPU is on the wrong core.** Per-message deflate runs on the write
  pump's path — the million-times-per-second path — to save bytes you already
  cut ~2x for free with the binary codec.

**If bandwidth genuinely bites, batch, don't compress.** Pack K ticks into one
frame (amortize the 2-byte WS header and the TCP/IP per-packet overhead, and
give deflate enough bytes to find redundancy *if* you then compress the batch).
Batching also directly fixes the syscall wall (Part D). App-level bulk
compression of a *batch* can make sense; per-message deflate of a *tick* never
does here.

---

# PART C — Kernel & networking

## C.1 The one-paragraph orientation

Go's runtime **netpoller** already gives you `epoll` (Linux) / `kqueue`
(BSD/macOS) / IOCP (Windows) for free: every `net.Conn` read/write that would
block parks the goroutine and registers the fd with the platform poller; the
poller wakes the goroutine when the fd is ready. So wsfanout is *already an
epoll server* — it just layers one goroutine per fd on top. The "switch to
epoll" decision (C.9) is about removing that per-fd goroutine, **not** about
adopting epoll for the first time.

```
                  user space (Go)                         kernel
   ┌──────────────────────────────────────┐        ┌───────────────────────┐
   │  writePump(conn A) ──blocked on write─┼──park──┤                       │
   │  writePump(conn B) ──runnable─────────┼──────► │   epoll instance      │
   │      ...                              │        │   (the netpoller)     │
   │  readPump(conn A)  ──blocked on read──┼──park──┤  epoll_wait() <───────┼─ NIC IRQ
   │                                       │ ◄wake──┤                       │
   └──────────────────────────────────────┘        └───────────────────────┘
        2 goroutines per conn (the cost)         1 epoll fd-set (free, automatic)
```

## C.2 The knob table — what matters for THIS Go WS server vs an HFT C++ path

| Mechanism | What it does | Matters for wsfanout (Go, kernel-TCP, fan-out)? | HFT C++ data plane? |
|---|---|---|---|
| **epoll / kqueue** | readiness notification for many fds | **Automatic** via netpoller; you already have it | Yes, hand-rolled |
| **io_uring** | batched async submit/complete, fewer syscalls | **Usually overkill** — Go's netpoll is epoll, not io_uring; using it means cgo/non-stdlib poller fighting the runtime. Get the same win via flush-coalescing (C.9). | Yes |
| **SO_REUSEPORT** | N accept queues, one per core; kills accept-lock herd | **Yes at scale**, esp. reconnect storms (drain) | Yes |
| **TCP_NODELAY** | disable Nagle; small writes go immediately | **Already on** — Go sets it by default on accepted conns; `bus.go:tuneTCP` re-affirms it on mesh links | Yes |
| **TCP_FASTOPEN** | data in SYN, saves 1 RTT on connect | **Marginal** — WS conns are long-lived, setup amortizes; minor help in reconnect storms; middlebox risk | Sometimes |
| **SO_SNDBUF / SO_RCVBUF** | per-socket kernel buffer size | **Critical** — the hidden RAM multiplier (C.5). Shrink RCVBUF hard. | Tuned tight |
| **SO_BUSY_POLL** | spin instead of sleep for packets | **No** — wastes CPU when you have thousands of conns/core | Yes (latency) |
| **GSO/GRO/TSO/checksum offload** | NIC/kernel segments large buffers, offloads cksum | **Keep on**; only helps egress if you hand it *large* buffers (coalesce!) | Yes / or bypassed |
| **RSS (multi-queue NIC)** | hash flows across RX queues/cores | **Yes** at high pps — spread interrupt load | Yes |
| **RPS / RFS** | software flow steering / steer to app's core | **Yes** — RFS improves cache locality to the reading core | Less (pinned) |
| **IRQ affinity** | pin NIC-queue IRQs to specific cores | **Yes** — keep IRQs off (or co-located with) app cores | Yes (strict) |
| **NUMA locality** | keep NIC, IRQs, memory, process on one node | **Yes** at millions of conns — cross-node socket-buffer access is a real tax | Yes (strict) |
| **hugepages / THP** | fewer TLB misses for big heaps | **Maybe** — THP can cause GC latency spikes; prefer `madvise`, test before enabling | Yes (explicit) |
| **DPDK** | userspace poll-mode driver, bypass kernel TCP | **No** — you'd reimplement TCP; wrong language/regime | Yes |
| **XDP / eBPF** | programs at NIC driver: LB, DDoS drop, conntrack bypass | **Yes as infrastructure** (XDP L4 LB / Katran-style, DDoS filtering) — not in the app | Yes |

The rest of Part C drills into the ones marked "Yes/Critical."

## C.3 SO_REUSEPORT — accept queues and the reconnect storm

Without `SO_REUSEPORT`, all worker goroutines/threads accept from a *single*
listen socket's accept queue behind one lock → the classic thundering herd when
many connections arrive at once. With `SO_REUSEPORT`, you open N listener
sockets on the same `WS_ADDR`, the kernel hashes incoming SYNs across them, and
each accept loop drains its own queue on its own core.

For a server of *long-lived* connections the steady-state accept rate is low, so
REUSEPORT matters less than it does for short-lived HTTP — **except during a
node drain.** `hub.go:Drain` deliberately spreads `goaway` reconnects across
`[0, jitter)` (default `GOAWAY_JITTER=5s`) precisely to flatten the reconnect
spike. REUSEPORT is the kernel-side complement: when 250K clients reconnect to
the surviving nodes within seconds, multiple accept queues absorb the herd
instead of one lock serializing it. In Go: `net.ListenConfig{Control: ...}`
setting `SO_REUSEPORT`, one accept goroutine per listener.

## C.4 TCP_NODELAY — already correct, with a caveat

Go enables `TCP_NODELAY` by default on accepted connections, and
`bus.go:tuneTCP` re-affirms it on the inter-node mesh links ("inter-node links
are latency-sensitive; disable Nagle"). So you are not battling Nagle on either
hop — good. **The subtlety:** with Nagle off, a writer that flushed per message
would make every tick its own TCP segment — great for latency, terrible for
packet efficiency. The write pump sidesteps this by coalescing the 64-item batch
behind a single `Flush()` (C.9 / Part D / D.5), so one segment carries many ticks
and TSO/GSO can work — without turning Nagle back on (which would re-add latency).

## C.5 Socket-buffer sizing — the hidden RAM multiplier

This is the kernel cost most people forget, and the user asked for it
explicitly. Default Linux autotuning (`net.ipv4.tcp_rmem`, `tcp_wmem`) often
*defaults the receive buffer to ~128 KiB* and lets it grow into the MBs:

```
 tcp_rmem = 4096   131072   6291456     (min  default  max)   -> default 128 KiB
 tcp_wmem = 4096   16384    4194304     (min  default  max)   -> default 16 KiB
```

```
 RCVBUF default 128 KiB × 1,000,000 conns = 128 GB   of kernel RAM you didn't budget
 SNDBUF default 16 KiB  × 1,000,000 conns =  16 GB
```

For a **fan-out** server the traffic is wildly asymmetric: clients send almost
nothing (control only), the server sends everything. So:

- **Shrink RCVBUF aggressively** (e.g. 8 KiB). Clients barely send; 128 KiB each
  is pure waste. `8 KiB × 1M = 8 GB` vs `128 GB` — a 120 GB saving from one
  sysctl/`SO_RCVBUF`.
- **Size SNDBUF to one comfortable burst**, not more. It must hold the bytes the
  write pump can produce before the kernel drains them; oversizing it both wastes
  RAM and *hides* backpressure (the queue policy in `sendqueue.go` is your real
  backpressure mechanism — let it act rather than absorbing megabytes in the
  kernel). 16–64 KiB is typically right for a 150 msg/s/conn feed.

This single area can swing per-conn RAM by 100+ KiB, i.e. dominate the entire
Part B Go-heap budget. **Tune it before buying RAM.**

## C.6 File descriptors — the first hard limit you hit

Every connection is one fd. The defaults will stop you long before RAM does:

```
 soft nofile default:   1024            <- you hit this at connection #1025
 set per-process:       LimitNOFILE (systemd) / ulimit -n  >= conns + headroom
 system-wide:           fs.file-max,  fs.nr_open  >= fleet-per-node total
```

For 250K conns/node set `nofile` to ~300K (headroom for listeners, bus peers,
metrics scrapes, ephemeral dials). For an epoll node at 1M, set ~1.1M and raise
`fs.nr_open`. This is config, not code — but it is the *first* wall at every
tier, so it leads the bottleneck ladder in Part D.

## C.7 Ephemeral ports — why the LB→backend hop bites, not client→LB

A TCP connection is identified by the 4-tuple
`(src_ip, src_port, dst_ip, dst_port)`. A connection is possible as long as that
tuple is unique. This is why the two hops behave completely differently:

```
 CLIENT  ->  HAProxy (LB)            HAProxy (LB)  ->  GATEWAY backend
 ─────────────────────────          ──────────────────────────────────
 dst_ip:port  = LB:443  (fixed)      src_ip       = HAProxy IP   (fixed)
 src_ip       = each client (varies) dst_ip:port  = gateway:8080 (fixed)
 src_port     = client ephemeral     src_port     = HAProxy ephemeral  <-- ONLY free field
 ─────────────────────────          ──────────────────────────────────
 uniqueness from src_ip → millions   uniqueness from ONE field → ~65K cap
```

- **Client→LB does not hit the 65K limit.** Each client has a different
  `src_ip` (and its own ephemeral ports), so the tuple varies on the client
  side. Millions of clients → millions of distinct tuples. Fine.
- **LB→backend hits it hard.** HAProxy connecting to *one* gateway IP:port has a
  fixed `src_ip` and fixed `dst_ip:port`; the only varying field is HAProxy's
  ephemeral `src_port`. That caps simultaneous connections at the ephemeral
  range — and the **default `ip_local_port_range` is `32768–60999` ≈ 28,000
  ports**, not 65K. So *one HAProxy → one backend pod* maxes out around
  **~28K connections** by default.

Mitigations, in order of leverage:

1. **More backend endpoints.** Each additional gateway IP:port is a fresh
   ~28–64K budget. With K8s, more pods (each a distinct Pod IP) directly
   multiplies the ceiling — this is the natural fix and aligns with horizontal
   scaling anyway.
2. **Widen the range:** `sysctl net.ipv4.ip_local_port_range="1024 65535"` →
   ~64K per backend tuple (×2.3 over default).
3. **Multiple backend *ports* per pod** (the gateway listening on several
   ports) — each `dst_port` is a new tuple budget.
4. **Multiple HAProxy source IPs** (IP aliasing) — each `src_ip` is a new
   budget.

Plan capacity so that `conns_per_backend_pod < (port_range × source_ips ×
backend_ports)`; otherwise HAProxy starts failing to allocate source ports
under load — a failure mode that looks like "random connection refused" and is
maddening if you don't know to look here.

## C.8 conntrack — the silent table overflow

If the node's network path runs Netfilter connection tracking (most iptables /
kube-proxy-iptables setups do), **every** connection consumes a conntrack entry
(~300 bytes). The table has a hard cap:

```
 nf_conntrack_max  (default often ~256K–512K)   <- overflow => "nf_conntrack: table full,
                                                    dropping packet" => silent conn failures
 per entry: ~300 B  ->  1M conns ≈ 300 MB of conntrack RAM
```

At 1M conns set `nf_conntrack_max` above your per-node connection count with
headroom and size `nf_conntrack_buckets` (hashtable) to ~`max/4`. Better at very
large scale: take conntrack *out of the path* for the WS flows — an **IPVS** LB
in DR mode, or an **XDP/eBPF L4 load balancer** (Katran/Cilium-style), avoids
per-connection conntrack state entirely. This is the one place "XDP/eBPF" earns
its keep for this system: as *infrastructure in front of the app*, not as an
app rewrite.

## C.9 The goroutine-per-conn vs epoll-event-loop decision

The trigger is the stack math from B.2, repeated as a decision boundary:

```
 conns/node   stacks (2× grown 8 KiB)   verdict
 ──────────   ───────────────────────   ───────────────────────────────────────
 250K         ~4 GB                      goroutine model is fine (this repo's default ceiling)
 500K         ~8 GB                      borderline; watch GC + scheduler
 1M           ~16 GB                     stacks now rival the send-ring budget
 5M+          ~80 GB+                    goroutine model is uneconomical -> switch to epoll
```

The decisive property of this codebase is that **the switch is contained to the
I/O loop.** `client.go` and `ws.go` both state it, and the code structure backs
it up: the hub, the inverted index (`index.go`), the send queue + overflow
policy (`sendqueue.go`), the codec (`codec.go`), and the bus are all written
against `pushData`/`pop`/`forEach` and an opaque `[]byte` — none of them know or
care that today an fd is serviced by a dedicated goroutine. To go event-loop you
replace `serve()`'s "spawn a write pump, block in a read pump" with "register fd
with a poller; a worker-pool callback drains `q.pop(batch)` and does the
`writeFrame`." Everything above the I/O loop is unchanged. That is the payoff of
keeping the hot data structures decoupled from the concurrency model.

**On io_uring vs flush-coalescing.** The *reason* you'd reach for io_uring is to
cut syscalls — and this server's cheap syscall win is **already taken in pure
Go**: the write pump writes the 64-item batch with `WriteMessageNoFlush` and
calls `Flush()` once (C.4, Part D / D.5), so it's ~one `write()` per batch, not
per message — no cgo, no leaving the netpoller, no non-stdlib dependency. The
next pure-Go step is a `writev` gather (fold each frame's header+payload writes
into one vectored syscall too). io_uring is justified only if, after that,
syscall submission *still* dominates — which for a Go WS fan-out box it won't.
Save io_uring for the C++ HFT path that has already exhausted the cheap wins.

---

# PART D — Capacity planning & performance analysis

## D.1 Assumptions (state them or the numbers are fiction)

```
 A1  Wire format     : binary, 29 B payload + 2 B WS header = 31 B/msg on wire
 A2  Per-conn rate   : 150 deliveries/s   (from measured 45,000/s ÷ 300 conns)
 A3  Per-conn RAM    : 80 KiB all-in default | 32 KiB tuned (Part B / C.5)
 A4  Conns/node      : 250K goroutine model (MAX_CONNECTIONS default) | 1M epoll model
 A5  Ingest          : 5,000 symbols × 10 ticks/s = 50,000 ticks/s into the fleet
 A6  Topic fan-out   : avg topic has subscribers on a fraction of nodes (node_fanout)
 A7  Flush model     : coalesced (one writev per batch) for the headline NIC/CPU
                       numbers; flush-per-msg roughly ×3 the packet overhead (D.5)
```

Per-conn egress under A1+A2: `150 × 31 B = 4,650 B/s ≈ 4.5 KB/s ≈ 37 kbit/s`
(application+WS). With coalesced flushing the TCP/IP/Ethernet per-packet
overhead amortizes across ~64 ticks/segment and adds little; with flush-per-msg
each tick carries ~66 B of headers and the wire rate roughly triples to
~110 kbit/s/conn (D.5).

## D.2 The capacity table

| Target conns | Nodes (goroutine @250K) | Nodes (epoll @1M) | vCPU/node | RAM/node (80 KiB/conn) | NIC egress/node | NIC aggregate | Bus msg/s (fleet) | nofile/node |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **100K** | 1 | 1 | 4–8 | ~8 GB | ~4 Gbit/s | ~4 Gbit/s | 50K → ~0.1–2M* | 150K |
| **500K** | 2–3 | 1 | 8–16 | ~20 GB @250K | ~10 Gbit/s @250K | ~20 Gbit/s | 50K → ~0.5–5M* | 300K |
| **1M** | 4 | 1 | 16 | ~20 GB | ~10 Gbit/s | ~40 Gbit/s | 50K → ~1–10M* | 300K–1.1M |
| **5M** | 20 | 5–6 | 16–32 | ~20–32 GB | ~10–12 Gbit/s | ~200 Gbit/s | shard the bus | 300K–1.1M |
| **10M** | 40 | 10 | 32 | ~20–32 GB | ~10–12 Gbit/s | ~400 Gbit/s | partition (Kafka/NATS/N×Redis) | 1.1M |

`*` Bus msg/s is `ingest × node_fanout`: a tick must be delivered to every node
that has ≥1 subscriber for its topic. The low end assumes interest-routing
(Redis/NATS only ship a node the topics it subscribed to — see `bus.go`); the
high end assumes a hot symbol present on *every* node (`50K × N_nodes`). This
spread is why bus design, not socket-holding, is the real horizontal-scaling
problem (the very first sentence of `bus.go`).

## D.3 The arithmetic behind the table

**RAM/node.** `250,000 × 80 KiB = 20 GB` Go+kernel working set; add ~2–4 GB for
runtime, shared payload backing arrays, and per-topic history
(`HISTORY_DEPTH=1024 × distinct_topics_on_node × ~50 B` — another tunable RAM
line, analogous to the send ring), then headroom → a **32 GB node** holds 250K
comfortably. Tuned to 32 KiB/conn (smaller `SEND_QUEUE_SIZE`, shrunk RCVBUF) the
same 32 GB node holds ~**500K–700K** before RAM — at which point the *stack wall*
(B.2) and *NIC* (below) decide whether you can actually use that headroom in the
goroutine model.

**NIC/node.** `250,000 × 4.5 KB/s = 1.125 GB/s = 9 Gbit/s` egress at 150 msg/s.
A 10 GbE NIC is essentially full at the 250K RAM ceiling — RAM and NIC are
*balanced* at this feed rate, which is a healthy design point. Provision **25
GbE** per node for headroom and burst. If the feed is slower (say 10 msg/s/conn,
a casual price ticker), NIC drops to ~0.6 Gbit/s and RAM is the sole limit; if
faster, NIC is the limit and you add nodes for bandwidth, not for connections.

**NIC aggregate.** `total_conns × 4.5 KB/s`: 1M → 4.5 GB/s ≈ 40 Gbit/s; 10M →
45 GB/s ≈ **400 Gbit/s** of egress across the fleet. That number — not the
connection count — is what your network team needs to hear.

**CPU/node.** Hot-path work per delivery is: one `sendQueue` mutex + ring write
(`pushData`), amortized batch drain, one `WriteMessage`, and ~1 atomic metric op
(`metrics.go`). The expensive part is the **syscall** (D.5). With coalesced
flush, 250K conns × 150 msg/s = 37.5M deliveries/s ÷ 64/batch ≈ **586K
writev/s** → well under one core's syscall budget, leaving CPU for GC (B.4),
TLS if enabled, and the bus. ~16 vCPU/node is comfortable; GC is the swing
factor as the live set grows.

**Bus RAM.** Pub/sub itself is near-stateless, so Redis/NATS RAM is dominated by
*client output buffers* for subscriber nodes, not retention — low GBs — **as
long as resume stays node-local.** It does: `hub.go:resume` replays from
per-node `history` (`HISTORY_DEPTH`), not from the bus. So the bus never has to
retain a backlog; bus memory is `O(in-flight)`, not `O(history)`. Keep it that
way — moving resume into the bus would turn a lean pub/sub into a fat log.

## D.4 Bottleneck ladder — what breaks first at each tier, and the fix

```
 TIER        FIRST WALL              WHY                                    FIX
 ─────────   ─────────────────────   ────────────────────────────────────  ─────────────────────────────
 100K        fd ulimit + ephemeral   nofile=1024 default; HAProxy→1 pod     raise nofile; ≥4 backend
             ports (LB→backend)      caps ~28K (C.7)                         endpoints / widen port range
 ─────────   ─────────────────────   ────────────────────────────────────  ─────────────────────────────
 500K        RAM (send ring) + NIC   32 KiB ring/conn pre-alloc; 10 GbE      SEND_QUEUE_SIZE↓, RCVBUF↓
                                     fills at 250K @150 msg/s                 (C.5); 25 GbE; add a node
 ─────────   ─────────────────────   ────────────────────────────────────  ─────────────────────────────
 1M          NIC bandwidth           per-node egress saturates; flush is     writev gather (residual, C.9);
             (syscalls coalesced)    already batch-coalesced (D.5)           scale out for bandwidth
 ─────────   ─────────────────────   ────────────────────────────────────  ─────────────────────────────
 5M          bus throughput +        single Redis saturates on              shard bus by topic; value-typed
             GC mark CPU             ingest×node_fanout; 10^8+ live ptrs     registries; GOMEMLIMIT (B.4)
 ─────────   ─────────────────────   ────────────────────────────────────  ─────────────────────────────
 10M         goroutine STACK wall +  2 stacks × 10M = 40–160 GB; one         epoll event-loop (isolated to
             bus is systemic limit   broker can't fan out to 40 nodes        client.go); partition the bus
                                                                              (Kafka/NATS JetStream/N×Redis)
```

The ordering is the point: you do **not** hit RAM-for-connections first, and you
do **not** hit "Go can't hold a million sockets" — you hit **fd limits and
ephemeral ports** (config), then **send-ring RAM and NIC** (tuning + scale-out),
then **bus throughput and GC** (architecture), and only at the very top the
**goroutine stack wall** that forces the event-loop rewrite. Spend effort in
that order.

## D.5 The write pump coalesces flushes across the batch (implemented)

This sets the single-node throughput ceiling, so it's worth isolating.
`client.go:writePump` drains up to 64 items per wake (`q.pop(batch)` — one mutex
acquire and one channel wake per 64 messages: the batch amortizes the lock and
the wakeup). Each framed message is written with `conn.WriteMessageNoFlush`
(buffered, no syscall), and the pump calls `conn.Flush()` **once per drain
cycle**, so a whole batch becomes ~one `write()`:

```
 drain queue ─► WriteMessageNoFlush ×N ─► bw.Write(hdr); bw.Write(payload)   (buffered, no syscall)
             └► Flush() once ──────────► one write() for the whole batch
```

Why it matters — the naive alternative (`Flush()` per message) would make every
delivered tick its own `write()` syscall and its own TCP segment (Nagle is off,
C.4):

```
 syscall budget:  ~1 core ≈ 1M write()/s ;  16 cores ≈ 16M/s
 flush-per-msg @ 250K conns × 150 msg/s = 37.5M write()/s    ->  EXCEEDS a node's syscall budget
 coalesced (≈1 write per drained batch): 37.5M / 64 ≈ 586K/s ->  < 1 core
```

That ~64x is the difference between "syscalls eat the box" and "syscalls are
free." Coalescing also lets TSO/GSO (C.2) segment one large buffer instead of
dribbling 64 tiny packets, so D.1's per-packet overhead amortizes. The whole
change lives in the I/O loop already singled out for the epoll transition; the
next refinement is a true `writev`/`[]iovec` gather to fold the per-frame
`bw.Write` pairs into one vectored syscall as well.

---

## Key takeaways

1. **Serialization: the real win is ~2.0x bytes, not 3x** — because the JSON
   path already uses 1-char tags (`protocol.go`). The binary codec's larger,
   durable payoff is **zero-alloc encode + encode-once/reference-N fan-out**
   (`codec.go`, `hub.go:dispatch`), which keeps the allocator out of the
   45K-deliveries/s path. The gateway never decodes ticks, so zero-deserialize
   formats (SBE/FlatBuffers) buy it almost nothing; reach for them only if a
   latency-critical *decode* lands on a hot core.
2. **Money is `int64` fixed-point** for exactness, cross-language determinism,
   and cheaper encode — float only at the glass (`Tick.Price()`).
3. **The 32 KiB send ring is pre-allocated per connection** (`sendqueue.go`)
   and is the largest single RAM line — 32 GB at 1M conns. `SEND_QUEUE_SIZE` is
   the most powerful RAM knob you have.
4. **The memory wall is goroutine stacks** (2/conn × millions = 40–160 GB at
   10M), not socket-holding. The architecture isolates the epoll switch to the
   I/O loop in `client.go`/`ws.go`; everything above it is untouched.
5. **Go GC scales with live *pointers*, not objects.** Sharding parallelizes
   locks but not marking; value-typed registries + `GOMEMLIMIT` are the durable
   fixes when mark CPU bites.
6. **Don't compress** high-frequency small ticks: `permessage-deflate`'s 32 KiB
   per-conn window is 32 GB at 1M conns, and 29-byte frames don't compress.
   Batch instead.
7. **epoll is already automatic** (netpoller). The knobs that matter for *this*
   server are **SO_RCVBUF (shrink it — the hidden 100+ GB), fd limits,
   ephemeral ports on the LB→backend hop (~28K default!), conntrack, RSS/IRQ,
   NUMA, and SO_REUSEPORT for reconnect storms.** DPDK and io_uring are HFT-path
   overkill here.
8. **Ephemeral ports bite LB→backend, not client→LB** — because only HAProxy's
   source port varies on that tuple. Mitigate with more backend endpoints /
   ports / source IPs and a widened `ip_local_port_range`.
9. **Bottleneck order: fd/ports → ring-RAM/NIC → bus/GC → stack wall.** Plan and
   spend in that order; the bus (`bus.go`), not the sockets, is the real
   horizontal-scaling problem at the top tiers.
10. **Throughput win (implemented): coalesced flush.** The write pump writes the
    whole drained 64-item batch with `WriteMessageNoFlush` and calls `Flush()`
    once (`client.go`, `ws.go`), turning ~64 `write()`s into one and letting
    TSO/GSO work. The remaining refinement is a true `writev` gather — and only
    *then* would io_uring be worth considering.
