// Command loadgen is a WebSocket load generator and correctness checker. It
// opens N client connections (using our own ws.Dial), subscribes them to a set
// of symbols, and measures:
//
//   - throughput (messages/sec received across all connections),
//   - end-to-end latency (publish timestamp in the tick vs. receive time),
//   - ordering violations (per-symbol seq gaps and duplicates).
//
// It is both a load tool and a live assertion that the gateway preserves
// per-symbol ordering and low latency under fan-out.
//
// Example:
//
//	go run ./cmd/loadgen -url ws://127.0.0.1:8080/ws -conns 2000 \
//	   -symbols RELIANCE,INFY,TCS -wire json -duration 30s
package main

import (
	"context"
	"encoding/json"
	"flag"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"log/slog"

	"github.com/hchavda/wsfanout/internal/protocol"
	"github.com/hchavda/wsfanout/internal/ws"
)

type stats struct {
	connected atomic.Int64
	msgs      atomic.Uint64
	bytes     atomic.Uint64
	latSumNs  atomic.Uint64
	latMaxNs  atomic.Uint64
	gaps      atomic.Uint64
	dups      atomic.Uint64
	dialErrs  atomic.Uint64
}

func main() {
	var (
		url      = flag.String("url", "ws://127.0.0.1:8080/ws", "gateway WebSocket URL")
		conns    = flag.Int("conns", 1000, "number of concurrent connections")
		symCSV   = flag.String("symbols", "RELIANCE,INFY,TCS", "comma-separated symbols to subscribe")
		wireStr  = flag.String("wire", "json", "wire format the gateway uses: json|binary")
		duration = flag.Duration("duration", 30*time.Second, "test duration")
		rampup   = flag.Duration("rampup", 5*time.Second, "spread connection setup over this window")
		token    = flag.String("token", "", "optional bearer token (if gateway auth is on)")
	)
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	wire, err := protocol.ParseWireFormat(*wireStr)
	if err != nil {
		log.Error("bad -wire", "err", err)
		os.Exit(1)
	}
	symbols := strings.Split(*symCSV, ",")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *duration)
	defer cancel()

	var st stats
	go reporter(ctx, &st)

	var wg sync.WaitGroup
	gap := time.Duration(0)
	if *conns > 0 {
		gap = *rampup / time.Duration(*conns)
	}
	for i := 0; i < *conns; i++ {
		select {
		case <-ctx.Done():
		case <-time.After(gap):
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			runClient(ctx, *url, *token, symbols, wire, &st)
		}()
	}
	wg.Wait()

	total := st.msgs.Load()
	avg := time.Duration(0)
	if total > 0 {
		avg = time.Duration(st.latSumNs.Load() / total)
	}
	log.Info("DONE",
		"messages", total,
		"avg_latency", avg.String(),
		"max_latency", time.Duration(st.latMaxNs.Load()).String(),
		"gaps", st.gaps.Load(),
		"dups", st.dups.Load(),
		"dial_errors", st.dialErrs.Load(),
	)
}

func runClient(ctx context.Context, url, token string, symbols []string, wire protocol.WireFormat, st *stats) {
	opts := ws.DialOptions{ReadTimeout: 90 * time.Second, WriteTimeout: 10 * time.Second}
	if token != "" {
		opts.Header = map[string][]string{"Authorization": {"Bearer " + token}}
	}
	conn, err := ws.Dial(url, opts)
	if err != nil {
		st.dialErrs.Add(1)
		return
	}
	defer conn.CloseNow()
	st.connected.Add(1)
	defer st.connected.Add(-1)

	sub, _ := json.Marshal(protocol.ClientMessage{Op: protocol.OpSubscribe, Topics: symbols, ReqID: "1"})
	if err := conn.WriteMessage(ws.TextMessage, sub); err != nil {
		return
	}

	lastSeq := make(map[string]uint64, len(symbols))
	go func() { <-ctx.Done(); _ = conn.CloseNow() }()

	for {
		mt, data, err := conn.ReadMessage()
		if err != nil {
			return
		}
		st.msgs.Add(1)
		st.bytes.Add(uint64(len(data)))

		var t protocol.Tick
		switch {
		case mt == ws.BinaryMessage:
			t, err = protocol.DecodeTickBinary(data)
			if err != nil {
				continue
			}
		default: // text: could be a control frame or a JSON tick
			if isControl(data) {
				continue
			}
			if err := json.Unmarshal(data, &t); err != nil || t.Symbol == "" {
				continue
			}
		}

		recordLatency(st, t.TsNanos)
		checkOrder(st, lastSeq, t)
	}
}

func recordLatency(st *stats, tsNanos int64) {
	if tsNanos <= 0 {
		return
	}
	lat := time.Now().UnixNano() - tsNanos
	if lat < 0 {
		return
	}
	st.latSumNs.Add(uint64(lat))
	for {
		old := st.latMaxNs.Load()
		if uint64(lat) <= old || st.latMaxNs.CompareAndSwap(old, uint64(lat)) {
			break
		}
	}
}

func checkOrder(st *stats, last map[string]uint64, t protocol.Tick) {
	prev := last[t.Symbol]
	switch {
	case prev == 0:
		// first message for this symbol; establish baseline
	case t.Seq <= prev:
		st.dups.Add(1)
		return
	case t.Seq != prev+1:
		st.gaps.Add(1) // a jump means we missed messages (or conflation dropped some)
	}
	last[t.Symbol] = t.Seq
}

func isControl(b []byte) bool {
	var probe struct {
		Op string `json:"op"`
	}
	return json.Unmarshal(b, &probe) == nil && probe.Op != ""
}

func reporter(ctx context.Context, st *stats) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	var lastMsgs uint64
	log := slog.Default()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			cur := st.msgs.Load()
			rate := cur - lastMsgs
			lastMsgs = cur
			avg := time.Duration(0)
			if cur > 0 {
				avg = time.Duration(st.latSumNs.Load() / cur)
			}
			log.Info("loadgen",
				"conns", st.connected.Load(),
				"msgs_per_s", rate,
				"avg_latency", avg.Round(time.Microsecond).String(),
				"gaps", st.gaps.Load(),
				"dups", st.dups.Load(),
			)
		}
	}
}
