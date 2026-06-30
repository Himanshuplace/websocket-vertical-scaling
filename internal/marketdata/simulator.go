package marketdata

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/hchavda/wsfanout/internal/bus"
	"github.com/hchavda/wsfanout/internal/protocol"
)

// Simulator generates a synthetic market: each symbol does a random walk and
// emits ticks at a fixed rate. It exists so the system is a runnable, end-to-end
// demo with no external feed. In production you replace this with an adapter
// that reads your real exchange feed and calls the same Publish path.
type Simulator struct {
	bus     bus.Bus
	symbols []string
	rate    int // ticks per symbol per second
	wire    protocol.WireFormat
	seq     *Sequencer
	log     *slog.Logger
}

// NewSimulator builds a simulator publishing onto b.
func NewSimulator(b bus.Bus, symbols []string, ratePerSymbol int, wire protocol.WireFormat, log *slog.Logger) *Simulator {
	if ratePerSymbol < 1 {
		ratePerSymbol = 1
	}
	return &Simulator{
		bus:     b,
		symbols: symbols,
		rate:    ratePerSymbol,
		wire:    wire,
		seq:     NewSequencer(),
		log:     log,
	}
}

// Run blocks, emitting ticks until ctx is cancelled. One goroutine per symbol
// keeps per-symbol pacing simple and independent; for thousands of symbols you
// would batch symbols per goroutine, but the publish path is identical.
func (s *Simulator) Run(ctx context.Context) {
	interval := time.Second / time.Duration(s.rate)
	var wg sync.WaitGroup
	for _, sym := range s.symbols {
		wg.Add(1)
		go func(symbol string) {
			defer wg.Done()
			s.runSymbol(ctx, symbol, interval)
		}(sym)
	}
	s.log.Info("simulator running", "symbols", len(s.symbols), "rate_per_symbol", s.rate)
	wg.Wait()
}

func (s *Simulator) runSymbol(ctx context.Context, symbol string, interval time.Duration) {
	// Deterministic-ish starting price derived from the symbol so each run is
	// recognizable without needing a seeded RNG.
	price := 100.0 + float64(len(symbol)*7%50)
	t := time.NewTicker(interval)
	defer t.Stop()
	scratch := make([]byte, 0, 64)

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			// Random walk with a tiny mean-reverting pull toward 100.
			price += (rand.Float64() - 0.5) * 0.2
			price += (100 - price) * 0.001
			if price < 1 {
				price = 1
			}
			tick := protocol.Tick{
				Symbol:  symbol,
				Seq:     s.seq.Next(symbol),
				PriceE4: int64(price * 10_000),
				TsNanos: time.Now().UnixNano(),
			}
			payload, err := s.encode(scratch, tick)
			if err != nil {
				continue
			}
			_ = s.bus.Publish(ctx, bus.Message{
				Topic:   symbol,
				Seq:     tick.Seq,
				TsNanos: tick.TsNanos,
				Payload: payload,
			})
		}
	}
}

// encode serializes a tick. For binary we reuse a scratch buffer where possible
// to keep allocations low; we still return a fresh slice because the bus may
// hold the payload past this call.
func (s *Simulator) encode(scratch []byte, t protocol.Tick) ([]byte, error) {
	if s.wire == protocol.WireBinary {
		n := protocol.BinarySize(t)
		if cap(scratch) < n {
			scratch = make([]byte, n)
		}
		buf := make([]byte, n)
		if _, err := protocol.EncodeTickBinary(buf, t); err != nil {
			return nil, err
		}
		return buf, nil
	}
	return protocol.EncodeTick(protocol.WireJSON, t)
}
