// Package marketdata produces the data-plane feed: it assigns per-symbol
// sequence numbers and (for demos/tests) simulates a market.
//
// The Sequencer is the single most important correctness primitive in the whole
// system. Every message for a symbol gets a strictly increasing seq assigned at
// the point of ingest. That one number gives us, for free, all of:
//
//   - ordering    : clients sort/assert on seq per symbol,
//   - gap detection: client sees seq jump => it missed messages,
//   - dedup       : client ignores any seq <= the last it processed,
//   - resume      : client asks "give me > my last seq" after a reconnect.
//
// CRITICAL: per-symbol order is only guaranteed if a given symbol is sequenced
// by exactly ONE writer. With a single publisher that is automatic. With
// multiple publishers you MUST partition symbols across them (symbol -> owner
// via consistent hashing) so no two processes ever assign seq to the same
// symbol. See docs/04-subscriptions-ordering-delivery.md.
package marketdata

import (
	"sync"
	"sync/atomic"
)

// Sequencer hands out monotonic per-symbol sequence numbers. After a symbol's
// counter exists, Next is a single lock-free atomic add.
type Sequencer struct {
	mu sync.RWMutex
	m  map[string]*atomic.Uint64
}

// NewSequencer creates an empty sequencer.
func NewSequencer() *Sequencer {
	return &Sequencer{m: make(map[string]*atomic.Uint64)}
}

// Next returns the next sequence number for symbol (starting at 1).
func (s *Sequencer) Next(symbol string) uint64 {
	s.mu.RLock()
	c := s.m[symbol]
	s.mu.RUnlock()
	if c == nil {
		s.mu.Lock()
		if c = s.m[symbol]; c == nil {
			c = &atomic.Uint64{}
			s.m[symbol] = c
		}
		s.mu.Unlock()
	}
	return c.Add(1)
}
