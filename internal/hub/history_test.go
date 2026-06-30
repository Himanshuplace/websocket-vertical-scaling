package hub

import (
	"testing"

	"github.com/hchavda/wsfanout/internal/ws"
)

func TestHistoryResumeAndGapDetection(t *testing.T) {
	h := newHistory(16, 3) // retain last 3 per topic
	for seq := uint64(1); seq <= 5; seq++ {
		h.append("INFY", seq, ws.BinaryMessage, []byte{byte(seq)})
	}
	// With depth 3 we retain seq 3,4,5.

	// A client at cursor 3 missed 4,5 — fully recoverable.
	items, high, ok := h.since("INFY", 3)
	if !ok || high != 5 || len(items) != 2 || items[0].seq != 4 || items[1].seq != 5 {
		t.Fatalf("resume from 3: ok=%v high=%d items=%v", ok, high, items)
	}

	// A client already current.
	items, _, ok = h.since("INFY", 5)
	if !ok || len(items) != 0 {
		t.Fatalf("resume from current should be empty+ok, got ok=%v items=%v", ok, items)
	}

	// A client at cursor 0 fell too far behind (oldest retained is 3): the gap is
	// unrecoverable and the client must re-snapshot.
	if _, _, ok := h.since("INFY", 0); ok {
		t.Fatal("resume from evicted cursor must be unrecoverable (ok=false)")
	}

	// Unknown topic => unrecoverable.
	if _, _, ok := h.since("UNKNOWN", 0); ok {
		t.Fatal("unknown topic must be unrecoverable")
	}
}
