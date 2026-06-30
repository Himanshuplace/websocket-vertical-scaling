package hub

import (
	"hash/maphash"
	"sync"

	"github.com/hchavda/wsfanout/internal/ws"
)

// history keeps the last N data frames PER TOPIC so a reconnecting client can
// replay exactly the messages it missed (seq-based gap recovery) instead of
// cold-starting from a full snapshot. This is what turns a server crash from a
// "every client must re-download the world" event into a "every client replays
// a few hundred bytes" event — the difference between a thundering-herd outage
// and a non-event. See docs/05-backpressure-resilience.md.
//
// Tradeoff: memory. Cost ~= topics * depth * avg_frame_size. With 5,000 topics,
// depth 1,024, and 32-byte binary ticks that is ~160 MB — bounded and tunable
// via HISTORY_DEPTH. JSON ticks roughly triple it. If you need deeper or
// cross-node replay, move history to a dedicated log (Kafka/Redis Streams) and
// have the gateway query it; the interface here stays the same.
type history struct {
	depth  int
	shards []historyShard
	mask   uint64
	seed   maphash.Seed
}

type historyShard struct {
	mu sync.Mutex
	m  map[string]*topicHistory
}

type histItem struct {
	seq  uint64
	mt   ws.MessageType
	data []byte
}

// topicHistory is a fixed-size ring of the most recent frames for one topic.
type topicHistory struct {
	ring  []histItem
	head  int // index of oldest
	count int
	high  uint64 // highest seq seen (== latest, monotonic per topic)
}

func newHistory(shardCount, depth int) *history {
	if depth < 1 {
		depth = 1
	}
	h := &history{
		depth:  depth,
		shards: make([]historyShard, shardCount),
		mask:   uint64(shardCount - 1),
		seed:   maphash.MakeSeed(),
	}
	for i := range h.shards {
		h.shards[i].m = make(map[string]*topicHistory)
	}
	return h
}

func (h *history) shardFor(topic string) *historyShard {
	x := maphash.String(h.seed, topic)
	return &h.shards[x&h.mask]
}

// append records a frame for a topic. Called on the dispatch hot path.
func (h *history) append(topic string, seq uint64, mt ws.MessageType, data []byte) {
	s := h.shardFor(topic)
	s.mu.Lock()
	th := s.m[topic]
	if th == nil {
		th = &topicHistory{ring: make([]histItem, h.depth)}
		s.m[topic] = th
	}
	if th.count == len(th.ring) {
		th.head = (th.head + 1) % len(th.ring) // overwrite oldest
		th.count--
	}
	th.ring[(th.head+th.count)%len(th.ring)] = histItem{seq: seq, mt: mt, data: data}
	th.count++
	if seq > th.high {
		th.high = seq
	}
	s.mu.Unlock()
}

// since returns the frames for topic with seq > cursor, in order.
//
//	ok == false  -> the gap cannot be served (the cursor is older than our
//	                oldest retained frame, or we have no history): the client
//	                must re-snapshot. high is the current high-water seq.
//	ok == true   -> items holds the missed frames (possibly empty if the client
//	                was already up to date).
func (h *history) since(topic string, cursor uint64) (items []histItem, high uint64, ok bool) {
	s := h.shardFor(topic)
	s.mu.Lock()
	defer s.mu.Unlock()
	th := s.m[topic]
	if th == nil || th.count == 0 {
		return nil, 0, false
	}
	high = th.high
	if cursor >= high {
		return nil, high, true // already current
	}
	oldest := th.ring[th.head].seq
	if cursor+1 < oldest {
		// There is a hole between what the client has and what we retain.
		return nil, high, false
	}
	for i := 0; i < th.count; i++ {
		it := th.ring[(th.head+i)%len(th.ring)]
		if it.seq > cursor {
			items = append(items, it)
		}
	}
	return items, high, true
}
