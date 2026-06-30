package hub

import (
	"hash/maphash"
	"sync"
)

// subIndex is an INVERTED INDEX from topic -> set of subscribed clients.
//
// This is the single most important data structure for broadcast efficiency.
// The naive approach — "for every connected client, check if it wants this
// topic" — is O(total_connections) per message. With 1,000,000 clients and a
// message for a topic only 500 of them care about, that is 1,000,000 useless
// checks per tick. The inverted index makes fan-out O(subscribers_of_topic):
// we go straight to the 500.
//
// Complexity:
//
//	subscribe / unsubscribe : O(1) average (two hash-map ops)
//	fan-out for one message : O(subscribers of that topic)
//	memory                  : O(total subscription pairs)
//
// Contention: the index is sharded by topic hash. Two messages for different
// topics that land in different shards fan out fully in parallel. Subscribe to
// topic A never blocks fan-out of topic B unless they collide in the same
// shard. We keep many shards (default 256) so collisions are rare.
type subIndex struct {
	shards []indexShard
	mask   uint64
	seed   maphash.Seed
}

type indexShard struct {
	mu sync.RWMutex
	m  map[string]map[*Client]struct{}
}

func newSubIndex(shardCount int) *subIndex {
	idx := &subIndex{
		shards: make([]indexShard, shardCount),
		mask:   uint64(shardCount - 1),
		seed:   maphash.MakeSeed(),
	}
	for i := range idx.shards {
		idx.shards[i].m = make(map[string]map[*Client]struct{})
	}
	return idx
}

func (idx *subIndex) shardFor(topic string) *indexShard {
	h := maphash.String(idx.seed, topic)
	return &idx.shards[h&idx.mask]
}

// add inserts c as a subscriber of topic. It returns true if this was the FIRST
// subscriber for the topic on this node — the signal to SUBSCRIBE on the bus.
func (idx *subIndex) add(topic string, c *Client) (first bool) {
	s := idx.shardFor(topic)
	s.mu.Lock()
	defer s.mu.Unlock()
	set := s.m[topic]
	if set == nil {
		set = make(map[*Client]struct{}, 8)
		s.m[topic] = set
		first = true
	}
	set[c] = struct{}{}
	return first
}

// remove deletes c from topic. It returns true if this was the LAST subscriber
// for the topic on this node — the signal to UNSUBSCRIBE on the bus.
func (idx *subIndex) remove(topic string, c *Client) (last bool) {
	s := idx.shardFor(topic)
	s.mu.Lock()
	defer s.mu.Unlock()
	set := s.m[topic]
	if set == nil {
		return false
	}
	if _, ok := set[c]; !ok {
		return false
	}
	delete(set, c)
	if len(set) == 0 {
		delete(s.m, topic)
		return true
	}
	return false
}

// forEach calls fn for every subscriber of topic. fn MUST be cheap and
// non-blocking (it runs under the shard's read lock) — in practice it just
// enqueues into the client's send queue, which never blocks. Multiple
// goroutines may forEach different topics concurrently.
func (idx *subIndex) forEach(topic string, fn func(*Client)) int {
	s := idx.shardFor(topic)
	s.mu.RLock()
	defer s.mu.RUnlock()
	set := s.m[topic]
	for c := range set {
		fn(c)
	}
	return len(set)
}

// count returns the number of subscribers for a topic.
func (idx *subIndex) count(topic string) int {
	s := idx.shardFor(topic)
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.m[topic])
}

// topicCount returns the number of distinct topics with >=1 subscriber. Used
// for the ws_topics_active gauge; O(shards) maps walked, called on a slow timer.
func (idx *subIndex) topicCount() int {
	n := 0
	for i := range idx.shards {
		idx.shards[i].mu.RLock()
		n += len(idx.shards[i].m)
		idx.shards[i].mu.RUnlock()
	}
	return n
}
