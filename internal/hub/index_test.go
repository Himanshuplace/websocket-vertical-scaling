package hub

import "testing"

func TestIndexFirstAndLastTransitions(t *testing.T) {
	idx := newSubIndex(16)
	c1, c2 := &Client{}, &Client{}

	if first := idx.add("INFY", c1); !first {
		t.Fatal("first subscriber must report first=true (triggers bus SUBSCRIBE)")
	}
	if first := idx.add("INFY", c2); first {
		t.Fatal("second subscriber must report first=false")
	}
	if idx.count("INFY") != 2 {
		t.Fatalf("count=%d want 2", idx.count("INFY"))
	}

	if last := idx.remove("INFY", c1); last {
		t.Fatal("removing one of two must report last=false")
	}
	if last := idx.remove("INFY", c2); !last {
		t.Fatal("removing the last subscriber must report last=true (triggers bus UNSUBSCRIBE)")
	}
	if idx.count("INFY") != 0 {
		t.Fatal("topic should be gone")
	}
}

func TestIndexForEachVisitsSubscribers(t *testing.T) {
	idx := newSubIndex(16)
	clients := []*Client{{}, {}, {}}
	for _, c := range clients {
		idx.add("TCS", c)
	}
	seen := map[*Client]bool{}
	n := idx.forEach("TCS", func(c *Client) { seen[c] = true })
	if n != 3 || len(seen) != 3 {
		t.Fatalf("forEach visited %d (seen %d), want 3", n, len(seen))
	}
	// A topic with no subscribers fans out to nobody (the key optimization).
	if got := idx.forEach("NONEXISTENT", func(*Client) { t.Fatal("should not be called") }); got != 0 {
		t.Fatalf("empty topic forEach=%d want 0", got)
	}
}
