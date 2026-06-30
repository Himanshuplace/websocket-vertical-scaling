package hub

import (
	"testing"

	"github.com/hchavda/wsfanout/internal/metrics"
	"github.com/hchavda/wsfanout/internal/ws"
)

func drain(q *sendQueue) []outItem {
	batch := make([]outItem, 64)
	var out []outItem
	for {
		n, _ := q.pop(batch)
		if n == 0 {
			break
		}
		out = append(out, batch[:n]...)
	}
	return out
}

func TestConflateKeepsLatestPerTopic(t *testing.T) {
	q := newSendQueue(8, PolicyConflate, metrics.New())
	q.pushData("INFY", ws.BinaryMessage, []byte("old"))
	q.pushData("INFY", ws.BinaryMessage, []byte("new")) // collapses onto INFY
	q.pushData("TCS", ws.BinaryMessage, []byte("tcs"))

	got := drain(q)
	if len(got) != 2 {
		t.Fatalf("want 2 items after conflation, got %d", len(got))
	}
	if string(got[0].data) != "new" {
		t.Fatalf("INFY should be the latest value, got %q", got[0].data)
	}
	if string(got[1].data) != "tcs" {
		t.Fatalf("TCS value wrong: %q", got[1].data)
	}
}

func TestDropOldestRing(t *testing.T) {
	q := newSendQueue(2, PolicyDropOldest, metrics.New())
	q.pushData("A", ws.BinaryMessage, []byte("1"))
	q.pushData("A", ws.BinaryMessage, []byte("2"))
	q.pushData("A", ws.BinaryMessage, []byte("3")) // evicts "1"

	got := drain(q)
	if len(got) != 2 || string(got[0].data) != "2" || string(got[1].data) != "3" {
		t.Fatalf("ring eviction wrong: %v", itemsToStrings(got))
	}
}

func TestDisconnectPolicyMarksDead(t *testing.T) {
	q := newSendQueue(2, PolicyDisconnect, metrics.New())
	q.pushData("A", ws.BinaryMessage, []byte("1"))
	q.pushData("A", ws.BinaryMessage, []byte("2"))
	q.pushData("A", ws.BinaryMessage, []byte("3")) // overflow on a lossless feed

	batch := make([]outItem, 4)
	if _, dead := q.pop(batch); !dead {
		t.Fatal("expected queue to be marked dead after overflow")
	}
}

func TestControlFramesHavePriority(t *testing.T) {
	q := newSendQueue(8, PolicyConflate, metrics.New())
	q.pushData("INFY", ws.BinaryMessage, []byte("data"))
	q.pushControl([]byte(`{"op":"ack"}`))

	got := drain(q)
	if len(got) != 2 {
		t.Fatalf("want 2 items, got %d", len(got))
	}
	if got[0].mt != ws.TextMessage || string(got[0].data) != `{"op":"ack"}` {
		t.Fatalf("control frame should be drained first, got %q", got[0].data)
	}
}

func itemsToStrings(items []outItem) []string {
	out := make([]string, len(items))
	for i, it := range items {
		out[i] = string(it.data)
	}
	return out
}
