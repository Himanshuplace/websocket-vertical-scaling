package server

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"log/slog"

	"github.com/hchavda/wsfanout/internal/bus"
	"github.com/hchavda/wsfanout/internal/config"
	"github.com/hchavda/wsfanout/internal/hub"
	"github.com/hchavda/wsfanout/internal/metrics"
	"github.com/hchavda/wsfanout/internal/protocol"
	"github.com/hchavda/wsfanout/internal/ws"
)

func testConfig() *config.Config {
	return &config.Config{
		NodeID:           "test-node",
		PingInterval:     time.Second,
		ReadTimeout:      5 * time.Second,
		WriteTimeout:     5 * time.Second,
		MaxMessageSize:   1 << 20,
		HandshakeTO:      5 * time.Second,
		SendQueueSize:    1024,
		DropPolicy:       "drop_oldest", // lossless-ish for a deterministic test
		HubShards:        16,
		IndexShards:      16,
		HistoryDepth:     128,
		BusKind:          "local",
		WireFormat:       "json",
		DrainTimeout:     2 * time.Second,
		GoAwayJitter:     time.Second,
		MaxConnections:   1000,
		MaxTopicsPerConn: 100,
	}
}

type frame struct {
	mt   ws.MessageType
	data []byte
}

// TestEndToEndSubscribeAndReceive proves the whole pipeline: handshake -> auth
// (disabled) -> hub registration -> subscribe -> bus publish -> dispatch ->
// fan-out -> client receive, with correct sequence numbers and ordering.
func TestEndToEndSubscribeAndReceive(t *testing.T) {
	cfg := testConfig()
	logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))

	b, err := bus.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	m := metrics.New()
	h := hub.New(cfg, b, m, logger)
	h.Run()
	s := New(cfg, h, b, m, logger)

	ts := httptest.NewServer(http.HandlerFunc(s.handleWS))
	t.Cleanup(func() {
		ts.Close()
		h.Stop()
		_ = b.Close()
	})

	conn, err := ws.Dial(strings.Replace(ts.URL, "http", "ws", 1)+"/ws",
		ws.DialOptions{ReadTimeout: 10 * time.Second, WriteTimeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.CloseNow()

	msgs := make(chan frame, 256)
	go func() {
		for {
			mt, data, err := conn.ReadMessage()
			if err != nil {
				close(msgs)
				return
			}
			msgs <- frame{mt, append([]byte(nil), data...)}
		}
	}()

	// 1) welcome
	waitForOp(t, msgs, protocol.OpWelcome)

	// 2) subscribe and wait for ack
	sub, _ := json.Marshal(protocol.ClientMessage{Op: protocol.OpSubscribe, Topics: []string{"INFY"}, ReqID: "r1"})
	if err := conn.WriteMessage(ws.TextMessage, sub); err != nil {
		t.Fatal(err)
	}
	waitForOp(t, msgs, protocol.OpAck)

	// 3) publish three ordered ticks on the bus (as a publisher would)
	for seq := uint64(1); seq <= 3; seq++ {
		tk := protocol.Tick{Symbol: "INFY", Seq: seq, PriceE4: int64(seq) * 10_000, TsNanos: time.Now().UnixNano()}
		payload, _ := protocol.EncodeTick(protocol.WireJSON, tk)
		_ = b.Publish(context.Background(), bus.Message{Topic: "INFY", Seq: seq, TsNanos: tk.TsNanos, Payload: payload})
	}

	// 4) receive the three ticks in order
	var lastSeq uint64
	got := 0
	deadline := time.After(5 * time.Second)
	for got < 3 {
		select {
		case f, ok := <-msgs:
			if !ok {
				t.Fatal("connection closed early")
			}
			if isControl(f.data) {
				continue
			}
			var tk protocol.Tick
			if err := json.Unmarshal(f.data, &tk); err != nil || tk.Symbol != "INFY" {
				continue
			}
			if tk.Seq != lastSeq+1 {
				t.Fatalf("out-of-order: got seq %d after %d", tk.Seq, lastSeq)
			}
			lastSeq = tk.Seq
			got++
		case <-deadline:
			t.Fatalf("timed out after receiving %d/3 ticks", got)
		}
	}

	// 5) resume: a client that claims cursor 1 should get 2 and 3 replayed.
	res, _ := json.Marshal(protocol.ClientMessage{Op: protocol.OpResume, Cursor: map[string]uint64{"INFY": 1}, ReqID: "r2"})
	if err := conn.WriteMessage(ws.TextMessage, res); err != nil {
		t.Fatal(err)
	}
	replayed := 0
	deadline = time.After(5 * time.Second)
	for replayed < 2 {
		select {
		case f, ok := <-msgs:
			if !ok {
				t.Fatal("closed during resume")
			}
			if isControl(f.data) {
				continue
			}
			var tk protocol.Tick
			if err := json.Unmarshal(f.data, &tk); err == nil && tk.Symbol == "INFY" && tk.Seq >= 2 {
				replayed++
			}
		case <-deadline:
			t.Fatalf("resume replay timed out (%d/2)", replayed)
		}
	}
}

func waitForOp(t *testing.T, msgs <-chan frame, op string) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case f, ok := <-msgs:
			if !ok {
				t.Fatalf("connection closed waiting for op=%s", op)
			}
			var sm protocol.ServerMessage
			if err := json.Unmarshal(f.data, &sm); err == nil && sm.Op == op {
				return
			}
		case <-deadline:
			t.Fatalf("timed out waiting for op=%s", op)
		}
	}
}

func isControl(b []byte) bool {
	var probe struct {
		Op string `json:"op"`
	}
	return json.Unmarshal(b, &probe) == nil && probe.Op != ""
}
