module github.com/hchavda/wsfanout

go 1.26

// NOTE: The default build (`go build ./...`) uses ONLY the Go standard library.
// This is deliberate: the WebSocket framing, JWT verification, Prometheus metrics,
// and the local/TCP-mesh message buses are all hand-rolled so the system is
// auditable from first principles and verifiable offline.
//
// Production message brokers are drop-in upgrades behind build tags:
//
//   Redis Pub/Sub : go get github.com/redis/go-redis/v9   && go build -tags redis ./...
//   NATS          : go get github.com/nats-io/nats.go      && go build -tags nats  ./...
//
// See docs/03-broadcast-bus.md for the full comparison and when to pick which.
