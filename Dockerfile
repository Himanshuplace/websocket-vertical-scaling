# syntax=docker/dockerfile:1
#
# Multi-stage build. The DEFAULT image is pure standard library (BUS_KIND local
# or mesh) and needs no module downloads. To bake in a production broker:
#
#   docker build --build-arg BUILD_TAGS=redis -t wsfanout:redis .
#   docker build --build-arg BUILD_TAGS=nats  -t wsfanout:nats  .
#
# The same image contains both the gateway (default entrypoint) and the
# publisher (override the command).

FROM golang:1.26-alpine AS build
WORKDIR /src

# Copy the whole module first so an optional `go get` (for tagged builds) and the
# build see a consistent go.mod/go.sum.
COPY . .

ARG BUILD_TAGS=""
RUN set -eux; \
    if echo "$BUILD_TAGS" | grep -q redis; then go get github.com/redis/go-redis/v9@latest; fi; \
    if echo "$BUILD_TAGS" | grep -q nats;  then go get github.com/nats-io/nats.go@latest;  fi

RUN set -eux; \
    CGO_ENABLED=0 go build -tags "$BUILD_TAGS" -trimpath -ldflags="-s -w" -o /out/gateway   ./cmd/gateway; \
    CGO_ENABLED=0 go build -tags "$BUILD_TAGS" -trimpath -ldflags="-s -w" -o /out/publisher ./cmd/publisher

# Distroless static + nonroot: no shell, no package manager, minimal CVE surface.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/gateway   /usr/local/bin/gateway
COPY --from=build /out/publisher /usr/local/bin/publisher
USER nonroot:nonroot

# 8080 = public WebSocket, 9090 = admin (health/metrics), 7000 = mesh bus.
EXPOSE 8080 9090 7000
ENTRYPOINT ["/usr/local/bin/gateway"]
