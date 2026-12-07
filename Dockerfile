# syntax=docker/dockerfile:1

FROM golang:1.26.0-alpine AS build

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY api ./api
COPY cmd ./cmd
COPY internal ./internal

RUN CGO_ENABLED=0 go build -trimpath -o /out/repl ./cmd/repl \
    && CGO_ENABLED=0 go build -trimpath -o /out/kv-engine ./cmd/kv-engine \
    && CGO_ENABLED=0 go build -trimpath -o /out/kvctl ./cmd/kvctl \
    && CGO_ENABLED=0 go build -trimpath -o /out/clusterstat ./cmd/clusterstat \
    && CGO_ENABLED=0 go build -trimpath -o /out/grpc-proxy ./cmd/grpc-proxy

FROM alpine:3.22 AS runtime-base

RUN addgroup -S app && adduser -S -G app app \
    && mkdir -p /var/log/distributed-kv /var/lib/repl \
    && chown app:app /var/log/distributed-kv /var/lib/repl

COPY --from=build /out/repl /usr/local/bin/repl
COPY --from=build /out/kv-engine /usr/local/bin/kv-engine
COPY --from=build /out/kvctl /usr/local/bin/kvctl
COPY --from=build /out/clusterstat /usr/local/bin/clusterstat
COPY --from=build /out/grpc-proxy /usr/local/bin/grpc-proxy

USER app

EXPOSE 7001 8001 8080

STOPSIGNAL SIGTERM

FROM runtime-base AS node

ENTRYPOINT ["/usr/local/bin/repl"]

FROM runtime-base AS clusterstat

ENTRYPOINT ["/usr/local/bin/clusterstat"]

FROM runtime-base AS grpc-proxy

EXPOSE 9000

ENTRYPOINT ["/usr/local/bin/grpc-proxy"]
