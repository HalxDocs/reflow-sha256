# syntax=docker/dockerfile:1

# --- build ---------------------------------------------------------------------
FROM golang:1.26-alpine AS build

WORKDIR /src

# Build deps cache.
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/root/.cache/go-build \
    --mount=type=cache,target=/go/pkg/mod \
    go mod download

COPY . .

ARG VERSION=dev
ENV CGO_ENABLED=0

RUN --mount=type=cache,target=/root/.cache/go-build \
    --mount=type=cache,target=/go/pkg/mod \
    go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/reflow ./cmd/reflow && \
    go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/reflow-api ./cmd/reflow-api && \
    go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/reflow-worker ./cmd/reflow-worker

# --- runtime --------------------------------------------------------------------
FROM alpine:3.20 AS runtime

# Non-root; read-only-friendly. CA certs for TLS to PostgreSQL / secret managers.
RUN apk add --no-cache ca-certificates tzdata && \
    addgroup -S reflow && adduser -S reflow -G reflow

COPY --from=build /out/reflow /out/reflow-api /out/reflow-worker /usr/local/bin/

USER reflow
WORKDIR /home/reflow

ENV REFLOW_LOG_FORMAT=json REFLOW_LOG_LEVEL=info

EXPOSE 8080

ENTRYPOINT ["/usr/local/bin/reflow-api"]
# Override command in Kubernetes / Compose:
#   command: ["/usr/local/bin/reflow-worker"]
#   command: ["/usr/local/bin/reflow", ...]
