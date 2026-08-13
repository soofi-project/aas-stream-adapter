# syntax=docker/dockerfile:1

# Build stage: cross-compile the selected binary per target platform via the
# Go toolchain (CGO disabled → fully static), so buildx can fan out
# linux/amd64 + linux/arm64 without QEMU emulation.
#
# BINARY selects which entry point to build: "adapter" (passthrough mirror,
# default), "bridge" (BasicEventElement-driven routing) or "importer"
# (broker→AAS IN-mirror). All images share this Dockerfile; the binary choice
# is the flavour selector.
FROM --platform=$BUILDPLATFORM golang:1.25-alpine AS build
ARG TARGETOS=linux
ARG TARGETARCH=amd64
ARG BINARY=adapter
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags="-s -w" -o /out/app ./cmd/$BINARY

# Runtime: minimal static-binary image, non-root, with CA roots for any
# future TLS connection. /data is the writable default location for file-based
# state (the bridge's INDEX_CHECKPOINT_PATH); mount a volume there to persist
# it across restarts.
FROM alpine:3.22
RUN apk add --no-cache ca-certificates && \
    adduser -D -u 10001 adapter && \
    mkdir -p /data && chown adapter /data
USER adapter
# Pin the bridge's index-maintainer checkpoint to the writable /data explicitly
# (the in-binary default is a relative path and would depend on the workdir).
# The adapter binary ignores this variable.
ENV INDEX_CHECKPOINT_PATH=/data/route-index-checkpoint
# Same reasoning for the PostgreSQL submodel source's identity index. Mount a
# volume on /data to keep it: without one it lives in the container layer and a
# fresh container re-seeds it from a full repository scan. The file name is
# derived from the replication slot, so the adapter, the bridge pipeline and the
# bridge's index maintainer can share this directory without contending for
# bbolt's exclusive file lock.
ENV IDENTITY_INDEX_DIR=/data
COPY --from=build /out/app /app
ENTRYPOINT ["/app"]
