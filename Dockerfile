# syntax=docker/dockerfile:1

# Build stage: cross-compile the selected binary per target platform via the
# Go toolchain (CGO disabled → fully static), so buildx can fan out
# linux/amd64 + linux/arm64 without QEMU emulation.
#
# BINARY selects which entry point to build: "adapter" (passthrough mirror,
# default), "bridge" (BasicEventElement-driven routing) or "importer"
# (broker→AAS IN-mirror). All images share this Dockerfile; the binary choice
# is the flavour selector.
FROM --platform=$BUILDPLATFORM golang:1.27-alpine AS source
WORKDIR /src
COPY go.mod go.sum ./
# go.mod replaces BaSyx Go's module with the embedded copy; its own go.mod
# must be in place before the download resolves the graph.
COPY third_party/basyx-go-components/go.mod third_party/basyx-go-components/go.sum ./third_party/basyx-go-components/
RUN go mod download
COPY . .

FROM source AS build
ARG TARGETOS=linux
ARG TARGETARCH=amd64
ARG BINARY=adapter
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags="-s -w" -o /out/app ./cmd/$BINARY

# Licenses: the license texts and notices of every module linked into the
# binary, collected with go-licenses. Excluded from its run and added by hand:
# this module (LICENSE and NOTICE at the root of /licenses) and the Eclipse
# Paho clients, which are dual-licensed EPL-2.0 / EDL-1.0 and are used under
# the Eclipse Distribution License 1.0 (a BSD-3-Clause license).
FROM source AS licenses
ARG BINARY=adapter
ARG GO_LICENSES_VERSION=v2.0.1
RUN apk add --no-cache git && \
    go install github.com/google/go-licenses/v2@$GO_LICENSES_VERSION
RUN set -e; \
    out=/out/licenses; mkdir -p "$out/third_party"; \
    cp LICENSE NOTICE "$out/"; \
    go-licenses save ./cmd/$BINARY --save_path "$out/third_party/go" \
        --ignore github.com/soofi-project/aas-stream-adapter \
        --ignore github.com/eclipse/paho.golang \
        --ignore github.com/eclipse/paho.mqtt.golang 2>/dev/null; \
    for m in paho.golang paho.mqtt.golang; do \
        dir=$(go list -m -f '{{.Dir}}' github.com/eclipse/$m 2>/dev/null) || continue; \
        [ -n "$dir" ] || continue; \
        t="$out/third_party/go/github.com/eclipse/$m"; mkdir -p "$t"; \
        cp "$dir/edl-v10" "$t/LICENSE-EDL-1.0"; \
        [ ! -f "$dir/NOTICE.md" ] || cp "$dir/NOTICE.md" "$t/"; \
    done; \
    test -f "$out/third_party/go/github.com/eclipse-basyx/basyx-go-components/LICENSE"

# Runtime: minimal static-binary image, non-root, with CA roots for any
# future TLS connection. /data is the writable default location for file-based
# state (the bridge's INDEX_CHECKPOINT_PATH); mount a volume there to persist
# it across restarts.
FROM alpine:3.22
ARG BINARY=adapter
ARG VERSION=dev
ARG REVISION=unknown
LABEL org.opencontainers.image.title="aas-stream-$BINARY" \
      org.opencontainers.image.description="AAS Stream Adapter ($BINARY): AAS database change streams to message brokers" \
      org.opencontainers.image.source="https://github.com/soofi-project/aas-stream-adapter" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.vendor="DFKI GmbH" \
      org.opencontainers.image.version="$VERSION" \
      org.opencontainers.image.revision="$REVISION"
RUN apk add --no-cache ca-certificates && \
    adduser -D -u 10001 adapter && \
    mkdir -p /data && chown adapter /data
USER adapter
# Pin the bridge's index-maintainer checkpoint to the writable /data explicitly
# (the in-binary default is a relative path and would depend on the workdir).
# The adapter binary ignores this variable.
ENV INDEX_CHECKPOINT_PATH=/data/route-index-checkpoint
COPY --from=build /out/app /app
COPY --from=licenses /out/licenses /licenses
ENTRYPOINT ["/app"]
