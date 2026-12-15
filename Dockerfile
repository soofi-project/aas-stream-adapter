# syntax=docker/dockerfile:1

# Build stage: cross-compile the selected binary per target platform via the
# Go toolchain (CGO disabled → fully static), so buildx can fan out
# linux/amd64 + linux/arm64 without QEMU emulation (no stage runs a command
# on the target platform).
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

# Licenses: the license texts and notices of everything linked into the
# binary. go-licenses collects the modules' license and NOTICE files; added by
# hand are this module's LICENSE and NOTICE (at the root of /licenses), the Go
# standard library's license, further notice files in module roots
# (THIRD-PARTY-NOTICES, PATENTS, AUTHORS), and the Eclipse Paho clients, which
# are dual-licensed EPL-2.0 / EDL-1.0 and are used under the Eclipse
# Distribution License 1.0 (a BSD-3-Clause license).
FROM --platform=$BUILDPLATFORM golang:1.27-alpine AS tools
ARG GO_LICENSES_VERSION=v2.0.1
RUN go install github.com/google/go-licenses/v2@$GO_LICENSES_VERSION

FROM source AS licenses
ARG BINARY=adapter
COPY --from=tools /go/bin/go-licenses /usr/local/bin/go-licenses
RUN set -e; \
    out=/out/licenses; go3p="$out/third_party/go"; mkdir -p "$out/third_party"; \
    cp LICENSE NOTICE "$out/"; \
    go-licenses save ./cmd/$BINARY --save_path "$go3p" \
        --ignore github.com/soofi-project/aas-stream-adapter \
        --ignore github.com/eclipse/paho.golang \
        --ignore github.com/eclipse/paho.mqtt.golang 2>/tmp/go-licenses.log \
        || { cat /tmp/go-licenses.log; exit 1; }; \
    mkdir -p "$go3p/go.dev"; cp "$(go env GOROOT)/LICENSE" "$(go env GOROOT)/PATENTS" "$go3p/go.dev/"; \
    for m in paho.golang paho.mqtt.golang; do \
        dir=$(go list -m -f '{{.Dir}}' github.com/eclipse/$m); \
        [ -n "$dir" ] || { echo "no module dir for $m" >&2; exit 1; }; \
        mkdir -p "$go3p/github.com/eclipse/$m"; \
        cp "$dir/edl-v10" "$go3p/github.com/eclipse/$m/LICENSE-EDL-1.0"; \
    done; \
    go list -deps -f '{{with .Module}}{{.Path}} {{.Dir}}{{end}}' ./cmd/$BINARY | sort -u | \
    while read -r path dir; do \
        [ "$path" != github.com/soofi-project/aas-stream-adapter ] || continue; \
        [ -d "$go3p/$path" ] || continue; \
        for f in THIRD-PARTY-NOTICES THIRD-PARTY-NOTICES.md PATENTS AUTHORS NOTICE.md; do \
            [ ! -f "$dir/$f" ] || cp "$dir/$f" "$go3p/$path/"; \
        done; \
    done; \
    test -f "$go3p/github.com/eclipse-basyx/basyx-go-components/LICENSE"; \
    test -f "$go3p/github.com/eclipse/paho.mqtt.golang/LICENSE-EDL-1.0"; \
    test -f "$go3p/go.mongodb.org/mongo-driver/v2/THIRD-PARTY-NOTICES" \
        || test -f "$go3p/go.mongodb.org/mongo-driver/THIRD-PARTY-NOTICES"

# Runtime files prepared on the build platform, so the final stage needs no
# RUN and the arm64 image builds without QEMU: CA roots, the non-root user and
# the writable /data directory.
FROM --platform=$BUILDPLATFORM alpine:3.22 AS rootfs
RUN apk add --no-cache ca-certificates && \
    adduser -D -H -u 10001 adapter && \
    mkdir -p /data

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
COPY --from=rootfs /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=rootfs /etc/passwd /etc/group /etc/
COPY --from=rootfs --chown=10001:10001 /data /data
USER adapter
# Pin the bridge's index-maintainer checkpoint to the writable /data explicitly
# (the in-binary default is a relative path and would depend on the workdir).
# The adapter binary ignores this variable.
ENV INDEX_CHECKPOINT_PATH=/data/route-index-checkpoint
COPY --from=build /out/app /app
COPY --from=licenses /out/licenses /licenses
ENTRYPOINT ["/app"]
