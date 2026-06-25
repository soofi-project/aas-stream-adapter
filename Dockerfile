# syntax=docker/dockerfile:1

# Build stage: cross-compile the adapter binary per target platform via the
# Go toolchain (CGO disabled → fully static), so buildx can fan out
# linux/amd64 + linux/arm64 without QEMU emulation.
FROM --platform=$BUILDPLATFORM golang:1.25-alpine AS build
ARG TARGETOS=linux
ARG TARGETARCH=amd64
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags="-s -w" -o /out/adapter ./cmd/adapter

# Runtime: minimal static-binary image, non-root, with CA roots for any
# future TLS connection.
FROM alpine:3.22
RUN apk add --no-cache ca-certificates && \
    adduser -D -u 10001 adapter
USER adapter
COPY --from=build /out/adapter /adapter
ENTRYPOINT ["/adapter"]
