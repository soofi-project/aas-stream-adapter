#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REGISTRY_PORT="${REGISTRY_PORT:-5000}"
IMAGE_NAME="localhost:${REGISTRY_PORT}/aas-stream-adapter:dev"

usage() {
  cat <<EOF
Usage: ${0##*/} [--push] [--import]

Build and optionally push the adapter image to a local registry.

Options:
  --push       Start local registry and push image
  --import     Import image into k3s containerd (Rancher Desktop)
  --all        Push + import
  -h, --help   Show this help

Examples:
  ${0##*/} --all      # build + push + import
  ${0##*/} --push     # build + push only
EOF
  exit 1
}

PUSH=""
IMPORT=""

while [ $# -gt 0 ]; do
  case "$1" in
    --push)  PUSH="true" ;;
    --import) IMPORT="true" ;;
    --all)   PUSH="true"; IMPORT="true" ;;
    -h|--help) usage ;;
    *) echo "Error: unknown argument '$1'" >&2; usage ;;
  esac
  shift
done

echo "Building adapter image..."
# --load: with the default buildx (docker-container) driver a plain build stays
# in the buildkit cache and never reaches the local image store, so a later
# `docker push` silently ships the previous build. --load exports it.
docker build --load -t "$IMAGE_NAME" -t aas-stream-adapter:dev "$SCRIPT_DIR/../.." 2>&1 | tail -5

if [ -n "$PUSH" ]; then
  # Start local registry if not running
  if ! docker ps --format '{{.Names}}' | grep -q '^registry$'; then
    echo "Starting local registry on port $REGISTRY_PORT..."
    docker run -d -p "${REGISTRY_PORT}:5000" --name registry --restart unless-stopped registry:2 2>&1
  else
    echo "Local registry already running."
  fi

  echo "Pushing $IMAGE_NAME..."
  docker push "$IMAGE_NAME" 2>&1
  echo "Image pushed to $IMAGE_NAME"
fi

if [ -n "$IMPORT" ]; then
  echo "Importing into k3s containerd..."
  docker save "$IMAGE_NAME" | docker exec -i "$(docker ps -q -f name=k3s | head -1)" \
    k3s ctr images import - 2>&1 || {
    echo "Note: k3s import requires Rancher Desktop with containerd backend."
    echo "For moby backend, configure k3s registries.yaml to trust localhost:${REGISTRY_PORT}."
    exit 1
  }
  echo "Image imported into k3s."
fi

echo ""
echo "Image: $IMAGE_NAME"
echo "Use with: helm upgrade --set image.repository=localhost:${REGISTRY_PORT}/aas-stream-adapter --set image.tag=dev"
