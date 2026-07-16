#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Mirror up.sh's file/profile selection so down always sees every service
# up.sh is capable of starting, no matter which subset is currently running.
# Without this, `docker compose down` resolves an empty (no profile active)
# or partial config and leaves profile-gated containers running while only
# removing containers not defined in the loaded file(s) as orphans.
# The broker overlays (kafka/nats/mqtt) all reuse the same adapter container
# names, so loading one broker overlay per source is enough for --remove-orphans
# to reap the rest. Both http overlays (mongo-http and postgres-http) add the
# same unique container (aas-http-echo), so each must be loaded explicitly to
# be torn down cleanly rather than as an orphan.
COMPOSE_FILES=(-f "$SCRIPT_DIR/docker-compose.yml" -f "$SCRIPT_DIR/docker-compose.adapter.mongo-kafka.yml" -f "$SCRIPT_DIR/docker-compose.adapter.mongo-http.yml" -f "$SCRIPT_DIR/docker-compose.adapter.postgres-kafka.yml" -f "$SCRIPT_DIR/docker-compose.adapter.postgres-http.yml")
# Keep in sync with resolve_source()/resolve_sink() in up.sh — every profile
# name accepted there must appear here too.
PROFILES=(--profile aas-java-mongo --profile aas-go-postgres --profile nats --profile mqtt --profile kafka --profile http)

# down never builds, so the real value doesn't matter — only silences
# Compose's "variable not set" warning when interpolating the adapter image tag.
export ADAPTER_IMAGE_VERSION="${ADAPTER_IMAGE_VERSION:-down}"

ARGS=(down --remove-orphans)

while [ $# -gt 0 ]; do
  case "$1" in
    --volumes|-v)
      ARGS+=(--volumes)
      ;;
    *)
      echo "Error: unknown argument '$1'" >&2
      echo "Usage: $0 [--volumes]" >&2
      exit 1
      ;;
  esac
  shift
done

docker compose "${COMPOSE_FILES[@]}" "${PROFILES[@]}" "${ARGS[@]}"
