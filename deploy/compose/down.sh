#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="$SCRIPT_DIR/docker-compose.yml"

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

docker compose -f "$COMPOSE_FILE" "${ARGS[@]}"
