#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="$SCRIPT_DIR/docker-compose.yml"

VALID_SOURCES=("mongo" "couchdb" "postgresql" "aas-java-mongo")
VALID_SINKS=("nats" "mqtt" "kafka")

usage() {
  echo "Usage: $0 [--source SOURCE] [--sink SINK]"
  echo ""
  echo "Sources:  ${VALID_SOURCES[*]}"
  echo "Sinks:    ${VALID_SINKS[*]}"
  echo ""
  echo "Examples:"
  echo "  $0 --source mongo --sink nats"
  echo "  $0 --source aas-java-mongo --sink kafka"
  echo "  $0 --source mongo --sink nats --sink kafka"
  exit 1
}

validate() {
  local name="$1" kind="$2"
  case "$kind" in
    source)
      for v in "${VALID_SOURCES[@]}"; do [ "$v" = "$name" ] && return 0; done
      echo "Error: unknown source '$name'. Valid: ${VALID_SOURCES[*]}" >&2
      exit 1
      ;;
    sink)
      for v in "${VALID_SINKS[@]}"; do [ "$v" = "$name" ] && return 0; done
      echo "Error: unknown sink '$name'. Valid: ${VALID_SINKS[*]}" >&2
      exit 1
      ;;
  esac
}

SOURCES=()
SINKS=()

while [ $# -gt 0 ]; do
  case "$1" in
    --source)
      shift
      validate "$1" source
      SOURCES+=("$1")
      ;;
    --sink)
      shift
      validate "$1" sink
      SINKS+=("$1")
      ;;
    -h|--help)
      usage
      ;;
    *)
      echo "Error: unknown argument '$1'" >&2
      usage
      ;;
  esac
  shift
done

if [ ${#SOURCES[@]} -eq 0 ] && [ ${#SINKS[@]} -eq 0 ]; then
  echo "Error: at least one --source or --sink required" >&2
  usage
fi

PROFILES=()
for s in "${SOURCES[@]}"; do PROFILES+=("--profile" "$s"); done
for s in "${SINKS[@]}"; do PROFILES+=("--profile" "$s"); done

echo "Starting aas-stream-adapter stack..."
echo "  Sources: ${SOURCES[*]}"
echo "  Sinks:   ${SINKS[*]}"
echo ""

set -x
docker compose -f "$COMPOSE_FILE" "${PROFILES[@]}" up -d
set +x

echo ""
echo "Stack is up. Endpoints:"
for profile in "${SOURCES[@]}" "${SINKS[@]}"; do
  case "$profile" in
    mongo)
      echo "  MongoDB:             localhost:27017"
      echo "  mongo-express UI:    http://localhost:8084"
      ;;
    aas-java-mongo)
      echo "  AAS Environment:     http://localhost:8081"
      echo "  AAS Registry:        http://localhost:8083"
      echo "  Submodel Registry:   http://localhost:8082"
      echo "  AAS Discovery:       http://localhost:9100"
      echo "  MongoDB:             localhost:27017"
      echo "  mongo-express UI:    http://localhost:8084"
      ;;
    couchdb)
      echo "  CouchDB Fauxton UI:  http://localhost:5984/_utils"
      ;;
    postgresql)
      echo "  PostgreSQL:          localhost:5432"
      echo "  Adminer UI:          http://localhost:8085"
      ;;
    nats)
      echo "  NATS:                localhost:4222"
      echo "  NATS monitoring:     http://localhost:8222"
      ;;
    mqtt)
      echo "  MQTT:                localhost:1883"
      echo "  MQTT WebSocket:      localhost:9001"
      ;;
    kafka)
      echo "  Kafka:               localhost:9093"
      echo "  AKHQ UI:             http://localhost:8086"
      ;;
  esac
done
