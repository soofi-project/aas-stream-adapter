#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="$SCRIPT_DIR/docker-compose.yml"

# Own built images are tagged by a git short SHA injected at runtime (a
# commit can't know its own hash, so ADAPTER_IMAGE_VERSION is never
# in .env). New commit -> new tag -> compose rebuilds without --build.
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
export ADAPTER_IMAGE_VERSION="$(git -C "$REPO_ROOT" rev-parse --short HEAD)"

# Resolve a user-supplied --source alias to its canonical compose profile.
# Bash 3 compatible (case statement, no declare -A).
#
#   aas-java-mongo       — MongoDB   + BaSyx Java V2
#   aas-go-postgres      — PostgreSQL + BaSyx Go Components
resolve_source() {
  case "$1" in
    aas-java-mongo|java-mongo|java|mongo)            echo "aas-java-mongo" ;;
    aas-go-postgres|go-postgres|go|postgresql|postgres)  echo "aas-go-postgres" ;;
    *)  return 1 ;;
  esac
}

resolve_sink() {
  case "$1" in
    nats|mqtt|kafka|http)  echo "$1" ;;
    *)  return 1 ;;
  esac
}

usage() {
  cat <<EOF
Usage: ${0##*/} [--source SOURCE]... [--sink SINK]... [--bridge]

At least one --source or --sink is required. Both flags may be repeated to
start multiple profiles in parallel.

--bridge additionally starts the BasicEventElement-driven event bridge
(cmd/bridge) alongside the adapter. Wired for --source mongo --sink nats and
--source postgresql --sink nats.

Sources (each brings up the matching BaSyx V3 runtime + database):
  aas-java-mongo      aliases: java-mongo, java, mongo
  aas-go-postgres     aliases: go-postgres, go, postgresql, postgres

Sinks:
  nats
  mqtt
  kafka
  http                (eventing / fire-and-forget; bundles an http-echo receiver)

Examples:
  ${0##*/} --source mongo --sink nats
  ${0##*/} --source mongo --sink nats --bridge
  ${0##*/} --source postgresql --sink nats --bridge
  ${0##*/} --source aas-go-postgres --sink kafka
  ${0##*/} --source mongo --sink http
  ${0##*/} --source mongo --source postgresql --sink nats --sink kafka
EOF
  exit 1
}

SOURCES=()
SINKS=()
BRIDGE=""

while [ $# -gt 0 ]; do
  case "$1" in
    --source)
      shift
      [ $# -gt 0 ] || { echo "Error: --source requires an argument" >&2; usage; }
      resolved="$(resolve_source "$1")" || {
        echo "Error: unknown source '$1'." >&2
        echo "Valid sources: aas-java-mongo, aas-go-postgres" >&2
        echo "(aliases: mongo/postgresql, java/go, etc.)" >&2
        exit 1
      }
      SOURCES+=("$resolved")
      ;;
    --sink)
      shift
      [ $# -gt 0 ] || { echo "Error: --sink requires an argument" >&2; usage; }
      resolved="$(resolve_sink "$1")" || {
        echo "Error: unknown sink '$1'. Valid: nats, mqtt, kafka, http" >&2
        exit 1
      }
      SINKS+=("$resolved")
      ;;
    --bridge)
      BRIDGE="yes"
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
for s in "${SINKS[@]}";   do PROFILES+=("--profile" "$s"); done

# Compose files: always the base stack; add an adapter overlay per implemented
# source+sink combo. Overlays beat a combo profile here because the adapter is
# combo-specific (depends_on, env) and we ship one file per combo that works.
COMPOSE_FILES=(-f "$COMPOSE_FILE")
COMPOSE_FILE_ADAPTER_KAFKA="$SCRIPT_DIR/docker-compose.adapter.mongo-kafka.yml"
COMPOSE_FILE_ADAPTER_NATS="$SCRIPT_DIR/docker-compose.adapter.mongo-nats.yml"
COMPOSE_FILE_ADAPTER_MQTT="$SCRIPT_DIR/docker-compose.adapter.mongo-mqtt.yml"
COMPOSE_FILE_ADAPTER_HTTP="$SCRIPT_DIR/docker-compose.adapter.mongo-http.yml"
COMPOSE_FILE_ADAPTER_POSTGRES_KAFKA="$SCRIPT_DIR/docker-compose.adapter.postgres-kafka.yml"
COMPOSE_FILE_ADAPTER_POSTGRES_NATS="$SCRIPT_DIR/docker-compose.adapter.postgres-nats.yml"
COMPOSE_FILE_ADAPTER_POSTGRES_MQTT="$SCRIPT_DIR/docker-compose.adapter.postgres-mqtt.yml"
COMPOSE_FILE_ADAPTER_POSTGRES_HTTP="$SCRIPT_DIR/docker-compose.adapter.postgres-http.yml"
# Only one adapter overlay can ever be wired per invocation (they all share
# container names, see the Note printed below), so the first source+sink combo
# that matches wins. `break 2` deliberately exits both the inner sink loop and
# this outer source loop once a combo is found — that's what makes it a
# "first match across sources and sinks" search rather than "first match per
# source"; do not swap it for a plain `break`, that would just try to wire
# a second, colliding overlay for the next source.
ADAPTER_ACTIVATED=""
for src in "${SOURCES[@]}"; do
  if [ "$src" = "aas-java-mongo" ]; then
    for snk in "${SINKS[@]}"; do
      if [ "$snk" = "kafka" ]; then
        COMPOSE_FILES+=(-f "$COMPOSE_FILE_ADAPTER_KAFKA")
        ADAPTER_ACTIVATED="mongo-kafka"
        break 2
      fi
    done
    for snk in "${SINKS[@]}"; do
      if [ "$snk" = "nats" ]; then
        COMPOSE_FILES+=(-f "$COMPOSE_FILE_ADAPTER_NATS")
        ADAPTER_ACTIVATED="mongo-nats"
        break 2
      fi
    done
    for snk in "${SINKS[@]}"; do
      if [ "$snk" = "mqtt" ]; then
        COMPOSE_FILES+=(-f "$COMPOSE_FILE_ADAPTER_MQTT")
        ADAPTER_ACTIVATED="mongo-mqtt"
        break 2
      fi
    done
    for snk in "${SINKS[@]}"; do
      if [ "$snk" = "http" ]; then
        COMPOSE_FILES+=(-f "$COMPOSE_FILE_ADAPTER_HTTP")
        ADAPTER_ACTIVATED="mongo-http"
        break 2
      fi
    done
  fi
  if [ "$src" = "aas-go-postgres" ]; then
    for snk in "${SINKS[@]}"; do
      if [ "$snk" = "kafka" ]; then
        COMPOSE_FILES+=(-f "$COMPOSE_FILE_ADAPTER_POSTGRES_KAFKA")
        ADAPTER_ACTIVATED="postgres-kafka"
        break 2
      fi
    done
    for snk in "${SINKS[@]}"; do
      if [ "$snk" = "nats" ]; then
        COMPOSE_FILES+=(-f "$COMPOSE_FILE_ADAPTER_POSTGRES_NATS")
        ADAPTER_ACTIVATED="postgres-nats"
        break 2
      fi
    done
    for snk in "${SINKS[@]}"; do
      if [ "$snk" = "mqtt" ]; then
        COMPOSE_FILES+=(-f "$COMPOSE_FILE_ADAPTER_POSTGRES_MQTT")
        ADAPTER_ACTIVATED="postgres-mqtt"
        break 2
      fi
    done
    for snk in "${SINKS[@]}"; do
      if [ "$snk" = "http" ]; then
        COMPOSE_FILES+=(-f "$COMPOSE_FILE_ADAPTER_POSTGRES_HTTP")
        ADAPTER_ACTIVATED="postgres-http"
        break 2
      fi
    done
  fi
done

# Bridge overlay: BasicEventElement-driven routing alongside the adapter.
# mongo-nats and postgres-nats combos are wired so far.
COMPOSE_FILE_BRIDGE_NATS="$SCRIPT_DIR/docker-compose.bridge.mongo-nats.yml"
COMPOSE_FILE_BRIDGE_POSTGRES_NATS="$SCRIPT_DIR/docker-compose.bridge.postgres-nats.yml"
BRIDGE_ACTIVATED=""
if [ -n "$BRIDGE" ]; then
  case "$ADAPTER_ACTIVATED" in
    mongo-nats)
      COMPOSE_FILES+=(-f "$COMPOSE_FILE_BRIDGE_NATS")
      BRIDGE_ACTIVATED="mongo-nats"
      ;;
    postgres-nats)
      COMPOSE_FILES+=(-f "$COMPOSE_FILE_BRIDGE_POSTGRES_NATS")
      BRIDGE_ACTIVATED="postgres-nats"
      ;;
    *)
      echo "Error: --bridge currently requires --source mongo --sink nats or --source postgresql --sink nats" >&2
      exit 1
      ;;
  esac
fi

echo "Starting aas-stream-adapter stack..."
[ ${#SOURCES[@]} -gt 0 ] && echo "  Sources: ${SOURCES[*]}"
[ ${#SINKS[@]}   -gt 0 ] && echo "  Sinks:   ${SINKS[*]}"
[ -n "$ADAPTER_ACTIVATED" ] && echo "  Adapter: adapter-${ADAPTER_ACTIVATED} (image tag @${ADAPTER_IMAGE_VERSION})"
[ -n "$BRIDGE_ACTIVATED" ] && echo "  Bridge:  bridge-${BRIDGE_ACTIVATED} (image tag @${ADAPTER_IMAGE_VERSION})"
# All adapter overlay files (mongo-* AND postgres-*) define the same container
# names (aas-adapter-aas etc.), so only one overlay can be active per
# invocation. The src/sink matching loop above breaks out entirely on the
# first match (across sources too — `break 2` from within a source's sink
# loop exits the outer source loop as well), so only the first matching
# source+sink combo is wired; run up.sh again for the other source or sink.
if [ -n "$ADAPTER_ACTIVATED" ] && { [ ${#SINKS[@]} -gt 1 ] || [ ${#SOURCES[@]} -gt 1 ]; }; then
  echo "  Note: multiple sources/sinks requested — only ${ADAPTER_ACTIVATED} adapter wired."
  echo "        Run up.sh again with a single --source/--sink to add another adapter."
fi
echo ""

set -x
docker compose "${COMPOSE_FILES[@]}" "${PROFILES[@]}" up -d
set +x

echo ""
echo "Stack is up. Endpoints:"
for profile in "${SOURCES[@]}" "${SINKS[@]}"; do
  case "$profile" in
    aas-java-mongo)
      echo "  [BaSyx Java V2 + MongoDB]"
      echo "    AAS Environment:    http://localhost:8081"
      echo "    AAS Registry:       http://localhost:8083"
      echo "    Submodel Registry:  http://localhost:8082"
      echo "    AAS Discovery:      http://localhost:9100"
      echo "    Submodel Service:   http://localhost:8087"
      echo "    MongoDB:            localhost:27017"
      echo "    mongo-express UI:   http://localhost:8084"
      ;;
    aas-go-postgres)
      echo "  [BaSyx Go Components + PostgreSQL]"
      echo "    AAS Environment:    http://localhost:8091"
      echo "    PostgreSQL:         localhost:5432"
      echo "    Adminer UI:         http://localhost:8085"
      ;;
    nats)
      echo "  [NATS]"
      echo "    NATS:                localhost:4222"
      echo "    NATS NUI web UI:     http://localhost:31311"
      ;;
    mqtt)
      echo "  [MQTT]"
      echo "    MQTT:                localhost:1883"
      echo "    MQTT WebSocket:      localhost:9001"
      echo "    MQTTUI Web UI:       http://localhost:8088"
      ;;
    kafka)
      echo "  [Kafka]"
      echo "    Kafka:                localhost:9093"
      echo "    AKHQ UI:              http://localhost:8086"
      ;;
  esac
done

echo "  [AAS Web UI]"
echo "    BaSyx GUI (AAS browser): http://localhost:18099"
echo ""

if [ "$BRIDGE_ACTIVATED" = "mongo-nats" ]; then
  echo "  [AAS Event Bridge: MongoDB -> NATS, BasicEventElement-driven]"
  echo "    bridge-submodel:            routes to each BasicEventElement's messageTopic"
  echo "                                (fallback subject: bridge-events)"
  echo "    checkpoint KV bucket:       aas-stream-bridge-checkpoints"
  echo "    index checkpoint:           volume bridge-data (/data/route-index-checkpoint)"
fi
if [ "$BRIDGE_ACTIVATED" = "postgres-nats" ]; then
  echo "  [AAS Event Bridge: PostgreSQL -> NATS, BasicEventElement-driven]"
  echo "    bridge-submodel-postgres:   routes to each BasicEventElement's messageTopic"
  echo "                                (fallback subject: bridge-events-postgres)"
  echo "    checkpoint KV bucket:       aas-stream-bridge-postgres-checkpoints"
  echo "    index checkpoint:           volume bridge-data-postgres (/data/route-index-checkpoint)"
fi

# Not a resolved source/sink profile, so it can't be a case arm in the loop
# above (that loop only ever sees entries from $SOURCES/$SINKS).
if [ "$ADAPTER_ACTIVATED" = "mongo-kafka" ]; then
  echo "  [AAS Stream Adapter: MongoDB -> Kafka]"
  echo "    adapter-aas:                topic aas-events"
  echo "    adapter-submodel:           topic submodel-events"
  echo "    adapter-conceptdescription: topic conceptdescription-events"
  echo "    checkpoint topic:           aas-stream-adapter.checkpoints (shared)"
fi
if [ "$ADAPTER_ACTIVATED" = "mongo-nats" ]; then
  echo "  [AAS Stream Adapter: MongoDB -> NATS]"
  echo "    adapter-aas:                subject aas-events"
  echo "    adapter-submodel:           subject submodel-events"
  echo "    adapter-conceptdescription: subject conceptdescription-events"
  echo "    checkpoint KV bucket:       aas-stream-adapter-checkpoints (shared)"
fi
if [ "$ADAPTER_ACTIVATED" = "mongo-mqtt" ]; then
  echo "  [AAS Stream Adapter: MongoDB -> MQTT]"
  echo "    adapter-aas:                topic aas-events"
  echo "    adapter-submodel:           topic submodel-events"
  echo "    adapter-conceptdescription: topic conceptdescription-events"
  echo "    checkpoint prefix:          aas-stream-adapter/checkpoints (retained, shared)"
fi
if [ "$ADAPTER_ACTIVATED" = "mongo-http" ]; then
  echo "  [AAS Stream Adapter: MongoDB -> HTTP REST (eventing, fire-and-forget)]"
  echo "    adapter-aas / -submodel / -conceptdescription  ->  POST http://http-echo:8080"
  echo "    http-echo receiver (logs POSTs): http://localhost:8089"
  echo "                                     docker logs -f aas-http-echo"
  echo "    no checkpoints:             eventing sink, live tail on restart"
fi
if [ "$ADAPTER_ACTIVATED" = "postgres-kafka" ]; then
  echo "  [AAS Stream Adapter: PostgreSQL -> Kafka]"
  echo "    adapter-aas:                topic aas-events"
  echo "    adapter-submodel:           topic submodel-events"
  echo "    adapter-conceptdescription: topic conceptdescription-events"
  echo "    checkpoint topic:           aas-stream-adapter.checkpoints (shared)"
fi
if [ "$ADAPTER_ACTIVATED" = "postgres-nats" ]; then
  echo "  [AAS Stream Adapter: PostgreSQL -> NATS]"
  echo "    adapter-aas:                subject aas-events"
  echo "    adapter-submodel:           subject submodel-events"
  echo "    adapter-conceptdescription: subject conceptdescription-events"
  echo "    checkpoint KV bucket:       aas-stream-adapter-checkpoints (shared)"
fi
if [ "$ADAPTER_ACTIVATED" = "postgres-mqtt" ]; then
  echo "  [AAS Stream Adapter: PostgreSQL -> MQTT]"
  echo "    adapter-aas:                topic aas-events"
  echo "    adapter-submodel:           topic submodel-events"
  echo "    adapter-conceptdescription: topic conceptdescription-events"
  echo "    checkpoint prefix:          aas-stream-adapter/checkpoints (retained, shared)"
fi
if [ "$ADAPTER_ACTIVATED" = "postgres-http" ]; then
  echo "  [AAS Stream Adapter: PostgreSQL -> HTTP REST (eventing, fire-and-forget)]"
  echo "    adapter-aas / -submodel / -conceptdescription  ->  POST http://http-echo:8080"
  echo "    http-echo receiver (logs POSTs): http://localhost:8089"
  echo "                                     docker logs -f aas-http-echo"
  echo "    no checkpoints:             eventing sink, live tail on restart"
fi
