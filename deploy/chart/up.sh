#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CHART_DIR="$SCRIPT_DIR"

# Load .env.local if present (sensitive values, not committed)
ENV_LOCAL="$SCRIPT_DIR/.env.local"
if [ -f "$ENV_LOCAL" ]; then
  set -a
  # shellcheck disable=SC1091
  source "$ENV_LOCAL"
  set +a
fi

# Defaults
RELEASE_NAME="${RELEASE_NAME:-aas-stream-adapter}"
NAMESPACE="${NAMESPACE:-default}"

# ── Resolve aliases ──────────────────────────────────────────────────────
resolve_source() {
  case "$1" in
    aas-java-mongo|java-mongo|java|mongo)            echo "mongo" ;;
    aas-go-postgres|go-postgres|go|postgresql|postgres)  echo "postgres" ;;
    *)  return 1 ;;
  esac
}

resolve_sink() {
  case "$1" in
    nats|mqtt|kafka|http)  echo "$1" ;;
    *)  return 1 ;;
  esac
}

# ── Usage ────────────────────────────────────────────────────────────────
usage() {
  cat <<EOF
Usage: ${0##*/} [--source SOURCE] --sink SINK [--dev]

Deploy aas-stream-adapter via Helm.

Sources (choose one):
  mongo       MongoDB + BaSyx Java V2   (alias: java, java-mongo, aas-java-mongo)
  postgres    PostgreSQL + BaSyx Go     (alias: go, go-postgres, aas-go-postgres)

Sinks (choose one):
  nats
  mqtt        (covered by the NATS MQTT gateway when auto-deployed)
  kafka
  http        (eventing / fire-and-forget; bundles an http-echo receiver)

Options:
  --name NAME       Helm release name (default: aas-stream-adapter)
  --namespace NS    Kubernetes namespace (default: default)
  --dev             Enable dev tools (Kafka UI, NUI)
  --set KEY=VALUE   Pass an extra value to helm (repeatable, wins over files)
  --timeout DURATION  Helm --wait timeout, e.g. 15m (default: 5m)
  --dry-run         Render templates only, do not install
  -h, --help        Show this help

Infra: If SOURCE_URI / SINK_URL are not set, the matching database/broker
is deployed automatically as a Helm subchart (MongoDB and PostgreSQL as
Bitnami subcharts, NATS via its official chart, Kafka via the Strimzi
operator plus a one-broker Kafka CR). Set the env vars to use an external
instance instead.

Examples:
  ${0##*/} --source postgres --sink nats            # deploys PG + NATS + adapter
  ${0##*/} --source postgres --sink kafka --dev     # + Kafka cluster + Kafka UI, NUI
  ${0##*/} --source mongo --sink nats               # deploys MongoDB RS + NATS + adapter
  ${0##*/} --source postgres --sink mqtt --dev      # NATS MQTT gateway + Kafka UI, NUI
  ${0##*/} --source postgres --sink http --dev      # http-echo receiver + Kafka UI, NUI
  SOURCE_URI=... SINK_URL=... ${0##*/} --source mongo --sink nats  # external
EOF
  exit 1
}

# ── Parse arguments ──────────────────────────────────────────────────────
SOURCE=""
SINK=""
DEV=""
DRY_RUN=""
TIMEOUT=""
SET_FLAGS=()

while [ $# -gt 0 ]; do
  case "$1" in
    --source)
      shift
      [ $# -gt 0 ] || { echo "Error: --source requires an argument" >&2; usage; }
      SOURCE="$(resolve_source "$1")" || {
        echo "Error: unknown source '$1'." >&2
        echo "Valid: mongo, postgres" >&2
        exit 1
      }
      ;;
    --sink)
      shift
      [ $# -gt 0 ] || { echo "Error: --sink requires an argument" >&2; usage; }
      SINK="$(resolve_sink "$1")" || {
        echo "Error: unknown sink '$1'. Valid: nats, mqtt, kafka, http" >&2
        exit 1
      }
      ;;
    --name)
      shift
      RELEASE_NAME="$1"
      ;;
    --namespace)
      shift
      NAMESPACE="$1"
      ;;
    --dev)
      DEV="true"
      ;;
    --set)
      shift
      [ $# -gt 0 ] || { echo "Error: --set requires an argument" >&2; usage; }
      SET_FLAGS+=("--set" "$1")
      ;;
    --timeout)
      shift
      [ $# -gt 0 ] || { echo "Error: --timeout requires an argument" >&2; usage; }
      TIMEOUT="$1"
      ;;
    --dry-run)
      DRY_RUN="--dry-run"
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

if [ -z "$SOURCE" ]; then
  echo "Error: --source is required" >&2
  usage
fi
if [ -z "$SINK" ]; then
  echo "Error: --sink is required" >&2
  usage
fi

# ── Auto-configure: deploy infra if env vars are not set ──────────────────
DEPLOY_POSTGRES=""
DEPLOY_NATS=""
DEPLOY_KAFKA=""
DEPLOY_MONGO=""
DEPLOY_HTTP_ECHO=""
MQTT_GATEWAY_FLAGS=()

# PostgreSQL → deploy if SOURCE_URI not set
if [ "$SOURCE" = "postgres" ] && [ -z "${SOURCE_URI:-}" ]; then
  DEPLOY_POSTGRES="true"
  SOURCE_URI="postgresql://postgres:postgresPassword@${RELEASE_NAME}-postgresql.${NAMESPACE}.svc.cluster.local:5432/aas-env"
  # The replica every PostgreSQL event is built from: a database of its own on
  # the same instance (created by values-postgres-db.yaml's initdb script,
  # migrated by the chart's replica-migrate Job).
  SOURCE_REPLICA_URI="postgresql://postgres:postgresPassword@${RELEASE_NAME}-postgresql.${NAMESPACE}.svc.cluster.local:5432/replica"
fi

# MongoDB → deploy if SOURCE_URI not set (single-node replica set subchart;
# change streams only exist on a replica set)
if [ "$SOURCE" = "mongo" ] && [ -z "${SOURCE_URI:-}" ]; then
  DEPLOY_MONGO="true"
  SOURCE_URI="mongodb://mongoAdmin:mongoPassword@${RELEASE_NAME}-mongodb-headless.${NAMESPACE}.svc.cluster.local:27017/aas-env?authSource=admin&replicaSet=rs0"
fi

# NATS → deploy if SINK_URL not set
if [ "$SINK" = "nats" ] && [ -z "${SINK_URL:-}" ]; then
  DEPLOY_NATS="true"
  SINK_URL="nats://${RELEASE_NAME}-nats.${NAMESPACE}.svc.cluster.local:4222"
fi

# Kafka → deploy if SINK_URL not set (Strimzi operator + one-broker Kafka CR)
if [ "$SINK" = "kafka" ] && [ -z "${SINK_URL:-}" ]; then
  DEPLOY_KAFKA="true"
  SINK_URL="${RELEASE_NAME}-kafka-kafka-bootstrap.${NAMESPACE}.svc.cluster.local:9092"
fi

# MQTT → no dedicated broker subchart; NATS covers MQTT natively via its
# built-in MQTT gateway. Deploy NATS (JetStream is required alongside MQTT)
# and point SINK_URL at the gateway port 1883.
if [ "$SINK" = "mqtt" ] && [ -z "${SINK_URL:-}" ]; then
  DEPLOY_NATS="true"
  SINK_URL="tcp://${RELEASE_NAME}-nats.${NAMESPACE}.svc.cluster.local:1883"
  MQTT_GATEWAY_FLAGS=(
    --set "nats.config.mqtt.enabled=true"
    --set "nats.config.jetstream.enabled=true"
  )
fi

# HTTP → eventing sink; deploy an http-echo receiver if SINK_URL not set
if [ "$SINK" = "http" ] && [ -z "${SINK_URL:-}" ]; then
  DEPLOY_HTTP_ECHO="true"
  SINK_URL="http://${RELEASE_NAME}-http-echo.${NAMESPACE}.svc.cluster.local:8080"
fi

# ── Resolve values files ─────────────────────────────────────────────────
VALUES_SOURCE="$CHART_DIR/values-${SOURCE}.yaml"
VALUES_SINK="$CHART_DIR/values-${SINK}.yaml"

if [ ! -f "$VALUES_SOURCE" ]; then
  echo "Error: values file not found: $VALUES_SOURCE" >&2
  exit 1
fi
if [ ! -f "$VALUES_SINK" ]; then
  echo "Error: values file not found: $VALUES_SINK" >&2
  exit 1
fi

echo "Deploying aas-stream-adapter..."
echo "  Source:   $SOURCE"
echo "  Sink:     $SINK"
echo "  Release:  $RELEASE_NAME"
echo "  Namespace: $NAMESPACE"
[ -n "$DEPLOY_POSTGRES" ] && echo "  PostgreSQL: deploying"
[ -n "$DEPLOY_MONGO" ] && echo "  MongoDB:    deploying (single-node replica set)"
[ -n "$DEPLOY_NATS" ] && echo "  NATS:       deploying"
[ -n "$DEPLOY_KAFKA" ] && echo "  Kafka:      deploying (Strimzi operator + 1-broker cluster)"
[ -n "$DEPLOY_HTTP_ECHO" ] && echo "  HTTP echo:  deploying"
[ -n "$DEV" ] && echo "  Dev tools:  enabled (Kafka UI, NUI)"
echo ""

# ── Seed the AAS environment (postgres rounds) ────────────────────────────
# The environment starts empty and the adapter streams only changes after its
# replication slot exists, so the seed must land after the slot is up: it
# waits for the slot in pg_replication_slots, then POSTs a shell + submodel
# through the aasEnvironment API. The writes become real WAL events.
seed_aas() {
  local pg_pod="$RELEASE_NAME-postgresql-0"
  local slot_seen=""
  echo "Waiting for the adapter's replication slot..."
  for _ in $(seq 1 60); do
    if kubectl exec -n "$NAMESPACE" "$pg_pod" -- \
        env PGPASSWORD=postgresPassword psql -U postgres -d aas-env -tAc \
        "SELECT 1 FROM pg_replication_slots WHERE slot_name='aas_stream_adapter_aas'" 2>/dev/null | grep -q 1; then
      slot_seen="true"
      break
    fi
    sleep 2
  done
  if [ -z "$slot_seen" ]; then
    echo "Warning: adapter replication slot not seen; the seed may miss events" >&2
  fi
  kubectl -n "$NAMESPACE" wait --for=condition=ready pod -l app.kubernetes.io/component=aas-environment --timeout=180s >/dev/null 2>&1 || {
    echo "Error: aas-environment is not ready" >&2
    return 1
  }
  kubectl -n "$NAMESPACE" port-forward "svc/${RELEASE_NAME}-basyx-aas-environment" 18082:8082 >/dev/null 2>&1 &
  local pf=$!
  local base="http://127.0.0.1:18082/aas-environment"
  for _ in $(seq 1 20); do
    curl -fsS "$base/health" >/dev/null 2>&1 && break
    sleep 1
  done
  echo "Seeding the AAS environment with demo data (WAL events for the adapter)..."
  curl -fsS -X POST "$base/shells" -H 'Content-Type: application/json' \
    -d '{"id":"https://example.com/aas/0001","idShort":"DemoShell","modelType":"AssetAdministrationShell","assetInformation":{"assetKind":"Instance"}}' \
    >/dev/null && echo "  seeded shell https://example.com/aas/0001" || echo "  WARNING: shell POST failed" >&2
  curl -fsS -X POST "$base/submodels" -H 'Content-Type: application/json' \
    -d '{"id":"https://example.com/sm/0001","idShort":"DemoSubmodel","modelType":"Submodel","submodelElements":[]}' \
    >/dev/null && echo "  seeded submodel https://example.com/sm/0001" || echo "  WARNING: submodel POST failed" >&2
  kill "$pf" 2>/dev/null || true
  wait "$pf" 2>/dev/null || true
}

# Helm 4's default --wait (the kstatus watcher) can hang on the cert-manager
# chart well past --timeout although every pod is ready; its legacy mode
# behaves like Helm 3's --wait, which has no mode argument.
if helm version --short 2>/dev/null | grep -q '^v3\.'; then
  HELM_WAIT="--wait"
else
  HELM_WAIT="--wait=legacy"
fi

# ── Build helm install command ───────────────────────────────────────────
HELM_ARGS=(
  upgrade --install "$RELEASE_NAME" "$CHART_DIR"
  -f "$VALUES_SOURCE"
  -f "$VALUES_SINK"
  --set "config.source.uri=$SOURCE_URI"
  --set "config.sink.url=$SINK_URL"
  --namespace "$NAMESPACE"
  --create-namespace
  "$HELM_WAIT"
)

[ "$SOURCE" = "postgres" ] && [ -n "${SOURCE_REPLICA_URI:-}" ] && HELM_ARGS+=(--set "config.source.replicaUri=$SOURCE_REPLICA_URI")

# Add infra values files
[ -n "$DEPLOY_POSTGRES" ] && HELM_ARGS+=(-f "$CHART_DIR/values-postgres-db.yaml")
# BaSyx Go Components (official chart) — the "existing service" whose WAL the
# adapter observes. Reuses the bundled Bitnami PostgreSQL via database.type:
# external; the Configuration Service migrates the schema (no stub tables).
# host and GENERAL_EXTERNALURL are release-dependent.
[ -n "$DEPLOY_POSTGRES" ] && HELM_ARGS+=(
  -f "$CHART_DIR/values-basyx-go.yaml"
  --set "basyx.database.external.host=${RELEASE_NAME}-postgresql"
  --set "replica.migrate.enabled=true"
  --set "replica.migrate.host=${RELEASE_NAME}-postgresql"
  --set "replica.migrate.password=postgresPassword"
  --set "basyx.aasEnvironment.environment.GENERAL_EXTERNALURL=http://${RELEASE_NAME}-basyx-aas-environment:8082/aas-environment"
)
[ -n "$DEPLOY_NATS" ] && HELM_ARGS+=(-f "$CHART_DIR/values-nats-broker.yaml")
# values-nats-broker.yaml pins config.sink.type=nats; the mqtt sink reuses the
# same NATS broker (MQTT gateway), so re-assert the sink type here — later
# files/-sets would otherwise leave the adapter wiring a NATS publisher to the
# MQTT port (1883) and timing out on connect.
[ "$SINK" = "mqtt" ] && HELM_ARGS+=(--set "config.sink.type=mqtt")
[ -n "$DEPLOY_KAFKA" ] && HELM_ARGS+=(-f "$CHART_DIR/values-kafka-broker.yaml")
[ -n "$DEPLOY_MONGO" ] && HELM_ARGS+=(-f "$CHART_DIR/values-mongo-db.yaml")

# NATS MQTT gateway flags (mqtt sink reuses NATS)
[ ${#MQTT_GATEWAY_FLAGS[@]} -gt 0 ] && HELM_ARGS+=("${MQTT_GATEWAY_FLAGS[@]}")

# Point the Kafka UI at the auto-deployed cluster's bootstrap service
# (the subchart's default is static and release-independent)
[ -n "$DEPLOY_KAFKA" ] && HELM_ARGS+=(
  --set "kafka-ui.yamlApplicationConfig.kafka.clusters[0].bootstrapServers=${RELEASE_NAME}-kafka-kafka-bootstrap:9092"
)

# Pre-seed the NUI connection to the auto-deployed NATS (NUI imports NATS CLI
# contexts at startup; the context Secret is rendered by the chart)
[ -n "$DEPLOY_NATS" ] && HELM_ARGS+=(
  --set 'nui.autoloadContexts=true'
  --set "nui.contextsVolume.name=${RELEASE_NAME}-nui-contexts"
  --set 'nui.contextsVolume.items[0].key=context1'
  --set 'nui.contextsVolume.items[0].path=context1.json'
)

# Broker sinks require a topic/subject (NATS subject, MQTT topic, Kafka
# topic); default it (override via --set or SINK_TOPIC)
if [ "$SINK" = "nats" ] || [ "$SINK" = "mqtt" ] || [ "$SINK" = "kafka" ]; then
  HELM_ARGS+=(--set "config.sink.topic=${SINK_TOPIC:-aas-events}")
fi

# Add dev tools values
[ -n "$DEV" ] && HELM_ARGS+=(-f "$CHART_DIR/values-dev.yaml")

# Add user --set flags last so they take precedence
HELM_ARGS+=("${SET_FLAGS[@]}")

# Helm wait timeout (overrides the 5m default — the Strimzi operator needs
# time to reconcile the Kafka CR after the operator itself becomes ready)
[ -n "$TIMEOUT" ] && HELM_ARGS+=(--timeout "$TIMEOUT")

# Add dry-run
[ -n "$DRY_RUN" ] && HELM_ARGS+=("$DRY_RUN")

# cert-manager — the basyx chart renders a cert-manager Issuer, but its CRDs
# cannot ship in the same release (Helm pre-validates all manifests and fails
# on the unknown kind). Install the vendored cert-manager chart as a separate
# release first; the main release then maps the Issuer fine.
if [ -n "$DEPLOY_POSTGRES" ] && [ -z "$DRY_RUN" ]; then
  echo "Installing cert-manager (required by the basyx chart) as a separate release..."
  set -x
  helm upgrade --install cert-manager "$CHART_DIR/charts/cert-manager-v1.17.2.tgz" \
    --namespace cert-manager --create-namespace \
    --set crds.enabled=true \
    "$HELM_WAIT" --timeout 10m
  set +x
fi

set -x
helm "${HELM_ARGS[@]}"
set +x

if [ -z "$DRY_RUN" ]; then
  echo ""
  echo "Stack is up. Check status:"
  echo "  kubectl get pods -n $NAMESPACE -l app.kubernetes.io/instance=$RELEASE_NAME"
  echo "  kubectl logs -n $NAMESPACE -l app.kubernetes.io/instance=$RELEASE_NAME -f"
  echo ""
  echo "Services (via Ingress):"
  INGRESS_HOST="${INGRESS_HOST:-localhost}"
  [ -n "$DEPLOY_POSTGRES" ] && echo "  PostgreSQL:       postgresql://postgres:postgresPassword@${RELEASE_NAME}-postgresql.${NAMESPACE}.svc.cluster.local:5432/aas-env"
  [ -n "$DEPLOY_POSTGRES" ] && echo "  BaSyx Go env:     http://${RELEASE_NAME}-basyx-aas-environment:8082/aas-environment (in-cluster, port-forward to POST/GET)"
  [ -n "$DEPLOY_MONGO" ] && echo "  MongoDB:          mongodb://mongoAdmin:mongoPassword@${RELEASE_NAME}-mongodb-headless.${NAMESPACE}.svc.cluster.local:27017/aas-env?authSource=admin&replicaSet=rs0"
  [ -n "$DEPLOY_NATS" ] && echo "  NATS:             nats://${RELEASE_NAME}-nats.${NAMESPACE}.svc.cluster.local:4222"
  [ -n "$DEPLOY_NATS" ] && [ "$SINK" = "mqtt" ] && echo "  MQTT (via NATS):  tcp://${RELEASE_NAME}-nats.${NAMESPACE}.svc.cluster.local:1883"
  [ -n "$DEPLOY_KAFKA" ] && echo "  Kafka:            ${RELEASE_NAME}-kafka-kafka-bootstrap.${NAMESPACE}.svc.cluster.local:9092"
  [ -n "$DEPLOY_HTTP_ECHO" ] && echo "  HTTP echo:        http://${RELEASE_NAME}-http-echo.${NAMESPACE}.svc.cluster.local:8080"
  [ -n "$DEV" ] && echo "  Kafka UI:         http://kafka-ui.${INGRESS_HOST}/"
  [ -n "$DEV" ] && echo "  NUI:              http://nui.${INGRESS_HOST}/"

  # Seed the AAS environment once the adapter is streaming. The environment
  # starts empty and the adapter streams only changes after its slot position,
  # so a POST after the stack is up is what turns data into real WAL events.
  if [ -n "$DEPLOY_POSTGRES" ]; then
    seed_aas
  fi
fi
