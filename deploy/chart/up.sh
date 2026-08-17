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
  mqtt
  kafka
  http        (eventing / fire-and-forget)

Options:
  --name NAME       Helm release name (default: aas-stream-adapter)
  --namespace NS    Kubernetes namespace (default: default)
  --dev             Enable dev tools (Kafka UI, NUI)
  --dry-run         Render templates only, do not install
  -h, --help        Show this help

Infra: If SOURCE_URI / SINK_URL are not set, the matching database/broker
is deployed automatically as a Helm subchart. Set the env vars to use an
external instance instead.

Examples:
  ${0##*/} --source postgres --sink nats            # deploys PG + NATS + adapter
  ${0##*/} --source postgres --sink kafka --dev     # + Kafka UI, NUI
  ${0##*/} --source mongo --sink nats               # deploys MongoDB + NATS + adapter
  SOURCE_URI=... SINK_URL=... ${0##*/} --source mongo --sink nats  # external
EOF
  exit 1
}

# ── Parse arguments ──────────────────────────────────────────────────────
SOURCE=""
SINK=""
DEV=""
DRY_RUN=""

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

# PostgreSQL → deploy if SOURCE_URI not set
if [ "$SOURCE" = "postgres" ] && [ -z "${SOURCE_URI:-}" ]; then
  DEPLOY_POSTGRES="true"
  SOURCE_URI="postgresql://postgres:postgresPassword@${RELEASE_NAME}-postgresql.${NAMESPACE}.svc.cluster.local:5432/aas-env"
fi

# MongoDB → deploy if SOURCE_URI not set (placeholder — no MongoDB subchart yet)
if [ "$SOURCE" = "mongo" ] && [ -z "${SOURCE_URI:-}" ]; then
  echo "Error: MongoDB infra not yet available as subchart. Set SOURCE_URI manually." >&2
  echo "  Example: SOURCE_URI=mongodb://mongoAdmin:mongoPassword@mongo:27017/aas-env?authSource=admin" >&2
  exit 1
fi

# NATS → deploy if SINK_URL not set
if [ "$SINK" = "nats" ] && [ -z "${SINK_URL:-}" ]; then
  DEPLOY_NATS="true"
  SINK_URL="nats://${RELEASE_NAME}-nats.${NAMESPACE}.svc.cluster.local:4222"
fi

# Kafka → deploy if SINK_URL not set
if [ "$SINK" = "kafka" ] && [ -z "${SINK_URL:-}" ]; then
  DEPLOY_KAFKA="true"
  SINK_URL="kafka://${RELEASE_NAME}-kafka-kafka-bootstrap.${NAMESPACE}.svc.cluster.local:9092"
fi

# HTTP/MQTT → require SINK_URL (no infra subchart)
if [ "$SINK" = "http" ] || [ "$SINK" = "mqtt" ]; then
  if [ -z "${SINK_URL:-}" ]; then
    echo "Error: SINK_URL not set. No infra subchart for $SINK — set it manually." >&2
    exit 1
  fi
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
[ -n "$DEPLOY_NATS" ] && echo "  NATS:       deploying"
[ -n "$DEPLOY_KAFKA" ] && echo "  Kafka:      deploying"
[ -n "$DEV" ] && echo "  Dev tools:  enabled (Kafka UI, NUI)"
echo ""

# ── Build helm install command ───────────────────────────────────────────
HELM_ARGS=(
  upgrade --install "$RELEASE_NAME" "$CHART_DIR"
  -f "$VALUES_SOURCE"
  -f "$VALUES_SINK"
  --set "config.source.uri=$SOURCE_URI"
  --set "config.sink.url=$SINK_URL"
  --namespace "$NAMESPACE"
  --create-namespace
)

# Add infra values files
[ -n "$DEPLOY_POSTGRES" ] && HELM_ARGS+=(-f "$CHART_DIR/values-postgres-db.yaml")
[ -n "$DEPLOY_NATS" ] && HELM_ARGS+=(-f "$CHART_DIR/values-nats-broker.yaml")
[ -n "$DEPLOY_KAFKA" ] && HELM_ARGS+=(-f "$CHART_DIR/values-kafka-broker.yaml")

# Add dev tools values
[ -n "$DEV" ] && HELM_ARGS+=(-f "$CHART_DIR/values-dev.yaml")

# Add dry-run
[ -n "$DRY_RUN" ] && HELM_ARGS+=("$DRY_RUN")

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
  [ -n "$DEPLOY_NATS" ] && echo "  NATS:             nats://${RELEASE_NAME}-nats.${NAMESPACE}.svc.cluster.local:4222"
  [ -n "$DEPLOY_KAFKA" ] && echo "  Kafka:            kafka://${RELEASE_NAME}-kafka-kafka-bootstrap.${NAMESPACE}.svc.cluster.local:9092"
  [ -n "$DEV" ] && echo "  Kafka UI:         http://${INGRESS_HOST}/kafka-ui"
  [ -n "$DEV" ] && echo "  NUI:              http://${INGRESS_HOST}/nui"
  echo ""
  echo "Port-forward (alternative to Ingress):"
  [ -n "$DEV" ] && echo "  kubectl port-forward -n $NAMESPACE svc/${RELEASE_NAME}-kafka-ui 8080:80"
  [ -n "$DEV" ] && echo "  kubectl port-forward -n $NAMESPACE svc/${RELEASE_NAME}-nui 31311:31311"
fi
