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
Usage: ${0##*/} [--source SOURCE] --sink SINK [--dev] [--infra]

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
  --infra           Deploy infrastructure (PostgreSQL/NATS/Kafka) as subcharts.
                    Auto-sets SOURCE_URI/SINK_URL if not provided.
  --dev             Enable dev tools (Kafka UI, NUI)
  --dry-run         Render templates only, do not install
  -h, --help        Show this help

Environment (set in .env.local or export before running):
  SOURCE_URI        Database connection string (sensitive, optional with --infra)
  SINK_URL          Broker connection string (sensitive, optional with --infra)

Examples:
  # External DB/broker (production)
  ${0##*/} --source mongo --sink nats

  # In-cluster infra (testing)
  ${0##*/} --source postgres --sink nats --infra

  # Full test stack (infra + dev tools)
  ${0##*/} --source postgres --sink kafka --infra --dev
EOF
  exit 1
}

# ── Parse arguments ──────────────────────────────────────────────────────
SOURCE=""
SINK=""
DEV=""
INFRA=""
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
    --infra)
      INFRA="true"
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

# ── Auto-configure SOURCE_URI/SINK_URL when using --infra ────────────────
if [ -n "$INFRA" ]; then
  # PostgreSQL infra → auto-set SOURCE_URI
  if [ "$SOURCE" = "postgres" ] && [ -z "${SOURCE_URI:-}" ]; then
    SOURCE_URI="postgresql://postgres:postgresPassword@${RELEASE_NAME}-postgresql.${NAMESPACE}.svc.cluster.local:5432/aas-env"
  fi
  # NATS infra → auto-set SINK_URL
  if [ "$SINK" = "nats" ] && [ -z "${SINK_URL:-}" ]; then
    SINK_URL="nats://${RELEASE_NAME}-nats.${NAMESPACE}.svc.cluster.local:4222"
  fi
  # Kafka infra → auto-set SINK_URL (Strimzi default cluster name)
  if [ "$SINK" = "kafka" ] && [ -z "${SINK_URL:-}" ]; then
    SINK_URL="kafka://${RELEASE_NAME}-kafka-kafka-bootstrap.${NAMESPACE}.svc.cluster.local:9092"
  fi
fi

# Validate required values
if [ -z "${SOURCE_URI:-}" ]; then
  echo "Error: SOURCE_URI not set. Set it in .env.local, export, or use --infra." >&2
  exit 1
fi
if [ -z "${SINK_URL:-}" ]; then
  echo "Error: SINK_URL not set. Set it in .env.local, export, or use --infra." >&2
  exit 1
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
[ -n "$INFRA" ] && echo "  Infra:    enabled (in-cluster DB/broker)"
[ -n "$DEV" ] && echo "  Dev tools: enabled (Kafka UI, NUI)"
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
if [ -n "$INFRA" ]; then
  if [ "$SOURCE" = "postgres" ]; then
    HELM_ARGS+=(-f "$CHART_DIR/values-postgres-db.yaml")
  fi
  if [ "$SINK" = "nats" ]; then
    HELM_ARGS+=(-f "$CHART_DIR/values-nats-broker.yaml")
  fi
  if [ "$SINK" = "kafka" ]; then
    HELM_ARGS+=(-f "$CHART_DIR/values-kafka-broker.yaml")
  fi
fi

# Add dev tools values
if [ -n "$DEV" ]; then
  HELM_ARGS+=(-f "$CHART_DIR/values-dev.yaml")
fi

# Add dry-run
if [ -n "$DRY_RUN" ]; then
  HELM_ARGS+=("$DRY_RUN")
fi

set -x
helm "${HELM_ARGS[@]}"
set +x

if [ -z "$DRY_RUN" ]; then
  echo ""
  echo "Stack is up. Check status:"
  echo "  kubectl get pods -n $NAMESPACE -l app.kubernetes.io/instance=$RELEASE_NAME"
  echo "  kubectl logs -n $NAMESPACE -l app.kubernetes.io/instance=$RELEASE_NAME -f"
fi
