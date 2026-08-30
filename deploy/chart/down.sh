#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Load .env.local if present
ENV_LOCAL="$SCRIPT_DIR/.env.local"
if [ -f "$ENV_LOCAL" ]; then
  set -a
  # shellcheck disable=SC1091
  source "$ENV_LOCAL"
  set +a
fi

RELEASE_NAME="${RELEASE_NAME:-aas-stream-adapter}"
NAMESPACE="${NAMESPACE:-default}"

usage() {
  cat <<EOF
Usage: ${0##*/} [--name NAME] [--namespace NS]

Uninstall aas-stream-adapter Helm release.

Options:
  --name NAME       Helm release name (default: aas-stream-adapter)
  --namespace NS    Kubernetes namespace (default: default)
  -h, --help        Show this help
EOF
  exit 1
}

while [ $# -gt 0 ]; do
  case "$1" in
    --name)
      shift
      RELEASE_NAME="$1"
      ;;
    --namespace)
      shift
      NAMESPACE="$1"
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

echo "Uninstalling aas-stream-adapter..."
echo "  Release:   $RELEASE_NAME"
echo "  Namespace: $NAMESPACE"
echo ""

set -x
helm uninstall "$RELEASE_NAME" --namespace "$NAMESPACE"
set +x

echo ""
echo "Release '$RELEASE_NAME' removed."
echo ""
echo "Note: PVCs (persistent volumes) are not deleted automatically."
echo "To remove data: kubectl delete pvc -n $NAMESPACE -l app.kubernetes.io/instance=$RELEASE_NAME"
