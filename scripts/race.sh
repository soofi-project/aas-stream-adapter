#!/usr/bin/env bash
# scripts/race.sh — run go test -race in a Docker container
#
# Usage:
#   ./scripts/race.sh                        # unit tests (./...)
#   ./scripts/race.sh ./internal/...         # specific packages, unit
#   ./scripts/race.sh --integration          # unit + integration (./...)
#   ./scripts/race.sh --integration ./pkg/   # specific packages, integration
#
# The race detector requires cgo (CGO_ENABLED=1). The golang Docker image
# ships a C compiler so this works without installing anything on the host.
# For integration tests the Docker socket is mounted so testcontainers
# can start sibling containers.

set -euo pipefail

cd "$(dirname "$0")/.."
REPO_ROOT="$PWD"

# Git Bash (MSYS/MinGW) on Windows mangles Unix-style paths passed to
# native Windows programs like docker.exe.  MSYS_NO_PATHCONV=1 disables
# that.  On WSL or native Linux it's harmless.
case "$(uname -s)" in
  MINGW*|MSYS*|CYGWIN*)
    export MSYS_NO_PATHCONV=1
    REPO_ROOT=$(cygpath -w "$PWD")
    ;;
esac

GO_VERSION="1.27.4"
IMAGE="golang:${GO_VERSION}"

# Cache volumes speed up repeated runs (Docker creates them on first use).
CACHE_ROOT="/root/.cache/go-build"
MODULE_ROOT="/go/pkg/mod"

# ---- Parse arguments ----
INTEGRATION=false
RACE_ARGS=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --integration|-i) INTEGRATION=true; shift ;;
    *) RACE_ARGS+=("$1"); shift ;;
  esac
done

TARGET="${RACE_ARGS[*]:-./...}"

# ---- Build docker run args ----
DOCKER_ARGS=(
  --rm
  -v "${REPO_ROOT}:/workspace"
  -w /workspace
  -v "gomodcache-${GO_VERSION}:${MODULE_ROOT}"
  -v "gobuildcache-${GO_VERSION}:${CACHE_ROOT}"
)

GO_TEST_ARGS=(-race)

if [ "$INTEGRATION" = true ]; then
  DOCKER_ARGS+=(
    -v /var/run/docker.sock:/var/run/docker.sock
    -e TESTCONTAINERS_RYUK_DISABLED=true
    -e TESTCONTAINERS_HOST_OVERRIDE=host.docker.internal
  )
  # The race detector slows the integration packages by about a third, and
  # internal/source/postgres/pgsource already needs about 9 minutes without
  # it: go test's default 10m package timeout would cut it off.
  GO_TEST_ARGS+=(-tags=integration -timeout=60m)
fi

# ---- Run ----
echo "# go test ${GO_TEST_ARGS[*]} ${TARGET}"
echo "# image: ${IMAGE}"
echo ""

exec docker run "${DOCKER_ARGS[@]}" "${IMAGE}" go test "${GO_TEST_ARGS[@]}" ${TARGET}
