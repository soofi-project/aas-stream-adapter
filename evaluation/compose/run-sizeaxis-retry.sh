#!/usr/bin/env bash
# Retry of the 4 postgres-kafka cells that failed on a transient Docker Hub
# DNS blip during the size-axis sweep (auth.docker.io lookup failure).
set -uo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../.." || exit 1
probe="urn:synthetic:writepath:submodel:000009:00"

run_cell() {
  local arm="$1" label="$2" bytes="$3" snapshot="$4" workload="$5"
  echo "=== $(date -u +%Y-%m-%dT%H:%M:%SZ) START ${arm} size=${label} workload=${workload:-value-sweep} ==="
  if [ -n "$workload" ]; then
    ORDERING_WORKLOAD="$workload" SNAPSHOT_NAME="$snapshot" SIZE_BYTES="$bytes" SIZE_LABEL="$label" \
      REPEATS=5 evaluation/compose/run-ordering.sh "$arm" "$probe"
  else
    SNAPSHOT_NAME="$snapshot" SIZE_BYTES="$bytes" SIZE_LABEL="$label" \
      REPEATS=5 evaluation/compose/run-ordering.sh "$arm" "$probe"
  fi
  status=$?
  echo "=== $(date -u +%Y-%m-%dT%H:%M:%SZ) DONE(${status}) ${arm} size=${label} workload=${workload:-value-sweep} ==="
}

run_cell postgres-kafka "50k" "50000" "axis-50k" ""
run_cell postgres-kafka "50k" "50000" "axis-50k" "nested"
run_cell postgres-kafka "200k" "200000" "axis-200k" ""
run_cell postgres-kafka "200k" "200000" "axis-200k" "nested"

echo "=== $(date -u +%Y-%m-%dT%H:%M:%SZ) RETRY DONE ==="
