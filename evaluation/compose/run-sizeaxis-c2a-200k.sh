#!/usr/bin/env bash
# Diagnostic: re-run the 200 kB size-axis cells (top-level + nested) with
# pre-image capture OFF (c2a) instead of ON (c2b), to check whether the
# unexplained multi-second latency jump at 200 kB is specific to pre-image
# resolution.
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

run_cell mongo-kafka-c2a "200k" "200000" "axis-200k" ""
run_cell mongo-kafka-c2a "200k" "200000" "axis-200k" "nested"

echo "=== $(date -u +%Y-%m-%dT%H:%M:%SZ) C2A-200K DONE ==="
