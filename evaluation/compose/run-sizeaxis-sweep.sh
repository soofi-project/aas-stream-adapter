#!/usr/bin/env bash
# Driver for the submodel-size axis (second stage of the commit-to-broker
# measurement). Ad hoc: tied to the pre-seeded snapshots and ports of the
# original sweep.
#
# Runs all 12 cells (2 backends x 3 sizes x 2 placements) against the
# pre-seeded axis-8.8k/axis-50k/axis-200k snapshots, REPEATS=5 each,
# sequentially (compose can only run one stack at a time on these ports).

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

sizes=("8.8k:8800:axis-8.8k" "50k:50000:axis-50k" "200k:200000:axis-200k")

for arm in mongo-kafka-c2b postgres-kafka; do
  for s in "${sizes[@]}"; do
    IFS=: read -r label bytes snap <<< "$s"
    run_cell "$arm" "$label" "$bytes" "$snap" ""
    run_cell "$arm" "$label" "$bytes" "$snap" "nested"
  done
done

echo "=== $(date -u +%Y-%m-%dT%H:%M:%SZ) ALL CELLS DONE ==="
