#!/usr/bin/env bash
# Diagnostic: re-run mongo-kafka-c2b at 200 kB (pre-images ON, the slow arm)
# with docker stats sampled concurrently for the adapter and mongo
# containers, to check whether the adapter is CPU/memory saturated during
# the multi-second-latency window.
set -uo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../.." || exit 1
probe="urn:synthetic:writepath:submodel:000009:00"

# Sampler in the background, timestamped, until we kill it.
( while true; do
    echo "--- $(date -u +%Y-%m-%dT%H:%M:%S.%3NZ) ---"
    docker stats --no-stream --format '{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}' aas-adapter-submodel aas-mongo 2>/dev/null
    sleep 1
  done ) > /tmp/c2b-200k-docker-stats.log 2>&1 &
sampler_pid=$!
echo "sampler pid: $sampler_pid"

SNAPSHOT_NAME=axis-200k SIZE_BYTES=200000 SIZE_LABEL=200k REPEATS=1 \
  evaluation/compose/run-ordering.sh mongo-kafka-c2b "$probe"
status=$?

kill "$sampler_pid" 2>/dev/null
echo "=== $(date -u +%Y-%m-%dT%H:%M:%SZ) DONE(${status}) ==="
