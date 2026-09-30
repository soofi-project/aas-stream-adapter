#!/usr/bin/env bash
# Diagnostic: time raw PATCH .../$value against BaSyx Java directly, no
# adapter/CDC in the loop, at each size-axis snapshot size. Checks whether
# the MongoDB 200 kB latency jump originates in BaSyx itself.
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$repo_root"

base=(-f deploy/compose/docker-compose.yml)
adapter_base=(-f deploy/compose/docker-compose.adapter.mongo-kafka.yml)
limits=(-f evaluation/compose/docker-compose.writepath.limits.yml)
preimg=(-f evaluation/compose/docker-compose.writepath.preimage-retention.yml)
mongo_adapter=(-f evaluation/compose/docker-compose.writepath.mongo-adapter.yml)
preimage_file=(-f evaluation/compose/docker-compose.writepath.mongo-c2b.yml)
ordering_file=(-f evaluation/compose/docker-compose.ordering.kafka.yml)
dataset=(-f evaluation/compose/docker-compose.writepath.dataset.yml)
files=("${base[@]}" "${adapter_base[@]}" "${limits[@]}" "${preimg[@]}" "${mongo_adapter[@]}" "${preimage_file[@]}" "${ordering_file[@]}" "${dataset[@]}")
profiles=(--profile aas-java-mongo --profile kafka)

compose() { MSYS_NO_PATHCONV=1 docker compose "${files[@]}" --env-file deploy/compose/.env "${profiles[@]}" "$@"; }

echo "### down -v"
compose down -v --remove-orphans >/dev/null 2>&1 || true

echo "### up (no adapter)"
export WRITEPATH_DATASET_DIR="${TMPDIR:-/tmp}/ordering-empty-seed"
mkdir -p "$WRITEPATH_DATASET_DIR"
compose up -d mongo aas-environment kafka mongo-preimage-retention >/dev/null

echo "### waiting for API"
until curl -sf -o /dev/null "http://localhost:8081/shells?limit=1" 2>/dev/null; do sleep 5; done

probe="urn:synthetic:writepath:submodel:000009:00"

for pair in "8.8k:axis-8.8k" "50k:axis-50k" "200k:axis-200k"; do
  label="${pair%%:*}"
  snap="${pair##*:}"
  echo "=== $(date -u +%Y-%m-%dT%H:%M:%SZ) size=${label} ==="
  evaluation/compose/seed-snapshot.sh restore mongo "$snap"
  (cd evaluation && BARE_BASYX_URL="http://localhost:8081" BARE_SUBMODEL_ID="$probe" \
    go test ./ordering/ -tags=integration -run TestBareBasyxProbeLatency -v -timeout 0) 2>&1 | grep -E "BARE |FAIL|PASS|ok"
done

echo "### done"
