#!/usr/bin/env bash
# Diagnostic: re-run mongo-kafka-c2b at 200 kB with
# internalDocumentSourceCursorBatchSizeBytes raised from its 4 MB default to
# 64 MB, set on the fresh mongod instance before the adapter starts, to test
# whether the change-stream cursor's internal batch cap is the backlog cause.
# REPEATS=5 measured runs, matching the original size-axis methodology.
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

# down -v can lose a race against a crash-looping container's
# `restart: unless-stopped` policy and silently leave it running (seen: Kafka
# survived five hours of down -v calls this way, serving a stale checkpoint
# topic that then crash-loops the adapter with InvalidResumeToken). Force-
# remove every container this project's compose files could have created, by
# name, so the run never inherits state from a previous one.
docker rm -f aas-mongo aas-kafka aas-environment aas-adapter-submodel \
  aas-mongo-preimage-retention aas-mongo-keyfile-init aas-mongo-init-replicaset \
  >/dev/null 2>&1 || true

echo "### up (no adapter)"
export WRITEPATH_DATASET_DIR="${TMPDIR:-/tmp}/ordering-empty-seed"
mkdir -p "$WRITEPATH_DATASET_DIR"
compose up -d mongo aas-environment kafka mongo-preimage-retention >/dev/null

echo "### waiting for API"
until curl -sf -o /dev/null "http://localhost:8081/shells?limit=1" 2>/dev/null; do sleep 5; done

echo "### restoring axis-200k"
evaluation/compose/seed-snapshot.sh restore mongo axis-200k

echo "### raising internalDocumentSourceCursorBatchSizeBytes to 64MB"
docker exec aas-mongo mongosh --quiet -u "$(grep -E '^MONGODB_ROOT_USER=' deploy/compose/.env | cut -d= -f2)" \
  -p "$(grep -E '^MONGODB_ROOT_PASSWORD=' deploy/compose/.env | cut -d= -f2)" --authenticationDatabase admin \
  --eval "db.adminCommand({setParameter:1, internalDocumentSourceCursorBatchSizeBytes:67108864})"

echo "### starting the adapter (only now)"
export ADAPTER_IMAGE_VERSION="${ADAPTER_IMAGE_VERSION:-$(git rev-parse --short HEAD)}"
compose up -d --build mongo aas-environment kafka mongo-preimage-retention adapter-submodel >/dev/null
sleep 15

# Sampler in the background.
( while true; do
    echo "--- $(date -u +%Y-%m-%dT%H:%M:%S.%3NZ) ---"
    docker stats --no-stream --format '{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}' aas-adapter-submodel aas-mongo 2>/dev/null
    sleep 1
  done ) > /tmp/c2b-200k-bigbatch-docker-stats.log 2>&1 &
sampler_pid=$!

cd "${repo_root}/evaluation"
mongo_uri="mongodb://$(grep -E '^MONGODB_ROOT_USER=' ../deploy/compose/.env | cut -d= -f2):$(grep -E '^MONGODB_ROOT_PASSWORD=' ../deploy/compose/.env | cut -d= -f2)@localhost:27017/$(grep -E '^MONGODB_DATABASE=' ../deploy/compose/.env | cut -d= -f2)?authSource=admin&directConnection=true"
out_dir="${repo_root}/evaluation/ordering/results/mongo-kafka-c2b-200k-bigbatch"

for i in 1 2 3 4 5; do
  echo "### measured run ${i}/5"
  env ORDERING_BASYX_URL="http://localhost:8081" ORDERING_TRANSPORT=kafka \
      ORDERING_CONCURRENCY="1,10" ORDERING_OPS=500 ORDERING_SETTLE=15s \
      ORDERING_SUBMODEL_BYTES=200000 \
      ORDERING_CONFIG="mongo-kafka-c2b-200k-bigbatch" \
      ORDERING_OUT="$out_dir" \
      ORDERING_MONGODB_URI="$mongo_uri" \
      ORDERING_SUBMODEL_ID="urn:synthetic:writepath:submodel:000009:00" \
    go test ./ordering/ -count=1 -tags=integration -run TestOrderingRun -v -timeout 0 \
    | grep -E "N=|gate|latency|result written|FAIL|^ok"
done
status=$?

kill "$sampler_pid" 2>/dev/null
echo "=== $(date -u +%Y-%m-%dT%H:%M:%SZ) DONE(${status}) ==="
