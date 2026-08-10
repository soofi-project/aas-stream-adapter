#!/usr/bin/env bash
# Run one write-path arm end to end.
#
# This is the executable form of the protocol that README.md describes in
# prose. It exists because two of its steps are not optional and are easy to
# get wrong by hand:
#
#   * the adapter must start AFTER the data is in place, or the restore floods
#     the change stream / WAL before the measurement begins;
#   * a full sweep must be DISCARDED before the measured one, or the numbers
#     carry JVM warm-up instead of the effect (factor 2.3 in throughput between
#     run 1 and run 2 of the same configuration, then stable within 1.3%);
#   * the measured sweep must be REPEATED, or the tails are unusable — a single
#     sweep per arm cannot separate a real tail effect from run-to-run noise,
#     and single-run p95/p99 deltas turned out to be noise in places. The
#     repeats come after the discarded sweep, on the same warm process, so what
#     they capture is run-to-run variance rather than warm-up.
#
# Usage:
#   run-arm.sh <arm> <targets-file>
#
#   <arm>           mongo-c0 | mongo-c1 | mongo-c2a | mongo-c2b
#                   postgres-c0 | postgres-c2
#   <targets-file>  JSON working set, see ../dataset (WriteTargets). Discovery
#                   is not usable at evaluation scale on MongoDB.
#
# Sequence: down -v, bring the arm up without the adapter, restore the seed
# snapshot, start the adapter, discard one sweep, then measure REPEATS sweeps.
#
# Environment:
#   REPEATS         measured sweeps per arm (default 5). The aggregator reports
#                   the median across them with the min-max range. A sweep is
#                   ~25 s, so the repeats are cheap next to dataset preparation;
#                   set REPEATS=1 only for a smoke run, which yields a report
#                   with no dispersion.
#   SNAPSHOT_NAME   snapshot to restore (default "synthetic")
#   SEED_DIR        host folder mounted as the AASX seed. Default: an empty
#                   directory, so the repository boots empty and is filled from
#                   the snapshot. Point it at an AASX folder for the
#                   preconfig-loader path instead.
#   WARMUP_OUT      where the discarded sweep's result goes (default: a temp
#                   dir; it is thrown away either way)
#   Everything else is passed through to the harness — see README.md.

set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
compose_dir="${repo_root}/evaluation/compose"

die() { echo "run-arm: $*" >&2; exit 1; }
step() { echo "### $arm: $*" >&2; }

# env_value reads KEY from deploy/compose/.env, stripping the inline comments
# that file uses.
env_value() {
  local line
  line="$(grep -E "^$1=" "${repo_root}/deploy/compose/.env" | head -n1)" || true
  [[ -n "$line" ]] || die "$1 not set in deploy/compose/.env"
  line="${line#*=}"; line="${line%%#*}"
  line="${line#"${line%%[![:space:]]*}"}"
  printf '%s' "${line%"${line##*[![:space:]]}"}"
}

arm="${1:-}"
targets="${2:-}"
[[ -n "$arm" ]] || die "usage: run-arm.sh <arm> <targets-file>"
[[ -n "$targets" && -f "$targets" ]] || die "targets file not found: ${targets:-<none>}"

# An empty seed folder by default: deploy/compose/aasx/ may hold local files,
# and BaSyx Java aborts startup on duplicate submodel ids across them. The
# dataset comes from the snapshot, not from the seed mount.
SEED_DIR="${SEED_DIR:-${TMPDIR:-/tmp}/writepath-empty-seed}"
mkdir -p "$SEED_DIR"

SNAPSHOT_NAME="${SNAPSHOT_NAME:-synthetic}"
WARMUP_OUT="${WARMUP_OUT:-${TMPDIR:-/tmp}/writepath-warmup-results}"

REPEATS="${REPEATS:-5}"
[[ "$REPEATS" =~ ^[1-9][0-9]*$ ]] || die "REPEATS must be a positive integer, got '$REPEATS'"

case "$arm" in
  mongo-*)
    backend=mongo
    url="${WRITEPATH_BASYX_URL:-http://localhost:8081}"
    profiles=(--profile aas-java-mongo --profile kafka)
    services=(mongo aas-environment kafka mongo-preimage-retention)
    ;;
  postgres-*)
    backend=postgres
    # BaSyx Go publishes 8082 on host port 8091, not 8081.
    url="${WRITEPATH_BASYX_URL:-http://localhost:8091}"
    profiles=(--profile aas-go-postgres --profile kafka)
    services=(postgresql aas-environment-go kafka)
    ;;
  *) die "unknown arm '$arm'" ;;
esac

# Overlay stack per arm. deploy/compose/docker-compose.yml MUST come first:
# Compose resolves relative bind mounts and build contexts against the first
# file's directory.
base=(-f deploy/compose/docker-compose.yml)
limits=(-f evaluation/compose/docker-compose.writepath.limits.yml)
preimg=(-f evaluation/compose/docker-compose.writepath.preimage-retention.yml)
dataset=(-f evaluation/compose/docker-compose.writepath.dataset.yml)
adapter_base=(-f deploy/compose/docker-compose.adapter.mongo-kafka.yml)
mongo_adapter=(-f evaluation/compose/docker-compose.writepath.mongo-adapter.yml)

case "$arm" in
  mongo-c0)  files=("${base[@]}" "${limits[@]}" "${preimg[@]}" "${dataset[@]}") ;;
  mongo-c1)  files=("${base[@]}" "${limits[@]}" "${preimg[@]}" "${dataset[@]}"
                    -f evaluation/compose/docker-compose.writepath.mongo-c1.yml) ;;
  mongo-c2a) files=("${base[@]}" "${adapter_base[@]}" "${limits[@]}" "${preimg[@]}" "${mongo_adapter[@]}"
                    -f evaluation/compose/docker-compose.writepath.mongo-c2a.yml "${dataset[@]}") ;;
  mongo-c2b) files=("${base[@]}" "${adapter_base[@]}" "${limits[@]}" "${preimg[@]}" "${mongo_adapter[@]}"
                    -f evaluation/compose/docker-compose.writepath.mongo-c2b.yml "${dataset[@]}") ;;
  postgres-c0) files=("${base[@]}" "${limits[@]}"
                    -f evaluation/compose/docker-compose.writepath.postgres-c0.yml "${dataset[@]}") ;;
  postgres-c2) files=("${base[@]}" "${limits[@]}"
                    -f evaluation/compose/docker-compose.writepath.postgres-c2.yml "${dataset[@]}") ;;
esac

case "$arm" in
  mongo-c2a|mongo-c2b|postgres-c2) adapter_service=adapter-submodel ;;
  *) adapter_service="" ;;
esac

cd "$repo_root"
# ADAPTER_IMAGE_VERSION lives in up.sh, not .env, so a plain `docker compose`
# invocation would leave the image tag empty.
export ADAPTER_IMAGE_VERSION="${ADAPTER_IMAGE_VERSION:-$(git rev-parse --short HEAD)}"
export WRITEPATH_DATASET_DIR="$SEED_DIR"

compose() { MSYS_NO_PATHCONV=1 docker compose "${files[@]}" --env-file deploy/compose/.env "${profiles[@]}" "$@"; }

step "down -v (mandatory between arms: stale Kafka topics, leftover pre-image flags)"
compose down -v --remove-orphans >/dev/null 2>&1 || true

step "up without the adapter"
compose up -d "${services[@]}" >/dev/null

step "waiting for the API at $url"
until curl -sf -o /dev/null "${url}/shells?limit=1" 2>/dev/null; do sleep 5; done

step "restoring the '$SNAPSHOT_NAME' snapshot"
"${compose_dir}/seed-snapshot.sh" restore "$backend" "$SNAPSHOT_NAME"

if [[ -n "$adapter_service" ]]; then
  step "starting the adapter (only now — after the data is in place)"
  compose up -d --build "${services[@]}" "$adapter_service" >/dev/null
  sleep 15
fi

cd "${repo_root}/evaluation"
# The amplification probe is skipped when its connection string is empty, so
# passing it is what turns the DB-side counters on. Credentials come from
# deploy/compose/.env; override the two variables to point elsewhere.
common=(
  WRITEPATH_TARGETS="$targets"
  WRITEPATH_BASYX_URL="$url"
  WRITEPATH_PREIMAGE_RETENTION_SEC="${WRITEPATH_PREIMAGE_RETENTION_SEC:-3600}"
)
case "$backend" in
  mongo)
    common+=(WRITEPATH_MONGODB_URI="${WRITEPATH_MONGODB_URI:-mongodb://$(env_value MONGODB_ROOT_USER):$(env_value MONGODB_ROOT_PASSWORD)@localhost:27017/$(env_value MONGODB_DATABASE)?authSource=admin&directConnection=true}")
    ;;
  postgres)
    common+=(WRITEPATH_POSTGRES_DSN="${WRITEPATH_POSTGRES_DSN:-postgres://$(env_value POSTGRES_USER):$(env_value POSTGRES_PASSWORD)@localhost:5432/$(env_value POSTGRES_DB)?sslmode=disable}")
    ;;
esac

step "discarded warmup sweep (NOT a measurement — see the JVM warm-up finding)"
env "${common[@]}" WRITEPATH_CONFIG="${arm}-warmup" WRITEPATH_OUT="$WARMUP_OUT" \
  go test ./writepath/ -tags=integration -run TestWritePathSweep -timeout 0 >/dev/null

# Each repeat writes its own result file under the same arm label; the
# aggregator groups them by that label. Nothing is restarted or restored
# between repeats — that is the point, the stack stays warm and identical.
for i in $(seq 1 "$REPEATS"); do
  step "measured sweep ${i}/${REPEATS}"
  env "${common[@]}" WRITEPATH_CONFIG="$arm" \
    go test ./writepath/ -tags=integration -run TestWritePathSweep -v -timeout 0 \
    | grep -E "N=|result written|FAIL|^ok"
done
