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
# One caveat on that last point, which matters when reporting the spread:
# nothing is restored between repeats, and pre-image retention defaults to
# 3600 s, so on mongo-c2b repeat k runs against a pre-image collection holding
# k-1 sweeps' worth of accumulated pre-images. If the per-repeat series trends
# monotonically instead of scattering, the min-max range is a drift range and
# not run-to-run noise. Check the series before publishing it as dispersion;
# lowering WRITEPATH_PREIMAGE_RETENTION_SEC toward the sweep duration is the
# lever if it does drift.
#
# Usage:
#   run-arm.sh <arm> <targets-file>
#
#   <arm>           mongo-c0 | mongo-c1 | mongo-c2a | mongo-c2b
#                   postgres-c0 | postgres-c1 | postgres-c2 | postgres-c3
#                   (C3 = C2 plus BaSyx Go's outbox on its own topic, #302)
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
#   WRITEPATH_OUT   where the measured repeats go. Default is a fresh
#                   writepath/results/<arm>_<UTC timestamp>/ per invocation:
#                   the aggregator groups on the arm label alone, so a leftover
#                   file from an earlier run of the same arm would otherwise
#                   join this run's median. Override only to collect several
#                   invocations deliberately.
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
[[ "$REPEATS" =~ ^0*[1-9][0-9]*$ ]] || die "REPEATS must be a positive integer, got '$REPEATS'"

# Stamps this invocation's results directory, so repeats of one run stay
# separable from an earlier run of the same arm.
run_id="$(date -u +%Y%m%dT%H%M%SZ)"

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
  postgres-c1) files=("${base[@]}" "${limits[@]}"
                    -f evaluation/compose/docker-compose.writepath.postgres-c1.yml "${dataset[@]}") ;;
  postgres-c2) files=("${base[@]}" "${limits[@]}"
                    -f evaluation/compose/docker-compose.writepath.postgres-c2.yml "${dataset[@]}") ;;
  postgres-c3) files=("${base[@]}" "${limits[@]}"
                    -f evaluation/compose/docker-compose.writepath.postgres-c2.yml
                    -f evaluation/compose/docker-compose.postgres-outbox.yml "${dataset[@]}") ;;
  *) die "unknown arm '$arm'" ;;
esac

case "$arm" in
  mongo-c2a|mongo-c2b|postgres-c2|postgres-c3) adapter_service=adapter-submodel ;;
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
  if [[ "$backend" == postgres ]]; then
    # The adapter seeds its replica before it streams — minutes at 40k
    # shells. "replica ready" is logged once the slot exists and the copy is
    # in place.
    step "waiting for the adapter's replica (cold start)"
    deadline=$((SECONDS + ${REPLICA_READY_TIMEOUT:-1800}))
    until docker logs aas-adapter-submodel 2>&1 | grep -q '"msg":"postgres: replica ready"'; do
      if [[ "$(docker inspect -f '{{.State.Running}}' aas-adapter-submodel 2>/dev/null)" != "true" ]]; then
        docker logs --tail 40 aas-adapter-submodel >&2 || true
        die "the adapter stopped before its replica was ready"
      fi
      (( SECONDS > deadline )) && die "the adapter's replica was not ready within ${REPLICA_READY_TIMEOUT:-1800}s"
      sleep 5
    done
  else
    sleep 15
  fi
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
  go test ./writepath/ -count=1 -tags=integration -run TestWritePathSweep -timeout 0 >/dev/null

# Each repeat writes its own result file under the same arm label; the
# aggregator groups them by that label. Nothing is restarted or restored
# between repeats — that is the point, the stack stays warm and identical.
#
# The repeats go into a directory of their own rather than the shared default.
# The aggregator groups purely on the arm label, so a leftover file from an
# earlier run of the same arm would silently join this run's median and turn
# two unrelated stacks into a "dispersion". One directory per invocation makes
# the set that belongs together explicit.
run_out="${WRITEPATH_OUT:-${repo_root}/evaluation/writepath/results/${arm}_${run_id}}"
mkdir -p "$run_out"

for ((i = 1; i <= REPEATS; i++)); do
  step "measured sweep ${i}/${REPEATS}"
  # Two things are going on here. The `|| true` covers the grep alone: without
  # it a repeat whose output happened not to match would trip pipefail and kill
  # the remaining repeats over nothing. Running the pipeline as an `if`
  # condition covers the sweep: `set -e` is suspended there, so a failed repeat
  # reaches the die below with a usable message instead of aborting silently —
  # and it does still stop the arm, rather than quietly lowering k.
  if ! env "${common[@]}" WRITEPATH_CONFIG="$arm" WRITEPATH_OUT="$run_out" \
    go test ./writepath/ -count=1 -tags=integration -run TestWritePathSweep -v -timeout 0 \
    | { grep -E "N=|result written|FAIL|^ok" || true; }; then
    die "repeat ${i}/${REPEATS} of ${arm} failed; the ${arm} results so far are in ${run_out} and are NOT a complete set"
  fi
done

if [[ "$arm" == postgres-c1 || "$arm" == postgres-c3 ]]; then
  # BaSyx Go's outbox must still deliver at the end of the run: if Kafka had
  # stopped taking its events, the rows would pile up and the arm would have
  # measured an outbox that never empties. Allow the dispatcher to catch up.
  step "checking that BaSyx Go's outbox drained"
  deadline=$((SECONDS + ${OUTBOX_DRAIN_TIMEOUT:-300}))
  while :; do
    pending="$(docker exec aas-postgresql psql -U "$(env_value POSTGRES_USER)" -d "$(env_value POSTGRES_DB)" -Atc 'SELECT count(*) FROM event_outbox')" \
      || die "could not read event_outbox; the ${arm} results in ${run_out} are NOT verified"
    [[ "$pending" == 0 ]] && break
    (( SECONDS > deadline )) && die "event_outbox still holds ${pending} rows after ${OUTBOX_DRAIN_TIMEOUT:-300}s: the outbox stopped delivering, the ${arm} results in ${run_out} are NOT valid"
    sleep 5
  done
fi

step "done — ${REPEATS} measured sweep(s) in ${run_out}"
