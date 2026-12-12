#!/usr/bin/env bash
# Run one ordering/latency arm end to end.
#
# The sibling of run-arm.sh, for the second evaluation on the same overlays.
# Same protocol, same reasons — the two steps that are not optional and easy to
# get wrong by hand are identical:
#
#   * the adapter must start AFTER the data is in place, or the restore floods
#     the change stream / WAL before the measurement begins;
#   * the measured run must be REPEATED, or a single sweep cannot separate a
#     real effect from run-to-run noise. The write-path evaluation found
#     single-run p95/p99 deltas that turned out to be noise; there is no reason
#     the latency tails would behave better.
#
# One difference from run-arm.sh, and it is deliberate: there is no discarded
# warm-up run. The write-path arms need one because they measure the JVM's
# client-observed latency, which is a factor 2.3 off on a cold process. What is
# measured here is the publish path of a warm stack, and the harness runs a
# single-session sanity gate before every sweep anyway — that gate is the first
# load the stack sees and is not scored into the sweep. Set WARMUP=1 to run a
# full discarded sweep first if an arm turns out to need it.
#
# Usage:
#   run-ordering.sh <arm> [submodel-id]
#
#   <arm>          mongo-kafka-c2a | mongo-kafka-c2b | mongo-mqtt-c2b | mongo-nats-c2b
#                  postgres-kafka | postgres-kafka-noindex | postgres-kafka-outbox | postgres-mqtt
#
#                  The kafka arms come in pairs whose difference is a
#                  correctness mechanism, and only the pair means anything:
#
#                    postgres-kafka       content from the replica (correct)
#                    postgres-kafka-noindex  content read live     (degraded)
#
#                  postgres-kafka-outbox is not half of a pair: it adds BaSyx
#                  Go's own outbox (topic basyx-outbox-events) as a second arm
#                  next to the adapter, under the PCN workload (L-on, #302).
#                  Its baseline is postgres-kafka with ORDERING_WORKLOAD=pcn
#                  (L-off): the adapter alone on the same workload. Run both
#                  at the same fixed write rate (ORDERING_RATE, one value per
#                  concurrency level): in closed loop the outbox slows every
#                  POST, so L-on would write at a lower rate than L-off and
#                  the adapter would see a different arrival rate in each.
#                    mongo-kafka-c2b      pre-images on       (correct)
#                    mongo-kafka-c2a      pre-images off      (degraded)
#
#                  postgres-mqtt and mongo-nats-c2b are not halves of a pair
#                  either. postgres-mqtt is postgres-kafka with the adapter's
#                  sink on MQTT (QoS 1), the adapter alone against the ground
#                  truth. mongo-nats-c2b is the adapter alone over NATS
#                  (JetStream) on MongoDB: BaSyx Java has no NATS publisher, so
#                  there is no BaSyx arm.
#
#                  Run the degraded arms with ORDERING_WORKLOAD=rename or
#                  =delete: the value sweep never renames and never deletes, so
#                  it walks the identity path only in its easy case and both
#                  arms of a pair come back looking identical.
#   [submodel-id]  the probe submodel. Mandatory at dataset scale: discovery
#                  pages GET /submodels, which BaSyx Java cannot serve over a
#                  large repository. May also be given as ORDERING_SUBMODEL_ID.
#
# Sequence: down -v, bring the arm up without the adapter, restore the seed
# snapshot, start the adapter, then measure REPEATS runs.
#
# On PostgreSQL every repeat gets its own stack start (STACK_PER_REPEAT=1, the
# default there): the whole sequence above runs once per repeat. The latency
# of the PostgreSQL arms varies per stack start, in the replica's COMMIT and
# its fsync time (#225 diagnosis). Repeats on one stack share that start, so
# k repeats on one stack are one replicate and their range cannot show it.
# Each result file records its start (ORDERING_STACK_START), and the
# aggregated report flags a PostgreSQL label whose repeats shared one.
#
# Submodel-size axis (Stage 2 of the commit-to-broker measurement): the run is
# seeded once per dataset size and the stack rebuilt from that size's snapshot,
# so a size sweep is one invocation of this script per size, each with its own
# SNAPSHOT_NAME and SIZE_BYTES. The run label must then carry the size, or the
# aggregator would merge two sizes into one distribution — see SIZE_LABEL.
#
# Environment:
#   REPEATS         measured runs per arm (default 5)
#   STACK_PER_REPEAT  1 = a fresh stack start (down -v, restore, adapter start)
#                   before every repeat, 0 = all repeats on one stack. Default
#                   1 on PostgreSQL, 0 on MongoDB. With 1, WARMUP=1 is rejected:
#                   a discarded sweep per start would double the cost, and the
#                   sanity gate already takes the first load of every start.
#                   On PostgreSQL every repeat also writes the replica's
#                   pg_stat_wal delta over its run beside the result
#                   (wal-<i>.txt), with track_wal_io_timing switched on.
#   SNAPSHOT_NAME   snapshot to restore (default "synthetic")
#   SEED_DIR        host folder mounted as the AASX seed (default: an empty dir)
#   WARMUP          set to 1 to run one discarded sweep first
#   SIZE_BYTES      the dataset's target size in bytes for one submodel,
#                   passed on as ORDERING_SUBMODEL_BYTES. Must match the size
#                   the restored snapshot was seeded at.
#   SIZE_LABEL      suffix naming the size on the run label (default: SIZE_BYTES
#                   verbatim). Each size of a sweep needs its own label; the
#                   aggregator groups on the label alone. Use the byte value or
#                   a short form like 8.8k / 50k / 200k — anything that sorts
#                   and reads like a size.
#   ORDERING_OUT    where the measured repeats go. Default is a fresh
#                   ordering/results/<arm>_<UTC timestamp>/ per invocation: the
#                   aggregator groups on the run label alone, so a leftover file
#                   from an earlier run of the same arm would otherwise join
#                   this run's median and turn two unrelated stacks into a
#                   "dispersion".
#   INCLUDE_BRIDGE  set to 1, on a mongo-kafka-* arm, to also bring up
#                   cmd/bridge (docker-compose.bridge.mongo-kafka.yml)
#                   alongside the adapter and score it as a third arm
#                   (ArmBridge) in the same run — comparing basyx/adapter/
#                   bridge against one simultaneous load, same as the
#                   existing basyx-vs-adapter comparison. The bridge only
#                   routes elements a BasicEventElement observes; the harness
#                   creates one for the probe element itself (see
#                   ordering.ensureProbeBEE) once the bridge is up, since its
#                   live index maintainer picks it up off the change stream.
#   Everything else is passed through to the harness — see README.md.

set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
compose_dir="${repo_root}/evaluation/compose"

die() { echo "run-ordering: $*" >&2; exit 1; }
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
submodel_id="${2:-${ORDERING_SUBMODEL_ID:-}}"
[[ -n "$arm" ]] || die "usage: run-ordering.sh <arm> [submodel-id]"

SEED_DIR="${SEED_DIR:-${TMPDIR:-/tmp}/ordering-empty-seed}"
mkdir -p "$SEED_DIR"
SNAPSHOT_NAME="${SNAPSHOT_NAME:-synthetic}"

REPEATS="${REPEATS:-5}"
[[ "$REPEATS" =~ ^0*[1-9][0-9]*$ ]] || die "REPEATS must be a positive integer, got '$REPEATS'"

run_id="$(date -u +%Y%m%dT%H%M%SZ)"

base=(-f deploy/compose/docker-compose.yml)
limits=(-f evaluation/compose/docker-compose.writepath.limits.yml)
preimg=(-f evaluation/compose/docker-compose.writepath.preimage-retention.yml)
dataset=(-f evaluation/compose/docker-compose.writepath.dataset.yml)
mongo_adapter=(-f evaluation/compose/docker-compose.writepath.mongo-adapter.yml)
# bridge_base stays empty unless INCLUDE_BRIDGE=1 on a mongo-kafka-* arm (set
# below) — `set -u` needs it defined even when unused.
bridge_base=()

case "$arm" in
  mongo-kafka-c2a|mongo-kafka-c2b|mongo-mqtt-c2b|mongo-nats-c2b)
    backend=mongo
    url="${ORDERING_BASYX_URL:-http://localhost:8081}"
    services=(mongo aas-environment kafka mongo-preimage-retention)
    # Pre-images on (c2b) or off (c2a). The toggle is on the adapter's MongoDB
    # source, so it changes what the CDC arm has to do per event and is exactly
    # the knob a latency figure should be split on.
    case "$arm" in
      *-c2a) preimage_file=-f\ evaluation/compose/docker-compose.writepath.mongo-c2a.yml ;;
      *-c2b) preimage_file=-f\ evaluation/compose/docker-compose.writepath.mongo-c2b.yml ;;
    esac
    case "$arm" in
      mongo-kafka-*)
        transport=kafka
        profiles=(--profile aas-java-mongo --profile kafka)
        adapter_base=(-f deploy/compose/docker-compose.adapter.mongo-kafka.yml)
        ordering_file=(-f evaluation/compose/docker-compose.ordering.kafka.yml)
        # See INCLUDE_BRIDGE in the usage comment above.
        if [[ "${INCLUDE_BRIDGE:-0}" == "1" ]]; then
          bridge_base=(-f deploy/compose/docker-compose.bridge.mongo-kafka.yml)
        fi
        ;;
      mongo-mqtt-*)
        transport=mqtt
        profiles=(--profile aas-java-mongo --profile mqtt)
        adapter_base=(-f deploy/compose/docker-compose.adapter.mongo-mqtt.yml)
        ordering_file=(-f evaluation/compose/docker-compose.ordering.mqtt.yml)
        services=(mongo aas-environment mqtt mongo-preimage-retention)
        ;;
      mongo-nats-*)
        transport=nats
        profiles=(--profile aas-java-mongo --profile nats)
        adapter_base=(-f deploy/compose/docker-compose.adapter.mongo-nats.yml)
        ordering_file=(-f evaluation/compose/docker-compose.ordering.nats.yml)
        services=(mongo aas-environment nats mongo-preimage-retention)
        ;;
    esac
    # shellcheck disable=SC2206  # word splitting on preimage_file is intended
    files=("${base[@]}" "${adapter_base[@]}" "${bridge_base[@]}" "${limits[@]}" "${preimg[@]}"
           "${mongo_adapter[@]}" ${preimage_file} "${ordering_file[@]}" "${dataset[@]}")
    ;;
  postgres-kafka|postgres-kafka-noindex|postgres-kafka-outbox)
    backend=postgres
    transport=kafka
    # BaSyx Go publishes 8082 on host port 8091, not 8081.
    url="${ORDERING_BASYX_URL:-http://localhost:8091}"
    profiles=(--profile aas-go-postgres --profile kafka)
    services=(postgresql aas-environment-go kafka)
    files=("${base[@]}" "${limits[@]}"
           -f evaluation/compose/docker-compose.writepath.postgres-c2.yml
           -f evaluation/compose/docker-compose.ordering.postgres.yml "${dataset[@]}")
    # The degraded half of the PostgreSQL pair: same stack, content read live.
    # Appended last so its SOURCE_CONTENT_READ wins over the base overlay.
    if [[ "$arm" == postgres-kafka-noindex ]]; then
      files+=(-f evaluation/compose/docker-compose.ordering.postgres-noindex.yml)
    fi
    # The outbox only emits a value for PCN records, so this arm runs the PCN
    # workload and nothing else.
    if [[ "$arm" == postgres-kafka-outbox ]]; then
      files+=(-f evaluation/compose/docker-compose.postgres-outbox.yml)
      ORDERING_WORKLOAD="${ORDERING_WORKLOAD:-pcn}"
      [[ "$ORDERING_WORKLOAD" == pcn ]] || die "postgres-kafka-outbox runs only ORDERING_WORKLOAD=pcn, got '$ORDERING_WORKLOAD'"
      include_outbox=1
    fi
    ;;
  postgres-mqtt)
    # The PostgreSQL run over MQTT: one arm, the adapter against the ground
    # truth, as on Kafka. Kafka still starts because the c2 overlay makes the
    # adapter depend on it; it stays idle (docker-compose.ordering.postgres-mqtt.yml).
    backend=postgres
    transport=mqtt
    url="${ORDERING_BASYX_URL:-http://localhost:8091}"
    profiles=(--profile aas-go-postgres --profile kafka --profile mqtt)
    services=(postgresql aas-environment-go kafka mqtt)
    files=("${base[@]}" "${limits[@]}"
           -f evaluation/compose/docker-compose.writepath.postgres-c2.yml
           -f evaluation/compose/docker-compose.ordering.postgres.yml
           -f evaluation/compose/docker-compose.ordering.postgres-mqtt.yml "${dataset[@]}")
    ;;
  *) die "unknown arm '$arm'" ;;
esac

# ORDERING_RATE goes onto the run label verbatim, so it is checked here,
# before a stack start is spent: plain non-negative numbers, comma-separated,
# no blanks. The harness checks the count against the concurrency levels.
if [[ -n "${ORDERING_RATE:-}" ]] && ! [[ "$ORDERING_RATE" =~ ^[0-9]+(\.[0-9]+)?(,[0-9]+(\.[0-9]+)?)*$ ]]; then
  die "ORDERING_RATE='$ORDERING_RATE' is not a comma-separated list of numbers"
fi

if [[ -z "${STACK_PER_REPEAT:-}" ]]; then
  STACK_PER_REPEAT=0
  [[ "$backend" == postgres ]] && STACK_PER_REPEAT=1
fi
[[ "$STACK_PER_REPEAT" == 0 || "$STACK_PER_REPEAT" == 1 ]] || die "STACK_PER_REPEAT must be 0 or 1, got '$STACK_PER_REPEAT'"
if [[ "$STACK_PER_REPEAT" == 1 && "${WARMUP:-0}" == "1" ]]; then
  die "WARMUP=1 with STACK_PER_REPEAT=1 is not defined: the sanity gate already takes the first load of every stack start"
fi

cd "$repo_root"
export ADAPTER_IMAGE_VERSION="${ADAPTER_IMAGE_VERSION:-$(git rev-parse --short HEAD)}"
export WRITEPATH_DATASET_DIR="$SEED_DIR"

compose() { MSYS_NO_PATHCONV=1 docker compose "${files[@]}" --env-file deploy/compose/.env "${profiles[@]}" "$@"; }

# wait_for_replica blocks until a PostgreSQL adapter/bridge container logged
# that its replica is ready, failing loudly if the container exits first or
# the seed takes longer than REPLICA_READY_TIMEOUT seconds.
wait_for_replica() {
  local container="$1" deadline=$((SECONDS + ${REPLICA_READY_TIMEOUT:-1800}))
  step "waiting for $container's replica (cold start)"
  until docker logs "$container" 2>&1 | grep -q '"msg":"postgres: replica ready"'; do
    if [[ "$(docker inspect -f '{{.State.Running}}' "$container" 2>/dev/null)" != "true" ]]; then
      docker logs --tail 40 "$container" >&2 || true
      die "$container stopped before its replica was ready"
    fi
    (( SECONDS > deadline )) && die "$container's replica was not ready within ${REPLICA_READY_TIMEOUT:-1800}s"
    sleep 5
  done
}

# bring_up_stack runs one stack start: down -v, the arm without the adapter,
# the snapshot restore, then the adapter (and bridge) once the data is in place.
bring_up_stack() {
  cd "$repo_root"
  step "down -v (mandatory between arms: stale broker topics, leftover pre-image flags, retained checkpoints)"
  compose down -v --remove-orphans >/dev/null 2>&1 || true

  step "up without the adapter"
  compose up -d "${services[@]}" >/dev/null

  step "waiting for the API at $url"
  until curl -sf -o /dev/null "${url}/shells?limit=1" 2>/dev/null; do sleep 5; done

  step "restoring the '$SNAPSHOT_NAME' snapshot"
  "${compose_dir}/seed-snapshot.sh" restore "$backend" "$SNAPSHOT_NAME"

  start_services=("${services[@]}" adapter-submodel)
  step_desc="starting the adapter (only now — after the data is in place)"
  if [[ "${INCLUDE_BRIDGE:-0}" == "1" ]]; then
    start_services+=(bridge-submodel)
    step_desc="starting the adapter and bridge (only now — after the data is in place)"
  fi
  step "$step_desc"
  compose up -d --build "${start_services[@]}" >/dev/null
  if [[ "$backend" == postgres ]]; then
    # The adapter seeds its replica before it streams — minutes at 40k shells,
    # so no fixed sleep fits. "replica ready" is logged once the slot exists and
    # the copy is in place: from then on no commit can be missed.
    wait_for_replica aas-adapter-submodel
  else
    sleep 15
  fi
  # The bridge does a full-repository BasicEventElement scan before its index
  # maintainer is ready and pipelines start streaming — against this harness's
  # large synthetic dataset that can take much longer than the adapter's fixed
  # 15s settle above. Poll its container log for internal/route/maintainer.go's
  # "route: index built from scan" line (emitted once, right when Ready()
  # closes) instead of guessing a longer fixed sleep.
  if [[ "${INCLUDE_BRIDGE:-0}" == "1" ]]; then
    step "waiting for the bridge's initial BasicEventElement scan to complete"
    bridge_ready_deadline=$((SECONDS + 600))
    until docker logs aas-bridge-submodel 2>&1 | grep -q "route: index built from scan"; do
      if (( SECONDS > bridge_ready_deadline )); then
        die "bridge did not log 'route: index built from scan' within 600s — check 'docker logs aas-bridge-submodel'"
      fi
      sleep 5
    done
  fi
}

# Replica WAL counters around one repeat (PostgreSQL only). pg_stat_wal is
# cumulative since the replica started and includes the cold-start seed, so a
# repeat's share is the difference of two snapshots, not either one alone. A
# slow start can then be told apart by its fsync time per sync.
wal_query="select wal_records, wal_fpi, wal_bytes, wal_write, wal_sync, round(wal_write_time::numeric,1), round(wal_sync_time::numeric,1) from pg_stat_wal"
replica_psql() {
  docker exec aas-postgresql-replica psql -U "$(env_value POSTGRES_USER)" -d postgres -At -F '|' -c "$1"
}
# enable_wal_timing switches track_wal_io_timing on, without which the two
# *_time columns stay 0. The setting is superuser-settable at runtime, so it
# needs no override of the replica's command line.
enable_wal_timing() {
  replica_psql "ALTER SYSTEM SET track_wal_io_timing = on" >/dev/null
  replica_psql "SELECT pg_reload_conf()" >/dev/null
}
# write_wal_delta <before> <after> <file> writes both snapshots, their
# difference and the fsync time per sync.
write_wal_delta() {
  {
    echo "# replica pg_stat_wal over one repeat (its sanity gate plus its cells): records|fpi|bytes|write|sync|write_ms|sync_ms"
    echo "before $1"
    echo "after  $2"
    awk -v b="$1" -v a="$2" 'BEGIN {
      n = split(b, x, "|"); split(a, y, "|"); line = "delta "
      for (i = 1; i <= n; i++) line = line (i > 1 ? "|" : "") (y[i] - x[i])
      print line
      if (y[5] - x[5] > 0) printf "sync_ms_per_sync %.3f\n", (y[7] - x[7]) / (y[5] - x[5])
    }'
  } > "$3"
}

# start_stack brings one stack up and, on PostgreSQL, readies the WAL timing.
start_stack() {
  bring_up_stack
  if [[ "$backend" == postgres ]]; then
    enable_wal_timing
  fi
}

# One stack for all repeats unless every repeat gets its own (STACK_PER_REPEAT).
# The shared stack comes up here, before the optional warmup sweep.
if [[ "$STACK_PER_REPEAT" == 0 ]]; then
  step "stack start 1/1 (shared by all ${REPEATS} repeat(s))"
  start_stack
fi

cd "${repo_root}/evaluation"
common=(
  ORDERING_BASYX_URL="$url"
  ORDERING_TRANSPORT="$transport"
  ORDERING_CONCURRENCY="${ORDERING_CONCURRENCY:-1,10}"
  ORDERING_OPS="${ORDERING_OPS:-500}"
  ORDERING_SETTLE="${ORDERING_SETTLE:-15s}"
)
# ORDERING_GATE_OPS is deliberately not pinned here. The harness's own default
# is sized to resolve a sub-percent defect rate, and a smaller number written
# into this script would silently override it for every arm — which is how a
# gate that had already passed five times over a live defect came to be trusted.
[[ -n "${ORDERING_GATE_OPS:-}" ]] && common+=(ORDERING_GATE_OPS="$ORDERING_GATE_OPS")
# The workload the cells drive. Empty means the harness's default value sweep;
# the degraded arms are only meaningful under rename or delete.
[[ -n "${ORDERING_WORKLOAD:-}" ]] && common+=(ORDERING_WORKLOAD="$ORDERING_WORKLOAD")
# The fixed write rate per level, passed explicitly so the warmup and every
# repeat run at the rate the label names.
[[ -n "${ORDERING_RATE:-}" ]] && common+=(ORDERING_RATE="$ORDERING_RATE")
[[ -n "$submodel_id" ]] && common+=(ORDERING_SUBMODEL_ID="$submodel_id")
# The dataset size the run is seeded at. It is recorded in every result file so
# the aggregated report can lay the size sweep out; it must match the snapshot
# that was just restored.
[[ -n "${SIZE_BYTES:-}" ]] && common+=(ORDERING_SUBMODEL_BYTES="$SIZE_BYTES")
[[ "${INCLUDE_BRIDGE:-0}" == "1" ]] && common+=(ORDERING_INCLUDE_BRIDGE=1 ORDERING_BRIDGE_CONTAINER=aas-bridge-submodel)
[[ "${include_outbox:-0}" == 1 ]] && common+=(ORDERING_INCLUDE_OUTBOX=1)

case "$backend" in
  mongo)
    common+=(ORDERING_MONGODB_URI="${ORDERING_MONGODB_URI:-mongodb://$(env_value MONGODB_ROOT_USER):$(env_value MONGODB_ROOT_PASSWORD)@localhost:27017/$(env_value MONGODB_DATABASE)?authSource=admin&directConnection=true}")
    ;;
  postgres)
    # Both DSNs or neither: the harness derives the backend from them, and one
    # alone is rejected rather than silently falling back to a MongoDB change
    # stream against a database nothing writes to.
    pg="postgres://$(env_value POSTGRES_USER):$(env_value POSTGRES_PASSWORD)@localhost:5432/$(env_value POSTGRES_DB)?sslmode=disable"
    common+=(
      ORDERING_PG_QUERY_URI="${ORDERING_PG_QUERY_URI:-$pg}"
      ORDERING_PG_REPL_URI="${ORDERING_PG_REPL_URI:-${pg}&replication=database}"
    )
    ;;
esac

if [[ "${WARMUP:-0}" == "1" ]]; then
  step "discarded warmup run (NOT a measurement)"
  env "${common[@]}" ORDERING_CONFIG="${arm}-warmup" \
    ORDERING_OUT="${TMPDIR:-/tmp}/ordering-warmup-results" \
    go test ./ordering/ -count=1 -tags=integration -run TestOrderingRun -timeout 0 >/dev/null
fi

# The run label carries the workload when it is not the default, and the size
# when the run is part of a size sweep. The aggregator groups on the label
# alone, so two workloads driven against the same arm would otherwise be merged
# into one distribution — and the whole point of the rename and delete workloads
# is that they do not behave like the value sweep. A size sweep needs the size
# on the label for the same reason: two sizes sharing one label would fold into
# a single "dispersion".
label="$arm"
case "${ORDERING_WORKLOAD:-}" in
  ""|value-sweep) ;;
  *) label="${arm}-${ORDERING_WORKLOAD}" ;;
esac
# A fixed write rate (ORDERING_RATE, pcn only) goes on the label for the same
# reason: a closed-loop run and a fixed-rate run of one arm are different
# loads, and folding them into one dispersion would mix two arrival rates. An
# all-zero rate is closed loop and leaves the label alone.
if [[ "${ORDERING_RATE:-}" =~ [1-9] ]]; then
  label="${label}-r${ORDERING_RATE//,/-}"
fi
size_label="${SIZE_LABEL:-${SIZE_BYTES:-}}"
if [[ -n "$size_label" ]]; then
  label="${label}-${size_label}"
fi
# A run with the bridge included measures a third arm the baseline runs of
# the same name never scored — merging them under one label would fold two
# differently-shaped result sets into one "dispersion", same reasoning as the
# workload/size suffixes above.
[[ "${INCLUDE_BRIDGE:-0}" == "1" ]] && label="${label}-bridge"

run_out="${ORDERING_OUT:-${repo_root}/evaluation/ordering/results/${label}_${run_id}}"
mkdir -p "$run_out"

for ((i = 1; i <= REPEATS; i++)); do
  start_no=1
  if [[ "$STACK_PER_REPEAT" == 1 ]]; then
    start_no=$i
    step "stack start ${i}/${REPEATS}"
    start_stack
    cd "${repo_root}/evaluation"
  fi
  wal_before=""
  if [[ "$backend" == postgres ]]; then
    wal_before="$(replica_psql "$wal_query")" || die "cannot read pg_stat_wal on the replica before repeat ${i}"
  fi
  step "measured run ${i}/${REPEATS}"
  # As in run-arm.sh: `|| true` covers the grep so a non-matching repeat does
  # not trip pipefail, and running the pipeline as an `if` condition lets a
  # failed repeat reach the die below with a usable message instead of aborting
  # silently — while still stopping the arm rather than quietly lowering k.
  if ! env "${common[@]}" ORDERING_CONFIG="$label" ORDERING_OUT="$run_out" \
    ORDERING_STACK_START="${run_id}/${start_no}" \
    go test ./ordering/ -count=1 -tags=integration -run TestOrderingRun -v -timeout 0 \
    | { grep -E "N=|gate|latency|result written|FAIL|^ok" || true; }; then
    die "repeat ${i}/${REPEATS} of ${label} failed; the ${arm} results so far are in ${run_out} and are NOT a complete set"
  fi
  if [[ "$backend" == postgres ]]; then
    # Assigned first: inside the call's arguments a failed psql would not trip set -e
    # and would write negative deltas.
    wal_after="$(replica_psql "$wal_query")" || die "cannot read pg_stat_wal on the replica after repeat ${i}"
    write_wal_delta "$wal_before" "$wal_after" "${run_out}/wal-${i}.txt"
  fi
  # The outbox must have delivered everything the repeat enqueued: an outbox
  # that stopped delivering would leave its arm short of events for a reason
  # the scores cannot tell apart from loss. The check catches an outbox that
  # stopped, not one that stalled: a stall longer than the settle window
  # (ORDERING_SETTLE) that recovers before this check still ends the cell
  # early, and its late PCNs score as Lost in that cell (and as CarriedOver in
  # the next). Such a repeat is not clean and shows as outbox loss in the
  # result, so read outbox Lost > 0 next to the drain log before calling it
  # loss.
  if [[ "${include_outbox:-0}" == 1 ]]; then
    deadline=$((SECONDS + ${OUTBOX_DRAIN_TIMEOUT:-300}))
    while :; do
      pending="$(docker exec aas-postgresql psql -U "$(env_value POSTGRES_USER)" -d "$(env_value POSTGRES_DB)" -Atc 'SELECT count(*) FROM event_outbox')" \
        || die "could not read event_outbox after repeat ${i}; the results in ${run_out} are NOT verified"
      [[ "$pending" == 0 ]] && break
      (( SECONDS > deadline )) && die "event_outbox still holds ${pending} rows ${OUTBOX_DRAIN_TIMEOUT:-300}s after repeat ${i}; the results in ${run_out} are NOT valid"
      sleep 5
    done
  fi
done

step "done — ${REPEATS} measured run(s) in ${run_out}"
