#!/usr/bin/env bash
# Seed-once snapshot/restore for the write-path arms (#140).
#
# Neither database in deploy/compose/ has a data volume, so every `down -v`
# between arms discards the dataset. Re-seeding ~40k shells six times is the
# dominating cost of a write-path run. The arms differ only in database
# *configuration* (wal_level, pre-image flags), never in schema — so one
# logical dump taken once per backend is valid for every arm of that backend.
#
# A logical dump rather than a data-directory copy on purpose: it is
# insensitive to those configuration differences and it writes back through
# the normal path, so the restored state is one the running server produced
# itself. If the restore turns out too slow at 40k shells, the fallback is a
# data-directory copy with the container stopped.
#
# Usage:
#   seed-snapshot.sh snapshot mongo|postgres [name]
#   seed-snapshot.sh restore  mongo|postgres [name]
#   seed-snapshot.sh wait     [url]
#   seed-snapshot.sh list
#
# `name` labels the snapshot (default "writepath"), so a synthetic and a 40k
# snapshot can coexist. Snapshots land in $SNAPSHOT_DIR (default
# evaluation/compose/.snapshots/) and are machine-local — gitignored, never
# committed.
#
# Order of operations per backend:
#   1. Bring up the base arm WITHOUT adapter-submodel (otherwise the seed
#      floods the change stream / WAL — see "Ordering for the C2 arms" in
#      README.md).
#   2. Seed (evaluation/dataset for synthetic, the dataset overlay for 40k).
#   3. seed-snapshot.sh wait      — readiness gate, stable shell count.
#   4. seed-snapshot.sh snapshot  — take the dump.
# Then per arm: down -v, bring the arm up with its own -f stack,
# seed-snapshot.sh restore, and only THEN start adapter-submodel.

set -euo pipefail

readonly MONGO_CONTAINER="${MONGO_CONTAINER:-aas-mongo}"
readonly POSTGRES_CONTAINER="${POSTGRES_CONTAINER:-aas-postgresql}"

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
readonly ENV_FILE="${ENV_FILE:-${script_dir}/../../deploy/compose/.env}"
readonly SNAPSHOT_DIR="${SNAPSHOT_DIR:-${script_dir}/.snapshots}"

die() { echo "seed-snapshot: $*" >&2; exit 1; }
info() { echo "seed-snapshot: $*" >&2; }

# env_value reads KEY from deploy/compose/.env, stripping the inline comments
# that file uses ("BASYX_VERSION=2.0.0-milestone-10   # BaSyx Java V2").
env_value() {
  local key="$1"
  [[ -f "$ENV_FILE" ]] || die "env file not found: $ENV_FILE"
  local line
  line="$(grep -E "^${key}=" "$ENV_FILE" | head -n1)" || true
  [[ -n "$line" ]] || die "$key not set in $ENV_FILE"
  line="${line#*=}"
  line="${line%%#*}"
  # trim surrounding whitespace
  line="${line#"${line%%[![:space:]]*}"}"
  line="${line%"${line##*[![:space:]]}"}"
  printf '%s' "$line"
}

require_container() {
  local name="$1"
  docker inspect --format '{{.State.Running}}' "$name" 2>/dev/null | grep -q true \
    || die "container '$name' is not running — bring the arm up first (see README.md)"
}

snapshot_path() {
  local backend="$1" name="$2"
  case "$backend" in
    mongo)    printf '%s/%s.mongo.archive.gz' "$SNAPSHOT_DIR" "$name" ;;
    postgres) printf '%s/%s.postgres.dump' "$SNAPSHOT_DIR" "$name" ;;
  esac
}

# --- MongoDB ---------------------------------------------------------------

mongo_snapshot() {
  local out="$1"
  require_container "$MONGO_CONTAINER"
  local user pass db
  user="$(env_value MONGODB_ROOT_USER)"
  pass="$(env_value MONGODB_ROOT_PASSWORD)"
  db="$(env_value MONGODB_DATABASE)"
  info "dumping MongoDB database '$db' from $MONGO_CONTAINER"
  # -i without -t: the archive is binary and a TTY would corrupt it.
  docker exec -i "$MONGO_CONTAINER" mongodump \
    --username "$user" --password "$pass" --authenticationDatabase admin \
    --db "$db" --archive --gzip > "$out"
}

mongo_restore() {
  local in="$1"
  require_container "$MONGO_CONTAINER"
  local user pass db
  user="$(env_value MONGODB_ROOT_USER)"
  pass="$(env_value MONGODB_ROOT_PASSWORD)"
  db="$(env_value MONGODB_DATABASE)"
  info "restoring MongoDB database '$db' into $MONGO_CONTAINER"
  # --drop so a restore into a repository that already booted with the small
  # seed replaces it rather than merging two datasets.
  docker exec -i "$MONGO_CONTAINER" mongorestore \
    --username "$user" --password "$pass" --authenticationDatabase admin \
    --nsInclude "${db}.*" --drop --archive --gzip < "$in"
}

# --- PostgreSQL ------------------------------------------------------------

postgres_snapshot() {
  local out="$1"
  require_container "$POSTGRES_CONTAINER"
  local user db
  user="$(env_value POSTGRES_USER)"
  db="$(env_value POSTGRES_DB)"
  info "dumping PostgreSQL database '$db' from $POSTGRES_CONTAINER"
  # -Fc (custom format) so the restore can run with --clean --if-exists.
  docker exec -i "$POSTGRES_CONTAINER" pg_dump \
    --username "$user" --dbname "$db" --format=custom --no-owner --no-acl > "$out"
}

postgres_restore() {
  local in="$1"
  require_container "$POSTGRES_CONTAINER"
  local user db
  user="$(env_value POSTGRES_USER)"
  db="$(env_value POSTGRES_DB)"
  info "restoring PostgreSQL database '$db' into $POSTGRES_CONTAINER"
  # BaSyx Go creates its schema at startup, so the target is never empty:
  # --clean --if-exists drops those objects first. pg_restore reports
  # non-fatal errors on objects it cannot drop and exits non-zero even when
  # the data landed, so --exit-on-error is deliberately NOT set and its exit
  # status is deliberately not trusted. What confirms the restore is the row
  # count checked afterwards by verify_restore.
  docker exec -i "$POSTGRES_CONTAINER" pg_restore \
    --username "$user" --dbname "$db" \
    --clean --if-exists --no-owner --no-acl < "$in" || true
}

# postgres_count prints the number of restored shells.
postgres_count() {
  docker exec -i "$POSTGRES_CONTAINER" psql \
    --username "$(env_value POSTGRES_USER)" --dbname "$(env_value POSTGRES_DB)" \
    -tAc "SELECT count(*) FROM aas;" 2>/dev/null | tr -d '\r '
}

# mongo_count prints the number of restored shells.
mongo_count() {
  docker exec -i "$MONGO_CONTAINER" mongosh --quiet \
    --username "$(env_value MONGODB_ROOT_USER)" --password "$(env_value MONGODB_ROOT_PASSWORD)" \
    --authenticationDatabase admin "$(env_value MONGODB_DATABASE)" \
    --eval 'db.getCollection("aas-repo").countDocuments()' 2>/dev/null | tr -d '\r '
}

# verify_restore fails loudly if the restore did not produce shells. A silently
# short dataset is the dangerous outcome: the sweep would still run and still
# report numbers, just for a different dataset than the other arms.
verify_restore() {
  local backend="$1" expected="${2:-}"
  local count
  count="$("${backend}_count")"
  case "$count" in
    ''|*[!0-9]*) die "restore verification failed: could not read the shell count from $backend" ;;
  esac
  if [[ "$count" -eq 0 ]]; then
    die "restore produced 0 shells — the dump did not land"
  fi
  if [[ -n "$expected" && "$count" -ne "$expected" ]]; then
    die "restore produced $count shells, expected $expected"
  fi
  info "restore verified: $count shells"
}

# --- readiness -------------------------------------------------------------

# wait_ready polls GET /shells until the shell count is non-zero and identical
# across two polls — the same condition as waitForStableShellCount in the
# harness. With the 40k dataset the preconfig loaders keep ingesting long
# after the container reports healthy.
wait_ready() {
  local url="${1:-http://localhost:8081}"
  local deadline=$((SECONDS + ${WAIT_TIMEOUT_SEC:-1800}))
  local prev=-1 count
  while true; do
    count="$(count_shells "$url" 2>/dev/null)" || count="unreachable"
    if [[ "$count" == "unreachable" ]]; then
      info "shell count: repository not reachable yet"
      prev=-1
    elif [[ "$count" -gt 0 && "$count" == "$prev" ]]; then
      info "repository ready: $count shells"
      printf '%s\n' "$count"
      return 0
    else
      info "shell count: $count (waiting for a stable non-zero count)"
      prev="$count"
    fi
    (( SECONDS < deadline )) || die "repository not ready after ${WAIT_TIMEOUT_SEC:-1800}s (last count: $prev)"
    sleep 5
  done
}

# count_shells pages through GET /shells and sums the page sizes.
count_shells() {
  local url="$1"
  python - "$url" <<'PY'
import json, sys, urllib.parse, urllib.request
base = sys.argv[1].rstrip('/')
total, cursor = 0, ''
while True:
    q = '?limit=1000' + (f'&cursor={urllib.parse.quote(cursor)}' if cursor else '')
    with urllib.request.urlopen(base + '/shells' + q, timeout=30) as r:
        doc = json.load(r)
    page = doc.get('result') or []
    total += len(page)
    cursor = (doc.get('paging_metadata') or {}).get('cursor') or ''
    if not cursor or not page:
        break
print(total)
PY
}

# --- entry point -----------------------------------------------------------

usage() {
  sed -n '2,40p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
  exit 2
}

main() {
  local cmd="${1:-}"
  case "$cmd" in
    snapshot|restore)
      local backend="${2:-}" name="${3:-writepath}"
      [[ "$backend" == "mongo" || "$backend" == "postgres" ]] \
        || die "backend must be 'mongo' or 'postgres', got '${backend:-<none>}'"
      local path
      path="$(snapshot_path "$backend" "$name")"
      if [[ "$cmd" == "snapshot" ]]; then
        mkdir -p "$SNAPSHOT_DIR"
        # Dump to a temporary file and move it into place only on success.
        # `docker exec ... > "$path"` truncates the target before the dump
        # runs, so a failed or interrupted dump would otherwise leave a short
        # file behind that `restore` cannot tell from a good one.
        local tmp="${path}.partial"
        trap 'rm -f "$tmp"' EXIT
        "${backend}_snapshot" "$tmp"
        [[ -s "$tmp" ]] || die "snapshot produced an empty file — nothing was dumped"
        mv "$tmp" "$path"
        trap - EXIT
        info "wrote $path ($(du -h "$path" | cut -f1))"
      else
        [[ -f "$path" ]] || die "no snapshot at $path — run 'snapshot $backend $name' first"
        "${backend}_restore" "$path"
        verify_restore "$backend" "${EXPECTED_SHELLS:-}"
        info "restored $path"
      fi
      ;;
    wait)
      wait_ready "${2:-http://localhost:8081}"
      ;;
    list)
      mkdir -p "$SNAPSHOT_DIR"
      ls -lh "$SNAPSHOT_DIR" 2>/dev/null || info "no snapshots yet"
      ;;
    *)
      usage
      ;;
  esac
}

main "$@"
