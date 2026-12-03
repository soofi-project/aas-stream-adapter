#!/usr/bin/env bash
# Seed-once snapshot/restore for the write-path arms.
#
# Neither database in deploy/compose/ has a data volume, so every `down -v`
# between arms discards the dataset. Re-seeding ~40k shells six times is the
# dominating cost of a write-path run. The arms differ only in database
# *configuration* (wal_level, pre-image flags), never in schema — so one
# logical dump taken once per backend is valid for every arm of that backend
# — at one BaSyx Go version (see the PostgreSQL checks below).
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
#   seed-snapshot.sh verify   postgres [name]
#   seed-snapshot.sh meta     postgres [name]
#   seed-snapshot.sh wait     [url]
#   seed-snapshot.sh list
#
# `name` labels the snapshot (default "writepath"), so a synthetic and a 40k
# snapshot can coexist. Snapshots land in $SNAPSHOT_DIR (default
# evaluation/compose/.snapshots/) and are machine-local — gitignored, never
# committed.
#
# PostgreSQL restores fail closed. A dump is only valid for a database at the
# same BaSyx Go schema version: `pg_restore --clean` into a database that a
# newer BaSyx Go has already migrated yields a mixed schema — the dump's old
# version marker, the newer tables, missing foreign keys — while the shell
# count still looks right. So `restore postgres`
#   * refuses before the restore if the target's schema marker differs from
#     the dump's (migrate the dump with BaSyx Go's configuration service first);
#   * refuses on any pg_restore error (a same-version restore prints none);
#   * afterwards checks the marker, every foreign key the dump defines (present
#     and validated) and, if the dump has a sidecar, the row counts and the
#     schema fingerprint recorded in it.
# `snapshot postgres` writes that sidecar, <name>.postgres.meta, next to the
# dump. `verify postgres` runs the post-restore checks alone, against whatever
# the database holds now. `meta postgres` writes the sidecar for an existing
# dump from the database it was just restored into (and nothing else touched);
# SNAPSHOT_PROVENANCE sets its provenance line.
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
  local in="$1" meta="$2"
  require_container "$POSTGRES_CONTAINER"
  local user db
  user="$(env_value POSTGRES_USER)"
  db="$(env_value POSTGRES_DB)"

  # Before: the target must be at the dump's schema version. BaSyx Go creates
  # and migrates its schema at startup, so the target already carries the
  # running version's marker.
  local want have
  want="$(postgres_dump_marker "$in" "$meta")"
  have="$(postgres_marker)"
  [[ -n "$have" ]] || die "cannot read the schema marker (basyxsystem) of database '$db' — has BaSyx Go initialised it?"
  if [[ "$want" != "$have" ]]; then
    die "schema mismatch: the dump is at '$want', database '$db' is at '$have'. Restoring would mix two schema versions. Migrate the dump first: restore it into an empty database, run BaSyx Go's configuration service of the running version against it, check it and dump it again (see evaluation/docs/campaign-runbook.md)"
  fi
  info "schema marker matches: $have"

  info "restoring PostgreSQL database '$db' into $POSTGRES_CONTAINER"
  # The target is never empty, so --clean --if-exists drops BaSyx Go's objects
  # first. Into a database at the dump's own schema version this prints
  # nothing and exits 0 (40k snapshot, BaSyx Go 1.1.6, 2026-12-03). Any error
  # line therefore means an object of the dump did not land — the failure the
  # old "exit status is not trusted" stance let through as a mixed schema.
  local err rc=0
  err="$(mktemp)"
  docker exec -i "$POSTGRES_CONTAINER" pg_restore \
    --username "$user" --dbname "$db" \
    --clean --if-exists --no-owner --no-acl < "$in" 2> "$err" || rc=$?
  if [[ "$rc" -ne 0 || -s "$err" ]]; then
    local lines
    lines="$(wc -l < "$err" | tr -d ' ')"
    sed 's/^/  /' "$err" | head -n 20 >&2
    rm -f "$err"
    die "pg_restore failed (exit $rc, $lines message line(s), first 20 above) — the database now holds a partial restore; bring the arm down and up again before retrying"
  fi
  rm -f "$err"

  postgres_verify "$in" "$meta" "$want"
}

# psql_q runs one query against the target database and prints the unaligned
# result without carriage returns.
psql_q() {
  docker exec -i "$POSTGRES_CONTAINER" psql \
    --username "$(env_value POSTGRES_USER)" --dbname "$(env_value POSTGRES_DB)" \
    -v ON_ERROR_STOP=1 -tAc "$1" | tr -d '\r'
}

# postgres_marker prints BaSyx Go's schema marker of the target as
# "<schema_version>,<state>", or nothing if there is none.
postgres_marker() {
  psql_q "SELECT schema_version || ',' || state FROM basyxsystem ORDER BY identifier DESC LIMIT 1;" 2>/dev/null || true
}

# postgres_dump_marker prints the schema marker the dump carries: from the
# sidecar if there is one, otherwise from the dump's basyxsystem table data
# (the row with the highest identifier, as postgres_marker reads it).
postgres_dump_marker() {
  local in="$1" meta="$2" marker=""
  if [[ -f "$meta" ]]; then
    marker="$(meta_value "$meta" schema_version),$(meta_value "$meta" schema_state)"
  else
    # COPY text format: identifier<TAB>schema_version<TAB>state, one row.
    marker="$(docker exec -i "$POSTGRES_CONTAINER" pg_restore --data-only --table=basyxsystem -f - < "$in" \
      | tr -d '\r' | awk -F'\t' '/^COPY /{c=1; next} c && /^\\\.$/{c=0} c && NF>=3 && (m=="" || $1+0>id) {id=$1+0; m=$2 "," $3} END{print m}')" || true
  fi
  [[ "$marker" =~ ^[^,]+,[^,]+$ ]] || die "cannot read the schema marker from the dump $in"
  printf '%s' "$marker"
}

meta_value() {
  local line
  line="$(grep -E "^$2=" "$1" | head -n1)" || true
  [[ -n "$line" ]] || die "sidecar $1 lacks '$2'"
  printf '%s' "${line#*=}"
}

# Tables whose row counts the sidecar records and a restore must reproduce.
readonly POSTGRES_COUNTED_TABLES=(aas submodel submodel_element property_element concept_description)

# postgres_fingerprint hashes the public schema's columns (with types) and
# foreign keys. A mixed schema differs from the dump's in both.
postgres_fingerprint() {
  psql_q "SELECT 'col ' || table_name || '.' || column_name || ':' || data_type
            FROM information_schema.columns WHERE table_schema = 'public'
          UNION ALL
          SELECT 'fk ' || conrelid::regclass || ':' || conname
            FROM pg_constraint WHERE contype = 'f' AND connamespace = 'public'::regnamespace
          ORDER BY 1;" | sha256sum | cut -c1-64
}

# postgres_verify checks the database against the dump it should now hold.
# It never trusts the shell count alone: the mixed schema had all 40k shells.
postgres_verify() {
  local in="$1" meta="$2" want="$3" fail=0

  local have
  have="$(postgres_marker)"
  if [[ "$have" != "$want" ]]; then
    info "FAIL schema marker is '$have', expected '$want'"; fail=1
  fi

  # Every foreign key the dump defines must exist and be validated. Absent
  # constraints do not show up as unvalidated, so compare names, not flags.
  local want_fk have_fk missing unvalidated
  want_fk="$(docker exec -i "$POSTGRES_CONTAINER" pg_restore -l < "$in" | tr -d '\r' \
    | awk '/ FK CONSTRAINT public /{print $(NF-2) " " $(NF-1)}' | sort)" \
    || die "cannot list the foreign keys of the dump $in"
  # Every BaSyx Go schema has foreign keys; an empty list means the TOC was
  # not read as expected, and comparing against it would accept anything.
  [[ -n "$want_fk" ]] || die "the dump $in lists no foreign keys — refusing to check against an empty list"
  have_fk="$(psql_q "SELECT c.relname || ' ' || k.conname FROM pg_constraint k
                       JOIN pg_class c ON c.oid = k.conrelid
                      WHERE k.contype = 'f' AND k.connamespace = 'public'::regnamespace ORDER BY 1;" | sort)" \
    || die "cannot read the foreign keys of the database"
  missing="$(comm -23 <(printf '%s\n' "$want_fk") <(printf '%s\n' "$have_fk") | sed '/^$/d')"
  if [[ -n "$missing" ]]; then
    info "FAIL $(printf '%s\n' "$missing" | wc -l | tr -d ' ') foreign key(s) of the dump missing:"
    printf '%s\n' "$missing" | head -n 10 | sed 's/^/  /' >&2
    fail=1
  fi
  unvalidated="$(psql_q "SELECT conrelid::regclass || ' ' || conname FROM pg_constraint
                          WHERE contype = 'f' AND NOT convalidated AND connamespace = 'public'::regnamespace;")" \
    || die "cannot read the foreign keys' validation state"
  if [[ -n "$unvalidated" ]]; then
    info "FAIL foreign key(s) not validated:"
    printf '%s\n' "$unvalidated" | head -n 10 | sed 's/^/  /' >&2
    fail=1
  fi

  if [[ -n "$meta" && -f "$meta" ]]; then
    local t n expected
    for t in "${POSTGRES_COUNTED_TABLES[@]}"; do
      expected="$(meta_value "$meta" "count.$t")"
      n="$(psql_q "SELECT count(*) FROM $t;" 2>/dev/null || echo "?")"
      if [[ "$n" != "$expected" ]]; then
        info "FAIL $t has $n rows, the sidecar records $expected"; fail=1
      fi
    done
    local fp n_fk
    n_fk="$(printf '%s\n' "$have_fk" | sed '/^$/d' | wc -l | tr -d ' ')"
    if [[ "$n_fk" != "$(meta_value "$meta" fk_count)" ]]; then
      info "FAIL the database has $n_fk foreign keys, the sidecar records $(meta_value "$meta" fk_count)"; fail=1
    fi
    fp="$(postgres_fingerprint)" || die "cannot compute the schema fingerprint"
    if [[ "$fp" != "$(meta_value "$meta" schema_fingerprint)" ]]; then
      info "FAIL schema fingerprint $fp differs from the sidecar's — columns or foreign keys are not the dump's"; fail=1
    fi
  elif [[ -n "$meta" ]]; then
    info "no sidecar $meta — row counts and schema fingerprint not checked"
  fi

  [[ "$fail" -eq 0 ]] || die "restored database does not match the dump $in"
  info "schema verified: marker $have, $(printf '%s\n' "$want_fk" | sed '/^$/d' | wc -l | tr -d ' ') foreign keys present and validated$([[ -n "$meta" && -f "$meta" ]] && echo ", row counts and fingerprint as recorded")"
}

# postgres_write_meta records what a restore of $in must reproduce, read from
# the database the dump was taken from (or was just restored into).
postgres_write_meta() {
  local in="$1" meta="$2"
  local marker unvalidated
  marker="$(postgres_marker)"
  [[ -n "$marker" ]] || die "cannot read the schema marker — not a BaSyx Go database?"
  [[ "${marker#*,}" == "clean" ]] || die "schema marker is '$marker', not clean — refusing to record it"
  unvalidated="$(psql_q "SELECT count(*) FROM pg_constraint WHERE contype = 'f' AND NOT convalidated AND connamespace = 'public'::regnamespace;")"
  [[ "$unvalidated" == "0" ]] || die "$unvalidated foreign key(s) not validated — refusing to record this database"
  # Every value is read before anything is written: a failed query must not
  # leave an empty field that every later restore then fails against.
  local t n fk fp sha counts=()
  for t in "${POSTGRES_COUNTED_TABLES[@]}"; do
    n="$(psql_q "SELECT count(*) FROM $t;")" || die "cannot count $t"
    [[ "$n" =~ ^[0-9]+$ ]] || die "count of $t is '$n', not a number"
    counts+=("count.$t=$n")
  done
  fk="$(psql_q "SELECT count(*) FROM pg_constraint WHERE contype = 'f' AND connamespace = 'public'::regnamespace;")" \
    || die "cannot count the foreign keys"
  [[ "$fk" =~ ^[0-9]+$ && "$fk" -gt 0 ]] || die "the database has '$fk' foreign keys — not a BaSyx Go schema, refusing to record it"
  fp="$(postgres_fingerprint)" || die "cannot compute the schema fingerprint"
  sha="$(sha256sum "$in" | cut -c1-64)" || die "cannot hash $in"
  local tmp="${meta}.partial"
  {
    echo "# Written by seed-snapshot.sh. A restore of the dump must reproduce these."
    echo "schema_version=${marker%,*}"
    echo "schema_state=${marker#*,}"
    printf '%s\n' "${counts[@]}"
    echo "fk_count=$fk"
    echo "schema_fingerprint=$fp"
    echo "dump_sha256=$sha"
    echo "created=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "provenance=${SNAPSHOT_PROVENANCE:-pg_dump of database '$(env_value POSTGRES_DB)' in $POSTGRES_CONTAINER}"
  } > "$tmp"
  mv "$tmp" "$meta"
  info "wrote $meta"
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
  sed -n '2,/^$/p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
  exit 2
}

meta_path() { printf '%s/%s.postgres.meta' "$SNAPSHOT_DIR" "$1"; }

# require_postgres_dump checks that the dump exists and, if it has a sidecar,
# that the sidecar belongs to this very file — a sidecar left over from an
# earlier dump of the same name would check against the wrong numbers.
require_postgres_dump() {
  local path="$1" meta="$2"
  [[ -f "$path" ]] || die "no snapshot at $path"
  if [[ -f "$meta" ]]; then
    local sha
    sha="$(sha256sum "$path" | cut -c1-64)"
    [[ "$sha" == "$(meta_value "$meta" dump_sha256)" ]]       || die "sidecar $meta records a different dump (sha256 $(meta_value "$meta" dump_sha256), file has $sha)"
  fi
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
        local meta_tmp
        meta_tmp="$(meta_path "$name").partial"
        # Expanded now, not when the trap fires: after a set -e exit bash
        # has already unwound main's locals.
        # shellcheck disable=SC2064
        trap "rm -f $(printf '%q %q' "$tmp" "$meta_tmp")" EXIT
        "${backend}_snapshot" "$tmp"
        [[ -s "$tmp" ]] || die "snapshot produced an empty file — nothing was dumped"
        if [[ "$backend" == "postgres" ]]; then
          # The sidecar first: if the database is not fit to be recorded, no
          # dump without a sidecar is left behind. Its counts are read after
          # the dump, so nothing may write in between: take snapshots only
          # after `wait` and with no client or adapter writing.
          postgres_write_meta "$tmp" "$(meta_path "$name")"
        fi
        mv "$tmp" "$path"
        trap - EXIT
        info "wrote $path ($(du -h "$path" | cut -f1))"
      else
        [[ -f "$path" ]] || die "no snapshot at $path — run 'snapshot $backend $name' first"
        if [[ "$backend" == "postgres" ]]; then
          local meta
          meta="$(meta_path "$name")"
          require_postgres_dump "$path" "$meta"
          postgres_restore "$path" "$meta"
        else
          mongo_restore "$path"
        fi
        verify_restore "$backend" "${EXPECTED_SHELLS:-}"
        info "restored $path"
      fi
      ;;
    verify|meta)
      local backend="${2:-}" name="${3:-writepath}"
      [[ "$backend" == "postgres" ]] || die "$cmd supports only 'postgres', got '${backend:-<none>}'"
      require_container "$POSTGRES_CONTAINER"
      local path meta
      path="$(snapshot_path postgres "$name")"
      meta="$(meta_path "$name")"
      if [[ "$cmd" == "verify" ]]; then
        require_postgres_dump "$path" "$meta"
        local want
        want="$(postgres_dump_marker "$path" "$meta")"
        postgres_verify "$path" "$meta" "$want"
      else
        [[ -f "$path" ]] || die "no snapshot at $path"
        # The database is about to become the reference, so it has to hold
        # the dump: same marker, every foreign key of the dump present and
        # validated. A missing key never shows up as unvalidated.
        local want
        want="$(postgres_dump_marker "$path" "")"
        postgres_verify "$path" "" "$want"
        postgres_write_meta "$path" "$meta"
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
