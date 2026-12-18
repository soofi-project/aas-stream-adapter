# Evaluation campaign: runbook and manifest

Every reported campaign number comes from campaign `eval-2026-12-16` (`02144bf`, element-granular events), run on a dedicated Linux host, on BaSyx Go 1.1.6 for the PostgreSQL half and BaSyx Java 2.0.0-milestone-17 for the MongoDB half (manifest at the end).
It replaces the two earlier campaigns `eval-2026-12-15` (`401bae7`, PostgreSQL) and `eval-2026-12-m17` (`8b77ce4`, MongoDB), whose manifests stay below as history.
Run a campaign from a worktree checked out at its tag, with `CAMPAIGN_TAG` exported. `source evaluation/compose/campaign-env.sh` enforces that and exports the commit to the image tag and to every report renderer. The script's default tag is still `eval-2026-12-15`, so the export is required.

## Fixed environment

- BaSyx Java `2.0.0-milestone-10` everywhere for `eval-2026-12-15`: compose (`deploy/compose/.env`), and the testcontainers harness (`internal/itest/basyx.go`, `evaluation/matrix/integration_harness_test.go`).
  After that campaign all three pin `2.0.0-milestone-17`, and the MongoDB half was rerun on it as campaign `eval-2026-12-m17` (manifest below). Since milestone-12 (Spring Boot 4) BaSyx reads `SPRING_MONGODB_*`, not `SPRING_DATA_MONGODB_*`. Run `TestBasyxJavaPreflight` before any MongoDB cell.
- Host as in each campaign's manifest, with no other load during a block; ports 8081, 27017, 9093 free; `TESTCONTAINERS_RYUK_DISABLED=true`; `SEED_DIR` empty.
- Rules for every run: `down -v` between arms; discard one sweep, then k=5 (write path); adapter started after the snapshot restore; MQTT at QoS 1 in both arms (BaSyx publishes at Paho's default of 1, the overlay pins the adapter to 1) and never compared with Kafka; a failed sanity gate is a harness bug.
- PostgreSQL latency cells: the stack start is the replication unit. Their latency varies per stack start (the replica's COMMIT and its fsync time per sync), so repeats on one stack are pseudo-replicates. `run-ordering.sh` therefore restarts the stack (down -v, restore, adapter start) before every repeat, records the start in each result file (`stack_start`), and writes the replica's `pg_stat_wal` delta per repeat beside it (`wal-<i>.txt`, with `track_wal_io_timing` switched on at runtime). The latency report flags a PostgreSQL label whose repeats shared a start. MongoDB arms keep one stack per invocation.

## Run order

Cheapest first.
Each step names where the curated output goes.

| # | Evaluation | Command (from `evaluation/`, after `source compose/campaign-env.sh`) | Output |
|---|---|---|---|
| 1 | Encoding size and throughput | `go test ./benchmark/ -run TestEncodingComparison` x5 | `docs/encoding-results/`, then `TestRenderCuratedReport` |
| 2 | Encoding publish latency | `BENCH_RUN=1 go test ./benchmark/ -run TestPublishLatency` x10 | same directory |
| 3 | Matrix S1-S9, sinks, observable cell | `go test ./matrix/ -tags=integration -run '^<T>$'` for each T in `Test{Adapter,Bridge}{Mongo,Postgres}Matrix`, one at a time (anchored: the transport cells share the prefix) | log into the manifest below |
| 4 | Semantics divergence | `go test ./matrix/ -tags=integration -run TestSemanticsDivergence` | `docs/semantics-divergence-generated.md`; Java version in `-measured.md` |
| 5 | Write-path, 8 arms (`mongo-c0`, `-c1`, `-c2a`, `-c2b`, `postgres-c0`, `-c1`, `-c2`, `-c3`; C3 = adapter plus BaSyx Go's outbox) | `compose/run-arm.sh <arm> <targets>`, `REPEATS=5`; before `postgres-c1` and `postgres-c3`, the bring-up check below | `docs/writepath-results/`, `TestRenderCuratedReport` |
| 6 | Dual-write loss and ordering | `ORDERING_CONCURRENCY=1,2,5,10,20,50 ORDERING_OPS=500 REPEATS=5 compose/run-ordering.sh <arm> <probe>` for `mongo-kafka-c2b`, `mongo-kafka-c2a`, `mongo-mqtt-c2b` | `ordering/results/`; summary table: `ORDERING_TABLE_IN=results/<kafka-set>,results/<mqtt-set> go test ./ordering -run TestRenderOrderingReport` writes `docs/ordering-results.md` (paths relative to `evaluation/ordering/`) |
| 7 | Commit-to-broker latency incl. bridge | `compose/run-ordering.sh`, `REPEATS=5` (default concurrency 1,10). PostgreSQL arms: 5 stack starts per cell, one repeat each (`STACK_PER_REPEAT=1`, default there), ~10 min per start. PCN delivery: L-off = `ORDERING_WORKLOAD=pcn ORDERING_RATE=30,100 compose/run-ordering.sh postgres-kafka <probe>`, L-on = `ORDERING_RATE=30,100 compose/run-ordering.sh postgres-kafka-outbox <probe>` (adapter and BaSyx Go's outbox under one load; both arms at the same fixed write rate per level, 30/s at N=1 and 100/s at N=10: in closed loop the outbox slows every POST, so L-on would write at a lower rate than L-off; every cell must show "rate held" and the report's "Client write time" table gives the POST times; `ORDERING_PCN_SUBMODELS` defaults to the highest concurrency, record it) | `docs/latency-results/`, `TestRenderLatencyReport` |
| 8 | Size axis | below | `docs/latency-results/`, same renderer |

### PostgreSQL C1 bring-up check

`postgres-c1` is BaSyx Go's own transactional outbox with a Kafka sink (`docker-compose.writepath.postgres-c1.yml`).
Before its first measured sweep, confirm that its events reach the broker. A writer cost measured against an outbox that never delivers would not be the outbox's cost.

1. Bring up the arm without the dataset overlay. `kafka-topics-c1` must log `Created topic submodel-events`, because BaSyx Go's Kafka client does not trigger the broker's topic auto-creation.
2. `docker exec aas-postgresql psql -U postgres -d aas-env -Atc "SHOW wal_level; SELECT count(*) FROM pg_replication_slots; SELECT count(*) FROM event_outbox;"` gives `replica`, `0`, `0` once the preconfiguration events are delivered.
3. PATCH one value, e.g. `BatteryLevel` of `urn:submodel:mir100:001:operationaldata` via `/submodels/{id}/submodel-elements/BatteryLevel/$value`.
4. `docker exec aas-kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic submodel-events --from-beginning --timeout-ms 8000 --property print.headers=true` shows a record with header `content-type:application/cloudevents+json` and `type` `io.admin-shell.submodel.updated.v1` for that submodel.

Observed on 2026-12-03 (BaSyx Go 1.1.6): the PATCH produced exactly that record. Its `data` holds `submodelId` and `globalAssetIds` only, no value. The report's Outbox-C0 description says so.
After every measured `postgres-c1` run, `run-arm.sh` waits for `event_outbox` to drain and fails the arm otherwise.

`postgres-c3` runs the same outbox next to the adapter, on its own topic (`docker-compose.postgres-outbox.yml`). Before its first measured sweep, repeat steps 1 to 4 with these differences: `kafka-topics-outbox` must log `Created topic basyx-outbox-events`, step 2 gives `logical`, `1` (the adapter's slot, expected, to confirm at the first C3 bring-up check) and `0`, and step 4 reads `--topic basyx-outbox-events`. `run-arm.sh` checks the drain after `postgres-c3` as after `postgres-c1`.

Smoke on 2026-12-03 (adapter `0a38c34`, `REPEATS=1`, `postgres-c0`, `-c1`, `-c2` on the synthetic targets): every arm exited 0 with no write errors, and after `postgres-c1` the check of step 2 gave `replica`, `0`, `0`, so the outbox had drained.
The rendered report holds all three PostgreSQL deltas (Outbox-C0, C2-C0, C2-Outbox).
Other Docker stacks were running at the same time, so the smoke shows only that the arms work. Its numbers are not measurements and do not go into `docs/writepath-results/`.

The observed-state cache and its latency benchmark no longer exist: the observable perspective reads the observable from each event's post-image instead, so there is nothing to cache and nothing to benchmark.

## Size axis

### Snapshots (once per backend and size)

200 shells, three target sizes, one snapshot per size and backend.
Bring up the base arm without `adapter-submodel`, then:

```bash
for spec in 8.8k:8800 50k:50000 200k:200000; do
  label=${spec%%:*}; bytes=${spec##*:}
  # base arm is up (no adapter); database empty
  DATASET_SHELLS=200 DATASET_TARGET_SUBMODEL_BYTES=$bytes \
    go test ./dataset/ -tags=integration -v -timeout 0
  compose/seed-snapshot.sh wait
  compose/seed-snapshot.sh snapshot mongo    axis-$label   # on the Mongo stack
  compose/seed-snapshot.sh snapshot postgres axis-$label   # on the PostgreSQL stack
  # down -v, bring the stack back up empty before the next size
done
```

Snapshots land in `compose/.snapshots/` (machine-local, gitignored) unless `SNAPSHOT_DIR` points elsewhere.
A PostgreSQL snapshot gets a sidecar `<name>.postgres.meta` (schema marker, row counts, schema fingerprint, dump sha256) that every restore checks.
The probe is `urn:synthetic:writepath:submodel:000009:00`.

### Migrating a PostgreSQL snapshot

A PostgreSQL dump only fits a database at its own BaSyx Go schema version.
`pg_restore --clean` into a database that a newer BaSyx Go has already migrated yields a mixed schema (the 40k snapshot at `v1.1.4` into 1.1.6: marker `v1.1.4`, four foreign keys missing, 40000 shells all the same).
`seed-snapshot.sh restore postgres` therefore refuses a dump whose marker differs from the database's.
After a BaSyx Go upgrade, migrate the dump once with BaSyx Go's own configuration service instead of re-seeding:

1. Bring up only `postgresql` from the arm's compose stack (not `aas-environment-go`) and restore into the empty database: `pg_restore --no-owner --no-acl --exit-on-error`.
2. Record the marker (`SELECT * FROM basyxsystem`), the counts of `aas`, `submodel`, `submodel_element`, `property_element`, `concept_description`, and the foreign keys (all `convalidated`).
3. `docker compose ... up basyx-config-go`: exit code 0, and no `BASYXCFG-TEMPORAL-CONFLICT` in its log.
4. Check: new marker and `clean`, counts unchanged, foreign keys all validated. Optionally compare columns and foreign keys with an empty database migrated by the same service (`createdb`, then `compose run --rm --no-deps -e POSTGRES_DBNAME=<it> basyx-config-go`). On 2026-12-03 they were identical.
5. Dump before BaSyx Go touches the database: `SNAPSHOT_PROVENANCE="..." seed-snapshot.sh snapshot postgres <name>` writes the dump and its sidecar together. (On 2026-12-03 the dump was taken by hand with `pg_dump --format=custom --no-owner --no-acl` and the sidecar written afterwards with `seed-snapshot.sh meta postgres synthetic` from a fresh restore of it. `meta` checks that the database holds every foreign key of the dump before recording it.)
6. Keep the old dump under a versioned name, and record both sha256 values in the manifest.

### Cells

`compose/run-sizeaxis-sweep.sh` runs all 12 cells (2 backends x 8.8/50/200 kB x top-level/nested), `REPEATS=5`, sequentially.
The PostgreSQL nested 200 kB cell is the slowest (72 s p50 per commit in the earlier run); allow days of wall-clock for the whole sweep.

If cells fail on infrastructure errors (the earlier sweep lost four to a Docker Hub DNS failure), rerun exactly the failed cells with `compose/run-sizeaxis-retry.sh` (edit the `run_cell` lines to the failed cells).
Do not curate partial sets: a cell has five repeats or it is rerun.

### Diagnostics (not curated)

- `compose/run-sizeaxis-c2a-200k.sh`: 200 kB with pre-images off, for the gate figure (932 of 1000).
- `compose/run-c2b-200k-with-stats.sh`, `compose/run-c2b-200k-bigbatch.sh`: explain the 200 kB latency jump.

Write their output to a scratch directory, not `docs/latency-results/`.
Each curated cell directory must hold one run set only (the earlier directory held two mongodb/top-level/200 kB sets, 3205 ms and 2963 ms).
`TestRenderLatencyReport` refuses to write the report while two run labels share a size-axis cell (backend, transport, placement, size) and names them.

## Manifest of `eval-2026-12-15` (fill in at the start of the campaign; one row per evaluation as it completes)

Its MongoDB rows (3, 4, the MongoDB parts of 5-8) are superseded by the manifest of `eval-2026-12-m17` below. Their raw data stay in `campaign-eval-2026-12-15`.

- Adapter commit / tag: `401bae7` / `eval-2026-12-15`
- Restart 2026-12-07: the tag stood on `c3857b4` until the fix of the PostgreSQL rename count (the PostgreSQL ground truth missed the rename commit, so the adapter's correct rename event scored as stale). The tag moved to `401bae7`, and every block of the first attempt is kept apart as superseded and is not curated. `postgres-kafka-noindex` is dropped from the rename/delete runs: it fails the harness's own sanity gate at N=1, which itself shows that the harness sees the defect.
- Image versions (`deploy/compose/.env`): MongoDB 8.0.9, PostgreSQL 16, Kafka 7.9.1, Mosquitto 2.1.2-alpine, BaSyx Java 2.0.0-milestone-10, BaSyx Go 1.1.6. Campaign `eval-2026-12-m17` changes only BaSyx Java, to 2.0.0-milestone-17 (manifest below)
- Host: Docker VM 24 CPU / 31 GiB
- Replica timing, once at the start of the campaign on a fresh `postgres-kafka` stack, before any measurement (in Git Bash prefix `MSYS_NO_PATHCONV=1`, or the container path is rewritten: `docker exec aas-postgresql-replica pg_test_timing -d 3` and `docker exec aas-postgresql-replica pg_test_fsync -s 2 -f /var/lib/postgresql/data/pg_test_fsync.tmp`): clock overhead `<ns per loop>`, `track_wal_io_timing` on, fsync `<ops/s for open_datasync / fdatasync / fsync>`.
  Measured 2026-12-07 17:51 (campaign block B0 of the restart on `401bae7`, PostgreSQL 16.16 replica, fresh stack, host quiet): clock overhead 17.84 ns per loop, fsync 555 / 526 / 276 ops/s (open_datasync / fdatasync / fsync, one 8 kB write; fdatasync 1.90 ms per op), the same regime as the superseded first attempt. `track_wal_io_timing` is switched on per stack start by `run-ordering.sh`. The PostgreSQL latency of a cell follows the fsync cost of its stack start. Compare each start's `sync_ms_per_sync` in `wal-<i>.txt` with this baseline.
- Embedded BaSyx Go read path: `third_party/basyx-go-components/VERSION` (tag `v1.1.6`, commit `b3c98b93431c2e340c3f14c4b9748c34c6840dbd`, 30 packages, patch `0001-bee-message-broker-jsonb.patch`). Go `1.25.0` → `1.27.4`.
  Module jumps against the earlier build (`go list -m all`): 151 new, none removed, 26 raised:
  `felixge/httpsnoop` 1.0.4→1.1.0, `go-logr/logr` 1.4.3→1.4.4, `jackc/pgx/v5` 5.10.0→5.13.0, `jackc/puddle/v2` 2.2.2→2.2.3, `klauspost/compress` 1.18.5→1.20.3, `pierrec/lz4/v4` 4.1.18→4.1.33, `stretchr/objx` 0.5.3→0.8.0, `stretchr/testify` 1.11.1→1.12.1, `otelhttp` 0.60.0→0.71.0, `otel`, `otel/metric`, `otel/trace` 1.41.0→1.47.0, `otel/sdk`, `otel/sdk/metric` 1.35.0→1.47.0, `x/crypto` 0.51.0→0.59.0, `x/mod` 0.35.0→0.42.0, `x/net` 0.53.0→0.63.0, `x/sync` 0.20.0→0.25.0, `x/sys` 0.45.0→0.50.0, `x/term` 0.43.0→0.48.0, `x/text` 0.37.0→0.44.0, `x/time` 0.11.0→0.15.0, `x/tools` 0.44.0→0.52.0, `genproto/googleapis/rpc` 2024-09-03→2026-09-28, `grpc` 1.67.0→1.84.0, `protobuf` 1.34.2→1.36.12.
- PCN cells: L-on (`postgres-kafka-outbox`), L-off (`ORDERING_WORKLOAD=pcn` on `postgres-kafka`), C3 (`postgres-c3`). K = 10 PCN submodels per cell (`ORDERING_PCN_SUBMODELS` default = highest concurrency), concurrency 1 and 10, fixed write rate `ORDERING_RATE=30,100` (30 writes/s at N=1 and in the gate, 100 at N=10) for L-on and L-off alike, every POST's response time recorded ("Client write time" in the latency report), 5 stack starts per latency cell. Each cell must show "rate held" (at most 1 % of writes late, at least 95 % of the target). Rerun rule, fixed before the campaign: if a stack start misses only the late limit while reaching at least 95 % of the target rate at every level, that start is rerun once, whole (both levels, `REPEATS=1`, a new stack start). Both runs stay in the data: the missed start's result file and its `wal-<i>.txt` move to a `superseded/` subfolder of the curated directory (both the run directory and the flat `docs/latency-results/`), which `LoadResults` does not read, and the held rerun takes its place. If the rerun misses the late limit again, the rerun goes to `superseded/` instead, the original start stays aggregated, and the cell is reported with a warning. Every rerun gets a line in row 7 below (arm, level, start, late count of both runs). A start whose sanity gate alone misses its rate is not rerun: the gate checks that the measurement is clean, not the load, and the report notes the miss apart from the compared cells. Record it in row 7. BaSyx Go's outbox as configured in `docker-compose.postgres-outbox.yml`: `BASYX_EVENTING_ENABLED`, `BASYX_EVENTING_OUTBOX_ENABLED`, sink `kafka`, format `cloudevents`, topic `basyx-outbox-events` (1 partition). Fixed in BaSyx Go 1.1.6 and not configurable: 4 workers per sink, 250 ms sleep after an empty poll, batch 1, one transaction per delivery. Defaults left as shipped: event feed off (`eventing.feed.enabled`), history mode off (`history.mode`).
- Replica timing baseline before the campaign (2026-12-06, not the campaign value): clock overhead 20.3 ns per loop, fdatasync 560 ops/s. Measure again at the start of the campaign.
- Write-path snapshots (machine-local, `SNAPSHOT_DIR=<workdir>/eval-snapshots`):
  - `synthetic.postgres.dump`: sha256 `d0a216f2ea56bab0faa443297466e7eba8fa6df7cf901db32fd931ca248d8b79`, schema `v1.2.4`, 40000 shells. Migrated on 2026-12-03 from the 2026-11-20 rc.6 dump (schema `v1.1.4`, sha256 `f6c85e6700b7e3f3130d591a8370ba29ce242e26969a33fdc7f1edd4c4eefce1`, kept as `synthetic-v1.1.4.postgres.dump`) by BaSyx Go's configuration service 1.1.6, and dumped before any other BaSyx Go service started. Counts, foreign keys and schema fingerprint are in the sidecar `synthetic.postgres.meta`. Every restore checks them (see "Migrating a PostgreSQL snapshot" above).
  - `synthetic.mongo.archive.gz`: sha256 `de8c4b1b38989f6799e13493d7174beffee7e992b03d5a1c7e566a0cb29dc829`, 2026-11-20, unchanged.
  - The size-axis snapshots (`axis-*`), 200 shells each, seeded on 2026-12-08 by the campaign blocks B7-seed at `401bae7` (MongoDB on BaSyx Java 2.0.0-milestone-10, PostgreSQL on BaSyx Go 1.1.6; `DATASET_TARGET_SUBMODEL_BYTES` 8800 / 50000 / 200000; deviation 3):
    - `axis-8.8k.mongo.archive.gz` sha256 `bc30114f9d03fe62ae83bf0525cf9979a942b3cb649a4e12fd6a781ac6525934`, `axis-8.8k.postgres.dump` sha256 `f6348f79533325bef0fc59d27f6f62d06cade6cb2446c48da4d7a25f95d41330`
    - `axis-50k.mongo.archive.gz` sha256 `c6a737e9cbad376f978a5a5f67ef4fb796dea0445676382afb7a3e5e4a990e0c`, `axis-50k.postgres.dump` sha256 `1355c10fc090020cd39043173342be38d74bccfa86aeced6e24eadb775dc8be0`
    - `axis-200k.mongo.archive.gz` sha256 `329a60054a04c5af913d1e15a2fd9d45ca863c6d2ee780b33ac66576f6686804`, `axis-200k.postgres.dump` sha256 `f0d8fc9cdac7ebe5ccf96611d72b76205d7a163ab99c283a10d58c61ae4e0c52`

| # | Evaluation | Run date | Result files | Notes |
|---|---|---|---|---|
| 1 | Encoding size + throughput | 2026-12-07 | `campaign-eval-2026-12-15/B1-encoding/results/benchmark_20261207T1*` (raw; curated into `encoding-results/`, commit `b035666`) | Block B1-encoding at `401bae7`, 5 runs, all four modes in `sizes`. Host isolated (docker stats in `head.txt`). Deviation 1 |
| 2 | Encoding publish latency | 2026-12-07 | `campaign-eval-2026-12-15/B1-publish/results/benchmark_20261207T1*` (raw; curated into `encoding-results/`, commit `b035666`) | Block B1-publish at `401bae7`, 10 runs, all four modes. Host isolated (docker stats in `head.txt`). Deviations 1 and 2 |
| 3 | Matrix | 2026-12-07 | `campaign-eval-2026-12-15/B2-matrix-*/run.log` (raw) | Six blocks at `401bae7`, one anchored test each: Adapter and Bridge x MongoDB and PostgreSQL 9/9 each, `TestBridgePostgresObservable` 4/4, `TestSinkSmokes` (NATS, MQTT, HTTP) 3/3, no subtest SKIP. `TESTCONTAINERS_RYUK_DISABLED=true`. Host isolated (docker stats in `head.txt`). Deviations 1 and 3 |
| 4 | Semantics divergence | 2026-12-07 | `campaign-eval-2026-12-15/B3-semantics/results/semantics-divergence-generated.md` (raw; curated into `docs/`, commit `9163a54`) | Block B3-semantics at `401bae7`, PASS. Host isolated (docker stats in `head.txt`). Deviations 1 and 3 |
| 5 | Write-path | 2026-12-07 (MongoDB), 2026-12-07/08 (PostgreSQL) | `campaign-eval-2026-12-15/B4a-mongo-{c0,c1,c2a,c2b}/results/`, `.../B4b-postgres-{c0,c1,c2,c3}/results/` (raw; curated into `docs/writepath-results/`, commit `8063d4d`); bring-up checks in `.../B4b-bringup-{c1,c3}/results/` | MongoDB: blocks B4a at `401bae7`, 5 repeats each, no write errors. Median ops/s at N=1/50: c0 221/4730, c1 177/2826, c2a 202/4038, c2b 193/3677. Host isolated (docker stats in `head.txt`). Deviation 1. PostgreSQL: blocks B4b at `401bae7`, 5 repeats each, no write errors. Median ops/s at N=1/50: c0 297/3835, c1 129/716, c2 185/3779, c3 115/625. Bring-up checks green: step 2 before and after the PATCH read c1 `replica 0 0`, c3 `logical 1 0`, and one `submodel.updated.v1` record each on `submodel-events` (c1) and `basyx-outbox-events` (c3). Two earlier `B4b-bringup-c1` attempts are in `discarded/` (missing example submodel, then a runner format defect; deviation 9). Diagnosed 2026-12-08 (`campaign-eval-2026-12-15/diag-c2-n2/FINDING.md`, two new stack starts, not curated): a bump at N=2 appears whenever the replica commits with fsync on the shared host disk. It vanishes with the adapter stopped or with the replica's `synchronous_commit` off, so the c2 cost at low concurrency is an upper bound of the shared-disk setup. The doubling did not reproduce (N=2 5.4-5.6 ms), consistent with the per-stack-start fsync regime. Campaign result kept as measured: `postgres-c2` p50 at N=2 is 10.0-10.7 ms in all 5 repeats, twice N=1 (5.3-5.8 ms), N=2 throughput does not scale (184 vs 185 ops/s) and N=5 varies 440-872 ops/s across repeats. Not seen in c0, c1 or c3. Host isolated (docker stats in `head.txt`) |
| 6 | Ordering / loss | 2026-12-07 | `campaign-eval-2026-12-15/B5-{mongo-kafka-c2b,mongo-kafka-c2a,mongo-mqtt-c2b}/results/` (raw; curated into `ordering/results/`, commit `8f01d1c`) | Blocks B5 at `401bae7`: three arms x 6 levels (1,2,5,10,20,50) x 5 repeats, 500 ops. Adapter clean in the correct arms at every level. `mongo-kafka-c2a` (degraded) clean at N=1 in all 5 repeats, loss in every repeat from N=2 on (lost=stale of 500: 65-130 at N=2, 266-297 at N=5, 468-483 at N=10, 486-494 at N=20/50). Host isolated (docker stats in `head.txt`). Deviation 1 |
| 7 | Commit-to-broker latency | 2026-12-07 (MongoDB), 2026-12-07/08 (PostgreSQL) | `campaign-eval-2026-12-15/B6a-lat-mongo-kafka-{c2b,c2a,c2b-bridge}/results/`, `.../B6a-f199-mongo-kafka-{c2b,c2a}-{rename,delete}/results/`, `.../B6b-lat-postgres-kafka/results/`, `.../B6b-f199-postgres-kafka-{rename,delete}/results/`, `.../B6c-pcn-{loff,loff-rerun1,lon}/results/` (raw; curated into `docs/latency-results/` and `ordering/results/`, commit `edcd6e2`) | MongoDB: blocks B6a at `401bae7`, 5 repeats each, one stack per invocation. Latency at concurrency 1,10 (c2b, c2a, c2b with bridge). Rename/delete at 1,2,5,10,20,50, 500 ops (deviation 5), adapter clean in `mongo-kafka-c2b`, `mongo-kafka-c2a` degraded (INFO only). Host isolated (docker stats in `head.txt`). Deviation 1. PostgreSQL (2026-12-07/08): `B6b-lat-postgres-kafka` and `B6b-f199-postgres-kafka-{rename,delete}` at `401bae7`, 5 stack starts each with `wal-1..5.txt`, rename/delete by the same protocol (deviation 5), adapter clean. Start 2 ran with an elevated `sync_ms_per_sync` in all three cells: latency 5.21 (others 2.19-2.22), rename 3.93 and delete 4.93 (others 2.28-2.37). PCN (B6c, 2026-12-07/08, `ORDERING_RATE=30,100`): `B6c-pcn-loff` start 4 missed the late limit at N=1 (late 11/500 = 2.2 % > 1 %, so rate not held, although the achieved rate was 30.0 of 30/s; that start ran with `sync_ms_per_sync` 3.11, others 1.82-1.96). Under the rerun rule it was rerun once, whole, as `B6c-pcn-loff-rerun1` (arm `postgres-kafka`, 2026-12-08, 1 stack start, late 3/500 at N=1, gate and N=10 late 0, rate held, `sync_ms_per_sync` 1.93). At curation the start-4 result and `wal-4.txt` go to `superseded/`, the rerun's `wal-1.txt` is renamed `wal-4.txt`, and L-off is starts 1-3, 5 plus the rerun. `B6c-pcn-lon` (2026-12-08): 5 stack starts, rate held in every cell (late max 3). Adapter clean. `basyx-outbox`: no lost, stale or unexpected, per-submodel order held (K=10 submodels), cross-submodel inversions about one inverted pair per event (gate 1137-1247 of 1000 events, N=1 575-650 of 500, N=10 317-950 of 500; by design: four concurrent workers deliver per ordering key, BaSyx Go 1.1.6 `internal/common/eventoutbox/worker.go:109`, `repository.go:160-162`; pre-tag smoke in the same range), addresses not verifiable from its schema. Start 1 ran with `sync_ms_per_sync` 3.53 (others 1.94-1.99) without a miss, but with adapter N=10 p50 16.7 ms (others 6.5-6.7). Host isolated (docker stats in `head.txt`), deviation 1. Paths `campaign-eval-2026-12-15/B6c-pcn-{loff,loff-rerun1,lon}/results/`. `postgres-kafka-noindex` dropped (deviation 7) |
| 8 | Size axis | 2026-12-08 | `campaign-eval-2026-12-15/B7-{mongo,pg}-{top,nested}-{8.8k,50k,200k}/results/` (raw; curated into `docs/latency-results/`, commit `edcd6e2`) | 12 cells at `401bae7`, 5 repeats each (PostgreSQL: 5 stack starts with `wal-1..5.txt`), per cell with `ORDERING_OUT` (deviation 4), adapter clean everywhere. Snapshots `axis-*` seeded in blocks B7-seed (see "Write-path snapshots", deviation 3). Host isolated (docker stats in `head.txt`). Deviation 1 |

## Manifest of `eval-2026-12-m17`

The MongoDB half of `eval-2026-12-15` rerun on BaSyx Java 2.0.0-milestone-17. The PostgreSQL rows above stay valid: between `401bae7` and `8b77ce4` only the harness and its configuration changed (`git diff eval-2026-12-15 eval-2026-12-m17 -- cmd internal ':!internal/itest'` touches only `cmd/importer/roundtrip_integration_test.go`).

- Adapter commit / tag: `8b77ce4` / `eval-2026-12-m17`, run tree a worktree at `<workdir>/aas-eval-m17`. Raw data in `<workdir>/campaign-eval-2026-12-m17` (README, `NIGHT-LOG.md`, `progress.md`, `RATES.md`), the B5 reruns in `campaign-eval-2026-12-m17-b5rerun` and `-b5rerun2`.
- Harness and configuration against `401bae7`:
  - BaSyx Java pinned to `2.0.0-milestone-17` in all three places.
  - `SPRING_MONGODB_*` instead of `SPRING_DATA_MONGODB_*`. With the old names milestone-17 answers a POST with HTTP 500.
  - The ordering MQTT arm subscribes to `.../value/updated`.
  - The rejected-publish counter matches both log wordings.
  - New `TestBasyxJavaPreflight`, and the transport cells.
- Image versions: as in `eval-2026-12-15` except BaSyx Java `2.0.0-milestone-17` (`deploy/compose/.env`). The testcontainers harness uses `eclipsebasyx/aas-environment:2.0.0-milestone-17` with `mongo:7` and `confluentinc/confluent-local:7.5.0`.
- Runner: copied from `campaign-eval-2026-12-15` with `RUN_TREE`, `EXPECT_COMMIT=8b77ce4`, `CAMPAIGN_TAG=eval-2026-12-m17` and `SNAPSHOT_DIR=<workdir>/eval-snapshots-m17`. `check_block.py` unchanged, called with `--commit 8b77ce4`.
- Queue (started 2026-12-12 01:02, host quiet): `B2-mongo B3 B5 B4a B6a-lat-mongo-kafka-c2b B6a-lat-mongo-kafka-c2a B6a-lat-mongo-kafka-c2b-bridge B7-seed-mongo-8.8k B7-seed-mongo-50k B7-seed-mongo-200k B7-mongo B6a-f199-mongo-kafka-c2b-rename B6a-f199-mongo-kafka-c2b-delete B6a-f199-mongo-kafka-c2a-rename B6a-f199-mongo-kafka-c2a-delete`. Every block ended green. Before every block `head.txt` lists only the idle buildkit container.
- Snapshots (`SNAPSHOT_DIR=<workdir>/eval-snapshots-m17`, machine-local, sha256 computed 2026-12-12 at curation):
  - `synthetic.mongo.archive.gz`: sha256 `de8c4b1b38989f6799e13493d7174beffee7e992b03d5a1c7e566a0cb29dc829`, the 2026-11-20 snapshot seeded on milestone-10, copied unchanged (deviation 1).
  - `axis-8.8k.mongo.archive.gz`: sha256 `8d2fd2d24ac17d6a819ce73a45845db2ae5fac940fec6e9bff03b61803badd35`, reseeded on milestone-17 in block B7-seed-mongo-8.8k (deviation 2).
  - `axis-50k.mongo.archive.gz`: sha256 `62f06d7138d36b5d1c4d7191daba277aaa0f0f2c61a644846b526637782b5043`, block B7-seed-mongo-50k.
  - `axis-200k.mongo.archive.gz`: sha256 `e9854c68d6e849e99e54abc97f4d84eac4e51e3703475ac166bff74cb076d341`, block B7-seed-mongo-200k.
  - Each matches the hash the seed block recorded in its `results/snapshot.sha256`.

Deviations:

1. **Write-path snapshot reused.** `synthetic.mongo.archive.gz` (40000 shells) was seeded on 2026-11-20 by BaSyx Java milestone-10 and copied unchanged into `eval-snapshots-m17`. A live probe on 2026-12-12 stored a submodel on milestone-10 and on milestone-17 with identical documents, including `_class` and `valueType`. Shells were not compared.
2. **Size-axis snapshots reseeded on milestone-17** (blocks B7-seed-mongo-*) into the separate snapshot directory. The milestone-10 `axis-*` snapshots in `eval-snapshots` are untouched.
3. **Leftover stack torn down.** Before the first block, a leftover compose stack from a non-curated MQTT smoke (`mongo-mqtt-c2b`, `REPEATS=1`, 100 ops, run from the main checkout with `CAMPAIGN_ALLOW_UNTAGGED=1`) was torn down. The smoke was green and is not part of this campaign.
4. **Host not quiet during the first run of B5-mongo-kafka-c2b.** `go vet` and `go test` ran on the host twice between 01:17 and 01:19, during the block's first repeat (block 01:16-01:30). The block was rerun after the queue (`campaign-eval-2026-12-m17-b5rerun`, 04:28-04:42).
5. **Host not quiet during the first rerun.** `go vet` ran on the host at about 04:37, during the rerun's fourth repeat, and a subagent computed write rates at 04:30-04:31 (file times of `RATES.md`).
6. **Rerun rule.** At 04:38, before any rerun number was read, the campaign log fixed that a second rerun (`campaign-eval-2026-12-m17-b5rerun2`, 04:42-04:55) with no go, git, docker or subagent work on the host is curated unconditionally. The campaign log's only entry stamped inside it (04:50, a subagent computing write rates) is misdated: that work's output files are dated 04:30-04:31, inside the first rerun. No other host work is recorded for the second rerun's window. It is the curated set. The first run and the first rerun stay raw. All three are green.

| # | Evaluation | Run date | Result files | Notes |
|---|---|---|---|---|
| 3 | Matrix, MongoDB | 2026-12-12 | `campaign-eval-2026-12-m17/B2-matrix-*/run.log` (raw) | Group B2-mongo, 10 blocks at `8b77ce4`, one anchored test each: `TestBasyxJavaPreflight`, `TestAdapterMongoMatrix` (Kafka), `-NATS`, `-MQTT`, `-HTTP`, `TestBridgeMongoMatrix` (NATS), `-Kafka`, `-MQTT` 9/9 each, `TestBridgeMongoObservable` 4/4, `TestSinkSmokes` 3/3, no subtest SKIP. After the queue (05:02-05:05, worktree at `8b77ce4`, not in a block): `TestAdapterMongoShellPut`, `TestAdapterMongoConceptDescriptionPut`, `TestBridgeMongoDeleteSelfObserved`, `TestBridgeMongoRestart` PASS (`extra-tests/`). Deviation 3 |
| 4 | Semantics divergence | 2026-12-12 | `campaign-eval-2026-12-m17/B3-semantics/results/semantics-divergence-generated.md` (raw; copied to `docs/`) | Block B3-semantics, PASS. Same outcome per case as `eval-2026-12-15`. Only ids, timestamps and the key order of BaSyx' `SME_UPDATED` payload differ |
| 5 | Write-path, MongoDB | 2026-12-12 | `campaign-eval-2026-12-m17/B4a-mongo-{c0,c1,c2a,c2b}/results/` (raw; curated into `docs/writepath-results/`) | Blocks B4a at `8b77ce4`, 5 repeats each after one discarded warm-up sweep, no write errors. Median ops/s at N=1/50: c0 216/4693, c1 91/3082, c2a 212/4157, c2b 209/4068. Pre-images 20,734.755 bytes per write in all 5 c2b repeats. Deviation 1 |
| 6 | Ordering / loss, MongoDB | 2026-12-12 | `campaign-eval-2026-12-m17/B5-{mongo-kafka-c2a,mongo-mqtt-c2b}/results/`, `campaign-eval-2026-12-m17-b5rerun2/B5-mongo-kafka-c2b/results/` (raw; curated into `ordering/results/`) | Blocks B5 at `8b77ce4`: three arms x 6 levels (1,2,5,10,20,50) x 5 repeats, 500 ops. Adapter clean in the correct arms at every level. `mongo-kafka-c2a` (degraded) clean at N=1, defects from N=2 on. `mongo-kafka-c2b` from the second rerun (deviations 4-6); `campaign-eval-2026-12-m17/B5-mongo-kafka-c2b` and `campaign-eval-2026-12-m17-b5rerun` stay raw |
| 7 | Commit-to-broker latency, MongoDB | 2026-12-12 | `campaign-eval-2026-12-m17/B6a-lat-mongo-kafka-{c2b,c2a,c2b-bridge}/results/`, `.../B6a-f199-mongo-kafka-{c2b,c2a}-{rename,delete}/results/` (raw; curated into `docs/latency-results/` and `ordering/results/`) | Blocks B6a at `8b77ce4`, 5 repeats each, one stack per invocation. Latency at concurrency 1,10 (c2b, c2a, c2b with bridge). Rename/delete at 1,2,5,10,20,50, 500 ops, adapter clean in `mongo-kafka-c2b`, `mongo-kafka-c2a` degraded. Bridge arm clean |
| 8 | Size axis, MongoDB | 2026-12-12 | `campaign-eval-2026-12-m17/B7-mongo-{top,nested}-{8.8k,50k,200k}/results/` (raw; curated into `docs/latency-results/` and `ordering/results/`) | 6 cells at `8b77ce4`, 5 repeats each, on the reseeded snapshots (deviation 2). Adapter clean everywhere |

Explanatory control outside the campaign: `basyx-java-linger-control-results.md` (BaSyx producer `linger.ms` 5 against 0, `8b77ce4` plus an uncommitted overlay, 3 repeats, not campaign data). It was repeated on `02144bf` as diagnostic block D1 of `eval-2026-12-16`.

## Manifest of `eval-2026-12-16`

Tag `eval-2026-12-16` on `02144bf`, run 2026-12-17 12:41 to 23:03 (main queue) and 23:19 to 2026-12-18 03:12 (diagnostic blocks, including the failed first start of deviation 2), host local time (CET), on a dedicated Linux host: 2 x AMD EPYC 9124 (32 cores, no SMT), 251 GiB RAM, one local NVMe SSD, Ubuntu 24.04, kernel 6.8.0, CPU governor `performance`, no CPU pinning. The host's other containers were stopped and its package and maintenance timers (apt, fstrim, e2scrub, fwupd, man-db, motd) paused for the campaign, and a monitor checked every 5 s during each block for containers outside the measured stack and found none with CPU load. BaSyx Go 1.1.6 and BaSyx Java 2.0.0-milestone-17 (`deploy/compose/.env`), container limits as in the reports (BaSyx 4 CPU / 4 GiB, database and PostgreSQL replica 4 CPU / 8 GiB, Kafka 2 CPU / 2 GiB, adapter 2 CPU / 1 GiB, the bridge without a limit). The run tree was a checkout of the tag (`EXPECT_COMMIT=02144bf`, every block's `head.txt` records the commit), and the snapshots were the files of the campaign's first run, checked against their sha256 before the queue started. Every block ran its pre-checks, its teardown and `check_block.py`, and every block of the main queue ended green at its first run.

The campaign first ran on 2026-12-16/17 on a laptop's Docker VM (24 CPU / 31 GiB). That run is superseded by this one and stays in git history. On the dedicated host the replica's `sync_ms_per_sync` lies at 0.037-0.203 ms over all 55 PostgreSQL stack starts, where the first run had 1.8-5.3 ms with a level that changed per start (its deviation 5, runbook at commit `9ba6762`). Without eventing a write at N=1 takes 2.3 (MongoDB) to 3.7 (PostgreSQL) times less time, so the closed-loop latency sweeps drive the adapter into backlog (see the latency notes).

Replica timing (block B0, fresh `postgres-kafka` stack, before any measurement): clock overhead 27.19 ns per loop, fsync 50,937 / 41,640 / 39,354 ops/s (open_datasync / fdatasync / fsync, one 8 kB write; fdatasync 24 µs per op).

| # | Evaluation | Run date | Result files | Notes |
|---|---|---|---|---|
| 1 | Encoding size, throughput and publish latency | 2026-12-17 | blocks B1-encoding, B1-publish (curated into `docs/encoding-results/`) | 5 and 10 runs, each block once |
| 3 | Matrix, both backends | 2026-12-17 | blocks B2-matrix-* (raw `run.log`) | Six blocks (AdapterMongo, BridgeMongo, AdapterPostgres, BridgePostgres 9/9 each, BridgePostgresObservable 4/4, SinkSmokes 3/3), all PASS |
| 4 | Semantics divergence | 2026-12-17 | block B3-semantics (copied to `docs/`) | PASS, same outcome for D1-D3 |
| 5 | Write-path, both backends | 2026-12-17 | blocks B4a-mongo-*, B4b-postgres-*, bring-up checks B4b-bringup-{c1,c3} (curated into `docs/writepath-results/`) | All eight arms back to back, 12:55-13:52. Bring-up checks: c1 `replica 0 0`, c3 `logical 1 0`, one `submodel.updated.v1` record each |
| 6 | Ordering / loss, MongoDB | 2026-12-17 | blocks B5-mongo-* (curated into `ordering/results/`) | Each block once |
| 7 | Commit-to-broker latency, rename, delete, PCN | 2026-12-17 | blocks B6a-*, B6b-*, B6c-* (curated into `ordering/results/` and `docs/latency-results/`) | PostgreSQL cells 5 stack starts each with `wal-<i>.txt`. PCN rate held in every cell, no rerun |
| 8 | Size axis, both backends | 2026-12-17 | blocks B7-{mongo,pg}-* (curated as row 7) | MongoDB cells on the milestone-17 `axis-*` snapshots |

Diagnostic blocks on `02144bf`, after the main queue (not curated into the reports):

- **D1, BaSyx Java producer `linger.ms`**: the control of `basyx-java-linger-control-results.md`, repeated with the same overlay. Its numbers are in that file.
- **D2, PostgreSQL write path over four stack starts** (`postgres-c0`, `-c1`, `-c2` in four rotated orders, 5 repeats each): `postgres-c2` N=1 throughput 1,039-1,049 ops/s and N=2 p50 1.00-1.04 ms over the four starts, `postgres-c0` 1,116-1,158 ops/s and 0.93-0.98 ms, `postgres-c1` 205-208 ops/s and 5.09-5.15 ms.
- **D3, `postgres-c2` at N=1 to 10 on one stack**: p50 at N=1 / N=2 of 0.89 / 1.00 ms with the adapter running, 0.84 / 0.94 ms with it stopped, 0.89 / 0.99 ms with the replica's `synchronous_commit` off and 0.85 / 0.95 ms with it back on.
- **D4, replica fsync over six stack starts** (10 write-path sweeps each): median `sync_ms_per_sync` per start 0.038-0.048 ms, `postgres-c2` N=1 throughput 1,041-1,068 ops/s per start.

The first run's diagnoses of a two-level PostgreSQL latency on the laptop (`diag-c2-n2`, `diag-pg-multistart`, `diag-pg-fsync`, on `401bae7` or `8b77ce4`) do not reproduce on this host.

Deviations:

1. **Local tag.** The tag exists only in the local repository, and the campaign ran from a checkout of it, so curation commits did not move the run tree. Commits after the tag change only `evaluation/docs/`, `evaluation/ordering/results/`, the knowledge base, tests and code comments, never the adapter's code.
2. **D1-linger-default first start.** Its first start failed after 19 s because the snapshot directory was given as a relative path that did not resolve from the run tree. Nothing was measured. The block was restarted with the absolute path and ran green, and the failed attempt is kept apart as discarded.
3. **Build check.** Before the queue, adapter and bridge rebuilt from the tag were byte-identical to the first run's binaries (output not archived). The runner's check after the queue did not pass: it opens the image of every adapter container start and compares its binary, and 88 of the 89 image IDs of the 98 adapter starts no longer existed. The container runtime's image store names an image by its index digest, which BuildKit's provenance attestation changes on every `compose up --build`. The one adapter image left after the queue is the image of the last adapter start, it was created before the queue began, and its binary and that of the bridge image are identical to the first run's. The four inspected rebuilds took 1.6-1.7 s each, which indicates cached rebuilds without new content, but the 88 removed images cannot be checked. The check was fixed for later campaigns (build attestations off, comparison by layer digests). For this campaign it is recorded as not passed, with this evidence beside it in the campaign folder (machine-local).
