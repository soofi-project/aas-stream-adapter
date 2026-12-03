# Evaluation campaign: runbook and manifest

One pinned campaign produces every number the paper cites.
Run it from the commit tagged `eval-2026-11`; `source evaluation/compose/campaign-env.sh` enforces that and exports the commit to the image tag and to every report renderer.

## Fixed environment

- BaSyx Java `2.0.0-milestone-10` everywhere: compose (`deploy/compose/.env`), and the testcontainers harness (`internal/itest/basyx.go`, `evaluation/matrix/integration_harness_test.go`).
- Docker VM 24 CPU / 31 GiB; ports 8081, 27017, 9093 free; `TESTCONTAINERS_RYUK_DISABLED=true`; `SEED_DIR` empty.
- Rules for every run: `down -v` between arms; discard one sweep, then k=5; adapter started after the snapshot restore; MQTT at QoS 1 in both arms (BaSyx publishes at Paho's default of 1, the overlay pins the adapter to 1) and never compared with Kafka; a failed sanity gate is a harness bug.

## Run order

Cheapest first.
Each step names where the curated output goes.

| # | Evaluation | Command (from `evaluation/`, after `source compose/campaign-env.sh`) | Output |
|---|---|---|---|
| 1 | Encoding size and throughput | `go test ./benchmark/ -run TestEncodingComparison` x5 | `docs/encoding-results/`, then `TestRenderCuratedReport` |
| 2 | Encoding publish latency | `BENCH_RUN=1 go test ./benchmark/ -run TestPublishLatency` x10 | same directory |
| 3 | Matrix S1-S9, sinks, observable cell | `go test ./matrix/ -tags=integration -run Test{Adapter,Bridge}{Mongo,Postgres}Matrix`, one at a time | log into the manifest below |
| 4 | Semantics divergence | `go test ./matrix/ -tags=integration -run TestSemanticsDivergence` | `docs/semantics-divergence-generated.md`; Java version in `-measured.md` |
| 5 | Write-path, 6 arms | `compose/run-arm.sh <arm> <targets>`, `REPEATS=5` | `docs/writepath-results/`, `TestRenderCuratedReport` |
| 6 | Dual-write loss and ordering | `ORDERING_CONCURRENCY=1,2,5,10,20,50 ORDERING_OPS=500 REPEATS=5 compose/run-ordering.sh <arm> <probe>` for `mongo-kafka-c2b`, `mongo-kafka-c2a`, `mongo-mqtt-c2b` | `ordering/results/`; paper table: `ORDERING_TABLE_IN=results/<kafka-set>,results/<mqtt-set> go test ./ordering -run TestRenderOrderingReport` writes `docs/ordering-results.md` (paths relative to `evaluation/ordering/`) |
| 7 | Commit-to-broker latency incl. bridge | `compose/run-ordering.sh`, `REPEATS=5` (default concurrency 1,10) | `docs/latency-results/`, `TestRenderLatencyReport` |
| 8 | Size axis | below | `docs/latency-results/`, same renderer |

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

Snapshots land in `compose/.snapshots/` (machine-local, gitignored).
The probe is `urn:synthetic:writepath:submodel:000009:00`.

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

## Manifest (fill in at the start of the campaign; one row per evaluation as it completes)

- Adapter commit / tag: `<short sha>` / `eval-2026-11`
- Image versions (`deploy/compose/.env`): MongoDB 8.0.9, PostgreSQL 16, Kafka 7.9.1, Mosquitto `<exact tag>`, BaSyx Java 2.0.0-milestone-10, BaSyx Go 1.1.5
- Host: Docker VM 24 CPU / 31 GiB

| # | Evaluation | Run date | Result files | Notes |
|---|---|---|---|---|
| 1 | Encoding size + throughput | 2026-11-16 | `encoding-results/benchmark_20261116T09*` | 5 runs, all four modes in `sizes`; run at `eval-2026-11` plus uncommitted `compare_test.go`; host not isolated, repeat in isolation |
| 2 | Encoding publish latency | 2026-11-16 | same directory | 10 runs, all four modes; owl-bridge and soofi-agent stacks live, repeat in isolation |
| 3 | Matrix | 2026-11-16 | `matrix/results/2026-11-16/*.log` | Adapter and Bridge x MongoDB and PostgreSQL, 9/9 scenarios each, `TestSinkSmokes` (NATS, MQTT, HTTP), `TestBridgePostgresObservable`; `TESTCONTAINERS_RYUK_DISABLED=true` |
| 4 | Semantics divergence | | | |
| 5 | Write-path | | | |
| 6 | Ordering / loss | 2026-11-16 | `ordering/results/*_20261116T*` | three arms x 6 levels x 5 repeats at `1aaa9ac`, `GOFLAGS=-count=1` (see `RUN-CONSTANTS.md`) |
| 7 | Commit-to-broker latency | | | |
| 8 | Size axis | | | |
