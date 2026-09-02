# Evaluation

Evaluation code: cross-backend test
matrix, the dual-write comparison, and payload-encoding benchmarks. This is a
**separate Go module** from the adapter/bridge — it is not part of the
adapter's release surface and is not built or tested by the root
`go test ./...` / `go build ./...`.

## Principle: black box only

Code under this module drives the adapter/bridge as external processes or
Docker containers (see `../Dockerfile`, `../deploy/compose/`) and observes
their output on the configured sinks (Kafka/NATS/MQTT/HTTP). It never
imports `internal/*` packages from the root module.

## Layout

- `matrix/` — shared test-matrix harness, per-cell scenarios, and the
  sink smoke tests
- `ordering/` — dual-write vs. CDC event ordering and fidelity, measured
  against BaSyx Java's own repository eventing, over Kafka and over MQTT
- `writepath/` — client-observed AAS REST write latency across the compose arms
- `benchmark/` — payload encoding size/throughput benchmark
- `docs/` — paper-input writeups, e.g. the edge-case catalogue
- `compose/` — docker-compose overlays for evaluation runs, layered on top
  of `../deploy/compose/`

## Running

```bash
cd evaluation
go build ./...
go test ./...
```

## Integration test matrix

`matrix/` drives the adapter and bridge binaries end-to-end against real
infrastructure — MongoDB/PostgreSQL, BaSyx Java/Go, and the Kafka, NATS,
MQTT and HTTP sinks — all as testcontainers plus a host-side binary built
from the root module. Every cell is behind the `integration` build tag, so
a plain `go test ./...` never touches Docker.

### Prerequisites

- A working Docker daemon (Rancher Desktop on the dev machine). The suite
  pulls `mongo:7`, `confluentinc/confluent-local:7.5.0`,
  `eclipsebasyx/aas-environment`, `postgres`, the BaSyx Go environment,
  `nats:2.10` and `eclipse-mosquitto:2.0.18`.
- `TESTCONTAINERS_RYUK_DISABLED=true` — on this machine the testcontainers
  **ryuk** reaper container fails to start under Rancher/WSL. Each test
  tears its own containers down via `t.Cleanup`; ryuk is only the
  safety-net reaper, so disabling it is safe.
- A generous `-timeout`. A cell boots several containers, builds the
  binary, and waits out a live-tailing warmup; `-timeout=30m` leaves
  headroom on a cold image cache.

### Cells and their invocations

Run **one cell at a time**, not `go test -tags=integration ./...` over the
whole tree. Running everything in one invocation puts enough container
pressure on Rancher/WSL that testcontainers' Docker network creation can
intermittently panic (`StartNetwork`) — an environmental resource issue,
not a test defect. See the "Known environment quirks" section in the repo
root's development notes.

```bash
# adapter × MongoDB (BaSyx Java) → Kafka — S1–S9 change-type, key,
# ObservableReference shape and payload granularity
cd evaluation && TESTCONTAINERS_RYUK_DISABLED=true \
  go test ./matrix/ -tags=integration -run=TestAdapterMongoMatrix -v -timeout=30m

# adapter × PostgreSQL (BaSyx Go) → Kafka — same catalogue, WAL source
cd evaluation && TESTCONTAINERS_RYUK_DISABLED=true \
  go test ./matrix/ -tags=integration -run=TestAdapterPostgresMatrix -v -timeout=30m

# bridge × MongoDB → NATS — which BasicEventElement registration levels
# (R1–R5) receive a routed event per scenario
cd evaluation && TESTCONTAINERS_RYUK_DISABLED=true \
  go test ./matrix/ -tags=integration -run=TestBridgeMongoMatrix -v -timeout=30m

# bridge × PostgreSQL (BaSyx Go) → NATS — same registration-level question
# over a WAL source, change perspective
cd evaluation && TESTCONTAINERS_RYUK_DISABLED=true \
  go test ./matrix/ -tags=integration -run=TestBridgePostgresMatrix -v -timeout=30m

# bridge × PostgreSQL → NATS, EVENT_PERSPECTIVE=observable — the only
# end-to-end coverage of the observable-perspective translation stage;
# asserts payloads (observableReference, source, dedup), not just counts
cd evaluation && TESTCONTAINERS_RYUK_DISABLED=true \
  go test ./matrix/ -tags=integration -run=TestBridgePostgresObservable -v -timeout=30m

# bridge × MongoDB/PostgreSQL → NATS, publish-latency overhead of the
# materialized observed-state cache: exact-match (relExact, cache never
# consulted) vs. ancestor (relChangeBelow, cache.Get() + freshness-barrier
# gate) registration, under EVENT_PERSPECTIVE=observable with
# EVENT_PERSPECTIVE_CACHE on and off — the empirical basis for the paper's
# "Two Perspectives" contribution. Reports both per-arm latency and, via a
# sequence token embedded in each written value, the paired same-write delta
# between the two arms. Override OBSERVED_CACHE_LATENCY_OPS/_WARMUP (default
# 15/3) for a paper-quality run. Raw output goes to evaluation/matrix/results/
# (gitignored, machine-local); curate representative runs into
# evaluation/docs/observed-cache-latency-results/ for the paper, matching the
# writepath-results/ and latency-results/ convention.
cd evaluation && TESTCONTAINERS_RYUK_DISABLED=true \
  go test ./matrix/ -tags=integration -run=TestObservedCacheLatencyMongo -v -timeout=30m
cd evaluation && TESTCONTAINERS_RYUK_DISABLED=true \
  go test ./matrix/ -tags=integration -run=TestObservedCacheLatencyPostgres -v -timeout=30m

# sink dimension: adapter × MongoDB → NATS / MQTT / HTTP, scenario S1
cd evaluation && TESTCONTAINERS_RYUK_DISABLED=true \
  go test ./matrix/ -tags=integration -run=TestSinkSmokes -v -timeout=30m

# event-semantics divergence: BaSyx's own Kafka eventing AND the adapter live
# at once on one stack, separate topics — the same mutation seen by both.
# Characterizes operation-driven vs. state-driven eventing
cd evaluation && TESTCONTAINERS_RYUK_DISABLED=true \
  SEMANTICS_REPORT_OUT=../docs/semantics-divergence-generated.md \
  go test ./matrix/ -tags=integration -run=TestSemanticsDivergence -v -timeout=30m
```

`TestSemanticsDivergence` is the only cell that runs **both** event
mechanisms simultaneously, which is what makes each case the same mutation
observed twice rather than a comparison across runs. It is also the only
cell that writes outside the REST API — the out-of-band case updates the
submodel document straight in MongoDB, which is invisible to an
application-layer decorator by construction. `SEMANTICS_REPORT_OUT` is
optional; without it the report only goes to the test log. The path is
resolved from the **package** directory (`evaluation/matrix/`), which is
where `go test` runs the binary — hence the `../`. The measured output is
committed at `docs/semantics-divergence-generated.md` and wrapped with its
provenance in `docs/semantics-divergence-measured.md`.

`TestSinkSmokes` is the sink dimension the other three cells leave out —
they all observe Kafka. It is also the only coverage of the HTTP sink and
therefore of the `eventing.Run` pipeline (fire-and-forget, no checkpoint),
which is structurally different from the checkpointed `mirror.Run`
pipeline every other cell exercises.

### Race detection

`go test -race` needs cgo and a C compiler, neither of which is available
on the Windows dev machine. The repo root's `scripts/race.sh` wrapper works
around that by running inside a `golang` Docker image — but it mounts the
repo at `/workspace` and runs with `-w /workspace`, i.e. inside the **root**
module, so it cannot run these cells. Race-detecting the evaluation module
would need the wrapper to switch to `-w /workspace/evaluation`.

## Payload-encoding benchmark

`benchmark/` measures the wire-size, encode/decode throughput, and
producer-side publish latency of the adapter's two payload encoding modes
(`json` vs. `json+blob`). Size and throughput are pure in-process
micro-benchmarks; publish latency brings up a Kafka testcontainer.

Headline size comparison (deterministic; one-decimal figures from
`TestEncodingComparison`, integer percentages also printed by
`TestSizesReportTable`):

| fixture         | json bytes | json+blob bytes | overhead |
|-----------------|-----------:|----------------:|---------:|
| small Property  |        490 |             605 |    23.5% |
| medium Submodel |      3'141 |           4'141 |    31.8% |
| large Submodel  |     21'624 |          28'785 |    33.1% |

The overhead approaches the theoretical base64 ratio (~33.3%) as payloads
grow; on tiny messages the fixed Blob envelope framing eats a relatively
larger share.

Run modes:

```bash
# Size table + encode/decode benchmarks (no Docker)
cd evaluation && go test ./benchmark/ -v
cd evaluation && go test ./benchmark/ -bench=. -benchmem -benchtime=2s

# One-shot paper artifact: size table + encode/decode throughput as JSON
cd evaluation && go test ./benchmark/ -run=TestEncodingComparison -v
# → writes results/benchmark_<ts>.json (override dir with BENCH_OUT=...)

# End-to-end publish latency against a Kafka testcontainer
cd evaluation && TESTCONTAINERS_RYUK_DISABLED=true \
  BENCH_RUN=1 go test ./benchmark/ -tags=integration -run=TestPublishLatency -v
# also available as a testing.B:
cd evaluation && TESTCONTAINERS_RYUK_DISABLED=true \
  go test ./benchmark/ -tags=integration -bench=BenchmarkPublishLatency -benchtime=200x

# Render a curated results directory as Markdown (no Docker)
cd evaluation && BENCH_REPORT_IN=../docs/encoding-results \
  BENCH_REPORT_OUT=../docs/encoding-results.md \
  go test ./benchmark/ -run=TestRenderCuratedReport -v
```

`BENCH_WARMUP` (default 50) and `BENCH_OPS` (default 500) control the
latency test's warmup and measured op count per cell. `BENCH_RUN=1` is
mandatory for `TestPublishLatency` — without it the test skips and still
reports `PASS`.

The reportable protocol — k = 5, both modes measured interleaved, and why
neither is optional — is in `docs/README.md` alongside the write-path one.
The published numbers live in `docs/encoding-results.md`.
