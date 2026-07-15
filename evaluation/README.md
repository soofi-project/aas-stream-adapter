# Evaluation

Evaluation code: cross-backend test
matrix, dual-write baselines, and payload-encoding benchmarks. This is a
**separate Go module** from the adapter/bridge — it is not part of the
adapter's release surface and is not built or tested by the root
`go test ./...` / `go build ./...`.

See `docs/superpowers/specs/2026-07-13-evaluation-subfolder-design.md` in
the repo root for the design rationale.

## Principle: black box only

Code under this module drives the adapter/bridge as external processes or
Docker containers (see `../Dockerfile`, `../deploy/compose/`) and observes
their output on the configured sinks (Kafka/NATS/MQTT/HTTP). It never
imports `internal/*` packages from the root module.

## Layout

- `matrix/` — shared test-matrix harness and per-cell scenarios (#107–#111)
- `baseline/` — dual-write baseline services for direct comparison (#69, #70)
- `benchmark/` — payload encoding size/throughput benchmark (#73)
- `smoke/` — sink smoke tests: NATS, MQTT, HTTP (#112)
- `docs/` — paper-input writeups, e.g. the edge-case catalogue (#113)
- `compose/` — docker-compose overlays for evaluation runs, layered on top
  of `../deploy/compose/`

## Running

```bash
cd evaluation
go build ./...
go test ./...
```

## Payload-encoding benchmark (#73)

`benchmark/` measures the wire-size, encode/decode throughput, and
producer-side publish latency of the adapter's two payload encoding modes
(`json` vs. `json+blob`). Size and throughput are pure in-process
micro-benchmarks; publish latency brings up a Kafka testcontainer.

Headline size comparison (deterministic; one-decimal figures from
`TestEncodingComparison`, integer percentages also printed by
`TestSizesReportTable`):

| fixture         | json bytes | json+blob bytes | overhead |
|-----------------|-----------:|----------------:|---------:|
| small Property  |        464 |             579 |    24.8% |
| medium Submodel |      3'115 |           4'115 |    32.1% |
| large Submodel  |     21'598 |          28'759 |    33.2% |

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
```

`BENCH_WARMUP` (default 50) and `BENCH_OPS` (default 500) control the
latency test's warmup and measured op count per cell.
