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
