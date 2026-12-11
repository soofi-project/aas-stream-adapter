# Event-semantics divergence: BaSyx Go outbox vs. CDC adapter

Companion to [`semantics-divergence-measured.md`](semantics-divergence-measured.md),
which compares the adapter with BaSyx Java's eventing decorator on MongoDB.
This run asks the same question on PostgreSQL: does BaSyx Go's outbox fire for
an **API call** or for a **persisted change**?

The measured tables live in **[`semantics-go-outbox-generated.md`](semantics-go-outbox-generated.md)**,
which the harness **overwrites on every run**. This file holds the provenance.

## Provenance

| | |
|---|---|
| Harness | `TestSemanticsDivergenceGoOutbox`, `evaluation/matrix/` |
| BaSyx Go | `eclipsebasyx/aasenvironment-go:1.1.6`, outbox on, Kafka sink, CloudEvents |
| PostgreSQL | 16, plus the adapter's replica |
| Kafka | `confluentinc/confluent-local:7.5.0` |
| Topology | both mechanisms active on one stack, separate topics |
| Measured | 2026-12-11 (two runs, same result) |
| Measured at | `main` at `c3aa737` plus the harness committed with this report on `feature/go-outbox-noop-semantics` (outside campaign `eval-2026-12-15`) |

## Regenerate

```bash
cd evaluation
DOCKER_HOST=npipe:////./pipe/docker_engine TESTCONTAINERS_RYUK_DISABLED=true \
  SEMANTICS_GO_OUTBOX_REPORT_OUT=../docs/semantics-go-outbox-generated.md \
  go test -tags=integration ./matrix/ -run 'TestSemanticsDivergenceGoOutbox$' -v -timeout 20m
```

The path is relative to `evaluation/matrix/`. `DOCKER_HOST` is needed on the
Windows/Rancher Desktop host only.

## Headline

| Case | Mutation | BaSyx Go outbox | CDC adapter |
|---|---|---|---|
| G1 | PATCH with the value already stored | **emits** `submodel.updated.v1` | silent |
| G2 | PATCH with a new value (control) | emits | emits |

Before the cases, a gate checks that one ordinary PATCH yields exactly one
outbox event, so an event after G1 belongs to the no-op. The outbox delivers
different submodels concurrently (four workers), so each case ends only once
`event_outbox` is empty after a barrier write.

Finding: `docs/knowledge/findings/postgresql/basyx-go-outbox-noop-event.md`.
