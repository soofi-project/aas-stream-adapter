# Event-semantics divergence: BaSyx native eventing vs. CDC adapter

Paper input for the claim that the two mechanisms answer different questions.
BaSyx Java implements eventing as a decorator around the repository operation,
so it fires when an **API call** happened; the adapter reads the oplog, so it
fires when **persisted state** changed.

The measured tables live in **[`semantics-divergence-generated.md`](semantics-divergence-generated.md)**,
which is written by the harness and **overwritten on every run** — this file
holds the provenance, which is not, so a regeneration cannot destroy it.

## Provenance

| | |
|---|---|
| Harness | `TestSemanticsDivergence`, `evaluation/matrix/` |
| BaSyx Java | `2.0.0-milestone-17` |
| MongoDB | 7, single-node replica set |
| Kafka | `confluentinc/confluent-local:7.5.0` |
| Topology | both mechanisms active on one stack, separate topics |
| Measured | campaign `eval-2026-12-m17` at `8b77ce4` (block B3-semantics, 2026-12-12) on `2.0.0-milestone-17`. Earlier runs had the same outcome per case: campaign `eval-2026-12-15` at `401bae7` on `2.0.0-milestone-10` (curated in `9163a54`, in git history) and the first run on 2026-08-10 on `2.0.0-milestone-11`. Against the `eval-2026-12-15` run only the ids, the timestamps and the key order of BaSyx' `SME_UPDATED` payload differ (milestone-17: `id`, `smElement`, `smElementPath`, `type`, and inside `smElement` `modelType`, `idShort`, `value`, `valueType`) |

Both mechanisms run simultaneously so that each case is the *same* mutation
seen by both observers; comparing across two runs would confound the difference
with run-to-run variation.

## Validity

Still holds as of the adapter's event-content and identity changes. The harness
writes only `xs:string` probe values (initial / out-of-band / changed), so the
later change to emit numeric property values in their exact lexical form (which
matters only above ~10^6) never touched a value this run compared. The value
and identity changes alter what the *adapter* publishes; this measurement
compares whether each mechanism *fires* for a given mutation, which is
orthogonal. No re-run — see `measurement-validity.md`.

## Regenerate

```bash
cd evaluation
TESTCONTAINERS_RYUK_DISABLED=true \
  SEMANTICS_REPORT_OUT=../docs/semantics-divergence-generated.md \
  go test -tags=integration ./matrix/ -run TestSemanticsDivergence -v -timeout 30m
```

The path is relative to `evaluation/matrix/` — `go test` runs the binary from
the package directory, not from `evaluation/`.

## Headline

| Case | Mutation | BaSyx native | CDC adapter |
|---|---|---|---|
| D1 | PATCH with the value already stored | **emits** `SME_UPDATED`, carrying the *unchanged* value | silent |
| D2 | write applied straight to MongoDB | silent | **emits** |
| D3 | PATCH with a new value (control) | emits | emits |

D3 is a control, not filler: without it, a BaSyx whose Kafka feature never
started would make D1 and D2 both look like confirmed predictions.
