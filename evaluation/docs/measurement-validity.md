# Which recorded measurements still hold

A ledger over the evaluation result sets: which commit produced each set, what
the adapter's event-content and identity changes did *after* it, and whether
the figures still stand. Written after the adapter's event content and identity
resolution were moved onto the database log rather than a read-back, so the
sorted answer survives in one place instead of being re-derived per claim.

What changed in the adapter since the result sets below were collected:

- **Event values** come from the log, not from a re-read — including the
  multi-row detail values of BaSyx Go's normalised schema, whose handler
  rewrites all rows on every update.
- **Numeric values** are emitted in their exact lexical form (a value around
  10^6 was previously rendered as scientific notation and arrived as a payload
  the reader could not parse back).
- **Identity** is resolved from an embedded index fed by the log, not by a live
  query; the index storage moved to a named volume between the two latency runs
  below (all the index-affected figures in the latency report are from after
  that move).

## Result sets

| Result set | Producing commit | Adapter changes after | Still holds |
|---|---|---|---|
| Commit-to-broker latency, PostgreSQL | `a8062d9` | multi-row detail change + test-only fixes; probe path untouched | yes |
| Commit-to-broker latency, MongoDB (c2a / c2b) | `8a32e7d` | none on the MongoDB arms | yes |
| Ordering defect counts, MongoDB (c2a / c2b) | `b2e2f69` | PostgreSQL-path only | yes |
| Event-semantics divergence | measured 2026-08-10 | not applicable — probes are `xs:string` | yes |
| Write-path, all six arms | `2ea1fcf` | see note below | yes |
| Publish-latency encoding benchmark | `cadaa63` | none — reconstruction never exercised | yes |
| Commit-to-broker latency, MongoDB bridge arm | `d447314` | none — first measurement of this arm | yes |

### Commit-to-broker latency, PostgreSQL

The `postgres-kafka` runs behind the latency report were measured at `a8062d9`,
after the value, numeric and identity changes and after the index moved to real
storage. The only adapter work merged after that run touches multi-row detail
values (a BaSyx Go MultiLanguageProperty handler) and the test suite — neither
reaches the probe property (`OrderingProbe`, `xs:long`) the harness writes, so
the measured path is byte-identical. Stands.

### Commit-to-broker latency, MongoDB (c2a / c2b)

The MongoDB arms were measured during the pipeline-span-instrumentation session
at `8a32e7d`. Between that commit and the report's stated `a8062d9`, the adapter
changes are the PostgreSQL identity-index storage move (compose-level, on the
PostgreSQL volume) and a span-recorder change — measurement instrumentation,
not event content. Neither touches what the MongoDB arms publish. Stands.

### Ordering defect counts, MongoDB (c2a / c2b)

The five-repeat defect-count sweeps of both pre-image arms ran at `b2e2f69`
(13 Aug). Everything after that that could touch event content or identity
behavior is confined to the PostgreSQL source (identity index, value and
numeric fixes); the one MongoDB-source change in the window is span
instrumentation, which defect counts do not depend on. Stands.

### Event-semantics divergence

The divergence harness writes only `xs:string` probe values (initial /
out-of-band / changed), so no numeric value above ~10^6 was ever compared — the
lexical-form fix cannot have touched this result set. The value and identity
changes alter what the *adapter* publishes; the divergence measurement compares
whether each mechanism *fires* for a given mutation, which is orthogonal. No
re-run. See `semantics-divergence-measured.md` for the provenance.

### Write-path, all six arms

Measured at `2ea1fcf` — the run constant records that commit, and it predates
the identity index. The measurement is client-observed REST latency: the
adapter's own work reaches it only through CPU or storage contention on the
shared Docker VM, and both changes are small against the request pipeline the
harness drives. The MongoDB arms are untouched by PostgreSQL-path-only changes.
Stands; the run constant is deliberately not updated, because it names the
software measured.

### Publish-latency encoding benchmark

The benchmark encodes the wire payload of pre-built events and measures
producer-to-broker publish latency; the adapter's change-stream reconstruction
is never on its path. Stands; the run constant records `cadaa63`.

### Commit-to-broker latency, MongoDB bridge arm

Measured at `d447314`, the commit that merged the bridge benchmark harness
(`ArmBridge`, `ORDERING_INCLUDE_BRIDGE`, the bridge compose overlay and BEE
registration). Unlike the other rows in this table, there is no earlier
baseline to diff against — `cmd/bridge` never had a commit-to-broker figure
before this run, so this measurement is the baseline itself, not a
re-validation of a prior one. Five repeats at N=1/N=10 against the same
40k-shell/240k-submodel synthetic dataset and probe element as the adapter
rows, adapter and bridge scored simultaneously against the same load. All
repeats clean on both arms (zero lost/stale/unexpected/skipped, zero
misaddressed, zero inversions). Stands.

## Where each result set lives

| Result set | Report | Raw results | Run constants |
|---|---|---|---|
| Commit-to-broker latency (both backends) | `latency-results.md` | `latency-results/` | embedded in the report |
| Ordering defect counts, MongoDB | per-run `README.md` in the result dirs | `../ordering/results/` | `../ordering/results/RUN-CONSTANTS.md` |
| Event-semantics divergence | `semantics-divergence-generated.md` | harness-written, overwritten | `semantics-divergence-measured.md` |
| Write-path | `writepath-results.md` | `writepath-results/` | embedded in the report |
| Encoding benchmark | `encoding-results.md` | `encoding-results/` | embedded in the report |
