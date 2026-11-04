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
| Commit-to-broker latency, PostgreSQL | `d3f9bd1` | re-verified against the identity-index fixes below | yes |
| Commit-to-broker latency, MongoDB (c2a / c2b) | `8a32e7d` | none on the MongoDB arms | yes |
| Ordering defect counts, MongoDB (c2a / c2b) | `b2e2f69` | PostgreSQL-path only | yes |
| Event-semantics divergence | measured 2026-08-10 | not applicable — probes are `xs:string` | yes |
| Write-path, all six arms | `2ea1fcf` | see note below | yes |
| Publish-latency encoding benchmark | `cadaa63` | none — reconstruction never exercised | yes |
| Observed-state cache latency, both backends | `dc3df9e` | first measurement | yes |
| Commit-to-broker latency, MongoDB bridge arm | `d447314` | none — first measurement of this arm | yes |

### Commit-to-broker latency, PostgreSQL

Re-run at `d3f9bd1` to check the `a8062d9`-era baseline against two identity-index
fixes that landed 2026-09-05 (`a618f8a`): `idshort_path` writes are now skipped
on TOASTed-unchanged WAL tuples instead of clobbering the index with an empty
path, and `submodelIdentifier` resolutions are memoized per transaction. Both
touch the identity-index mechanism the report's Notes section attributes the
PostgreSQL arm's latency to, so the prior "Stands" verdict was unverified
against them rather than a considered judgment.

The re-run (5 repeats, 500 ops/cell, N=1 and N=10, same synthetic dataset and
probe element, same snapshot as the original) found no measurable change:
handoff p50 4.2-4.7 ms and pipeline p50 5.5-5.9 ms, matching the prior run's
4.3-4.5 ms / 5.9-6.2 ms inside noise. This is expected, not a coincidence — the
default value-sweep workload writes one row per commit, so the per-transaction
memoization never triggers (it only pays off on structural writes touching many
rows under one root), and the TOASTed-column fix changes correctness of the
index, not the fsync volume the figures are attributed to. All 5 repeats clean
on both cells (zero lost/stale/unexpected/skipped, zero misaddressed, zero
inversions).

The `postgres-kafka-noindex` and `postgres-kafka-tmpfs` control arms were not
re-run: neither appears in the Result sets table above, so there was no
existing "still holds" claim to invalidate for them, and this re-run gives no
evidence the identity-index fixes would move either control's numbers. Stands.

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

### Observed-state cache latency, both backends

First measurement of this result set — there is no prior run to check for
drift. 5 independent repeats per backend (MongoDB 200 ops/arm with 20-op warmup, PostgreSQL 100 ops/arm with 40-op warmup), measured
at `dc3df9e`: MongoDB (BaSyx Java) as two separate bridge processes per repeat
(one per cache state, each against its own fresh infra), PostgreSQL (BaSyx Go)
as four sequential ABBA-ordered bridge restarts per repeat against one stack
(replication-slot exclusivity), pooled per cache state before reporting. Zero
`barrier_timeout`/`delete_barrier_timeout` warnings across all 10 invocations.
Stands; the run constants are embedded in the report.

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
| Encoding benchmark | `encoding-results.md` (current), `encoding-results-20260811.md` (earlier revision, publish latency) | `encoding-results/`, `encoding-results-20260811/` | embedded in the report |
| Observed-state cache latency | `observed-cache-latency-results.md` | `observed-cache-latency-results/` | embedded in the report |
