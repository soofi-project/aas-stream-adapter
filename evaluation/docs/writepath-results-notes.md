## What the numbers say

**The legacy in-band approach costs the client.** `C1-C0`: p50 is 4.6-30.2%
higher and sustained throughput 6.0-26.7% lower at every concurrency level.
Making the client wait for a broker publish inside the request is measurable,
and the penalty is worst under load (N=50: +30.2% p50, -26.7% throughput,
+50.5% p95).

**Merely observing is close to free.** `C2a-C0`: p50 within +2.4%, throughput
within -2.9% at every level, and the signs scatter. Attaching a change-stream
reader to a running repository barely registers on the write path — the
observer does not sit in the request.

**CDC beats in-band eventing — with pre-images off.** `C2a-C1` favours the
adapter at every concurrency level on every headline metric: p50 6.2-21.7%
lower, throughput 5.2-38.8% higher, and p95 lower at all six levels. This is
the comparison that isolates the mechanism (out-of-band vs. in-band publish)
from the pre-image feature. That arm loses values under concurrent writes (see
the dual-write evaluation), so it isolates the mechanism only; it is a
measurement arm, not a configuration the adapter ships.

**Pre-images are not free.** `C2b-C2a`: throughput is lower at all six levels
(-2.6, -6.0, -7.3, -10.1, -4.8, -16.2%) and p50 higher at all six (+3.7% to
+20.6%). A consistent sign across every level is what separates this from
noise. The storage cost: exactly one pre-image per write, 7,200 for 7,200
writes, 149.3 MB, **20,735 bytes per write** — ~2.4x the 8.8 kB serialised
submodel, consistent with BaSyx's MongoDB serialisation carrying `_class`
metadata at every nesting level.

**`C2b-C1` is the comparison that matters for the shipped configuration, and it
is not a uniform win.** The adapter with pre-images on has the lower p50 at five
of six levels (N=1, 2, 5, 20, 50: -18.7, -7.0, -7.4, -2.4, -5.5%) and the higher
throughput at N=1, 2, 5 and 50 (+23.2, +5.3, +6.6, +16.3%). At N=20 throughput
is a tie (+0.1%); at N=10 it is slower (+1.9% p50, -2.1% throughput). Quote
`C2a-C1` for the mechanism and `C2b-C2a` for the price of granularity; `C2b-C1`
mixes the two.

**PostgreSQL: logical decoding has a measurable price.** `C2-C0`: p50 0.8-13.9%
higher, rising monotonically with concurrency, and throughput 4.3-17.3% lower.
`wal_level=logical` plus an active replication slot plus the adapter is not
free to the client on this backend — a correction to the earlier single-sweep
run, which reported the same delta as within ±2% and therefore negligible.

**The WAL byte counters still do not resolve that cost, and now show why.**
They are an absolute LSN difference over the sweep window, so they include
checkpoints, autovacuum and other background work. Across the five repeats
`wal_bytes_per_write` runs 900.8, 892.3, 304.6, 207.1, 207.0 on C0 and 609.6,
941.1, 585.5, 228.5, 228.0 on C2 — a 4.4x spread *within* one arm, which
swamps any difference between the arms and even inverts their order in the
first repeat. The amplification table below reports one arbitrary repeat per
arm and should be read as an illustration of that spread, not as a
measurement. The latency answer does not depend on it.

## Reading these numbers responsibly

**Five sweeps per arm, medians reported.** Every cell is the median of five
measured sweeps run back to back on the same warm process, with the min-max
range shown alongside. Deltas are computed from medians. This replaces an
earlier single-sweep run whose tail deltas could not be separated from
run-to-run variance — and which, as the two corrections above show, both
overstated one effect and missed two others.

**Dispersion is not uniform across cells.** Most p50 cells span under 15% of
their median across the five repeats. Six of the 36 reach more: `mongo-c2b` 29%
at N=20 and N=50 and 15% at N=10, `mongo-c1` 24% at N=10, and `mongo-c0` 17% at
N=50 and 16% at N=1. Deltas of a few percent against a spread that
wide are not separable; the claims above rest on sign consistency across all six
concurrency levels, not on any single cell.

**A full sweep is discarded per arm.** The first sweep after a container start
is not steady state: repeated runs of the same configuration differed by a
factor of 2.3 in throughput between run 1 and run 2, then agreed within 1.3%.
Without this protocol the deltas would measure JVM warmth at several times the
magnitude of the real effect. Residual warm-up is still visible inside the
repeats — `mongo-c2b` p50 at N=1 is highest in the first of the five
(5.21, 4.87, 5.01, 4.78, 4.92 ms) — so the reported median may sit slightly above
the arm's steady state at the lightest level.

**Pre-image accumulation across repeats was checked, and does not bite.**
Nothing is restored between repeats and retention is 3,600 s, so each repeat on
`mongo-c2b` runs against a pre-image collection that also holds the sweeps
before it, the discarded warm-up sweep included (7,200 documents before the
first measured repeat, rising to 36,000 before the fifth). The per-repeat
series does not degrade with that growth — N=50 throughput scatters between
2,335 and 3,500 ops/s without a trend — so the min-max range is genuine
run-to-run dispersion rather than a drift range, and `bytes_per_write` is
identical across all five.

**Amplification denominators include the warmup ops.** The probe samples the
database before the first warmup op and after the last measured one, so
`write_ops` is 7,200 (6 cells x (1,000 measured + 200 warmup)), not 6,000.
`inserts_per_sec` divides by the measured phase's wall clock only and is
indicative; `bytes_per_write` is the figure to quote.

**The working set is supplied, not discovered.** BaSyx Java cannot serve
`GET /submodels` over 240,000 submodels. Verified against the source:
`CrudSubmodelRepository.getAllSubmodels(PaginationInfo)` calls `findAll()` and
materialises the result twice — into a `List` and again into a sorted
`TreeMap` — before `PaginationSupport` applies the limit in memory, so even
`limit=1` pins the heap and never returns. That method sits in the
backend-agnostic layer rather than in the MongoDB backend, and the
`semanticId`-filtered overload does push `$match`/`$sort`/`$limit` down to the
database — so the optimised path is the one that already filters, and the
unoptimised one is the one that returns everything. Addressing a submodel by id
is unaffected, so the write path is measurable; only discovery is not.

**Cross-backend numbers are observations, not one of the deltas.** The arms are
comparable within a backend, not across: BaSyx Go on PostgreSQL is faster on
this workload (p50 3.36 ms vs 4.78 ms at N=1) but the runtimes, schemas and
storage engines all differ at once. The same dataset is 240,000 MongoDB
documents but 14,640,000 PostgreSQL `submodel_element` rows.

**No C1 for PostgreSQL.** BaSyx Go ships no event mechanism to compare
against, which is itself a finding rather than a gap in this run.

**Why a synthetic dataset.** The measurement depends on data volume and
document size, not on realistic content: the write path addresses submodels by
id, so it never pages the collection and is insensitive to what the documents
contain. The synthetic dataset is used because a reviewer can regenerate it
from this repository and re-run every number here, which a machine-local
folder of industrial files does not allow.

## Validity

Measured at two adapter commits, because the two backends were run at different
times. The PostgreSQL arms (2026-08-11) ran at `2ea1fcf`, which predates the
identity index and the event-content fixes. The MongoDB arms (2026-09-09) ran at
`117a1c7`; the result files do not record the image, and the commit is inferred
from the history, which has no commit on any ref between 2026-09-06 and
2026-09-10. Both sets of figures still hold for what this evaluation measures:
client-observed REST latency, where adapter-internal work reaches the client only
through CPU or storage contention on the shared Docker VM, small against the
request pipeline the harness drives. The MongoDB arms (C0 / C1 / C2a / C2b) are
untouched by PostgreSQL-path-only changes; the PostgreSQL arms (C0 / C2) sit on
the logical-decoding cost, which lives on the client path regardless of how the
adapter resolves identity or takes changed values from the log. The run constants
name the commits measured, not the current one, so the software under test stays
identifiable.

## Capture against no eventing (C2b-C0), as quoted in the paper

Computed from `writepath-results/mongo-c0_*.json` and `mongo-c2b_*.json` the same way as the other deltas (median of five sweeps per cell, delta of medians). The paper's `tab:writepath` has three column pairs: C1-C0, C2b-C0 and C2b-C1. The pre-images-off arm (C2a) is a diagnostic and is not in the paper.

| N | p50 | throughput | p95 | p50 ranges overlap |
|---:|---:|---:|---:|---|
| 1 | +3.0 % | -0.8 % | -16.2 % | yes |
| 2 | +5.5 % | -4.7 % | -5.4 % | yes |
| 5 | +9.6 % | -8.7 % | -0.6 % | no |
| 10 | +6.6 % | -7.9 % | -6.1 % | yes |
| 20 | +7.4 % | -7.6 % | +12.8 % | yes |
| 50 | +23.0 % | -14.8 % | +25.9 % | yes |

The sign is consistent across all six levels for p50 and throughput. The claim rests on that consistency, not on single cells: five of six p50 ranges overlap and the throughput delta at N=1 is -0.8 %. p95 is not consistent in sign and is not quoted.
