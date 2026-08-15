## What the numbers say

**The legacy in-band approach costs the client.** `C1-C0`: p50 is 2.0-19.9%
higher and sustained throughput 3.2-30.3% lower at every concurrency level.
Making the client wait for a broker publish inside the request is measurable,
and the penalty is worst under load (N=50: +19.9% p50, -30.3% throughput).

**Merely observing is close to free.** `C2a-C0`: p50 within +4.5%, throughput
within -3.6% at every level. Attaching a change-stream reader to a running
repository barely registers on the write path — the observer does not sit in
the request.

**CDC beats in-band eventing — with pre-images off.** `C2a-C1` favours the
adapter at every concurrency level on both headline metrics: p50 1.6-15.0%
lower, throughput 2.7-41.1% higher. This is the comparison that isolates the
mechanism (out-of-band vs. in-band publish) from the pre-image feature. The
tails agree except at N=10, where p95 is 10.1% higher — one cell against five,
and inside that arm's dispersion.

**Pre-images are not free, and that is a correction.** `C2b-C2a`: throughput is
lower at all six levels (-1.0, -4.5, -5.0, -7.3, -6.5, -17.2%) and p50 higher
at five of six (up to +10.6%). A consistent sign across every level is what
separates this from noise. The storage cost is unchanged from the earlier
measurement: exactly one pre-image per write, 7,200 for 7,200 writes,
149.3 MB, **20,735 bytes per write** — ~2.4x the 8.8 kB serialised submodel,
consistent with BaSyx's MongoDB serialisation carrying `_class` metadata at
every nesting level.

**Consequently `C2b-C1` is no longer a uniform win.** The adapter with
pre-images on is faster at N=1, 2, 5 and 50 (p50 -6.0 to -11.0%) but *slower*
at N=10 and N=20 (+2.3%, +2.6% p50; throughput -4.7%, -3.9%). Element
granularity is bought with the pre-image write, and at mid concurrency that
purchase consumes the advantage the out-of-band publish provides. Quote
`C2a-C1` for the mechanism and `C2b-C2a` for the price of granularity; the
combined `C2b-C1` figure mixes the two and changes sign.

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
early repeats. The amplification table below reports one arbitrary repeat per
arm and should be read as an illustration of that spread, not as a
measurement. The latency answer does not depend on it.

## Reading these numbers responsibly

**Five sweeps per arm, medians reported.** Every cell is the median of five
measured sweeps run back to back on the same warm process, with the min-max
range shown alongside. Deltas are computed from medians. This replaces an
earlier single-sweep run whose tail deltas could not be separated from
run-to-run variance — and which, as the two corrections above show, both
overstated one effect and missed two others.

**Dispersion is not uniform across cells.** Most p50 cells span under 10% of
their median across the five repeats, but `mongo-c2b` reaches 28-31% at N=10
and N=20. Deltas of a few percent against a spread that wide are not
separable; the claims above rest on sign consistency across all six
concurrency levels, not on any single cell.

**A full sweep is discarded per arm.** The first sweep after a container start
is not steady state: repeated runs of the same configuration differed by a
factor of 2.3 in throughput between run 1 and run 2, then agreed within 1.3%.
Without this protocol the deltas would measure JVM warmth at several times the
magnitude of the real effect. Residual warm-up is still visible inside the
repeats — `mongo-c2b` p50 at N=1 trends downward across the five
(4.97, 4.63, 4.64, 4.59, 4.50 ms) — so the reported median sits slightly above
the arm's steady state at the lightest level.

**Pre-image accumulation across repeats was checked, and does not bite.**
Nothing is restored between repeats and retention is 3,600 s, so repeat *k* on
`mongo-c2b` runs against a pre-image collection holding *k-1* sweeps' worth of
documents (7,200 rising to 36,000). The per-repeat series does not degrade
with that growth — N=50 throughput scatters and if anything rises
(3,557 -> 3,744 ops/s) — so the min-max range is genuine run-to-run dispersion
rather than a drift range, and `bytes_per_write` is identical across all five.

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
this workload (p50 3.36 ms vs 4.48 ms at N=1) but the runtimes, schemas and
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

Measured at adapter commit `2ea1fcf`, which predates the identity index and
the event-content fixes. The figures still hold: this evaluation measures
client-observed REST latency, and adapter-internal work reaches it only through
CPU or storage contention on the shared Docker VM, where both changes are small
against the request pipeline the harness drives. The MongoDB arms (C0 / C1 /
C2a / C2b) are untouched by PostgreSQL-path-only changes; the PostgreSQL arms
(C0 / C2) sit on the logical-decoding cost, which lives on the client path
regardless of how the adapter resolves identity or takes changed values from
the log. The run constant above names the commit measured, not the current one,
so the software under test stays identifiable.
