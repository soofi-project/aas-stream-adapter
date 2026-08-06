## What the numbers say

**The hypothesis holds, and the effect is large.** The legacy in-band approach
(C1) makes the client wait for the broker publish; CDC does not. Reading the
`C2b-C1` table: the adapter is **12–39% faster on p50** across every
concurrency level and sustains **15–60% more throughput**. The gap widens with
load, which is what an in-band publish on the request path predicts.

**Merely observing costs nothing.** `C2a-C0` is within ±3% on p50 at every
level — attaching a change-stream reader is not measurable on the write path.
The same holds on PostgreSQL: `C2-C0` is within ±2% on p50, so `wal_level=logical`
plus an active replication slot plus the adapter is likewise free to the client.

**Pre-images are free in latency and expensive in bytes.** `C2b-C2a` shows no
latency penalty (p50 within ±8%, sign inconsistent — noise, not signal). The
cost is entirely storage: C2b wrote **exactly one pre-image per write**, 7,200
inserts for 7,200 writes, **149.3 MB — 20,735 bytes per write**. That is the
figure paper §6.2 currently leaves unquantified. It is ~2.4× the 8.8 kB
serialised submodel, which is consistent with BaSyx's MongoDB serialisation
carrying `_class` metadata on every nesting level.

## Reading these numbers responsibly

**One run per arm.** p50 and sustained throughput are stable across repeated
runs (±1.3%, measured); **p95/p99 are not**. Several tail deltas in the tables
are run-to-run noise rather than effects — the clearest case is N=10, where
mongo-C0's baseline cell happened to carry a tail spike (p95 21.1 ms against
~10 ms at its neighbouring levels), which inverts the sign of Δp95/Δp99 for
both `C1-C0` and `C2a-C0` at that one level. Quote p50 and throughput; treat
individual tail cells as indicative.

**A full sweep is discarded per arm.** The first sweep after a container start
is not steady state: repeated runs of the same configuration differed by a
factor of 2.3 in throughput between run 1 and run 2, then agreed within 1.3%.
Without this protocol the deltas would have measured JVM warmth at several
times the magnitude of the real effect.

**Amplification denominators include the warmup ops.** The probe samples the
database before the first warmup op and after the last measured one, so
`write_ops` is 7,200 (6 cells x (1,000 measured + 200 warmup)), not 6,000.
`inserts_per_sec` still divides by the measured phase's wall clock only and is
indicative; `bytes_per_write` is the figure to quote.

**The PostgreSQL WAL figures do not resolve the effect.** C2 shows *fewer* WAL
bytes per write than C0 (649 vs 871), which is not a real result: WAL bytes are
an absolute LSN difference over the sweep window and therefore include
checkpoints, autovacuum and other background work. The measurement is too
coarse to isolate the decoding cost at this write volume. The latency answer
(`C2-C0` within ±2%) does not depend on it.

**The working set is supplied, not discovered.** BaSyx Java cannot serve
`GET /submodels` over 240,000 submodels at all. Verified against the source:
`CrudSubmodelRepository.getAllSubmodels(PaginationInfo)` calls `findAll()` and
materialises the result twice — into a `List` and again into a sorted
`TreeMap` — before `PaginationSupport` applies the limit in memory, so even
`limit=1` pins the heap and never returns. That method sits in the
backend-agnostic layer rather than in the MongoDB backend, and the
`semanticId`-filtered overload does push `$match`/`$sort`/`$limit` down to the
database — so the optimised path is the one that already filters, and the
unoptimised one is the one that returns everything. Addressing a submodel by id
is unaffected (146 ms), so the write path is measurable; only discovery is not.
The targets are therefore handed to the harness as a file.

**Cross-backend numbers are observations, not one of the four deltas.** The
arms are comparable within a backend, not across: BaSyx Go on PostgreSQL is
faster on this workload (p50 3.38 ms vs 5.06 ms at N=1) but the runtimes,
schemas and storage engines all differ at once. Two asymmetries worth
recording: the same dataset is 240,000 MongoDB documents but **14,640,000
PostgreSQL `submodel_element` rows** (61 rows per submodel), and seeding it
took 32m42s on PostgreSQL against 19m01s on MongoDB.

**No C1 for PostgreSQL.** BaSyx Go ships no event mechanism to compare
against, which is itself a finding rather than a gap in this run.
