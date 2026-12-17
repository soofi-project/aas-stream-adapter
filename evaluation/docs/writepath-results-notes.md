## What the numbers say

All eight arms come from campaign `eval-2026-12-16` at adapter commit `02144bf`,
the four MongoDB arms on BaSyx Java 2.0.0-milestone-17 and the four PostgreSQL
arms on BaSyx Go 1.1.6 (2026-12-17). Percentages below are the deltas of per-cell
medians from the tables above.

### MongoDB / BaSyx Java

**The legacy in-band approach costs the client at every level.** `C1-C0`: p50 is
61.7-150.3 % higher and throughput 33.0-58.4 % lower, and neither the p50 nor the
throughput ranges of the two arms overlap at any level. The absolute p50 cost
stays between 6.05 and 7.36 ms, so the relative penalty is largest at N=1
(+150.3 % p50, -58.4 % throughput) and smallest at N=50 (+61.7 %, -33.0 %).
The p95 penalty is largest at N=2 (+178.1 %) and smallest at N=50 (+15.8 %).

**Observing costs little.** `C2a-C0`: p50 is +0.3 to +4.8 % (at most 0.30 ms)
and throughput -6.3 to +0.7 %. p50 is higher at all six levels, throughput lower
at five (N=10: +0.7 %). The p50 ranges overlap at four of six levels (N=2 and N=5
separate), the throughput ranges at three (N=2, N=5 and N=50 separate). The
reader does not sit in the request. Contention for the shared host and the
change-stream work inside mongod are both open explanations, and neither was
measured.

**Capture as deployed costs the writer a little, consistently.** `C2b-C0` (the
headline capture column): p50 +3.4 to +8.4 %, at most +0.58 ms, throughput -4.4
to -9.9 %. Both are worse at all six levels. The p50 ranges separate at N=2, 5,
10 and 20 and overlap at N=1 and N=50, the throughput ranges separate at N=2, 5,
10 and 50. The tail is larger at N=50: p95 +59.8 % with throughput -9.9 %. Table
at the end.

**Pre-images add a small cost, mostly within the spread.** `C2b-C2a`: p50 +0.7
to +4.6 %, throughput -1.0 to -6.0 %, and the p50 and throughput ranges overlap
at five of six levels (both separate at N=10). The p95 is higher at N=2 to N=50
(+2.8 to +16.1 %) and 0.6 % lower at N=1. The storage cost is exactly one
pre-image per write, 7,200 for 7,200 writes, 149.3 MB, **20,735 bytes per
write**: ~2.4x the 8.8 kB serialised submodel, identical in all five repeats.

**Out-of-band beats in-band publishing.** `C2a-C1` favours the adapter at every
level in p50 (-37.2 to -59.3 %) and throughput (+40.0 to +134.2 %), and the p50
and throughput ranges separate at all six levels. This isolates the mechanism
(out-of-band vs. in-band publish) from the pre-image feature. The `mongo-c2a` arm
loses values under concurrent writes (`ordering-results.md`, the
`mongo-kafka-c2a` table), so it is a measurement arm, not a configuration the
adapter ships.

**`C2b-C1`, the shipped configuration against in-band, wins on p50 and throughput at every level.**
The adapter has the lower p50 (-34.5 to -58.2 %) and the higher throughput
(+34.5 to +130.0 %) at all six levels, and neither the p50 nor the throughput
ranges overlap at any level. The p95 at N=50 is higher (+38.0 %, `C2a-C1` +18.8 %). Quote `C2a-C1` for the mechanism and `C2b-C2a` for
the price of granularity.

### PostgreSQL / BaSyx Go

**BaSyx Go's outbox costs the writer more than the adapter except at N=2, and caps throughput.** `Outbox-C0`
(`postgres-c1` minus `postgres-c0`): p50 +131 to +923 %, throughput -57.2 to
-83.3 % at every level. Outbox throughput peaks at N=10 (733 ops/s) and declines
to 671 ops/s at N=50, where `postgres-c0` reaches 4,012 ops/s. At N=1 the
outbox adds +4.58 ms p50.

**The adapter's relative cost falls with load, its absolute cost does not.** `C2-C0`:
p50 +2.31 ms (+73.5 %) at N=1 and +3.31 ms (+40.8 %) at N=50. Apart from N=2,
the absolute p50 cost stays at 2.3-3.3 ms (N=1, 5, 10, 20, 50: 2.31, 2.54, 2.32,
2.73, 3.31 ms). Throughput is -40.4 % at N=1 and -11.0 % at N=50, where
`postgres-c0` itself nears saturation (3,714 to 4,012 ops/s from N=20 to N=50,
p95 45 ms). `C2-Outbox`: the adapter costs the writer less than the outbox at
every level except N=2 (p50 -29.4 % at N=1, -86.2 % at N=50,
throughput +41.9 % and +432.4 %). At N=2 it costs more (p50 +35.2 %, throughput
-25.8 %, both ranges separate). At N=5 the p50 and throughput ranges overlap,
through c2's 60 % spread there.

**The adapter's cost at low concurrency is an upper bound of this setup.** The
adapter applies each commit to its replica, a separate PostgreSQL instance that
shares the host's disk with BaSyx' database here. A diagnosis outside the campaign,
on the previous build `401bae7` and not repeated on `02144bf`
(`campaign-eval-2026-12-15/diag-c2-n2/FINDING.md`, two new stack starts), showed:
with the replica's `synchronous_commit` switched off, the c2 curve comes close to
the adapter-stopped phase at every level (N=1 3.3 vs 3.4 ms, N=2 4.0 vs 3.8,
N=10 5.2 vs 4.6, the two phases from different stack starts), and switching it
back on restores the cost. The replica's commit
fsync competing with the primary's on one disk is therefore the likely mechanism.
Only the replica's fsync was toggled, and the disks were never separated.
`synchronous_commit=off` was a diagnostic only, not an option: the adapter confirms
the slot after the replica commit. That a replica on its own storage avoids most of
the cost is an inference, not measured.

**`postgres-c2` at N=2 doubles again.** p50 10.48-12.74 ms over the five repeats
(median 11.24), 2.06x N=1 (5.46 ms), with throughput flat (180 vs 177 ops/s), and
N=5 spreads 491-710 ops/s. The previous campaign showed the same doubling (median
10.48 ms), but the two diagnostic stack starts did not: they showed 5.4-5.6 ms at
N=2 against 4.0-4.2 ms at N=1. Every PostgreSQL arm here is one stack start, and PostgreSQL latency
follows the host's fsync level per stack start, so cross-arm deltas on this
backend are coarse. Read the N=2 deltas involving c2 with that in mind.

**The outbox and the adapter add up only at high load.** `C3-C2` (outbox on top of the adapter)
against `Outbox-C0` (outbox alone), p50 in ms: N=1 +2.93 vs +4.58, N=5 +4.09 vs
+5.72, N=10 +6.53 vs +8.06, N=20 +11.61 vs +13.17, N=50 +74.29 vs +74.85. Below
N=50 the sum is sub-additive (`C3-C2` 36 % below `Outbox-C0` at N=1, 12 % at N=20), and N=2 breaks
the comparison (-1.50 vs +4.72) through the c2 doubling above.

**The WAL byte counters do not measure the capture cost.** They are an LSN
difference over the sweep window and include checkpoints and other background
work. Per write and repeat: c0 8,452-8,988, c1 9,248-9,579, c2 7,808-8,427,
c3 9,313-9,684 bytes. c2 writes less WAL per write than c0 although it runs at
`wal_level=logical`, so the counter reflects each stack start's background work
more than the arm. The slot's lag lies at 40-45 MB (c2) and 11-47 MB (c3) before
and after every repeat. Within a c3 repeat it rises by 10-20 MB in four of five,
but it does not grow across repeats.

## Reading these numbers responsibly

**Five sweeps per arm, medians reported.** Every cell is the median of five
measured sweeps run back to back on the same warm process, with the min-max
range shown alongside. Deltas are computed from medians.

**One stack start per arm.** All five sweeps of an arm share one stack start, on
both backends. All eight arms ran back to back on 2026-12-17, the four PostgreSQL
arms between 02:23 and 03:02 and the four MongoDB arms between 03:02 and 03:16. On
PostgreSQL the latency level differs between stack starts (see the c2 diagnosis),
so the spread within an arm understates the spread between arms.

**Dispersion is not uniform across cells.** Most p50 cells span under 15 % of
their median across the five repeats. Three of the 48 reach more: `postgres-c2`
60 % at N=5 and 20 % at N=2, and `mongo-c1` 56 % at N=50. The two widest are
widened by a single repeat (`postgres-c2` 10.19 ms against 6.09-6.83 ms,
`mongo-c1` 24.09 ms against 15.27-16.01 ms). The MongoDB claims rest on sign
consistency across the six levels and on whether the ranges overlap, not on any
single cell. Several PostgreSQL claims quote single cells (N=1, the c2 N=2
doubling) and are coarse for that reason.

**A full sweep is discarded per arm.** The first sweep after a container start
is not steady state, so `run-arm.sh` runs and discards one warm-up sweep per arm.
`mongo-c2b` p50 at N=1 per repeat is 4.82, 4.48, 4.49, 4.52, 4.36 ms. The first
measured repeat is still the highest, the other four lie within 0.16 ms of each
other, so the median does not depend on it.

**Pre-image accumulation across repeats does not bite.** Nothing is restored
between repeats and retention is 3,600 s, so each repeat on `mongo-c2b` runs
against a pre-image collection that also holds the sweeps before it (7,200
documents before the first measured repeat, 43,200 after the fifth). N=50
throughput per repeat is 3,932, 4,010, 3,557, 4,013 and 4,008 ops/s. The series
does not decline, and the last two repeats, with the most pre-images, are among
the highest, so the growing collection does not slow the arm. `bytes_per_write`
is identical across all five.

**Amplification denominators include the warmup ops.** The probe samples the
database before the first warmup op and after the last measured one, so
`write_ops` is 7,200 (6 cells x (1,000 measured + 200 warmup)), not 6,000.
`bytes_per_write` is the figure to quote.

**The working set is supplied, not discovered.** BaSyx Java 2.0.0-milestone-10
could not serve `GET /submodels` over 240,000 submodels. Verified against the
milestone-10 source, not re-checked on milestone-17:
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
this workload (`c0` p50 3.15 ms vs 4.30 ms at N=1), but the runtimes, schemas and
storage engines all differ at once. The same 240,000 submodels are 240,000 MongoDB
documents but 14,640,000 PostgreSQL `submodel_element` rows.

**Why a synthetic dataset.** The measurement depends on data volume and
document size, not on realistic content: the write path addresses submodels by
id, so it never pages the collection and is insensitive to what the documents
contain. The synthetic dataset is used because a reviewer can regenerate it
from this repository and re-run every number here, which a machine-local
folder of industrial files does not allow.

## Validity

All arms ran at adapter commit `02144bf` (tag `eval-2026-12-16`), the MongoDB arms
on BaSyx Java 2.0.0-milestone-17 and the PostgreSQL arms on BaSyx Go 1.1.6. Every
arm ran from its campaign runner, with five sweeps after a discarded warm-up sweep
and no write errors. The MongoDB arms restore the `synthetic.mongo.archive.gz`
snapshot that BaSyx Java 2.0.0-milestone-10 seeded on 2026-11-20, reused
unchanged as in `eval-2026-12-m17` (see `campaign-runbook.md`). BaSyx Go's outbox
is disabled as shipped in c0 and c2 and enabled in c1 and c3
(`docker-compose.postgres-outbox.yml`), and the bring-up checks before c1 and c3
(each its own stack start) recorded the database state (`replica 0 0` resp.
`logical 1 0`: wal_level, slot count, pending outbox rows) and a delivered
`submodel.updated.v1` record. Within the measured stacks of c1 and c3 the evidence
for an active outbox is the drain step, which ran and passed. Only the idle
buildkit container was running before any block (docker stats in the campaign
folder's `head.txt`), which covers containers only.

## Capture against no eventing (C2b-C0)

Computed from `writepath-results/mongo-c0_*.json` and `mongo-c2b_*.json` the same way as the other deltas (median of five sweeps per cell, delta of medians).

| N | p50 | throughput | p95 | p50 ranges overlap |
|---:|---:|---:|---:|---|
| 1 | +4.5 % | -4.4 % | -4.2 % | yes |
| 2 | +8.4 % | -4.6 % | +10.8 % | no |
| 5 | +5.6 % | -5.2 % | +0.7 % | no |
| 10 | +4.9 % | -5.4 % | +1.2 % | no |
| 20 | +3.4 % | -5.6 % | +4.3 % | no |
| 50 | +5.9 % | -9.9 % | +59.8 % | yes |

p50 is higher and throughput lower at all six levels. p95 is higher at five levels and 4.2 % lower at N=1. The p50 ranges separate at N=2, 5, 10 and 20, and overlap at N=1 and N=50.
