## What the numbers say

All eight arms ran in campaign `eval-2026-12-15` at adapter commit `401bae7`,
MongoDB on BaSyx Java 2.0.0-milestone-10 (2026-12-07) and PostgreSQL on BaSyx Go
1.1.6 (2026-12-07/08). Percentages below are the deltas of per-cell medians from
the tables above.

### MongoDB / BaSyx Java

**The legacy in-band approach costs the client.** `C1-C0`: p50 is 5.8-27.1 %
higher and throughput 7.3-40.3 % lower at every concurrency level. The penalty
is worst under load (N=50: +27.1 % p50, -40.3 % throughput, +162.4 % p95).

**Observing is not free on this run.** `C2a-C0`: p50 is 4.2-13.6 % higher and
throughput 5.2-14.6 % lower, with the same sign at all six levels. The reader
does not sit in the request. Contention for the shared host and the change-stream
work inside mongod are both open explanations; neither was measured. The previous
curated set (in git history before this campaign) showed ±2.4 % with mixed signs,
so this cost is new to this run and its cause is not established.

**Capture as deployed costs the writer.** `C2b-C0` (the paper's capture
column): p50 +8.5 to +17.9 %, throughput -8.1 to -22.3 %, with the same sign at
all six levels and no overlap of the p50 ranges at any level (table at the end).

**Pre-images cost a little more on top.** `C2b-C2a`: throughput is lower at all
six levels (-1.4 to -8.9 %) and p50 higher at all six (+1.5 to +5.8 %). The
storage cost is exactly one pre-image per write, 7,200 for 7,200 writes,
149.3 MB, **20,735 bytes per write**: ~2.4x the 8.8 kB serialised submodel,
identical in all five repeats and to the previous curated set.

**Out-of-band beats in-band publishing.** `C2a-C1` favours the adapter at every
level in p50 (-0.8 to -12.5 %) and throughput (+1.8 to +42.9 %). This isolates
the mechanism (out-of-band vs. in-band publish) from the pre-image feature.
The p50 ranges of the two arms overlap at 5 of 6 levels, and only N=1 separates. That
arm loses values under concurrent writes (`ordering-results.md`, the
`mongo-kafka-c2a` table), so it is a measurement arm, not a configuration the adapter ships.

**`C2b-C1`, the shipped configuration against in-band, is not a uniform win.**
The adapter has the lower p50 at N=1, 2, 5 and 50 (-6.3, -3.9, -0.7, -7.8 %) and
the higher one at N=10 and 20 (+2.5, +2.3 %). Throughput follows: higher at N=1,
2, 5 and 50 (+8.8, +3.4, +0.1, +30.1 %), lower at N=10 and 20 (-0.8, -0.8 %).
The p50 ranges overlap at 5 of 6 levels, and only N=1 separates. `C2b-C2a`
overlaps at 5 of 6 as well (only N=20 separates). Quote `C2a-C1` for the
mechanism and `C2b-C2a` for the price of granularity. `C2b-C1` mixes the two.

### PostgreSQL / BaSyx Go

**BaSyx Go's outbox costs the writer more than the adapter, and caps throughput.** `Outbox-C0`
(`postgres-c1` minus `postgres-c0`): p50 +116 to +866 %, throughput -54.7 to
-81.3 % at every level. Outbox throughput peaks at N=10 (807 ops/s) and declines
to 716 ops/s at N=50, where `postgres-c0` reaches 3,836 ops/s. At N=1 the
outbox adds +4.26 ms p50.

**The adapter's relative cost falls with load, its absolute cost does not.** `C2-C0`:
p50 +2.26 ms (+72.0 %) at N=1 and +2.81 ms (+33.5 %) at N=50. The absolute p50 cost
stays at 2.1-2.8 ms (N=1, 5, 10, 20, 50: 2.26, 2.11, 2.24, 2.51, 2.81 ms).
Throughput is -37.6 % at N=1 but only -1.5 % at N=50, where `postgres-c0` itself
nears saturation (3,670 to 3,836 ops/s from N=20 to N=50, p95 42 ms).
`C2-Outbox`: the adapter costs the writer less than the outbox at every level
except N=2 on medians (p50 -26.9 % at N=1, -86.2 % at N=50, throughput +43.2 % and
+428.0 %). At N=5 the p50 ranges overlap, through c2's 97 % spread there.

**The adapter's cost at low concurrency is an upper bound of this setup.** The
adapter applies each commit to its replica, a separate PostgreSQL instance that
shares the host's disk with BaSyx' database here. A diagnosis outside the campaign
(`campaign-eval-2026-12-15/diag-c2-n2/FINDING.md`, two new stack starts) showed:
with the replica's `synchronous_commit` switched off, the c2 curve falls to the
level of the adapter-stopped phase at N≤3, and switching it back on restores the
cost. At N=5 and 10 it removes about half of the adapter's cost. The replica's commit
fsync competing with the primary's on one disk is therefore the likely mechanism.
Only the replica's fsync was toggled, and the disks were never separated. The
diagnosis's own N=1 cost (~0.8 ms) is also smaller than the campaign's 2.26 ms.
`synchronous_commit=off` was a diagnostic only, not an option: the adapter confirms
the slot after the replica commit. That a replica on its own storage avoids most of
the cost is an inference, not measured.

**`postgres-c2` at N=2 is an outlier of its stack start.** p50 10.05-10.68 ms over
the five repeats (median 10.48), about twice N=1, with throughput flat (184 vs 185 ops/s), and N=5 spreads
440-872 ops/s. The two diagnostic stack starts showed a smaller bump at N=2
(5.4-5.6 ms, still above N=3) and no doubling. Every PostgreSQL arm here is one
stack start, and PostgreSQL latency follows the host's fsync level per stack start,
so cross-arm deltas on this backend are coarse. Read the N=2 deltas involving c2 as
that outlier.

**The outbox and the adapter add up approximately from N=10.** `C3-C2` (outbox on top of the adapter)
against `Outbox-C0` (outbox alone), p50 in ms: N=1 +2.99 vs +4.26, N=5 +4.88 vs
+5.05, N=10 +7.16 vs +7.19, N=20 +12.71 vs +11.48, N=50 +75.41 vs +72.56. At N=1 they
are about 30 % apart (sub-additive), the N=5 match uses c2's cell with 97 % spread,
and N=2 breaks it (-0.88 vs +4.29) through the c2 outlier above.

**The WAL byte counters do not measure the capture cost.** They are an LSN
difference over the sweep window and include checkpoints and other background
work. Per write and repeat: c0 8,682-9,043, c1 9,161-9,765, c2 7,794-8,341,
c3 9,223-9,380 bytes. c2 writes less WAL per write than c0 although it runs at
`wal_level=logical`, so the counter reflects each stack start's background work
more than the arm. The slot's lag stays at 30-45 MB before and after every repeat
of c2 and c3 and does not grow across repeats.

## Reading these numbers responsibly

**Five sweeps per arm, medians reported.** Every cell is the median of five
measured sweeps run back to back on the same warm process, with the min-max
range shown alongside. Deltas are computed from medians.

**One stack start per arm.** All five sweeps of an arm share one stack start, on
both backends. `postgres-c0` ran on 2026-12-07 at 21:53, about ten hours before
c1-c3. On PostgreSQL the latency level differs between stack starts (see the c2 diagnosis),
so the spread within an arm understates the spread between arms.

**Dispersion is not uniform across cells.** Most p50 cells span under 15 % of
their median across the five repeats. Four of the 48 reach more: `postgres-c2`
97 % at N=5, `mongo-c2a` 22 % at N=50, `postgres-c0` 19 % at N=50 and `mongo-c1`
18 % at N=50. The MongoDB claims rest on sign consistency across the six levels,
not on any single cell. Several PostgreSQL claims quote single cells (N=1, the c2
N=2 outlier) and are coarse for that reason.

**A full sweep is discarded per arm.** The first sweep after a container start
is not steady state, so `run-arm.sh` runs and discards one warm-up sweep per arm.
`mongo-c2b` p50 at N=1 per repeat is 5.06, 4.84, 4.91, 4.99, 5.00 ms. The first
repeat is still the highest, but no trend continues after it.

**Pre-image accumulation across repeats does not bite.** Nothing is restored
between repeats and retention is 3,600 s, so each repeat on `mongo-c2b` runs
against a pre-image collection that also holds the sweeps before it (7,200
documents before the first measured repeat, 43,200 after the fifth). N=50
throughput scatters between 3,360 and 3,939 ops/s without a trend, and
`bytes_per_write` is identical across all five.

**Amplification denominators include the warmup ops.** The probe samples the
database before the first warmup op and after the last measured one, so
`write_ops` is 7,200 (6 cells x (1,000 measured + 200 warmup)), not 6,000.
`bytes_per_write` is the figure to quote.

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
this workload (`c0` p50 3.15 ms vs 4.24 ms at N=1), but the runtimes, schemas and
storage engines all differ at once. The same dataset is 240,000 MongoDB
documents but 14,640,000 PostgreSQL `submodel_element` rows.

**Why a synthetic dataset.** The measurement depends on data volume and
document size, not on realistic content: the write path addresses submodels by
id, so it never pages the collection and is insensitive to what the documents
contain. The synthetic dataset is used because a reviewer can regenerate it
from this repository and re-run every number here, which a machine-local
folder of industrial files does not allow.

## Validity

All arms ran at adapter commit `401bae7` (tag `eval-2026-12-15`), from the
campaign runner, with five sweeps each after a discarded warm-up sweep and no
write errors. BaSyx Go is 1.1.6. Its outbox is disabled as shipped in c0 and c2
and enabled in c1 and c3 (`docker-compose.postgres-outbox.yml`), and the bring-up
checks before c1 and c3 (each its own stack start) recorded the database state
(`replica 0 0` resp. `logical 1 0`: wal_level, slot count, pending outbox rows) and
a delivered `submodel.updated.v1` record. Within the measured stacks of c1 and c3
the evidence for an active outbox is the drain step, which ran and passed. No other
container was running before any block (docker stats in the campaign folder's
`head.txt`), which covers containers only.

## Capture against no eventing (C2b-C0), as quoted in the paper

Computed from `writepath-results/mongo-c0_*.json` and `mongo-c2b_*.json` the same way as the other deltas (median of five sweeps per cell, delta of medians).

| N | p50 | throughput | p95 | p50 ranges overlap |
|---:|---:|---:|---:|---|
| 1 | +17.9 % | -12.8 % | +10.8 % | no |
| 2 | +15.3 % | -12.9 % | +17.4 % | no |
| 5 | +11.1 % | -9.9 % | +20.3 % | no |
| 10 | +8.5 % | -8.1 % | +19.5 % | no |
| 20 | +9.0 % | -9.2 % | +10.6 % | no |
| 50 | +17.2 % | -22.3 % | +68.4 % | no |

The sign is consistent across all six levels for p50, throughput and p95, and no p50 range overlaps.
