## What the numbers say

The eight arms come from two campaigns with the same adapter and bridge code.
The four MongoDB arms ran in campaign `eval-2026-12-m17` at adapter commit
`8b77ce4` on BaSyx Java 2.0.0-milestone-17 (2026-12-12). The four PostgreSQL arms
ran in campaign `eval-2026-12-15` at adapter commit `401bae7` on BaSyx Go 1.1.6
(2026-12-07/08). Between the two commits only the harness and its configuration
changed. Percentages below are the deltas of per-cell medians from the tables above.

### MongoDB / BaSyx Java

**The legacy in-band approach costs the client at every level.** `C1-C0`: p50 is
61.2-146.8 % higher and throughput 34.3-58.0 % lower, and neither the p50 nor the
throughput ranges of the two arms overlap at any level. The absolute p50 cost
stays between 5.96 and 7.18 ms, so the relative penalty is largest at N=1
(+146.8 % p50, -58.0 % throughput) and smallest at N=50 (+61.2 %, -34.3 %).
The p95 penalty is largest at N=5 (+174.4 %) and smallest at N=50 (+44.5 %).

**Observing costs little, and mostly within the spread.** `C2a-C0`: p50 is -0.1
to +7.1 % and throughput 0.6-11.4 % lower. Throughput is lower at all six levels,
p50 is higher at five (N=10: -0.1 %). The p50 ranges overlap at five of six
levels (only N=2 separates), the throughput ranges at four (N=2 and N=50
separate). The reader does not sit in the request. Contention for the shared
host and the change-stream work inside mongod are both open explanations, and
neither was measured.

**Capture as deployed costs the writer some throughput, and its median latency stays mostly within the spread.** `C2b-C0` (the paper's capture
column): p50 -0.2 to +9.4 %, throughput -0.9 to -13.3 %. Throughput is lower at
all six levels, p50 is higher at five (N=10: -0.2 %). The p50 ranges overlap at
five of six levels (only N=2 separates), the throughput ranges at four (N=2 and
N=50 separate). The tail is larger at N=50: p95 +61.7 % with throughput
-13.3 %. Table at the end.

**Pre-images add no measurable median latency or throughput cost here.**
`C2b-C2a`: p50 -1.6 to +2.2 %, throughput -2.1 to +0.3 %, and the p50 and
throughput ranges overlap at all six levels. The p95 is higher at N=1 to N=10
(+8.2 to +28.3 %). The storage cost is exactly one pre-image per write, 7,200 for 7,200
writes, 149.3 MB, **20,735 bytes per write**: ~2.4x the 8.8 kB serialised
submodel, identical in all five repeats.

**Out-of-band beats in-band publishing.** `C2a-C1` favours the adapter at every
level in p50 (-35.6 to -58.5 %) and throughput (+34.9 to +134.2 %). This isolates
the mechanism (out-of-band vs. in-band publish) from the pre-image feature.
The p50 and throughput ranges separate at five of six levels. At N=50 they
overlap through one `mongo-c2a` repeat at 2,337 ops/s and 15.37 ms p50 (the
other four: 4,134-4,374 ops/s, 9.96-10.16 ms). That arm loses values under
concurrent writes (`ordering-results.md`, the `mongo-kafka-c2a` table), so it is
a measurement arm, not a configuration the adapter ships.

**`C2b-C1`, the shipped configuration against in-band, is a win at every level.**
The adapter has the lower p50 (-36.7 to -58.1 %) and the higher throughput
(+32.0 to +131.2 %) at all six levels, and neither the p50 nor the throughput
ranges overlap at any level. `C2b-C2a` overlaps at all six levels, so the
pre-images add nothing measurable to the median and throughput difference on
this run. Quote `C2a-C1`
for the mechanism and `C2b-C2a` for the price of granularity.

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
both backends. The four MongoDB arms ran back to back on 2026-12-12 between 01:56
and 02:11. `postgres-c0` ran on 2026-12-07 at 21:53, about ten hours before
c1-c3. On PostgreSQL the latency level differs between stack starts (see the c2 diagnosis),
so the spread within an arm understates the spread between arms.

**Dispersion is not uniform across cells.** Most p50 cells span under 15 % of
their median across the five repeats. Five of the 48 reach more: `postgres-c2`
97 % at N=5, `mongo-c2a` 54 % at N=50, `mongo-c0` 23 % at N=5, `postgres-c0`
19 % at N=50 and `mongo-c0` 16 % at N=10. Two of the three MongoDB cells
(`mongo-c0` at N=5, `mongo-c2a` at N=50) are widened by a single repeat. The MongoDB claims rest on sign consistency across
the six levels and on whether the ranges overlap, not on any single cell. Several PostgreSQL claims quote single cells (N=1, the c2
N=2 outlier) and are coarse for that reason.

**A full sweep is discarded per arm.** The first sweep after a container start
is not steady state, so `run-arm.sh` runs and discards one warm-up sweep per arm.
`mongo-c2b` p50 at N=1 per repeat is 4.78, 4.49, 4.50, 4.80, 4.41 ms. The first
repeat is not the highest, and the series shows no trend.

**Pre-image accumulation across repeats does not bite.** Nothing is restored
between repeats and retention is 3,600 s, so each repeat on `mongo-c2b` runs
against a pre-image collection that also holds the sweeps before it (7,200
documents before the first measured repeat, 43,200 after the fifth). N=50
throughput per repeat is 3,625, 4,068, 3,871, 4,107 and 4,312 ops/s. The series
is not monotonic, and the first repeat, with the fewest pre-images, is the lowest,
so the growing collection does not slow the arm. `bytes_per_write` is identical
across all five.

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
this workload (`c0` p50 3.15 ms vs 4.35 ms at N=1), but the runtimes, schemas,
storage engines and campaigns all differ at once. The same dataset is 240,000 MongoDB
documents but 14,640,000 PostgreSQL `submodel_element` rows.

**Why a synthetic dataset.** The measurement depends on data volume and
document size, not on realistic content: the write path addresses submodels by
id, so it never pages the collection and is insensitive to what the documents
contain. The synthetic dataset is used because a reviewer can regenerate it
from this repository and re-run every number here, which a machine-local
folder of industrial files does not allow.

## Validity

The MongoDB arms ran at adapter commit `8b77ce4` (tag `eval-2026-12-m17`) on
BaSyx Java 2.0.0-milestone-17, the PostgreSQL arms at `401bae7` (tag
`eval-2026-12-15`) on BaSyx Go 1.1.6. `git diff 401bae7 8b77ce4 -- cmd internal
':!internal/itest'` touches only an integration test, so the adapter build is the
same. Every arm ran from its campaign runner, with five sweeps after a discarded
warm-up sweep and no write errors. The MongoDB arms restore the
`synthetic.mongo.archive.gz` snapshot that BaSyx Java 2.0.0-milestone-10 seeded on
2026-11-20, reused unchanged (deviation 1 of `eval-2026-12-m17`, see
`campaign-runbook.md`). BaSyx Go's outbox is disabled as shipped in c0 and c2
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
| 1 | +3.4 % | -3.0 % | +18.0 % | yes |
| 2 | +9.4 % | -6.9 % | +11.3 % | no |
| 5 | +3.9 % | -0.9 % | +25.0 % | yes |
| 10 | -0.2 % | -1.3 % | +7.8 % | yes |
| 20 | +4.3 % | -4.4 % | +2.2 % | yes |
| 50 | +2.1 % | -13.3 % | +61.7 % | yes |

Throughput and p95 have the same sign at all six levels. p50 is higher at five levels and 0.2 % lower at N=10. The p50 ranges overlap at five of six levels, and only N=2 separates.
