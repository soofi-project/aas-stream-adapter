## What the numbers say

All eight arms come from campaign `eval-2026-12-16` at adapter commit `02144bf`,
the four MongoDB arms on BaSyx Java 2.0.0-milestone-17 and the four PostgreSQL
arms on BaSyx Go 1.1.6, run on 2026-12-17 on a dedicated Linux host (2 x 16
cores, 251 GiB, local NVMe SSD). They replace the laptop run of the same
campaign, which git history keeps. Percentages below are the deltas of per-cell
medians from the tables above.

### MongoDB / BaSyx Java

**The legacy in-band approach costs the client at every level.** `C1-C0`: p50 is
173.7-506.3 % higher (+5.04 to +5.96 ms) and throughput 30.8-79.1 % lower. The
p50 ranges of the two arms never overlap, and the throughput ranges overlap only
at N=50. The p95 penalty is largest at N=2 (+284.7 %) and smallest at N=50
(+29.8 %).

**At low concurrency the MongoDB p50 sits on two levels.** Every per-repeat p50
of `mongo-c0`, `mongo-c2a` and `mongo-c2b` at N=1 and N=2 lies either at
1.01-1.21 ms or at 1.86-1.99 ms, and from N=5 to N=20 every one lies at
1.94-2.02 ms. In all six series the first repeat sits on the upper level and
the last on the lower, but `mongo-c0` returns to the upper level in repeats 3
and 4 (N=1: 1.97, 1.19, 1.96, 1.91, 1.03 ms), so it is no plain warm-up trend.
The mechanism was not measured. A median of five such values reflects how many
repeats fell on the lower level, so the N=1 and N=2 deltas between these three
arms are not a cost.

**Observing and capture as deployed cost the writer nothing this measurement
resolves.** `C2a-C0` and `C2b-C0`: from N=5 to N=20 the p50 differs by at most
0.01 ms and throughput by -1.7 to +1.8 %. At N=50 the p50 is +6.7 % (C2a) and
+9.3 % (C2b), at most +0.27 ms, with throughput +1.6 and +2.2 %. The p50 ranges
of both arms overlap those of `mongo-c0` at all six levels, and the throughput
ranges at all levels except `C2b-C0` at N=5 (-1.7 %). Table at the end.

**Pre-images add no resolvable latency, only storage.** `C2b-C2a`: p50 -0.1 to
+2.4 % from N=5 to N=50, throughput -1.8 to +0.6 %, and the p50 ranges overlap
at all six levels. The throughput ranges separate only at N=5 (-1.8 %). The storage cost is exactly one pre-image per write, 7,200 for
7,200 writes, 149.3 MB, **20,735 bytes per write**: ~2.4x the 8.8 kB serialised
submodel, identical in all five repeats.

**Out-of-band beats in-band publishing.** `C2a-C1` favours the adapter at every
level in p50 (-61.0 to -83.1 %) and throughput (+46.9 to +390.0 %), and the p50
and throughput ranges separate at all six levels. This isolates the mechanism
(out-of-band vs. in-band publish) from the pre-image feature. The `mongo-c2a` arm
loses values under concurrent writes (`ordering-results.md`, the
`mongo-kafka-c2a` table), so it is a measurement arm, not a configuration the
adapter ships.

**`C2b-C1`, the shipped configuration against in-band, wins on p50 and throughput at every level.**
The adapter has the lower p50 (-60.1 to -84.7 %) and the higher throughput
(+47.8 to +413.6 %) at all six levels, and neither the p50 nor the throughput
ranges overlap at any level. Quote `C2a-C1` for the mechanism and `C2b-C2a` for
the price of granularity.

### PostgreSQL / BaSyx Go

**BaSyx Go's outbox costs the writer far more than the adapter and caps throughput.** `Outbox-C0`
(`postgres-c1` minus `postgres-c0`): p50 +386.7 to +1014.1 %, throughput -79.7
to -86.5 % at every level. Outbox throughput peaks at N=10 (1,068 ops/s) and
declines to 985 ops/s at N=50, where `postgres-c0` reaches 5,758 ops/s (its peak
is 7,479 at N=20). At N=1 the outbox adds +3.74 ms p50.

**The adapter's cost is a fraction of a millisecond.** `C2-C0`: p50 +0.03 to
+0.13 ms (+3.3 to +10.6 %) from N=1 to N=10, +0.02 ms at N=20 and -0.20 ms at
N=50. The p50 ranges separate at N=1, 2 and 5 and overlap from N=10 on.
Throughput is 4.0-12.3 % lower up to N=10, 24.1 % lower at N=20 (5,677 against
7,479 ops/s) and 10.2 % lower at N=50, and the throughput ranges separate at N=2,
5, 10 and 20. `C2-Outbox`: the adapter costs the writer less than the outbox at
every level, p50 -77.3 to -91.4 %, throughput +340.7 to +471.3 %, and all ranges
separate.

**The replica shares the host's disk with BaSyx' database.** The adapter applies
each commit to its replica, a separate PostgreSQL instance on the same NVMe SSD.
A commit's fsync is short on this disk (`pg_test_fsync` in the campaign's
baseline block: 24 µs per `fdatasync` of one 8 kB write), and `sync_ms_per_sync`
lies at 0.04-0.20 ms per start in the latency runs, 0.044-0.056 ms in the value
sweep (`latency-results-notes.md`), so the
replica's commit adds little here. `postgres-c2` at N=2 shows no step: p50
0.97-1.01 ms over the five repeats against 0.87-0.95 ms at N=1, with throughput
1,945 against 1,060 ops/s.

**The outbox and the adapter add up up to N=20.** `C3-C2` (outbox on top of the adapter)
against `Outbox-C0` (outbox alone), p50 in ms: N=1 +3.70 vs +3.74, N=2 +4.10 vs
+4.18, N=5 +4.87 vs +4.66, N=10 +6.62 vs +6.31, N=20 +12.98 vs +12.48, N=50
+54.75 vs +44.37. Read the other way, `C3-C1` (the adapter on top of the outbox)
is -0.05 to +0.51 ms up to N=20 and +10.18 ms at N=50, and its p50 and throughput
ranges overlap at every level. At N=50 the combination thus exceeds the sum of
the two costs by about 10 ms, within those overlapping ranges.

**The WAL byte counters do not measure the capture cost.** They are an LSN
difference over the sweep window and include checkpoints and other background
work. Per write and repeat: c0 8,130-8,840, c1 9,088-9,522, c2 8,119-8,133,
c3 9,319-9,417 bytes. c2 writes no more WAL per write than c0 although it runs at
`wal_level=logical`, so the counter reflects each stack start's background work
more than the arm. The slot's lag lies at 58-72 MB (c2) and 15-56 MB (c3) before
and after every repeat and does not grow across repeats.

## Reading these numbers responsibly

**Five sweeps per arm, medians reported.** Every cell is the median of five
measured sweeps run back to back on the same warm process, with the min-max
range shown alongside. Deltas are computed from medians.

**One stack start per arm.** All five sweeps of an arm share one stack start, on
both backends. All eight arms ran back to back on 2026-12-17, the four MongoDB
arms between 12:56 and 13:07 and the four PostgreSQL arms between 13:12 and 13:52
(host time, CET). The spread within an arm can understate the spread between
arms.

**Dispersion is not uniform across cells.** Most p50 cells span under 15 % of
their median across the five repeats. Ten of the 48 reach more: the MongoDB arms
`mongo-c0`, `mongo-c2a` and `mongo-c2b` at N=1 and N=2 (46-89 %, the two p50
levels above) and every PostgreSQL arm at N=50 (21-33 %). The MongoDB claims rest
on whether the ranges overlap across the six levels, not on any single cell.

**A full sweep is discarded per arm.** The first sweep after a container start
is not steady state, so `run-arm.sh` runs and discards one warm-up sweep per arm.
`mongo-c2b` p50 at N=1 per repeat is 1.99, 1.95, 1.10, 1.01, 1.01 ms. The drop
lies on the two p50 levels above, which `mongo-c0` leaves and re-enters within
its five repeats, so the discarded sweep does not settle whether a warm-up
remains.

**Pre-image accumulation across repeats is not resolved.** Nothing is restored
between repeats and retention is 3,600 s, so each repeat on `mongo-c2b` runs
against a pre-image collection that also holds the sweeps before it (7,200
documents before the first measured repeat, 43,200 after the fifth). N=50
throughput per repeat is 7,803, 8,075, 8,000, 9,989 and 5,995 ops/s. The last
repeat, with the most pre-images, is the lowest, but its 5,995 ops/s lie inside
the N=50 range of `mongo-c0` without pre-images (5,521-8,321 ops/s), so the data
neither show nor exclude an effect. `bytes_per_write` is identical across all five.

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
this workload (`c0` p50 1.20 ms vs 2.00 ms at N=5, outside the two MongoDB p50 levels), but the runtimes, schemas and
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
for an active outbox is the drain step, which ran and passed. The host's other
containers were stopped for the campaign, and a monitor checked every 5 s during each block for containers outside the measured stack and found none with CPU load.

## Capture against no eventing (C2b-C0)

Computed from `writepath-results/mongo-c0_*.json` and `mongo-c2b_*.json` the same way as the other deltas (median of five sweeps per cell, delta of medians).

| N | p50 | throughput | p95 | p50 ranges overlap |
|---:|---:|---:|---:|---|
| 1 | -42.5 % | +14.1 % | -1.3 % | yes |
| 2 | -2.6 % | +1.9 % | +0.9 % | yes |
| 5 | +0.1 % | -1.7 % | +0.5 % | yes |
| 10 | -0.3 % | +0.6 % | +7.2 % | yes |
| 20 | +0.7 % | +0.9 % | +6.6 % | yes |
| 50 | +9.3 % | +2.2 % | -23.1 % | yes |

The p50 ranges overlap at all six levels. At N=1 and N=2 the medians differ only by how many repeats fell on the lower of the two p50 levels. From N=5 to N=20 p50 and throughput differ by at most 1.7 %.
