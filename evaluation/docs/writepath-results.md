# Write-path benchmark results

Client-observed AAS REST write latency across the configurations of the write-path evaluation. Measured with `evaluation/writepath/` against the compose arms of `evaluation/compose/`. This measures the **client's** write latency, not event-pipeline latency.

## Run constants

Without these the numbers are not reproducible and the CPU-contention threat cannot be assessed by a reader (its acceptance criteria).

| Constant | Value |
|---|---|
| Dataset | synthetic, 40,000 shells / 240,000 submodels (dataset seed 1; 6 submodels per shell, 3 top-level Properties, ~8.8 kB per submodel) — on PostgreSQL that is 14,640,000 submodel_element rows |
| Host CPU headroom | dedicated Linux host, 2 x 16 cores / 251 GiB, local NVMe SSD; stack capped at ~16 CPUs, load generator runs on the host |
| Container limits | BaSyx 4 CPU / 4 GiB, database 4 CPU / 8 GiB, Kafka 2 CPU / 2 GiB, adapter 2 CPU / 1 GiB, adapter replica (PostgreSQL) 4 CPU / 8 GiB |
| BaSyx Java (C1) | 2.0.0-milestone-17 |
| BaSyx Go | 1.1.6 |
| Pre-image retention | expireAfterSeconds = 3600 |
| Adapter image commit | 02144bf (tag eval-2026-12-16), both backends |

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

## MongoDB / BaSyx Java

### Latency and throughput

Cells are the **median of 5 repeats** of the same arm, with the min–max range in brackets (k = 5). Each arm's repeats run back to back on the same warm process, after the discarded warm-up sweep, so the spread is run-to-run variance and not warm-up.

| Config | N | k | p50 (ms) | p95 (ms) | p99 (ms) | Throughput (ops/s) | Errors |
|---|---:|---:|---:|---:|---:|---:|---:|
| mongo-c0 | 1 | 5 | 1.91 [1.03–1.97] | 2.15 [2.09–2.21] | 2.23 [2.19–3.26] | 613.5 [531.1–777.1] | 0 |
| mongo-c0 | 2 | 5 | 1.15 [1.07–1.94] | 2.09 [2.04–2.14] | 2.15 [2.14–2.35] | 1342.8 [1098.0–1615.2] | 0 |
| mongo-c0 | 5 | 5 | 2.00 [1.99–2.00] | 2.09 [2.07–2.13] | 2.37 [2.14–2.89] | 2525.1 [2511.7–2544.9] | 0 |
| mongo-c0 | 10 | 5 | 1.99 [1.98–2.00] | 2.30 [2.14–2.60] | 3.02 [2.38–3.33] | 5047.0 [4780.4–5180.2] | 0 |
| mongo-c0 | 20 | 5 | 1.99 [1.95–2.02] | 3.22 [3.08–8.19] | 26.15 [10.80–39.31] | 7560.0 [6121.2–9076.8] | 0 |
| mongo-c0 | 50 | 5 | 2.90 [2.87–3.13] | 10.98 [6.22–54.80] | 63.78 [61.24–70.65] | 7825.6 [5521.4–8321.1] | 0 |
| mongo-c1 | 1 | 5 | 7.16 [6.96–7.32] | 8.20 [7.74–8.22] | 8.39 [7.99–8.59] | 136.3 [135.1–141.5] | 0 |
| mongo-c1 | 2 | 5 | 6.99 [6.82–7.45] | 8.05 [7.14–8.24] | 8.27 [7.67–8.41] | 280.4 [266.6–292.8] | 0 |
| mongo-c1 | 5 | 5 | 7.08 [6.93–7.70] | 8.03 [7.70–8.21] | 8.23 [7.99–8.31] | 685.4 [658.2–714.7] | 0 |
| mongo-c1 | 10 | 5 | 7.95 [7.91–7.98] | 8.25 [8.15–8.35] | 8.62 [8.28–8.81] | 1272.3 [1264.9–1295.8] | 0 |
| mongo-c1 | 20 | 5 | 7.87 [7.83–7.91] | 9.10 [8.81–9.53] | 9.56 [9.23–15.58] | 2515.1 [2468.1–2559.3] | 0 |
| mongo-c1 | 50 | 5 | 7.94 [7.77–8.13] | 14.25 [12.41–29.72] | 33.17 [22.32–42.64] | 5411.8 [4732.7–5690.4] | 0 |
| mongo-c2a | 1 | 5 | 1.21 [1.08–1.99] | 2.14 [2.10–2.20] | 2.25 [2.19–3.12] | 668.0 [508.7–722.6] | 0 |
| mongo-c2a | 2 | 5 | 1.86 [1.08–1.93] | 2.13 [2.06–2.15] | 2.20 [2.17–2.24] | 1273.8 [1107.4–1577.7] | 0 |
| mongo-c2a | 5 | 5 | 1.99 [1.99–2.00] | 2.10 [2.06–2.12] | 2.81 [2.18–3.16] | 2526.1 [2525.0–2603.1] | 0 |
| mongo-c2a | 10 | 5 | 1.98 [1.97–1.99] | 2.26 [2.18–2.50] | 2.87 [2.62–3.77] | 5122.7 [5042.2–5299.8] | 0 |
| mongo-c2a | 20 | 5 | 1.98 [1.94–2.00] | 3.15 [2.92–4.68] | 27.68 [3.75–29.98] | 7698.7 [7002.3–9881.5] | 0 |
| mongo-c2a | 50 | 5 | 3.10 [3.00–3.17] | 16.00 [7.05–49.78] | 61.19 [47.74–63.11] | 7952.0 [6021.5–8925.4] | 0 |
| mongo-c2b | 1 | 5 | 1.10 [1.01–1.99] | 2.12 [2.06–2.57] | 2.20 [2.16–3.19] | 700.2 [505.5–820.3] | 0 |
| mongo-c2b | 2 | 5 | 1.12 [1.06–1.90] | 2.11 [2.06–2.14] | 2.18 [2.15–2.34] | 1368.1 [1180.6–1624.7] | 0 |
| mongo-c2b | 5 | 5 | 2.00 [1.99–2.00] | 2.10 [2.09–2.17] | 2.97 [2.49–3.07] | 2481.7 [2480.9–2505.3] | 0 |
| mongo-c2b | 10 | 5 | 1.98 [1.97–1.99] | 2.47 [2.19–2.93] | 2.99 [2.72–5.95] | 5074.9 [4487.3–5295.4] | 0 |
| mongo-c2b | 20 | 5 | 2.00 [1.97–2.01] | 3.43 [2.99–3.75] | 31.31 [20.88–40.20] | 7631.4 [5916.0–8196.4] | 0 |
| mongo-c2b | 50 | 5 | 3.17 [2.93–3.20] | 8.45 [6.56–46.40] | 62.58 [39.76–63.68] | 7999.8 [5994.7–9989.3] | 0 |

### DB-side amplification

These counters are a whole-run delta carried over from **one repeat per arm**, not aggregated across repeats: summing deltas from separate sweeps would state a total no single run measured. Unlike the latency cells above they therefore carry no dispersion, and which repeat they come from is unspecified.

| Config | Write ops | Counter | Value |
|---|---:|---|---:|
| mongo-c0 | 7200 | pre-image inserts | 0 |
| mongo-c0 | 7200 | pre-image bytes | 0 |
| mongo-c0 | 7200 | bytes per write | 0.0 |
| mongo-c0 | 7200 | size measurable | true |
| mongo-c1 | 7200 | pre-image inserts | 0 |
| mongo-c1 | 7200 | pre-image bytes | 0 |
| mongo-c1 | 7200 | bytes per write | 0.0 |
| mongo-c1 | 7200 | size measurable | true |
| mongo-c2a | 7200 | pre-image inserts | 0 |
| mongo-c2a | 7200 | pre-image bytes | 0 |
| mongo-c2a | 7200 | bytes per write | 0.0 |
| mongo-c2a | 7200 | size measurable | true |
| mongo-c2b | 7200 | pre-image inserts | 7200 |
| mongo-c2b | 7200 | pre-image bytes | 149290236 |
| mongo-c2b | 7200 | bytes per write | 20734.8 |
| mongo-c2b | 7200 | size measurable | true |

### Deltas

Every delta is a difference of the **per-cell medians** above, not of single runs. Read it against the min–max ranges in the latency table: a delta smaller than the overlap of the two arms' ranges is not an effect.

**C1-C0** — cost of the legacy in-band eventing approach (`mongo-c1` minus `mongo-c0`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | +5.25 | +275.2 | +6.06 | +282.3 | +6.16 | +275.5 | -77.8 |
| 2 | +5.83 | +506.3 | +5.96 | +284.7 | +6.12 | +284.1 | -79.1 |
| 5 | +5.09 | +254.8 | +5.94 | +284.0 | +5.87 | +247.8 | -72.9 |
| 10 | +5.96 | +299.9 | +5.95 | +258.5 | +5.60 | +185.7 | -74.8 |
| 20 | +5.89 | +296.5 | +5.87 | +182.4 | -16.59 | -63.4 | -66.7 |
| 50 | +5.04 | +173.7 | +3.27 | +29.8 | -30.62 | -48.0 | -30.8 |

**C2a-C0** — cost of merely having a change-stream reader attached (`mongo-c2a` minus `mongo-c0`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | -0.70 | -36.7 | -0.00 | -0.1 | +0.01 | +0.6 | +8.9 |
| 2 | +0.71 | +61.8 | +0.04 | +1.8 | +0.05 | +2.1 | -5.1 |
| 5 | -0.00 | -0.1 | +0.01 | +0.5 | +0.44 | +18.7 | +0.0 |
| 10 | -0.00 | -0.2 | -0.04 | -1.9 | -0.15 | -5.0 | +1.5 |
| 20 | -0.01 | -0.5 | -0.07 | -2.0 | +1.53 | +5.9 | +1.8 |
| 50 | +0.20 | +6.7 | +5.02 | +45.7 | -2.59 | -4.1 | +1.6 |

**C2b-C0** — cost of capture as deployed, i.e. change-stream reader plus pre-images (the headline capture column) (`mongo-c2b` minus `mongo-c0`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | -0.81 | -42.5 | -0.03 | -1.3 | -0.03 | -1.5 | +14.1 |
| 2 | -0.03 | -2.6 | +0.02 | +0.9 | +0.02 | +1.1 | +1.9 |
| 5 | +0.00 | +0.1 | +0.01 | +0.5 | +0.60 | +25.3 | -1.7 |
| 10 | -0.01 | -0.3 | +0.17 | +7.2 | -0.02 | -0.8 | +0.6 |
| 20 | +0.01 | +0.7 | +0.21 | +6.6 | +5.16 | +19.7 | +0.9 |
| 50 | +0.27 | +9.3 | -2.53 | -23.1 | -1.21 | -1.9 | +2.2 |

**C2b-C2a** — price of element granularity, i.e. pre-image amplification (`mongo-c2b` minus `mongo-c2a`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | -0.11 | -9.1 | -0.03 | -1.2 | -0.05 | -2.1 | +4.8 |
| 2 | -0.74 | -39.8 | -0.02 | -0.9 | -0.02 | -1.0 | +7.4 |
| 5 | +0.00 | +0.2 | -0.00 | -0.1 | +0.16 | +5.6 | -1.8 |
| 10 | -0.00 | -0.1 | +0.21 | +9.3 | +0.13 | +4.4 | -0.9 |
| 20 | +0.02 | +1.2 | +0.28 | +8.8 | +3.63 | +13.1 | -0.9 |
| 50 | +0.07 | +2.4 | -7.55 | -47.2 | +1.38 | +2.3 | +0.6 |

**C2a-C1** — out-of-band vs. in-band publishing, isolated from the pre-image feature (`mongo-c2a` minus `mongo-c1`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | -5.95 | -83.1 | -6.06 | -73.9 | -6.14 | -73.2 | +390.0 |
| 2 | -5.12 | -73.3 | -5.92 | -73.5 | -6.07 | -73.4 | +354.2 |
| 5 | -5.09 | -71.9 | -5.93 | -73.8 | -5.42 | -65.9 | +268.5 |
| 10 | -5.97 | -75.0 | -5.99 | -72.6 | -5.75 | -66.7 | +302.6 |
| 20 | -5.90 | -74.9 | -5.94 | -65.3 | +18.13 | +189.6 | +206.1 |
| 50 | -4.84 | -61.0 | +1.75 | +12.3 | +28.02 | +84.5 | +46.9 |

**C2b-C1** — the same comparison with element granularity switched on — carries both effects at once (`mongo-c2b` minus `mongo-c1`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | -6.06 | -84.7 | -6.08 | -74.2 | -6.19 | -73.8 | +413.6 |
| 2 | -5.86 | -83.9 | -5.94 | -73.8 | -6.09 | -73.7 | +387.9 |
| 5 | -5.08 | -71.8 | -5.93 | -73.8 | -5.27 | -64.0 | +262.1 |
| 10 | -5.97 | -75.1 | -5.78 | -70.1 | -5.62 | -65.3 | +298.9 |
| 20 | -5.87 | -74.6 | -5.66 | -62.3 | +21.75 | +227.6 | +203.4 |
| 50 | -4.77 | -60.1 | -5.80 | -40.7 | +29.41 | +88.7 | +47.8 |

## PostgreSQL / BaSyx Go

### Latency and throughput

Cells are the **median of 5 repeats** of the same arm, with the min–max range in brackets (k = 5). Each arm's repeats run back to back on the same warm process, after the discarded warm-up sweep, so the spread is run-to-run variance and not warm-up.

| Config | N | k | p50 (ms) | p95 (ms) | p99 (ms) | Throughput (ops/s) | Errors |
|---|---:|---:|---:|---:|---:|---:|---:|
| postgres-c0 | 1 | 5 | 0.84 [0.83–0.86] | 1.14 [0.96–1.23] | 1.65 [1.47–1.85] | 1131.7 [1085.8–1155.5] | 0 |
| postgres-c0 | 2 | 5 | 0.95 [0.93–0.96] | 1.26 [1.12–1.30] | 1.68 [1.46–1.75] | 2025.7 [1985.1–2107.2] | 0 |
| postgres-c0 | 5 | 5 | 1.20 [1.13–1.21] | 1.63 [1.60–1.65] | 2.08 [1.92–2.14] | 4009.1 [3958.5–4172.0] | 0 |
| postgres-c0 | 10 | 5 | 1.31 [1.26–1.36] | 1.99 [1.92–2.12] | 2.58 [2.33–4.09] | 6955.8 [6903.2–7330.2] | 0 |
| postgres-c0 | 20 | 5 | 1.74 [1.56–1.81] | 3.21 [3.06–4.37] | 37.13 [29.23–40.58] | 7478.9 [6210.3–8798.3] | 0 |
| postgres-c0 | 50 | 5 | 4.38 [3.73–4.66] | 45.72 [8.68–53.85] | 50.36 [44.53–55.98] | 5758.2 [5386.6–7624.2] | 0 |
| postgres-c1 | 1 | 5 | 4.58 [4.52–4.69] | 6.38 [6.21–6.69] | 7.47 [7.23–7.78] | 207.6 [202.7–207.8] | 0 |
| postgres-c1 | 2 | 5 | 5.13 [4.95–5.15] | 6.91 [6.76–7.20] | 8.18 [7.76–8.61] | 372.9 [367.4–385.0] | 0 |
| postgres-c1 | 5 | 5 | 5.86 [5.55–5.94] | 7.80 [7.27–8.07] | 9.05 [8.24–9.46] | 813.5 [805.8–861.4] | 0 |
| postgres-c1 | 10 | 5 | 7.62 [6.93–7.94] | 27.77 [24.39–31.49] | 34.48 [30.75–38.98] | 1068.3 [1002.7–1089.2] | 0 |
| postgres-c1 | 20 | 5 | 14.22 [13.51–14.61] | 48.63 [45.80–49.76] | 51.67 [48.58–54.38] | 1009.9 [958.7–1025.2] | 0 |
| postgres-c1 | 50 | 5 | 48.75 [44.80–61.03] | 79.06 [76.00–80.45] | 86.08 [83.09–86.39] | 984.9 [915.6–995.1] | 0 |
| postgres-c2 | 1 | 5 | 0.90 [0.87–0.95] | 1.22 [1.14–1.36] | 1.91 [1.70–2.21] | 1059.6 [989.3–1103.0] | 0 |
| postgres-c2 | 2 | 5 | 0.98 [0.97–1.01] | 1.39 [1.34–1.48] | 1.74 [1.72–1.93] | 1944.6 [1874.4–1973.1] | 0 |
| postgres-c2 | 5 | 5 | 1.33 [1.22–1.35] | 1.86 [1.70–1.90] | 2.18 [2.09–2.35] | 3584.9 [3539.5–3886.2] | 0 |
| postgres-c2 | 10 | 5 | 1.39 [1.32–1.45] | 2.27 [1.99–2.42] | 4.39 [4.19–8.65] | 6102.5 [5711.6–6336.0] | 0 |
| postgres-c2 | 20 | 5 | 1.76 [1.73–1.81] | 3.65 [3.26–4.32] | 48.35 [45.87–49.80] | 5676.9 [5368.7–6150.4] | 0 |
| postgres-c2 | 50 | 5 | 4.17 [4.03–5.25] | 49.16 [27.35–61.93] | 63.09 [58.97–65.92] | 5173.6 [4937.2–5882.9] | 0 |
| postgres-c3 | 1 | 5 | 4.59 [4.53–4.72] | 6.52 [6.31–6.63] | 7.64 [7.23–7.81] | 203.7 [200.1–209.1] | 0 |
| postgres-c3 | 2 | 5 | 5.08 [5.07–5.43] | 7.29 [7.18–7.63] | 8.49 [8.12–8.95] | 364.3 [350.0–369.3] | 0 |
| postgres-c3 | 5 | 5 | 6.20 [5.90–6.76] | 8.53 [7.93–9.13] | 9.94 [9.27–10.43] | 774.6 [719.0–810.6] | 0 |
| postgres-c3 | 10 | 5 | 8.02 [7.62–8.17] | 30.44 [28.67–33.18] | 39.39 [34.81–39.89] | 956.0 [933.7–1002.8] | 0 |
| postgres-c3 | 20 | 5 | 14.73 [13.53–15.06] | 49.49 [47.54–54.80] | 54.60 [52.85–58.98] | 961.6 [927.6–983.0] | 0 |
| postgres-c3 | 50 | 5 | 58.92 [50.32–63.88] | 82.05 [79.34–83.12] | 88.06 [85.81–88.91] | 925.1 [890.9–949.0] | 0 |

### DB-side amplification

These counters are a whole-run delta carried over from **one repeat per arm**, not aggregated across repeats: summing deltas from separate sweeps would state a total no single run measured. Unlike the latency cells above they therefore carry no dispersion, and which repeat they come from is unspecified.

| Config | Write ops | Counter | Value |
|---|---:|---|---:|
| postgres-c0 | 7200 | WAL bytes | 59236048 |
| postgres-c0 | 7200 | WAL bytes per write | 8227.2 |
| postgres-c0 | 7200 | slot present | false |
| postgres-c0 | 7200 | slot lag bytes (after) | 0 |
| postgres-c1 | 7200 | WAL bytes | 65561152 |
| postgres-c1 | 7200 | WAL bytes per write | 9105.7 |
| postgres-c1 | 7200 | slot present | false |
| postgres-c1 | 7200 | slot lag bytes (after) | 0 |
| postgres-c2 | 7200 | WAL bytes | 58560696 |
| postgres-c2 | 7200 | WAL bytes per write | 8133.4 |
| postgres-c2 | 7200 | slot present | true |
| postgres-c2 | 7200 | slot lag bytes (after) | 58560800 |
| postgres-c3 | 7200 | WAL bytes | 67191848 |
| postgres-c3 | 7200 | WAL bytes per write | 9332.2 |
| postgres-c3 | 7200 | slot present | true |
| postgres-c3 | 7200 | slot lag bytes (after) | 40301944 |

### Deltas

Every delta is a difference of the **per-cell medians** above, not of single runs. Read it against the min–max ranges in the latency table: a delta smaller than the overlap of the two arms' ranges is not an effect.

**Outbox-C0** — cost of BaSyx Go's own transactional outbox as the writer sees it: the insert inside every write plus its delivery workers' claim, Kafka publish and DELETE on the same database (its events carry no value, except for PCN records) (`postgres-c1` minus `postgres-c0`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | +3.74 | +443.2 | +5.23 | +459.0 | +5.82 | +351.7 | -81.7 |
| 2 | +4.18 | +440.4 | +5.65 | +446.9 | +6.50 | +387.5 | -81.6 |
| 5 | +4.66 | +386.7 | +6.17 | +379.5 | +6.98 | +336.1 | -79.7 |
| 10 | +6.31 | +483.7 | +25.78 | +1295.1 | +31.89 | +1234.4 | -84.6 |
| 20 | +12.48 | +718.2 | +45.42 | +1415.3 | +14.53 | +39.1 | -86.5 |
| 50 | +44.37 | +1014.1 | +33.35 | +72.9 | +35.72 | +70.9 | -82.9 |

**C2-C0** — cost of logical decoding plus the adapter (`postgres-c2` minus `postgres-c0`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | +0.05 | +6.4 | +0.08 | +7.4 | +0.25 | +15.3 | -6.4 |
| 2 | +0.03 | +3.3 | +0.13 | +10.3 | +0.06 | +3.5 | -4.0 |
| 5 | +0.13 | +10.6 | +0.23 | +14.1 | +0.10 | +5.0 | -10.6 |
| 10 | +0.09 | +6.6 | +0.28 | +14.0 | +1.80 | +69.7 | -12.3 |
| 20 | +0.02 | +1.1 | +0.44 | +13.8 | +11.22 | +30.2 | -24.1 |
| 50 | -0.20 | -4.7 | +3.45 | +7.5 | +12.73 | +25.3 | -10.2 |

**C2-Outbox** — adapter capture vs. BaSyx Go's outbox, as paid by the writer (`postgres-c2` minus `postgres-c1`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | -3.68 | -80.4 | -5.15 | -80.8 | -5.56 | -74.5 | +410.3 |
| 2 | -4.15 | -80.9 | -5.52 | -79.8 | -6.44 | -78.8 | +421.5 |
| 5 | -4.53 | -77.3 | -5.94 | -76.2 | -6.87 | -75.9 | +340.7 |
| 10 | -6.23 | -81.7 | -25.50 | -91.8 | -30.09 | -87.3 | +471.3 |
| 20 | -12.46 | -87.6 | -44.98 | -92.5 | -3.32 | -6.4 | +462.1 |
| 50 | -44.58 | -91.4 | -29.90 | -37.8 | -22.99 | -26.7 | +425.3 |

**C3-C2** — cost of BaSyx Go's outbox on top of the adapter, both on one stack (`postgres-c3` minus `postgres-c2`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | +3.70 | +412.1 | +5.29 | +432.1 | +5.73 | +300.6 | -80.8 |
| 2 | +4.10 | +418.1 | +5.90 | +423.2 | +6.75 | +388.9 | -81.3 |
| 5 | +4.87 | +365.6 | +6.67 | +359.4 | +7.76 | +356.3 | -78.4 |
| 10 | +6.62 | +475.9 | +28.17 | +1241.2 | +35.01 | +798.2 | -84.3 |
| 20 | +12.98 | +738.5 | +45.84 | +1255.5 | +6.25 | +12.9 | -83.1 |
| 50 | +54.75 | +1312.7 | +32.89 | +66.9 | +24.97 | +39.6 | -82.1 |

**C3-C0** — cost of the outbox and the adapter together (`postgres-c3` minus `postgres-c0`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | +3.75 | +444.7 | +5.38 | +471.4 | +5.99 | +362.0 | -82.0 |
| 2 | +4.13 | +435.3 | +6.03 | +476.9 | +6.81 | +405.9 | -82.0 |
| 5 | +5.00 | +414.9 | +6.90 | +424.1 | +7.87 | +378.9 | -80.7 |
| 10 | +6.71 | +514.0 | +28.45 | +1429.0 | +36.81 | +1424.6 | -86.3 |
| 20 | +13.00 | +747.7 | +46.28 | +1442.1 | +17.46 | +47.0 | -87.1 |
| 50 | +54.55 | +1246.7 | +36.34 | +79.5 | +37.70 | +74.9 | -83.9 |

