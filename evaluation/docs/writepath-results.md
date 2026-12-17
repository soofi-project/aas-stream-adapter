# Write-path benchmark results

Client-observed AAS REST write latency across the configurations of the write-path evaluation. Measured with `evaluation/writepath/` against the compose arms of `evaluation/compose/`. This measures the **client's** write latency, not event-pipeline latency.

## Run constants

Without these the numbers are not reproducible and the CPU-contention threat cannot be assessed by a reader (its acceptance criteria).

| Constant | Value |
|---|---|
| Dataset | synthetic, 40,000 shells / 240,000 submodels (dataset seed 1; 6 submodels per shell, 3 top-level Properties, ~8.8 kB per submodel) — on PostgreSQL that is 14,640,000 submodel_element rows |
| Host CPU headroom | 24 CPUs / 31 GiB in the Docker VM; stack capped at ~12 CPUs, load generator runs on the host |
| Container limits | BaSyx 4 CPU / 4 GiB, database 4 CPU / 8 GiB, Kafka 2 CPU / 2 GiB, adapter 2 CPU / 1 GiB, adapter replica (PostgreSQL) 4 CPU / 8 GiB |
| BaSyx Java (C1) | 2.0.0-milestone-17 |
| BaSyx Go | 1.1.6 |
| Pre-image retention | expireAfterSeconds = 3600 |
| Adapter image commit | 02144bf (tag eval-2026-12-16), both backends |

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

## MongoDB / BaSyx Java

### Latency and throughput

Cells are the **median of 5 repeats** of the same arm, with the min–max range in brackets (k = 5). Each arm's repeats run back to back on the same warm process, after the discarded warm-up sweep, so the spread is run-to-run variance and not warm-up.

| Config | N | k | p50 (ms) | p95 (ms) | p99 (ms) | Throughput (ops/s) | Errors |
|---|---:|---:|---:|---:|---:|---:|---:|
| mongo-c0 | 1 | 5 | 4.30 [4.24–4.45] | 7.42 [7.09–8.30] | 10.19 [9.88–10.38] | 217.9 [209.7–218.2] | 0 |
| mongo-c0 | 2 | 5 | 4.73 [4.73–4.83] | 7.37 [7.21–7.84] | 9.24 [8.96–10.37] | 402.9 [397.7–408.6] | 0 |
| mongo-c0 | 5 | 5 | 6.25 [6.19–6.35] | 9.85 [9.07–10.42] | 12.23 [11.41–13.11] | 800.1 [791.8–808.0] | 0 |
| mongo-c0 | 10 | 5 | 7.41 [7.14–7.48] | 10.66 [10.33–11.44] | 14.72 [13.05–16.29] | 1355.9 [1324.2–1376.3] | 0 |
| mongo-c0 | 20 | 5 | 8.16 [8.05–8.20] | 11.56 [10.86–12.42] | 14.95 [12.61–17.00] | 2417.5 [2380.3–2425.2] | 0 |
| mongo-c0 | 50 | 5 | 9.81 [9.55–10.07] | 18.71 [17.69–27.69] | 21.59 [19.90–30.60] | 4450.3 [4300.7–4599.2] | 0 |
| mongo-c1 | 1 | 5 | 10.76 [10.66–11.20] | 19.59 [17.36–19.77] | 22.59 [21.66–23.14] | 90.6 [86.7–91.7] | 0 |
| mongo-c1 | 2 | 5 | 11.64 [11.33–12.03] | 20.48 [19.19–21.64] | 23.19 [22.74–24.40] | 171.2 [165.8–174.7] | 0 |
| mongo-c1 | 5 | 5 | 13.61 [13.42–13.78] | 24.32 [22.20–26.27] | 27.65 [26.49–28.50] | 372.6 [363.2–375.2] | 0 |
| mongo-c1 | 10 | 5 | 13.98 [13.84–14.49] | 21.25 [19.19–23.87] | 27.60 [25.76–28.51] | 710.0 [684.6–722.5] | 0 |
| mongo-c1 | 20 | 5 | 14.57 [13.84–15.01] | 19.25 [17.21–20.54] | 23.40 [19.90–25.72] | 1353.5 [1312.3–1419.0] | 0 |
| mongo-c1 | 50 | 5 | 15.85 [15.27–24.09] | 21.67 [21.21–34.62] | 24.28 [22.94–44.11] | 2979.9 [2153.8–3145.1] | 0 |
| mongo-c2a | 1 | 5 | 4.38 [4.34–4.44] | 7.15 [7.10–7.69] | 10.16 [10.03–10.89] | 212.1 [206.9–213.5] | 0 |
| mongo-c2a | 2 | 5 | 4.94 [4.88–5.08] | 7.40 [7.22–7.71] | 10.35 [9.54–10.88] | 393.1 [385.0–395.3] | 0 |
| mongo-c2a | 5 | 5 | 6.55 [6.53–6.61] | 9.43 [8.72–9.89] | 12.25 [11.64–12.90] | 766.0 [747.5–767.0] | 0 |
| mongo-c2a | 10 | 5 | 7.44 [7.26–7.55] | 10.49 [10.15–10.79] | 12.69 [12.03–14.12] | 1365.1 [1348.9–1369.7] | 0 |
| mongo-c2a | 20 | 5 | 8.19 [8.07–8.56] | 11.67 [11.03–12.20] | 13.98 [12.67–15.55] | 2378.3 [2277.1–2405.8] | 0 |
| mongo-c2a | 50 | 5 | 9.96 [9.74–10.26] | 25.75 [22.18–34.10] | 31.74 [30.87–38.06] | 4171.6 [3852.1–4289.6] | 0 |
| mongo-c2b | 1 | 5 | 4.49 [4.36–4.82] | 7.11 [6.88–8.08] | 9.99 [8.88–12.07] | 208.3 [195.5–212.8] | 0 |
| mongo-c2b | 2 | 5 | 5.13 [4.91–5.22] | 8.16 [7.76–9.15] | 10.36 [10.24–10.91] | 384.3 [374.0–390.2] | 0 |
| mongo-c2b | 5 | 5 | 6.60 [6.53–6.82] | 9.92 [8.33–10.98] | 11.51 [10.72–12.36] | 758.6 [732.5–764.4] | 0 |
| mongo-c2b | 10 | 5 | 7.78 [7.64–7.85] | 10.79 [9.94–11.38] | 14.16 [12.86–15.12] | 1282.6 [1258.3–1308.8] | 0 |
| mongo-c2b | 20 | 5 | 8.43 [8.26–8.83] | 12.06 [11.09–12.33] | 14.21 [13.85–15.64] | 2281.7 [2235.1–2387.1] | 0 |
| mongo-c2b | 50 | 5 | 10.38 [10.05–10.47] | 29.90 [25.38–40.78] | 33.79 [30.58–46.53] | 4008.4 [3556.8–4013.0] | 0 |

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
| 1 | +6.46 | +150.3 | +12.17 | +164.1 | +12.40 | +121.7 | -58.4 |
| 2 | +6.91 | +146.1 | +13.12 | +178.1 | +13.95 | +151.0 | -57.5 |
| 5 | +7.36 | +117.7 | +14.47 | +146.8 | +15.42 | +126.1 | -53.4 |
| 10 | +6.56 | +88.6 | +10.59 | +99.3 | +12.88 | +87.5 | -47.6 |
| 20 | +6.40 | +78.5 | +7.68 | +66.4 | +8.45 | +56.6 | -44.0 |
| 50 | +6.05 | +61.7 | +2.96 | +15.8 | +2.68 | +12.4 | -33.0 |

**C2a-C0** — cost of merely having a change-stream reader attached (`mongo-c2a` minus `mongo-c0`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | +0.08 | +1.8 | -0.26 | -3.6 | -0.03 | -0.3 | -2.7 |
| 2 | +0.21 | +4.5 | +0.04 | +0.5 | +1.11 | +12.1 | -2.4 |
| 5 | +0.30 | +4.8 | -0.42 | -4.3 | +0.02 | +0.2 | -4.3 |
| 10 | +0.02 | +0.3 | -0.17 | -1.6 | -2.03 | -13.8 | +0.7 |
| 20 | +0.03 | +0.3 | +0.11 | +0.9 | -0.97 | -6.5 | -1.6 |
| 50 | +0.15 | +1.6 | +7.04 | +37.7 | +10.15 | +47.0 | -6.3 |

**C2b-C0** — cost of capture as deployed, i.e. change-stream reader plus pre-images (the headline capture column) (`mongo-c2b` minus `mongo-c0`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | +0.20 | +4.5 | -0.31 | -4.2 | -0.19 | -1.9 | -4.4 |
| 2 | +0.40 | +8.4 | +0.80 | +10.8 | +1.12 | +12.1 | -4.6 |
| 5 | +0.35 | +5.6 | +0.07 | +0.7 | -0.72 | -5.9 | -5.2 |
| 10 | +0.36 | +4.9 | +0.13 | +1.2 | -0.56 | -3.8 | -5.4 |
| 20 | +0.27 | +3.4 | +0.50 | +4.3 | -0.74 | -4.9 | -5.6 |
| 50 | +0.58 | +5.9 | +11.19 | +59.8 | +12.19 | +56.5 | -9.9 |

**C2b-C2a** — price of element granularity, i.e. pre-image amplification (`mongo-c2b` minus `mongo-c2a`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | +0.12 | +2.7 | -0.05 | -0.6 | -0.16 | -1.6 | -1.8 |
| 2 | +0.18 | +3.7 | +0.76 | +10.2 | +0.00 | +0.0 | -2.2 |
| 5 | +0.05 | +0.7 | +0.49 | +5.2 | -0.74 | -6.0 | -1.0 |
| 10 | +0.34 | +4.6 | +0.30 | +2.8 | +1.48 | +11.6 | -6.0 |
| 20 | +0.25 | +3.0 | +0.39 | +3.3 | +0.23 | +1.7 | -4.1 |
| 50 | +0.42 | +4.2 | +4.15 | +16.1 | +2.04 | +6.4 | -3.9 |

**C2a-C1** — out-of-band vs. in-band publishing, isolated from the pre-image feature (`mongo-c2a` minus `mongo-c1`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | -6.38 | -59.3 | -12.43 | -63.5 | -12.43 | -55.0 | +134.2 |
| 2 | -6.70 | -57.5 | -13.08 | -63.9 | -12.84 | -55.4 | +129.7 |
| 5 | -7.06 | -51.8 | -14.89 | -61.2 | -15.40 | -55.7 | +105.6 |
| 10 | -6.54 | -46.8 | -10.76 | -50.6 | -14.91 | -54.0 | +92.3 |
| 20 | -6.38 | -43.8 | -7.57 | -39.4 | -9.42 | -40.3 | +75.7 |
| 50 | -5.89 | -37.2 | +4.08 | +18.8 | +7.47 | +30.8 | +40.0 |

**C2b-C1** — the same comparison with element granularity switched on — carries both effects at once (`mongo-c2b` minus `mongo-c1`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | -6.27 | -58.2 | -12.48 | -63.7 | -12.59 | -55.7 | +130.0 |
| 2 | -6.51 | -56.0 | -12.32 | -60.1 | -12.83 | -55.3 | +124.5 |
| 5 | -7.01 | -51.5 | -14.40 | -59.2 | -16.14 | -58.4 | +103.6 |
| 10 | -6.20 | -44.4 | -10.46 | -49.2 | -13.44 | -48.7 | +80.7 |
| 20 | -6.13 | -42.1 | -7.19 | -37.3 | -9.19 | -39.3 | +68.6 |
| 50 | -5.47 | -34.5 | +8.23 | +38.0 | +9.51 | +39.2 | +34.5 |

## PostgreSQL / BaSyx Go

### Latency and throughput

Cells are the **median of 5 repeats** of the same arm, with the min–max range in brackets (k = 5). Each arm's repeats run back to back on the same warm process, after the discarded warm-up sweep, so the spread is run-to-run variance and not warm-up.

| Config | N | k | p50 (ms) | p95 (ms) | p99 (ms) | Throughput (ops/s) | Errors |
|---|---:|---:|---:|---:|---:|---:|---:|
| postgres-c0 | 1 | 5 | 3.15 [3.09–3.23] | 5.41 [4.77–6.22] | 6.93 [6.73–7.19] | 301.9 [292.6–303.0] | 0 |
| postgres-c0 | 2 | 5 | 3.60 [3.49–3.72] | 4.97 [4.77–5.32] | 5.76 [5.46–6.20] | 569.1 [552.0–569.8] | 0 |
| postgres-c0 | 5 | 5 | 4.24 [4.09–4.31] | 5.90 [5.85–12.44] | 6.80 [6.55–13.58] | 1162.1 [999.2–1180.9] | 0 |
| postgres-c0 | 10 | 5 | 4.44 [4.37–4.47] | 6.52 [6.25–6.81] | 7.56 [6.96–9.00] | 2237.6 [2219.6–2264.6] | 0 |
| postgres-c0 | 20 | 5 | 5.25 [5.20–5.41] | 7.78 [6.84–8.66] | 9.47 [7.45–16.29] | 3714.4 [3652.0–3800.8] | 0 |
| postgres-c0 | 50 | 5 | 8.11 [7.87–8.64] | 44.89 [38.45–51.37] | 48.21 [45.03–52.57] | 4012.2 [3656.4–4389.6] | 0 |
| postgres-c1 | 1 | 5 | 7.73 [7.68–7.97] | 14.69 [11.68–15.30] | 16.24 [15.85–16.93] | 126.7 [121.6–127.3] | 0 |
| postgres-c1 | 2 | 5 | 8.32 [8.01–8.38] | 12.92 [11.02–13.16] | 15.14 [14.21–16.01] | 238.1 [235.8–246.3] | 0 |
| postgres-c1 | 5 | 5 | 9.96 [9.71–10.15] | 13.03 [12.62–13.43] | 15.00 [14.04–15.50] | 497.1 [489.6–511.4] | 0 |
| postgres-c1 | 10 | 5 | 12.49 [12.20–12.72] | 23.23 [20.39–24.03] | 25.91 [23.97–30.07] | 733.3 [714.7–769.4] | 0 |
| postgres-c1 | 20 | 5 | 18.43 [17.23–18.75] | 60.59 [59.95–62.50] | 63.97 [62.76–66.08] | 703.8 [700.5–714.3] | 0 |
| postgres-c1 | 50 | 5 | 82.96 [82.42–83.83] | 97.93 [97.17–100.70] | 103.80 [101.37–109.97] | 671.0 [666.1–675.0] | 0 |
| postgres-c2 | 1 | 5 | 5.46 [5.14–5.54] | 8.30 [7.93–8.98] | 10.80 [9.99–17.77] | 179.8 [166.7–186.9] | 0 |
| postgres-c2 | 2 | 5 | 11.24 [10.48–12.74] | 14.58 [13.53–17.33] | 16.81 [16.12–21.90] | 176.8 [157.8–189.1] | 0 |
| postgres-c2 | 5 | 5 | 6.78 [6.09–10.19] | 12.49 [10.89–16.04] | 16.49 [12.71–21.30] | 639.6 [491.3–710.4] | 0 |
| postgres-c2 | 10 | 5 | 6.75 [6.38–6.85] | 11.31 [10.66–12.41] | 15.94 [12.67–17.13] | 1304.2 [1267.7–1364.3] | 0 |
| postgres-c2 | 20 | 5 | 7.98 [7.28–8.45] | 11.82 [10.91–12.34] | 14.40 [11.71–15.59] | 2404.6 [2319.4–2535.7] | 0 |
| postgres-c2 | 50 | 5 | 11.42 [10.69–12.12] | 33.70 [23.90–36.31] | 42.63 [34.97–44.87] | 3572.1 [3518.9–3628.5] | 0 |
| postgres-c3 | 1 | 5 | 8.39 [8.38–8.48] | 11.74 [11.43–15.71] | 15.57 [15.25–18.44] | 115.7 [115.3–117.2] | 0 |
| postgres-c3 | 2 | 5 | 9.74 [9.39–10.40] | 13.39 [13.14–14.55] | 16.45 [16.09–16.58] | 203.1 [196.8–206.2] | 0 |
| postgres-c3 | 5 | 5 | 10.87 [10.70–10.90] | 14.07 [13.85–14.58] | 16.34 [15.26–19.64] | 454.7 [453.5–460.8] | 0 |
| postgres-c3 | 10 | 5 | 13.28 [13.08–14.16] | 23.76 [21.21–32.32] | 29.03 [25.78–39.27] | 698.0 [579.7–716.1] | 0 |
| postgres-c3 | 20 | 5 | 19.58 [19.27–20.66] | 61.16 [60.82–68.44] | 64.76 [64.13–71.08] | 665.7 [587.5–692.8] | 0 |
| postgres-c3 | 50 | 5 | 85.71 [84.52–92.45] | 100.45 [98.94–106.26] | 107.66 [104.29–117.88] | 631.0 [580.8–655.8] | 0 |

### DB-side amplification

These counters are a whole-run delta carried over from **one repeat per arm**, not aggregated across repeats: summing deltas from separate sweeps would state a total no single run measured. Unlike the latency cells above they therefore carry no dispersion, and which repeat they come from is unspecified.

| Config | Write ops | Counter | Value |
|---|---:|---|---:|
| postgres-c0 | 7200 | WAL bytes | 60852792 |
| postgres-c0 | 7200 | WAL bytes per write | 8451.8 |
| postgres-c0 | 7200 | slot present | false |
| postgres-c0 | 7200 | slot lag bytes (after) | 0 |
| postgres-c1 | 7200 | WAL bytes | 66583736 |
| postgres-c1 | 7200 | WAL bytes per write | 9247.7 |
| postgres-c1 | 7200 | slot present | false |
| postgres-c1 | 7200 | slot lag bytes (after) | 0 |
| postgres-c2 | 7200 | WAL bytes | 56216416 |
| postgres-c2 | 7200 | WAL bytes per write | 7807.8 |
| postgres-c2 | 7200 | slot present | true |
| postgres-c2 | 7200 | slot lag bytes (after) | 42752104 |
| postgres-c3 | 7200 | WAL bytes | 67051112 |
| postgres-c3 | 7200 | WAL bytes per write | 9312.7 |
| postgres-c3 | 7200 | slot present | true |
| postgres-c3 | 7200 | slot lag bytes (after) | 46787896 |

### Deltas

Every delta is a difference of the **per-cell medians** above, not of single runs. Read it against the min–max ranges in the latency table: a delta smaller than the overlap of the two arms' ranges is not an effect.

**Outbox-C0** — cost of BaSyx Go's own transactional outbox as the writer sees it: the insert inside every write plus its delivery workers' claim, Kafka publish and DELETE on the same database (its events carry no value, except for PCN records) (`postgres-c1` minus `postgres-c0`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | +4.58 | +145.6 | +9.28 | +171.3 | +9.31 | +134.4 | -58.0 |
| 2 | +4.72 | +131.1 | +7.95 | +159.9 | +9.38 | +162.8 | -58.2 |
| 5 | +5.72 | +135.1 | +7.13 | +120.8 | +8.19 | +120.4 | -57.2 |
| 10 | +8.06 | +181.6 | +16.71 | +256.3 | +18.34 | +242.5 | -67.2 |
| 20 | +13.17 | +250.8 | +52.81 | +679.1 | +54.50 | +575.4 | -81.1 |
| 50 | +74.85 | +923.0 | +53.03 | +118.1 | +55.59 | +115.3 | -83.3 |

**C2-C0** — cost of logical decoding plus the adapter (`postgres-c2` minus `postgres-c0`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | +2.31 | +73.5 | +2.88 | +53.3 | +3.87 | +55.9 | -40.4 |
| 2 | +7.64 | +212.4 | +9.61 | +193.3 | +11.05 | +191.8 | -68.9 |
| 5 | +2.54 | +59.9 | +6.59 | +111.7 | +9.68 | +142.3 | -45.0 |
| 10 | +2.32 | +52.2 | +4.79 | +73.5 | +8.38 | +110.7 | -41.7 |
| 20 | +2.73 | +51.9 | +4.05 | +52.0 | +4.92 | +52.0 | -35.3 |
| 50 | +3.31 | +40.8 | -11.19 | -24.9 | -5.58 | -11.6 | -11.0 |

**C2-Outbox** — adapter capture vs. BaSyx Go's outbox, as paid by the writer (`postgres-c2` minus `postgres-c1`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | -2.27 | -29.4 | -6.39 | -43.5 | -5.44 | -33.5 | +41.9 |
| 2 | +2.92 | +35.2 | +1.66 | +12.9 | +1.67 | +11.0 | -25.8 |
| 5 | -3.18 | -32.0 | -0.54 | -4.1 | +1.49 | +9.9 | +28.7 |
| 10 | -5.74 | -45.9 | -11.92 | -51.3 | -9.96 | -38.5 | +77.8 |
| 20 | -10.45 | -56.7 | -48.77 | -80.5 | -49.57 | -77.5 | +241.7 |
| 50 | -71.54 | -86.2 | -64.23 | -65.6 | -61.17 | -58.9 | +432.4 |

**C3-C2** — cost of BaSyx Go's outbox on top of the adapter, both on one stack (`postgres-c3` minus `postgres-c2`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | +2.93 | +53.7 | +3.44 | +41.5 | +4.77 | +44.2 | -35.6 |
| 2 | -1.50 | -13.3 | -1.19 | -8.2 | -0.37 | -2.2 | +14.9 |
| 5 | +4.09 | +60.4 | +1.58 | +12.7 | -0.15 | -0.9 | -28.9 |
| 10 | +6.53 | +96.7 | +12.45 | +110.1 | +13.09 | +82.1 | -46.5 |
| 20 | +11.61 | +145.5 | +49.33 | +417.2 | +50.36 | +349.8 | -72.3 |
| 50 | +74.29 | +650.6 | +66.76 | +198.1 | +65.03 | +152.6 | -82.3 |

**C3-C0** — cost of the outbox and the adapter together (`postgres-c3` minus `postgres-c0`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | +5.24 | +166.6 | +6.33 | +116.8 | +8.64 | +124.7 | -61.7 |
| 2 | +6.15 | +170.7 | +8.42 | +169.4 | +10.68 | +185.4 | -64.3 |
| 5 | +6.63 | +156.5 | +8.17 | +138.5 | +9.54 | +140.2 | -60.9 |
| 10 | +8.84 | +199.3 | +17.24 | +264.4 | +21.47 | +283.8 | -68.8 |
| 20 | +14.33 | +272.9 | +53.38 | +686.3 | +55.28 | +583.6 | -82.1 |
| 50 | +77.61 | +957.0 | +55.56 | +123.8 | +59.45 | +123.3 | -84.3 |

