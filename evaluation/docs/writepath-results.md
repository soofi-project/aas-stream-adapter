# Write-path benchmark results

Client-observed AAS REST write latency across the configurations of the write-path evaluation. Measured with `evaluation/writepath/` against the compose arms of `evaluation/compose/`. This measures the **client's** write latency, not event-pipeline latency.

## Run constants

Without these the numbers are not reproducible and the CPU-contention threat cannot be assessed by a reader (its acceptance criteria).

| Constant | Value |
|---|---|
| Dataset | synthetic, 40,000 shells / 240,000 submodels (dataset seed 1; 6 submodels per shell, 3 top-level Properties, ~8.8 kB per submodel) — on PostgreSQL that is 14,640,000 submodel_element rows |
| Host CPU headroom | 24 CPUs / 31 GiB in the Docker VM; stack capped at ~12 CPUs, load generator runs on the host |
| Container limits | BaSyx 4 CPU / 4 GiB, database 4 CPU / 8 GiB, Kafka 2 CPU / 2 GiB, adapter 2 CPU / 1 GiB |
| BaSyx Java (C1) | 2.0.0-milestone-17 (MongoDB arms, campaign eval-2026-12-m17) |
| BaSyx Go | 1.1.6 (PostgreSQL arms, campaign eval-2026-12-15) |
| Pre-image retention | expireAfterSeconds = 3600 |
| Adapter image commit | MongoDB 8b77ce4 (tag eval-2026-12-m17), PostgreSQL 401bae7 (tag eval-2026-12-15), adapter and bridge code identical between the two |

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

**Capture as deployed costs the writer some throughput, and its median latency stays mostly within the spread.** `C2b-C0` (the headline capture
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
to 716 ops/s at N=50, where `postgres-c0` reaches 3,835 ops/s. At N=1 the
outbox adds +4.26 ms p50.

**The adapter's relative cost falls with load, its absolute cost does not.** `C2-C0`:
p50 +2.26 ms (+72.0 %) at N=1 and +2.81 ms (+33.5 %) at N=50. The absolute p50 cost
stays at 2.1-2.8 ms (N=1, 5, 10, 20, 50: 2.26, 2.11, 2.24, 2.51, 2.81 ms).
Throughput is -37.6 % at N=1 but only -1.5 % at N=50, where `postgres-c0` itself
nears saturation (3,670 to 3,835 ops/s from N=20 to N=50, p95 42 ms).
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

**`postgres-c2` runs in two regimes, and N=2 doubles in the higher one.** The campaign's
p50 at N=2 is 10.05-10.68 ms over the five repeats (median 10.48), about twice N=1. A
verification outside the campaign (`campaign-eval-2026-12-15/diag-pg-multistart/FINDING.md`,
2026-12-15, `401bae7`, c0/c1/c2 over four stack starts each, arm order rotated) reproduced
these figures in two of four starts (N=1 5.45, N=2 10.27-10.44 ms). In the other two the
adapter ran lower (N=1 3.9-4.0, N=2 5.4-5.6 ms), adding +0.6 to +0.9 ms per write at N=1, 5,
10 and 20 and +1.7 ms at N=2. Measured against the c0 of rounds 2-4 (round 1's c0 is biased),
the other low-regime start adds +0.6 to +1.2 ms and +1.85 ms at N=2, so both stay at or below
1.9 ms per write up to N=20. One start switched from the lower to the higher regime between
repeats, so the regime is not fixed per stack start. c0 and c1 stayed within about 2 % of the
campaign in rounds 2-4, so only the adapter switches. The adapter's p50 and throughput beat
the outbox's at every level in every start except N=2 in the higher regime. The campaign's
C2 row is the higher regime and stands as measured. What switches the regime is not identified.
A diagnosis with replica WAL timing (`campaign-eval-2026-12-15/diag-pg-fsync/FINDING.md`, two
starts, 20 sweeps) found each replica WAL sync about twice as slow in the higher regime (median
4.9 against 2.34 ms) with no more syncs (slightly fewer) and the same WAL bytes per write. The
higher regime's cost thus goes with a slower replica flush, a correlation, not a toggle.

**The outbox and the adapter add up approximately from N=10.** `C3-C2` (outbox on top of the adapter)
against `Outbox-C0` (outbox alone), p50 in ms: N=1 +2.99 vs +4.26, N=5 +4.88 vs
+5.05, N=10 +7.16 vs +7.19, N=20 +12.71 vs +11.48, N=50 +75.41 vs +72.56. At N=1 they
are about 30 % apart (sub-additive), the N=5 match uses c2's cell with 97 % spread,
and N=2 breaks it (-0.88 vs +4.29) through the c2 N=2 peak of the higher regime above.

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
N=2 peak) and are coarse for that reason.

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
`eval-2026-12-15`) on BaSyx Go 1.1.6. `git diff eval-2026-12-15 eval-2026-12-m17 -- cmd internal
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

## Capture against no eventing (C2b-C0)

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

## MongoDB / BaSyx Java

### Latency and throughput

Cells are the **median of 5 repeats** of the same arm, with the min–max range in brackets (k = 5). Each arm's repeats run back to back on the same warm process, after the discarded warm-up sweep, so the spread is run-to-run variance and not warm-up.

| Config | N | k | p50 (ms) | p95 (ms) | p99 (ms) | Throughput (ops/s) | Errors |
|---|---:|---:|---:|---:|---:|---:|---:|
| mongo-c0 | 1 | 5 | 4.35 [4.29–4.53] | 7.48 [7.13–7.74] | 9.76 [9.31–9.95] | 215.8 [208.8–220.0] | 0 |
| mongo-c0 | 2 | 5 | 4.59 [4.49–4.70] | 7.22 [7.04–7.92] | 9.71 [9.23–10.67] | 414.2 [404.5–421.3] | 0 |
| mongo-c0 | 5 | 5 | 6.35 [6.04–7.48] | 8.59 [7.64–11.05] | 10.67 [10.13–17.38] | 772.6 [658.4–825.2] | 0 |
| mongo-c0 | 10 | 5 | 7.61 [7.17–8.40] | 10.32 [8.65–12.40] | 13.15 [11.49–16.91] | 1340.3 [1136.3–1370.4] | 0 |
| mongo-c0 | 20 | 5 | 8.10 [8.08–8.76] | 11.32 [9.97–14.03] | 13.23 [12.07–17.43] | 2400.7 [2179.9–2438.4] | 0 |
| mongo-c0 | 50 | 5 | 9.74 [9.64–10.94] | 14.61 [13.49–15.17] | 17.27 [15.15–17.68] | 4693.2 [4432.0–4908.8] | 0 |
| mongo-c1 | 1 | 5 | 10.73 [10.65–11.26] | 17.58 [14.37–19.57] | 22.23 [20.86–23.63] | 90.6 [86.8–91.3] | 0 |
| mongo-c1 | 2 | 5 | 11.23 [10.98–11.68] | 17.74 [14.79–18.25] | 22.14 [21.06–22.84] | 174.5 [170.2–178.3] | 0 |
| mongo-c1 | 5 | 5 | 13.53 [13.45–13.90] | 23.56 [22.52–24.03] | 27.03 [26.52–27.88] | 372.2 [365.9–376.5] | 0 |
| mongo-c1 | 10 | 5 | 13.95 [13.86–14.38] | 23.16 [16.76–24.63] | 27.68 [21.66–28.53] | 712.2 [687.9–717.0] | 0 |
| mongo-c1 | 20 | 5 | 14.64 [14.16–14.75] | 17.05 [16.64–20.16] | 21.82 [19.59–32.67] | 1347.7 [1334.8–1390.8] | 0 |
| mongo-c1 | 50 | 5 | 15.69 [15.08–15.92] | 21.11 [20.27–23.68] | 23.81 [21.29–27.08] | 3082.5 [2978.7–3226.2] | 0 |
| mongo-c2a | 1 | 5 | 4.45 [4.39–4.64] | 7.71 [7.15–9.19] | 10.42 [9.31–10.70] | 212.1 [203.7–212.5] | 0 |
| mongo-c2a | 2 | 5 | 4.91 [4.91–5.04] | 7.43 [7.13–7.84] | 9.87 [8.91–18.98] | 389.0 [372.6–390.9] | 0 |
| mongo-c2a | 5 | 5 | 6.53 [6.37–6.54] | 8.36 [8.07–10.56] | 11.23 [10.51–12.52] | 762.9 [762.3–778.1] | 0 |
| mongo-c2a | 10 | 5 | 7.61 [7.50–7.68] | 10.18 [9.59–10.98] | 12.20 [11.26–13.44] | 1331.9 [1313.3–1345.4] | 0 |
| mongo-c2a | 20 | 5 | 8.39 [8.25–8.46] | 11.68 [11.05–12.29] | 13.54 [13.01–20.63] | 2308.1 [2257.6–2382.8] | 0 |
| mongo-c2a | 50 | 5 | 10.10 [9.96–15.37] | 24.31 [19.26–48.12] | 29.43 [24.62–73.57] | 4156.8 [2336.8–4374.2] | 0 |
| mongo-c2b | 1 | 5 | 4.50 [4.41–4.80] | 8.82 [7.20–9.33] | 10.30 [9.64–12.11] | 209.4 [194.6–211.8] | 0 |
| mongo-c2b | 2 | 5 | 5.02 [5.01–5.13] | 8.04 [7.27–8.19] | 10.20 [9.25–10.56] | 385.7 [376.8–389.0] | 0 |
| mongo-c2b | 5 | 5 | 6.60 [6.45–6.68] | 10.73 [8.92–10.97] | 12.61 [12.35–13.64] | 765.4 [743.9–766.6] | 0 |
| mongo-c2b | 10 | 5 | 7.59 [7.56–7.74] | 11.13 [10.32–11.55] | 12.88 [12.74–13.30] | 1322.7 [1283.0–1327.2] | 0 |
| mongo-c2b | 20 | 5 | 8.45 [8.43–8.54] | 11.56 [11.38–11.80] | 14.59 [12.27–19.00] | 2295.7 [2247.9–2329.3] | 0 |
| mongo-c2b | 50 | 5 | 9.94 [9.87–10.73] | 23.62 [20.68–40.38] | 36.49 [27.31–45.51] | 4068.1 [3624.8–4312.1] | 0 |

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
| 1 | +6.38 | +146.8 | +10.10 | +135.1 | +12.47 | +127.8 | -58.0 |
| 2 | +6.64 | +144.7 | +10.52 | +145.8 | +12.42 | +127.9 | -57.9 |
| 5 | +7.18 | +113.1 | +14.97 | +174.4 | +16.36 | +153.4 | -51.8 |
| 10 | +6.34 | +83.3 | +12.83 | +124.3 | +14.53 | +110.5 | -46.9 |
| 20 | +6.54 | +80.7 | +5.73 | +50.7 | +8.59 | +64.9 | -43.9 |
| 50 | +5.96 | +61.2 | +6.51 | +44.5 | +6.54 | +37.9 | -34.3 |

**C2a-C0** — cost of merely having a change-stream reader attached (`mongo-c2a` minus `mongo-c0`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | +0.10 | +2.4 | +0.23 | +3.1 | +0.66 | +6.8 | -1.7 |
| 2 | +0.32 | +7.1 | +0.21 | +2.9 | +0.16 | +1.6 | -6.1 |
| 5 | +0.18 | +2.9 | -0.22 | -2.6 | +0.56 | +5.2 | -1.2 |
| 10 | -0.01 | -0.1 | -0.14 | -1.4 | -0.96 | -7.3 | -0.6 |
| 20 | +0.29 | +3.6 | +0.36 | +3.2 | +0.32 | +2.4 | -3.9 |
| 50 | +0.37 | +3.8 | +9.70 | +66.4 | +12.16 | +70.4 | -11.4 |

**C2b-C0** — cost of capture as deployed, i.e. change-stream reader plus pre-images (the headline capture column) (`mongo-c2b` minus `mongo-c0`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | +0.15 | +3.4 | +1.34 | +18.0 | +0.54 | +5.5 | -3.0 |
| 2 | +0.43 | +9.4 | +0.82 | +11.3 | +0.48 | +5.0 | -6.9 |
| 5 | +0.25 | +3.9 | +2.15 | +25.0 | +1.95 | +18.2 | -0.9 |
| 10 | -0.02 | -0.2 | +0.81 | +7.8 | -0.27 | -2.0 | -1.3 |
| 20 | +0.35 | +4.3 | +0.24 | +2.2 | +1.36 | +10.3 | -4.4 |
| 50 | +0.20 | +2.1 | +9.01 | +61.7 | +19.22 | +111.3 | -13.3 |

**C2b-C2a** — price of element granularity, i.e. pre-image amplification (`mongo-c2b` minus `mongo-c2a`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | +0.05 | +1.0 | +1.11 | +14.4 | -0.12 | -1.2 | -1.3 |
| 2 | +0.11 | +2.2 | +0.61 | +8.2 | +0.33 | +3.3 | -0.8 |
| 5 | +0.06 | +1.0 | +2.37 | +28.3 | +1.39 | +12.4 | +0.3 |
| 10 | -0.01 | -0.1 | +0.95 | +9.3 | +0.69 | +5.6 | -0.7 |
| 20 | +0.06 | +0.7 | -0.12 | -1.0 | +1.05 | +7.7 | -0.5 |
| 50 | -0.16 | -1.6 | -0.69 | -2.8 | +7.06 | +24.0 | -2.1 |

**C2a-C1** — out-of-band vs. in-band publishing, isolated from the pre-image feature (`mongo-c2a` minus `mongo-c1`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | -6.28 | -58.5 | -9.87 | -56.1 | -11.81 | -53.1 | +134.2 |
| 2 | -6.32 | -56.3 | -10.31 | -58.1 | -12.27 | -55.4 | +122.9 |
| 5 | -7.00 | -51.7 | -15.20 | -64.5 | -15.80 | -58.5 | +105.0 |
| 10 | -6.34 | -45.5 | -12.98 | -56.0 | -15.48 | -55.9 | +87.0 |
| 20 | -6.25 | -42.7 | -5.37 | -31.5 | -8.27 | -37.9 | +71.3 |
| 50 | -5.59 | -35.6 | +3.19 | +15.1 | +5.62 | +23.6 | +34.9 |

**C2b-C1** — the same comparison with element granularity switched on — carries both effects at once (`mongo-c2b` minus `mongo-c1`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | -6.23 | -58.1 | -8.76 | -49.8 | -11.94 | -53.7 | +131.2 |
| 2 | -6.21 | -55.3 | -9.71 | -54.7 | -11.94 | -53.9 | +121.1 |
| 5 | -6.94 | -51.3 | -12.83 | -54.4 | -14.42 | -53.3 | +105.7 |
| 10 | -6.35 | -45.6 | -12.03 | -51.9 | -14.79 | -53.4 | +85.7 |
| 20 | -6.20 | -42.3 | -5.49 | -32.2 | -7.23 | -33.1 | +70.3 |
| 50 | -5.76 | -36.7 | +2.50 | +11.9 | +12.68 | +53.3 | +32.0 |

## PostgreSQL / BaSyx Go

### Latency and throughput

Cells are the **median of 5 repeats** of the same arm, with the min–max range in brackets (k = 5). Each arm's repeats run back to back on the same warm process, after the discarded warm-up sweep, so the spread is run-to-run variance and not warm-up.

| Config | N | k | p50 (ms) | p95 (ms) | p99 (ms) | Throughput (ops/s) | Errors |
|---|---:|---:|---:|---:|---:|---:|---:|
| postgres-c0 | 1 | 5 | 3.15 [3.09–3.32] | 4.70 [4.42–7.14] | 6.62 [6.31–11.61] | 296.8 [254.1–304.0] | 0 |
| postgres-c0 | 2 | 5 | 3.70 [3.61–3.78] | 4.82 [4.73–4.96] | 5.59 [5.38–5.77] | 555.3 [549.0–574.6] | 0 |
| postgres-c0 | 5 | 5 | 4.24 [4.21–4.29] | 5.85 [5.80–5.94] | 6.63 [6.57–6.78] | 1163.3 [1140.6–1168.5] | 0 |
| postgres-c0 | 10 | 5 | 4.39 [4.31–4.59] | 6.15 [6.00–6.22] | 7.29 [6.41–10.19] | 2233.6 [2128.0–2273.5] | 0 |
| postgres-c0 | 20 | 5 | 5.50 [5.35–5.81] | 7.11 [6.84–7.83] | 8.02 [7.62–8.80] | 3670.0 [3412.8–3734.1] | 0 |
| postgres-c0 | 50 | 5 | 8.38 [7.86–9.44] | 42.15 [36.44–48.79] | 47.70 [41.32–53.03] | 3835.5 [3689.4–4350.2] | 0 |
| postgres-c1 | 1 | 5 | 7.40 [7.35–7.77] | 10.55 [10.21–12.50] | 13.94 [13.27–16.96] | 129.3 [122.3–131.3] | 0 |
| postgres-c1 | 2 | 5 | 7.99 [7.90–8.04] | 11.45 [10.71–12.12] | 14.21 [13.85–18.07] | 244.2 [236.1–250.4] | 0 |
| postgres-c1 | 5 | 5 | 9.29 [9.21–9.33] | 12.96 [12.17–13.16] | 15.09 [14.48–15.46] | 527.0 [524.6–529.3] | 0 |
| postgres-c1 | 10 | 5 | 11.58 [11.54–12.02] | 19.46 [15.98–19.91] | 24.11 [18.19–25.58] | 806.6 [781.8–836.5] | 0 |
| postgres-c1 | 20 | 5 | 16.98 [16.62–17.15] | 60.02 [57.91–60.83] | 63.86 [61.78–64.63] | 757.3 [721.5–772.6] | 0 |
| postgres-c1 | 50 | 5 | 80.95 [77.13–83.65] | 95.77 [94.17–96.93] | 101.01 [99.67–103.20] | 715.6 [668.3–751.7] | 0 |
| postgres-c2 | 1 | 5 | 5.41 [5.27–5.84] | 7.61 [7.08–8.53] | 10.07 [9.90–11.19] | 185.2 [171.6–189.4] | 0 |
| postgres-c2 | 2 | 5 | 10.48 [10.05–10.68] | 13.47 [11.99–14.45] | 16.07 [15.86–29.72] | 184.3 [176.7–199.9] | 0 |
| postgres-c2 | 5 | 5 | 6.35 [5.34–11.50] | 10.99 [10.07–15.21] | 13.59 [12.70–18.45] | 677.3 [440.0–872.2] | 0 |
| postgres-c2 | 10 | 5 | 6.63 [6.43–6.85] | 11.46 [10.70–12.17] | 14.69 [11.27–15.79] | 1308.6 [1269.5–1372.0] | 0 |
| postgres-c2 | 20 | 5 | 8.01 [7.48–8.26] | 11.81 [11.31–12.57] | 14.80 [12.88–15.55] | 2452.6 [2380.0–2463.1] | 0 |
| postgres-c2 | 50 | 5 | 11.19 [10.95–11.92] | 26.30 [22.92–30.77] | 32.97 [28.18–43.68] | 3778.6 [3459.1–3938.0] | 0 |
| postgres-c3 | 1 | 5 | 8.40 [8.35–8.42] | 11.39 [11.32–11.86] | 14.81 [14.55–15.75] | 115.3 [114.8–116.1] | 0 |
| postgres-c3 | 2 | 5 | 9.60 [9.33–10.45] | 13.14 [13.03–14.43] | 16.54 [15.78–17.13] | 203.5 [190.1–209.3] | 0 |
| postgres-c3 | 5 | 5 | 11.23 [11.04–11.29] | 14.79 [14.71–15.37] | 16.65 [15.96–24.72] | 439.0 [424.2–443.5] | 0 |
| postgres-c3 | 10 | 5 | 13.78 [13.52–13.91] | 22.84 [20.64–25.27] | 27.64 [24.21–29.01] | 687.9 [672.1–695.4] | 0 |
| postgres-c3 | 20 | 5 | 20.71 [20.24–21.34] | 62.18 [59.89–62.78] | 66.61 [64.38–69.73] | 651.2 [632.5–657.1] | 0 |
| postgres-c3 | 50 | 5 | 86.60 [85.95–88.77] | 102.06 [101.50–103.65] | 108.89 [108.20–114.05] | 624.7 [601.9–629.8] | 0 |

### DB-side amplification

These counters are a whole-run delta carried over from **one repeat per arm**, not aggregated across repeats: summing deltas from separate sweeps would state a total no single run measured. Unlike the latency cells above they therefore carry no dispersion, and which repeat they come from is unspecified.

| Config | Write ops | Counter | Value |
|---|---:|---|---:|
| postgres-c0 | 7200 | WAL bytes | 65111216 |
| postgres-c0 | 7200 | WAL bytes per write | 9043.2 |
| postgres-c0 | 7200 | slot present | false |
| postgres-c0 | 7200 | slot lag bytes (after) | 0 |
| postgres-c1 | 7200 | WAL bytes | 66057656 |
| postgres-c1 | 7200 | WAL bytes per write | 9174.7 |
| postgres-c1 | 7200 | slot present | false |
| postgres-c1 | 7200 | slot lag bytes (after) | 0 |
| postgres-c2 | 7200 | WAL bytes | 56115312 |
| postgres-c2 | 7200 | WAL bytes per write | 7793.8 |
| postgres-c2 | 7200 | slot present | true |
| postgres-c2 | 7200 | slot lag bytes (after) | 42650880 |
| postgres-c3 | 7200 | WAL bytes | 67437912 |
| postgres-c3 | 7200 | WAL bytes per write | 9366.4 |
| postgres-c3 | 7200 | slot present | true |
| postgres-c3 | 7200 | slot lag bytes (after) | 44823904 |

### Deltas

Every delta is a difference of the **per-cell medians** above, not of single runs. Read it against the min–max ranges in the latency table: a delta smaller than the overlap of the two arms' ranges is not an effect.

**Outbox-C0** — cost of BaSyx Go's own transactional outbox as the writer sees it: the insert inside every write plus its delivery workers' claim, Kafka publish and DELETE on the same database (its events carry no value, except for PCN records) (`postgres-c1` minus `postgres-c0`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | +4.26 | +135.4 | +5.85 | +124.4 | +7.32 | +110.6 | -56.4 |
| 2 | +4.29 | +115.9 | +6.63 | +137.7 | +8.62 | +154.2 | -56.0 |
| 5 | +5.05 | +119.2 | +7.12 | +121.7 | +8.46 | +127.4 | -54.7 |
| 10 | +7.19 | +163.7 | +13.31 | +216.3 | +16.82 | +230.6 | -63.9 |
| 20 | +11.48 | +208.8 | +52.91 | +744.3 | +55.84 | +696.6 | -79.4 |
| 50 | +72.56 | +865.5 | +53.62 | +127.2 | +53.31 | +111.8 | -81.3 |

**C2-C0** — cost of logical decoding plus the adapter (`postgres-c2` minus `postgres-c0`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | +2.26 | +72.0 | +2.91 | +61.8 | +3.45 | +52.0 | -37.6 |
| 2 | +6.78 | +183.1 | +8.66 | +179.8 | +10.48 | +187.5 | -66.8 |
| 5 | +2.11 | +49.9 | +5.15 | +88.0 | +6.96 | +104.9 | -41.8 |
| 10 | +2.24 | +50.9 | +5.30 | +86.2 | +7.39 | +101.3 | -41.4 |
| 20 | +2.51 | +45.6 | +4.70 | +66.1 | +6.78 | +84.6 | -33.2 |
| 50 | +2.81 | +33.5 | -15.85 | -37.6 | -14.72 | -30.9 | -1.5 |

**C2-Outbox** — adapter capture vs. BaSyx Go's outbox, as paid by the writer (`postgres-c2` minus `postgres-c1`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | -2.00 | -26.9 | -2.95 | -27.9 | -3.87 | -27.8 | +43.2 |
| 2 | +2.49 | +31.1 | +2.03 | +17.7 | +1.86 | +13.1 | -24.5 |
| 5 | -2.94 | -31.6 | -1.97 | -15.2 | -1.50 | -9.9 | +28.5 |
| 10 | -4.95 | -42.8 | -8.01 | -41.1 | -9.43 | -39.1 | +62.2 |
| 20 | -8.98 | -52.9 | -48.21 | -80.3 | -49.06 | -76.8 | +223.9 |
| 50 | -69.75 | -86.2 | -69.47 | -72.5 | -68.03 | -67.4 | +428.0 |

**C3-C2** — cost of BaSyx Go's outbox on top of the adapter, both on one stack (`postgres-c3` minus `postgres-c2`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | +2.99 | +55.3 | +3.78 | +49.7 | +4.74 | +47.1 | -37.7 |
| 2 | -0.88 | -8.4 | -0.33 | -2.5 | +0.47 | +2.9 | +10.4 |
| 5 | +4.88 | +76.8 | +3.80 | +34.5 | +3.05 | +22.4 | -35.2 |
| 10 | +7.16 | +108.0 | +11.39 | +99.4 | +12.95 | +88.2 | -47.4 |
| 20 | +12.71 | +158.7 | +50.37 | +426.5 | +51.82 | +350.2 | -73.4 |
| 50 | +75.41 | +673.6 | +75.76 | +288.1 | +75.91 | +230.2 | -83.5 |

**C3-C0** — cost of the outbox and the adapter together (`postgres-c3` minus `postgres-c0`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | +5.26 | +167.1 | +6.69 | +142.1 | +8.19 | +123.7 | -61.2 |
| 2 | +5.90 | +159.3 | +8.33 | +172.9 | +10.95 | +195.9 | -63.4 |
| 5 | +7.00 | +165.0 | +8.94 | +153.0 | +10.01 | +150.9 | -62.3 |
| 10 | +9.39 | +213.9 | +16.69 | +271.3 | +20.35 | +279.0 | -69.2 |
| 20 | +15.21 | +276.6 | +55.07 | +774.7 | +58.60 | +731.0 | -82.3 |
| 50 | +78.22 | +932.9 | +59.91 | +142.2 | +61.19 | +128.3 | -83.7 |

