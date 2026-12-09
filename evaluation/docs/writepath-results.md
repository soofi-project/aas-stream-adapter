# Write-path benchmark results

Client-observed AAS REST write latency across the configurations of the write-path evaluation. Measured with `evaluation/writepath/` against the compose arms of `evaluation/compose/`. This measures the **client's** write latency, not event-pipeline latency.

## Run constants

Without these the numbers are not reproducible and the CPU-contention threat cannot be assessed by a reader (its acceptance criteria).

| Constant | Value |
|---|---|
| Dataset | synthetic, 40,000 shells / 240,000 submodels (dataset seed 1; 6 submodels per shell, 3 top-level Properties, ~8.8 kB per submodel) — on PostgreSQL that is 14,640,000 submodel_element rows |
| Host CPU headroom | 24 CPUs / 31 GiB in the Docker VM; stack capped at ~12 CPUs, load generator runs on the host |
| Container limits | BaSyx 4 CPU / 4 GiB, database 4 CPU / 8 GiB, Kafka 2 CPU / 2 GiB, adapter 2 CPU / 1 GiB |
| BaSyx Java (C1) | 2.0.0-milestone-10 |
| BaSyx Go | 1.1.6 |
| Pre-image retention | expireAfterSeconds = 3600 |
| Adapter image commit | 401bae7 (tag eval-2026-12-15), all arms |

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

## MongoDB / BaSyx Java

### Latency and throughput

Cells are the **median of 5 repeats** of the same arm, with the min–max range in brackets (k = 5). Each arm's repeats run back to back on the same warm process, after the discarded warm-up sweep, so the spread is run-to-run variance and not warm-up.

| Config | N | k | p50 (ms) | p95 (ms) | p99 (ms) | Throughput (ops/s) | Errors |
|---|---:|---:|---:|---:|---:|---:|---:|
| mongo-c0 | 1 | 5 | 4.24 [4.14–4.37] | 7.14 [6.97–7.72] | 9.97 [8.73–10.39] | 220.9 [213.5–228.9] | 0 |
| mongo-c0 | 2 | 5 | 4.65 [4.57–4.75] | 7.17 [6.96–7.19] | 9.55 [8.69–10.16] | 413.7 [410.7–416.5] | 0 |
| mongo-c0 | 5 | 5 | 6.36 [6.31–6.45] | 8.07 [7.71–15.54] | 12.50 [10.88–17.77] | 776.9 [703.9–786.3] | 0 |
| mongo-c0 | 10 | 5 | 7.54 [7.44–7.67] | 8.99 [8.81–13.12] | 13.25 [11.56–14.55] | 1327.4 [1298.0–1358.4] | 0 |
| mongo-c0 | 20 | 5 | 8.21 [8.14–8.30] | 10.62 [9.61–11.02] | 13.83 [13.65–17.72] | 2380.1 [2369.7–2449.9] | 0 |
| mongo-c0 | 50 | 5 | 9.61 [9.46–9.96] | 16.00 [14.57–17.25] | 19.47 [17.20–23.06] | 4730.2 [4551.7–4833.7] | 0 |
| mongo-c1 | 1 | 5 | 5.33 [5.18–5.66] | 9.37 [8.13–9.87] | 12.32 [11.90–13.09] | 177.1 [165.4–182.8] | 0 |
| mongo-c1 | 2 | 5 | 5.58 [5.36–6.05] | 8.52 [7.94–9.45] | 11.20 [9.53–11.60] | 348.5 [319.2–359.5] | 0 |
| mongo-c1 | 5 | 5 | 7.11 [7.00–7.62] | 9.17 [8.68–12.26] | 13.79 [10.12–15.24] | 699.3 [660.1–714.0] | 0 |
| mongo-c1 | 10 | 5 | 7.98 [7.92–8.23] | 11.57 [10.33–12.21] | 12.44 [11.19–14.05] | 1229.9 [1195.7–1240.5] | 0 |
| mongo-c1 | 20 | 5 | 8.74 [8.67–9.66] | 11.72 [11.56–15.04] | 14.85 [12.70–23.66] | 2178.7 [1981.8–2259.6] | 0 |
| mongo-c1 | 50 | 5 | 12.21 [11.40–13.65] | 41.98 [35.75–50.48] | 46.74 [40.03–54.13] | 2825.6 [2678.8–3308.9] | 0 |
| mongo-c2a | 1 | 5 | 4.72 [4.58–5.02] | 7.61 [7.27–8.81] | 9.94 [9.41–10.90] | 201.9 [188.3–203.5] | 0 |
| mongo-c2a | 2 | 5 | 5.28 [5.03–5.52] | 8.16 [7.49–9.04] | 9.95 [8.99–11.32] | 365.5 [346.2–380.4] | 0 |
| mongo-c2a | 5 | 5 | 6.90 [6.72–7.08] | 9.79 [8.44–11.12] | 12.50 [11.06–13.67] | 721.6 [681.5–742.9] | 0 |
| mongo-c2a | 10 | 5 | 7.92 [7.77–8.23] | 11.04 [10.14–11.99] | 13.79 [11.97–15.30] | 1251.5 [1177.6–1287.4] | 0 |
| mongo-c2a | 20 | 5 | 8.56 [8.52–8.77] | 10.99 [10.86–12.49] | 13.25 [11.90–25.24] | 2256.3 [2153.9–2295.7] | 0 |
| mongo-c2a | 50 | 5 | 10.68 [10.18–12.53] | 26.98 [19.27–41.50] | 32.58 [25.09–44.49] | 4037.9 [2802.9–4261.0] | 0 |
| mongo-c2b | 1 | 5 | 4.99 [4.84–5.06] | 7.92 [7.64–8.30] | 9.94 [9.85–12.87] | 192.6 [190.0–197.9] | 0 |
| mongo-c2b | 2 | 5 | 5.36 [5.32–5.51] | 8.42 [8.09–8.67] | 9.99 [9.69–10.62] | 360.3 [357.3–369.0] | 0 |
| mongo-c2b | 5 | 5 | 7.06 [6.98–7.20] | 9.72 [9.30–10.17] | 11.46 [10.48–12.10] | 699.7 [695.8–706.2] | 0 |
| mongo-c2b | 10 | 5 | 8.18 [8.05–8.58] | 10.74 [10.32–12.55] | 13.18 [12.60–14.11] | 1219.5 [1124.9–1235.4] | 0 |
| mongo-c2b | 20 | 5 | 8.95 [8.79–9.19] | 11.75 [11.29–12.58] | 13.55 [13.03–15.21] | 2162.3 [2123.6–2223.5] | 0 |
| mongo-c2b | 50 | 5 | 11.26 [10.51–11.42] | 26.95 [25.16–37.20] | 38.61 [29.19–43.29] | 3677.3 [3360.2–3938.9] | 0 |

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
| 1 | +1.10 | +25.9 | +2.23 | +31.2 | +2.34 | +23.5 | -19.8 |
| 2 | +0.93 | +20.0 | +1.35 | +18.8 | +1.65 | +17.3 | -15.8 |
| 5 | +0.75 | +11.8 | +1.10 | +13.6 | +1.29 | +10.3 | -10.0 |
| 10 | +0.44 | +5.8 | +2.58 | +28.7 | -0.81 | -6.1 | -7.3 |
| 20 | +0.53 | +6.5 | +1.10 | +10.4 | +1.02 | +7.4 | -8.5 |
| 50 | +2.60 | +27.1 | +25.98 | +162.4 | +27.27 | +140.1 | -40.3 |

**C2a-C0** — cost of merely having a change-stream reader attached (`mongo-c2a` minus `mongo-c0`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | +0.48 | +11.4 | +0.47 | +6.6 | -0.03 | -0.3 | -8.6 |
| 2 | +0.63 | +13.6 | +0.98 | +13.7 | +0.41 | +4.3 | -11.7 |
| 5 | +0.55 | +8.6 | +1.72 | +21.3 | +0.00 | +0.0 | -7.1 |
| 10 | +0.37 | +5.0 | +2.05 | +22.8 | +0.53 | +4.0 | -5.7 |
| 20 | +0.34 | +4.2 | +0.37 | +3.5 | -0.58 | -4.2 | -5.2 |
| 50 | +1.07 | +11.2 | +10.98 | +68.6 | +13.11 | +67.4 | -14.6 |

**C2b-C0** — cost of capture as deployed, i.e. change-stream reader plus pre-images (the paper's capture column) (`mongo-c2b` minus `mongo-c0`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | +0.76 | +17.9 | +0.78 | +10.8 | -0.04 | -0.4 | -12.8 |
| 2 | +0.71 | +15.3 | +1.25 | +17.4 | +0.45 | +4.7 | -12.9 |
| 5 | +0.71 | +11.1 | +1.64 | +20.3 | -1.04 | -8.3 | -9.9 |
| 10 | +0.64 | +8.5 | +1.75 | +19.5 | -0.07 | -0.5 | -8.1 |
| 20 | +0.74 | +9.0 | +1.13 | +10.6 | -0.28 | -2.0 | -9.2 |
| 50 | +1.65 | +17.2 | +10.95 | +68.4 | +19.14 | +98.3 | -22.3 |

**C2b-C2a** — price of element granularity, i.e. pre-image amplification (`mongo-c2b` minus `mongo-c2a`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | +0.27 | +5.8 | +0.30 | +4.0 | -0.00 | -0.0 | -4.6 |
| 2 | +0.08 | +1.5 | +0.27 | +3.3 | +0.04 | +0.4 | -1.4 |
| 5 | +0.16 | +2.3 | -0.08 | -0.8 | -1.05 | -8.4 | -3.0 |
| 10 | +0.27 | +3.4 | -0.30 | -2.7 | -0.60 | -4.4 | -2.6 |
| 20 | +0.39 | +4.6 | +0.76 | +6.9 | +0.30 | +2.3 | -4.2 |
| 50 | +0.58 | +5.4 | -0.03 | -0.1 | +6.02 | +18.5 | -8.9 |

**C2a-C1** — out-of-band vs. in-band publishing, isolated from the pre-image feature (`mongo-c2a` minus `mongo-c1`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | -0.61 | -11.5 | -1.76 | -18.7 | -2.38 | -19.3 | +14.0 |
| 2 | -0.30 | -5.3 | -0.37 | -4.3 | -1.25 | -11.1 | +4.9 |
| 5 | -0.20 | -2.9 | +0.62 | +6.7 | -1.29 | -9.3 | +3.2 |
| 10 | -0.07 | -0.8 | -0.53 | -4.6 | +1.34 | +10.8 | +1.8 |
| 20 | -0.19 | -2.2 | -0.73 | -6.3 | -1.60 | -10.8 | +3.6 |
| 50 | -1.53 | -12.5 | -15.00 | -35.7 | -14.16 | -30.3 | +42.9 |

**C2b-C1** — the same comparison with element granularity switched on — carries both effects at once (`mongo-c2b` minus `mongo-c1`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | -0.34 | -6.3 | -1.45 | -15.5 | -2.38 | -19.3 | +8.8 |
| 2 | -0.22 | -3.9 | -0.10 | -1.2 | -1.21 | -10.8 | +3.4 |
| 5 | -0.05 | -0.7 | +0.54 | +5.9 | -2.33 | -16.9 | +0.1 |
| 10 | +0.20 | +2.5 | -0.83 | -7.2 | +0.74 | +5.9 | -0.8 |
| 20 | +0.20 | +2.3 | +0.02 | +0.2 | -1.30 | -8.7 | -0.8 |
| 50 | -0.95 | -7.8 | -15.03 | -35.8 | -8.13 | -17.4 | +30.1 |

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

