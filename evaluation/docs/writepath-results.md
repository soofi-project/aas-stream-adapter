# Write-path benchmark results

Client-observed AAS REST write latency across the six configurations of the write-path evaluation. Measured with `evaluation/writepath/` against the compose arms of `evaluation/compose/`. This measures the **client's** write latency, not event-pipeline latency.

## Run constants

Without these the numbers are not reproducible and the CPU-contention threat cannot be assessed by a reader (its acceptance criteria).

| Constant | Value |
|---|---|
| Dataset | synthetic, 40,000 shells / 240,000 submodels (dataset seed 1; 6 submodels per shell, 3 top-level Properties, ~8.8 kB per submodel) — on PostgreSQL that is 14,640,000 submodel_element rows |
| Host CPU headroom | 24 CPUs / 31 GiB in the Docker VM; stack capped at ~12 CPUs, load generator runs on the host |
| Container limits | BaSyx 4 CPU / 4 GiB, database 4 CPU / 8 GiB, Kafka 2 CPU / 2 GiB, adapter 2 CPU / 1 GiB |
| BaSyx Java (C1) | 2.0.0-milestone-10 |
| BaSyx Go | 1.0.0-rc.6 |
| Pre-image retention | expireAfterSeconds = 3600 |
| Adapter image commit | 2ea1fcf |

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

## MongoDB / BaSyx Java

### Latency and throughput

Cells are the **median of 5 repeats** of the same arm, with the min–max range in brackets (k = 5). Each arm's repeats run back to back on the same warm process, after the discarded warm-up sweep, so the spread is run-to-run variance and not warm-up.

| Config | N | k | p50 (ms) | p95 (ms) | p99 (ms) | Throughput (ops/s) | Errors |
|---|---:|---:|---:|---:|---:|---:|---:|
| mongo-c0 | 1 | 5 | 4.48 [4.41–4.60] | 7.77 [7.43–8.55] | 9.99 [9.31–11.25] | 207.4 [199.0–211.0] | 0 |
| mongo-c0 | 2 | 5 | 4.89 [4.79–5.09] | 7.46 [7.14–8.13] | 10.10 [8.83–17.50] | 396.4 [375.8–402.4] | 0 |
| mongo-c0 | 5 | 5 | 6.36 [6.20–6.40] | 8.41 [7.56–8.46] | 11.04 [10.77–12.19] | 788.8 [765.7–795.4] | 0 |
| mongo-c0 | 10 | 5 | 7.78 [7.36–7.93] | 9.96 [9.16–10.80] | 12.72 [11.13–13.18] | 1303.1 [1233.1–1365.3] | 0 |
| mongo-c0 | 20 | 5 | 8.40 [8.24–8.66] | 12.10 [11.71–12.49] | 18.43 [13.33–19.96] | 2249.7 [2210.8–2328.7] | 0 |
| mongo-c0 | 50 | 5 | 10.29 [9.61–11.12] | 18.34 [15.49–21.49] | 21.34 [18.98–29.92] | 4367.5 [4298.7–4596.3] | 0 |
| mongo-c1 | 1 | 5 | 5.20 [5.02–5.55] | 8.75 [7.76–9.75] | 12.16 [10.54–12.47] | 180.7 [169.1–189.8] | 0 |
| mongo-c1 | 2 | 5 | 5.73 [5.46–6.32] | 8.94 [7.99–9.63] | 11.77 [9.69–13.74] | 334.6 [306.4–355.1] | 0 |
| mongo-c1 | 5 | 5 | 7.35 [7.18–7.75] | 9.35 [8.80–12.83] | 12.98 [10.09–15.32] | 679.0 [647.5–688.8] | 0 |
| mongo-c1 | 10 | 5 | 7.93 [7.85–8.04] | 9.94 [9.55–11.49] | 13.52 [12.26–15.46] | 1239.9 [1216.8–1254.5] | 0 |
| mongo-c1 | 20 | 5 | 8.82 [8.65–9.67] | 12.05 [11.78–13.05] | 14.48 [13.51–17.90] | 2178.1 [1975.8–2217.3] | 0 |
| mongo-c1 | 50 | 5 | 12.35 [12.02–15.36] | 33.03 [29.16–63.69] | 46.69 [39.96–68.68] | 3043.8 [2019.1–3263.4] | 0 |
| mongo-c2a | 1 | 5 | 4.64 [4.49–4.82] | 7.20 [6.88–8.00] | 9.09 [8.47–10.88] | 204.0 [197.0–209.6] | 0 |
| mongo-c2a | 2 | 5 | 5.01 [4.98–5.15] | 7.15 [7.13–7.18] | 8.29 [8.12–9.36] | 383.8 [381.2–387.5] | 0 |
| mongo-c2a | 5 | 5 | 6.65 [6.50–6.65] | 8.88 [8.36–9.35] | 12.54 [10.30–12.65] | 760.6 [753.2–766.1] | 0 |
| mongo-c2a | 10 | 5 | 7.78 [7.75–8.02] | 10.94 [9.80–11.66] | 13.05 [12.05–16.39] | 1275.0 [1232.9–1331.9] | 0 |
| mongo-c2a | 20 | 5 | 8.68 [8.40–8.91] | 11.20 [10.72–12.44] | 12.75 [11.99–14.09] | 2237.9 [2197.3–2347.2] | 0 |
| mongo-c2a | 50 | 5 | 10.49 [10.05–10.80] | 20.92 [19.48–24.73] | 28.99 [25.35–30.42] | 4295.7 [3923.7–4349.2] | 0 |
| mongo-c2b | 1 | 5 | 4.63 [4.50–4.97] | 7.50 [7.05–8.63] | 10.26 [9.13–10.53] | 202.0 [189.1–207.1] | 0 |
| mongo-c2b | 2 | 5 | 5.23 [5.15–5.35] | 8.12 [7.81–8.26] | 10.45 [9.20–11.19] | 366.3 [361.9–377.7] | 0 |
| mongo-c2b | 5 | 5 | 6.84 [6.72–6.91] | 9.91 [9.33–10.68] | 12.60 [10.82–12.98] | 722.5 [705.3–746.5] | 0 |
| mongo-c2b | 10 | 5 | 8.12 [8.10–10.40] | 12.08 [11.48–26.09] | 15.11 [13.84–29.02] | 1181.9 [957.0–1195.8] | 0 |
| mongo-c2b | 20 | 5 | 9.05 [9.00–11.85] | 13.29 [12.41–16.13] | 16.67 [14.24–24.98] | 2093.0 [1681.1–2149.6] | 0 |
| mongo-c2b | 50 | 5 | 11.60 [11.31–13.73] | 24.79 [19.00–31.91] | 36.68 [22.39–50.99] | 3557.3 [3478.3–3744.2] | 0 |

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
| 1 | +0.72 | +16.0 | +0.98 | +12.6 | +2.17 | +21.8 | -12.9 |
| 2 | +0.85 | +17.3 | +1.47 | +19.8 | +1.67 | +16.5 | -15.6 |
| 5 | +0.99 | +15.6 | +0.94 | +11.2 | +1.94 | +17.5 | -13.9 |
| 10 | +0.15 | +2.0 | -0.02 | -0.2 | +0.81 | +6.3 | -4.8 |
| 20 | +0.42 | +5.0 | -0.06 | -0.5 | -3.95 | -21.4 | -3.2 |
| 50 | +2.05 | +19.9 | +14.69 | +80.1 | +25.36 | +118.9 | -30.3 |

**C2a-C0** — cost of merely having a change-stream reader attached (`mongo-c2a` minus `mongo-c0`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | +0.16 | +3.6 | -0.58 | -7.4 | -0.90 | -9.0 | -1.6 |
| 2 | +0.13 | +2.6 | -0.31 | -4.2 | -1.81 | -17.9 | -3.2 |
| 5 | +0.29 | +4.5 | +0.47 | +5.5 | +1.50 | +13.6 | -3.6 |
| 10 | -0.01 | -0.1 | +0.98 | +9.9 | +0.33 | +2.6 | -2.2 |
| 20 | +0.28 | +3.3 | -0.90 | -7.5 | -5.68 | -30.8 | -0.5 |
| 50 | +0.20 | +1.9 | +2.59 | +14.1 | +7.65 | +35.9 | -1.6 |

**C2b-C2a** — price of element granularity, i.e. pre-image amplification (`mongo-c2b` minus `mongo-c2a`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | -0.01 | -0.3 | +0.30 | +4.2 | +1.17 | +12.9 | -1.0 |
| 2 | +0.22 | +4.3 | +0.97 | +13.5 | +2.15 | +26.0 | -4.5 |
| 5 | +0.19 | +2.9 | +1.03 | +11.6 | +0.05 | +0.4 | -5.0 |
| 10 | +0.35 | +4.4 | +1.14 | +10.4 | +2.06 | +15.8 | -7.3 |
| 20 | +0.37 | +4.2 | +2.10 | +18.7 | +3.92 | +30.8 | -6.5 |
| 50 | +1.11 | +10.6 | +3.86 | +18.5 | +7.69 | +26.5 | -17.2 |

**C2a-C1** — out-of-band vs. in-band publishing, isolated from the pre-image feature (`mongo-c2a` minus `mongo-c1`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | -0.56 | -10.7 | -1.56 | -17.8 | -3.07 | -25.3 | +12.9 |
| 2 | -0.72 | -12.5 | -1.79 | -20.0 | -3.48 | -29.6 | +14.7 |
| 5 | -0.70 | -9.6 | -0.47 | -5.1 | -0.44 | -3.4 | +12.0 |
| 10 | -0.16 | -2.0 | +1.00 | +10.1 | -0.47 | -3.5 | +2.8 |
| 20 | -0.14 | -1.6 | -0.85 | -7.0 | -1.73 | -12.0 | +2.7 |
| 50 | -1.85 | -15.0 | -12.10 | -36.6 | -17.70 | -37.9 | +41.1 |

**C2b-C1** — the same comparison with element granularity switched on — carries both effects at once (`mongo-c2b` minus `mongo-c1`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | -0.57 | -11.0 | -1.26 | -14.3 | -1.90 | -15.6 | +11.8 |
| 2 | -0.50 | -8.8 | -0.82 | -9.2 | -1.32 | -11.2 | +9.5 |
| 5 | -0.51 | -7.0 | +0.56 | +6.0 | -0.38 | -2.9 | +6.4 |
| 10 | +0.19 | +2.3 | +2.14 | +21.6 | +1.58 | +11.7 | -4.7 |
| 20 | +0.23 | +2.6 | +1.25 | +10.4 | +2.19 | +15.1 | -3.9 |
| 50 | -0.74 | -6.0 | -8.24 | -24.9 | -10.02 | -21.5 | +16.9 |

## PostgreSQL / BaSyx Go

### Latency and throughput

Cells are the **median of 5 repeats** of the same arm, with the min–max range in brackets (k = 5). Each arm's repeats run back to back on the same warm process, after the discarded warm-up sweep, so the spread is run-to-run variance and not warm-up.

| Config | N | k | p50 (ms) | p95 (ms) | p99 (ms) | Throughput (ops/s) | Errors |
|---|---:|---:|---:|---:|---:|---:|---:|
| postgres-c0 | 1 | 5 | 3.36 [3.31–3.54] | 4.53 [4.48–5.00] | 6.30 [5.63–6.65] | 282.8 [265.2–286.9] | 0 |
| postgres-c0 | 2 | 5 | 3.76 [3.73–4.25] | 4.92 [4.75–6.06] | 6.21 [5.67–7.82] | 531.0 [431.9–548.0] | 0 |
| postgres-c0 | 5 | 5 | 4.21 [4.16–4.43] | 5.84 [5.77–6.28] | 6.99 [6.38–7.47] | 1183.1 [1103.6–1192.5] | 0 |
| postgres-c0 | 10 | 5 | 4.74 [4.54–4.81] | 6.69 [6.46–7.25] | 7.84 [7.44–9.59] | 2096.2 [2051.9–2146.6] | 0 |
| postgres-c0 | 20 | 5 | 5.56 [5.48–5.93] | 7.63 [7.36–7.77] | 8.77 [7.82–9.67] | 3545.0 [3371.7–3580.5] | 0 |
| postgres-c0 | 50 | 5 | 8.22 [7.92–8.60] | 53.22 [50.01–55.85] | 58.09 [53.65–60.29] | 3464.0 [3349.8–3678.1] | 0 |
| postgres-c2 | 1 | 5 | 3.38 [3.34–3.48] | 4.68 [4.52–6.60] | 7.05 [6.19–7.80] | 270.5 [265.4–282.2] | 0 |
| postgres-c2 | 2 | 5 | 4.06 [3.94–4.13] | 5.77 [5.32–5.88] | 7.44 [6.28–13.14] | 497.4 [467.8–515.6] | 0 |
| postgres-c2 | 5 | 5 | 4.58 [4.39–4.65] | 6.88 [6.73–7.02] | 8.21 [7.69–8.37] | 1073.4 [1032.5–1115.6] | 0 |
| postgres-c2 | 10 | 5 | 5.27 [5.07–5.55] | 7.72 [6.74–7.99] | 9.26 [7.50–9.90] | 1823.3 [1813.0–1963.7] | 0 |
| postgres-c2 | 20 | 5 | 6.20 [6.06–6.44] | 10.95 [8.85–15.17] | 20.05 [15.48–23.04] | 2930.0 [2811.3–3045.7] | 0 |
| postgres-c2 | 50 | 5 | 9.36 [9.08–9.90] | 57.29 [54.84–58.95] | 60.84 [57.43–63.05] | 3097.7 [2742.2–3177.4] | 0 |

### DB-side amplification

These counters are a whole-run delta carried over from **one repeat per arm**, not aggregated across repeats: summing deltas from separate sweeps would state a total no single run measured. Unlike the latency cells above they therefore carry no dispersion, and which repeat they come from is unspecified.

| Config | Write ops | Counter | Value |
|---|---:|---|---:|
| postgres-c0 | 7200 | WAL bytes | 6485480 |
| postgres-c0 | 7200 | WAL bytes per write | 900.8 |
| postgres-c0 | 7200 | slot present | false |
| postgres-c0 | 7200 | slot lag bytes (after) | 0 |
| postgres-c2 | 7200 | WAL bytes | 4388968 |
| postgres-c2 | 7200 | WAL bytes per write | 609.6 |
| postgres-c2 | 7200 | slot present | true |
| postgres-c2 | 7200 | slot lag bytes (after) | 1380592 |

### Deltas

Every delta is a difference of the **per-cell medians** above, not of single runs. Read it against the min–max ranges in the latency table: a delta smaller than the overlap of the two arms' ranges is not an effect.

**C2-C0** — cost of logical decoding plus the adapter (`postgres-c2` minus `postgres-c0`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | +0.03 | +0.8 | +0.15 | +3.3 | +0.74 | +11.8 | -4.3 |
| 2 | +0.30 | +8.0 | +0.85 | +17.3 | +1.22 | +19.7 | -6.3 |
| 5 | +0.37 | +8.7 | +1.04 | +17.9 | +1.22 | +17.4 | -9.3 |
| 10 | +0.53 | +11.2 | +1.02 | +15.3 | +1.42 | +18.2 | -13.0 |
| 20 | +0.64 | +11.5 | +3.32 | +43.5 | +11.28 | +128.7 | -17.3 |
| 50 | +1.14 | +13.9 | +4.07 | +7.6 | +2.75 | +4.7 | -10.6 |

