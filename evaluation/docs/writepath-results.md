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
| Adapter image commit | PostgreSQL arms (2026-08-11): 2ea1fcf; MongoDB arms (2026-09-09): 117a1c7, inferred from history (image not recorded in the result files) |

## What the numbers say

**The legacy in-band approach costs the client.** `C1-C0`: p50 is 4.6-30.2%
higher and sustained throughput 6.0-26.7% lower at every concurrency level.
Making the client wait for a broker publish inside the request is measurable,
and the penalty is worst under load (N=50: +30.2% p50, -26.7% throughput,
+50.5% p95).

**Merely observing is close to free.** `C2a-C0`: p50 within +2.4%, throughput
within -2.9% at every level, and the signs scatter. Attaching a change-stream
reader to a running repository barely registers on the write path — the
observer does not sit in the request.

**CDC beats in-band eventing — with pre-images off.** `C2a-C1` favours the
adapter at every concurrency level on every headline metric: p50 6.2-21.7%
lower, throughput 5.2-38.8% higher, and p95 lower at all six levels. This is
the comparison that isolates the mechanism (out-of-band vs. in-band publish)
from the pre-image feature. That arm loses values under concurrent writes (see
the dual-write evaluation), so it isolates the mechanism only; it is a
measurement arm, not a configuration the adapter ships.

**Pre-images are not free.** `C2b-C2a`: throughput is lower at all six levels
(-2.6, -6.0, -7.3, -10.1, -4.8, -16.2%) and p50 higher at all six (+3.7% to
+20.6%). A consistent sign across every level is what separates this from
noise. The storage cost: exactly one pre-image per write, 7,200 for 7,200
writes, 149.3 MB, **20,735 bytes per write** — ~2.4x the 8.8 kB serialised
submodel, consistent with BaSyx's MongoDB serialisation carrying `_class`
metadata at every nesting level.

**`C2b-C1` is the comparison that matters for the shipped configuration, and it
is not a uniform win.** The adapter with pre-images on has the lower p50 at five
of six levels (N=1, 2, 5, 20, 50: -18.7, -7.0, -7.4, -2.4, -5.5%) and the higher
throughput at N=1, 2, 5 and 50 (+23.2, +5.3, +6.6, +16.3%). At N=20 throughput
is a tie (+0.1%); at N=10 it is slower (+1.9% p50, -2.1% throughput). Quote
`C2a-C1` for the mechanism and `C2b-C2a` for the price of granularity; `C2b-C1`
mixes the two.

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
first repeat. The amplification table below reports one arbitrary repeat per
arm and should be read as an illustration of that spread, not as a
measurement. The latency answer does not depend on it.

## Reading these numbers responsibly

**Five sweeps per arm, medians reported.** Every cell is the median of five
measured sweeps run back to back on the same warm process, with the min-max
range shown alongside. Deltas are computed from medians. This replaces an
earlier single-sweep run whose tail deltas could not be separated from
run-to-run variance — and which, as the two corrections above show, both
overstated one effect and missed two others.

**Dispersion is not uniform across cells.** Most p50 cells span under 15% of
their median across the five repeats. Six of the 36 reach more: `mongo-c2b` 29%
at N=20 and N=50 and 15% at N=10, `mongo-c1` 24% at N=10, and `mongo-c0` 17% at
N=50 and 16% at N=1. Deltas of a few percent against a spread that
wide are not separable; the claims above rest on sign consistency across all six
concurrency levels, not on any single cell.

**A full sweep is discarded per arm.** The first sweep after a container start
is not steady state: repeated runs of the same configuration differed by a
factor of 2.3 in throughput between run 1 and run 2, then agreed within 1.3%.
Without this protocol the deltas would measure JVM warmth at several times the
magnitude of the real effect. Residual warm-up is still visible inside the
repeats — `mongo-c2b` p50 at N=1 is highest in the first of the five
(5.21, 4.87, 5.01, 4.78, 4.92 ms) — so the reported median may sit slightly above
the arm's steady state at the lightest level.

**Pre-image accumulation across repeats was checked, and does not bite.**
Nothing is restored between repeats and retention is 3,600 s, so each repeat on
`mongo-c2b` runs against a pre-image collection that also holds the sweeps
before it, the discarded warm-up sweep included (7,200 documents before the
first measured repeat, rising to 36,000 before the fifth). The per-repeat
series does not degrade with that growth — N=50 throughput scatters between
2,335 and 3,500 ops/s without a trend — so the min-max range is genuine
run-to-run dispersion rather than a drift range, and `bytes_per_write` is
identical across all five.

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
this workload (p50 3.36 ms vs 4.78 ms at N=1) but the runtimes, schemas and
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

Measured at two adapter commits, because the two backends were run at different
times. The PostgreSQL arms (2026-08-11) ran at `2ea1fcf`, which predates the
identity index and the event-content fixes. The MongoDB arms (2026-09-09) ran at
`117a1c7`; the result files do not record the image, and the commit is inferred
from the history, which has no commit on any ref between 2026-09-06 and
2026-09-10. Both sets of figures still hold for what this evaluation measures:
client-observed REST latency, where adapter-internal work reaches the client only
through CPU or storage contention on the shared Docker VM, small against the
request pipeline the harness drives. The MongoDB arms (C0 / C1 / C2a / C2b) are
untouched by PostgreSQL-path-only changes; the PostgreSQL arms (C0 / C2) sit on
the logical-decoding cost, which lives on the client path regardless of how the
adapter resolves identity or takes changed values from the log. The run constants
name the commits measured, not the current one, so the software under test stays
identifiable.

## MongoDB / BaSyx Java

### Latency and throughput

Cells are the **median of 5 repeats** of the same arm, with the min–max range in brackets (k = 5). Each arm's repeats run back to back on the same warm process, after the discarded warm-up sweep, so the spread is run-to-run variance and not warm-up.

| Config | N | k | p50 (ms) | p95 (ms) | p99 (ms) | Throughput (ops/s) | Errors |
|---|---:|---:|---:|---:|---:|---:|---:|
| mongo-c0 | 1 | 5 | 4.78 [4.65–5.40] | 9.76 [8.94–10.25] | 12.23 [11.40–12.51] | 193.5 [172.3–199.8] | 0 |
| mongo-c0 | 2 | 5 | 5.21 [5.14–5.50] | 9.54 [8.10–10.11] | 12.14 [9.89–12.76] | 363.5 [354.9–371.2] | 0 |
| mongo-c0 | 5 | 5 | 6.65 [6.45–6.81] | 10.76 [9.32–11.95] | 12.65 [11.38–14.43] | 733.4 [715.7–765.1] | 0 |
| mongo-c0 | 10 | 5 | 8.05 [7.68–8.16] | 13.07 [10.21–13.32] | 14.52 [11.54–17.24] | 1215.4 [1161.9–1289.0] | 0 |
| mongo-c0 | 20 | 5 | 8.83 [8.36–9.44] | 12.29 [11.96–13.15] | 14.92 [14.38–17.00] | 2174.9 [2037.6–2269.3] | 0 |
| mongo-c0 | 50 | 5 | 11.13 [10.66–12.59] | 23.96 [20.23–28.64] | 27.85 [24.21–31.39] | 3814.0 [3545.7–4008.1] | 0 |
| mongo-c1 | 1 | 5 | 6.05 [5.50–6.34] | 9.80 [9.33–10.02] | 12.80 [11.81–12.99] | 155.8 [150.3–170.8] | 0 |
| mongo-c1 | 2 | 5 | 5.92 [5.82–6.30] | 9.44 [8.36–10.01] | 11.84 [10.31–12.43] | 328.9 [306.1–331.6] | 0 |
| mongo-c1 | 5 | 5 | 7.87 [7.19–8.08] | 10.29 [9.67–15.08] | 14.20 [12.07–20.46] | 627.6 [577.8–688.6] | 0 |
| mongo-c1 | 10 | 5 | 8.42 [8.09–10.12] | 12.56 [12.09–15.51] | 14.85 [13.95–19.74] | 1142.5 [949.4–1171.9] | 0 |
| mongo-c1 | 20 | 5 | 9.71 [9.30–10.33] | 13.82 [13.22–14.56] | 15.58 [14.52–18.40] | 2007.9 [1865.9–2010.7] | 0 |
| mongo-c1 | 50 | 5 | 14.49 [13.96–15.00] | 36.06 [30.07–54.02] | 39.60 [35.30–58.80] | 2794.9 [2452.1–2955.4] | 0 |
| mongo-c2a | 1 | 5 | 4.74 [4.64–4.85] | 7.89 [7.77–8.27] | 11.21 [10.02–12.10] | 197.1 [194.1–200.4] | 0 |
| mongo-c2a | 2 | 5 | 5.21 [5.18–5.66] | 8.33 [8.05–9.57] | 11.81 [9.61–13.13] | 368.6 [334.9–370.0] | 0 |
| mongo-c2a | 5 | 5 | 6.80 [6.75–6.91] | 9.65 [9.40–9.69] | 12.34 [11.58–13.42] | 721.8 [714.4–734.1] | 0 |
| mongo-c2a | 10 | 5 | 7.90 [7.85–8.13] | 11.45 [10.65–11.79] | 12.95 [12.45–15.07] | 1245.2 [1196.9–1262.0] | 0 |
| mongo-c2a | 20 | 5 | 9.02 [8.82–9.12] | 12.68 [11.38–12.94] | 14.08 [13.89–22.54] | 2112.4 [2085.0–2187.9] | 0 |
| mongo-c2a | 50 | 5 | 11.35 [10.59–12.03] | 19.56 [18.06–21.86] | 23.84 [21.24–30.10] | 3878.9 [3859.5–3997.6] | 0 |
| mongo-c2b | 1 | 5 | 4.92 [4.78–5.21] | 8.18 [7.75–9.91] | 10.31 [10.06–13.24] | 192.0 [176.6–197.1] | 0 |
| mongo-c2b | 2 | 5 | 5.50 [5.25–5.94] | 9.02 [8.13–9.37] | 10.89 [10.64–13.09] | 346.4 [323.3–367.3] | 0 |
| mongo-c2b | 5 | 5 | 7.28 [7.14–7.90] | 10.70 [10.65–12.32] | 12.92 [12.50–15.03] | 669.3 [620.4–681.7] | 0 |
| mongo-c2b | 10 | 5 | 8.58 [8.09–9.40] | 12.28 [12.17–13.97] | 16.01 [14.25–19.27] | 1119.0 [1018.3–1182.0] | 0 |
| mongo-c2b | 20 | 5 | 9.48 [9.34–12.06] | 13.87 [12.45–17.65] | 17.88 [14.11–18.85] | 2010.6 [1597.3–2068.2] | 0 |
| mongo-c2b | 50 | 5 | 13.69 [11.98–16.01] | 30.17 [22.47–65.71] | 45.31 [29.46–72.52] | 3250.9 [2335.2–3500.0] | 0 |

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
| 1 | +1.28 | +26.7 | +0.05 | +0.5 | +0.57 | +4.7 | -19.5 |
| 2 | +0.70 | +13.5 | -0.10 | -1.0 | -0.30 | -2.5 | -9.5 |
| 5 | +1.22 | +18.4 | -0.47 | -4.4 | +1.55 | +12.2 | -14.4 |
| 10 | +0.37 | +4.6 | -0.51 | -3.9 | +0.33 | +2.3 | -6.0 |
| 20 | +0.89 | +10.0 | +1.53 | +12.4 | +0.67 | +4.5 | -7.7 |
| 50 | +3.36 | +30.2 | +12.09 | +50.5 | +11.74 | +42.2 | -26.7 |

**C2a-C0** — cost of merely having a change-stream reader attached (`mongo-c2a` minus `mongo-c0`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | -0.03 | -0.7 | -1.87 | -19.1 | -1.01 | -8.3 | +1.9 |
| 2 | -0.00 | -0.1 | -1.21 | -12.7 | -0.33 | -2.7 | +1.4 |
| 5 | +0.16 | +2.4 | -1.11 | -10.3 | -0.31 | -2.5 | -1.6 |
| 10 | -0.15 | -1.8 | -1.62 | -12.4 | -1.57 | -10.8 | +2.5 |
| 20 | +0.20 | +2.2 | +0.39 | +3.1 | -0.84 | -5.6 | -2.9 |
| 50 | +0.22 | +1.9 | -4.40 | -18.4 | -4.01 | -14.4 | +1.7 |

**C2b-C2a** — price of element granularity, i.e. pre-image amplification (`mongo-c2b` minus `mongo-c2a`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | +0.18 | +3.7 | +0.29 | +3.6 | -0.91 | -8.1 | -2.6 |
| 2 | +0.29 | +5.6 | +0.70 | +8.3 | -0.92 | -7.8 | -6.0 |
| 5 | +0.48 | +7.1 | +1.05 | +10.9 | +0.58 | +4.7 | -7.3 |
| 10 | +0.68 | +8.6 | +0.83 | +7.2 | +3.06 | +23.6 | -10.1 |
| 20 | +0.45 | +5.0 | +1.19 | +9.4 | +3.80 | +27.0 | -4.8 |
| 50 | +2.34 | +20.6 | +10.61 | +54.2 | +21.46 | +90.0 | -16.2 |

**C2a-C1** — out-of-band vs. in-band publishing, isolated from the pre-image feature (`mongo-c2a` minus `mongo-c1`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | -1.31 | -21.6 | -1.91 | -19.5 | -1.59 | -12.4 | +26.5 |
| 2 | -0.71 | -12.0 | -1.12 | -11.8 | -0.03 | -0.3 | +12.1 |
| 5 | -1.06 | -13.5 | -0.64 | -6.2 | -1.86 | -13.1 | +15.0 |
| 10 | -0.52 | -6.2 | -1.11 | -8.8 | -1.90 | -12.8 | +9.0 |
| 20 | -0.69 | -7.1 | -1.14 | -8.2 | -1.51 | -9.7 | +5.2 |
| 50 | -3.15 | -21.7 | -16.49 | -45.7 | -15.75 | -39.8 | +38.8 |

**C2b-C1** — the same comparison with element granularity switched on — carries both effects at once (`mongo-c2b` minus `mongo-c1`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | -1.13 | -18.7 | -1.62 | -16.6 | -2.49 | -19.5 | +23.2 |
| 2 | -0.42 | -7.0 | -0.42 | -4.5 | -0.96 | -8.1 | +5.3 |
| 5 | -0.58 | -7.4 | +0.41 | +4.0 | -1.28 | -9.0 | +6.6 |
| 10 | +0.16 | +1.9 | -0.28 | -2.2 | +1.16 | +7.8 | -2.1 |
| 20 | -0.24 | -2.4 | +0.05 | +0.4 | +2.30 | +14.7 | +0.1 |
| 50 | -0.80 | -5.5 | -5.88 | -16.3 | +5.71 | +14.4 | +16.3 |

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

