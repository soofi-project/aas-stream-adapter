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
| Adapter image commit | 70f19a1 (adapter source unchanged on this branch; images tagged fadef18 for the MongoDB arms and 888525c for the PostgreSQL arms were built from identical sources) |

## What the numbers say

**The hypothesis holds, and the effect is large.** The legacy in-band approach
(C1) makes the client wait for the broker publish; CDC does not. Reading the
`C2b-C1` table: the adapter is **12–39% faster on p50** across every
concurrency level and sustains **15–60% more throughput**. The gap widens with
load, which is what an in-band publish on the request path predicts.

**Merely observing costs nothing.** `C2a-C0` is within ±3% on p50 at every
level — attaching a change-stream reader is not measurable on the write path.
The same holds on PostgreSQL: `C2-C0` is within ±2% on p50, so `wal_level=logical`
plus an active replication slot plus the adapter is likewise free to the client.

**Pre-images are free in latency and expensive in bytes.** `C2b-C2a` shows no
latency penalty (p50 within ±8%, sign inconsistent — noise, not signal). The
cost is entirely storage: C2b wrote **exactly one pre-image per write**, 7,200
inserts for 7,200 writes, **149.3 MB — 20,735 bytes per write**. That is the
figure paper §6.2 currently leaves unquantified. It is ~2.4× the 8.8 kB
serialised submodel, which is consistent with BaSyx's MongoDB serialisation
carrying `_class` metadata on every nesting level.

## Reading these numbers responsibly

**One run per arm.** p50 and sustained throughput are stable across repeated
runs (±1.3%, measured); **p95/p99 are not**. Several tail deltas in the tables
are run-to-run noise rather than effects — the clearest case is N=10, where
mongo-C0's baseline cell happened to carry a tail spike (p95 21.1 ms against
~10 ms at its neighbouring levels), which inverts the sign of Δp95/Δp99 for
both `C1-C0` and `C2a-C0` at that one level. Quote p50 and throughput; treat
individual tail cells as indicative.

**A full sweep is discarded per arm.** The first sweep after a container start
is not steady state: repeated runs of the same configuration differed by a
factor of 2.3 in throughput between run 1 and run 2, then agreed within 1.3%.
Without this protocol the deltas would have measured JVM warmth at several
times the magnitude of the real effect.

**Amplification denominators include the warmup ops.** The probe samples the
database before the first warmup op and after the last measured one, so
`write_ops` is 7,200 (6 cells x (1,000 measured + 200 warmup)), not 6,000.
`inserts_per_sec` still divides by the measured phase's wall clock only and is
indicative; `bytes_per_write` is the figure to quote.

**The PostgreSQL WAL figures do not resolve the effect.** C2 shows *fewer* WAL
bytes per write than C0 (649 vs 871), which is not a real result: WAL bytes are
an absolute LSN difference over the sweep window and therefore include
checkpoints, autovacuum and other background work. The measurement is too
coarse to isolate the decoding cost at this write volume. The latency answer
(`C2-C0` within ±2%) does not depend on it.

**The working set is supplied, not discovered.** BaSyx Java cannot serve
`GET /submodels` over 240,000 submodels at all. Verified against the source:
`CrudSubmodelRepository.getAllSubmodels(PaginationInfo)` calls `findAll()` and
materialises the result twice — into a `List` and again into a sorted
`TreeMap` — before `PaginationSupport` applies the limit in memory, so even
`limit=1` pins the heap and never returns. That method sits in the
backend-agnostic layer rather than in the MongoDB backend, and the
`semanticId`-filtered overload does push `$match`/`$sort`/`$limit` down to the
database — so the optimised path is the one that already filters, and the
unoptimised one is the one that returns everything. Addressing a submodel by id
is unaffected (146 ms), so the write path is measurable; only discovery is not.
The targets are therefore handed to the harness as a file.

**Cross-backend numbers are observations, not one of the four deltas.** The
arms are comparable within a backend, not across: BaSyx Go on PostgreSQL is
faster on this workload (p50 3.38 ms vs 5.06 ms at N=1) but the runtimes,
schemas and storage engines all differ at once. Two asymmetries worth
recording: the same dataset is 240,000 MongoDB documents but **14,640,000
PostgreSQL `submodel_element` rows** (61 rows per submodel), and seeding it
took 32m42s on PostgreSQL against 19m01s on MongoDB.

**No C1 for PostgreSQL.** BaSyx Go ships no event mechanism to compare
against, which is itself a finding rather than a gap in this run.

## MongoDB / BaSyx Java

### Latency and throughput

Each arm was measured once (k = 1), so these cells carry no dispersion: single-run tails are not separable from run-to-run noise.

| Config | N | k | p50 (ms) | p95 (ms) | p99 (ms) | Throughput (ops/s) | Errors |
|---|---:|---:|---:|---:|---:|---:|---:|
| mongo-c0 | 1 | 1 | 5.06 | 8.55 | 11.24 | 187.4 | 0 |
| mongo-c0 | 2 | 1 | 5.25 | 7.86 | 9.75 | 375.2 | 0 |
| mongo-c0 | 5 | 1 | 6.44 | 8.36 | 12.01 | 770.5 | 0 |
| mongo-c0 | 10 | 1 | 7.78 | 21.09 | 26.25 | 1104.8 | 0 |
| mongo-c0 | 20 | 1 | 8.43 | 10.78 | 12.63 | 2355.3 | 0 |
| mongo-c0 | 50 | 1 | 10.70 | 23.15 | 25.61 | 3869.6 | 0 |
| mongo-c1 | 1 | 1 | 6.35 | 10.19 | 12.70 | 149.6 | 0 |
| mongo-c1 | 2 | 1 | 6.33 | 9.53 | 12.30 | 304.4 | 0 |
| mongo-c1 | 5 | 1 | 8.05 | 10.59 | 14.59 | 613.4 | 0 |
| mongo-c1 | 10 | 1 | 8.49 | 10.70 | 13.01 | 1158.3 | 0 |
| mongo-c1 | 20 | 1 | 10.65 | 14.21 | 15.60 | 1837.6 | 0 |
| mongo-c1 | 50 | 1 | 16.76 | 34.77 | 40.38 | 2497.4 | 0 |
| mongo-c2a | 1 | 1 | 5.10 | 8.72 | 10.63 | 186.2 | 0 |
| mongo-c2a | 2 | 1 | 5.33 | 7.98 | 10.57 | 365.4 | 0 |
| mongo-c2a | 5 | 1 | 6.54 | 8.36 | 9.96 | 752.4 | 0 |
| mongo-c2a | 10 | 1 | 7.79 | 9.83 | 12.40 | 1288.8 | 0 |
| mongo-c2a | 20 | 1 | 8.59 | 10.11 | 15.68 | 2267.4 | 0 |
| mongo-c2a | 50 | 1 | 10.99 | 20.85 | 24.26 | 3857.9 | 0 |
| mongo-c2b | 1 | 1 | 5.05 | 7.95 | 10.21 | 189.4 | 0 |
| mongo-c2b | 2 | 1 | 5.31 | 7.62 | 9.17 | 368.6 | 0 |
| mongo-c2b | 5 | 1 | 6.58 | 8.44 | 11.54 | 750.2 | 0 |
| mongo-c2b | 10 | 1 | 7.44 | 10.27 | 13.68 | 1333.5 | 0 |
| mongo-c2b | 20 | 1 | 8.26 | 10.44 | 11.54 | 2342.3 | 0 |
| mongo-c2b | 50 | 1 | 10.16 | 29.65 | 33.87 | 4004.8 | 0 |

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
| 1 | +1.28 | +25.4 | +1.64 | +19.1 | +1.46 | +13.0 | -20.1 |
| 2 | +1.08 | +20.6 | +1.67 | +21.3 | +2.55 | +26.2 | -18.9 |
| 5 | +1.61 | +25.0 | +2.23 | +26.7 | +2.58 | +21.5 | -20.4 |
| 10 | +0.70 | +9.0 | -10.39 | -49.3 | -13.25 | -50.5 | +4.8 |
| 20 | +2.22 | +26.3 | +3.43 | +31.9 | +2.97 | +23.5 | -22.0 |
| 50 | +6.05 | +56.6 | +11.62 | +50.2 | +14.78 | +57.7 | -35.5 |

**C2a-C0** — cost of merely having a change-stream reader attached (`mongo-c2a` minus `mongo-c0`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | +0.04 | +0.8 | +0.17 | +2.0 | -0.61 | -5.4 | -0.6 |
| 2 | +0.08 | +1.4 | +0.12 | +1.5 | +0.82 | +8.4 | -2.6 |
| 5 | +0.10 | +1.6 | +0.01 | +0.1 | -2.05 | -17.1 | -2.4 |
| 10 | +0.01 | +0.1 | -11.26 | -53.4 | -13.85 | -52.8 | +16.7 |
| 20 | +0.16 | +1.9 | -0.67 | -6.2 | +3.05 | +24.1 | -3.7 |
| 50 | +0.29 | +2.7 | -2.30 | -9.9 | -1.35 | -5.3 | -0.3 |

**C2b-C2a** — price of element granularity, i.e. pre-image amplification (`mongo-c2b` minus `mongo-c2a`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | -0.05 | -1.1 | -0.77 | -8.8 | -0.42 | -4.0 | +1.7 |
| 2 | -0.01 | -0.3 | -0.36 | -4.5 | -1.40 | -13.3 | +0.9 |
| 5 | +0.04 | +0.7 | +0.07 | +0.9 | +1.58 | +15.9 | -0.3 |
| 10 | -0.36 | -4.6 | +0.44 | +4.5 | +1.28 | +10.3 | +3.5 |
| 20 | -0.33 | -3.8 | +0.33 | +3.3 | -4.14 | -26.4 | +3.3 |
| 50 | -0.83 | -7.6 | +8.80 | +42.2 | +9.61 | +39.6 | +3.8 |

**C2b-C1** — the headline comparison (`mongo-c2b` minus `mongo-c1`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | -1.30 | -20.4 | -2.24 | -22.0 | -2.49 | -19.6 | +26.6 |
| 2 | -1.02 | -16.1 | -1.91 | -20.1 | -3.13 | -25.5 | +21.1 |
| 5 | -1.46 | -18.2 | -2.15 | -20.3 | -3.05 | -20.9 | +22.3 |
| 10 | -1.05 | -12.4 | -0.43 | -4.0 | +0.67 | +5.2 | +15.1 |
| 20 | -2.39 | -22.5 | -3.77 | -26.6 | -4.06 | -26.0 | +27.5 |
| 50 | -6.60 | -39.4 | -5.12 | -14.7 | -6.52 | -16.1 | +60.4 |

## PostgreSQL / BaSyx Go

### Latency and throughput

Each arm was measured once (k = 1), so these cells carry no dispersion: single-run tails are not separable from run-to-run noise.

| Config | N | k | p50 (ms) | p95 (ms) | p99 (ms) | Throughput (ops/s) | Errors |
|---|---:|---:|---:|---:|---:|---:|---:|
| postgres-c0 | 1 | 1 | 3.38 | 4.73 | 5.90 | 283.0 | 0 |
| postgres-c0 | 2 | 1 | 3.80 | 5.17 | 5.76 | 530.3 | 0 |
| postgres-c0 | 5 | 1 | 4.25 | 5.75 | 6.26 | 1169.6 | 0 |
| postgres-c0 | 10 | 1 | 4.81 | 7.02 | 8.52 | 2025.4 | 0 |
| postgres-c0 | 20 | 1 | 5.69 | 7.88 | 9.64 | 3471.7 | 0 |
| postgres-c0 | 50 | 1 | 8.56 | 51.48 | 55.34 | 3636.9 | 0 |
| postgres-c2 | 1 | 1 | 3.35 | 4.96 | 6.70 | 280.1 | 0 |
| postgres-c2 | 2 | 1 | 3.87 | 5.13 | 6.19 | 520.6 | 0 |
| postgres-c2 | 5 | 1 | 4.28 | 5.85 | 6.89 | 1126.7 | 0 |
| postgres-c2 | 10 | 1 | 4.80 | 6.63 | 7.37 | 2028.2 | 0 |
| postgres-c2 | 20 | 1 | 5.72 | 7.94 | 10.56 | 3386.4 | 0 |
| postgres-c2 | 50 | 1 | 8.67 | 49.62 | 55.00 | 3397.9 | 0 |

### DB-side amplification

These counters are a whole-run delta carried over from **one repeat per arm**, not aggregated across repeats: summing deltas from separate sweeps would state a total no single run measured. Unlike the latency cells above they therefore carry no dispersion, and which repeat they come from is unspecified.

| Config | Write ops | Counter | Value |
|---|---:|---|---:|
| postgres-c0 | 7200 | WAL bytes | 6274200 |
| postgres-c0 | 7200 | WAL bytes per write | 871.4 |
| postgres-c0 | 7200 | slot present | false |
| postgres-c0 | 7200 | slot lag bytes (after) | 0 |
| postgres-c2 | 7200 | WAL bytes | 4675136 |
| postgres-c2 | 7200 | WAL bytes per write | 649.3 |
| postgres-c2 | 7200 | slot present | true |
| postgres-c2 | 7200 | slot lag bytes (after) | 8810928 |

### Deltas

Every delta is a difference of the **per-cell medians** above, not of single runs. Read it against the min–max ranges in the latency table: a delta smaller than the overlap of the two arms' ranges is not an effect.

**C2-C0** — cost of logical decoding plus the adapter (`postgres-c2` minus `postgres-c0`; negative means faster)

| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | -0.03 | -0.9 | +0.24 | +5.0 | +0.80 | +13.5 | -1.0 |
| 2 | +0.07 | +1.8 | -0.04 | -0.8 | +0.43 | +7.5 | -1.8 |
| 5 | +0.03 | +0.6 | +0.10 | +1.8 | +0.63 | +10.1 | -3.7 |
| 10 | -0.01 | -0.2 | -0.39 | -5.6 | -1.15 | -13.5 | +0.1 |
| 20 | +0.03 | +0.5 | +0.06 | +0.8 | +0.92 | +9.6 | -2.5 |
| 50 | +0.12 | +1.4 | -1.87 | -3.6 | -0.34 | -0.6 | -6.6 |

