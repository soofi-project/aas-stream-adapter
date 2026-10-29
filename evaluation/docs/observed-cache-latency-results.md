# Observed-state cache latency

**Generated — do not hand-edit.** Rendered by `matrix.RenderObservedCacheLatencyAggregateReport` via `TestRenderObservedCacheLatencyReport_Aggregated`.

## Run constants

| Constant | Value |
|---|---|
| Ops per arm | mongo 200, postgres 100 |
| Warmup ops (discarded) | mongo 20, postgres 40 |
| Repeats | 5 |
| Dataset | single seeded submodel, Prop1 (xs:string), BEE_EXACT (relExact, cache never read) + BEE_ANCESTOR (whole-submodel, relChangeBelow, reads cache.Get() + freshness barrier), both under EVENT_PERSPECTIVE=observable |
| Adapter/bridge commit | dc3df9e |

## mongo

| Backend | Cache | Arm | N | p50 (us) | p95 (us) | p99 (us) | mean (us) |
|---|---|---|---:|---:|---:|---:|---:|
| mongo | off | ancestor | 1000 | 9668.5 (9054.3–9926.5) | 12761.5 (12424.6–13267.8) | 15891.7 (15234.0–17268.4) | 10073.3 (9617.9–10392.5) |
| mongo | off | exact | 1000 | 10378.7 (9456.6–10417.4) | 13550.3 (13008.7–13615.8) | 16636.6 (15709.0–17789.8) | 10725.7 (10063.9–10883.4) |
| mongo | on | ancestor | 1000 | 9739.0 (8955.5–9824.0) | 13042.2 (11856.1–13982.9) | 15841.4 (14427.3–24548.8) | 10145.5 (9367.8–10417.2) |
| mongo | on | exact | 1000 | 10302.9 (9501.0–10491.8) | 13719.8 (12801.5–14703.0) | 16922.4 (14951.3–25086.2) | 10857.5 (9972.4–11008.1) |

### Paired delta (ancestor − exact, same write)

| Backend | Cache | N | mean delta (us) |
|---|---|---:|---:|
| mongo | off | 1000 | -641.3 (-737.6–-445.9) |
| mongo | on | 1000 | -596.3 (-761.2–-513.2) |

## postgres

| Backend | Cache | Arm | N | p50 (us) | p95 (us) | p99 (us) | mean (us) |
|---|---|---|---:|---:|---:|---:|---:|
| postgres | off | ancestor | 500 | 7612.4 (7389.8–8266.0) | 9010.1 (8849.3–10032.9) | 9521.3 (9117.9–10732.0) | 7545.6 (7357.9–8161.2) |
| postgres | off | exact | 500 | 8083.0 (7900.9–8931.8) | 9443.0 (9303.3–10830.9) | 10535.4 (9613.0–11768.9) | 8006.8 (7830.4–8903.4) |
| postgres | on | ancestor | 500 | 9880.2 (9784.2–10117.9) | 13066.6 (12512.6–13423.4) | 13909.7 (13229.9–16616.9) | 10320.1 (10092.2–10916.1) |
| postgres | on | exact | 500 | 10422.8 (10320.6–10836.1) | 13773.7 (12921.4–13909.7) | 14343.1 (13749.1–17137.9) | 11104.5 (10624.2–11484.8) |

### Paired delta (ancestor − exact, same write)

| Backend | Cache | N | mean delta (us) |
|---|---|---:|---:|
| postgres | off | 500 | -473.0 (-742.2–-444.5) |
| postgres | on | 500 | -568.8 (-949.9–-532.0) |

## Notes

Per repeat and arm: 200 ops with a 20-op warmup on MongoDB, 100 ops (pooled) with a 40-op warmup on PostgreSQL; warmup is discarded. 5 independent repeats per backend via separate go test invocations (-count=1 to defeat test-result caching). Mongo (BaSyx Java, eclipsebasyx/aas-environment:2.0.0-milestone-11): cache-on and cache-off run as two separate bridge processes, each against its own fresh MongoDB/Kafka/BaSyx infra. Postgres (BaSyx Go): cache-on/cache-off run as four sequential ABBA-ordered bridge restarts against one stack (replication-slot exclusivity), pooled per cache state before reporting, to cancel first-order drift within each repeat. No barrier_timeout or delete_barrier_timeout warnings were logged in any of the 10 invocations (5 Mongo, 5 Postgres).
