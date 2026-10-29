# Observed-state cache latency

**Generated — do not hand-edit.** Rendered by `matrix.RenderObservedCacheLatencyAggregateReport` via `TestRenderObservedCacheLatencyReport_Aggregated`.

## Run constants

| Constant | Value |
|---|---|
| Ops per arm | mongo 200, postgres 200 |
| Warmup ops (discarded) | mongo 20, postgres 20 |
| Repeats | 3 |
| Dataset | single seeded submodel, Prop1 (xs:string), BEE_EXACT (relExact) + BEE_ANCESTOR (whole-submodel, relChangeBelow) |
| Adapter/bridge commit | deadbeef |

## mongo

| Backend | Cache | Arm | N | p50 (us) | p95 (us) | p99 (us) | mean (us) |
|---|---|---|---:|---:|---:|---:|---:|
| mongo | off | ancestor | 600 | 810.0 (805.0–815.0) | 1010.0 (1005.0–1015.0) | 1110.0 (1105.0–1115.0) | 830.0 (825.0–835.0) |
| mongo | off | exact | 600 | 790.0 (785.0–800.0) | 890.0 (885.0–900.0) | 940.0 (935.0–950.0) | 800.0 (795.0–810.0) |
| mongo | on | ancestor | 600 | 1200.0 (1150.0–1250.0) | 1400.0 (1350.0–1450.0) | 1500.0 (1450.0–1550.0) | 1220.0 (1170.0–1270.0) |
| mongo | on | exact | 600 | 800.0 (780.0–820.0) | 900.0 (880.0–920.0) | 950.0 (930.0–970.0) | 810.0 (790.0–830.0) |

### Paired delta (ancestor − exact, same write)

| Backend | Cache | N | mean delta (us) |
|---|---|---:|---:|
| mongo | off | 6 | 20.0 (15.0–20.0) |
| mongo | on | 6 | 400.0 (370.0–430.0) |

## postgres

| Backend | Cache | Arm | N | p50 (us) | p95 (us) | p99 (us) | mean (us) |
|---|---|---|---:|---:|---:|---:|---:|
| postgres | off | ancestor | 600 | 625.0 (618.0–630.0) | 825.0 (818.0–830.0) | 925.0 (918.0–930.0) | 645.0 (638.0–650.0) |
| postgres | off | exact | 600 | 610.0 (605.0–615.0) | 710.0 (705.0–715.0) | 760.0 (755.0–765.0) | 620.0 (615.0–625.0) |
| postgres | on | ancestor | 600 | 950.0 (930.0–980.0) | 1150.0 (1130.0–1180.0) | 1250.0 (1230.0–1280.0) | 970.0 (950.0–1000.0) |
| postgres | on | exact | 600 | 600.0 (590.0–620.0) | 700.0 (690.0–720.0) | 750.0 (740.0–770.0) | 610.0 (600.0–630.0) |

### Paired delta (ancestor − exact, same write)

| Backend | Cache | N | mean delta (us) |
|---|---|---:|---:|
| postgres | off | 6 | 15.0 (13.0–15.0) |
| postgres | on | 6 | 350.0 (340.0–360.0) |

