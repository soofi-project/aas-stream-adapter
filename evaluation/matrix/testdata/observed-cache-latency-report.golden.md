# Observed-state cache latency — mongo_cache_on

Measured 2026-01-02T03:04:05Z. 4 ops per arm (1 warmup, discarded).

## Arms

| Backend | Cache | Arm | N | p50 (us) | p95 (us) | p99 (us) | mean (us) |
|---|---|---|---|---|---|---|---|
| mongo | on | exact | 4 | 800.0 | 950.0 | 990.0 | 820.0 |
| mongo | on | ancestor | 4 | 1200.0 | 1500.0 | 1600.0 | 1250.0 |

## Paired delta (ancestor − exact, same write)

| Backend | Cache | N | mean delta (us) |
|---|---|---|---|
| mongo | on | 2 | 390.0 |
