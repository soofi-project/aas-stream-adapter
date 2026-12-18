# Dual-write vs. CDC: event ordering

BaSyx Java's Kafka/MQTT repository features publish inside the request path: they write the element, read it back, and publish what the read returned, with no transaction spanning the two. The adapter publishes from the database log — the MongoDB change stream, whose delivery order is the oplog order, or the PostgreSQL write-ahead log, delivered in commit order. Both run at the same time against the same load, on separate topics of the same broker, scored against the same ground truth — so run-to-run variance cannot account for a difference between them.

**PostgreSQL runs have one arm, not two.** BaSyx Go ships no in-request publisher to compare against, which is the same reason the write-path evaluation has no C1 there. Such a run measures the adapter against the ground truth alone.

Several defect classes, not one. The re-read means a value that lost the race is never published while the winner's is published twice, so the damage is loss and duplication as well as reordering — and an event can also arrive intact but at the wrong address.

| Defect | Definition |
|---|---|
| Inversion | broker order contradicts commit order, over pairs present in both |
| Lost | a committed value that no event ever carried |
| Stale | a value published more often than it was committed |
| Misaddressed | an event delivering a committed value under a different idShort path than the one that commit wrote to |
| Unexpected | an event carrying a value that was never committed — a leaking measurement, not a publisher defect |

`Misaddressed` is counted against `Checked`, and `Unverifiable` is neither. An arm whose payload format carries no address — BaSyx over MQTT publishes the bare element and puts the address in the topic — has every matched event counted as unverifiable, and its zero in the `Misaddr.` column means *not measured*, not *none found*.

Where a cell shows fewer **events** than **commits** on an MQTT run, BaSyx failed to send some publishes after their writes had committed: its MQTT client rejects a publish while its window of QoS 1 publishes in flight is full, and BaSyx only logs the failure. That is a second dual-write loss, at publish time rather than at the re-read. `Rejected` counts the failures BaSyx logged in the cell, and `Events` + `Rejected` = `Commits` when nothing else dropped a message. Each rejected publish either raises `Lost` by one (it carried a value nothing else carried) or lowers `Stale` by one (it was the duplicate), and which of the two is not recoverable — so the re-read loss in such a cell is bounded below by `Stale` and above by `Lost` rather than being a single number. Cells with `Events` = `Commits` are unaffected, as are all Kafka cells.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T13:05:56Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/37128 | 227 | 227 | 0/273 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/57630 | 160 | 160 | 0/340 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/23005 | 285 | 285 | 0/215 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/22578 | 287 | 287 | 0/213 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0042% | 1/23871 | 281 | 281 | 0/219 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/325 | 474 | 474 | 0/26 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0086% | 2/23220 | 284 | 284 | 0/216 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/45 | 490 | 490 | 0/10 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0494% | 12/24310 | 279 | 279 | 0/221 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/820 | 459 | 459 | 0/41 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.4 ms | 7.7 ms | 9.1 ms | 3.7 ms | 16.2 ms | 0 | 0 | 1.6 ms |
| 1 | adapter | 1000 | 1.7 ms | 2.9 ms | 3.4 ms | -1.1 ms | 15.6 ms | 1 | 0 | 1.6 ms |
| 1 | basyx | 500 | 5.9 ms | 6.2 ms | 6.4 ms | 4.2 ms | 22.2 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 500 | 1.4 ms | 2.5 ms | 2.9 ms | 0.1 ms | 4.4 ms | 0 | 0 | 1.5 ms |
| 2 | basyx | 273 | 5.3 ms | 5.8 ms | 6.0 ms | 3.4 ms | 8.3 ms | 0 | 227 | 1.8 ms |
| 2 | adapter | 340 | 1.3 ms | 2.6 ms | 3.0 ms | 0.0 ms | 3.4 ms | 0 | 160 | 1.8 ms |
| 5 | basyx | 215 | 3.9 ms | 5.5 ms | 5.8 ms | 0.9 ms | 6.7 ms | 0 | 285 | 2.2 ms |
| 5 | adapter | 213 | 1.8 ms | 5.2 ms | 5.6 ms | -0.4 ms | 5.8 ms | 5 | 287 | 2.2 ms |
| 10 | basyx | 219 | 1.9 ms | 5.3 ms | 7.5 ms | -1.7 ms | 13.9 ms | 22 | 281 | 2.7 ms |
| 10 | adapter | 26 | 11.4 ms | 94.6 ms | 111.5 ms | 0.6 ms | 111.5 ms | 0 | 474 | 2.7 ms |
| 20 | basyx | 216 | -4.6 ms | 3.6 ms | 16.0 ms | -16.2 ms | 21.2 ms | 176 | 284 | 8.4 ms |
| 20 | adapter | 10 | 5.0 ms | 114.0 ms | 114.0 ms | -0.1 ms | 114.0 ms | 1 | 490 | 8.4 ms |
| 50 | basyx | 221 | -13.6 ms | 12.4 ms | 16.9 ms | -43.6 ms | 17.5 ms | 174 | 279 | 19.5 ms |
| 50 | adapter | 41 | 55.9 ms | 188.3 ms | 254.0 ms | -5.2 ms | 254.0 ms | 5 | 459 | 19.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 1000 | 0.9 ms | 1.7 ms | 2.0 ms | 53.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.5 ms | 0.9 ms | 1.3 ms | 26.6% |
| store | 1000 | 0.3 ms | 0.7 ms | 1.0 ms | 18.5% |
| **pipeline** | 1000 | 1.7 ms | 2.9 ms | 3.5 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 1.9 ms | 62.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 21.5% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 14.9% |
| **pipeline** | 500 | 1.5 ms | 2.5 ms | 2.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.1 ms | 64.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.3% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 18.3% |
| store | 500 | 0.2 ms | 0.4 ms | 1.0 ms | 16.2% |
| **pipeline** | 500 | 1.4 ms | 2.3 ms | 2.8 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.4 ms | 69.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.3 ms | 0.5% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.0 ms | 15.9% |
| store | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 13.2% |
| **pipeline** | 500 | 1.4 ms | 2.7 ms | 3.5 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.8 ms — the decomposition accounts for about 75% of the measured latency; the remaining 0.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.2 ms | 71.5% |
| handoff | 500 | 0.0 ms | 0.1 ms | 0.5 ms | 0.9% |
| publish | 500 | 0.2 ms | 0.6 ms | 1.1 ms | 14.8% |
| store | 500 | 0.1 ms | 0.4 ms | 0.7 ms | 11.7% |
| **pipeline** | 500 | 1.2 ms | 2.6 ms | 3.3 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 11.4 ms — the decomposition accounts for about 11% of the measured latency; the remaining 10.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.9% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.3 ms | 67.2% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.7 ms | 1.6% |
| publish | 500 | 0.2 ms | 0.6 ms | 1.0 ms | 16.3% |
| store | 500 | 0.2 ms | 0.4 ms | 0.8 ms | 14.0% |
| **pipeline** | 500 | 1.2 ms | 2.5 ms | 3.3 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 5.0 ms — the decomposition accounts for about 24% of the measured latency; the remaining 3.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.1% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.2 ms | 68.4% |
| handoff | 500 | 0.0 ms | 0.3 ms | 1.1 ms | 1.8% |
| publish | 500 | 0.2 ms | 1.0 ms | 1.4 ms | 16.4% |
| store | 500 | 0.2 ms | 0.4 ms | 0.8 ms | 12.3% |
| **pipeline** | 500 | 1.3 ms | 2.9 ms | 3.7 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 55.9 ms — the decomposition accounts for about 2% of the measured latency; the remaining 54.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T13:08:18Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/32640 | 244 | 244 | 0/256 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/41041 | 213 | 213 | 0/287 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/24090 | 280 | 280 | 0/220 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/25651 | 273 | 273 | 0/227 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/25878 | 272 | 272 | 0/228 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/325 | 474 | 474 | 0/26 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/23005 | 285 | 285 | 0/215 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/351 | 473 | 473 | 0/27 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0106% | 2/18915 | 305 | 305 | 0/195 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/820 | 459 | 459 | 0/41 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.6 ms | 5.8 ms | 6.2 ms | 4.6 ms | 10.2 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 1000 | 1.4 ms | 2.6 ms | 2.9 ms | 0.6 ms | 10.1 ms | 0 | 0 | 1.5 ms |
| 1 | basyx | 500 | 5.6 ms | 5.7 ms | 5.9 ms | 4.4 ms | 14.6 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 500 | 1.3 ms | 2.4 ms | 2.6 ms | 0.8 ms | 6.7 ms | 0 | 0 | 1.5 ms |
| 2 | basyx | 256 | 5.1 ms | 5.3 ms | 5.6 ms | 3.7 ms | 10.6 ms | 0 | 244 | 1.8 ms |
| 2 | adapter | 287 | 1.0 ms | 2.1 ms | 2.8 ms | -0.2 ms | 3.6 ms | 1 | 213 | 1.8 ms |
| 5 | basyx | 220 | 3.5 ms | 4.5 ms | 5.1 ms | 1.0 ms | 5.1 ms | 0 | 280 | 2.2 ms |
| 5 | adapter | 227 | 1.5 ms | 4.1 ms | 4.8 ms | -0.7 ms | 4.9 ms | 9 | 273 | 2.2 ms |
| 10 | basyx | 228 | 1.8 ms | 4.8 ms | 5.8 ms | -2.2 ms | 10.5 ms | 17 | 272 | 2.7 ms |
| 10 | adapter | 26 | 21.6 ms | 120.4 ms | 135.1 ms | 1.5 ms | 135.1 ms | 0 | 474 | 2.7 ms |
| 20 | basyx | 215 | -24.5 ms | -3.1 ms | -1.2 ms | -40.1 ms | 2.0 ms | 213 | 285 | 29.7 ms |
| 20 | adapter | 27 | 82.8 ms | 215.3 ms | 238.6 ms | -5.2 ms | 238.6 ms | 6 | 473 | 29.7 ms |
| 50 | basyx | 195 | -73.5 ms | -7.4 ms | 2.5 ms | -109.6 ms | 2.9 ms | 191 | 305 | 82.0 ms |
| 50 | adapter | 41 | 49.5 ms | 204.4 ms | 234.6 ms | -35.2 ms | 234.6 ms | 11 | 459 | 82.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 1000 | 0.9 ms | 1.8 ms | 2.1 ms | 67.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 18.3% |
| store | 1000 | 0.2 ms | 0.2 ms | 0.3 ms | 12.4% |
| **pipeline** | 1000 | 1.4 ms | 2.4 ms | 2.7 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.4 ms — the decomposition accounts for about 100% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 1.9 ms | 67.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 18.2% |
| store | 500 | 0.2 ms | 0.2 ms | 0.3 ms | 12.6% |
| **pipeline** | 500 | 1.3 ms | 2.3 ms | 2.4 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.0 ms | 70.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.3% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 15.3% |
| store | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 12.7% |
| **pipeline** | 500 | 1.2 ms | 2.2 ms | 2.5 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.0 ms | 74.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 13.6% |
| store | 500 | 0.1 ms | 0.2 ms | 0.4 ms | 10.9% |
| **pipeline** | 500 | 1.2 ms | 2.2 ms | 2.5 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.5 ms — the decomposition accounts for about 79% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.1 ms | 72.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.4 ms | 0.7% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 13.8% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 11.8% |
| **pipeline** | 500 | 1.2 ms | 2.4 ms | 3.0 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 21.6 ms — the decomposition accounts for about 6% of the measured latency; the remaining 20.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.6 ms | 2.2 ms | 74.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.4 ms | 0.8% |
| publish | 500 | 0.1 ms | 0.4 ms | 1.1 ms | 13.2% |
| store | 500 | 0.1 ms | 0.3 ms | 0.7 ms | 10.8% |
| **pipeline** | 500 | 1.1 ms | 2.3 ms | 3.2 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 82.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 81.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.9% |
| reconstruct | 500 | 0.8 ms | 1.4 ms | 2.1 ms | 71.3% |
| handoff | 500 | 0.0 ms | 0.1 ms | 0.4 ms | 0.9% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.9 ms | 14.3% |
| store | 500 | 0.1 ms | 0.3 ms | 0.7 ms | 12.6% |
| **pipeline** | 500 | 1.2 ms | 2.3 ms | 3.1 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 49.5 ms — the decomposition accounts for about 2% of the measured latency; the remaining 48.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T13:10:38Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/34980 | 235 | 235 | 0/265 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/52326 | 176 | 176 | 0/324 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/24090 | 280 | 280 | 0/220 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/23220 | 284 | 284 | 0/216 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/27495 | 265 | 265 | 0/235 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/496 | 468 | 468 | 0/32 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0044% | 1/22791 | 286 | 286 | 0/214 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/190 | 480 | 480 | 0/20 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/22155 | 289 | 289 | 0/211 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/496 | 468 | 468 | 0/32 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.5 ms | 5.7 ms | 5.8 ms | 4.5 ms | 14.1 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 1000 | 1.3 ms | 2.3 ms | 2.6 ms | 0.4 ms | 3.5 ms | 0 | 0 | 1.5 ms |
| 1 | basyx | 500 | 5.5 ms | 5.7 ms | 5.9 ms | 4.3 ms | 24.9 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 500 | 1.3 ms | 2.5 ms | 2.9 ms | 0.9 ms | 15.7 ms | 0 | 0 | 1.5 ms |
| 2 | basyx | 265 | 5.0 ms | 5.4 ms | 5.8 ms | 3.3 ms | 6.5 ms | 0 | 235 | 1.8 ms |
| 2 | adapter | 324 | 1.2 ms | 2.9 ms | 3.2 ms | -0.4 ms | 3.4 ms | 1 | 176 | 1.8 ms |
| 5 | basyx | 220 | 3.4 ms | 4.5 ms | 5.1 ms | 1.1 ms | 6.2 ms | 0 | 280 | 2.1 ms |
| 5 | adapter | 216 | 1.8 ms | 5.0 ms | 5.8 ms | -0.9 ms | 6.1 ms | 13 | 284 | 2.1 ms |
| 10 | basyx | 235 | 1.7 ms | 4.3 ms | 5.4 ms | -1.8 ms | 5.5 ms | 30 | 265 | 2.8 ms |
| 10 | adapter | 32 | 34.7 ms | 193.7 ms | 203.0 ms | 1.2 ms | 203.0 ms | 0 | 468 | 2.8 ms |
| 20 | basyx | 214 | -26.4 ms | -4.6 ms | -1.2 ms | -40.0 ms | 1.5 ms | 212 | 286 | 29.5 ms |
| 20 | adapter | 20 | 24.3 ms | 180.8 ms | 182.8 ms | -10.1 ms | 182.8 ms | 4 | 480 | 29.5 ms |
| 50 | basyx | 211 | -77.2 ms | -16.8 ms | -2.9 ms | -117.1 ms | 2.0 ms | 210 | 289 | 79.9 ms |
| 50 | adapter | 32 | 92.3 ms | 218.6 ms | 218.7 ms | -35.9 ms | 218.7 ms | 8 | 468 | 79.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 1000 | 0.9 ms | 1.8 ms | 2.0 ms | 68.9% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.2 ms | 0.3 ms | 0.5 ms | 17.4% |
| store | 1000 | 0.2 ms | 0.2 ms | 0.3 ms | 12.4% |
| **pipeline** | 1000 | 1.3 ms | 2.3 ms | 2.6 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.1 ms | 68.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 17.9% |
| store | 500 | 0.2 ms | 0.2 ms | 0.3 ms | 12.4% |
| **pipeline** | 500 | 1.4 ms | 2.4 ms | 2.8 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.2 ms | 70.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 15.3% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 12.8% |
| **pipeline** | 500 | 1.3 ms | 2.4 ms | 2.8 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 1.0 ms | 2.0 ms | 2.4 ms | 73.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 13.8% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 11.1% |
| **pipeline** | 500 | 1.3 ms | 2.6 ms | 3.0 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.8 ms — the decomposition accounts for about 74% of the measured latency; the remaining 0.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.4 ms | 72.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.4 ms | 0.8% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.1 ms | 14.5% |
| store | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 11.3% |
| **pipeline** | 500 | 1.3 ms | 2.7 ms | 3.5 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 34.7 ms — the decomposition accounts for about 4% of the measured latency; the remaining 33.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.4 ms | 71.4% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.5 ms | 1.0% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.3 ms | 14.8% |
| store | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 11.7% |
| **pipeline** | 500 | 1.3 ms | 2.6 ms | 3.5 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 24.3 ms — the decomposition accounts for about 5% of the measured latency; the remaining 23.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.9 ms | 1.7 ms | 2.2 ms | 73.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.4 ms | 0.9% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.1 ms | 14.2% |
| store | 500 | 0.1 ms | 0.3 ms | 0.7 ms | 10.7% |
| **pipeline** | 500 | 1.2 ms | 2.6 ms | 3.5 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 92.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 91.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T13:12:58Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/37401 | 226 | 226 | 0/274 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/56280 | 164 | 164 | 0/336 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/23220 | 284 | 284 | 0/216 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/23436 | 283 | 283 | 0/217 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0040% | 1/24753 | 277 | 277 | 0/223 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/231 | 478 | 478 | 0/22 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0044% | 1/22578 | 287 | 287 | 0/213 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/105 | 485 | 485 | 0/15 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0100% | 2/20100 | 299 | 299 | 0/201 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/630 | 464 | 464 | 0/36 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.5 ms | 5.6 ms | 5.7 ms | -0.4 ms | 7.9 ms | 1 | 0 | 1.4 ms |
| 1 | adapter | 1000 | 1.3 ms | 2.3 ms | 2.5 ms | 0.9 ms | 3.2 ms | 0 | 0 | 1.4 ms |
| 1 | basyx | 500 | 5.5 ms | 5.6 ms | 5.7 ms | 5.1 ms | 8.7 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 500 | 1.3 ms | 2.4 ms | 2.6 ms | 0.9 ms | 3.1 ms | 0 | 0 | 1.5 ms |
| 2 | basyx | 274 | 4.9 ms | 5.4 ms | 5.6 ms | 3.4 ms | 6.7 ms | 0 | 226 | 1.7 ms |
| 2 | adapter | 336 | 1.2 ms | 2.5 ms | 3.2 ms | -0.1 ms | 4.1 ms | 1 | 164 | 1.7 ms |
| 5 | basyx | 216 | 3.5 ms | 4.6 ms | 7.0 ms | 1.2 ms | 23.0 ms | 0 | 284 | 2.1 ms |
| 5 | adapter | 217 | 1.8 ms | 4.6 ms | 5.9 ms | -0.9 ms | 22.5 ms | 12 | 283 | 2.1 ms |
| 10 | basyx | 223 | 1.5 ms | 4.5 ms | 5.7 ms | -1.7 ms | 7.6 ms | 34 | 277 | 3.0 ms |
| 10 | adapter | 22 | 8.3 ms | 155.0 ms | 169.8 ms | -2.0 ms | 169.8 ms | 1 | 478 | 3.0 ms |
| 20 | basyx | 213 | -29.9 ms | -5.4 ms | -1.6 ms | -41.2 ms | 1.7 ms | 212 | 287 | 34.1 ms |
| 20 | adapter | 15 | 9.2 ms | 130.7 ms | 130.7 ms | -14.5 ms | 130.7 ms | 4 | 485 | 34.1 ms |
| 50 | basyx | 201 | -82.2 ms | -9.3 ms | -4.5 ms | -104.4 ms | 4.4 ms | 200 | 299 | 87.4 ms |
| 50 | adapter | 36 | 105.7 ms | 221.9 ms | 234.5 ms | -50.7 ms | 234.5 ms | 6 | 464 | 87.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 1000 | 0.9 ms | 1.8 ms | 1.9 ms | 69.1% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 17.4% |
| store | 1000 | 0.2 ms | 0.2 ms | 0.3 ms | 12.2% |
| **pipeline** | 1000 | 1.3 ms | 2.3 ms | 2.4 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.0 ms | 69.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 17.0% |
| store | 500 | 0.2 ms | 0.2 ms | 0.3 ms | 12.3% |
| **pipeline** | 500 | 1.3 ms | 2.4 ms | 2.5 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.2 ms | 70.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 15.5% |
| store | 500 | 0.2 ms | 0.3 ms | 0.6 ms | 12.6% |
| **pipeline** | 500 | 1.3 ms | 2.3 ms | 2.8 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.3 ms | 72.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.9 ms | 14.7% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 11.6% |
| **pipeline** | 500 | 1.3 ms | 2.4 ms | 3.1 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.8 ms — the decomposition accounts for about 70% of the measured latency; the remaining 0.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.3 ms | 72.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.3 ms | 0.6% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.1 ms | 14.0% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 11.7% |
| **pipeline** | 500 | 1.2 ms | 2.5 ms | 3.4 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 8.3 ms — the decomposition accounts for about 15% of the measured latency; the remaining 7.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.2 ms | 70.3% |
| handoff | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 0.8% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.2 ms | 15.6% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 12.2% |
| **pipeline** | 500 | 1.2 ms | 2.5 ms | 3.3 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 9.2 ms — the decomposition accounts for about 13% of the measured latency; the remaining 8.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.6 ms | 2.1 ms | 73.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.4 ms | 0.8% |
| publish | 500 | 0.1 ms | 0.4 ms | 1.0 ms | 13.4% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 11.2% |
| **pipeline** | 500 | 1.2 ms | 2.4 ms | 3.5 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 105.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 104.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T13:15:17Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/35778 | 232 | 232 | 0/268 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/54615 | 169 | 169 | 0/331 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/25200 | 275 | 275 | 0/225 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/27028 | 267 | 267 | 0/233 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/23871 | 281 | 281 | 0/219 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/253 | 477 | 477 | 0/23 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/23220 | 284 | 284 | 0/216 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/210 | 479 | 479 | 0/21 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0047% | 1/21321 | 293 | 293 | 0/207 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/1176 | 451 | 451 | 0/49 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.5 ms | 5.6 ms | 5.7 ms | 3.7 ms | 10.2 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 1000 | 1.3 ms | 2.5 ms | 2.7 ms | 0.8 ms | 3.3 ms | 0 | 0 | 1.5 ms |
| 1 | basyx | 500 | 5.5 ms | 5.6 ms | 5.7 ms | 5.0 ms | 16.7 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 500 | 1.3 ms | 2.5 ms | 2.9 ms | 0.8 ms | 16.7 ms | 0 | 0 | 1.5 ms |
| 2 | basyx | 268 | 4.9 ms | 5.4 ms | 5.5 ms | 3.3 ms | 6.6 ms | 0 | 232 | 1.7 ms |
| 2 | adapter | 331 | 1.3 ms | 2.7 ms | 3.2 ms | 0.0 ms | 3.7 ms | 0 | 169 | 1.7 ms |
| 5 | basyx | 225 | 3.5 ms | 4.8 ms | 6.2 ms | 1.1 ms | 9.2 ms | 0 | 275 | 2.0 ms |
| 5 | adapter | 233 | 1.7 ms | 4.7 ms | 5.8 ms | -0.7 ms | 6.7 ms | 5 | 267 | 2.0 ms |
| 10 | basyx | 219 | 1.6 ms | 3.8 ms | 5.2 ms | -1.5 ms | 5.4 ms | 26 | 281 | 3.1 ms |
| 10 | adapter | 23 | 48.4 ms | 104.0 ms | 117.7 ms | -0.1 ms | 117.7 ms | 1 | 477 | 3.1 ms |
| 20 | basyx | 216 | -26.3 ms | -0.5 ms | 3.9 ms | -42.5 ms | 5.5 ms | 209 | 284 | 31.0 ms |
| 20 | adapter | 21 | 21.7 ms | 127.2 ms | 145.7 ms | -15.2 ms | 145.7 ms | 6 | 479 | 31.0 ms |
| 50 | basyx | 207 | -79.0 ms | -7.6 ms | 3.8 ms | -101.2 ms | 5.4 ms | 202 | 293 | 83.0 ms |
| 50 | adapter | 49 | 114.6 ms | 214.8 ms | 231.8 ms | -40.4 ms | 231.8 ms | 7 | 451 | 83.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 1000 | 0.9 ms | 1.9 ms | 2.0 ms | 71.2% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 16.1% |
| store | 1000 | 0.2 ms | 0.2 ms | 0.3 ms | 11.2% |
| **pipeline** | 1000 | 1.3 ms | 2.3 ms | 2.6 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.1 ms | 70.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 16.5% |
| store | 500 | 0.2 ms | 0.2 ms | 0.3 ms | 11.4% |
| **pipeline** | 500 | 1.3 ms | 2.5 ms | 2.9 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 1.0 ms | 1.9 ms | 2.2 ms | 72.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 15.2% |
| store | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 11.3% |
| **pipeline** | 500 | 1.3 ms | 2.5 ms | 2.9 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.2 ms | 73.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.8 ms | 14.2% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 11.1% |
| **pipeline** | 500 | 1.2 ms | 2.4 ms | 2.9 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.7 ms — the decomposition accounts for about 73% of the measured latency; the remaining 0.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.1 ms | 74.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.3 ms | 0.5% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.9 ms | 13.6% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 10.5% |
| **pipeline** | 500 | 1.2 ms | 2.4 ms | 3.0 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 48.4 ms — the decomposition accounts for about 2% of the measured latency; the remaining 47.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.9% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 1.9 ms | 74.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 0.4% |
| publish | 500 | 0.1 ms | 0.5 ms | 0.8 ms | 13.3% |
| store | 500 | 0.1 ms | 0.3 ms | 0.7 ms | 10.6% |
| **pipeline** | 500 | 1.1 ms | 2.2 ms | 3.0 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 21.7 ms — the decomposition accounts for about 5% of the measured latency; the remaining 20.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.0% |
| reconstruct | 500 | 0.8 ms | 1.5 ms | 2.0 ms | 73.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.4 ms | 0.7% |
| publish | 500 | 0.1 ms | 0.5 ms | 1.1 ms | 13.8% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 11.0% |
| **pipeline** | 500 | 1.1 ms | 2.2 ms | 3.1 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 114.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 113.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

