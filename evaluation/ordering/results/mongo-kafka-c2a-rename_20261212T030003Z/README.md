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

## mongo-kafka-c2a-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T03:00:03Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 501 | 500 | 0.0000% | 0/124750 | 1 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 501 | 501 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/31626 | 248 | 248 | 0/252 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/37950 | 224 | 224 | 0/276 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5565 | 394 | 394 | 0/106 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/20706 | 296 | 296 | 0/204 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5460 | 395 | 395 | 0/105 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/7381 | 378 | 378 | 0/122 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0180% | 1/5565 | 394 | 394 | 0/106 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/78 | 487 | 487 | 0/13 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0774% | 7/9045 | 365 | 365 | 0/135 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/66 | 488 | 488 | 0/12 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.9 ms | 10.4 ms | 13.5 ms | 0.5 ms | 17.1 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 1.9 ms | 4.7 ms | 8.6 ms | 0.0 ms | 10.6 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 6.5 ms | 10.1 ms | 11.6 ms | 1.7 ms | 15.2 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.7 ms | 6.1 ms | 7.6 ms | 0.0 ms | 10.3 ms | 0 | 0 | 3.8 ms |
| 2 | basyx | 252 | 6.3 ms | 7.1 ms | 12.6 ms | 1.6 ms | 13.4 ms | 0 | 248 | 4.5 ms |
| 2 | adapter | 276 | 1.8 ms | 6.0 ms | 76.4 ms | 0.5 ms | 102.6 ms | 0 | 224 | 4.5 ms |
| 5 | basyx | 106 | 3.6 ms | 5.5 ms | 6.4 ms | -18.4 ms | 7.5 ms | 6 | 394 | 6.1 ms |
| 5 | adapter | 204 | 1.8 ms | 4.3 ms | 7.1 ms | -20.4 ms | 10.7 ms | 10 | 296 | 6.1 ms |
| 10 | basyx | 105 | 0.0 ms | 4.9 ms | 11.6 ms | -4.9 ms | 13.7 ms | 49 | 395 | 7.3 ms |
| 10 | adapter | 122 | 2.6 ms | 6.2 ms | 8.5 ms | -0.6 ms | 17.8 ms | 2 | 378 | 7.3 ms |
| 20 | basyx | 106 | -4.4 ms | 2.9 ms | 7.4 ms | -20.8 ms | 16.2 ms | 88 | 394 | 10.7 ms |
| 20 | adapter | 13 | 5.8 ms | 65.9 ms | 65.9 ms | -7.6 ms | 65.9 ms | 2 | 487 | 10.7 ms |
| 50 | basyx | 135 | -17.9 ms | 31.6 ms | 36.0 ms | -29.9 ms | 40.9 ms | 123 | 365 | 23.1 ms |
| 50 | adapter | 12 | 7.2 ms | 186.4 ms | 186.4 ms | -5.4 ms | 186.4 ms | 3 | 488 | 23.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.5% |
| reconstruct | 1000 | 0.8 ms | 1.6 ms | 1.9 ms | 39.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.8 ms | 1.3 ms | 1.6 ms | 36.5% |
| store | 1000 | 0.5 ms | 0.8 ms | 1.2 ms | 22.6% |
| **pipeline** | 1000 | 2.2 ms | 3.2 ms | 4.0 ms | 100% |

Pipeline p50 2.2 ms of end-to-end p50 1.9 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.1 ms | 0.1 ms | 1.7% |
| reconstruct | 501 | 0.8 ms | 1.6 ms | 1.9 ms | 44.2% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 501 | 0.6 ms | 0.8 ms | 0.9 ms | 32.8% |
| store | 501 | 0.4 ms | 0.5 ms | 0.6 ms | 21.1% |
| **pipeline** | 501 | 1.9 ms | 2.8 ms | 3.1 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 1.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 1.9 ms | 43.2% |
| handoff | 500 | 0.0 ms | 0.7 ms | 0.9 ms | 9.5% |
| publish | 500 | 0.6 ms | 0.9 ms | 1.1 ms | 26.9% |
| store | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 19.0% |
| **pipeline** | 500 | 2.0 ms | 2.8 ms | 3.1 ms | 100% |

Pipeline p50 2.0 ms of end-to-end p50 1.8 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.0 ms | 46.5% |
| handoff | 500 | 0.0 ms | 0.7 ms | 1.1 ms | 7.0% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.0 ms | 24.5% |
| store | 500 | 0.4 ms | 0.6 ms | 1.0 ms | 20.8% |
| **pipeline** | 500 | 1.8 ms | 3.1 ms | 3.6 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 1.8 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.2 ms | 47.9% |
| handoff | 500 | 0.0 ms | 0.7 ms | 1.0 ms | 6.2% |
| publish | 500 | 0.5 ms | 1.0 ms | 1.3 ms | 24.1% |
| store | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 20.4% |
| **pipeline** | 500 | 2.0 ms | 3.3 ms | 3.8 ms | 100% |

Pipeline p50 2.0 ms of end-to-end p50 2.6 ms — the decomposition accounts for about 77% of the measured latency; the remaining 0.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.8 ms | 50.5% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.0 ms | 4.9% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.4 ms | 23.2% |
| store | 500 | 0.4 ms | 0.8 ms | 1.0 ms | 20.1% |
| **pipeline** | 500 | 2.0 ms | 3.6 ms | 4.6 ms | 100% |

Pipeline p50 2.0 ms of end-to-end p50 5.8 ms — the decomposition accounts for about 34% of the measured latency; the remaining 3.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.7 ms | 1.8 ms | 3.2 ms | 55.6% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.8 ms | 3.1% |
| publish | 500 | 0.3 ms | 0.9 ms | 1.9 ms | 21.5% |
| store | 500 | 0.2 ms | 0.8 ms | 1.2 ms | 18.7% |
| **pipeline** | 500 | 1.3 ms | 4.3 ms | 6.0 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 7.2 ms — the decomposition accounts for about 19% of the measured latency; the remaining 5.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T03:02:35Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 501 | 500 | 0.0000% | 0/124750 | 1 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 501 | 501 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/31375 | 249 | 249 | 0/251 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/35778 | 232 | 232 | 0/268 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5886 | 391 | 391 | 0/109 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/22155 | 289 | 289 | 0/211 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0125% | 1/8001 | 373 | 373 | 0/127 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/9316 | 363 | 363 | 0/137 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0346% | 2/5778 | 392 | 392 | 0/108 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/105 | 485 | 485 | 0/15 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1709% | 12/7021 | 381 | 381 | 0/119 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/6 | 496 | 496 | 0/4 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.2 ms | 8.5 ms | 11.8 ms | 0.0 ms | 14.2 ms | 0 | 0 | 4.0 ms |
| 1 | adapter | 1000 | 1.5 ms | 4.2 ms | 8.2 ms | 0.0 ms | 10.5 ms | 0 | 0 | 4.0 ms |
| 1 | basyx | 500 | 6.1 ms | 8.5 ms | 11.0 ms | 1.7 ms | 12.2 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.4 ms | 3.5 ms | 6.3 ms | 0.0 ms | 7.3 ms | 0 | 0 | 3.8 ms |
| 2 | basyx | 251 | 5.9 ms | 6.5 ms | 9.4 ms | 1.4 ms | 10.4 ms | 0 | 249 | 4.5 ms |
| 2 | adapter | 268 | 1.5 ms | 2.8 ms | 5.5 ms | 0.0 ms | 9.1 ms | 0 | 232 | 4.5 ms |
| 5 | basyx | 109 | 3.2 ms | 4.4 ms | 5.4 ms | -12.9 ms | 7.9 ms | 7 | 391 | 5.8 ms |
| 5 | adapter | 211 | 1.6 ms | 3.5 ms | 4.7 ms | -13.8 ms | 5.5 ms | 10 | 289 | 5.8 ms |
| 10 | basyx | 127 | 0.5 ms | 4.3 ms | 4.6 ms | -9.8 ms | 7.7 ms | 53 | 373 | 6.7 ms |
| 10 | adapter | 137 | 2.0 ms | 5.6 ms | 6.6 ms | -6.4 ms | 6.6 ms | 7 | 363 | 6.7 ms |
| 20 | basyx | 108 | -4.8 ms | 2.1 ms | 4.2 ms | -30.8 ms | 5.4 ms | 90 | 392 | 10.4 ms |
| 20 | adapter | 15 | 19.3 ms | 202.4 ms | 202.4 ms | -0.5 ms | 202.4 ms | 1 | 485 | 10.4 ms |
| 50 | basyx | 119 | -30.6 ms | -15.8 ms | 15.7 ms | -45.7 ms | 15.7 ms | 117 | 381 | 35.5 ms |
| 50 | adapter | 4 | -12.4 ms | 35.6 ms | 35.6 ms | -24.4 ms | 35.6 ms | 3 | 496 | 35.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.9% |
| reconstruct | 1000 | 0.8 ms | 1.7 ms | 1.9 ms | 51.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.8 ms | 27.3% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 19.0% |
| **pipeline** | 1000 | 1.6 ms | 2.6 ms | 2.8 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.0 ms | 0.1 ms | 1.9% |
| reconstruct | 501 | 0.8 ms | 1.6 ms | 1.9 ms | 51.6% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 501 | 0.4 ms | 0.6 ms | 0.8 ms | 27.4% |
| store | 501 | 0.3 ms | 0.4 ms | 0.5 ms | 18.8% |
| **pipeline** | 501 | 1.6 ms | 2.5 ms | 2.8 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 2.0 ms | 51.0% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.5 ms | 5.2% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 24.4% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 18.0% |
| **pipeline** | 500 | 1.6 ms | 2.5 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 1.9 ms | 52.2% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.7 ms | 4.1% |
| publish | 500 | 0.3 ms | 0.7 ms | 0.9 ms | 23.0% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 19.2% |
| **pipeline** | 500 | 1.6 ms | 2.7 ms | 3.1 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.1 ms | 50.1% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.9 ms | 5.2% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.1 ms | 23.5% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 19.9% |
| **pipeline** | 500 | 1.8 ms | 3.0 ms | 3.4 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 2.0 ms — the decomposition accounts for about 88% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 2.1 ms | 3.4 ms | 53.1% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.1 ms | 4.3% |
| publish | 500 | 0.3 ms | 1.0 ms | 1.6 ms | 22.5% |
| store | 500 | 0.3 ms | 0.7 ms | 1.0 ms | 18.8% |
| **pipeline** | 500 | 1.7 ms | 4.0 ms | 5.7 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 19.3 ms — the decomposition accounts for about 9% of the measured latency; the remaining 17.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 2.8 ms | 56.3% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.6 ms | 3.2% |
| publish | 500 | 0.3 ms | 0.9 ms | 2.4 ms | 21.2% |
| store | 500 | 0.2 ms | 0.6 ms | 1.3 ms | 18.3% |
| **pipeline** | 500 | 1.3 ms | 3.8 ms | 6.1 ms | 100% |

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T03:05:05Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 501 | 500 | 0.0000% | 0/124750 | 1 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 501 | 501 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/31626 | 248 | 248 | 0/252 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/36585 | 229 | 229 | 0/271 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8385 | 370 | 370 | 0/130 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/28441 | 261 | 261 | 0/239 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0125% | 1/8001 | 373 | 373 | 0/127 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/9591 | 361 | 361 | 0/139 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/3486 | 416 | 416 | 0/84 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/45 | 490 | 490 | 0/10 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1442% | 11/7626 | 376 | 376 | 0/124 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/45 | 490 | 490 | 0/10 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.1 ms | 7.3 ms | 10.7 ms | 0.0 ms | 13.1 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 1000 | 1.4 ms | 3.0 ms | 6.7 ms | 0.0 ms | 8.5 ms | 0 | 0 | 3.9 ms |
| 1 | basyx | 500 | 6.0 ms | 9.3 ms | 10.7 ms | 1.8 ms | 11.4 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.4 ms | 5.2 ms | 6.0 ms | 0.0 ms | 7.4 ms | 0 | 0 | 3.7 ms |
| 2 | basyx | 252 | 5.8 ms | 6.1 ms | 7.2 ms | 1.0 ms | 9.8 ms | 0 | 248 | 4.5 ms |
| 2 | adapter | 271 | 1.5 ms | 2.6 ms | 3.3 ms | 0.0 ms | 5.3 ms | 0 | 229 | 4.5 ms |
| 5 | basyx | 130 | 3.0 ms | 5.1 ms | 7.3 ms | -9.1 ms | 9.3 ms | 12 | 370 | 5.6 ms |
| 5 | adapter | 239 | 1.6 ms | 4.0 ms | 5.6 ms | -9.9 ms | 9.3 ms | 8 | 261 | 5.6 ms |
| 10 | basyx | 127 | 0.5 ms | 4.0 ms | 4.4 ms | -6.0 ms | 5.3 ms | 52 | 373 | 6.6 ms |
| 10 | adapter | 139 | 2.1 ms | 5.2 ms | 5.9 ms | -0.6 ms | 6.5 ms | 2 | 361 | 6.6 ms |
| 20 | basyx | 84 | -3.5 ms | 1.0 ms | 2.8 ms | -8.9 ms | 2.8 ms | 70 | 416 | 9.2 ms |
| 20 | adapter | 10 | 6.4 ms | 84.9 ms | 84.9 ms | -5.4 ms | 84.9 ms | 1 | 490 | 9.2 ms |
| 50 | basyx | 124 | -36.7 ms | -11.0 ms | -8.2 ms | -58.1 ms | -7.8 ms | 124 | 376 | 45.2 ms |
| 50 | adapter | 10 | 22.7 ms | 260.5 ms | 260.5 ms | -15.2 ms | 260.5 ms | 2 | 490 | 45.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.9% |
| reconstruct | 1000 | 0.8 ms | 1.7 ms | 1.9 ms | 52.6% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 26.2% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 19.1% |
| **pipeline** | 1000 | 1.5 ms | 2.6 ms | 2.7 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 501 | 0.8 ms | 1.6 ms | 1.9 ms | 52.5% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 501 | 0.4 ms | 0.6 ms | 0.7 ms | 26.6% |
| store | 501 | 0.3 ms | 0.4 ms | 0.6 ms | 18.9% |
| **pipeline** | 501 | 1.5 ms | 2.5 ms | 2.9 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.0 ms | 51.8% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.5 ms | 4.6% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.9 ms | 23.8% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 18.4% |
| **pipeline** | 500 | 1.6 ms | 2.5 ms | 2.8 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.0 ms | 52.7% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.6 ms | 3.5% |
| publish | 500 | 0.3 ms | 0.6 ms | 1.0 ms | 23.2% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 19.2% |
| **pipeline** | 500 | 1.6 ms | 2.7 ms | 3.2 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.2 ms | 53.2% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.6 ms | 3.4% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.0 ms | 22.7% |
| store | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 19.3% |
| **pipeline** | 500 | 1.7 ms | 2.9 ms | 3.2 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 2.1 ms — the decomposition accounts for about 78% of the measured latency; the remaining 0.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.2 ms | 54.6% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.9 ms | 3.4% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.3 ms | 22.0% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 18.8% |
| **pipeline** | 500 | 1.5 ms | 3.2 ms | 4.1 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 6.4 ms — the decomposition accounts for about 24% of the measured latency; the remaining 4.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.1% |
| reconstruct | 500 | 0.7 ms | 1.8 ms | 3.6 ms | 56.6% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.9 ms | 2.9% |
| publish | 500 | 0.3 ms | 1.1 ms | 2.1 ms | 21.4% |
| store | 500 | 0.2 ms | 0.7 ms | 2.0 ms | 18.1% |
| **pipeline** | 500 | 1.3 ms | 4.7 ms | 8.1 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 22.7 ms — the decomposition accounts for about 6% of the measured latency; the remaining 21.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T03:07:33Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 501 | 500 | 0.0000% | 0/124750 | 1 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 501 | 501 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/32131 | 246 | 246 | 0/254 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/36856 | 228 | 228 | 0/272 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7140 | 380 | 380 | 0/120 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/26106 | 271 | 271 | 0/229 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7381 | 378 | 378 | 0/122 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/5886 | 391 | 391 | 0/109 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5151 | 398 | 398 | 0/102 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/105 | 485 | 485 | 0/15 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1189% | 7/5886 | 391 | 391 | 0/109 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/28 | 492 | 492 | 0/8 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.0 ms | 8.1 ms | 11.6 ms | 1.6 ms | 14.1 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 1000 | 1.4 ms | 3.5 ms | 6.8 ms | 0.5 ms | 9.5 ms | 0 | 0 | 3.9 ms |
| 1 | basyx | 500 | 6.0 ms | 9.5 ms | 10.8 ms | 0.0 ms | 15.5 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.4 ms | 5.4 ms | 7.0 ms | 0.0 ms | 10.8 ms | 0 | 0 | 3.8 ms |
| 2 | basyx | 254 | 5.7 ms | 6.2 ms | 9.8 ms | -2.7 ms | 13.9 ms | 2 | 246 | 4.7 ms |
| 2 | adapter | 272 | 1.5 ms | 2.3 ms | 6.5 ms | 0.0 ms | 9.7 ms | 0 | 228 | 4.7 ms |
| 5 | basyx | 120 | 3.1 ms | 4.4 ms | 5.9 ms | -9.3 ms | 6.6 ms | 9 | 380 | 5.5 ms |
| 5 | adapter | 229 | 1.6 ms | 3.3 ms | 4.1 ms | -9.8 ms | 4.6 ms | 2 | 271 | 5.5 ms |
| 10 | basyx | 122 | 0.0 ms | 3.9 ms | 4.8 ms | -6.0 ms | 5.2 ms | 59 | 378 | 7.0 ms |
| 10 | adapter | 109 | 2.8 ms | 5.8 ms | 7.1 ms | -2.7 ms | 9.0 ms | 3 | 391 | 7.0 ms |
| 20 | basyx | 102 | -3.6 ms | 1.9 ms | 2.3 ms | -9.1 ms | 5.5 ms | 81 | 398 | 9.1 ms |
| 20 | adapter | 15 | 6.6 ms | 146.7 ms | 146.7 ms | 0.0 ms | 146.7 ms | 0 | 485 | 9.1 ms |
| 50 | basyx | 109 | -43.1 ms | -13.4 ms | -10.1 ms | -72.0 ms | -10.1 ms | 109 | 391 | 48.2 ms |
| 50 | adapter | 8 | 1.1 ms | 162.1 ms | 162.1 ms | -15.2 ms | 162.1 ms | 2 | 492 | 48.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 1000 | 0.8 ms | 1.6 ms | 1.9 ms | 52.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 26.4% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 18.9% |
| **pipeline** | 1000 | 1.5 ms | 2.5 ms | 2.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 501 | 0.8 ms | 1.6 ms | 1.9 ms | 53.1% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 501 | 0.4 ms | 0.6 ms | 0.7 ms | 26.1% |
| store | 501 | 0.3 ms | 0.4 ms | 0.5 ms | 18.8% |
| **pipeline** | 501 | 1.5 ms | 2.5 ms | 2.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 1.9 ms | 52.0% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.5 ms | 4.0% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 24.1% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 18.5% |
| **pipeline** | 500 | 1.5 ms | 2.4 ms | 2.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.0 ms | 53.2% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.5 ms | 3.3% |
| publish | 500 | 0.3 ms | 0.7 ms | 0.8 ms | 22.9% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 19.2% |
| **pipeline** | 500 | 1.5 ms | 2.7 ms | 3.1 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 94% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 2.0 ms | 2.4 ms | 50.9% |
| handoff | 500 | 0.0 ms | 0.6 ms | 0.9 ms | 4.9% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.1 ms | 22.9% |
| store | 500 | 0.3 ms | 0.7 ms | 1.0 ms | 19.9% |
| **pipeline** | 500 | 1.8 ms | 3.3 ms | 4.1 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 2.8 ms — the decomposition accounts for about 65% of the measured latency; the remaining 1.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.3 ms | 53.9% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.8 ms | 3.6% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.2 ms | 22.0% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 19.2% |
| **pipeline** | 500 | 1.6 ms | 3.1 ms | 3.8 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 6.6 ms — the decomposition accounts for about 24% of the measured latency; the remaining 5.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 2.5 ms | 56.6% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.9 ms | 2.3% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.6 ms | 21.4% |
| store | 500 | 0.2 ms | 0.6 ms | 1.1 ms | 18.6% |
| **pipeline** | 500 | 1.3 ms | 3.1 ms | 5.2 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T03:10:01Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 501 | 500 | 0.0000% | 0/124750 | 1 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 501 | 501 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/31375 | 249 | 249 | 0/251 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/36585 | 229 | 229 | 0/271 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5460 | 395 | 395 | 0/105 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/21115 | 294 | 294 | 0/206 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6105 | 389 | 389 | 0/111 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/5356 | 396 | 396 | 0/104 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/4005 | 410 | 410 | 0/90 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/78 | 487 | 487 | 0/13 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0567% | 6/10585 | 354 | 354 | 0/146 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/10 | 495 | 495 | 0/5 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.0 ms | 9.5 ms | 12.5 ms | 1.2 ms | 15.0 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 1.4 ms | 6.6 ms | 8.7 ms | 0.0 ms | 10.5 ms | 0 | 0 | 3.7 ms |
| 1 | basyx | 500 | 6.0 ms | 8.9 ms | 11.1 ms | 0.0 ms | 11.5 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.4 ms | 3.8 ms | 6.8 ms | 0.0 ms | 8.1 ms | 0 | 0 | 3.7 ms |
| 2 | basyx | 251 | 5.7 ms | 6.0 ms | 6.4 ms | 1.2 ms | 12.0 ms | 0 | 249 | 4.5 ms |
| 2 | adapter | 271 | 1.5 ms | 2.4 ms | 3.6 ms | 0.5 ms | 6.8 ms | 0 | 229 | 4.5 ms |
| 5 | basyx | 105 | 3.2 ms | 4.0 ms | 4.1 ms | -2.8 ms | 4.2 ms | 3 | 395 | 6.0 ms |
| 5 | adapter | 206 | 1.5 ms | 3.6 ms | 4.4 ms | -5.2 ms | 8.8 ms | 5 | 294 | 6.0 ms |
| 10 | basyx | 111 | 0.0 ms | 3.5 ms | 5.6 ms | -9.2 ms | 5.6 ms | 52 | 389 | 7.0 ms |
| 10 | adapter | 104 | 1.9 ms | 6.3 ms | 7.1 ms | 0.0 ms | 9.7 ms | 0 | 396 | 7.0 ms |
| 20 | basyx | 90 | -3.8 ms | 1.8 ms | 6.1 ms | -9.7 ms | 6.1 ms | 77 | 410 | 9.2 ms |
| 20 | adapter | 13 | 47.0 ms | 169.5 ms | 169.5 ms | -5.3 ms | 169.5 ms | 1 | 487 | 9.2 ms |
| 50 | basyx | 146 | -34.5 ms | -19.4 ms | -7.5 ms | -52.0 ms | 2.9 ms | 145 | 354 | 39.5 ms |
| 50 | adapter | 5 | 5.8 ms | 71.5 ms | 71.5 ms | -12.3 ms | 71.5 ms | 1 | 495 | 39.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.9% |
| reconstruct | 1000 | 0.8 ms | 1.7 ms | 1.9 ms | 53.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 25.8% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 18.8% |
| **pipeline** | 1000 | 1.5 ms | 2.6 ms | 2.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.1 ms | 0.1 ms | 1.9% |
| reconstruct | 501 | 0.8 ms | 1.7 ms | 2.0 ms | 53.6% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 501 | 0.4 ms | 0.6 ms | 0.7 ms | 25.7% |
| store | 501 | 0.3 ms | 0.4 ms | 0.6 ms | 18.6% |
| **pipeline** | 501 | 1.5 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 1.9 ms | 53.3% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.4 ms | 3.3% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 23.6% |
| store | 500 | 0.3 ms | 0.5 ms | 0.5 ms | 18.2% |
| **pipeline** | 500 | 1.5 ms | 2.4 ms | 2.7 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.1 ms | 53.3% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.5 ms | 3.8% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 22.4% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 19.0% |
| **pipeline** | 500 | 1.5 ms | 2.6 ms | 3.1 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.5 ms — the decomposition accounts for about 100% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.3 ms | 52.7% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.8 ms | 4.3% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 23.2% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 18.5% |
| **pipeline** | 500 | 1.8 ms | 3.1 ms | 3.7 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 1.9 ms — the decomposition accounts for about 95% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.5 ms | 55.5% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.8 ms | 3.1% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.0 ms | 21.7% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 18.6% |
| **pipeline** | 500 | 1.5 ms | 2.9 ms | 3.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 47.0 ms — the decomposition accounts for about 3% of the measured latency; the remaining 45.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.7 ms | 1.8 ms | 3.0 ms | 57.5% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.7 ms | 2.3% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.4 ms | 21.3% |
| store | 500 | 0.2 ms | 0.6 ms | 1.0 ms | 17.7% |
| **pipeline** | 500 | 1.2 ms | 3.3 ms | 4.9 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 5.8 ms — the decomposition accounts for about 21% of the measured latency; the remaining 4.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

