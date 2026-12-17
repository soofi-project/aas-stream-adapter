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

## mongo-kafka-c2a-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-16T23:18:31Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/33153 | 242 | 242 | 0/258 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/40755 | 214 | 214 | 0/286 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6786 | 383 | 383 | 0/117 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/24090 | 280 | 280 | 0/220 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/9453 | 362 | 362 | 0/138 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/16471 | 318 | 318 | 0/182 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0644% | 3/4656 | 403 | 403 | 0/97 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/231 | 478 | 478 | 0/22 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1621% | 16/9870 | 359 | 359 | 0/141 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/210 | 479 | 479 | 0/21 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.9 ms | 13.5 ms | 15.7 ms | 0.0 ms | 22.9 ms | 0 | 0 | 3.0 ms |
| 1 | adapter | 1000 | 1.8 ms | 8.1 ms | 9.8 ms | 0.0 ms | 12.4 ms | 0 | 0 | 3.0 ms |
| 1 | basyx | 500 | 6.6 ms | 11.9 ms | 14.1 ms | 0.0 ms | 14.7 ms | 0 | 0 | 3.6 ms |
| 1 | adapter | 500 | 1.0 ms | 6.2 ms | 8.4 ms | 0.0 ms | 8.9 ms | 0 | 0 | 3.6 ms |
| 2 | basyx | 258 | 6.4 ms | 8.3 ms | 11.7 ms | 1.0 ms | 14.1 ms | 0 | 242 | 4.0 ms |
| 2 | adapter | 286 | 1.0 ms | 2.5 ms | 5.8 ms | 0.0 ms | 8.5 ms | 0 | 214 | 4.0 ms |
| 5 | basyx | 117 | 4.4 ms | 7.5 ms | 28.2 ms | -3.2 ms | 29.7 ms | 4 | 383 | 5.5 ms |
| 5 | adapter | 220 | 1.1 ms | 31.3 ms | 101.7 ms | 0.0 ms | 113.3 ms | 0 | 280 | 5.5 ms |
| 10 | basyx | 138 | 1.7 ms | 6.4 ms | 8.6 ms | -7.4 ms | 8.7 ms | 41 | 362 | 6.2 ms |
| 10 | adapter | 182 | 1.5 ms | 4.7 ms | 8.0 ms | 0.0 ms | 11.8 ms | 0 | 318 | 6.2 ms |
| 20 | basyx | 97 | -2.5 ms | 15.7 ms | 41.0 ms | -16.9 ms | 41.0 ms | 60 | 403 | 8.0 ms |
| 20 | adapter | 22 | 4.2 ms | 24.8 ms | 34.7 ms | 1.1 ms | 34.7 ms | 0 | 478 | 8.0 ms |
| 50 | basyx | 141 | -4.1 ms | 6.3 ms | 47.9 ms | -11.5 ms | 47.9 ms | 116 | 359 | 9.6 ms |
| 50 | adapter | 21 | 4.9 ms | 41.9 ms | 45.5 ms | 0.4 ms | 45.5 ms | 0 | 479 | 9.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.3 ms | 6.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.8 ms | 1.3 ms | 1.7 ms | 55.9% |
| store | 1000 | 0.5 ms | 0.9 ms | 1.4 ms | 35.9% |
| **pipeline** | 1000 | 1.4 ms | 2.4 ms | 3.5 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.8 ms — the decomposition accounts for about 79% of the measured latency; the remaining 0.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.1% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 7.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.6 ms | 0.8 ms | 1.3 ms | 54.5% |
| store | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 35.7% |
| **pipeline** | 500 | 1.2 ms | 1.5 ms | 1.9 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.4% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 5.4% |
| handoff | 500 | 0.0 ms | 1.3 ms | 1.5 ms | 26.4% |
| publish | 500 | 0.5 ms | 0.8 ms | 0.9 ms | 39.8% |
| store | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 27.1% |
| **pipeline** | 500 | 1.3 ms | 2.0 ms | 2.3 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.5% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.9% |
| handoff | 500 | 0.5 ms | 1.3 ms | 1.8 ms | 30.0% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 34.8% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 27.8% |
| **pipeline** | 500 | 1.2 ms | 2.3 ms | 15.7 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.1 ms | 0.2 ms | 0.2 ms | 5.9% |
| handoff | 500 | 0.6 ms | 1.4 ms | 1.7 ms | 31.9% |
| publish | 500 | 0.5 ms | 0.8 ms | 0.9 ms | 33.0% |
| store | 500 | 0.4 ms | 0.7 ms | 0.7 ms | 27.7% |
| **pipeline** | 500 | 1.5 ms | 2.6 ms | 3.2 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 4.7% |
| handoff | 500 | 0.7 ms | 1.4 ms | 1.9 ms | 42.7% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.2 ms | 27.4% |
| store | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 24.0% |
| **pipeline** | 500 | 1.7 ms | 2.9 ms | 37.2 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 4.2 ms — the decomposition accounts for about 40% of the measured latency; the remaining 2.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 5.6% |
| handoff | 500 | 0.4 ms | 1.3 ms | 1.7 ms | 41.7% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.2 ms | 27.0% |
| store | 500 | 0.2 ms | 0.7 ms | 1.0 ms | 24.4% |
| **pipeline** | 500 | 1.0 ms | 2.8 ms | 3.2 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 4.9 ms — the decomposition accounts for about 21% of the measured latency; the remaining 3.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

## mongo-kafka-c2a-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-16T23:21:02Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/31375 | 249 | 249 | 0/251 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/36856 | 228 | 228 | 0/272 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5565 | 394 | 394 | 0/106 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/23436 | 283 | 283 | 0/217 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5151 | 398 | 398 | 0/102 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/11476 | 348 | 348 | 0/152 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0533% | 4/7503 | 377 | 377 | 0/123 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/406 | 471 | 471 | 0/29 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0142% | 1/7021 | 381 | 381 | 0/119 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 347 | 0.0000% | 0/36 | 491 | 338 | 0/9 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.2 ms | 10.7 ms | 11.8 ms | 0.5 ms | 16.4 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 0.6 ms | 5.1 ms | 6.6 ms | 0.0 ms | 11.0 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 6.1 ms | 10.5 ms | 12.3 ms | 0.0 ms | 13.4 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 500 | 0.5 ms | 5.0 ms | 6.8 ms | 0.0 ms | 7.8 ms | 0 | 0 | 3.9 ms |
| 2 | basyx | 251 | 5.8 ms | 8.4 ms | 11.6 ms | 1.0 ms | 12.5 ms | 0 | 249 | 3.9 ms |
| 2 | adapter | 272 | 0.5 ms | 4.5 ms | 6.8 ms | 0.0 ms | 7.4 ms | 0 | 228 | 3.9 ms |
| 5 | basyx | 106 | 4.0 ms | 5.2 ms | 6.0 ms | -9.9 ms | 8.0 ms | 1 | 394 | 5.2 ms |
| 5 | adapter | 217 | 0.5 ms | 1.6 ms | 6.6 ms | 0.0 ms | 6.8 ms | 0 | 283 | 5.2 ms |
| 10 | basyx | 102 | 0.5 ms | 4.4 ms | 4.9 ms | -3.7 ms | 7.6 ms | 23 | 398 | 6.2 ms |
| 10 | adapter | 152 | 1.1 ms | 82.4 ms | 108.0 ms | 0.0 ms | 110.2 ms | 0 | 348 | 6.2 ms |
| 20 | basyx | 123 | -2.4 ms | 3.6 ms | 4.1 ms | -8.0 ms | 5.6 ms | 81 | 377 | 7.4 ms |
| 20 | adapter | 29 | 3.2 ms | 13.2 ms | 13.6 ms | 0.5 ms | 13.6 ms | 0 | 471 | 7.4 ms |
| 50 | basyx | 119 | -4.5 ms | 1.4 ms | 2.4 ms | -20.9 ms | 2.8 ms | 109 | 381 | 9.2 ms |
| 50 | adapter | 9 | 5.4 ms | 130.9 ms | 130.9 ms | 1.0 ms | 130.9 ms | 0 | 491 | 9.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 2.6% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.3 ms | 9.5% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.5 ms | 0.7 ms | 0.8 ms | 52.1% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 35.6% |
| **pipeline** | 1000 | 0.9 ms | 1.2 ms | 1.3 ms | 100% |

Pipeline p50 0.9 ms of end-to-end p50 0.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 9.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.9 ms | 51.8% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 36.0% |
| **pipeline** | 500 | 0.9 ms | 1.2 ms | 1.4 ms | 100% |

Pipeline p50 0.9 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.8% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 6.6% |
| handoff | 500 | 0.0 ms | 0.9 ms | 1.2 ms | 26.9% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 37.1% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 27.7% |
| **pipeline** | 500 | 1.0 ms | 1.6 ms | 1.9 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.7% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.8% |
| handoff | 500 | 0.4 ms | 0.9 ms | 1.0 ms | 29.1% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 34.6% |
| store | 500 | 0.3 ms | 0.4 ms | 0.4 ms | 27.7% |
| **pipeline** | 500 | 1.0 ms | 1.6 ms | 1.8 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.5% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.0% |
| handoff | 500 | 0.5 ms | 1.0 ms | 1.3 ms | 33.0% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 31.9% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 27.6% |
| **pipeline** | 500 | 1.2 ms | 2.0 ms | 2.4 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.3% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.2% |
| handoff | 500 | 0.6 ms | 1.1 ms | 1.3 ms | 41.6% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 27.2% |
| store | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 24.7% |
| **pipeline** | 500 | 1.4 ms | 2.3 ms | 2.6 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 3.2 ms — the decomposition accounts for about 44% of the measured latency; the remaining 1.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 31.4% |
| reconstruct | 347 | 0.1 ms | 0.1 ms | 0.3 ms | 3.9% |
| handoff | 347 | 0.5 ms | 1.2 ms | 1.9 ms | 29.3% |
| publish | 347 | 0.3 ms | 0.7 ms | 1.0 ms | 18.5% |
| store | 347 | 0.3 ms | 0.7 ms | 1.0 ms | 16.9% |
| **pipeline** | 500 | 1.0 ms | 2.4 ms | 3.3 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 5.4 ms — the decomposition accounts for about 18% of the measured latency; the remaining 4.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

## mongo-kafka-c2a-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-16T23:23:30Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/32131 | 246 | 246 | 0/254 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/37401 | 226 | 226 | 0/274 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6441 | 386 | 386 | 0/114 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/22791 | 286 | 286 | 0/214 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0133% | 1/7503 | 377 | 377 | 0/123 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/14365 | 330 | 330 | 0/170 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0133% | 1/7503 | 377 | 377 | 0/123 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/861 | 458 | 458 | 0/42 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0869% | 6/6903 | 382 | 382 | 0/118 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/28 | 492 | 492 | 0/8 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.1 ms | 10.1 ms | 11.8 ms | 0.5 ms | 13.5 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 0.5 ms | 5.0 ms | 6.3 ms | 0.0 ms | 8.3 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 6.1 ms | 10.3 ms | 11.6 ms | 0.0 ms | 14.4 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 0.5 ms | 4.8 ms | 5.9 ms | 0.0 ms | 7.2 ms | 0 | 0 | 3.7 ms |
| 2 | basyx | 254 | 5.9 ms | 10.3 ms | 12.0 ms | 0.0 ms | 13.7 ms | 0 | 246 | 3.9 ms |
| 2 | adapter | 274 | 0.5 ms | 4.8 ms | 6.9 ms | 0.0 ms | 7.8 ms | 0 | 226 | 3.9 ms |
| 5 | basyx | 114 | 3.6 ms | 4.9 ms | 7.9 ms | -1.1 ms | 9.1 ms | 3 | 386 | 5.2 ms |
| 5 | adapter | 214 | 0.5 ms | 1.6 ms | 4.2 ms | 0.0 ms | 5.9 ms | 0 | 286 | 5.2 ms |
| 10 | basyx | 123 | 0.5 ms | 4.8 ms | 5.9 ms | -9.6 ms | 6.3 ms | 24 | 377 | 5.7 ms |
| 10 | adapter | 170 | 1.0 ms | 2.8 ms | 4.2 ms | 0.0 ms | 4.4 ms | 0 | 330 | 5.7 ms |
| 20 | basyx | 123 | -1.1 ms | 3.7 ms | 4.7 ms | -6.8 ms | 6.0 ms | 81 | 377 | 6.9 ms |
| 20 | adapter | 42 | 2.0 ms | 4.9 ms | 10.7 ms | 0.0 ms | 10.7 ms | 0 | 458 | 6.9 ms |
| 50 | basyx | 118 | -4.9 ms | 1.2 ms | 3.8 ms | -12.8 ms | 8.5 ms | 108 | 382 | 9.3 ms |
| 50 | adapter | 8 | 3.2 ms | 68.7 ms | 68.7 ms | 1.1 ms | 68.7 ms | 0 | 492 | 9.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 2.7% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.2 ms | 9.5% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.8 ms | 50.9% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 36.6% |
| **pipeline** | 1000 | 0.8 ms | 1.1 ms | 1.3 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 9.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 50.6% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 37.0% |
| **pipeline** | 500 | 0.8 ms | 1.1 ms | 1.3 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.7% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 6.8% |
| handoff | 500 | 0.0 ms | 0.9 ms | 1.0 ms | 25.9% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 36.6% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 28.9% |
| **pipeline** | 500 | 0.9 ms | 1.5 ms | 1.7 ms | 100% |

Pipeline p50 0.9 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.8% |
| handoff | 500 | 0.4 ms | 0.9 ms | 1.0 ms | 29.2% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 33.9% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 28.5% |
| **pipeline** | 500 | 1.0 ms | 1.6 ms | 1.9 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.4% |
| handoff | 500 | 0.4 ms | 1.0 ms | 1.2 ms | 31.8% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 32.4% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 27.9% |
| **pipeline** | 500 | 1.1 ms | 1.8 ms | 2.1 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 1.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.3% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.5% |
| handoff | 500 | 0.5 ms | 1.0 ms | 1.3 ms | 40.3% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 27.7% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 25.3% |
| **pipeline** | 500 | 1.2 ms | 2.0 ms | 2.3 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 2.0 ms — the decomposition accounts for about 61% of the measured latency; the remaining 0.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.3% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.9% |
| handoff | 500 | 0.4 ms | 1.0 ms | 1.5 ms | 42.1% |
| publish | 500 | 0.3 ms | 0.6 ms | 1.0 ms | 26.4% |
| store | 500 | 0.2 ms | 0.6 ms | 0.9 ms | 24.3% |
| **pipeline** | 500 | 1.0 ms | 2.3 ms | 3.0 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 3.2 ms — the decomposition accounts for about 31% of the measured latency; the remaining 2.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

## mongo-kafka-c2a-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-16T23:25:57Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/31626 | 248 | 248 | 0/252 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/36315 | 230 | 230 | 0/270 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6105 | 389 | 389 | 0/111 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/22578 | 287 | 287 | 0/213 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0125% | 1/8001 | 373 | 373 | 0/127 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/14878 | 327 | 327 | 0/173 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0153% | 1/6555 | 385 | 385 | 0/115 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/1485 | 445 | 445 | 0/55 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0733% | 4/5460 | 395 | 395 | 0/105 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 265 | 0.0000% | 0/21 | 493 | 258 | 0/7 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.1 ms | 10.8 ms | 12.9 ms | 0.0 ms | 17.6 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 0.5 ms | 5.2 ms | 7.0 ms | 0.0 ms | 8.2 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 6.1 ms | 10.3 ms | 12.3 ms | 0.5 ms | 13.6 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 500 | 0.5 ms | 5.1 ms | 7.0 ms | 0.0 ms | 9.6 ms | 0 | 0 | 3.9 ms |
| 2 | basyx | 252 | 5.9 ms | 6.4 ms | 10.9 ms | 0.0 ms | 12.3 ms | 0 | 248 | 4.3 ms |
| 2 | adapter | 270 | 0.5 ms | 1.0 ms | 5.4 ms | 0.0 ms | 7.2 ms | 0 | 230 | 4.3 ms |
| 5 | basyx | 111 | 3.9 ms | 5.0 ms | 5.9 ms | -3.9 ms | 6.0 ms | 3 | 389 | 5.2 ms |
| 5 | adapter | 213 | 0.5 ms | 1.3 ms | 1.8 ms | -0.5 ms | 7.5 ms | 1 | 287 | 5.2 ms |
| 10 | basyx | 127 | 0.5 ms | 4.5 ms | 5.8 ms | -7.0 ms | 6.2 ms | 39 | 373 | 5.8 ms |
| 10 | adapter | 173 | 0.9 ms | 2.5 ms | 3.7 ms | 0.0 ms | 3.9 ms | 0 | 327 | 5.8 ms |
| 20 | basyx | 115 | -1.1 ms | 3.9 ms | 4.6 ms | -7.5 ms | 6.1 ms | 60 | 385 | 6.7 ms |
| 20 | adapter | 55 | 2.9 ms | 7.8 ms | 9.9 ms | 0.5 ms | 9.9 ms | 0 | 445 | 6.7 ms |
| 50 | basyx | 105 | -4.7 ms | 1.3 ms | 4.1 ms | -14.6 ms | 6.3 ms | 93 | 395 | 9.1 ms |
| 50 | adapter | 7 | 5.2 ms | 46.8 ms | 46.8 ms | 1.1 ms | 46.8 ms | 0 | 493 | 9.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 2.7% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.3 ms | 9.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 50.7% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 36.7% |
| **pipeline** | 1000 | 0.8 ms | 1.1 ms | 1.3 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 9.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.3% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 50.7% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 36.7% |
| **pipeline** | 500 | 0.8 ms | 1.1 ms | 1.3 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.8% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 7.0% |
| handoff | 500 | 0.0 ms | 0.9 ms | 1.0 ms | 26.0% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 36.7% |
| store | 500 | 0.3 ms | 0.3 ms | 0.4 ms | 28.5% |
| **pipeline** | 500 | 0.9 ms | 1.5 ms | 1.7 ms | 100% |

Pipeline p50 0.9 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.7% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 6.8% |
| handoff | 500 | 0.4 ms | 0.8 ms | 1.0 ms | 29.0% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.5 ms | 34.2% |
| store | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 28.3% |
| **pipeline** | 500 | 1.0 ms | 1.5 ms | 1.7 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.7% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.6% |
| handoff | 500 | 0.4 ms | 0.9 ms | 1.1 ms | 31.3% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 32.7% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 27.6% |
| **pipeline** | 500 | 1.1 ms | 1.8 ms | 2.1 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 0.9 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.3% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.5% |
| handoff | 500 | 0.5 ms | 1.0 ms | 1.3 ms | 40.0% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 27.7% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 25.5% |
| **pipeline** | 500 | 1.3 ms | 2.1 ms | 2.4 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 2.9 ms — the decomposition accounts for about 44% of the measured latency; the remaining 1.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 47.6% |
| reconstruct | 265 | 0.1 ms | 0.1 ms | 0.4 ms | 2.9% |
| handoff | 265 | 0.6 ms | 1.2 ms | 1.6 ms | 22.5% |
| publish | 265 | 0.4 ms | 0.7 ms | 0.9 ms | 14.1% |
| store | 265 | 0.3 ms | 0.7 ms | 1.0 ms | 12.8% |
| **pipeline** | 500 | 1.0 ms | 2.2 ms | 2.8 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 5.2 ms — the decomposition accounts for about 18% of the measured latency; the remaining 4.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

## mongo-kafka-c2a-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-16T23:28:24Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/31626 | 248 | 248 | 0/252 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/36046 | 231 | 231 | 0/269 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6555 | 385 | 385 | 0/115 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/23653 | 282 | 282 | 0/218 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6786 | 383 | 383 | 0/117 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/13366 | 336 | 336 | 0/164 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0229% | 1/4371 | 406 | 406 | 0/94 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/2556 | 428 | 428 | 0/72 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1763% | 10/5671 | 393 | 393 | 0/107 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 259 | 0.0000% | 0/15 | 494 | 253 | 0/6 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.0 ms | 10.5 ms | 12.2 ms | 0.0 ms | 15.9 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 0.5 ms | 5.0 ms | 6.9 ms | 0.0 ms | 10.1 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 6.0 ms | 10.0 ms | 11.8 ms | 0.0 ms | 13.9 ms | 0 | 0 | 3.6 ms |
| 1 | adapter | 500 | 0.5 ms | 4.8 ms | 6.3 ms | 0.0 ms | 8.1 ms | 0 | 0 | 3.6 ms |
| 2 | basyx | 252 | 5.8 ms | 7.7 ms | 10.9 ms | 0.5 ms | 14.4 ms | 0 | 248 | 4.1 ms |
| 2 | adapter | 269 | 0.5 ms | 2.6 ms | 5.6 ms | 0.0 ms | 7.1 ms | 0 | 231 | 4.1 ms |
| 5 | basyx | 115 | 3.5 ms | 5.6 ms | 6.1 ms | -1.1 ms | 8.4 ms | 3 | 385 | 5.2 ms |
| 5 | adapter | 218 | 0.5 ms | 1.8 ms | 6.1 ms | 0.0 ms | 7.2 ms | 0 | 282 | 5.2 ms |
| 10 | basyx | 117 | 0.5 ms | 4.3 ms | 4.6 ms | -5.1 ms | 4.9 ms | 32 | 383 | 5.9 ms |
| 10 | adapter | 164 | 1.0 ms | 2.6 ms | 3.5 ms | 0.0 ms | 4.5 ms | 0 | 336 | 5.9 ms |
| 20 | basyx | 94 | -1.0 ms | 3.1 ms | 4.7 ms | -10.1 ms | 4.7 ms | 57 | 406 | 7.5 ms |
| 20 | adapter | 72 | 2.2 ms | 98.3 ms | 110.7 ms | 0.5 ms | 110.7 ms | 0 | 428 | 7.5 ms |
| 50 | basyx | 107 | -4.6 ms | 1.0 ms | 2.8 ms | -21.6 ms | 4.7 ms | 94 | 393 | 9.1 ms |
| 50 | adapter | 6 | 2.5 ms | 7.3 ms | 7.3 ms | 0.0 ms | 7.3 ms | 0 | 494 | 9.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 2.7% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.2 ms | 9.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.3% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.8 ms | 50.4% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 37.0% |
| **pipeline** | 1000 | 0.8 ms | 1.1 ms | 1.3 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 9.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 50.3% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 37.1% |
| **pipeline** | 500 | 0.8 ms | 1.1 ms | 1.2 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 7.0% |
| handoff | 500 | 0.0 ms | 0.9 ms | 1.1 ms | 26.2% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 36.3% |
| store | 500 | 0.3 ms | 0.3 ms | 0.5 ms | 28.7% |
| **pipeline** | 500 | 1.0 ms | 1.6 ms | 1.8 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.7% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 6.8% |
| handoff | 500 | 0.4 ms | 0.8 ms | 1.0 ms | 28.6% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.5 ms | 34.1% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 28.7% |
| **pipeline** | 500 | 1.0 ms | 1.5 ms | 1.8 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.4% |
| handoff | 500 | 0.4 ms | 1.0 ms | 1.2 ms | 31.9% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 32.2% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 27.9% |
| **pipeline** | 500 | 1.1 ms | 1.9 ms | 2.2 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 1.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.8% |
| handoff | 500 | 0.5 ms | 0.9 ms | 1.1 ms | 38.0% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 28.8% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 26.1% |
| **pipeline** | 500 | 1.1 ms | 1.9 ms | 2.2 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 2.2 ms — the decomposition accounts for about 51% of the measured latency; the remaining 1.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 48.9% |
| reconstruct | 259 | 0.1 ms | 0.1 ms | 0.2 ms | 2.8% |
| handoff | 259 | 0.6 ms | 1.3 ms | 1.5 ms | 21.9% |
| publish | 259 | 0.4 ms | 0.8 ms | 1.0 ms | 13.7% |
| store | 259 | 0.3 ms | 0.7 ms | 1.0 ms | 12.7% |
| **pipeline** | 500 | 0.9 ms | 2.4 ms | 2.9 ms | 100% |

Pipeline p50 0.9 ms of end-to-end p50 2.5 ms — the decomposition accounts for about 37% of the measured latency; the remaining 1.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

