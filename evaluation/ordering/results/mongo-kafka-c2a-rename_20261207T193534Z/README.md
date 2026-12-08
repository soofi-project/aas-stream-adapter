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

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T19:35:34Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/39340 | 219 | 219 | 0/281 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/77815 | 105 | 105 | 0/395 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6328 | 387 | 387 | 0/113 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/19503 | 302 | 302 | 0/198 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0203% | 2/9870 | 359 | 359 | 0/141 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/171 | 481 | 481 | 0/19 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0346% | 2/5778 | 392 | 392 | 0/108 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/120 | 484 | 484 | 0/16 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1882% | 31/16471 | 318 | 318 | 0/182 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/36 | 491 | 491 | 0/9 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.8 ms | 4.7 ms | 7.9 ms | 0.0 ms | 10.0 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 1.9 ms | 3.7 ms | 7.1 ms | 0.0 ms | 10.8 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 1.4 ms | 4.1 ms | 6.5 ms | -5.5 ms | 8.5 ms | 2 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.5 ms | 4.1 ms | 6.5 ms | -5.5 ms | 8.4 ms | 2 | 0 | 3.7 ms |
| 2 | basyx | 281 | 0.5 ms | 2.2 ms | 15.6 ms | -7.6 ms | 28.6 ms | 84 | 219 | 4.8 ms |
| 2 | adapter | 395 | 1.7 ms | 3.6 ms | 5.8 ms | -0.5 ms | 14.9 ms | 1 | 105 | 4.8 ms |
| 5 | basyx | 113 | -1.5 ms | 22.4 ms | 38.5 ms | -7.5 ms | 48.8 ms | 96 | 387 | 6.8 ms |
| 5 | adapter | 198 | 2.7 ms | 26.4 ms | 53.0 ms | -1.6 ms | 54.4 ms | 2 | 302 | 6.8 ms |
| 10 | basyx | 141 | -5.2 ms | -0.9 ms | 10.8 ms | -10.9 ms | 11.7 ms | 135 | 359 | 8.2 ms |
| 10 | adapter | 19 | 5.1 ms | 96.5 ms | 96.5 ms | 2.2 ms | 96.5 ms | 0 | 481 | 8.2 ms |
| 20 | basyx | 108 | -11.2 ms | 26.4 ms | 34.9 ms | -22.3 ms | 42.2 ms | 102 | 392 | 14.1 ms |
| 20 | adapter | 16 | 7.2 ms | 115.0 ms | 115.0 ms | -0.5 ms | 115.0 ms | 1 | 484 | 14.1 ms |
| 50 | basyx | 182 | -16.0 ms | 43.7 ms | 54.0 ms | -26.1 ms | 55.6 ms | 169 | 318 | 19.9 ms |
| 50 | adapter | 9 | 8.2 ms | 30.9 ms | 30.9 ms | -6.2 ms | 30.9 ms | 2 | 491 | 19.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 1000 | 0.8 ms | 1.7 ms | 2.2 ms | 42.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.7 ms | 1.3 ms | 1.8 ms | 33.1% |
| store | 1000 | 0.4 ms | 0.8 ms | 2.4 ms | 22.9% |
| **pipeline** | 1000 | 2.0 ms | 3.4 ms | 4.9 ms | 100% |

Pipeline p50 2.0 ms of end-to-end p50 1.9 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.0 ms | 0.1 ms | 1.7% |
| reconstruct | 501 | 0.8 ms | 1.7 ms | 1.9 ms | 48.9% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 501 | 0.5 ms | 0.7 ms | 1.5 ms | 27.3% |
| store | 501 | 0.4 ms | 0.5 ms | 1.4 ms | 21.9% |
| **pipeline** | 501 | 1.7 ms | 2.7 ms | 3.6 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.6 ms | 44.6% |
| handoff | 500 | 0.0 ms | 0.6 ms | 0.9 ms | 3.8% |
| publish | 500 | 0.6 ms | 1.0 ms | 1.5 ms | 27.3% |
| store | 500 | 0.5 ms | 0.8 ms | 1.2 ms | 22.8% |
| **pipeline** | 500 | 2.1 ms | 3.4 ms | 4.4 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 1.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 0.9 ms | 2.1 ms | 3.2 ms | 43.8% |
| handoff | 500 | 0.0 ms | 1.0 ms | 24.8 ms | 8.5% |
| publish | 500 | 0.6 ms | 1.1 ms | 3.5 ms | 25.2% |
| store | 500 | 0.5 ms | 0.8 ms | 2.0 ms | 21.1% |
| **pipeline** | 500 | 2.4 ms | 4.9 ms | 48.1 ms | 100% |

Pipeline p50 2.4 ms of end-to-end p50 2.7 ms — the decomposition accounts for about 88% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 1.0 ms | 2.0 ms | 2.9 ms | 48.7% |
| handoff | 500 | 0.0 ms | 0.8 ms | 1.7 ms | 6.4% |
| publish | 500 | 0.5 ms | 1.0 ms | 1.8 ms | 23.0% |
| store | 500 | 0.4 ms | 0.8 ms | 1.4 ms | 20.4% |
| **pipeline** | 500 | 2.2 ms | 4.1 ms | 5.5 ms | 100% |

Pipeline p50 2.2 ms of end-to-end p50 5.1 ms — the decomposition accounts for about 43% of the measured latency; the remaining 2.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 2.1 ms | 2.7 ms | 52.1% |
| handoff | 500 | 0.0 ms | 0.9 ms | 1.9 ms | 5.1% |
| publish | 500 | 0.4 ms | 1.1 ms | 2.2 ms | 22.1% |
| store | 500 | 0.4 ms | 0.9 ms | 1.4 ms | 19.5% |
| **pipeline** | 500 | 2.0 ms | 4.1 ms | 5.6 ms | 100% |

Pipeline p50 2.0 ms of end-to-end p50 7.2 ms — the decomposition accounts for about 28% of the measured latency; the remaining 5.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 2.1 ms | 3.3 ms | 53.0% |
| handoff | 500 | 0.0 ms | 0.9 ms | 1.6 ms | 4.5% |
| publish | 500 | 0.3 ms | 1.2 ms | 2.2 ms | 22.4% |
| store | 500 | 0.3 ms | 1.0 ms | 2.0 ms | 19.0% |
| **pipeline** | 500 | 1.6 ms | 4.7 ms | 6.6 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 8.2 ms — the decomposition accounts for about 19% of the measured latency; the remaining 6.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T19:37:58Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/39340 | 219 | 219 | 0/281 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/82621 | 93 | 93 | 0/407 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6328 | 387 | 387 | 0/113 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/21115 | 294 | 294 | 0/206 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7875 | 374 | 374 | 0/126 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/231 | 478 | 478 | 0/22 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5253 | 397 | 397 | 0/103 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/55 | 489 | 489 | 0/11 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1634% | 15/9180 | 364 | 364 | 0/136 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/66 | 488 | 488 | 0/12 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.0 ms | 4.6 ms | 6.2 ms | -5.0 ms | 9.0 ms | 3 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 1.1 ms | 4.9 ms | 6.7 ms | 0.0 ms | 9.9 ms | 0 | 0 | 3.7 ms |
| 1 | basyx | 500 | 0.9 ms | 4.2 ms | 5.4 ms | -0.5 ms | 12.7 ms | 1 | 0 | 3.6 ms |
| 1 | adapter | 500 | 1.1 ms | 4.4 ms | 6.7 ms | -0.5 ms | 13.3 ms | 1 | 0 | 3.6 ms |
| 2 | basyx | 281 | -0.5 ms | 1.1 ms | 2.8 ms | -6.6 ms | 3.8 ms | 141 | 219 | 4.2 ms |
| 2 | adapter | 407 | 1.3 ms | 3.0 ms | 4.3 ms | -1.0 ms | 6.2 ms | 2 | 93 | 4.2 ms |
| 5 | basyx | 113 | -2.0 ms | -1.0 ms | 0.5 ms | -11.7 ms | 1.0 ms | 110 | 387 | 6.2 ms |
| 5 | adapter | 206 | 1.6 ms | 4.1 ms | 5.9 ms | -8.7 ms | 7.1 ms | 5 | 294 | 6.2 ms |
| 10 | basyx | 126 | -5.7 ms | -2.1 ms | 14.3 ms | -10.8 ms | 15.4 ms | 124 | 374 | 8.7 ms |
| 10 | adapter | 22 | 5.3 ms | 36.2 ms | 88.7 ms | 0.5 ms | 88.7 ms | 0 | 478 | 8.7 ms |
| 20 | basyx | 103 | -10.4 ms | -2.6 ms | 15.0 ms | -16.2 ms | 17.1 ms | 99 | 397 | 12.5 ms |
| 20 | adapter | 11 | 87.5 ms | 228.6 ms | 228.6 ms | -1.1 ms | 228.6 ms | 1 | 489 | 12.5 ms |
| 50 | basyx | 136 | -36.4 ms | -15.1 ms | -10.4 ms | -64.4 ms | -6.2 ms | 136 | 364 | 38.4 ms |
| 50 | adapter | 12 | 12.5 ms | 287.4 ms | 287.4 ms | -16.1 ms | 287.4 ms | 1 | 488 | 38.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 1000 | 0.8 ms | 1.7 ms | 2.0 ms | 53.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.4 ms | 0.6 ms | 2.3 ms | 25.3% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 18.9% |
| **pipeline** | 1000 | 1.5 ms | 2.7 ms | 3.7 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 501 | 0.8 ms | 1.7 ms | 2.0 ms | 54.3% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 501 | 0.4 ms | 0.6 ms | 1.2 ms | 24.7% |
| store | 501 | 0.3 ms | 0.4 ms | 0.6 ms | 19.0% |
| **pipeline** | 501 | 1.5 ms | 2.6 ms | 3.6 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.6% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.7 ms | 52.7% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.5 ms | 1.9% |
| publish | 500 | 0.4 ms | 0.6 ms | 1.7 ms | 24.4% |
| store | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 19.4% |
| **pipeline** | 500 | 1.6 ms | 2.8 ms | 3.7 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.2 ms | 50.1% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.9 ms | 5.0% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.3 ms | 23.3% |
| store | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 20.2% |
| **pipeline** | 500 | 1.8 ms | 3.0 ms | 4.4 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 3.0 ms | 50.8% |
| handoff | 500 | 0.0 ms | 0.7 ms | 1.9 ms | 5.5% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.9 ms | 22.8% |
| store | 500 | 0.4 ms | 0.7 ms | 1.5 ms | 19.6% |
| **pipeline** | 500 | 2.0 ms | 3.8 ms | 5.5 ms | 100% |

Pipeline p50 2.0 ms of end-to-end p50 5.3 ms — the decomposition accounts for about 37% of the measured latency; the remaining 3.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 3.0 ms | 54.6% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.3 ms | 3.9% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.3 ms | 21.5% |
| store | 500 | 0.3 ms | 0.6 ms | 2.1 ms | 18.9% |
| **pipeline** | 500 | 1.5 ms | 3.6 ms | 4.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 87.5 ms — the decomposition accounts for about 2% of the measured latency; the remaining 86.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 3.1 ms | 56.3% |
| handoff | 500 | 0.0 ms | 0.6 ms | 2.1 ms | 3.2% |
| publish | 500 | 0.2 ms | 1.0 ms | 2.8 ms | 21.4% |
| store | 500 | 0.2 ms | 0.6 ms | 1.6 ms | 18.0% |
| **pipeline** | 500 | 1.2 ms | 3.9 ms | 7.0 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 12.5 ms — the decomposition accounts for about 10% of the measured latency; the remaining 11.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T19:40:18Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/38781 | 221 | 221 | 0/279 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/93528 | 67 | 67 | 0/433 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7626 | 376 | 376 | 0/124 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/23220 | 284 | 284 | 0/216 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0104% | 1/9591 | 361 | 361 | 0/139 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/190 | 480 | 480 | 0/20 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0180% | 1/5565 | 394 | 394 | 0/106 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/78 | 487 | 487 | 0/13 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0750% | 5/6670 | 384 | 384 | 0/116 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/28 | 492 | 492 | 0/8 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.8 ms | 2.0 ms | 4.9 ms | 0.0 ms | 7.4 ms | 0 | 0 | 4.0 ms |
| 1 | adapter | 1000 | 1.2 ms | 3.3 ms | 5.7 ms | -1.0 ms | 10.8 ms | 1 | 0 | 4.0 ms |
| 1 | basyx | 500 | 0.5 ms | 2.7 ms | 4.4 ms | -1.1 ms | 5.8 ms | 3 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.2 ms | 3.3 ms | 5.7 ms | -0.5 ms | 6.4 ms | 2 | 0 | 3.8 ms |
| 2 | basyx | 279 | -0.7 ms | 0.6 ms | 2.6 ms | -5.8 ms | 2.7 ms | 187 | 221 | 4.2 ms |
| 2 | adapter | 433 | 1.2 ms | 3.0 ms | 3.9 ms | -1.0 ms | 7.4 ms | 1 | 67 | 4.2 ms |
| 5 | basyx | 124 | -2.3 ms | -1.0 ms | 0.5 ms | -10.8 ms | 0.5 ms | 122 | 376 | 6.0 ms |
| 5 | adapter | 216 | 1.7 ms | 3.9 ms | 5.3 ms | -5.2 ms | 6.3 ms | 4 | 284 | 6.0 ms |
| 10 | basyx | 139 | -5.3 ms | -2.0 ms | 0.6 ms | -11.9 ms | 1.6 ms | 135 | 361 | 7.8 ms |
| 10 | adapter | 20 | 4.2 ms | 65.8 ms | 105.4 ms | 1.0 ms | 105.4 ms | 0 | 480 | 7.8 ms |
| 20 | basyx | 106 | -11.2 ms | -5.8 ms | -1.6 ms | -16.7 ms | -0.5 ms | 106 | 394 | 13.9 ms |
| 20 | adapter | 13 | 24.1 ms | 225.2 ms | 225.2 ms | -1.6 ms | 225.2 ms | 2 | 487 | 13.9 ms |
| 50 | basyx | 116 | -40.8 ms | -21.1 ms | -13.0 ms | -59.0 ms | -9.8 ms | 116 | 384 | 44.3 ms |
| 50 | adapter | 8 | 31.4 ms | 207.0 ms | 207.0 ms | -6.9 ms | 207.0 ms | 2 | 492 | 44.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 1000 | 0.8 ms | 1.7 ms | 2.2 ms | 54.9% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.4 ms | 0.5 ms | 1.0 ms | 24.4% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 18.7% |
| **pipeline** | 1000 | 1.4 ms | 2.6 ms | 3.7 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 501 | 0.8 ms | 1.8 ms | 2.1 ms | 55.5% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 501 | 0.3 ms | 0.5 ms | 0.7 ms | 24.0% |
| store | 501 | 0.3 ms | 0.4 ms | 0.5 ms | 18.6% |
| **pipeline** | 501 | 1.4 ms | 2.6 ms | 3.6 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.7% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.7 ms | 55.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.3 ms | 0.9% |
| publish | 500 | 0.3 ms | 0.6 ms | 1.5 ms | 23.5% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 18.9% |
| **pipeline** | 500 | 1.4 ms | 2.7 ms | 3.6 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.0 ms | 51.5% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.9 ms | 4.4% |
| publish | 500 | 0.4 ms | 0.7 ms | 1.1 ms | 23.0% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 19.8% |
| **pipeline** | 500 | 1.7 ms | 2.9 ms | 3.6 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.3 ms | 52.9% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.0 ms | 4.5% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.3 ms | 22.4% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 19.0% |
| **pipeline** | 500 | 1.7 ms | 3.2 ms | 4.1 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 4.2 ms — the decomposition accounts for about 41% of the measured latency; the remaining 2.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.7 ms | 56.3% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.8 ms | 2.9% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.1 ms | 21.3% |
| store | 500 | 0.2 ms | 0.6 ms | 0.8 ms | 18.4% |
| **pipeline** | 500 | 1.4 ms | 3.3 ms | 4.3 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 24.1 ms — the decomposition accounts for about 6% of the measured latency; the remaining 22.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 2.4 ms | 56.9% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.3 ms | 2.9% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.5 ms | 21.0% |
| store | 500 | 0.2 ms | 0.6 ms | 1.3 ms | 18.1% |
| **pipeline** | 500 | 1.3 ms | 3.2 ms | 6.1 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 31.4 ms — the decomposition accounts for about 4% of the measured latency; the remaining 30.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T19:42:38Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/40186 | 216 | 216 | 0/284 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/90951 | 73 | 73 | 0/427 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6786 | 383 | 383 | 0/117 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/20910 | 295 | 295 | 0/205 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8385 | 370 | 370 | 0/130 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/171 | 481 | 481 | 0/19 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0510% | 3/5886 | 391 | 391 | 0/109 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/45 | 490 | 490 | 0/10 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1228% | 13/10585 | 354 | 354 | 0/146 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/21 | 493 | 493 | 0/7 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 1.6 ms | 5.3 ms | -2.9 ms | 7.2 ms | 4 | 0 | 4.0 ms |
| 1 | adapter | 1000 | 1.2 ms | 3.0 ms | 6.1 ms | 0.0 ms | 8.9 ms | 0 | 0 | 4.0 ms |
| 1 | basyx | 500 | 0.5 ms | 2.8 ms | 4.9 ms | 0.0 ms | 5.9 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.2 ms | 3.4 ms | 5.5 ms | 0.0 ms | 7.1 ms | 0 | 0 | 3.8 ms |
| 2 | basyx | 284 | -0.7 ms | 0.5 ms | 1.6 ms | -6.6 ms | 3.4 ms | 181 | 216 | 4.3 ms |
| 2 | adapter | 427 | 1.2 ms | 2.9 ms | 4.0 ms | 0.0 ms | 5.1 ms | 0 | 73 | 4.3 ms |
| 5 | basyx | 117 | -2.2 ms | -0.5 ms | 0.9 ms | -8.9 ms | 1.0 ms | 114 | 383 | 6.1 ms |
| 5 | adapter | 205 | 1.6 ms | 3.8 ms | 5.2 ms | -1.8 ms | 6.7 ms | 6 | 295 | 6.1 ms |
| 10 | basyx | 130 | -5.8 ms | -2.1 ms | -0.5 ms | -15.7 ms | -0.5 ms | 130 | 370 | 8.7 ms |
| 10 | adapter | 19 | 6.3 ms | 113.1 ms | 113.1 ms | -2.2 ms | 113.1 ms | 2 | 481 | 8.7 ms |
| 20 | basyx | 109 | -11.2 ms | -6.9 ms | -4.1 ms | -26.8 ms | 0.5 ms | 108 | 391 | 13.4 ms |
| 20 | adapter | 10 | 1.6 ms | 130.2 ms | 130.2 ms | -5.9 ms | 130.2 ms | 3 | 490 | 13.4 ms |
| 50 | basyx | 146 | -41.0 ms | -22.0 ms | -15.7 ms | -83.5 ms | -14.7 ms | 146 | 354 | 43.7 ms |
| 50 | adapter | 7 | 45.8 ms | 117.9 ms | 117.9 ms | -13.7 ms | 117.9 ms | 1 | 493 | 43.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 1000 | 0.8 ms | 1.7 ms | 2.0 ms | 55.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.3 ms | 0.6 ms | 1.1 ms | 24.2% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 18.5% |
| **pipeline** | 1000 | 1.4 ms | 2.6 ms | 3.5 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 501 | 0.8 ms | 1.8 ms | 2.0 ms | 56.2% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 501 | 0.3 ms | 0.6 ms | 0.8 ms | 24.0% |
| store | 501 | 0.3 ms | 0.4 ms | 0.5 ms | 17.9% |
| **pipeline** | 501 | 1.4 ms | 2.6 ms | 3.3 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.7% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.1 ms | 54.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.3 ms | 0.9% |
| publish | 500 | 0.3 ms | 0.6 ms | 1.0 ms | 23.6% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 19.2% |
| **pipeline** | 500 | 1.4 ms | 2.6 ms | 3.4 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.3 ms | 53.0% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.6 ms | 3.4% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 22.6% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 19.6% |
| **pipeline** | 500 | 1.6 ms | 2.9 ms | 3.5 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 2.1 ms | 2.9 ms | 52.2% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.3 ms | 4.9% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.5 ms | 22.0% |
| store | 500 | 0.3 ms | 0.7 ms | 1.5 ms | 19.6% |
| **pipeline** | 500 | 1.8 ms | 3.9 ms | 5.1 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 6.3 ms — the decomposition accounts for about 28% of the measured latency; the remaining 4.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.4 ms | 53.4% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.4 ms | 4.1% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.3 ms | 21.7% |
| store | 500 | 0.3 ms | 0.7 ms | 1.6 ms | 19.6% |
| **pipeline** | 500 | 1.6 ms | 3.3 ms | 4.2 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 2.8 ms | 57.1% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.5 ms | 2.8% |
| publish | 500 | 0.2 ms | 0.8 ms | 1.4 ms | 20.6% |
| store | 500 | 0.2 ms | 0.8 ms | 1.7 ms | 18.4% |
| **pipeline** | 500 | 1.2 ms | 3.5 ms | 5.0 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 45.8 ms — the decomposition accounts for about 3% of the measured latency; the remaining 44.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T19:44:58Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/42195 | 209 | 209 | 0/291 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/95703 | 62 | 62 | 0/438 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8778 | 367 | 367 | 0/133 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/23436 | 283 | 283 | 0/217 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0100% | 1/10011 | 358 | 358 | 0/142 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/300 | 475 | 475 | 0/25 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0644% | 4/6216 | 388 | 388 | 0/112 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/45 | 490 | 490 | 0/10 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0898% | 8/8911 | 366 | 366 | 0/134 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/55 | 489 | 489 | 0/11 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 1.7 ms | 4.7 ms | -1.7 ms | 6.7 ms | 5 | 0 | 3.9 ms |
| 1 | adapter | 1000 | 1.2 ms | 3.0 ms | 4.9 ms | -0.8 ms | 7.2 ms | 3 | 0 | 3.9 ms |
| 1 | basyx | 500 | 0.5 ms | 2.8 ms | 4.9 ms | 0.0 ms | 6.6 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.2 ms | 3.8 ms | 5.7 ms | 0.0 ms | 8.3 ms | 0 | 0 | 3.8 ms |
| 2 | basyx | 291 | -0.7 ms | 0.5 ms | 1.3 ms | -7.8 ms | 2.7 ms | 197 | 209 | 4.3 ms |
| 2 | adapter | 438 | 1.2 ms | 2.8 ms | 3.8 ms | -0.9 ms | 9.4 ms | 1 | 62 | 4.3 ms |
| 5 | basyx | 133 | -2.6 ms | -1.1 ms | 0.0 ms | -15.6 ms | 0.6 ms | 131 | 367 | 6.2 ms |
| 5 | adapter | 217 | 1.6 ms | 4.3 ms | 5.2 ms | -10.4 ms | 6.5 ms | 10 | 283 | 6.2 ms |
| 10 | basyx | 142 | -4.9 ms | -2.3 ms | -1.6 ms | -19.4 ms | -0.5 ms | 142 | 358 | 8.0 ms |
| 10 | adapter | 25 | 3.8 ms | 51.9 ms | 57.9 ms | -1.1 ms | 57.9 ms | 1 | 475 | 8.0 ms |
| 20 | basyx | 112 | -11.5 ms | -6.9 ms | -3.8 ms | -18.2 ms | 0.5 ms | 111 | 388 | 13.8 ms |
| 20 | adapter | 10 | 3.1 ms | 139.3 ms | 139.3 ms | -1.6 ms | 139.3 ms | 1 | 490 | 13.8 ms |
| 50 | basyx | 134 | -109.4 ms | -32.9 ms | -13.9 ms | -153.8 ms | -13.9 ms | 134 | 366 | 111.6 ms |
| 50 | adapter | 11 | 61.3 ms | 277.7 ms | 277.7 ms | -33.3 ms | 277.7 ms | 3 | 489 | 111.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.7% |
| reconstruct | 1000 | 0.8 ms | 1.8 ms | 2.1 ms | 56.0% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.3 ms | 0.5 ms | 1.2 ms | 23.9% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 18.2% |
| **pipeline** | 1000 | 1.4 ms | 2.6 ms | 3.4 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 501 | 0.8 ms | 1.8 ms | 2.0 ms | 55.8% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 501 | 0.3 ms | 0.5 ms | 0.8 ms | 24.2% |
| store | 501 | 0.3 ms | 0.4 ms | 0.5 ms | 18.1% |
| **pipeline** | 501 | 1.4 ms | 2.5 ms | 3.1 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.7% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.0 ms | 54.8% |
| handoff | 500 | 0.0 ms | 0.1 ms | 0.4 ms | 1.0% |
| publish | 500 | 0.3 ms | 0.6 ms | 1.2 ms | 23.4% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 19.1% |
| **pipeline** | 500 | 1.4 ms | 2.6 ms | 3.4 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.4 ms | 51.5% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.1 ms | 4.5% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.2 ms | 22.5% |
| store | 500 | 0.3 ms | 0.6 ms | 1.6 ms | 20.0% |
| **pipeline** | 500 | 1.7 ms | 3.3 ms | 3.9 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.2 ms | 52.2% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.0 ms | 4.8% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.6 ms | 22.5% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 19.3% |
| **pipeline** | 500 | 1.8 ms | 3.3 ms | 3.9 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 3.8 ms — the decomposition accounts for about 46% of the measured latency; the remaining 2.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.4 ms | 54.9% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.4 ms | 3.7% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.1 ms | 21.4% |
| store | 500 | 0.3 ms | 0.6 ms | 1.1 ms | 18.8% |
| **pipeline** | 500 | 1.5 ms | 3.2 ms | 4.2 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 3.1 ms — the decomposition accounts for about 50% of the measured latency; the remaining 1.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 2.8 ms | 57.8% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.6 ms | 3.0% |
| publish | 500 | 0.2 ms | 0.9 ms | 2.0 ms | 20.9% |
| store | 500 | 0.2 ms | 0.6 ms | 1.2 ms | 17.3% |
| **pipeline** | 500 | 1.2 ms | 3.6 ms | 5.1 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 61.3 ms — the decomposition accounts for about 2% of the measured latency; the remaining 60.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

