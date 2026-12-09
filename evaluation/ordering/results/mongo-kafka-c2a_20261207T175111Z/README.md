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

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T17:51:11Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/37950 | 224 | 224 | 0/276 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/68265 | 130 | 130 | 0/370 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6441 | 386 | 386 | 0/114 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/20503 | 297 | 297 | 0/203 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0280% | 3/10731 | 353 | 353 | 0/147 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/496 | 468 | 468 | 0/32 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0594% | 3/5050 | 399 | 399 | 0/101 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/66 | 488 | 488 | 0/12 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1879% | 21/11175 | 350 | 350 | 0/150 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/45 | 490 | 490 | 0/10 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.8 ms | 4.6 ms | 7.8 ms | 0.0 ms | 15.6 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 1.8 ms | 3.7 ms | 7.1 ms | 0.0 ms | 15.6 ms | 0 | 0 | 3.7 ms |
| 1 | basyx | 500 | 1.4 ms | 3.8 ms | 6.8 ms | -3.8 ms | 9.3 ms | 1 | 0 | 3.6 ms |
| 1 | adapter | 500 | 1.4 ms | 4.0 ms | 6.8 ms | 0.0 ms | 9.3 ms | 0 | 0 | 3.6 ms |
| 2 | basyx | 276 | 1.1 ms | 2.4 ms | 5.3 ms | -11.5 ms | 14.9 ms | 56 | 224 | 4.2 ms |
| 2 | adapter | 370 | 1.6 ms | 3.9 ms | 6.7 ms | -0.7 ms | 17.4 ms | 1 | 130 | 4.2 ms |
| 5 | basyx | 114 | -1.6 ms | 3.2 ms | 40.5 ms | -20.1 ms | 45.6 ms | 103 | 386 | 6.7 ms |
| 5 | adapter | 203 | 2.2 ms | 5.6 ms | 47.1 ms | -12.2 ms | 50.0 ms | 6 | 297 | 6.7 ms |
| 10 | basyx | 147 | -5.4 ms | -1.6 ms | 19.9 ms | -12.8 ms | 22.7 ms | 142 | 353 | 7.9 ms |
| 10 | adapter | 32 | 3.7 ms | 18.6 ms | 25.6 ms | 0.0 ms | 25.6 ms | 0 | 468 | 7.9 ms |
| 20 | basyx | 101 | -8.8 ms | 27.6 ms | 37.5 ms | -16.3 ms | 37.5 ms | 92 | 399 | 12.3 ms |
| 20 | adapter | 12 | 6.2 ms | 65.9 ms | 65.9 ms | -2.7 ms | 65.9 ms | 1 | 488 | 12.3 ms |
| 50 | basyx | 150 | -14.9 ms | 107.6 ms | 119.4 ms | -26.5 ms | 119.9 ms | 92 | 350 | 22.8 ms |
| 50 | adapter | 10 | 16.5 ms | 145.4 ms | 145.4 ms | 1.1 ms | 145.4 ms | 0 | 490 | 22.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 1000 | 0.8 ms | 1.6 ms | 1.9 ms | 41.2% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.7 ms | 1.3 ms | 1.8 ms | 33.8% |
| store | 1000 | 0.4 ms | 0.9 ms | 2.2 ms | 23.4% |
| **pipeline** | 1000 | 2.0 ms | 3.3 ms | 4.9 ms | 100% |

Pipeline p50 2.0 ms of end-to-end p50 1.8 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 2.6 ms | 48.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.9 ms | 27.5% |
| store | 500 | 0.4 ms | 0.5 ms | 1.7 ms | 22.2% |
| **pipeline** | 500 | 1.6 ms | 2.7 ms | 4.2 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 2.2 ms | 44.1% |
| handoff | 500 | 0.0 ms | 0.7 ms | 1.1 ms | 5.1% |
| publish | 500 | 0.5 ms | 0.9 ms | 1.2 ms | 26.7% |
| store | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 22.6% |
| **pipeline** | 500 | 2.0 ms | 3.3 ms | 6.0 ms | 100% |

Pipeline p50 2.0 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 2.1 ms | 2.6 ms | 45.7% |
| handoff | 500 | 0.0 ms | 0.8 ms | 1.5 ms | 7.3% |
| publish | 500 | 0.5 ms | 1.1 ms | 2.8 ms | 25.1% |
| store | 500 | 0.4 ms | 0.8 ms | 1.4 ms | 20.4% |
| **pipeline** | 500 | 2.2 ms | 3.7 ms | 41.7 ms | 100% |

Pipeline p50 2.2 ms of end-to-end p50 2.2 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 1.0 ms | 2.3 ms | 2.8 ms | 48.9% |
| handoff | 500 | 0.0 ms | 0.7 ms | 1.1 ms | 6.1% |
| publish | 500 | 0.5 ms | 1.1 ms | 1.5 ms | 23.3% |
| store | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 20.3% |
| **pipeline** | 500 | 2.3 ms | 4.0 ms | 4.6 ms | 100% |

Pipeline p50 2.3 ms of end-to-end p50 3.7 ms — the decomposition accounts for about 61% of the measured latency; the remaining 1.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 2.0 ms | 2.7 ms | 51.9% |
| handoff | 500 | 0.0 ms | 0.7 ms | 1.2 ms | 4.7% |
| publish | 500 | 0.4 ms | 1.0 ms | 1.6 ms | 22.5% |
| store | 500 | 0.3 ms | 0.8 ms | 1.1 ms | 19.6% |
| **pipeline** | 500 | 1.8 ms | 3.9 ms | 4.8 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 6.2 ms — the decomposition accounts for about 30% of the measured latency; the remaining 4.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 3.3 ms | 52.6% |
| handoff | 500 | 0.0 ms | 0.7 ms | 2.3 ms | 4.5% |
| publish | 500 | 0.3 ms | 1.2 ms | 2.8 ms | 22.3% |
| store | 500 | 0.3 ms | 0.9 ms | 1.9 ms | 19.4% |
| **pipeline** | 500 | 1.5 ms | 4.7 ms | 7.6 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 16.5 ms — the decomposition accounts for about 9% of the measured latency; the remaining 15.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T17:53:33Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/38226 | 223 | 223 | 0/277 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/76636 | 108 | 108 | 0/392 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/10153 | 357 | 357 | 0/143 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/23871 | 281 | 281 | 0/219 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0251% | 3/11935 | 345 | 345 | 0/155 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/171 | 481 | 481 | 0/19 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0366% | 2/5460 | 395 | 395 | 0/105 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/55 | 489 | 489 | 0/11 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1179% | 8/6786 | 383 | 383 | 0/117 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/21 | 493 | 493 | 0/7 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.9 ms | 2.1 ms | 5.4 ms | -3.1 ms | 9.5 ms | 6 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 1.2 ms | 3.2 ms | 5.4 ms | -1.4 ms | 9.5 ms | 4 | 0 | 3.8 ms |
| 1 | basyx | 500 | 0.8 ms | 2.1 ms | 4.9 ms | -1.3 ms | 7.0 ms | 1 | 0 | 3.9 ms |
| 1 | adapter | 500 | 1.2 ms | 3.2 ms | 5.4 ms | 0.0 ms | 7.5 ms | 0 | 0 | 3.9 ms |
| 2 | basyx | 277 | -0.5 ms | 0.9 ms | 1.3 ms | -8.9 ms | 3.0 ms | 141 | 223 | 4.3 ms |
| 2 | adapter | 392 | 1.3 ms | 3.4 ms | 5.9 ms | -8.4 ms | 12.8 ms | 2 | 108 | 4.3 ms |
| 5 | basyx | 143 | -2.4 ms | 0.0 ms | 1.0 ms | -10.4 ms | 1.6 ms | 135 | 357 | 6.1 ms |
| 5 | adapter | 219 | 2.0 ms | 5.0 ms | 7.3 ms | -1.8 ms | 7.8 ms | 7 | 281 | 6.1 ms |
| 10 | basyx | 155 | -5.7 ms | -1.0 ms | 9.5 ms | -21.6 ms | 12.6 ms | 150 | 345 | 8.4 ms |
| 10 | adapter | 19 | 2.8 ms | 31.0 ms | 31.0 ms | -11.8 ms | 31.0 ms | 5 | 481 | 8.4 ms |
| 20 | basyx | 105 | -11.0 ms | -7.2 ms | -4.1 ms | -15.7 ms | 1.1 ms | 104 | 395 | 12.3 ms |
| 20 | adapter | 11 | 16.6 ms | 207.9 ms | 207.9 ms | -2.9 ms | 207.9 ms | 3 | 489 | 12.3 ms |
| 50 | basyx | 117 | -70.7 ms | -23.5 ms | -15.7 ms | -83.2 ms | -15.6 ms | 117 | 383 | 72.6 ms |
| 50 | adapter | 7 | -2.1 ms | 153.9 ms | 153.9 ms | -49.6 ms | 153.9 ms | 4 | 493 | 72.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 1.9% |
| reconstruct | 1000 | 0.8 ms | 1.8 ms | 2.2 ms | 53.5% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 2.0 ms | 25.3% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 19.1% |
| **pipeline** | 1000 | 1.5 ms | 2.8 ms | 3.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.9% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.0 ms | 54.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 24.7% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 19.1% |
| **pipeline** | 500 | 1.5 ms | 2.7 ms | 3.2 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.3 ms | 53.3% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.6 ms | 1.9% |
| publish | 500 | 0.4 ms | 0.6 ms | 1.0 ms | 23.4% |
| store | 500 | 0.3 ms | 0.5 ms | 0.9 ms | 19.6% |
| **pipeline** | 500 | 1.5 ms | 2.9 ms | 4.1 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.7% |
| reconstruct | 500 | 0.8 ms | 2.0 ms | 2.5 ms | 50.8% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.8 ms | 4.4% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.5 ms | 23.3% |
| store | 500 | 0.3 ms | 0.6 ms | 1.0 ms | 19.8% |
| **pipeline** | 500 | 1.8 ms | 3.2 ms | 4.0 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 2.0 ms — the decomposition accounts for about 87% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.4 ms | 50.0% |
| handoff | 500 | 0.0 ms | 0.7 ms | 2.1 ms | 5.9% |
| publish | 500 | 0.4 ms | 0.9 ms | 2.2 ms | 23.4% |
| store | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 19.3% |
| **pipeline** | 500 | 2.0 ms | 3.7 ms | 4.6 ms | 100% |

Pipeline p50 2.0 ms of end-to-end p50 2.8 ms — the decomposition accounts for about 71% of the measured latency; the remaining 0.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.2 ms | 53.4% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.4 ms | 4.0% |
| publish | 500 | 0.3 ms | 0.9 ms | 2.1 ms | 22.3% |
| store | 500 | 0.3 ms | 0.5 ms | 1.0 ms | 19.2% |
| **pipeline** | 500 | 1.5 ms | 3.3 ms | 4.2 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 16.6 ms — the decomposition accounts for about 9% of the measured latency; the remaining 15.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 2.7 ms | 55.6% |
| handoff | 500 | 0.0 ms | 0.4 ms | 1.3 ms | 2.9% |
| publish | 500 | 0.3 ms | 0.9 ms | 1.7 ms | 21.5% |
| store | 500 | 0.2 ms | 0.6 ms | 1.3 ms | 18.8% |
| **pipeline** | 500 | 1.3 ms | 3.3 ms | 5.1 ms | 100% |

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T17:55:51Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/42486 | 208 | 208 | 0/292 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/78210 | 104 | 104 | 0/396 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/9045 | 365 | 365 | 0/135 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/22155 | 289 | 289 | 0/211 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8515 | 369 | 369 | 0/131 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/136 | 483 | 483 | 0/17 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0761% | 4/5253 | 397 | 397 | 0/103 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/91 | 486 | 486 | 0/14 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0161% | 1/6216 | 388 | 388 | 0/112 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/45 | 490 | 490 | 0/10 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.6 ms | 3.6 ms | 5.8 ms | 0.0 ms | 11.4 ms | 0 | 0 | 3.6 ms |
| 1 | adapter | 1000 | 1.2 ms | 4.2 ms | 6.1 ms | 0.0 ms | 9.4 ms | 0 | 0 | 3.6 ms |
| 1 | basyx | 500 | 0.5 ms | 1.6 ms | 4.2 ms | -2.0 ms | 9.5 ms | 3 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.2 ms | 2.9 ms | 5.7 ms | -1.2 ms | 10.1 ms | 3 | 0 | 3.8 ms |
| 2 | basyx | 292 | -0.6 ms | 0.7 ms | 2.9 ms | -5.3 ms | 4.2 ms | 170 | 208 | 4.3 ms |
| 2 | adapter | 396 | 1.2 ms | 3.0 ms | 4.0 ms | -2.7 ms | 6.7 ms | 3 | 104 | 4.3 ms |
| 5 | basyx | 135 | -2.4 ms | -0.8 ms | 0.0 ms | -12.5 ms | 0.5 ms | 133 | 365 | 5.9 ms |
| 5 | adapter | 211 | 1.6 ms | 4.4 ms | 5.5 ms | -2.1 ms | 6.0 ms | 5 | 289 | 5.9 ms |
| 10 | basyx | 131 | -5.1 ms | -2.3 ms | 1.2 ms | -12.8 ms | 1.8 ms | 128 | 369 | 7.8 ms |
| 10 | adapter | 17 | 4.0 ms | 65.2 ms | 65.2 ms | -1.1 ms | 65.2 ms | 2 | 483 | 7.8 ms |
| 20 | basyx | 103 | -9.1 ms | -4.2 ms | -1.0 ms | -12.5 ms | 0.0 ms | 102 | 397 | 10.7 ms |
| 20 | adapter | 14 | 9.9 ms | 225.2 ms | 225.2 ms | -0.5 ms | 225.2 ms | 1 | 486 | 10.7 ms |
| 50 | basyx | 112 | -59.1 ms | -34.2 ms | -32.0 ms | -88.5 ms | -24.7 ms | 112 | 388 | 60.6 ms |
| 50 | adapter | 10 | 139.2 ms | 222.5 ms | 222.5 ms | -13.5 ms | 222.5 ms | 2 | 490 | 60.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 2.0% |
| reconstruct | 1000 | 0.8 ms | 1.8 ms | 2.1 ms | 54.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 1.5 ms | 24.5% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 18.7% |
| **pipeline** | 1000 | 1.4 ms | 2.7 ms | 3.5 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.9% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.0 ms | 55.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.4 ms | 0.6 ms | 1.4 ms | 24.4% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 18.3% |
| **pipeline** | 500 | 1.4 ms | 2.6 ms | 3.2 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.7% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 3.0 ms | 54.4% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.7 ms | 1.8% |
| publish | 500 | 0.3 ms | 0.7 ms | 2.2 ms | 23.7% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 18.3% |
| **pipeline** | 500 | 1.5 ms | 2.8 ms | 3.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.6% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.3 ms | 53.4% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.6 ms | 3.3% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.0 ms | 22.4% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 19.2% |
| **pipeline** | 500 | 1.6 ms | 3.0 ms | 3.7 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.2 ms | 53.1% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.7 ms | 3.9% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.1 ms | 22.0% |
| store | 500 | 0.3 ms | 0.6 ms | 1.2 ms | 19.6% |
| **pipeline** | 500 | 1.7 ms | 3.0 ms | 4.1 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 4.0 ms — the decomposition accounts for about 42% of the measured latency; the remaining 2.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.1 ms | 54.6% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.0 ms | 3.6% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.2 ms | 22.1% |
| store | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 18.6% |
| **pipeline** | 500 | 1.6 ms | 3.0 ms | 3.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 9.9 ms — the decomposition accounts for about 16% of the measured latency; the remaining 8.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 2.5 ms | 57.6% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.7 ms | 1.9% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.3 ms | 21.2% |
| store | 500 | 0.2 ms | 0.5 ms | 0.7 ms | 18.2% |
| **pipeline** | 500 | 1.3 ms | 2.8 ms | 4.4 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 139.2 ms — the decomposition accounts for about 1% of the measured latency; the remaining 137.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T17:58:10Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/41616 | 211 | 211 | 0/289 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/82621 | 93 | 93 | 0/407 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7626 | 376 | 376 | 0/124 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/21115 | 294 | 294 | 0/206 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8256 | 371 | 371 | 0/129 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/231 | 478 | 478 | 0/22 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0547% | 2/3655 | 414 | 414 | 0/86 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/55 | 489 | 489 | 0/11 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1355% | 10/7381 | 378 | 378 | 0/122 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/21 | 493 | 493 | 0/7 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 1.3 ms | 4.3 ms | -1.2 ms | 6.6 ms | 4 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 1.2 ms | 2.7 ms | 5.3 ms | -1.0 ms | 12.1 ms | 3 | 0 | 3.8 ms |
| 1 | basyx | 500 | 0.5 ms | 1.1 ms | 4.2 ms | 0.0 ms | 6.4 ms | 0 | 0 | 3.6 ms |
| 1 | adapter | 500 | 1.1 ms | 2.6 ms | 5.0 ms | 0.0 ms | 11.9 ms | 0 | 0 | 3.6 ms |
| 2 | basyx | 289 | -0.7 ms | 0.5 ms | 1.0 ms | -5.6 ms | 5.2 ms | 189 | 211 | 4.2 ms |
| 2 | adapter | 407 | 1.2 ms | 2.7 ms | 4.2 ms | 0.0 ms | 6.6 ms | 0 | 93 | 4.2 ms |
| 5 | basyx | 124 | -2.3 ms | -1.2 ms | -0.5 ms | -9.5 ms | 1.1 ms | 123 | 376 | 5.9 ms |
| 5 | adapter | 206 | 1.5 ms | 3.3 ms | 4.2 ms | -8.2 ms | 4.8 ms | 8 | 294 | 5.9 ms |
| 10 | basyx | 129 | -5.2 ms | -1.5 ms | 1.0 ms | -11.1 ms | 1.2 ms | 125 | 371 | 7.5 ms |
| 10 | adapter | 22 | 4.5 ms | 57.7 ms | 84.9 ms | -0.5 ms | 84.9 ms | 1 | 478 | 7.5 ms |
| 20 | basyx | 86 | -11.0 ms | -7.3 ms | 1.1 ms | -16.2 ms | 1.1 ms | 85 | 414 | 12.0 ms |
| 20 | adapter | 11 | 18.9 ms | 202.0 ms | 202.0 ms | -5.2 ms | 202.0 ms | 3 | 489 | 12.0 ms |
| 50 | basyx | 122 | -76.9 ms | -28.0 ms | -17.8 ms | -86.2 ms | -17.8 ms | 122 | 378 | 76.3 ms |
| 50 | adapter | 7 | -12.4 ms | 91.7 ms | 91.7 ms | -21.9 ms | 91.7 ms | 5 | 493 | 76.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.2 ms | 1.8% |
| reconstruct | 1000 | 0.8 ms | 1.7 ms | 2.0 ms | 55.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.3 ms | 0.5 ms | 0.7 ms | 23.8% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 18.6% |
| **pipeline** | 1000 | 1.4 ms | 2.5 ms | 3.1 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 1.9 ms | 56.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 23.5% |
| store | 500 | 0.3 ms | 0.4 ms | 0.4 ms | 18.4% |
| **pipeline** | 500 | 1.4 ms | 2.4 ms | 2.7 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.7% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 2.0 ms | 54.9% |
| handoff | 500 | 0.0 ms | 0.1 ms | 0.5 ms | 1.1% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 23.3% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 19.0% |
| **pipeline** | 500 | 1.4 ms | 2.5 ms | 2.9 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.5% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 2.0 ms | 53.5% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.6 ms | 3.2% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.0 ms | 22.6% |
| store | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 19.2% |
| **pipeline** | 500 | 1.5 ms | 2.7 ms | 3.1 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.1 ms | 52.9% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.8 ms | 4.2% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.3 ms | 22.5% |
| store | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 19.0% |
| **pipeline** | 500 | 1.6 ms | 2.9 ms | 3.4 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 4.5 ms — the decomposition accounts for about 36% of the measured latency; the remaining 2.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 2.2 ms | 55.0% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.8 ms | 3.5% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.1 ms | 21.5% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 18.9% |
| **pipeline** | 500 | 1.5 ms | 3.0 ms | 3.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 18.9 ms — the decomposition accounts for about 8% of the measured latency; the remaining 17.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 2.6 ms | 57.4% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.2 ms | 2.8% |
| publish | 500 | 0.2 ms | 0.7 ms | 1.5 ms | 20.7% |
| store | 500 | 0.2 ms | 0.5 ms | 1.0 ms | 18.0% |
| **pipeline** | 500 | 1.2 ms | 3.3 ms | 4.8 ms | 100% |

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T18:00:29Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/41905 | 210 | 210 | 0/290 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/94395 | 65 | 65 | 0/435 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/15051 | 326 | 326 | 0/174 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/27261 | 266 | 266 | 0/234 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0121% | 1/8256 | 371 | 371 | 0/129 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/171 | 481 | 481 | 0/19 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/4371 | 406 | 406 | 0/94 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/66 | 488 | 488 | 0/12 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0692% | 4/5778 | 392 | 392 | 0/108 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/15 | 494 | 494 | 0/6 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 1.1 ms | 2.6 ms | 0.0 ms | 7.2 ms | 0 | 0 | 4.1 ms |
| 1 | adapter | 1000 | 1.2 ms | 2.6 ms | 3.3 ms | 0.0 ms | 7.8 ms | 0 | 0 | 4.1 ms |
| 1 | basyx | 500 | 0.5 ms | 1.4 ms | 3.9 ms | -1.4 ms | 5.0 ms | 1 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.1 ms | 3.0 ms | 5.0 ms | -1.1 ms | 7.1 ms | 1 | 0 | 3.8 ms |
| 2 | basyx | 290 | -1.0 ms | 0.5 ms | 1.5 ms | -6.1 ms | 3.6 ms | 202 | 210 | 4.2 ms |
| 2 | adapter | 435 | 1.3 ms | 3.4 ms | 4.8 ms | -1.6 ms | 6.0 ms | 6 | 65 | 4.2 ms |
| 5 | basyx | 174 | -2.8 ms | -1.2 ms | -0.5 ms | -14.0 ms | -0.5 ms | 174 | 326 | 5.7 ms |
| 5 | adapter | 234 | 1.6 ms | 3.6 ms | 5.1 ms | -3.0 ms | 5.4 ms | 3 | 266 | 5.7 ms |
| 10 | basyx | 129 | -5.5 ms | -2.6 ms | -1.0 ms | -9.7 ms | 0.0 ms | 128 | 371 | 7.6 ms |
| 10 | adapter | 19 | 7.0 ms | 73.6 ms | 73.6 ms | -0.5 ms | 73.6 ms | 1 | 481 | 7.6 ms |
| 20 | basyx | 94 | -10.7 ms | -5.0 ms | -1.0 ms | -15.2 ms | -1.0 ms | 94 | 406 | 13.0 ms |
| 20 | adapter | 12 | 14.4 ms | 192.4 ms | 192.4 ms | 0.0 ms | 192.4 ms | 0 | 488 | 13.0 ms |
| 50 | basyx | 108 | -70.5 ms | -28.9 ms | -26.4 ms | -88.2 ms | -17.3 ms | 108 | 392 | 65.0 ms |
| 50 | adapter | 6 | -3.7 ms | 115.9 ms | 115.9 ms | -26.2 ms | 115.9 ms | 3 | 494 | 65.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.9% |
| reconstruct | 1000 | 0.7 ms | 1.7 ms | 2.0 ms | 56.2% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.3 ms | 0.5 ms | 0.7 ms | 23.3% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 18.4% |
| **pipeline** | 1000 | 1.4 ms | 2.5 ms | 2.8 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 1.9 ms | 54.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 24.3% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 19.0% |
| **pipeline** | 500 | 1.4 ms | 2.5 ms | 3.6 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.7% |
| reconstruct | 500 | 0.7 ms | 1.8 ms | 2.4 ms | 54.2% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.3 ms | 1.2% |
| publish | 500 | 0.3 ms | 0.6 ms | 1.2 ms | 23.8% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 19.2% |
| **pipeline** | 500 | 1.5 ms | 2.7 ms | 3.6 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.1 ms | 52.7% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.6 ms | 3.7% |
| publish | 500 | 0.3 ms | 0.7 ms | 0.9 ms | 22.6% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 19.5% |
| **pipeline** | 500 | 1.6 ms | 2.8 ms | 3.2 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.3 ms | 54.2% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.7 ms | 3.6% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.1 ms | 21.9% |
| store | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 19.0% |
| **pipeline** | 500 | 1.5 ms | 2.9 ms | 3.6 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 7.0 ms — the decomposition accounts for about 22% of the measured latency; the remaining 5.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 2.1 ms | 54.4% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.1 ms | 3.7% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.1 ms | 21.5% |
| store | 500 | 0.3 ms | 0.6 ms | 1.2 ms | 19.1% |
| **pipeline** | 500 | 1.5 ms | 3.1 ms | 3.7 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 14.4 ms — the decomposition accounts for about 10% of the measured latency; the remaining 12.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 2.9 ms | 57.5% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.5 ms | 2.9% |
| publish | 500 | 0.2 ms | 0.8 ms | 1.2 ms | 20.6% |
| store | 500 | 0.2 ms | 0.6 ms | 1.0 ms | 17.9% |
| **pipeline** | 500 | 1.2 ms | 3.2 ms | 4.0 ms | 100% |

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

