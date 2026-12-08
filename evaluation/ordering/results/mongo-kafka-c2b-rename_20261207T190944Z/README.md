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

## mongo-kafka-c2b-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T19:09:44Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/37950 | 224 | 224 | 0/276 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5460 | 395 | 395 | 0/105 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0159% | 2/12561 | 341 | 341 | 0/159 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0359% | 2/5565 | 394 | 394 | 0/106 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1019% | 12/11781 | 346 | 346 | 0/154 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.9 ms | 5.1 ms | 8.3 ms | -1.2 ms | 16.4 ms | 1 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 1.9 ms | 4.7 ms | 8.3 ms | -1.2 ms | 16.4 ms | 1 | 0 | 3.8 ms |
| 1 | basyx | 500 | 1.5 ms | 5.1 ms | 6.8 ms | 0.0 ms | 8.0 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.5 ms | 5.0 ms | 6.8 ms | 0.0 ms | 8.6 ms | 0 | 0 | 3.7 ms |
| 2 | basyx | 276 | 1.1 ms | 3.1 ms | 6.5 ms | -6.8 ms | 16.6 ms | 56 | 224 | 4.5 ms |
| 2 | adapter | 500 | 2.1 ms | 5.6 ms | 8.2 ms | -0.5 ms | 33.9 ms | 1 | 0 | 4.5 ms |
| 5 | basyx | 105 | -1.6 ms | 0.0 ms | 3.2 ms | -4.6 ms | 4.7 ms | 98 | 395 | 6.7 ms |
| 5 | adapter | 500 | 3.9 ms | 6.5 ms | 7.5 ms | 0.6 ms | 8.4 ms | 0 | 0 | 6.7 ms |
| 10 | basyx | 159 | -5.3 ms | 1.6 ms | 25.3 ms | -12.0 ms | 26.2 ms | 150 | 341 | 8.7 ms |
| 10 | adapter | 500 | 42.9 ms | 121.0 ms | 150.5 ms | 1.6 ms | 158.2 ms | 0 | 0 | 8.7 ms |
| 20 | basyx | 106 | -10.6 ms | 9.5 ms | 33.6 ms | -16.6 ms | 33.9 ms | 97 | 394 | 13.9 ms |
| 20 | adapter | 500 | 164.3 ms | 221.9 ms | 228.4 ms | 2.1 ms | 232.6 ms | 0 | 0 | 13.9 ms |
| 50 | basyx | 154 | -15.0 ms | 50.7 ms | 56.1 ms | -24.9 ms | 57.2 ms | 134 | 346 | 20.2 ms |
| 50 | adapter | 500 | 60.7 ms | 107.2 ms | 112.0 ms | 2.9 ms | 113.4 ms | 0 | 0 | 20.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 1000 | 0.8 ms | 1.7 ms | 2.7 ms | 41.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.7 ms | 1.3 ms | 2.2 ms | 34.8% |
| store | 1000 | 0.4 ms | 0.9 ms | 2.4 ms | 22.3% |
| **pipeline** | 1000 | 2.1 ms | 3.6 ms | 5.2 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 1.9 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.0 ms | 0.1 ms | 1.7% |
| reconstruct | 501 | 0.8 ms | 1.7 ms | 2.0 ms | 48.1% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 501 | 0.5 ms | 0.7 ms | 1.1 ms | 28.5% |
| store | 501 | 0.4 ms | 0.6 ms | 0.7 ms | 21.5% |
| **pipeline** | 501 | 1.7 ms | 2.8 ms | 3.7 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.3 ms | 43.7% |
| handoff | 500 | 0.0 ms | 0.7 ms | 1.7 ms | 5.3% |
| publish | 500 | 0.6 ms | 1.0 ms | 3.8 ms | 27.9% |
| store | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 21.7% |
| **pipeline** | 500 | 2.1 ms | 3.8 ms | 11.1 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 2.1 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.9 ms | 2.1 ms | 2.8 ms | 47.2% |
| handoff | 500 | 0.0 ms | 0.8 ms | 1.2 ms | 7.0% |
| publish | 500 | 0.5 ms | 1.0 ms | 1.8 ms | 24.3% |
| store | 500 | 0.4 ms | 0.7 ms | 1.0 ms | 20.0% |
| **pipeline** | 500 | 2.2 ms | 3.7 ms | 4.9 ms | 100% |

Pipeline p50 2.2 ms of end-to-end p50 3.9 ms — the decomposition accounts for about 56% of the measured latency; the remaining 1.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 1.0 ms | 2.3 ms | 3.2 ms | 48.6% |
| handoff | 500 | 0.0 ms | 0.9 ms | 1.7 ms | 6.5% |
| publish | 500 | 0.5 ms | 1.1 ms | 2.3 ms | 23.4% |
| store | 500 | 0.5 ms | 0.8 ms | 1.3 ms | 20.0% |
| **pipeline** | 500 | 2.4 ms | 4.3 ms | 6.2 ms | 100% |

Pipeline p50 2.4 ms of end-to-end p50 42.9 ms — the decomposition accounts for about 6% of the measured latency; the remaining 40.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.7 ms | 50.1% |
| handoff | 500 | 0.0 ms | 0.9 ms | 2.3 ms | 5.7% |
| publish | 500 | 0.4 ms | 1.2 ms | 2.3 ms | 23.0% |
| store | 500 | 0.4 ms | 0.8 ms | 1.3 ms | 20.0% |
| **pipeline** | 500 | 2.0 ms | 4.2 ms | 5.3 ms | 100% |

Pipeline p50 2.0 ms of end-to-end p50 164.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 162.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 2.0 ms | 4.1 ms | 52.9% |
| handoff | 500 | 0.0 ms | 1.0 ms | 1.8 ms | 4.5% |
| publish | 500 | 0.3 ms | 1.4 ms | 2.1 ms | 22.5% |
| store | 500 | 0.3 ms | 1.0 ms | 1.9 ms | 18.9% |
| **pipeline** | 500 | 1.6 ms | 5.0 ms | 7.2 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 60.7 ms — the decomposition accounts for about 3% of the measured latency; the remaining 59.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T19:12:09Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/37950 | 224 | 224 | 0/276 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7260 | 379 | 379 | 0/121 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0135% | 1/7381 | 378 | 378 | 0/122 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0280% | 2/7140 | 380 | 380 | 0/120 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1599% | 13/8128 | 372 | 372 | 0/128 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.0 ms | 3.0 ms | 6.2 ms | -1.4 ms | 7.8 ms | 6 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 1.1 ms | 3.3 ms | 6.5 ms | -0.6 ms | 8.5 ms | 4 | 0 | 3.8 ms |
| 1 | basyx | 500 | 1.0 ms | 4.4 ms | 5.9 ms | -1.0 ms | 8.5 ms | 4 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.1 ms | 4.6 ms | 6.7 ms | -0.5 ms | 10.1 ms | 2 | 0 | 3.8 ms |
| 2 | basyx | 276 | 0.4 ms | 1.6 ms | 4.5 ms | -11.8 ms | 6.7 ms | 100 | 224 | 4.3 ms |
| 2 | adapter | 500 | 1.6 ms | 4.3 ms | 6.9 ms | -8.0 ms | 8.3 ms | 3 | 0 | 4.3 ms |
| 5 | basyx | 121 | -1.9 ms | -0.7 ms | -0.5 ms | -11.1 ms | 0.0 ms | 120 | 379 | 6.3 ms |
| 5 | adapter | 500 | 3.1 ms | 5.7 ms | 6.9 ms | -6.6 ms | 9.3 ms | 6 | 0 | 6.3 ms |
| 10 | basyx | 122 | -5.6 ms | -0.6 ms | 7.5 ms | -10.8 ms | 10.3 ms | 117 | 378 | 8.6 ms |
| 10 | adapter | 500 | 88.6 ms | 124.9 ms | 127.3 ms | 1.4 ms | 129.9 ms | 0 | 0 | 8.6 ms |
| 20 | basyx | 120 | -11.5 ms | -2.1 ms | 1.6 ms | -19.3 ms | 2.1 ms | 117 | 380 | 14.1 ms |
| 20 | adapter | 500 | 210.6 ms | 264.1 ms | 265.4 ms | 2.4 ms | 266.3 ms | 0 | 0 | 14.1 ms |
| 50 | basyx | 128 | -55.2 ms | -19.4 ms | -16.7 ms | -94.7 ms | -16.6 ms | 128 | 372 | 57.9 ms |
| 50 | adapter | 500 | 194.3 ms | 284.7 ms | 297.1 ms | 2.8 ms | 298.5 ms | 0 | 0 | 57.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.9% |
| reconstruct | 1000 | 0.8 ms | 1.7 ms | 2.0 ms | 53.1% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.9 ms | 25.5% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.7 ms | 19.4% |
| **pipeline** | 1000 | 1.5 ms | 2.6 ms | 3.7 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.0 ms | 0.2 ms | 1.9% |
| reconstruct | 501 | 0.8 ms | 1.8 ms | 2.1 ms | 54.4% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 501 | 0.4 ms | 0.6 ms | 0.7 ms | 24.9% |
| store | 501 | 0.3 ms | 0.4 ms | 0.5 ms | 18.6% |
| **pipeline** | 501 | 1.5 ms | 2.6 ms | 3.0 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.7% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.3 ms | 51.0% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.5 ms | 2.9% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.9 ms | 24.9% |
| store | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 19.6% |
| **pipeline** | 500 | 1.6 ms | 3.0 ms | 3.7 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.9 ms | 50.1% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.4 ms | 5.4% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.5 ms | 23.2% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 19.9% |
| **pipeline** | 500 | 1.8 ms | 3.3 ms | 4.3 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 3.1 ms — the decomposition accounts for about 59% of the measured latency; the remaining 1.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.4 ms | 49.8% |
| handoff | 500 | 0.0 ms | 0.6 ms | 2.0 ms | 6.0% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.2 ms | 22.9% |
| store | 500 | 0.4 ms | 0.7 ms | 1.8 ms | 20.0% |
| **pipeline** | 500 | 2.0 ms | 3.5 ms | 5.4 ms | 100% |

Pipeline p50 2.0 ms of end-to-end p50 88.6 ms — the decomposition accounts for about 2% of the measured latency; the remaining 86.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.6 ms | 54.0% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.1 ms | 3.8% |
| publish | 500 | 0.3 ms | 0.9 ms | 1.5 ms | 22.2% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 18.8% |
| **pipeline** | 500 | 1.6 ms | 3.6 ms | 4.2 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 210.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 209.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.7 ms | 1.9 ms | 3.2 ms | 55.8% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.4 ms | 3.3% |
| publish | 500 | 0.3 ms | 1.0 ms | 1.3 ms | 21.2% |
| store | 500 | 0.2 ms | 0.8 ms | 1.7 ms | 18.7% |
| **pipeline** | 500 | 1.3 ms | 3.9 ms | 5.6 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 194.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 193.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T19:14:29Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/37950 | 224 | 224 | 0/276 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8256 | 371 | 371 | 0/129 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0381% | 3/7875 | 374 | 374 | 0/126 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0644% | 4/6216 | 388 | 388 | 0/112 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0946% | 11/11628 | 347 | 347 | 0/153 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.6 ms | 1.6 ms | 4.2 ms | -3.1 ms | 12.5 ms | 6 | 0 | 4.0 ms |
| 1 | adapter | 1000 | 1.2 ms | 2.7 ms | 5.1 ms | -2.3 ms | 13.0 ms | 5 | 0 | 4.0 ms |
| 1 | basyx | 500 | 0.8 ms | 3.0 ms | 5.6 ms | -1.5 ms | 6.5 ms | 4 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.2 ms | 3.5 ms | 6.1 ms | -1.5 ms | 7.6 ms | 4 | 0 | 3.7 ms |
| 2 | basyx | 276 | 0.0 ms | 1.0 ms | 2.3 ms | -6.4 ms | 3.5 ms | 133 | 224 | 4.3 ms |
| 2 | adapter | 500 | 1.4 ms | 3.5 ms | 4.8 ms | -1.3 ms | 9.2 ms | 1 | 0 | 4.3 ms |
| 5 | basyx | 129 | -2.6 ms | -0.5 ms | 0.5 ms | -9.8 ms | 1.0 ms | 123 | 371 | 6.6 ms |
| 5 | adapter | 500 | 2.9 ms | 69.0 ms | 106.8 ms | -1.5 ms | 113.7 ms | 3 | 0 | 6.6 ms |
| 10 | basyx | 126 | -5.8 ms | -2.6 ms | -0.6 ms | -12.0 ms | -0.5 ms | 126 | 374 | 8.4 ms |
| 10 | adapter | 500 | 57.3 ms | 123.2 ms | 125.4 ms | 0.0 ms | 127.0 ms | 0 | 0 | 8.4 ms |
| 20 | basyx | 112 | -9.9 ms | -3.9 ms | -1.5 ms | -14.6 ms | -0.5 ms | 112 | 388 | 12.3 ms |
| 20 | adapter | 500 | 209.7 ms | 257.8 ms | 262.1 ms | 1.0 ms | 263.9 ms | 0 | 0 | 12.3 ms |
| 50 | basyx | 153 | -44.9 ms | -22.2 ms | -21.5 ms | -86.3 ms | -20.5 ms | 153 | 347 | 50.2 ms |
| 50 | adapter | 500 | 226.5 ms | 282.8 ms | 294.5 ms | 1.6 ms | 296.8 ms | 0 | 0 | 50.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 1000 | 0.8 ms | 1.7 ms | 2.0 ms | 55.2% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.5 ms | 0.7 ms | 24.5% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 18.4% |
| **pipeline** | 1000 | 1.4 ms | 2.6 ms | 3.4 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 501 | 0.8 ms | 1.7 ms | 2.0 ms | 53.8% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 501 | 0.4 ms | 0.6 ms | 0.7 ms | 25.5% |
| store | 501 | 0.3 ms | 0.4 ms | 0.6 ms | 18.7% |
| **pipeline** | 501 | 1.5 ms | 2.5 ms | 2.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.9 ms | 53.9% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.5 ms | 1.6% |
| publish | 500 | 0.4 ms | 0.6 ms | 1.1 ms | 23.8% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 19.2% |
| **pipeline** | 500 | 1.5 ms | 2.8 ms | 4.2 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.3 ms | 51.7% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.8 ms | 4.5% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.2 ms | 22.9% |
| store | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 19.5% |
| **pipeline** | 500 | 1.7 ms | 3.0 ms | 3.8 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 2.9 ms — the decomposition accounts for about 61% of the measured latency; the remaining 1.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.4 ms | 52.9% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.9 ms | 4.5% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.6 ms | 22.2% |
| store | 500 | 0.3 ms | 0.6 ms | 1.2 ms | 19.0% |
| **pipeline** | 500 | 1.7 ms | 3.5 ms | 5.5 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 57.3 ms — the decomposition accounts for about 3% of the measured latency; the remaining 55.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.3 ms | 55.3% |
| handoff | 500 | 0.0 ms | 0.4 ms | 1.1 ms | 3.5% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.3 ms | 21.6% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 18.5% |
| **pipeline** | 500 | 1.6 ms | 3.0 ms | 4.5 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 209.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 208.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 2.7 ms | 57.9% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.3 ms | 2.7% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.1 ms | 20.3% |
| store | 500 | 0.2 ms | 0.7 ms | 1.4 ms | 18.1% |
| **pipeline** | 500 | 1.2 ms | 3.2 ms | 4.4 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 226.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 225.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T19:16:49Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/36046 | 231 | 231 | 0/269 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/10585 | 354 | 354 | 0/146 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0098% | 1/10153 | 357 | 357 | 0/143 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0790% | 5/6328 | 387 | 387 | 0/113 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0629% | 8/12720 | 340 | 340 | 0/160 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 1.8 ms | 4.7 ms | -7.7 ms | 12.8 ms | 6 | 0 | 3.9 ms |
| 1 | adapter | 1000 | 1.2 ms | 3.1 ms | 5.0 ms | -1.6 ms | 13.5 ms | 4 | 0 | 3.9 ms |
| 1 | basyx | 500 | 0.5 ms | 3.3 ms | 5.2 ms | -4.3 ms | 7.5 ms | 2 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.2 ms | 3.9 ms | 5.9 ms | -0.7 ms | 7.9 ms | 1 | 0 | 3.8 ms |
| 2 | basyx | 269 | 0.0 ms | 0.7 ms | 3.2 ms | -7.1 ms | 9.0 ms | 130 | 231 | 4.4 ms |
| 2 | adapter | 500 | 1.4 ms | 3.6 ms | 6.1 ms | -0.9 ms | 10.8 ms | 3 | 0 | 4.4 ms |
| 5 | basyx | 146 | -2.5 ms | -1.0 ms | 0.0 ms | -6.1 ms | 0.7 ms | 144 | 354 | 6.0 ms |
| 5 | adapter | 500 | 2.7 ms | 5.3 ms | 6.9 ms | -0.7 ms | 9.5 ms | 1 | 0 | 6.0 ms |
| 10 | basyx | 143 | -5.3 ms | -2.3 ms | -0.5 ms | -10.7 ms | 0.6 ms | 142 | 357 | 8.0 ms |
| 10 | adapter | 500 | 77.0 ms | 103.7 ms | 106.7 ms | 2.1 ms | 108.4 ms | 0 | 0 | 8.0 ms |
| 20 | basyx | 113 | -10.6 ms | -5.7 ms | -4.0 ms | -16.4 ms | 0.0 ms | 112 | 387 | 13.0 ms |
| 20 | adapter | 500 | 220.8 ms | 268.6 ms | 274.2 ms | 2.6 ms | 276.6 ms | 0 | 0 | 13.0 ms |
| 50 | basyx | 160 | -100.5 ms | -24.4 ms | -23.5 ms | -153.3 ms | -18.9 ms | 160 | 340 | 102.5 ms |
| 50 | adapter | 500 | 184.8 ms | 291.3 ms | 299.7 ms | 1.0 ms | 304.7 ms | 0 | 0 | 102.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.7% |
| reconstruct | 1000 | 0.8 ms | 1.8 ms | 2.1 ms | 55.6% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.3 ms | 0.5 ms | 0.7 ms | 24.0% |
| store | 1000 | 0.3 ms | 0.4 ms | 1.1 ms | 18.6% |
| **pipeline** | 1000 | 1.4 ms | 2.6 ms | 3.6 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.0 ms | 0.1 ms | 1.7% |
| reconstruct | 501 | 0.8 ms | 1.7 ms | 2.0 ms | 55.1% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 501 | 0.3 ms | 0.5 ms | 0.9 ms | 24.6% |
| store | 501 | 0.3 ms | 0.4 ms | 0.6 ms | 18.4% |
| **pipeline** | 501 | 1.4 ms | 2.5 ms | 3.3 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.6% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.0 ms | 54.0% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.6 ms | 1.8% |
| publish | 500 | 0.3 ms | 0.6 ms | 1.6 ms | 23.7% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 18.9% |
| **pipeline** | 500 | 1.4 ms | 2.7 ms | 3.7 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.5 ms | 51.8% |
| handoff | 500 | 0.0 ms | 0.4 ms | 1.3 ms | 4.3% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.5 ms | 22.9% |
| store | 500 | 0.3 ms | 0.5 ms | 1.5 ms | 19.6% |
| **pipeline** | 500 | 1.6 ms | 3.1 ms | 4.2 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 2.7 ms — the decomposition accounts for about 61% of the measured latency; the remaining 1.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.5 ms | 53.3% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.9 ms | 4.2% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.2 ms | 22.4% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 18.8% |
| **pipeline** | 500 | 1.7 ms | 3.2 ms | 4.3 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 77.0 ms — the decomposition accounts for about 2% of the measured latency; the remaining 75.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 3.1 ms | 54.9% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.5 ms | 4.1% |
| publish | 500 | 0.3 ms | 0.9 ms | 1.4 ms | 21.4% |
| store | 500 | 0.2 ms | 0.6 ms | 0.9 ms | 18.2% |
| **pipeline** | 500 | 1.5 ms | 3.3 ms | 5.4 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 220.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 219.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.7 ms | 1.8 ms | 3.1 ms | 56.2% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.6 ms | 3.1% |
| publish | 500 | 0.3 ms | 0.9 ms | 1.4 ms | 21.2% |
| store | 500 | 0.2 ms | 0.6 ms | 2.5 ms | 18.5% |
| **pipeline** | 500 | 1.3 ms | 3.8 ms | 5.2 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 184.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 183.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T19:19:09Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/37950 | 224 | 224 | 0/276 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7021 | 381 | 381 | 0/119 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0212% | 2/9453 | 362 | 362 | 0/138 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0491% | 3/6105 | 389 | 389 | 0/111 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0817% | 10/12246 | 343 | 343 | 0/157 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 1.9 ms | 4.9 ms | -7.9 ms | 8.4 ms | 6 | 0 | 3.9 ms |
| 1 | adapter | 1000 | 1.2 ms | 3.1 ms | 5.8 ms | -1.5 ms | 11.5 ms | 3 | 0 | 3.9 ms |
| 1 | basyx | 500 | 0.6 ms | 3.2 ms | 5.7 ms | 0.0 ms | 8.8 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.2 ms | 3.6 ms | 6.6 ms | 0.0 ms | 8.8 ms | 0 | 0 | 3.8 ms |
| 2 | basyx | 276 | 0.0 ms | 1.1 ms | 2.4 ms | -5.7 ms | 5.5 ms | 131 | 224 | 4.2 ms |
| 2 | adapter | 500 | 1.6 ms | 4.3 ms | 7.0 ms | -0.5 ms | 8.1 ms | 1 | 0 | 4.2 ms |
| 5 | basyx | 119 | -2.0 ms | -0.7 ms | 0.0 ms | -5.4 ms | 1.0 ms | 117 | 381 | 6.2 ms |
| 5 | adapter | 500 | 2.8 ms | 5.0 ms | 5.8 ms | -0.6 ms | 7.5 ms | 1 | 0 | 6.2 ms |
| 10 | basyx | 138 | -5.5 ms | -2.1 ms | 0.5 ms | -10.6 ms | 0.5 ms | 136 | 362 | 8.1 ms |
| 10 | adapter | 500 | 76.5 ms | 111.8 ms | 115.1 ms | 1.0 ms | 116.8 ms | 0 | 0 | 8.1 ms |
| 20 | basyx | 111 | -11.5 ms | -5.2 ms | -3.2 ms | -19.3 ms | -2.9 ms | 111 | 389 | 13.6 ms |
| 20 | adapter | 500 | 204.9 ms | 265.2 ms | 270.6 ms | 1.6 ms | 271.4 ms | 0 | 0 | 13.6 ms |
| 50 | basyx | 157 | -73.8 ms | -33.3 ms | -21.4 ms | -114.8 ms | 2.6 ms | 156 | 343 | 74.0 ms |
| 50 | adapter | 500 | 166.0 ms | 242.4 ms | 255.0 ms | 2.2 ms | 257.6 ms | 0 | 0 | 74.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.7% |
| reconstruct | 1000 | 0.8 ms | 1.6 ms | 1.9 ms | 55.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.3 ms | 0.5 ms | 0.7 ms | 24.4% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 18.4% |
| **pipeline** | 1000 | 1.4 ms | 2.5 ms | 3.2 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 501 | 0.8 ms | 1.7 ms | 2.0 ms | 54.9% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 501 | 0.4 ms | 0.6 ms | 0.8 ms | 24.7% |
| store | 501 | 0.3 ms | 0.4 ms | 0.6 ms | 18.5% |
| **pipeline** | 501 | 1.5 ms | 2.6 ms | 3.6 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.7% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.0 ms | 53.5% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.4 ms | 1.5% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.9 ms | 24.1% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 19.2% |
| **pipeline** | 500 | 1.5 ms | 2.6 ms | 3.4 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 96% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.1 ms | 52.2% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.7 ms | 4.3% |
| publish | 500 | 0.4 ms | 0.7 ms | 1.4 ms | 22.8% |
| store | 500 | 0.3 ms | 0.5 ms | 0.9 ms | 19.2% |
| **pipeline** | 500 | 1.6 ms | 3.0 ms | 3.7 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 2.8 ms — the decomposition accounts for about 58% of the measured latency; the remaining 1.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 3.0 ms | 52.9% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.9 ms | 4.5% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.3 ms | 22.4% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 19.0% |
| **pipeline** | 500 | 1.8 ms | 3.3 ms | 4.4 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 76.5 ms — the decomposition accounts for about 2% of the measured latency; the remaining 74.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.7 ms | 55.3% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.1 ms | 3.4% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.5 ms | 21.4% |
| store | 500 | 0.3 ms | 0.6 ms | 1.3 ms | 18.7% |
| **pipeline** | 500 | 1.4 ms | 3.2 ms | 4.6 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 204.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 203.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.9 ms | 57.7% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.0 ms | 2.3% |
| publish | 500 | 0.3 ms | 0.9 ms | 1.5 ms | 21.2% |
| store | 500 | 0.2 ms | 0.6 ms | 1.0 ms | 17.7% |
| **pipeline** | 500 | 1.3 ms | 3.6 ms | 5.4 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 166.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 164.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

