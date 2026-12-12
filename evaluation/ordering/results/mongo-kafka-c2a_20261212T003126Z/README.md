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

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T00:31:26Z.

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
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/41905 | 210 | 210 | 0/290 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5565 | 394 | 394 | 0/106 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/21736 | 291 | 291 | 0/209 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0239% | 2/8385 | 370 | 370 | 0/130 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/946 | 456 | 456 | 0/44 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0271% | 2/7381 | 378 | 378 | 0/122 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/105 | 485 | 485 | 0/15 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1398% | 14/10011 | 358 | 358 | 0/142 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/28 | 492 | 492 | 0/8 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 7.1 ms | 11.2 ms | 13.7 ms | 2.2 ms | 16.4 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 1000 | 2.0 ms | 5.5 ms | 8.2 ms | 0.0 ms | 10.6 ms | 0 | 0 | 3.9 ms |
| 1 | basyx | 500 | 6.6 ms | 8.0 ms | 11.3 ms | 0.5 ms | 14.5 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.7 ms | 3.0 ms | 6.8 ms | 0.0 ms | 10.2 ms | 0 | 0 | 3.7 ms |
| 2 | basyx | 251 | 6.3 ms | 6.9 ms | 8.8 ms | 1.5 ms | 12.5 ms | 0 | 249 | 4.3 ms |
| 2 | adapter | 290 | 1.8 ms | 3.1 ms | 6.8 ms | 0.0 ms | 7.9 ms | 0 | 210 | 4.3 ms |
| 5 | basyx | 106 | 3.4 ms | 4.9 ms | 7.0 ms | -3.4 ms | 13.3 ms | 4 | 394 | 6.0 ms |
| 5 | adapter | 209 | 1.8 ms | 4.7 ms | 9.1 ms | -4.8 ms | 12.9 ms | 5 | 291 | 6.0 ms |
| 10 | basyx | 130 | 0.5 ms | 48.7 ms | 55.8 ms | -10.9 ms | 65.3 ms | 50 | 370 | 7.1 ms |
| 10 | adapter | 44 | 4.1 ms | 15.5 ms | 90.6 ms | 0.0 ms | 90.6 ms | 0 | 456 | 7.1 ms |
| 20 | basyx | 122 | -3.7 ms | 2.1 ms | 4.8 ms | -11.4 ms | 6.3 ms | 103 | 378 | 9.8 ms |
| 20 | adapter | 15 | 9.3 ms | 177.0 ms | 177.0 ms | -1.1 ms | 177.0 ms | 1 | 485 | 9.8 ms |
| 50 | basyx | 142 | -20.9 ms | 3.2 ms | 23.5 ms | -34.3 ms | 27.9 ms | 133 | 358 | 25.7 ms |
| 50 | adapter | 8 | 19.1 ms | 148.1 ms | 148.1 ms | 0.5 ms | 148.1 ms | 0 | 492 | 25.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.6% |
| reconstruct | 1000 | 0.8 ms | 1.7 ms | 1.9 ms | 39.1% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.8 ms | 1.3 ms | 1.6 ms | 36.7% |
| store | 1000 | 0.5 ms | 0.8 ms | 1.1 ms | 22.5% |
| **pipeline** | 1000 | 2.2 ms | 3.3 ms | 4.1 ms | 100% |

Pipeline p50 2.2 ms of end-to-end p50 2.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.7% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 1.9 ms | 44.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.6 ms | 0.8 ms | 0.9 ms | 32.6% |
| store | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 21.1% |
| **pipeline** | 500 | 1.9 ms | 2.8 ms | 3.0 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 1.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 1.9 ms | 43.4% |
| handoff | 500 | 0.0 ms | 0.7 ms | 0.9 ms | 9.1% |
| publish | 500 | 0.6 ms | 0.9 ms | 1.1 ms | 26.7% |
| store | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 19.4% |
| **pipeline** | 500 | 1.9 ms | 2.8 ms | 3.1 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 1.8 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.0 ms | 46.2% |
| handoff | 500 | 0.0 ms | 0.8 ms | 1.1 ms | 7.2% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.2 ms | 24.6% |
| store | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 20.7% |
| **pipeline** | 500 | 1.9 ms | 3.0 ms | 3.9 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 1.8 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.6 ms | 44.6% |
| handoff | 500 | 0.0 ms | 1.0 ms | 40.3 ms | 8.9% |
| publish | 500 | 0.5 ms | 1.1 ms | 1.8 ms | 24.5% |
| store | 500 | 0.5 ms | 0.8 ms | 1.4 ms | 20.7% |
| **pipeline** | 500 | 2.3 ms | 4.1 ms | 58.8 ms | 100% |

Pipeline p50 2.3 ms of end-to-end p50 4.1 ms — the decomposition accounts for about 56% of the measured latency; the remaining 1.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.2 ms | 49.7% |
| handoff | 500 | 0.0 ms | 0.7 ms | 1.1 ms | 5.6% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.1 ms | 22.7% |
| store | 500 | 0.4 ms | 0.7 ms | 1.0 ms | 20.8% |
| **pipeline** | 500 | 1.9 ms | 3.4 ms | 4.6 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 9.3 ms — the decomposition accounts for about 20% of the measured latency; the remaining 7.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 2.9 ms | 54.4% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.2 ms | 3.5% |
| publish | 500 | 0.3 ms | 0.9 ms | 1.6 ms | 21.7% |
| store | 500 | 0.2 ms | 0.7 ms | 1.3 ms | 19.2% |
| **pipeline** | 500 | 1.3 ms | 3.8 ms | 5.1 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 19.1 ms — the decomposition accounts for about 7% of the measured latency; the remaining 17.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T00:33:57Z.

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
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/37401 | 226 | 226 | 0/274 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6786 | 383 | 383 | 0/117 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/24310 | 279 | 279 | 0/221 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/4371 | 406 | 406 | 0/94 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/5253 | 397 | 397 | 0/103 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0190% | 1/5253 | 397 | 397 | 0/103 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/55 | 489 | 489 | 0/11 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.2423% | 14/5778 | 392 | 392 | 0/108 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/78 | 487 | 487 | 0/13 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.1 ms | 7.2 ms | 11.1 ms | 1.6 ms | 15.3 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 1.5 ms | 3.2 ms | 7.0 ms | 0.5 ms | 8.9 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 6.1 ms | 6.6 ms | 10.8 ms | 1.8 ms | 12.6 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 500 | 1.4 ms | 2.7 ms | 6.2 ms | 0.0 ms | 7.7 ms | 0 | 0 | 3.9 ms |
| 2 | basyx | 251 | 5.8 ms | 6.2 ms | 9.5 ms | 0.0 ms | 13.8 ms | 0 | 249 | 4.3 ms |
| 2 | adapter | 274 | 1.6 ms | 3.0 ms | 6.0 ms | 0.0 ms | 9.3 ms | 0 | 226 | 4.3 ms |
| 5 | basyx | 117 | 2.8 ms | 4.6 ms | 6.1 ms | -10.7 ms | 6.2 ms | 4 | 383 | 5.9 ms |
| 5 | adapter | 221 | 1.6 ms | 3.6 ms | 4.9 ms | -13.6 ms | 7.9 ms | 5 | 279 | 5.9 ms |
| 10 | basyx | 94 | -0.5 ms | 2.1 ms | 3.7 ms | -11.8 ms | 3.7 ms | 47 | 406 | 7.2 ms |
| 10 | adapter | 103 | 2.0 ms | 5.9 ms | 7.7 ms | -3.2 ms | 8.5 ms | 4 | 397 | 7.2 ms |
| 20 | basyx | 103 | -3.4 ms | 2.3 ms | 3.3 ms | -7.4 ms | 5.3 ms | 81 | 397 | 9.0 ms |
| 20 | adapter | 11 | 4.2 ms | 132.8 ms | 132.8 ms | -1.0 ms | 132.8 ms | 2 | 489 | 9.0 ms |
| 50 | basyx | 108 | -49.9 ms | -17.8 ms | -12.6 ms | -73.4 ms | -8.4 ms | 108 | 392 | 54.4 ms |
| 50 | adapter | 13 | 107.8 ms | 296.1 ms | 296.1 ms | -12.9 ms | 296.1 ms | 3 | 487 | 54.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 2.0% |
| reconstruct | 1000 | 0.8 ms | 1.6 ms | 1.9 ms | 50.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 27.8% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 19.3% |
| **pipeline** | 1000 | 1.6 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 2.1% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 1.9 ms | 51.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 27.1% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 18.8% |
| **pipeline** | 500 | 1.5 ms | 2.6 ms | 2.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.7% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 1.9 ms | 51.0% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.6 ms | 4.9% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 24.4% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 18.0% |
| **pipeline** | 500 | 1.6 ms | 2.5 ms | 2.8 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.6% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 2.0 ms | 52.4% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.6 ms | 3.5% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.0 ms | 23.3% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 19.3% |
| **pipeline** | 500 | 1.6 ms | 2.7 ms | 3.0 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.3 ms | 50.6% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.9 ms | 4.8% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.3 ms | 23.2% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 20.1% |
| **pipeline** | 500 | 1.7 ms | 3.1 ms | 3.5 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 2.0 ms — the decomposition accounts for about 85% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.3 ms | 53.8% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.8 ms | 3.8% |
| publish | 500 | 0.3 ms | 0.9 ms | 1.2 ms | 22.2% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 19.0% |
| **pipeline** | 500 | 1.5 ms | 3.2 ms | 3.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 4.2 ms — the decomposition accounts for about 36% of the measured latency; the remaining 2.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 2.5 ms | 57.0% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.2 ms | 2.6% |
| publish | 500 | 0.2 ms | 0.9 ms | 1.6 ms | 21.0% |
| store | 500 | 0.2 ms | 0.6 ms | 0.9 ms | 18.3% |
| **pipeline** | 500 | 1.2 ms | 3.3 ms | 5.0 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 107.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 106.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T00:36:24Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/31125 | 250 | 250 | 0/250 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/36856 | 228 | 228 | 0/272 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5460 | 395 | 395 | 0/105 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/22578 | 287 | 287 | 0/213 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6670 | 384 | 384 | 0/116 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/6786 | 383 | 383 | 0/117 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0305% | 2/6555 | 385 | 385 | 0/115 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/105 | 485 | 485 | 0/15 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0840% | 6/7140 | 380 | 380 | 0/120 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/45 | 490 | 490 | 0/10 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.0 ms | 8.2 ms | 10.7 ms | 1.5 ms | 13.3 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 1.4 ms | 4.0 ms | 7.0 ms | 0.0 ms | 8.7 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 6.0 ms | 8.2 ms | 10.7 ms | 1.9 ms | 13.0 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 500 | 1.4 ms | 3.9 ms | 6.3 ms | 0.5 ms | 8.4 ms | 0 | 0 | 3.9 ms |
| 2 | basyx | 250 | 5.7 ms | 6.1 ms | 8.6 ms | 1.1 ms | 12.4 ms | 0 | 250 | 4.4 ms |
| 2 | adapter | 272 | 1.5 ms | 2.5 ms | 5.4 ms | 0.5 ms | 8.1 ms | 0 | 228 | 4.4 ms |
| 5 | basyx | 105 | 2.8 ms | 4.1 ms | 5.5 ms | -12.7 ms | 6.2 ms | 7 | 395 | 5.7 ms |
| 5 | adapter | 213 | 1.6 ms | 3.6 ms | 4.6 ms | -14.4 ms | 5.6 ms | 9 | 287 | 5.7 ms |
| 10 | basyx | 116 | 0.5 ms | 3.8 ms | 4.3 ms | -3.5 ms | 4.9 ms | 44 | 384 | 6.6 ms |
| 10 | adapter | 117 | 2.1 ms | 5.8 ms | 6.0 ms | -0.6 ms | 7.1 ms | 1 | 383 | 6.6 ms |
| 20 | basyx | 115 | -3.1 ms | 1.0 ms | 2.5 ms | -9.3 ms | 6.6 ms | 93 | 385 | 8.9 ms |
| 20 | adapter | 15 | 4.7 ms | 103.9 ms | 103.9 ms | -0.5 ms | 103.9 ms | 1 | 485 | 8.9 ms |
| 50 | basyx | 120 | -60.4 ms | -12.7 ms | -9.4 ms | -73.6 ms | -5.5 ms | 120 | 380 | 64.2 ms |
| 50 | adapter | 10 | -0.5 ms | 203.7 ms | 203.7 ms | -32.5 ms | 203.7 ms | 5 | 490 | 64.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 2.0% |
| reconstruct | 1000 | 0.8 ms | 1.6 ms | 1.9 ms | 53.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 25.8% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 18.8% |
| **pipeline** | 1000 | 1.5 ms | 2.4 ms | 2.7 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.9% |
| reconstruct | 500 | 0.8 ms | 1.5 ms | 1.8 ms | 52.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 26.8% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 18.9% |
| **pipeline** | 500 | 1.5 ms | 2.4 ms | 2.7 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.6% |
| reconstruct | 500 | 0.8 ms | 1.5 ms | 1.8 ms | 49.8% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.5 ms | 5.0% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 24.9% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 18.7% |
| **pipeline** | 500 | 1.6 ms | 2.3 ms | 2.7 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 2.0 ms | 53.1% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.6 ms | 3.7% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.0 ms | 22.7% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 19.1% |
| **pipeline** | 500 | 1.5 ms | 2.7 ms | 3.0 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.2 ms | 53.1% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.7 ms | 3.7% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.0 ms | 22.7% |
| store | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 19.2% |
| **pipeline** | 500 | 1.6 ms | 2.9 ms | 3.1 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 2.1 ms — the decomposition accounts for about 77% of the measured latency; the remaining 0.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 2.4 ms | 54.8% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.8 ms | 3.2% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.2 ms | 21.9% |
| store | 500 | 0.3 ms | 0.5 ms | 0.9 ms | 18.9% |
| **pipeline** | 500 | 1.5 ms | 3.0 ms | 3.7 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 4.7 ms — the decomposition accounts for about 31% of the measured latency; the remaining 3.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 2.2 ms | 57.6% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.8 ms | 2.2% |
| publish | 500 | 0.2 ms | 0.7 ms | 1.1 ms | 20.9% |
| store | 500 | 0.2 ms | 0.6 ms | 0.8 ms | 18.2% |
| **pipeline** | 500 | 1.2 ms | 2.9 ms | 3.5 ms | 100% |

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T00:38:51Z.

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
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/38226 | 223 | 223 | 0/277 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8515 | 369 | 369 | 0/131 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/30135 | 254 | 254 | 0/246 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7260 | 379 | 379 | 0/121 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/8256 | 371 | 371 | 0/129 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0340% | 2/5886 | 391 | 391 | 0/109 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/78 | 487 | 487 | 0/13 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0421% | 2/4753 | 402 | 402 | 0/98 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/66 | 488 | 488 | 0/12 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.0 ms | 6.7 ms | 11.0 ms | 1.7 ms | 14.8 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 1.4 ms | 2.8 ms | 6.5 ms | 0.0 ms | 11.4 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 6.0 ms | 8.9 ms | 11.1 ms | 1.8 ms | 14.3 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.4 ms | 3.9 ms | 6.4 ms | 0.0 ms | 10.4 ms | 0 | 0 | 3.8 ms |
| 2 | basyx | 252 | 5.7 ms | 6.0 ms | 7.9 ms | 0.0 ms | 9.5 ms | 0 | 248 | 4.3 ms |
| 2 | adapter | 277 | 1.5 ms | 32.6 ms | 92.0 ms | 0.0 ms | 102.3 ms | 0 | 223 | 4.3 ms |
| 5 | basyx | 131 | 2.5 ms | 4.5 ms | 5.2 ms | -3.2 ms | 6.0 ms | 17 | 369 | 5.5 ms |
| 5 | adapter | 246 | 1.6 ms | 3.5 ms | 4.4 ms | -3.8 ms | 5.7 ms | 5 | 254 | 5.5 ms |
| 10 | basyx | 121 | -0.5 ms | 3.7 ms | 5.2 ms | -9.2 ms | 5.8 ms | 62 | 379 | 6.7 ms |
| 10 | adapter | 129 | 2.0 ms | 5.4 ms | 8.5 ms | -3.6 ms | 10.0 ms | 9 | 371 | 6.7 ms |
| 20 | basyx | 109 | -3.7 ms | 0.5 ms | 1.1 ms | -10.1 ms | 1.9 ms | 91 | 391 | 9.1 ms |
| 20 | adapter | 13 | 6.4 ms | 85.8 ms | 85.8 ms | 1.0 ms | 85.8 ms | 0 | 487 | 9.1 ms |
| 50 | basyx | 98 | -53.1 ms | -17.4 ms | -11.2 ms | -73.9 ms | -11.2 ms | 98 | 402 | 58.7 ms |
| 50 | adapter | 12 | 40.0 ms | 274.2 ms | 274.2 ms | -18.9 ms | 274.2 ms | 3 | 488 | 58.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 2.0% |
| reconstruct | 1000 | 0.8 ms | 1.6 ms | 1.9 ms | 53.0% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 25.9% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 19.0% |
| **pipeline** | 1000 | 1.5 ms | 2.5 ms | 2.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 2.0% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 1.9 ms | 52.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 26.5% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 19.1% |
| **pipeline** | 500 | 1.5 ms | 2.6 ms | 2.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.6% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 1.8 ms | 52.6% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.4 ms | 3.7% |
| publish | 500 | 0.4 ms | 0.6 ms | 1.0 ms | 23.9% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 18.2% |
| **pipeline** | 500 | 1.5 ms | 2.4 ms | 2.7 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.6% |
| reconstruct | 500 | 0.7 ms | 1.8 ms | 1.9 ms | 53.6% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.5 ms | 3.0% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 22.9% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 18.9% |
| **pipeline** | 500 | 1.5 ms | 2.7 ms | 2.9 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.1 ms | 52.6% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.7 ms | 4.0% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.1 ms | 22.9% |
| store | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 19.1% |
| **pipeline** | 500 | 1.6 ms | 2.9 ms | 3.3 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 2.0 ms — the decomposition accounts for about 82% of the measured latency; the remaining 0.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 2.2 ms | 55.7% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.7 ms | 2.8% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.3 ms | 21.8% |
| store | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 18.5% |
| **pipeline** | 500 | 1.5 ms | 2.8 ms | 3.4 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 6.4 ms — the decomposition accounts for about 23% of the measured latency; the remaining 5.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 2.0 ms | 56.8% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.8 ms | 2.3% |
| publish | 500 | 0.2 ms | 0.7 ms | 1.2 ms | 21.2% |
| store | 500 | 0.2 ms | 0.6 ms | 1.0 ms | 18.6% |
| **pipeline** | 500 | 1.2 ms | 3.0 ms | 4.0 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 40.0 ms — the decomposition accounts for about 3% of the measured latency; the remaining 38.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T00:41:18Z.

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
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/37675 | 225 | 225 | 0/275 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5886 | 391 | 391 | 0/109 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/22791 | 286 | 286 | 0/214 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0116% | 1/8646 | 368 | 368 | 0/132 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/5886 | 391 | 391 | 0/109 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0644% | 4/6216 | 388 | 388 | 0/112 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/66 | 488 | 488 | 0/12 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0932% | 6/6441 | 386 | 386 | 0/114 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/55 | 489 | 489 | 0/11 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.0 ms | 7.9 ms | 10.7 ms | 1.5 ms | 14.8 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 1000 | 1.4 ms | 2.9 ms | 6.5 ms | 0.0 ms | 10.1 ms | 0 | 0 | 3.9 ms |
| 1 | basyx | 500 | 6.0 ms | 7.7 ms | 10.4 ms | 0.0 ms | 14.2 ms | 0 | 0 | 4.0 ms |
| 1 | adapter | 500 | 1.4 ms | 2.9 ms | 5.5 ms | 0.0 ms | 10.9 ms | 0 | 0 | 4.0 ms |
| 2 | basyx | 252 | 5.7 ms | 6.0 ms | 9.0 ms | 1.5 ms | 10.2 ms | 0 | 248 | 4.3 ms |
| 2 | adapter | 275 | 1.5 ms | 2.8 ms | 5.6 ms | -0.5 ms | 7.4 ms | 1 | 225 | 4.3 ms |
| 5 | basyx | 109 | 3.1 ms | 4.0 ms | 4.8 ms | -11.9 ms | 5.3 ms | 5 | 391 | 5.7 ms |
| 5 | adapter | 214 | 1.5 ms | 3.6 ms | 4.3 ms | -10.4 ms | 8.8 ms | 5 | 286 | 5.7 ms |
| 10 | basyx | 132 | -0.5 ms | 4.0 ms | 4.4 ms | -16.9 ms | 5.9 ms | 68 | 368 | 6.7 ms |
| 10 | adapter | 109 | 2.2 ms | 4.8 ms | 6.0 ms | -16.9 ms | 6.7 ms | 7 | 391 | 6.7 ms |
| 20 | basyx | 112 | -3.4 ms | 1.0 ms | 1.6 ms | -11.2 ms | 6.2 ms | 93 | 388 | 9.2 ms |
| 20 | adapter | 12 | 4.3 ms | 139.2 ms | 139.2 ms | -1.5 ms | 139.2 ms | 1 | 488 | 9.2 ms |
| 50 | basyx | 114 | -74.6 ms | -15.6 ms | -7.0 ms | -111.3 ms | -6.3 ms | 114 | 386 | 70.0 ms |
| 50 | adapter | 11 | 40.7 ms | 264.3 ms | 264.3 ms | -42.6 ms | 264.3 ms | 4 | 489 | 70.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.9% |
| reconstruct | 1000 | 0.8 ms | 1.7 ms | 2.0 ms | 52.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.8 ms | 26.2% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 19.0% |
| **pipeline** | 1000 | 1.5 ms | 2.6 ms | 2.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.9% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 2.0 ms | 52.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 26.3% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 18.8% |
| **pipeline** | 500 | 1.5 ms | 2.5 ms | 2.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.6% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 1.9 ms | 53.2% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.4 ms | 3.3% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 24.0% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 17.8% |
| **pipeline** | 500 | 1.5 ms | 2.4 ms | 2.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.7 ms | 1.8 ms | 2.1 ms | 54.0% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.6 ms | 3.5% |
| publish | 500 | 0.3 ms | 0.7 ms | 0.9 ms | 22.5% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 18.7% |
| **pipeline** | 500 | 1.5 ms | 2.6 ms | 3.1 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.5 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.3 ms | 52.6% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.8 ms | 4.2% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.3 ms | 22.7% |
| store | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 19.0% |
| **pipeline** | 500 | 1.7 ms | 3.0 ms | 3.3 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 2.2 ms — the decomposition accounts for about 77% of the measured latency; the remaining 0.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.4 ms | 54.8% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.9 ms | 3.7% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.1 ms | 21.6% |
| store | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 18.8% |
| **pipeline** | 500 | 1.5 ms | 3.0 ms | 3.9 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 4.3 ms — the decomposition accounts for about 36% of the measured latency; the remaining 2.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 2.4 ms | 57.1% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.8 ms | 2.2% |
| publish | 500 | 0.3 ms | 0.9 ms | 1.2 ms | 21.1% |
| store | 500 | 0.2 ms | 0.6 ms | 1.0 ms | 18.5% |
| **pipeline** | 500 | 1.3 ms | 3.3 ms | 4.3 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 40.7 ms — the decomposition accounts for about 3% of the measured latency; the remaining 39.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

