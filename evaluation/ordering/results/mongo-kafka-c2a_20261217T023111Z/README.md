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

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T02:31:11Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/33411 | 241 | 241 | 0/259 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/46360 | 195 | 195 | 0/305 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7140 | 380 | 380 | 0/120 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/24753 | 277 | 277 | 0/223 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/9870 | 359 | 359 | 0/141 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/2145 | 434 | 434 | 0/66 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0271% | 2/7381 | 378 | 378 | 0/122 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/91 | 486 | 486 | 0/14 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1470% | 18/12246 | 343 | 343 | 0/157 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/36 | 491 | 491 | 0/9 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.9 ms | 11.2 ms | 13.8 ms | 0.0 ms | 18.9 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 2.0 ms | 5.9 ms | 8.7 ms | 0.0 ms | 12.9 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 6.5 ms | 10.1 ms | 12.7 ms | 0.0 ms | 15.2 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.8 ms | 5.8 ms | 8.5 ms | 0.0 ms | 11.0 ms | 0 | 0 | 3.8 ms |
| 2 | basyx | 259 | 5.8 ms | 6.9 ms | 9.0 ms | 0.0 ms | 10.6 ms | 0 | 241 | 4.3 ms |
| 2 | adapter | 305 | 1.7 ms | 3.1 ms | 4.7 ms | 0.0 ms | 7.2 ms | 0 | 195 | 4.3 ms |
| 5 | basyx | 120 | 3.0 ms | 8.6 ms | 28.1 ms | -1.7 ms | 32.0 ms | 6 | 380 | 6.0 ms |
| 5 | adapter | 223 | 1.9 ms | 4.4 ms | 28.2 ms | -5.2 ms | 41.8 ms | 4 | 277 | 6.0 ms |
| 10 | basyx | 141 | 1.6 ms | 4.4 ms | 5.2 ms | -7.7 ms | 6.5 ms | 51 | 359 | 7.0 ms |
| 10 | adapter | 66 | 3.0 ms | 6.0 ms | 9.9 ms | -1.0 ms | 9.9 ms | 1 | 434 | 7.0 ms |
| 20 | basyx | 122 | -5.1 ms | 1.4 ms | 15.7 ms | -12.1 ms | 16.7 ms | 104 | 378 | 10.9 ms |
| 20 | adapter | 14 | 5.9 ms | 157.1 ms | 157.1 ms | 0.0 ms | 157.1 ms | 0 | 486 | 10.9 ms |
| 50 | basyx | 157 | -21.1 ms | 14.7 ms | 20.1 ms | -36.4 ms | 20.6 ms | 140 | 343 | 26.6 ms |
| 50 | adapter | 9 | 10.4 ms | 128.7 ms | 128.7 ms | -5.6 ms | 128.7 ms | 1 | 491 | 26.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.5% |
| reconstruct | 1000 | 0.9 ms | 1.7 ms | 2.0 ms | 41.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.8 ms | 1.2 ms | 1.6 ms | 34.9% |
| store | 1000 | 0.5 ms | 0.8 ms | 1.1 ms | 21.7% |
| **pipeline** | 1000 | 2.2 ms | 3.3 ms | 3.9 ms | 100% |

Pipeline p50 2.2 ms of end-to-end p50 2.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.7% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.0 ms | 46.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.6 ms | 0.8 ms | 0.8 ms | 31.1% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 20.3% |
| **pipeline** | 500 | 1.9 ms | 2.9 ms | 3.2 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 1.8 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.1 ms | 47.2% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.7 ms | 6.2% |
| publish | 500 | 0.5 ms | 0.8 ms | 1.0 ms | 26.2% |
| store | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 19.0% |
| **pipeline** | 500 | 2.0 ms | 2.8 ms | 3.1 ms | 100% |

Pipeline p50 2.0 ms of end-to-end p50 1.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.2 ms | 49.4% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.0 ms | 5.7% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 23.8% |
| store | 500 | 0.4 ms | 0.6 ms | 0.9 ms | 19.7% |
| **pipeline** | 500 | 1.9 ms | 3.2 ms | 25.7 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 1.9 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 0.9 ms | 2.2 ms | 2.8 ms | 50.2% |
| handoff | 500 | 0.0 ms | 0.7 ms | 1.0 ms | 5.4% |
| publish | 500 | 0.5 ms | 0.9 ms | 1.2 ms | 23.1% |
| store | 500 | 0.4 ms | 0.7 ms | 1.0 ms | 20.0% |
| **pipeline** | 500 | 2.1 ms | 3.6 ms | 4.3 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 3.0 ms — the decomposition accounts for about 71% of the measured latency; the remaining 0.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.9 ms | 53.7% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.1 ms | 4.0% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.7 ms | 22.2% |
| store | 500 | 0.3 ms | 0.7 ms | 0.9 ms | 18.9% |
| **pipeline** | 500 | 1.9 ms | 3.9 ms | 4.9 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 5.9 ms — the decomposition accounts for about 33% of the measured latency; the remaining 3.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.9 ms | 58.3% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.9 ms | 2.5% |
| publish | 500 | 0.3 ms | 0.9 ms | 1.5 ms | 20.8% |
| store | 500 | 0.2 ms | 0.7 ms | 1.1 ms | 17.2% |
| **pipeline** | 500 | 1.3 ms | 3.5 ms | 5.1 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 10.4 ms — the decomposition accounts for about 13% of the measured latency; the remaining 9.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T02:33:43Z.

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
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/50721 | 181 | 181 | 0/319 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5565 | 394 | 394 | 0/106 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/21736 | 291 | 291 | 0/209 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7875 | 374 | 374 | 0/126 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/3486 | 416 | 416 | 0/84 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7021 | 381 | 381 | 0/119 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/105 | 485 | 485 | 0/15 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0275% | 2/7260 | 379 | 379 | 0/121 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/55 | 489 | 489 | 0/11 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.1 ms | 6.9 ms | 10.5 ms | 0.0 ms | 16.4 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 1.6 ms | 2.9 ms | 6.2 ms | 0.0 ms | 11.4 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 6.1 ms | 8.4 ms | 11.2 ms | 0.0 ms | 14.0 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.5 ms | 4.4 ms | 7.0 ms | 0.0 ms | 9.8 ms | 0 | 0 | 3.7 ms |
| 2 | basyx | 252 | 5.0 ms | 6.1 ms | 6.9 ms | 0.0 ms | 9.8 ms | 0 | 248 | 4.3 ms |
| 2 | adapter | 319 | 1.6 ms | 2.9 ms | 5.6 ms | -3.7 ms | 7.0 ms | 4 | 181 | 4.3 ms |
| 5 | basyx | 106 | 2.6 ms | 3.6 ms | 3.7 ms | -1.0 ms | 3.7 ms | 5 | 394 | 6.0 ms |
| 5 | adapter | 209 | 1.6 ms | 3.5 ms | 4.3 ms | -2.4 ms | 4.9 ms | 6 | 291 | 6.0 ms |
| 10 | basyx | 126 | -0.6 ms | 3.8 ms | 4.8 ms | -7.1 ms | 6.0 ms | 67 | 374 | 6.8 ms |
| 10 | adapter | 84 | 2.0 ms | 6.6 ms | 9.1 ms | -0.5 ms | 9.1 ms | 1 | 416 | 6.8 ms |
| 20 | basyx | 119 | -4.5 ms | 0.5 ms | 2.7 ms | -12.2 ms | 6.0 ms | 110 | 381 | 10.6 ms |
| 20 | adapter | 15 | 5.4 ms | 127.1 ms | 127.1 ms | -2.7 ms | 127.1 ms | 2 | 485 | 10.6 ms |
| 50 | basyx | 121 | -67.1 ms | -21.5 ms | -9.1 ms | -95.6 ms | -6.8 ms | 121 | 379 | 73.4 ms |
| 50 | adapter | 11 | 0.5 ms | 204.6 ms | 204.6 ms | -55.7 ms | 204.6 ms | 5 | 489 | 73.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 2.0% |
| reconstruct | 1000 | 0.9 ms | 1.8 ms | 2.0 ms | 53.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.8 ms | 25.9% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 18.2% |
| **pipeline** | 1000 | 1.6 ms | 2.7 ms | 3.0 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.9% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.0 ms | 54.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 25.5% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 18.1% |
| **pipeline** | 500 | 1.6 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.6% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 1.9 ms | 54.6% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.5 ms | 2.2% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 23.8% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 17.8% |
| **pipeline** | 500 | 1.7 ms | 2.6 ms | 2.8 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.2 ms | 55.2% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.4 ms | 2.7% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 22.5% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 18.2% |
| **pipeline** | 500 | 1.7 ms | 2.8 ms | 3.2 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.3 ms | 53.7% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.6 ms | 3.2% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.2 ms | 22.6% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 19.2% |
| **pipeline** | 500 | 1.8 ms | 3.2 ms | 3.6 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 2.0 ms — the decomposition accounts for about 89% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.5 ms | 55.8% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.9 ms | 3.0% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.2 ms | 21.4% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 18.7% |
| **pipeline** | 500 | 1.6 ms | 3.1 ms | 4.0 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 5.4 ms — the decomposition accounts for about 30% of the measured latency; the remaining 3.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.4 ms | 59.1% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.1 ms | 2.2% |
| publish | 500 | 0.3 ms | 0.9 ms | 1.3 ms | 20.6% |
| store | 500 | 0.2 ms | 0.6 ms | 0.8 ms | 17.1% |
| **pipeline** | 500 | 1.3 ms | 3.2 ms | 4.5 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T02:36:11Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/31878 | 247 | 247 | 0/253 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/37128 | 227 | 227 | 0/273 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7260 | 379 | 379 | 0/121 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/26106 | 271 | 271 | 0/229 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5050 | 399 | 399 | 0/101 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/5356 | 396 | 396 | 0/104 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0155% | 1/6441 | 386 | 386 | 0/114 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/66 | 488 | 488 | 0/12 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5886 | 391 | 391 | 0/109 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/28 | 492 | 492 | 0/8 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.0 ms | 7.1 ms | 10.6 ms | 0.0 ms | 15.3 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 1000 | 1.5 ms | 3.5 ms | 6.2 ms | 0.0 ms | 10.1 ms | 0 | 0 | 3.9 ms |
| 1 | basyx | 500 | 6.0 ms | 8.7 ms | 11.6 ms | 1.8 ms | 13.7 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.5 ms | 3.5 ms | 6.6 ms | 0.0 ms | 8.9 ms | 0 | 0 | 3.7 ms |
| 2 | basyx | 253 | 5.7 ms | 6.1 ms | 6.7 ms | 0.0 ms | 9.9 ms | 0 | 247 | 4.5 ms |
| 2 | adapter | 273 | 1.6 ms | 3.2 ms | 89.9 ms | 0.0 ms | 102.0 ms | 0 | 227 | 4.5 ms |
| 5 | basyx | 121 | 2.5 ms | 4.3 ms | 5.4 ms | -14.8 ms | 5.5 ms | 12 | 379 | 5.8 ms |
| 5 | adapter | 229 | 1.6 ms | 3.4 ms | 4.3 ms | -16.8 ms | 7.4 ms | 7 | 271 | 5.8 ms |
| 10 | basyx | 101 | -1.1 ms | 3.6 ms | 5.3 ms | -18.8 ms | 5.4 ms | 63 | 399 | 7.7 ms |
| 10 | adapter | 104 | 1.6 ms | 5.4 ms | 6.5 ms | -17.2 ms | 9.0 ms | 15 | 396 | 7.7 ms |
| 20 | basyx | 114 | -4.7 ms | 0.5 ms | 5.5 ms | -11.2 ms | 6.2 ms | 105 | 386 | 10.5 ms |
| 20 | adapter | 12 | 3.1 ms | 160.0 ms | 160.0 ms | -1.7 ms | 160.0 ms | 3 | 488 | 10.5 ms |
| 50 | basyx | 109 | -117.7 ms | -32.8 ms | -25.7 ms | -135.0 ms | -19.5 ms | 109 | 391 | 121.9 ms |
| 50 | adapter | 8 | 4.2 ms | 100.2 ms | 100.2 ms | -51.1 ms | 100.2 ms | 3 | 492 | 121.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.9% |
| reconstruct | 1000 | 0.8 ms | 1.8 ms | 2.0 ms | 54.9% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 24.8% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 18.3% |
| **pipeline** | 1000 | 1.6 ms | 2.7 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.1 ms | 54.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 24.7% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 18.3% |
| **pipeline** | 500 | 1.6 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.0 ms | 55.1% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.4 ms | 2.2% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 23.4% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 17.9% |
| **pipeline** | 500 | 1.6 ms | 2.6 ms | 2.8 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.1 ms | 56.2% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.4 ms | 1.6% |
| publish | 500 | 0.3 ms | 0.7 ms | 0.9 ms | 22.2% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 18.5% |
| **pipeline** | 500 | 1.6 ms | 2.8 ms | 3.0 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.4 ms | 55.5% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.6 ms | 2.7% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 21.9% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 18.6% |
| **pipeline** | 500 | 1.7 ms | 3.0 ms | 3.4 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.5 ms | 57.5% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.7 ms | 2.2% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.2 ms | 21.2% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 18.0% |
| **pipeline** | 500 | 1.5 ms | 3.1 ms | 4.1 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 3.1 ms — the decomposition accounts for about 48% of the measured latency; the remaining 1.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.5 ms | 59.7% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.7 ms | 1.8% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.2 ms | 20.5% |
| store | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 17.0% |
| **pipeline** | 500 | 1.3 ms | 3.0 ms | 4.1 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 4.2 ms — the decomposition accounts for about 31% of the measured latency; the remaining 2.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T02:38:38Z.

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
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/36585 | 229 | 229 | 0/271 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6105 | 389 | 389 | 0/111 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/22366 | 288 | 288 | 0/212 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8385 | 370 | 370 | 0/130 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/5151 | 398 | 398 | 0/102 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5356 | 396 | 396 | 0/104 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/45 | 490 | 490 | 0/10 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1200% | 9/7503 | 377 | 377 | 0/123 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/66 | 488 | 488 | 0/12 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.0 ms | 7.0 ms | 10.7 ms | 1.6 ms | 12.7 ms | 0 | 0 | 4.0 ms |
| 1 | adapter | 1000 | 1.5 ms | 2.9 ms | 6.2 ms | 0.0 ms | 8.7 ms | 0 | 0 | 4.0 ms |
| 1 | basyx | 500 | 6.0 ms | 7.1 ms | 11.1 ms | 0.0 ms | 14.5 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 500 | 1.5 ms | 2.9 ms | 6.5 ms | 0.0 ms | 10.0 ms | 0 | 0 | 3.9 ms |
| 2 | basyx | 251 | 5.5 ms | 6.0 ms | 7.4 ms | 0.0 ms | 10.8 ms | 0 | 249 | 4.5 ms |
| 2 | adapter | 271 | 1.5 ms | 2.6 ms | 3.1 ms | -0.6 ms | 3.2 ms | 3 | 229 | 4.5 ms |
| 5 | basyx | 111 | 2.5 ms | 3.8 ms | 5.4 ms | -13.6 ms | 11.7 ms | 7 | 389 | 6.0 ms |
| 5 | adapter | 212 | 1.6 ms | 3.7 ms | 5.2 ms | -14.9 ms | 7.0 ms | 5 | 288 | 6.0 ms |
| 10 | basyx | 130 | -0.5 ms | 3.8 ms | 4.5 ms | -5.4 ms | 4.6 ms | 67 | 370 | 6.9 ms |
| 10 | adapter | 102 | 2.2 ms | 5.2 ms | 7.0 ms | -2.1 ms | 8.2 ms | 3 | 398 | 6.9 ms |
| 20 | basyx | 104 | -5.0 ms | 0.5 ms | 3.7 ms | -12.3 ms | 4.0 ms | 96 | 396 | 10.4 ms |
| 20 | adapter | 10 | 5.5 ms | 139.7 ms | 139.7 ms | -6.9 ms | 139.7 ms | 1 | 490 | 10.4 ms |
| 50 | basyx | 123 | -71.8 ms | -22.6 ms | -12.7 ms | -100.6 ms | -9.9 ms | 123 | 377 | 74.8 ms |
| 50 | adapter | 12 | 8.2 ms | 251.2 ms | 251.2 ms | -36.8 ms | 251.2 ms | 4 | 488 | 74.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.8% |
| reconstruct | 1000 | 0.8 ms | 1.8 ms | 2.1 ms | 55.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 24.2% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 18.1% |
| **pipeline** | 1000 | 1.6 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.9% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.0 ms | 56.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 24.1% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 17.9% |
| **pipeline** | 500 | 1.5 ms | 2.6 ms | 2.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.1 ms | 57.1% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.3 ms | 1.3% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 22.8% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 17.3% |
| **pipeline** | 500 | 1.5 ms | 2.5 ms | 2.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.1 ms | 56.1% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.5 ms | 2.4% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.0 ms | 22.1% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 18.0% |
| **pipeline** | 500 | 1.6 ms | 2.8 ms | 3.1 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.4 ms | 56.3% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.6 ms | 2.5% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.0 ms | 21.5% |
| store | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 18.4% |
| **pipeline** | 500 | 1.7 ms | 3.0 ms | 3.6 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 2.2 ms — the decomposition accounts for about 77% of the measured latency; the remaining 0.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.4 ms | 58.2% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.7 ms | 2.0% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.2 ms | 20.9% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 17.7% |
| **pipeline** | 500 | 1.5 ms | 3.1 ms | 3.9 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 5.5 ms — the decomposition accounts for about 27% of the measured latency; the remaining 4.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.5 ms | 59.7% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.6 ms | 1.7% |
| publish | 500 | 0.3 ms | 0.6 ms | 1.1 ms | 20.0% |
| store | 500 | 0.2 ms | 0.6 ms | 0.9 ms | 17.5% |
| **pipeline** | 500 | 1.3 ms | 2.9 ms | 4.0 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 8.2 ms — the decomposition accounts for about 16% of the measured latency; the remaining 6.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T02:41:06Z.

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
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/37950 | 224 | 224 | 0/276 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8911 | 366 | 366 | 0/134 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/29403 | 257 | 257 | 0/243 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7503 | 377 | 377 | 0/123 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/2485 | 429 | 429 | 0/71 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5995 | 390 | 390 | 0/110 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/120 | 484 | 484 | 0/16 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0776% | 5/6441 | 386 | 386 | 0/114 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/78 | 487 | 487 | 0/13 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.0 ms | 7.8 ms | 10.5 ms | 0.0 ms | 14.3 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 1.5 ms | 3.1 ms | 6.0 ms | 0.0 ms | 9.9 ms | 0 | 0 | 3.7 ms |
| 1 | basyx | 500 | 5.9 ms | 8.3 ms | 10.7 ms | 1.5 ms | 13.3 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.5 ms | 3.8 ms | 6.3 ms | 0.0 ms | 8.9 ms | 0 | 0 | 3.7 ms |
| 2 | basyx | 252 | 5.6 ms | 6.1 ms | 7.7 ms | -8.7 ms | 10.6 ms | 1 | 248 | 4.4 ms |
| 2 | adapter | 276 | 1.5 ms | 2.9 ms | 3.3 ms | -0.5 ms | 5.7 ms | 2 | 224 | 4.4 ms |
| 5 | basyx | 134 | 2.2 ms | 4.2 ms | 6.9 ms | -3.9 ms | 8.5 ms | 13 | 366 | 5.6 ms |
| 5 | adapter | 243 | 1.5 ms | 4.0 ms | 6.3 ms | -1.7 ms | 6.9 ms | 4 | 257 | 5.6 ms |
| 10 | basyx | 123 | -1.0 ms | 3.1 ms | 4.3 ms | -8.0 ms | 5.4 ms | 71 | 377 | 6.8 ms |
| 10 | adapter | 71 | 2.3 ms | 6.2 ms | 12.2 ms | -0.5 ms | 12.2 ms | 1 | 429 | 6.8 ms |
| 20 | basyx | 110 | -4.3 ms | 0.0 ms | 2.7 ms | -13.1 ms | 2.8 ms | 103 | 390 | 10.6 ms |
| 20 | adapter | 16 | 7.4 ms | 186.6 ms | 186.6 ms | -0.6 ms | 186.6 ms | 1 | 484 | 10.6 ms |
| 50 | basyx | 114 | -72.9 ms | -19.3 ms | -16.1 ms | -103.3 ms | -13.9 ms | 114 | 386 | 79.0 ms |
| 50 | adapter | 13 | 64.0 ms | 205.5 ms | 205.5 ms | -21.9 ms | 205.5 ms | 3 | 487 | 79.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.9% |
| reconstruct | 1000 | 0.8 ms | 1.7 ms | 2.0 ms | 55.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 24.4% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 18.2% |
| **pipeline** | 1000 | 1.6 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.9% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.0 ms | 55.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 24.3% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 18.1% |
| **pipeline** | 500 | 1.6 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.0 ms | 56.9% |
| handoff | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.5% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 22.4% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 17.6% |
| **pipeline** | 500 | 1.6 ms | 2.5 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.1 ms | 56.9% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.4 ms | 2.0% |
| publish | 500 | 0.3 ms | 0.7 ms | 0.9 ms | 21.8% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 17.9% |
| **pipeline** | 500 | 1.6 ms | 2.8 ms | 3.0 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.2 ms | 56.0% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.6 ms | 2.7% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.1 ms | 21.9% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 18.1% |
| **pipeline** | 500 | 1.7 ms | 3.0 ms | 3.4 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 2.3 ms — the decomposition accounts for about 75% of the measured latency; the remaining 0.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.4 ms | 57.9% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.6 ms | 2.3% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.2 ms | 20.8% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 17.8% |
| **pipeline** | 500 | 1.5 ms | 3.1 ms | 4.0 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 7.4 ms — the decomposition accounts for about 21% of the measured latency; the remaining 5.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.6 ms | 60.1% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.7 ms | 1.6% |
| publish | 500 | 0.2 ms | 0.8 ms | 1.3 ms | 20.2% |
| store | 500 | 0.2 ms | 0.6 ms | 0.8 ms | 17.0% |
| **pipeline** | 500 | 1.3 ms | 3.0 ms | 4.5 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 64.0 ms — the decomposition accounts for about 2% of the measured latency; the remaining 62.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

