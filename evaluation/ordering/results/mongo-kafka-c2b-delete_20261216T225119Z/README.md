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

## mongo-kafka-c2b-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-16T22:51:19Z.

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
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5886 | 391 | 391 | 0/109 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0142% | 1/7021 | 381 | 381 | 0/119 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0170% | 1/5886 | 391 | 391 | 0/109 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0738% | 6/8128 | 372 | 372 | 0/128 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 7.2 ms | 12.7 ms | 14.5 ms | 0.0 ms | 16.6 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 1.2 ms | 6.7 ms | 9.0 ms | 0.0 ms | 13.6 ms | 0 | 0 | 3.7 ms |
| 1 | basyx | 500 | 6.6 ms | 11.9 ms | 13.4 ms | 1.0 ms | 14.6 ms | 0 | 0 | 3.6 ms |
| 1 | adapter | 500 | 1.0 ms | 6.1 ms | 8.1 ms | 0.0 ms | 9.0 ms | 0 | 0 | 3.6 ms |
| 2 | basyx | 253 | 6.4 ms | 7.8 ms | 11.0 ms | 1.0 ms | 11.4 ms | 0 | 247 | 4.3 ms |
| 2 | adapter | 500 | 1.3 ms | 2.5 ms | 6.0 ms | 0.0 ms | 8.4 ms | 0 | 0 | 4.3 ms |
| 5 | basyx | 109 | 4.5 ms | 27.8 ms | 41.9 ms | -1.6 ms | 47.4 ms | 1 | 391 | 5.3 ms |
| 5 | adapter | 500 | 1.4 ms | 11.5 ms | 34.5 ms | 0.0 ms | 43.1 ms | 0 | 0 | 5.3 ms |
| 10 | basyx | 119 | 1.1 ms | 5.2 ms | 6.2 ms | -6.6 ms | 7.0 ms | 24 | 381 | 6.0 ms |
| 10 | adapter | 500 | 2.2 ms | 69.1 ms | 107.3 ms | 0.0 ms | 114.5 ms | 0 | 0 | 6.0 ms |
| 20 | basyx | 109 | -0.5 ms | 31.5 ms | 35.4 ms | -8.9 ms | 37.6 ms | 55 | 391 | 7.8 ms |
| 20 | adapter | 500 | 112.9 ms | 194.1 ms | 206.8 ms | 0.5 ms | 208.8 ms | 0 | 0 | 7.8 ms |
| 50 | basyx | 128 | -4.6 ms | 40.1 ms | 44.3 ms | -9.9 ms | 47.7 ms | 98 | 372 | 9.9 ms |
| 50 | adapter | 500 | 43.3 ms | 67.3 ms | 84.1 ms | 0.5 ms | 87.0 ms | 0 | 0 | 9.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.7% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.2 ms | 6.2% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.8 ms | 1.4 ms | 1.7 ms | 55.9% |
| store | 1000 | 0.5 ms | 0.9 ms | 1.2 ms | 36.0% |
| **pipeline** | 1000 | 1.5 ms | 2.4 ms | 3.0 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.0% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 7.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.6 ms | 0.9 ms | 1.1 ms | 54.5% |
| store | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 36.0% |
| **pipeline** | 500 | 1.2 ms | 1.5 ms | 1.8 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.3% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 4.9% |
| handoff | 500 | 0.0 ms | 1.4 ms | 1.5 ms | 27.5% |
| publish | 500 | 0.6 ms | 0.8 ms | 1.0 ms | 39.1% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 27.2% |
| **pipeline** | 500 | 1.4 ms | 2.2 ms | 2.5 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.4% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.8% |
| handoff | 500 | 0.5 ms | 1.2 ms | 1.6 ms | 31.6% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 33.9% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 27.2% |
| **pipeline** | 500 | 1.2 ms | 2.2 ms | 30.7 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.4 ms — the decomposition accounts for about 84% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.0% |
| handoff | 500 | 0.5 ms | 1.2 ms | 1.5 ms | 33.6% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 32.5% |
| store | 500 | 0.3 ms | 0.6 ms | 0.6 ms | 26.5% |
| **pipeline** | 500 | 1.3 ms | 2.3 ms | 2.6 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 2.2 ms — the decomposition accounts for about 60% of the measured latency; the remaining 0.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 4.7% |
| handoff | 500 | 0.8 ms | 1.5 ms | 3.8 ms | 42.9% |
| publish | 500 | 0.5 ms | 0.9 ms | 1.5 ms | 27.0% |
| store | 500 | 0.4 ms | 0.8 ms | 1.3 ms | 24.2% |
| **pipeline** | 500 | 1.9 ms | 3.2 ms | 54.2 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 112.9 ms — the decomposition accounts for about 2% of the measured latency; the remaining 111.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.4% |
| handoff | 500 | 0.5 ms | 1.4 ms | 2.2 ms | 42.2% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.3 ms | 26.8% |
| store | 500 | 0.3 ms | 0.8 ms | 1.0 ms | 24.5% |
| **pipeline** | 500 | 1.1 ms | 3.1 ms | 4.3 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 43.3 ms — the decomposition accounts for about 2% of the measured latency; the remaining 42.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

## mongo-kafka-c2b-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-16T22:53:51Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/32385 | 245 | 245 | 0/255 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6786 | 383 | 383 | 0/117 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/11026 | 351 | 351 | 0/149 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0271% | 2/7381 | 378 | 378 | 0/122 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0366% | 2/5460 | 395 | 395 | 0/105 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.2 ms | 10.9 ms | 12.8 ms | 0.5 ms | 15.3 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 0.5 ms | 5.5 ms | 7.4 ms | 0.0 ms | 9.7 ms | 0 | 0 | 3.7 ms |
| 1 | basyx | 500 | 6.2 ms | 10.7 ms | 12.4 ms | 0.6 ms | 14.1 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 0.5 ms | 5.3 ms | 7.0 ms | 0.0 ms | 7.5 ms | 0 | 0 | 3.7 ms |
| 2 | basyx | 255 | 6.0 ms | 7.1 ms | 11.6 ms | 0.0 ms | 12.0 ms | 0 | 245 | 4.2 ms |
| 2 | adapter | 500 | 0.9 ms | 2.4 ms | 6.6 ms | 0.0 ms | 7.1 ms | 0 | 0 | 4.2 ms |
| 5 | basyx | 117 | 3.7 ms | 5.2 ms | 8.9 ms | -6.8 ms | 10.4 ms | 6 | 383 | 5.1 ms |
| 5 | adapter | 500 | 1.1 ms | 2.2 ms | 6.5 ms | 0.0 ms | 8.2 ms | 0 | 0 | 5.1 ms |
| 10 | basyx | 149 | 1.1 ms | 5.2 ms | 5.7 ms | -4.1 ms | 8.3 ms | 35 | 351 | 5.6 ms |
| 10 | adapter | 500 | 1.6 ms | 3.9 ms | 4.9 ms | 0.0 ms | 6.5 ms | 0 | 0 | 5.6 ms |
| 20 | basyx | 122 | -1.6 ms | 3.4 ms | 4.3 ms | -8.7 ms | 4.4 ms | 75 | 378 | 7.5 ms |
| 20 | adapter | 500 | 17.5 ms | 33.9 ms | 36.4 ms | 0.0 ms | 38.3 ms | 0 | 0 | 7.5 ms |
| 50 | basyx | 105 | -4.5 ms | 1.0 ms | 14.5 ms | -11.0 ms | 15.4 ms | 97 | 395 | 9.3 ms |
| 50 | adapter | 500 | 135.3 ms | 161.3 ms | 163.7 ms | 0.0 ms | 164.6 ms | 0 | 0 | 9.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 2.5% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.2 ms | 8.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.5 ms | 0.7 ms | 0.9 ms | 52.6% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 35.8% |
| **pipeline** | 1000 | 0.9 ms | 1.2 ms | 1.5 ms | 100% |

Pipeline p50 0.9 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.5% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 9.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.3% |
| publish | 500 | 0.5 ms | 0.6 ms | 0.8 ms | 51.9% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 36.2% |
| **pipeline** | 500 | 0.9 ms | 1.2 ms | 1.3 ms | 100% |

Pipeline p50 0.9 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 6.6% |
| handoff | 500 | 0.0 ms | 1.0 ms | 1.2 ms | 26.8% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 37.7% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 27.4% |
| **pipeline** | 500 | 1.1 ms | 1.6 ms | 1.9 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 0.9 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.7% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.9% |
| handoff | 500 | 0.4 ms | 0.9 ms | 1.0 ms | 28.8% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 34.5% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 28.1% |
| **pipeline** | 500 | 1.0 ms | 1.6 ms | 1.8 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 1.1 ms — the decomposition accounts for about 92% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.5% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.5% |
| handoff | 500 | 0.5 ms | 1.0 ms | 1.2 ms | 31.0% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.6 ms | 32.7% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 28.3% |
| **pipeline** | 500 | 1.1 ms | 1.9 ms | 2.1 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 72% of the measured latency; the remaining 0.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.1% |
| handoff | 500 | 0.6 ms | 1.2 ms | 1.4 ms | 41.4% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 27.1% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 25.1% |
| **pipeline** | 500 | 1.5 ms | 2.3 ms | 2.6 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 17.5 ms — the decomposition accounts for about 9% of the measured latency; the remaining 16.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.1% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.4% |
| handoff | 500 | 0.5 ms | 1.2 ms | 1.6 ms | 42.9% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.0 ms | 26.1% |
| store | 500 | 0.3 ms | 0.7 ms | 0.9 ms | 24.5% |
| **pipeline** | 500 | 1.0 ms | 2.6 ms | 3.2 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 135.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 134.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

## mongo-kafka-c2b-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-16T22:56:18Z.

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
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5886 | 391 | 391 | 0/109 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8001 | 373 | 373 | 0/127 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0267% | 2/7503 | 377 | 377 | 0/123 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0635% | 5/7875 | 374 | 374 | 0/126 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.2 ms | 10.5 ms | 12.5 ms | 0.0 ms | 15.6 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 0.5 ms | 5.1 ms | 6.7 ms | 0.0 ms | 9.9 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 6.2 ms | 10.8 ms | 12.8 ms | 0.0 ms | 16.9 ms | 0 | 0 | 4.0 ms |
| 1 | adapter | 500 | 0.5 ms | 5.3 ms | 6.8 ms | 0.0 ms | 11.3 ms | 0 | 0 | 4.0 ms |
| 2 | basyx | 254 | 5.9 ms | 6.3 ms | 10.3 ms | 0.0 ms | 12.4 ms | 0 | 246 | 4.2 ms |
| 2 | adapter | 500 | 0.7 ms | 2.7 ms | 5.7 ms | 0.0 ms | 7.0 ms | 0 | 0 | 4.2 ms |
| 5 | basyx | 109 | 4.2 ms | 5.2 ms | 6.1 ms | -1.9 ms | 11.7 ms | 1 | 391 | 5.2 ms |
| 5 | adapter | 500 | 1.0 ms | 2.1 ms | 6.0 ms | 0.0 ms | 7.4 ms | 0 | 0 | 5.2 ms |
| 10 | basyx | 127 | 0.7 ms | 5.1 ms | 6.5 ms | -4.3 ms | 8.1 ms | 26 | 373 | 5.8 ms |
| 10 | adapter | 500 | 2.2 ms | 95.5 ms | 109.6 ms | 0.0 ms | 114.5 ms | 0 | 0 | 5.8 ms |
| 20 | basyx | 123 | -1.4 ms | 3.5 ms | 4.1 ms | -7.4 ms | 6.2 ms | 74 | 377 | 7.1 ms |
| 20 | adapter | 500 | 7.3 ms | 12.8 ms | 14.6 ms | 0.0 ms | 15.9 ms | 0 | 0 | 7.1 ms |
| 50 | basyx | 126 | -5.2 ms | 0.8 ms | 4.2 ms | -24.1 ms | 5.8 ms | 116 | 374 | 9.4 ms |
| 50 | adapter | 500 | 117.7 ms | 146.1 ms | 150.6 ms | 1.3 ms | 152.9 ms | 0 | 0 | 9.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 2.7% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.3 ms | 9.6% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.8 ms | 51.9% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 35.6% |
| **pipeline** | 1000 | 0.9 ms | 1.1 ms | 1.4 ms | 100% |

Pipeline p50 0.9 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.5% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 9.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.3% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 50.9% |
| store | 500 | 0.3 ms | 0.4 ms | 0.7 ms | 36.8% |
| **pipeline** | 500 | 0.8 ms | 1.1 ms | 1.4 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.7% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 6.9% |
| handoff | 500 | 0.0 ms | 0.9 ms | 1.1 ms | 25.8% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 37.3% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 28.3% |
| **pipeline** | 500 | 1.0 ms | 1.6 ms | 1.8 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 0.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 6.7% |
| handoff | 500 | 0.4 ms | 0.8 ms | 1.0 ms | 30.2% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 33.6% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 27.9% |
| **pipeline** | 500 | 1.0 ms | 1.6 ms | 1.9 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 1.0 ms — the decomposition accounts for about 93% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.4% |
| handoff | 500 | 0.4 ms | 1.0 ms | 1.3 ms | 32.3% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 32.5% |
| store | 500 | 0.3 ms | 0.5 ms | 0.5 ms | 27.3% |
| **pipeline** | 500 | 1.1 ms | 1.8 ms | 2.2 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 2.2 ms — the decomposition accounts for about 51% of the measured latency; the remaining 1.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.3% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.6% |
| handoff | 500 | 0.5 ms | 1.0 ms | 1.2 ms | 39.1% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 27.9% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 26.1% |
| **pipeline** | 500 | 1.2 ms | 1.9 ms | 2.3 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 7.3 ms — the decomposition accounts for about 17% of the measured latency; the remaining 6.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.8% |
| handoff | 500 | 0.4 ms | 1.1 ms | 1.4 ms | 42.3% |
| publish | 500 | 0.3 ms | 0.7 ms | 0.9 ms | 26.3% |
| store | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 24.4% |
| **pipeline** | 500 | 1.0 ms | 2.3 ms | 3.0 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 117.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 116.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

## mongo-kafka-c2b-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-16T22:58:45Z.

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
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6105 | 389 | 389 | 0/111 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7626 | 376 | 376 | 0/124 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6670 | 384 | 384 | 0/116 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1587% | 9/5671 | 393 | 393 | 0/107 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.1 ms | 10.7 ms | 12.7 ms | 0.5 ms | 14.6 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 0.5 ms | 5.2 ms | 7.3 ms | 0.0 ms | 8.2 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 6.1 ms | 10.7 ms | 12.9 ms | 0.5 ms | 13.2 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 0.5 ms | 5.2 ms | 7.2 ms | 0.0 ms | 9.1 ms | 0 | 0 | 3.8 ms |
| 2 | basyx | 251 | 5.9 ms | 6.7 ms | 10.1 ms | 1.3 ms | 11.4 ms | 0 | 249 | 4.2 ms |
| 2 | adapter | 500 | 0.6 ms | 2.9 ms | 6.0 ms | 0.0 ms | 7.0 ms | 0 | 0 | 4.2 ms |
| 5 | basyx | 111 | 4.2 ms | 5.0 ms | 6.0 ms | -2.8 ms | 6.9 ms | 3 | 389 | 5.3 ms |
| 5 | adapter | 500 | 1.1 ms | 2.7 ms | 6.7 ms | 0.0 ms | 7.7 ms | 0 | 0 | 5.3 ms |
| 10 | basyx | 124 | 0.5 ms | 4.6 ms | 6.5 ms | -4.6 ms | 9.9 ms | 40 | 376 | 5.6 ms |
| 10 | adapter | 500 | 1.5 ms | 3.5 ms | 5.2 ms | 0.0 ms | 8.0 ms | 0 | 0 | 5.6 ms |
| 20 | basyx | 116 | -1.6 ms | 3.8 ms | 4.1 ms | -6.8 ms | 4.5 ms | 71 | 384 | 6.9 ms |
| 20 | adapter | 500 | 5.4 ms | 9.0 ms | 10.1 ms | 0.0 ms | 11.0 ms | 0 | 0 | 6.9 ms |
| 50 | basyx | 107 | -5.2 ms | 1.4 ms | 6.0 ms | -30.5 ms | 6.2 ms | 88 | 393 | 9.8 ms |
| 50 | adapter | 500 | 132.9 ms | 162.0 ms | 164.5 ms | 1.0 ms | 165.9 ms | 0 | 0 | 9.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 2.5% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.3 ms | 9.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 50.4% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 37.2% |
| **pipeline** | 1000 | 0.8 ms | 1.1 ms | 1.3 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.4% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.3 ms | 9.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 50.8% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 37.2% |
| **pipeline** | 500 | 0.8 ms | 1.1 ms | 1.3 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 6.9% |
| handoff | 500 | 0.0 ms | 0.9 ms | 1.0 ms | 26.4% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 36.8% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 28.3% |
| **pipeline** | 500 | 1.0 ms | 1.6 ms | 1.8 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 0.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 6.7% |
| handoff | 500 | 0.4 ms | 0.8 ms | 0.9 ms | 30.2% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.5 ms | 33.6% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 27.9% |
| **pipeline** | 500 | 1.0 ms | 1.6 ms | 1.8 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 1.1 ms — the decomposition accounts for about 91% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.4% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.3% |
| handoff | 500 | 0.4 ms | 0.9 ms | 1.1 ms | 32.6% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 31.8% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 27.8% |
| **pipeline** | 500 | 1.1 ms | 1.8 ms | 2.1 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 1.5 ms — the decomposition accounts for about 72% of the measured latency; the remaining 0.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.3% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.9% |
| handoff | 500 | 0.5 ms | 1.0 ms | 1.3 ms | 38.0% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 28.6% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 26.2% |
| **pipeline** | 500 | 1.2 ms | 2.0 ms | 2.4 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 5.4 ms — the decomposition accounts for about 23% of the measured latency; the remaining 4.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.7% |
| handoff | 500 | 0.4 ms | 1.1 ms | 1.5 ms | 42.4% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.1 ms | 26.5% |
| store | 500 | 0.2 ms | 0.6 ms | 0.8 ms | 24.2% |
| **pipeline** | 500 | 1.0 ms | 2.6 ms | 3.2 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 132.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 131.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

## mongo-kafka-c2b-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-16T23:01:12Z.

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
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6105 | 389 | 389 | 0/111 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0358% | 4/11175 | 350 | 350 | 0/150 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0140% | 1/7140 | 380 | 380 | 0/120 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1349% | 9/6670 | 384 | 384 | 0/116 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.1 ms | 10.8 ms | 12.6 ms | 0.0 ms | 15.3 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 0.5 ms | 5.3 ms | 7.0 ms | 0.0 ms | 9.0 ms | 0 | 0 | 3.7 ms |
| 1 | basyx | 500 | 6.1 ms | 11.2 ms | 13.5 ms | 0.5 ms | 16.6 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 0.5 ms | 5.3 ms | 6.9 ms | 0.0 ms | 10.7 ms | 0 | 0 | 3.7 ms |
| 2 | basyx | 253 | 5.9 ms | 6.4 ms | 11.0 ms | 0.5 ms | 12.5 ms | 0 | 247 | 4.3 ms |
| 2 | adapter | 500 | 0.5 ms | 6.6 ms | 76.4 ms | 0.0 ms | 110.5 ms | 0 | 0 | 4.3 ms |
| 5 | basyx | 111 | 4.1 ms | 5.0 ms | 7.4 ms | -0.7 ms | 8.5 ms | 2 | 389 | 5.2 ms |
| 5 | adapter | 500 | 1.0 ms | 2.4 ms | 6.8 ms | 0.0 ms | 8.4 ms | 0 | 0 | 5.2 ms |
| 10 | basyx | 150 | 0.5 ms | 4.9 ms | 5.4 ms | -6.9 ms | 6.9 ms | 35 | 350 | 5.8 ms |
| 10 | adapter | 500 | 1.6 ms | 3.4 ms | 5.5 ms | 0.0 ms | 7.2 ms | 0 | 0 | 5.8 ms |
| 20 | basyx | 120 | -1.1 ms | 3.0 ms | 4.7 ms | -7.2 ms | 4.9 ms | 67 | 380 | 6.9 ms |
| 20 | adapter | 500 | 5.2 ms | 9.3 ms | 10.5 ms | 0.0 ms | 11.7 ms | 0 | 0 | 6.9 ms |
| 50 | basyx | 116 | -5.0 ms | 0.5 ms | 3.1 ms | -19.9 ms | 3.1 ms | 108 | 384 | 8.9 ms |
| 50 | adapter | 500 | 125.9 ms | 159.7 ms | 162.8 ms | 0.5 ms | 164.2 ms | 0 | 0 | 8.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 2.5% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.3 ms | 9.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 50.9% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 36.6% |
| **pipeline** | 1000 | 0.8 ms | 1.1 ms | 1.3 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.3 ms | 9.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 51.4% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 36.2% |
| **pipeline** | 500 | 0.8 ms | 1.1 ms | 1.3 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.7% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 7.0% |
| handoff | 500 | 0.0 ms | 0.9 ms | 1.1 ms | 25.8% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 37.0% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 28.6% |
| **pipeline** | 500 | 1.0 ms | 1.5 ms | 1.8 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 6.8% |
| handoff | 500 | 0.4 ms | 0.8 ms | 1.0 ms | 29.5% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 33.9% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 28.1% |
| **pipeline** | 500 | 1.0 ms | 1.6 ms | 1.9 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 1.0 ms — the decomposition accounts for about 92% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.5% |
| handoff | 500 | 0.4 ms | 1.0 ms | 1.2 ms | 31.7% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 32.7% |
| store | 500 | 0.3 ms | 0.5 ms | 0.5 ms | 27.5% |
| **pipeline** | 500 | 1.1 ms | 1.8 ms | 2.1 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 69% of the measured latency; the remaining 0.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.3% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.7% |
| handoff | 500 | 0.5 ms | 1.0 ms | 1.2 ms | 38.0% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 28.7% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 26.2% |
| **pipeline** | 500 | 1.2 ms | 1.9 ms | 2.3 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 5.2 ms — the decomposition accounts for about 23% of the measured latency; the remaining 4.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.5% |
| handoff | 500 | 0.5 ms | 1.1 ms | 1.5 ms | 42.5% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.0 ms | 26.8% |
| store | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 24.0% |
| **pipeline** | 500 | 1.1 ms | 2.4 ms | 2.9 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 125.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 124.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

