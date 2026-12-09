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

## mongo-kafka-c2b-bridge (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T19:01:54Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | bridge | `ordering-bridge` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0285% | 2/7021 | 381 | 381 | 0/119 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.9 ms | 5.0 ms | 7.7 ms | -4.5 ms | 16.2 ms | 3 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 1.9 ms | 4.4 ms | 7.3 ms | -0.6 ms | 16.2 ms | 2 | 0 | 3.8 ms |
| 1 | bridge | 1000 | 1.9 ms | 4.3 ms | 7.3 ms | -4.5 ms | 16.2 ms | 3 | 0 | 3.8 ms |
| 1 | basyx | 500 | 1.5 ms | 3.4 ms | 5.7 ms | -1.1 ms | 15.6 ms | 1 | 0 | 4.0 ms |
| 1 | adapter | 500 | 1.6 ms | 3.4 ms | 5.6 ms | 0.0 ms | 16.6 ms | 0 | 0 | 4.0 ms |
| 1 | bridge | 500 | 1.6 ms | 212.5 ms | 332.8 ms | 0.0 ms | 363.4 ms | 0 | 0 | 4.0 ms |
| 10 | basyx | 119 | -8.1 ms | 47.6 ms | 54.1 ms | -19.3 ms | 55.5 ms | 92 | 381 | 12.6 ms |
| 10 | adapter | 500 | 246.4 ms | 282.3 ms | 284.6 ms | 3.4 ms | 287.1 ms | 0 | 0 | 12.6 ms |
| 10 | bridge | 500 | 229.1 ms | 282.2 ms | 287.1 ms | 2.4 ms | 293.5 ms | 0 | 0 | 12.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.7% |
| reconstruct | 1000 | 0.8 ms | 1.8 ms | 2.4 ms | 43.0% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.7 ms | 1.2 ms | 2.7 ms | 32.8% |
| store | 1000 | 0.5 ms | 0.8 ms | 1.1 ms | 22.5% |
| **pipeline** | 1000 | 2.1 ms | 3.3 ms | 4.6 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 1.9 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.2 ms | 49.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.5 ms | 0.8 ms | 2.1 ms | 28.1% |
| store | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 20.8% |
| **pipeline** | 500 | 1.8 ms | 2.9 ms | 3.9 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 1.3 ms | 2.9 ms | 4.1 ms | 47.3% |
| handoff | 500 | 0.0 ms | 1.5 ms | 52.4 ms | 8.0% |
| publish | 500 | 0.6 ms | 1.4 ms | 6.4 ms | 22.6% |
| store | 500 | 0.5 ms | 1.1 ms | 53.0 ms | 20.8% |
| **pipeline** | 500 | 2.8 ms | 20.3 ms | 60.4 ms | 100% |

Pipeline p50 2.8 ms of end-to-end p50 246.4 ms — the decomposition accounts for about 1% of the measured latency; the remaining 243.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-bridge (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T19:03:13Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | bridge | `ordering-bridge` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6786 | 383 | 383 | 0/117 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.4 ms | 3.7 ms | 7.4 ms | -5.5 ms | 14.7 ms | 5 | 0 | 4.1 ms |
| 1 | adapter | 1000 | 1.5 ms | 4.3 ms | 7.7 ms | -1.8 ms | 15.4 ms | 3 | 0 | 4.1 ms |
| 1 | bridge | 1000 | 1.7 ms | 4.7 ms | 7.9 ms | -1.1 ms | 15.9 ms | 2 | 0 | 4.1 ms |
| 1 | basyx | 500 | 1.1 ms | 3.7 ms | 7.3 ms | -3.4 ms | 8.9 ms | 2 | 0 | 4.3 ms |
| 1 | adapter | 500 | 1.5 ms | 4.2 ms | 7.7 ms | 0.0 ms | 8.7 ms | 0 | 0 | 4.3 ms |
| 1 | bridge | 500 | 1.6 ms | 4.7 ms | 8.0 ms | -0.5 ms | 9.5 ms | 1 | 0 | 4.3 ms |
| 10 | basyx | 117 | -8.7 ms | -3.9 ms | -2.0 ms | -18.6 ms | 2.4 ms | 116 | 383 | 13.1 ms |
| 10 | adapter | 500 | 24.5 ms | 33.5 ms | 36.2 ms | 1.6 ms | 39.3 ms | 0 | 0 | 13.1 ms |
| 10 | bridge | 500 | 35.1 ms | 43.7 ms | 44.8 ms | 1.6 ms | 47.2 ms | 0 | 0 | 13.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.8% |
| reconstruct | 1000 | 0.8 ms | 1.9 ms | 3.0 ms | 50.6% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.5 ms | 0.8 ms | 1.2 ms | 27.0% |
| store | 1000 | 0.4 ms | 0.5 ms | 0.7 ms | 20.3% |
| **pipeline** | 1000 | 1.8 ms | 2.9 ms | 4.0 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.4 ms | 51.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.5 ms | 0.7 ms | 2.3 ms | 26.8% |
| store | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 19.9% |
| **pipeline** | 500 | 1.7 ms | 2.9 ms | 4.0 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 1.1 ms | 2.3 ms | 2.9 ms | 51.7% |
| handoff | 500 | 0.0 ms | 0.7 ms | 1.9 ms | 4.9% |
| publish | 500 | 0.5 ms | 1.0 ms | 1.9 ms | 22.4% |
| store | 500 | 0.4 ms | 0.8 ms | 1.5 ms | 19.6% |
| **pipeline** | 500 | 2.2 ms | 4.0 ms | 4.9 ms | 100% |

Pipeline p50 2.2 ms of end-to-end p50 24.5 ms — the decomposition accounts for about 9% of the measured latency; the remaining 22.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-bridge (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T19:04:29Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | bridge | `ordering-bridge` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0328% | 2/6105 | 389 | 389 | 0/111 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.0 ms | 2.9 ms | 6.5 ms | -1.4 ms | 13.3 ms | 5 | 0 | 4.4 ms |
| 1 | adapter | 1000 | 1.4 ms | 3.6 ms | 7.1 ms | -1.4 ms | 15.5 ms | 4 | 0 | 4.4 ms |
| 1 | bridge | 1000 | 1.5 ms | 4.4 ms | 7.7 ms | -0.9 ms | 15.5 ms | 2 | 0 | 4.4 ms |
| 1 | basyx | 500 | 1.1 ms | 4.4 ms | 7.4 ms | -0.5 ms | 8.7 ms | 1 | 0 | 4.2 ms |
| 1 | adapter | 500 | 1.4 ms | 5.1 ms | 7.4 ms | -0.5 ms | 9.6 ms | 1 | 0 | 4.2 ms |
| 1 | bridge | 500 | 1.7 ms | 4.6 ms | 7.5 ms | -0.5 ms | 10.0 ms | 1 | 0 | 4.2 ms |
| 10 | basyx | 111 | -8.9 ms | -3.3 ms | -2.0 ms | -16.6 ms | -0.5 ms | 111 | 389 | 12.7 ms |
| 10 | adapter | 500 | 33.2 ms | 48.0 ms | 50.7 ms | 1.0 ms | 56.0 ms | 0 | 0 | 12.7 ms |
| 10 | bridge | 500 | 51.0 ms | 69.8 ms | 71.9 ms | 1.0 ms | 72.9 ms | 0 | 0 | 12.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 1000 | 0.8 ms | 1.8 ms | 2.4 ms | 51.1% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.5 ms | 0.7 ms | 1.7 ms | 27.1% |
| store | 1000 | 0.3 ms | 0.5 ms | 1.0 ms | 19.8% |
| **pipeline** | 1000 | 1.7 ms | 2.8 ms | 3.8 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 2.0% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.9 ms | 51.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.5 ms | 0.7 ms | 1.5 ms | 27.0% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 19.7% |
| **pipeline** | 500 | 1.8 ms | 3.0 ms | 4.0 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 1.1 ms | 2.3 ms | 3.0 ms | 51.7% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.3 ms | 5.1% |
| publish | 500 | 0.5 ms | 1.0 ms | 1.6 ms | 22.3% |
| store | 500 | 0.4 ms | 0.7 ms | 1.4 ms | 19.5% |
| **pipeline** | 500 | 2.2 ms | 3.8 ms | 4.9 ms | 100% |

Pipeline p50 2.2 ms of end-to-end p50 33.2 ms — the decomposition accounts for about 7% of the measured latency; the remaining 31.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-bridge (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T19:05:44Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | bridge | `ordering-bridge` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0187% | 1/5356 | 396 | 396 | 0/104 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.1 ms | 5.3 ms | 7.3 ms | -1.2 ms | 15.3 ms | 4 | 0 | 4.2 ms |
| 1 | adapter | 1000 | 1.5 ms | 5.6 ms | 7.8 ms | -1.7 ms | 15.8 ms | 4 | 0 | 4.2 ms |
| 1 | bridge | 1000 | 1.7 ms | 5.8 ms | 8.1 ms | -1.1 ms | 15.3 ms | 3 | 0 | 4.2 ms |
| 1 | basyx | 500 | 0.9 ms | 2.3 ms | 5.0 ms | -0.5 ms | 13.7 ms | 2 | 0 | 4.4 ms |
| 1 | adapter | 500 | 1.3 ms | 3.1 ms | 5.9 ms | -0.5 ms | 14.6 ms | 1 | 0 | 4.4 ms |
| 1 | bridge | 500 | 1.6 ms | 3.6 ms | 5.9 ms | -0.5 ms | 14.6 ms | 1 | 0 | 4.4 ms |
| 10 | basyx | 104 | -8.6 ms | -4.1 ms | 0.7 ms | -17.0 ms | 1.1 ms | 102 | 396 | 12.4 ms |
| 10 | adapter | 500 | 21.0 ms | 30.6 ms | 33.7 ms | 0.0 ms | 34.9 ms | 0 | 0 | 12.4 ms |
| 10 | bridge | 500 | 31.1 ms | 38.1 ms | 41.9 ms | 0.0 ms | 44.3 ms | 0 | 0 | 12.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 1000 | 0.8 ms | 1.8 ms | 2.4 ms | 50.9% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.5 ms | 0.7 ms | 1.0 ms | 27.2% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.7 ms | 20.0% |
| **pipeline** | 1000 | 1.7 ms | 2.7 ms | 3.8 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.4 ms | 52.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.4 ms | 0.7 ms | 1.0 ms | 26.7% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 19.2% |
| **pipeline** | 500 | 1.7 ms | 2.6 ms | 4.2 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 1.0 ms | 2.2 ms | 2.7 ms | 53.1% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.9 ms | 4.0% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.2 ms | 22.5% |
| store | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 19.1% |
| **pipeline** | 500 | 2.1 ms | 3.5 ms | 4.3 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 21.0 ms — the decomposition accounts for about 10% of the measured latency; the remaining 18.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-bridge (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T19:07:00Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | bridge | `ordering-bridge` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5356 | 396 | 396 | 0/104 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.9 ms | 2.1 ms | 5.2 ms | -1.2 ms | 12.9 ms | 4 | 0 | 4.5 ms |
| 1 | adapter | 1000 | 1.3 ms | 3.2 ms | 5.9 ms | -1.0 ms | 16.5 ms | 3 | 0 | 4.5 ms |
| 1 | bridge | 1000 | 1.5 ms | 3.8 ms | 6.7 ms | -1.0 ms | 15.2 ms | 3 | 0 | 4.5 ms |
| 1 | basyx | 500 | 0.8 ms | 3.0 ms | 5.7 ms | -7.7 ms | 7.2 ms | 2 | 0 | 4.5 ms |
| 1 | adapter | 500 | 1.4 ms | 3.7 ms | 7.2 ms | -1.3 ms | 9.5 ms | 2 | 0 | 4.5 ms |
| 1 | bridge | 500 | 1.5 ms | 4.2 ms | 7.2 ms | -1.8 ms | 9.3 ms | 2 | 0 | 4.5 ms |
| 10 | basyx | 104 | -8.8 ms | -3.7 ms | -2.3 ms | -17.5 ms | -2.2 ms | 104 | 396 | 12.8 ms |
| 10 | adapter | 500 | 31.9 ms | 46.6 ms | 51.1 ms | 1.5 ms | 52.5 ms | 0 | 0 | 12.8 ms |
| 10 | bridge | 500 | 32.4 ms | 45.8 ms | 48.6 ms | 1.5 ms | 51.4 ms | 0 | 0 | 12.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 1000 | 0.8 ms | 1.9 ms | 2.4 ms | 52.5% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.4 ms | 0.7 ms | 1.0 ms | 26.3% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 19.2% |
| **pipeline** | 1000 | 1.6 ms | 2.7 ms | 3.7 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.4 ms | 52.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.7 ms | 1.7 ms | 26.6% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 19.0% |
| **pipeline** | 500 | 1.7 ms | 2.8 ms | 4.1 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 1.0 ms | 2.3 ms | 3.2 ms | 52.3% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.2 ms | 4.5% |
| publish | 500 | 0.4 ms | 1.0 ms | 1.6 ms | 22.3% |
| store | 500 | 0.4 ms | 0.7 ms | 1.0 ms | 19.6% |
| **pipeline** | 500 | 2.1 ms | 3.8 ms | 4.7 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 31.9 ms — the decomposition accounts for about 7% of the measured latency; the remaining 29.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

