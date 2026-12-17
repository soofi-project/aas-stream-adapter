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

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-16T22:20:08Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0092% | 1/10878 | 352 | 352 | 0/148 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/1378 | 447 | 447 | 0/53 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 7.0 ms | 11.3 ms | 14.0 ms | 0.0 ms | 17.6 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 1000 | 2.0 ms | 6.4 ms | 9.0 ms | 0.0 ms | 11.4 ms | 0 | 0 | 3.9 ms |
| 1 | basyx | 500 | 6.5 ms | 8.8 ms | 13.0 ms | 1.7 ms | 14.5 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.8 ms | 3.7 ms | 8.4 ms | 0.0 ms | 9.7 ms | 0 | 0 | 3.8 ms |
| 10 | basyx | 148 | 0.5 ms | 4.7 ms | 6.7 ms | -6.4 ms | 9.0 ms | 59 | 352 | 7.7 ms |
| 10 | adapter | 53 | 4.0 ms | 33.8 ms | 75.9 ms | 0.0 ms | 75.9 ms | 0 | 447 | 7.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.5% |
| reconstruct | 1000 | 0.9 ms | 1.7 ms | 2.0 ms | 41.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.8 ms | 1.3 ms | 1.6 ms | 35.3% |
| store | 1000 | 0.5 ms | 0.8 ms | 1.1 ms | 21.7% |
| **pipeline** | 1000 | 2.2 ms | 3.3 ms | 3.9 ms | 100% |

Pipeline p50 2.2 ms of end-to-end p50 2.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.6% |
| reconstruct | 500 | 0.9 ms | 1.7 ms | 1.9 ms | 46.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.6 ms | 0.8 ms | 0.9 ms | 31.1% |
| store | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 20.3% |
| **pipeline** | 500 | 1.9 ms | 2.9 ms | 3.2 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 1.8 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.2% |
| reconstruct | 500 | 1.0 ms | 2.3 ms | 2.9 ms | 43.6% |
| handoff | 500 | 0.0 ms | 1.0 ms | 1.4 ms | 8.4% |
| publish | 500 | 0.7 ms | 1.2 ms | 1.8 ms | 24.7% |
| store | 500 | 0.6 ms | 1.1 ms | 1.3 ms | 22.1% |
| **pipeline** | 500 | 2.8 ms | 4.5 ms | 5.7 ms | 100% |

Pipeline p50 2.8 ms of end-to-end p50 4.0 ms — the decomposition accounts for about 69% of the measured latency; the remaining 1.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-16T22:21:32Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0127% | 1/7875 | 374 | 374 | 0/126 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/3828 | 412 | 412 | 0/88 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.3 ms | 9.3 ms | 12.1 ms | 0.0 ms | 28.7 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 1.7 ms | 5.1 ms | 8.0 ms | 0.0 ms | 10.8 ms | 0 | 0 | 3.7 ms |
| 1 | basyx | 500 | 6.0 ms | 6.7 ms | 10.5 ms | 1.7 ms | 11.6 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.5 ms | 2.9 ms | 5.7 ms | 0.0 ms | 10.0 ms | 0 | 0 | 3.7 ms |
| 10 | basyx | 126 | -1.1 ms | 3.1 ms | 3.3 ms | -6.1 ms | 5.3 ms | 79 | 374 | 7.3 ms |
| 10 | adapter | 88 | 2.2 ms | 6.6 ms | 10.2 ms | -2.2 ms | 10.2 ms | 7 | 412 | 7.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.8% |
| reconstruct | 1000 | 0.9 ms | 1.7 ms | 2.0 ms | 50.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.5 ms | 0.7 ms | 0.9 ms | 28.5% |
| store | 1000 | 0.4 ms | 0.5 ms | 0.6 ms | 19.3% |
| **pipeline** | 1000 | 1.8 ms | 2.7 ms | 3.1 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 1.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.0 ms | 54.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 25.2% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 18.3% |
| **pipeline** | 500 | 1.6 ms | 2.7 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.3 ms | 55.2% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.9 ms | 3.0% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 21.7% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 18.8% |
| **pipeline** | 500 | 1.8 ms | 3.1 ms | 3.6 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 2.2 ms — the decomposition accounts for about 79% of the measured latency; the remaining 0.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-16T22:22:53Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/9591 | 361 | 361 | 0/139 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/4186 | 408 | 408 | 0/92 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.1 ms | 8.1 ms | 10.8 ms | 0.0 ms | 12.0 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 1.5 ms | 4.2 ms | 6.8 ms | 0.0 ms | 8.5 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 6.0 ms | 8.5 ms | 10.7 ms | 1.7 ms | 13.4 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.5 ms | 4.4 ms | 6.9 ms | 0.0 ms | 12.8 ms | 0 | 0 | 3.7 ms |
| 10 | basyx | 139 | 0.0 ms | 3.7 ms | 4.4 ms | -6.1 ms | 4.8 ms | 65 | 361 | 7.0 ms |
| 10 | adapter | 92 | 1.8 ms | 5.3 ms | 8.0 ms | -1.1 ms | 8.0 ms | 2 | 408 | 7.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.8% |
| reconstruct | 1000 | 0.8 ms | 1.7 ms | 2.0 ms | 53.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 25.7% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 18.5% |
| **pipeline** | 1000 | 1.6 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.8% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.0 ms | 54.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 25.3% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 18.3% |
| **pipeline** | 500 | 1.6 ms | 2.7 ms | 2.8 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.3 ms | 54.8% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.8 ms | 2.9% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.1 ms | 22.1% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 18.9% |
| **pipeline** | 500 | 1.8 ms | 3.2 ms | 3.6 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 1.8 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-16T22:24:14Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7260 | 379 | 379 | 0/121 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/5460 | 395 | 395 | 0/105 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.0 ms | 9.2 ms | 12.3 ms | -28.5 ms | 16.8 ms | 3 | 0 | 4.0 ms |
| 1 | adapter | 1000 | 1.6 ms | 4.6 ms | 8.9 ms | -34.2 ms | 19.4 ms | 5 | 0 | 4.0 ms |
| 1 | basyx | 500 | 5.9 ms | 6.6 ms | 9.9 ms | 1.7 ms | 12.6 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.5 ms | 2.8 ms | 5.7 ms | 0.0 ms | 8.4 ms | 0 | 0 | 3.7 ms |
| 10 | basyx | 121 | -0.5 ms | 3.4 ms | 5.7 ms | -8.6 ms | 6.8 ms | 64 | 379 | 7.3 ms |
| 10 | adapter | 105 | 1.9 ms | 6.1 ms | 6.8 ms | -2.4 ms | 7.4 ms | 8 | 395 | 7.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.9% |
| reconstruct | 1000 | 0.9 ms | 1.8 ms | 2.3 ms | 53.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.7 ms | 0.8 ms | 25.7% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 18.5% |
| **pipeline** | 1000 | 1.7 ms | 2.7 ms | 3.7 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 1.9 ms | 55.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 24.4% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 18.2% |
| **pipeline** | 500 | 1.6 ms | 2.5 ms | 2.8 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.3 ms | 56.5% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.7 ms | 2.3% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.1 ms | 21.3% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 18.7% |
| **pipeline** | 500 | 1.7 ms | 3.0 ms | 3.3 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.9 ms — the decomposition accounts for about 87% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-16T22:25:35Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7381 | 378 | 378 | 0/122 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/4278 | 407 | 407 | 0/93 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.0 ms | 9.3 ms | 11.2 ms | 1.6 ms | 14.5 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 1000 | 1.5 ms | 4.8 ms | 7.0 ms | 0.0 ms | 9.8 ms | 0 | 0 | 3.9 ms |
| 1 | basyx | 500 | 5.9 ms | 6.6 ms | 10.4 ms | 1.6 ms | 13.3 ms | 0 | 0 | 4.0 ms |
| 1 | adapter | 500 | 1.5 ms | 2.8 ms | 5.9 ms | 0.0 ms | 8.2 ms | 0 | 0 | 4.0 ms |
| 10 | basyx | 122 | 0.0 ms | 3.7 ms | 4.6 ms | -6.6 ms | 4.7 ms | 60 | 378 | 7.0 ms |
| 10 | adapter | 93 | 2.1 ms | 75.2 ms | 107.0 ms | -2.1 ms | 107.0 ms | 9 | 407 | 7.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.7% |
| reconstruct | 1000 | 0.8 ms | 1.8 ms | 2.0 ms | 55.6% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 24.7% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 17.9% |
| **pipeline** | 1000 | 1.6 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.7% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.0 ms | 55.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 24.5% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 18.2% |
| **pipeline** | 500 | 1.6 ms | 2.6 ms | 2.8 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.4 ms | 57.3% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.7 ms | 1.9% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.0 ms | 21.4% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 18.1% |
| **pipeline** | 500 | 1.7 ms | 2.9 ms | 3.3 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 2.1 ms — the decomposition accounts for about 80% of the measured latency; the remaining 0.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

