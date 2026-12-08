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

## mongo-kafka-c2b-nested-50k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T23:49:22Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0337% | 3/8911 | 366 | 366 | 0/134 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 2.1 ms | 5.1 ms | 7.8 ms | -1.7 ms | 16.7 ms | 1 | 0 | 4.4 ms |
| 1 | adapter | 1000 | 6.0 ms | 7.4 ms | 10.7 ms | 2.1 ms | 17.7 ms | 0 | 0 | 4.4 ms |
| 1 | basyx | 500 | 1.6 ms | 2.8 ms | 6.2 ms | 0.0 ms | 8.7 ms | 0 | 0 | 4.6 ms |
| 1 | adapter | 500 | 5.9 ms | 7.8 ms | 10.0 ms | 0.0 ms | 13.2 ms | 0 | 0 | 4.6 ms |
| 10 | basyx | 134 | -18.7 ms | 35.3 ms | 45.1 ms | -40.3 ms | 45.6 ms | 111 | 366 | 23.3 ms |
| 10 | adapter | 500 | 586.4 ms | 811.7 ms | 828.0 ms | 4.3 ms | 838.1 ms | 0 | 0 | 23.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.2 ms | 0.3 ms | 1.2% |
| reconstruct | 1000 | 4.3 ms | 5.1 ms | 5.6 ms | 71.2% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 1.1 ms | 1.6 ms | 2.0 ms | 18.8% |
| store | 1000 | 0.5 ms | 0.9 ms | 1.3 ms | 8.7% |
| **pipeline** | 1000 | 6.0 ms | 7.1 ms | 8.0 ms | 100% |

Pipeline p50 6.0 ms of end-to-end p50 6.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.1 ms | 0.3 ms | 1.2% |
| reconstruct | 500 | 4.3 ms | 5.0 ms | 5.9 ms | 73.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 1.0 ms | 1.4 ms | 1.7 ms | 17.6% |
| store | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 7.4% |
| **pipeline** | 500 | 5.8 ms | 6.6 ms | 7.8 ms | 100% |

Pipeline p50 5.8 ms of end-to-end p50 5.9 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.4 ms | 0.9% |
| reconstruct | 500 | 4.0 ms | 7.3 ms | 9.4 ms | 73.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.6% |
| publish | 500 | 0.8 ms | 2.0 ms | 3.6 ms | 16.9% |
| store | 500 | 0.4 ms | 1.1 ms | 1.7 ms | 8.1% |
| **pipeline** | 500 | 5.5 ms | 10.5 ms | 35.9 ms | 100% |

Pipeline p50 5.5 ms of end-to-end p50 586.4 ms — the decomposition accounts for about 1% of the measured latency; the remaining 580.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-50k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T23:50:47Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0083% | 1/12090 | 344 | 344 | 0/156 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.1 ms | 2.5 ms | 4.2 ms | 0.0 ms | 9.2 ms | 0 | 0 | 4.4 ms |
| 1 | adapter | 1000 | 6.0 ms | 7.6 ms | 9.3 ms | 2.0 ms | 13.5 ms | 0 | 0 | 4.4 ms |
| 1 | basyx | 500 | 1.0 ms | 2.2 ms | 4.6 ms | 0.0 ms | 6.0 ms | 0 | 0 | 4.3 ms |
| 1 | adapter | 500 | 5.9 ms | 7.7 ms | 9.3 ms | 2.0 ms | 11.1 ms | 0 | 0 | 4.3 ms |
| 10 | basyx | 156 | -226.0 ms | -30.8 ms | -16.2 ms | -330.0 ms | 1.0 ms | 155 | 344 | 229.3 ms |
| 10 | adapter | 500 | 735.6 ms | 1227.1 ms | 1275.3 ms | 6.5 ms | 1290.1 ms | 0 | 0 | 229.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.2 ms | 0.3 ms | 1.4% |
| reconstruct | 1000 | 4.5 ms | 5.3 ms | 5.7 ms | 76.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.8 ms | 1.3 ms | 1.5 ms | 15.6% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.7 ms | 6.2% |
| **pipeline** | 1000 | 5.9 ms | 6.7 ms | 7.2 ms | 100% |

Pipeline p50 5.9 ms of end-to-end p50 6.0 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 1.4% |
| reconstruct | 500 | 4.5 ms | 5.2 ms | 5.7 ms | 77.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.8 ms | 1.3 ms | 1.5 ms | 14.9% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 5.8% |
| **pipeline** | 500 | 5.8 ms | 6.4 ms | 7.1 ms | 100% |

Pipeline p50 5.8 ms of end-to-end p50 5.9 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 0.9% |
| reconstruct | 500 | 3.7 ms | 5.9 ms | 7.0 ms | 78.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 1.4 ms | 2.3 ms | 14.0% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 6.4% |
| **pipeline** | 500 | 4.7 ms | 7.7 ms | 8.8 ms | 100% |

Pipeline p50 4.7 ms of end-to-end p50 735.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 730.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-50k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T23:52:08Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/11026 | 351 | 351 | 0/149 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.0 ms | 2.6 ms | 4.9 ms | 0.0 ms | 6.4 ms | 0 | 0 | 4.3 ms |
| 1 | adapter | 1000 | 5.7 ms | 7.5 ms | 9.7 ms | 1.6 ms | 12.7 ms | 0 | 0 | 4.3 ms |
| 1 | basyx | 500 | 1.0 ms | 3.2 ms | 4.7 ms | 0.5 ms | 6.6 ms | 0 | 0 | 4.1 ms |
| 1 | adapter | 500 | 5.7 ms | 7.7 ms | 9.2 ms | 1.6 ms | 10.1 ms | 0 | 0 | 4.1 ms |
| 10 | basyx | 149 | -290.2 ms | -39.9 ms | -8.4 ms | -353.2 ms | 1.6 ms | 148 | 351 | 293.2 ms |
| 10 | adapter | 500 | 726.6 ms | 1242.1 ms | 1284.0 ms | 6.8 ms | 1297.0 ms | 0 | 0 | 293.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.2 ms | 0.2 ms | 1.2% |
| reconstruct | 1000 | 4.3 ms | 5.0 ms | 5.5 ms | 77.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.8 ms | 1.2 ms | 1.3 ms | 15.1% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 5.9% |
| **pipeline** | 1000 | 5.6 ms | 6.2 ms | 6.6 ms | 100% |

Pipeline p50 5.6 ms of end-to-end p50 5.7 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.2 ms | 0.2 ms | 1.2% |
| reconstruct | 500 | 4.3 ms | 5.0 ms | 5.4 ms | 77.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.8 ms | 1.2 ms | 1.3 ms | 15.3% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 6.0% |
| **pipeline** | 500 | 5.5 ms | 6.2 ms | 6.8 ms | 100% |

Pipeline p50 5.5 ms of end-to-end p50 5.7 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 0.9% |
| reconstruct | 500 | 3.8 ms | 6.0 ms | 7.7 ms | 77.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.7 ms | 1.5 ms | 2.2 ms | 15.1% |
| store | 500 | 0.3 ms | 0.6 ms | 1.1 ms | 6.6% |
| **pipeline** | 500 | 5.0 ms | 7.9 ms | 9.7 ms | 100% |

Pipeline p50 5.0 ms of end-to-end p50 726.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 721.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-50k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T23:53:28Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/10731 | 353 | 353 | 0/147 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.0 ms | 2.1 ms | 4.7 ms | 0.0 ms | 8.3 ms | 0 | 0 | 4.4 ms |
| 1 | adapter | 1000 | 5.7 ms | 7.1 ms | 9.4 ms | 1.7 ms | 13.9 ms | 0 | 0 | 4.4 ms |
| 1 | basyx | 500 | 1.0 ms | 2.1 ms | 5.0 ms | 0.0 ms | 7.1 ms | 0 | 0 | 4.5 ms |
| 1 | adapter | 500 | 5.7 ms | 7.0 ms | 10.5 ms | 1.6 ms | 12.5 ms | 0 | 0 | 4.5 ms |
| 10 | basyx | 147 | -259.2 ms | -35.4 ms | -10.4 ms | -326.9 ms | -6.7 ms | 147 | 353 | 188.7 ms |
| 10 | adapter | 500 | 695.2 ms | 1228.7 ms | 1271.5 ms | 6.0 ms | 1284.5 ms | 0 | 0 | 188.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.2 ms | 0.3 ms | 1.2% |
| reconstruct | 1000 | 4.3 ms | 5.0 ms | 5.5 ms | 77.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.8 ms | 1.2 ms | 1.4 ms | 15.1% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 6.0% |
| **pipeline** | 1000 | 5.6 ms | 6.2 ms | 6.9 ms | 100% |

Pipeline p50 5.6 ms of end-to-end p50 5.7 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.2 ms | 0.2 ms | 1.2% |
| reconstruct | 500 | 4.3 ms | 5.0 ms | 5.1 ms | 77.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.7 ms | 1.2 ms | 1.3 ms | 15.0% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 5.8% |
| **pipeline** | 500 | 5.5 ms | 6.1 ms | 6.5 ms | 100% |

Pipeline p50 5.5 ms of end-to-end p50 5.7 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 0.9% |
| reconstruct | 500 | 3.7 ms | 5.7 ms | 7.1 ms | 78.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 1.5 ms | 2.0 ms | 14.3% |
| store | 500 | 0.3 ms | 0.6 ms | 1.0 ms | 6.2% |
| **pipeline** | 500 | 4.8 ms | 7.5 ms | 9.0 ms | 100% |

Pipeline p50 4.8 ms of end-to-end p50 695.2 ms — the decomposition accounts for about 1% of the measured latency; the remaining 690.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-50k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T23:54:48Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0109% | 1/9180 | 364 | 364 | 0/136 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.0 ms | 2.5 ms | 4.6 ms | -1.9 ms | 12.0 ms | 1 | 0 | 4.5 ms |
| 1 | adapter | 1000 | 5.8 ms | 7.3 ms | 9.9 ms | 1.6 ms | 17.1 ms | 0 | 0 | 4.5 ms |
| 1 | basyx | 500 | 1.0 ms | 2.2 ms | 4.4 ms | 0.0 ms | 5.2 ms | 0 | 0 | 4.6 ms |
| 1 | adapter | 500 | 5.7 ms | 7.0 ms | 9.4 ms | 1.6 ms | 11.7 ms | 0 | 0 | 4.6 ms |
| 10 | basyx | 136 | -231.3 ms | -48.6 ms | -30.9 ms | -356.9 ms | -23.1 ms | 136 | 364 | 229.3 ms |
| 10 | adapter | 500 | 710.8 ms | 1253.2 ms | 1297.5 ms | 4.9 ms | 1313.4 ms | 0 | 0 | 229.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.2 ms | 0.3 ms | 1.2% |
| reconstruct | 1000 | 4.4 ms | 5.0 ms | 5.7 ms | 77.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.8 ms | 1.2 ms | 1.4 ms | 15.4% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 6.0% |
| **pipeline** | 1000 | 5.7 ms | 6.3 ms | 7.0 ms | 100% |

Pipeline p50 5.7 ms of end-to-end p50 5.8 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.2 ms | 0.2 ms | 1.2% |
| reconstruct | 500 | 4.3 ms | 5.0 ms | 5.6 ms | 77.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.7 ms | 1.2 ms | 1.5 ms | 15.1% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 5.8% |
| **pipeline** | 500 | 5.6 ms | 6.2 ms | 6.9 ms | 100% |

Pipeline p50 5.6 ms of end-to-end p50 5.7 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.4 ms | 0.9% |
| reconstruct | 500 | 3.7 ms | 5.7 ms | 6.9 ms | 78.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 1.5 ms | 2.7 ms | 14.3% |
| store | 500 | 0.3 ms | 0.6 ms | 1.1 ms | 6.3% |
| **pipeline** | 500 | 4.7 ms | 7.8 ms | 9.1 ms | 100% |

Pipeline p50 4.7 ms of end-to-end p50 710.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 706.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

