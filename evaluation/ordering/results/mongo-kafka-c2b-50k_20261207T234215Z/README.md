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

## mongo-kafka-c2b-50k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T23:42:15Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/12561 | 341 | 341 | 0/159 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.6 ms | 4.6 ms | 6.9 ms | 0.0 ms | 10.8 ms | 0 | 0 | 4.3 ms |
| 1 | adapter | 1000 | 5.7 ms | 7.5 ms | 9.9 ms | 0.0 ms | 13.2 ms | 0 | 0 | 4.3 ms |
| 1 | basyx | 500 | 1.1 ms | 2.8 ms | 5.5 ms | 0.0 ms | 6.7 ms | 0 | 0 | 4.0 ms |
| 1 | adapter | 500 | 5.6 ms | 7.8 ms | 10.0 ms | 2.1 ms | 11.2 ms | 0 | 0 | 4.0 ms |
| 10 | basyx | 159 | -115.4 ms | -25.8 ms | 2.1 ms | -174.8 ms | 6.6 ms | 157 | 341 | 119.5 ms |
| 10 | adapter | 500 | 799.5 ms | 1281.9 ms | 1324.9 ms | 4.3 ms | 1334.8 ms | 0 | 0 | 119.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.2 ms | 0.2 ms | 1.2% |
| reconstruct | 1000 | 4.4 ms | 5.1 ms | 5.5 ms | 76.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.7 ms | 1.1 ms | 1.6 ms | 13.2% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.2 ms | 8.8% |
| **pipeline** | 1000 | 5.7 ms | 6.8 ms | 7.5 ms | 100% |

Pipeline p50 5.7 ms of end-to-end p50 5.7 ms — the decomposition accounts for about 100% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.2 ms | 0.2 ms | 1.2% |
| reconstruct | 500 | 4.3 ms | 5.0 ms | 5.3 ms | 79.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.6 ms | 0.8 ms | 0.9 ms | 11.6% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 7.8% |
| **pipeline** | 500 | 5.5 ms | 6.2 ms | 6.8 ms | 100% |

Pipeline p50 5.5 ms of end-to-end p50 5.6 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 0.9% |
| reconstruct | 500 | 4.0 ms | 6.6 ms | 8.1 ms | 81.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.4 ms | 1.1 ms | 1.5 ms | 9.8% |
| store | 500 | 0.4 ms | 0.9 ms | 1.3 ms | 8.0% |
| **pipeline** | 500 | 4.9 ms | 8.5 ms | 10.0 ms | 100% |

Pipeline p50 4.9 ms of end-to-end p50 799.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 794.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-50k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T23:43:34Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/9870 | 359 | 359 | 0/141 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.0 ms | 2.1 ms | 4.4 ms | 0.0 ms | 28.1 ms | 0 | 0 | 4.1 ms |
| 1 | adapter | 1000 | 5.5 ms | 7.2 ms | 10.0 ms | 1.6 ms | 28.1 ms | 0 | 0 | 4.1 ms |
| 1 | basyx | 500 | 0.5 ms | 1.5 ms | 4.0 ms | 0.0 ms | 7.6 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 500 | 5.5 ms | 6.8 ms | 9.7 ms | 1.5 ms | 12.1 ms | 0 | 0 | 3.9 ms |
| 10 | basyx | 141 | -302.1 ms | -48.5 ms | -9.0 ms | -439.8 ms | 1.6 ms | 140 | 359 | 291.5 ms |
| 10 | adapter | 500 | 662.7 ms | 1185.6 ms | 1226.6 ms | 6.6 ms | 1239.6 ms | 0 | 0 | 291.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.2 ms | 0.2 ms | 1.2% |
| reconstruct | 1000 | 4.4 ms | 5.2 ms | 5.9 ms | 81.5% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.5 ms | 0.7 ms | 0.9 ms | 10.2% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.8 ms | 6.9% |
| **pipeline** | 1000 | 5.4 ms | 6.3 ms | 7.9 ms | 100% |

Pipeline p50 5.4 ms of end-to-end p50 5.5 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.2% |
| reconstruct | 500 | 4.4 ms | 5.0 ms | 5.7 ms | 82.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.5 ms | 0.6 ms | 0.8 ms | 9.5% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 6.4% |
| **pipeline** | 500 | 5.3 ms | 6.0 ms | 6.6 ms | 100% |

Pipeline p50 5.3 ms of end-to-end p50 5.5 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 0.9% |
| reconstruct | 500 | 3.6 ms | 5.5 ms | 6.2 ms | 84.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.1 ms | 8.1% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 6.6% |
| **pipeline** | 500 | 4.3 ms | 6.8 ms | 7.6 ms | 100% |

Pipeline p50 4.3 ms of end-to-end p50 662.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 658.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-50k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T23:44:50Z.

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
| 1 | basyx | 1000 | 0.5 ms | 1.6 ms | 4.0 ms | -0.5 ms | 4.7 ms | 1 | 0 | 3.9 ms |
| 1 | adapter | 1000 | 5.4 ms | 6.5 ms | 8.7 ms | 1.5 ms | 11.2 ms | 0 | 0 | 3.9 ms |
| 1 | basyx | 500 | 0.5 ms | 1.5 ms | 3.3 ms | 0.0 ms | 3.8 ms | 0 | 0 | 4.1 ms |
| 1 | adapter | 500 | 5.4 ms | 6.8 ms | 8.0 ms | 1.5 ms | 9.3 ms | 0 | 0 | 4.1 ms |
| 10 | basyx | 149 | -288.5 ms | -44.4 ms | -26.2 ms | -430.5 ms | -22.4 ms | 149 | 351 | 289.4 ms |
| 10 | adapter | 500 | 690.5 ms | 1180.2 ms | 1220.4 ms | 7.6 ms | 1229.2 ms | 0 | 0 | 289.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.2 ms | 0.3 ms | 1.2% |
| reconstruct | 1000 | 4.4 ms | 5.0 ms | 5.3 ms | 82.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.5 ms | 0.6 ms | 0.8 ms | 9.7% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 6.6% |
| **pipeline** | 1000 | 5.3 ms | 6.0 ms | 6.4 ms | 100% |

Pipeline p50 5.3 ms of end-to-end p50 5.4 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.2% |
| reconstruct | 500 | 4.4 ms | 5.0 ms | 5.3 ms | 82.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.5 ms | 0.6 ms | 0.8 ms | 9.6% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 6.5% |
| **pipeline** | 500 | 5.3 ms | 6.0 ms | 6.5 ms | 100% |

Pipeline p50 5.3 ms of end-to-end p50 5.4 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 0.9% |
| reconstruct | 500 | 3.7 ms | 5.8 ms | 7.2 ms | 83.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.1 ms | 8.3% |
| store | 500 | 0.3 ms | 0.6 ms | 1.0 ms | 7.0% |
| **pipeline** | 500 | 4.4 ms | 7.1 ms | 8.6 ms | 100% |

Pipeline p50 4.4 ms of end-to-end p50 690.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 686.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-50k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T23:46:06Z.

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
| 1 | basyx | 1000 | 0.5 ms | 1.5 ms | 3.3 ms | 0.0 ms | 6.5 ms | 0 | 0 | 4.0 ms |
| 1 | adapter | 1000 | 5.4 ms | 6.9 ms | 8.9 ms | 1.5 ms | 11.9 ms | 0 | 0 | 4.0 ms |
| 1 | basyx | 500 | 0.5 ms | 1.8 ms | 4.2 ms | 0.0 ms | 6.8 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 5.4 ms | 7.2 ms | 9.1 ms | 1.6 ms | 12.2 ms | 0 | 0 | 3.8 ms |
| 10 | basyx | 136 | -304.2 ms | -55.0 ms | -23.2 ms | -503.7 ms | -12.1 ms | 136 | 364 | 301.8 ms |
| 10 | adapter | 500 | 672.4 ms | 1152.5 ms | 1205.6 ms | 5.1 ms | 1219.0 ms | 0 | 0 | 301.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 1.2% |
| reconstruct | 1000 | 4.4 ms | 5.1 ms | 5.6 ms | 82.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.5 ms | 0.7 ms | 0.9 ms | 9.6% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.7 ms | 6.7% |
| **pipeline** | 1000 | 5.4 ms | 6.1 ms | 6.7 ms | 100% |

Pipeline p50 5.4 ms of end-to-end p50 5.4 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.2% |
| reconstruct | 500 | 4.4 ms | 5.0 ms | 5.2 ms | 82.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 9.4% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 6.5% |
| **pipeline** | 500 | 5.3 ms | 6.0 ms | 6.4 ms | 100% |

Pipeline p50 5.3 ms of end-to-end p50 5.4 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.0% |
| reconstruct | 500 | 3.6 ms | 5.3 ms | 6.6 ms | 85.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.0 ms | 7.7% |
| store | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 6.3% |
| **pipeline** | 500 | 4.3 ms | 6.4 ms | 8.1 ms | 100% |

Pipeline p50 4.3 ms of end-to-end p50 672.4 ms — the decomposition accounts for about 1% of the measured latency; the remaining 668.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-50k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T23:47:20Z.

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
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 1.1 ms | 3.3 ms | -0.5 ms | 4.2 ms | 1 | 0 | 4.0 ms |
| 1 | adapter | 1000 | 5.6 ms | 7.1 ms | 9.1 ms | 1.5 ms | 10.3 ms | 0 | 0 | 4.0 ms |
| 1 | basyx | 500 | 0.5 ms | 1.1 ms | 3.5 ms | 0.0 ms | 4.4 ms | 0 | 0 | 4.0 ms |
| 1 | adapter | 500 | 5.7 ms | 7.4 ms | 9.2 ms | 1.5 ms | 9.6 ms | 0 | 0 | 4.0 ms |
| 10 | basyx | 139 | -295.6 ms | -59.1 ms | -25.0 ms | -452.7 ms | -19.4 ms | 139 | 361 | 288.1 ms |
| 10 | adapter | 500 | 661.0 ms | 1205.8 ms | 1251.8 ms | 6.6 ms | 1263.9 ms | 0 | 0 | 288.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.2 ms | 0.3 ms | 1.4% |
| reconstruct | 1000 | 4.5 ms | 5.1 ms | 5.5 ms | 83.0% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.5 ms | 0.7 ms | 0.9 ms | 9.2% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 6.3% |
| **pipeline** | 1000 | 5.5 ms | 6.1 ms | 6.6 ms | 100% |

Pipeline p50 5.5 ms of end-to-end p50 5.6 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.2 ms | 0.3 ms | 1.4% |
| reconstruct | 500 | 4.5 ms | 5.2 ms | 5.6 ms | 83.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.9 ms | 9.1% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 6.3% |
| **pipeline** | 500 | 5.5 ms | 6.1 ms | 6.6 ms | 100% |

Pipeline p50 5.5 ms of end-to-end p50 5.7 ms — the decomposition accounts for about 96% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.0% |
| reconstruct | 500 | 3.6 ms | 5.3 ms | 6.3 ms | 84.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.3 ms | 0.7 ms | 0.9 ms | 7.7% |
| store | 500 | 0.3 ms | 0.5 ms | 0.9 ms | 6.4% |
| **pipeline** | 500 | 4.3 ms | 6.3 ms | 7.4 ms | 100% |

Pipeline p50 4.3 ms of end-to-end p50 661.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 656.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

