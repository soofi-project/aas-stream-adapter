# Dual-write vs. CDC: event ordering

BaSyx Java's Kafka/MQTT repository features publish inside the request path: they write the element, read it back, and publish what the read returned, with no transaction spanning the two. The adapter publishes from the database log — the MongoDB change stream, whose delivery order is the oplog order, or the PostgreSQL write-ahead log, delivered in commit order. Both run at the same time against the same load, on separate topics of the same broker, scored against the same ground truth — so run-to-run variance cannot account for a difference between them.

**PostgreSQL runs have one arm, not two.** BaSyx Go ships no in-request publisher to compare against, which is the same reason the write-path evaluation has no C1 there. Such a run measures the adapter against the ground truth alone.

Three defect classes, not one. The re-read means a value that lost the race is never published while the winner's is published twice, so the damage is loss and duplication as well as reordering.

| Defect | Definition |
|---|---|
| Inversion | broker order contradicts commit order, over pairs present in both |
| Lost | a committed value that no event ever carried |
| Stale | a value published more often than it was committed |
| Unexpected | an event carrying a value that was never committed — a leaking measurement, not a publisher defect |

Where a cell shows fewer **events** than **commits** on an MQTT run, part of the gap is transport, not publisher: BaSyx' MQTT feature publishes at QoS 0, so the broker is free to drop under load, and a subscription cannot ask for more than was published. Each dropped message either raises `Lost` by one (it carried a value nothing else carried) or lowers `Stale` by one (it was the duplicate), and which of the two is not recoverable — so the publisher's own loss in such a cell is bounded below by `Stale` and above by `Lost` rather than being a single number. Cells with `Events` = `Commits` are unaffected, as are all Kafka cells.

## postgres-kafka (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-13T08:10:45Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 100 | 100 | 0.0000% | 0/4950 | 0 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/123256 | 3 | 3 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/123256 | 3 | 3 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 100 | 2.1 ms | 3.9 ms | 8.3 ms | 0.5 ms | 10.2 ms | 0 | 0 | 1.8 ms |
| 1 | adapter | 497 | 1.7 ms | 3.2 ms | 4.5 ms | 0.0 ms | 6.3 ms | 0 | 3 | 1.8 ms |
| 10 | adapter | 497 | 2.0 ms | 3.7 ms | 5.0 ms | -0.5 ms | 6.8 ms | 1 | 3 | 1.9 ms |

## postgres-kafka (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-13T08:11:51Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 100 | 100 | 0.0000% | 0/4950 | 0 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/112101 | 26 | 26 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 100 | 1.4 ms | 2.7 ms | 3.4 ms | 0.5 ms | 3.7 ms | 0 | 0 | 1.7 ms |
| 1 | adapter | 500 | 1.4 ms | 2.4 ms | 3.0 ms | 0.0 ms | 3.9 ms | 0 | 0 | 1.7 ms |
| 10 | adapter | 474 | 1.6 ms | 2.6 ms | 3.8 ms | 0.0 ms | 31.0 ms | 0 | 26 | 1.6 ms |

## postgres-kafka (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-13T08:12:57Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 100 | 100 | 0.0000% | 0/4950 | 0 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/123753 | 2 | 2 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/123256 | 3 | 3 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 100 | 1.5 ms | 2.8 ms | 3.5 ms | -2.9 ms | 4.1 ms | 1 | 0 | 1.7 ms |
| 1 | adapter | 498 | 1.3 ms | 2.5 ms | 3.7 ms | -1.4 ms | 4.4 ms | 1 | 2 | 1.6 ms |
| 10 | adapter | 497 | 1.4 ms | 2.3 ms | 3.7 ms | 0.5 ms | 4.1 ms | 0 | 3 | 1.5 ms |

## postgres-kafka (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-13T08:14:03Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 100 | 100 | 0.0000% | 0/4950 | 0 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/123256 | 3 | 3 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/123256 | 3 | 3 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 100 | 1.4 ms | 2.3 ms | 2.7 ms | 0.5 ms | 3.8 ms | 0 | 0 | 2.4 ms |
| 1 | adapter | 497 | 1.5 ms | 2.6 ms | 3.8 ms | 0.0 ms | 4.8 ms | 0 | 3 | 1.8 ms |
| 10 | adapter | 497 | 1.5 ms | 2.6 ms | 3.6 ms | 0.0 ms | 3.8 ms | 0 | 3 | 1.8 ms |

## postgres-kafka (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-13T08:15:09Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 100 | 100 | 0.0000% | 0/4950 | 0 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/122265 | 5 | 5 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 100 | 1.6 ms | 2.5 ms | 3.2 ms | 0.5 ms | 3.3 ms | 0 | 0 | 1.8 ms |
| 1 | adapter | 495 | 1.4 ms | 2.4 ms | 3.9 ms | 0.0 ms | 14.5 ms | 0 | 5 | 1.7 ms |
| 10 | adapter | 500 | 1.4 ms | 2.1 ms | 2.5 ms | 0.0 ms | 3.3 ms | 0 | 0 | 1.5 ms |

