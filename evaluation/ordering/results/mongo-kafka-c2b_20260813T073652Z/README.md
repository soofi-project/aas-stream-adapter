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

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-13T07:38:42Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 100 | 100 | 0.0000% | 0/4950 | 0 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 100 | 100 | 0.0000% | 0/4950 | 0 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0168% | 2/11935 | 345 | 345 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 100 | 3.7 ms | 6.1 ms | 9.5 ms | 1.6 ms | 9.7 ms | 0 | 0 | 4.3 ms |
| 1 | adapter | 100 | 3.0 ms | 4.3 ms | 5.3 ms | 1.5 ms | 7.6 ms | 0 | 0 | 4.3 ms |
| 1 | basyx | 500 | 2.1 ms | 4.0 ms | 5.5 ms | 0.0 ms | 7.8 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 2.1 ms | 3.5 ms | 5.0 ms | 0.5 ms | 7.3 ms | 0 | 0 | 3.8 ms |
| 10 | basyx | 155 | -4.7 ms | 29.2 ms | 32.1 ms | -13.8 ms | 32.2 ms | 141 | 345 | 9.3 ms |
| 10 | adapter | 500 | 35.9 ms | 93.1 ms | 102.3 ms | 1.7 ms | 109.6 ms | 0 | 0 | 9.3 ms |

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-13T07:39:53Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 100 | 100 | 0.0000% | 0/4950 | 0 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 100 | 100 | 0.0000% | 0/4950 | 0 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0100% | 1/10011 | 358 | 358 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 100 | 2.0 ms | 3.0 ms | 3.4 ms | 0.5 ms | 3.5 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 100 | 2.0 ms | 3.0 ms | 3.4 ms | 0.5 ms | 3.5 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 1.5 ms | 2.3 ms | 3.1 ms | 0.5 ms | 6.3 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.7 ms | 2.6 ms | 3.7 ms | 0.5 ms | 5.1 ms | 0 | 0 | 3.8 ms |
| 10 | basyx | 142 | -5.9 ms | 0.0 ms | 36.7 ms | -14.1 ms | 38.6 ms | 134 | 358 | 9.6 ms |
| 10 | adapter | 500 | 103.7 ms | 131.5 ms | 133.7 ms | 2.7 ms | 136.5 ms | 0 | 0 | 9.6 ms |

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-13T07:41:01Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 100 | 100 | 0.0000% | 0/4950 | 0 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 100 | 100 | 0.0000% | 0/4950 | 0 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0209% | 2/9591 | 361 | 361 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 100 | 1.8 ms | 3.0 ms | 4.2 ms | 1.0 ms | 5.2 ms | 0 | 0 | 4.2 ms |
| 1 | adapter | 100 | 2.0 ms | 3.7 ms | 4.0 ms | 1.0 ms | 4.8 ms | 0 | 0 | 4.2 ms |
| 1 | basyx | 500 | 1.3 ms | 2.4 ms | 3.8 ms | 0.0 ms | 7.8 ms | 0 | 0 | 4.1 ms |
| 1 | adapter | 500 | 1.7 ms | 2.9 ms | 3.8 ms | 0.0 ms | 6.9 ms | 0 | 0 | 4.1 ms |
| 10 | basyx | 139 | -6.5 ms | -1.9 ms | 1.6 ms | -18.5 ms | 2.4 ms | 137 | 361 | 9.4 ms |
| 10 | adapter | 500 | 147.1 ms | 199.5 ms | 200.9 ms | 1.6 ms | 201.6 ms | 0 | 0 | 9.4 ms |

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-13T07:42:08Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 100 | 100 | 0.0000% | 0/4950 | 0 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 100 | 100 | 0.0000% | 0/4950 | 0 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0267% | 2/7503 | 377 | 377 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 100 | 1.2 ms | 2.1 ms | 2.6 ms | 0.0 ms | 3.0 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 100 | 1.7 ms | 2.7 ms | 3.4 ms | 0.0 ms | 3.5 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 1.0 ms | 1.7 ms | 2.8 ms | -0.5 ms | 4.6 ms | 2 | 0 | 4.7 ms |
| 1 | adapter | 500 | 1.5 ms | 2.7 ms | 4.1 ms | 0.0 ms | 4.8 ms | 0 | 0 | 4.7 ms |
| 10 | basyx | 123 | -8.0 ms | -3.2 ms | -2.1 ms | -16.9 ms | -1.6 ms | 123 | 377 | 11.9 ms |
| 10 | adapter | 500 | 74.8 ms | 108.4 ms | 112.4 ms | 2.0 ms | 113.2 ms | 0 | 0 | 11.9 ms |

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-13T07:43:16Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 100 | 100 | 0.0000% | 0/4950 | 0 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 100 | 100 | 0.0000% | 0/4950 | 0 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7503 | 377 | 377 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 100 | 0.9 ms | 2.0 ms | 3.5 ms | 0.0 ms | 3.5 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 100 | 1.5 ms | 3.0 ms | 3.5 ms | 0.0 ms | 4.5 ms | 0 | 0 | 3.7 ms |
| 1 | basyx | 500 | 1.0 ms | 2.2 ms | 3.7 ms | -1.0 ms | 5.3 ms | 1 | 0 | 4.0 ms |
| 1 | adapter | 500 | 1.6 ms | 3.1 ms | 5.0 ms | -0.5 ms | 7.0 ms | 1 | 0 | 4.0 ms |
| 10 | basyx | 123 | -5.9 ms | 0.0 ms | 28.8 ms | -23.1 ms | 29.5 ms | 116 | 377 | 9.6 ms |
| 10 | adapter | 500 | 178.6 ms | 242.8 ms | 260.3 ms | 1.0 ms | 263.5 ms | 0 | 0 | 9.6 ms |

