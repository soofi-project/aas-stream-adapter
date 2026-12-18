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

## postgres-kafka-50k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T21:21:48Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 268.4 ms | 383.3 ms | 396.9 ms | 10.6 ms | 403.4 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 178.7 ms | 242.7 ms | 259.3 ms | 7.8 ms | 262.2 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 211.9 ms | 297.6 ms | 308.4 ms | 2.8 ms | 310.1 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.6 ms | 1.0 ms | 1.3 ms | 1.2% |
| reconstruct | 1000 | 0.7 ms | 1.1 ms | 1.5 ms | 1.5% |
| outbox_commit | 1000 | 35.5 ms | 80.2 ms | 89.4 ms | 57.6% |
| drain | 1000 | 18.7 ms | 47.8 ms | 66.5 ms | 38.4% |
| publish | 1000 | 0.3 ms | 0.6 ms | 1.0 ms | 0.7% |
| store | 1000 | 0.3 ms | 0.6 ms | 1.0 ms | 0.7% |
| **pipeline** | 1000 | 60.8 ms | 89.7 ms | 94.9 ms | 100% |

Pipeline p50 60.8 ms of end-to-end p50 268.4 ms — the decomposition accounts for about 23% of the measured latency; the remaining 207.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 1.0 ms | 1.2 ms | 1.6% |
| reconstruct | 500 | 0.7 ms | 1.2 ms | 1.5 ms | 2.0% |
| outbox_commit | 500 | 31.4 ms | 80.5 ms | 87.7 ms | 61.8% |
| drain | 500 | 12.9 ms | 28.7 ms | 32.8 ms | 33.2% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.7 ms | 0.7% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 0.6% |
| **pipeline** | 500 | 49.1 ms | 86.3 ms | 91.1 ms | 100% |

Pipeline p50 49.1 ms of end-to-end p50 178.7 ms — the decomposition accounts for about 27% of the measured latency; the remaining 129.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 1.0 ms | 1.3 ms | 2.5% |
| reconstruct | 500 | 0.7 ms | 1.2 ms | 1.6 ms | 3.0% |
| outbox_commit | 500 | 31.2 ms | 79.4 ms | 89.6 ms | 60.4% |
| drain | 500 | 12.7 ms | 30.0 ms | 38.2 ms | 32.1% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 1.0% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 0.9% |
| **pipeline** | 500 | 49.8 ms | 85.6 ms | 93.7 ms | 100% |

Pipeline p50 49.8 ms of end-to-end p50 211.9 ms — the decomposition accounts for about 23% of the measured latency; the remaining 162.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-50k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T21:23:32Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 276.4 ms | 389.5 ms | 406.9 ms | 12.6 ms | 411.0 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 163.2 ms | 214.5 ms | 220.8 ms | 6.5 ms | 225.5 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 168.7 ms | 245.9 ms | 254.6 ms | 2.2 ms | 256.2 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.6 ms | 0.8 ms | 1.2 ms | 1.1% |
| reconstruct | 1000 | 0.7 ms | 1.0 ms | 1.5 ms | 1.4% |
| outbox_commit | 1000 | 34.8 ms | 78.6 ms | 86.2 ms | 56.4% |
| drain | 1000 | 20.0 ms | 46.1 ms | 56.1 ms | 39.7% |
| publish | 1000 | 0.3 ms | 0.7 ms | 1.1 ms | 0.7% |
| store | 1000 | 0.3 ms | 0.6 ms | 0.9 ms | 0.7% |
| **pipeline** | 1000 | 61.8 ms | 85.6 ms | 92.0 ms | 100% |

Pipeline p50 61.8 ms of end-to-end p50 276.4 ms — the decomposition accounts for about 22% of the measured latency; the remaining 214.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 1.0 ms | 1.2 ms | 1.9% |
| reconstruct | 500 | 0.7 ms | 1.1 ms | 1.5 ms | 2.3% |
| outbox_commit | 500 | 28.5 ms | 77.6 ms | 87.5 ms | 60.2% |
| drain | 500 | 12.1 ms | 30.9 ms | 34.7 ms | 33.8% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 0.9% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 0.9% |
| **pipeline** | 500 | 47.7 ms | 85.3 ms | 92.2 ms | 100% |

Pipeline p50 47.7 ms of end-to-end p50 163.2 ms — the decomposition accounts for about 29% of the measured latency; the remaining 115.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 0.8 ms | 1.0 ms | 2.6% |
| reconstruct | 500 | 0.6 ms | 0.9 ms | 1.2 ms | 3.0% |
| outbox_commit | 500 | 26.4 ms | 72.4 ms | 79.4 ms | 59.9% |
| drain | 500 | 10.9 ms | 28.7 ms | 33.0 ms | 32.4% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 1.2% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 1.0% |
| **pipeline** | 500 | 45.0 ms | 77.3 ms | 83.0 ms | 100% |

Pipeline p50 45.0 ms of end-to-end p50 168.7 ms — the decomposition accounts for about 27% of the measured latency; the remaining 123.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-50k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T21:25:17Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 251.9 ms | 377.1 ms | 386.1 ms | 13.4 ms | 392.1 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 177.3 ms | 237.4 ms | 249.2 ms | 7.8 ms | 251.4 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 191.9 ms | 318.2 ms | 332.8 ms | 2.0 ms | 336.2 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.6 ms | 0.9 ms | 1.2 ms | 1.1% |
| reconstruct | 1000 | 0.7 ms | 1.0 ms | 1.6 ms | 1.3% |
| outbox_commit | 1000 | 35.7 ms | 78.8 ms | 84.3 ms | 56.3% |
| drain | 1000 | 20.6 ms | 52.2 ms | 60.1 ms | 39.8% |
| publish | 1000 | 0.3 ms | 0.7 ms | 1.1 ms | 0.7% |
| store | 1000 | 0.3 ms | 0.7 ms | 1.1 ms | 0.7% |
| **pipeline** | 1000 | 64.4 ms | 86.2 ms | 89.3 ms | 100% |

Pipeline p50 64.4 ms of end-to-end p50 251.9 ms — the decomposition accounts for about 26% of the measured latency; the remaining 187.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 1.0 ms | 1.4 ms | 1.6% |
| reconstruct | 500 | 0.7 ms | 1.1 ms | 1.5 ms | 1.9% |
| outbox_commit | 500 | 32.1 ms | 76.8 ms | 82.6 ms | 60.6% |
| drain | 500 | 14.2 ms | 29.4 ms | 31.9 ms | 34.5% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 0.8% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.7% |
| **pipeline** | 500 | 50.9 ms | 81.9 ms | 86.7 ms | 100% |

Pipeline p50 50.9 ms of end-to-end p50 177.3 ms — the decomposition accounts for about 29% of the measured latency; the remaining 126.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.3 ms | 2.6% |
| reconstruct | 500 | 0.7 ms | 1.1 ms | 1.4 ms | 3.2% |
| outbox_commit | 500 | 29.4 ms | 77.3 ms | 86.6 ms | 59.8% |
| drain | 500 | 12.5 ms | 29.3 ms | 32.1 ms | 32.3% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.7 ms | 1.1% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 1.0% |
| **pipeline** | 500 | 48.0 ms | 83.3 ms | 90.4 ms | 100% |

Pipeline p50 48.0 ms of end-to-end p50 191.9 ms — the decomposition accounts for about 25% of the measured latency; the remaining 143.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-50k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T21:27:01Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 291.8 ms | 400.7 ms | 411.8 ms | 11.4 ms | 414.5 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 164.8 ms | 212.2 ms | 221.1 ms | 6.5 ms | 224.4 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 220.7 ms | 321.1 ms | 325.8 ms | 2.1 ms | 327.1 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.6 ms | 1.0 ms | 1.3 ms | 1.1% |
| reconstruct | 1000 | 0.7 ms | 1.2 ms | 1.5 ms | 1.4% |
| outbox_commit | 1000 | 36.3 ms | 83.1 ms | 90.4 ms | 55.0% |
| drain | 1000 | 22.6 ms | 60.0 ms | 69.8 ms | 41.0% |
| publish | 1000 | 0.3 ms | 0.8 ms | 1.2 ms | 0.8% |
| store | 1000 | 0.3 ms | 0.7 ms | 1.0 ms | 0.7% |
| **pipeline** | 1000 | 66.9 ms | 99.6 ms | 107.8 ms | 100% |

Pipeline p50 66.9 ms of end-to-end p50 291.8 ms — the decomposition accounts for about 23% of the measured latency; the remaining 225.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 1.0 ms | 1.3 ms | 1.8% |
| reconstruct | 500 | 0.7 ms | 1.2 ms | 1.8 ms | 2.2% |
| outbox_commit | 500 | 29.6 ms | 76.9 ms | 87.1 ms | 58.8% |
| drain | 500 | 14.7 ms | 31.3 ms | 36.1 ms | 35.6% |
| publish | 500 | 0.3 ms | 0.5 ms | 1.0 ms | 0.9% |
| store | 500 | 0.2 ms | 0.5 ms | 0.7 ms | 0.8% |
| **pipeline** | 500 | 49.7 ms | 83.0 ms | 93.6 ms | 100% |

Pipeline p50 49.7 ms of end-to-end p50 164.8 ms — the decomposition accounts for about 30% of the measured latency; the remaining 115.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 1.0 ms | 1.2 ms | 2.2% |
| reconstruct | 500 | 0.7 ms | 1.2 ms | 1.6 ms | 2.8% |
| outbox_commit | 500 | 32.0 ms | 82.6 ms | 91.1 ms | 59.1% |
| drain | 500 | 14.6 ms | 31.7 ms | 35.0 ms | 34.0% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 1.0% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.9% |
| **pipeline** | 500 | 54.6 ms | 89.0 ms | 96.7 ms | 100% |

Pipeline p50 54.6 ms of end-to-end p50 220.7 ms — the decomposition accounts for about 25% of the measured latency; the remaining 166.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-50k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T21:28:46Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 291.4 ms | 401.6 ms | 412.9 ms | 14.5 ms | 419.7 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 167.2 ms | 216.5 ms | 226.5 ms | 6.6 ms | 229.3 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 192.3 ms | 273.7 ms | 279.0 ms | 1.9 ms | 280.9 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.6 ms | 0.9 ms | 1.2 ms | 1.2% |
| reconstruct | 1000 | 0.7 ms | 1.1 ms | 1.6 ms | 1.4% |
| outbox_commit | 1000 | 35.4 ms | 79.8 ms | 87.7 ms | 56.9% |
| drain | 1000 | 19.6 ms | 51.3 ms | 85.8 ms | 39.1% |
| publish | 1000 | 0.3 ms | 0.7 ms | 1.1 ms | 0.7% |
| store | 1000 | 0.3 ms | 0.7 ms | 1.0 ms | 0.7% |
| **pipeline** | 1000 | 62.1 ms | 95.6 ms | 103.8 ms | 100% |

Pipeline p50 62.1 ms of end-to-end p50 291.4 ms — the decomposition accounts for about 21% of the measured latency; the remaining 229.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 1.0 ms | 1.3 ms | 1.8% |
| reconstruct | 500 | 0.7 ms | 1.2 ms | 1.6 ms | 2.2% |
| outbox_commit | 500 | 29.3 ms | 76.9 ms | 83.9 ms | 59.7% |
| drain | 500 | 12.9 ms | 31.2 ms | 35.0 ms | 34.6% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 0.9% |
| store | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 0.8% |
| **pipeline** | 500 | 49.1 ms | 82.5 ms | 88.1 ms | 100% |

Pipeline p50 49.1 ms of end-to-end p50 167.2 ms — the decomposition accounts for about 29% of the measured latency; the remaining 118.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.2 ms | 2.5% |
| reconstruct | 500 | 0.7 ms | 1.1 ms | 1.4 ms | 3.0% |
| outbox_commit | 500 | 29.3 ms | 77.6 ms | 86.8 ms | 60.3% |
| drain | 500 | 11.9 ms | 27.9 ms | 31.0 ms | 32.1% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.8 ms | 1.1% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 1.0% |
| **pipeline** | 500 | 47.1 ms | 83.5 ms | 90.9 ms | 100% |

Pipeline p50 47.1 ms of end-to-end p50 192.3 ms — the decomposition accounts for about 25% of the measured latency; the remaining 145.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

