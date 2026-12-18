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

## postgres-kafka-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T21:40:04Z.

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
| 1 | adapter | 1000 | 708.2 ms | 1153.6 ms | 1178.8 ms | 12.6 ms | 1182.4 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 381.2 ms | 563.5 ms | 572.2 ms | 7.9 ms | 574.4 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 404.6 ms | 634.6 ms | 644.3 ms | 2.9 ms | 645.2 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.6 ms | 0.8 ms | 1.2 ms | 0.8% |
| reconstruct | 1000 | 1.4 ms | 1.9 ms | 2.6 ms | 2.0% |
| outbox_commit | 1000 | 60.0 ms | 126.2 ms | 134.6 ms | 62.7% |
| drain | 1000 | 23.4 ms | 53.7 ms | 63.9 ms | 33.5% |
| publish | 1000 | 0.3 ms | 0.7 ms | 1.4 ms | 0.5% |
| store | 1000 | 0.3 ms | 0.7 ms | 1.1 ms | 0.5% |
| **pipeline** | 1000 | 90.5 ms | 135.4 ms | 144.4 ms | 100% |

Pipeline p50 90.5 ms of end-to-end p50 708.2 ms — the decomposition accounts for about 13% of the measured latency; the remaining 617.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.7 ms | 1.1 ms | 1.1% |
| reconstruct | 500 | 1.4 ms | 1.9 ms | 2.6 ms | 2.8% |
| outbox_commit | 500 | 53.2 ms | 122.1 ms | 131.0 ms | 66.8% |
| drain | 500 | 15.9 ms | 31.0 ms | 33.9 ms | 28.4% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 0.5% |
| store | 500 | 0.2 ms | 0.5 ms | 0.6 ms | 0.4% |
| **pipeline** | 500 | 75.7 ms | 129.7 ms | 135.5 ms | 100% |

Pipeline p50 75.7 ms of end-to-end p50 381.2 ms — the decomposition accounts for about 20% of the measured latency; the remaining 305.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.8 ms | 1.1 ms | 1.6% |
| reconstruct | 500 | 1.4 ms | 1.9 ms | 2.6 ms | 4.1% |
| outbox_commit | 500 | 52.0 ms | 121.9 ms | 131.2 ms | 65.8% |
| drain | 500 | 14.8 ms | 30.2 ms | 32.0 ms | 27.0% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.9 ms | 0.8% |
| store | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 0.7% |
| **pipeline** | 500 | 73.9 ms | 128.4 ms | 137.7 ms | 100% |

Pipeline p50 73.9 ms of end-to-end p50 404.6 ms — the decomposition accounts for about 18% of the measured latency; the remaining 330.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T21:42:27Z.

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
| 1 | adapter | 1000 | 668.3 ms | 1136.9 ms | 1154.1 ms | 13.5 ms | 1162.6 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 396.8 ms | 600.7 ms | 611.0 ms | 6.9 ms | 613.0 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 437.8 ms | 700.9 ms | 709.4 ms | 2.9 ms | 710.9 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.6 ms | 0.9 ms | 1.2 ms | 0.8% |
| reconstruct | 1000 | 1.4 ms | 2.2 ms | 2.8 ms | 2.1% |
| outbox_commit | 1000 | 60.7 ms | 128.8 ms | 138.6 ms | 65.0% |
| drain | 1000 | 19.4 ms | 50.5 ms | 62.4 ms | 31.1% |
| publish | 1000 | 0.3 ms | 0.7 ms | 1.5 ms | 0.5% |
| store | 1000 | 0.3 ms | 0.6 ms | 1.1 ms | 0.4% |
| **pipeline** | 1000 | 87.1 ms | 136.6 ms | 147.6 ms | 100% |

Pipeline p50 87.1 ms of end-to-end p50 668.3 ms — the decomposition accounts for about 13% of the measured latency; the remaining 581.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.8 ms | 1.1 ms | 1.1% |
| reconstruct | 500 | 1.4 ms | 1.8 ms | 2.3 ms | 2.6% |
| outbox_commit | 500 | 57.2 ms | 122.8 ms | 130.9 ms | 69.1% |
| drain | 500 | 14.0 ms | 27.4 ms | 29.8 ms | 26.3% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.8 ms | 0.5% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 0.4% |
| **pipeline** | 500 | 75.8 ms | 128.4 ms | 136.4 ms | 100% |

Pipeline p50 75.8 ms of end-to-end p50 396.8 ms — the decomposition accounts for about 19% of the measured latency; the remaining 321.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.2 ms | 1.4% |
| reconstruct | 500 | 1.4 ms | 2.2 ms | 2.7 ms | 3.7% |
| outbox_commit | 500 | 56.6 ms | 125.1 ms | 135.5 ms | 67.8% |
| drain | 500 | 14.6 ms | 30.0 ms | 34.7 ms | 26.0% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 0.6% |
| store | 500 | 0.2 ms | 0.3 ms | 0.6 ms | 0.5% |
| **pipeline** | 500 | 76.5 ms | 131.6 ms | 139.4 ms | 100% |

Pipeline p50 76.5 ms of end-to-end p50 437.8 ms — the decomposition accounts for about 17% of the measured latency; the remaining 361.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T21:44:49Z.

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
| 1 | adapter | 1000 | 750.4 ms | 1202.7 ms | 1232.9 ms | 14.0 ms | 1240.5 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 397.0 ms | 622.2 ms | 631.7 ms | 7.3 ms | 634.3 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 386.7 ms | 680.8 ms | 689.0 ms | 3.4 ms | 691.3 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.6 ms | 0.9 ms | 1.2 ms | 0.8% |
| reconstruct | 1000 | 1.5 ms | 2.2 ms | 2.9 ms | 2.0% |
| outbox_commit | 1000 | 62.0 ms | 130.3 ms | 144.1 ms | 63.8% |
| drain | 1000 | 21.8 ms | 56.7 ms | 70.8 ms | 32.4% |
| publish | 1000 | 0.3 ms | 0.8 ms | 1.3 ms | 0.5% |
| store | 1000 | 0.3 ms | 0.7 ms | 1.1 ms | 0.5% |
| **pipeline** | 1000 | 92.3 ms | 140.0 ms | 155.8 ms | 100% |

Pipeline p50 92.3 ms of end-to-end p50 750.4 ms — the decomposition accounts for about 12% of the measured latency; the remaining 658.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.3 ms | 1.1% |
| reconstruct | 500 | 1.5 ms | 2.1 ms | 2.9 ms | 2.8% |
| outbox_commit | 500 | 56.2 ms | 127.1 ms | 136.0 ms | 68.1% |
| drain | 500 | 15.3 ms | 31.1 ms | 34.2 ms | 27.0% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.0 ms | 0.5% |
| store | 500 | 0.2 ms | 0.4 ms | 0.8 ms | 0.4% |
| **pipeline** | 500 | 78.5 ms | 134.5 ms | 141.2 ms | 100% |

Pipeline p50 78.5 ms of end-to-end p50 397.0 ms — the decomposition accounts for about 20% of the measured latency; the remaining 318.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.2 ms | 1.4% |
| reconstruct | 500 | 1.4 ms | 2.4 ms | 2.9 ms | 3.7% |
| outbox_commit | 500 | 56.4 ms | 125.6 ms | 135.5 ms | 67.6% |
| drain | 500 | 14.5 ms | 28.5 ms | 31.8 ms | 26.1% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.8 ms | 0.6% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 0.5% |
| **pipeline** | 500 | 74.6 ms | 132.8 ms | 141.3 ms | 100% |

Pipeline p50 74.6 ms of end-to-end p50 386.7 ms — the decomposition accounts for about 19% of the measured latency; the remaining 312.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T21:47:13Z.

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
| 1 | adapter | 1000 | 737.6 ms | 1230.3 ms | 1260.8 ms | 13.6 ms | 1270.7 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 409.4 ms | 598.5 ms | 609.8 ms | 7.6 ms | 610.8 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 403.1 ms | 652.3 ms | 657.6 ms | 3.0 ms | 659.1 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.6 ms | 0.8 ms | 1.2 ms | 0.8% |
| reconstruct | 1000 | 1.5 ms | 2.2 ms | 2.8 ms | 2.0% |
| outbox_commit | 1000 | 63.2 ms | 131.9 ms | 142.1 ms | 63.6% |
| drain | 1000 | 22.7 ms | 56.6 ms | 71.2 ms | 32.6% |
| publish | 1000 | 0.3 ms | 0.8 ms | 1.2 ms | 0.5% |
| store | 1000 | 0.3 ms | 0.7 ms | 1.1 ms | 0.5% |
| **pipeline** | 1000 | 94.0 ms | 141.1 ms | 149.5 ms | 100% |

Pipeline p50 94.0 ms of end-to-end p50 737.6 ms — the decomposition accounts for about 13% of the measured latency; the remaining 643.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.7 ms | 1.1 ms | 1.0% |
| reconstruct | 500 | 1.4 ms | 1.8 ms | 2.5 ms | 2.5% |
| outbox_commit | 500 | 58.3 ms | 122.2 ms | 132.1 ms | 67.9% |
| drain | 500 | 15.7 ms | 30.0 ms | 32.6 ms | 27.7% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.9 ms | 0.5% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.5% |
| **pipeline** | 500 | 77.7 ms | 129.7 ms | 136.0 ms | 100% |

Pipeline p50 77.7 ms of end-to-end p50 409.4 ms — the decomposition accounts for about 19% of the measured latency; the remaining 331.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.8 ms | 1.1 ms | 1.5% |
| reconstruct | 500 | 1.4 ms | 2.0 ms | 2.6 ms | 3.7% |
| outbox_commit | 500 | 53.0 ms | 124.0 ms | 133.0 ms | 66.0% |
| drain | 500 | 15.6 ms | 31.4 ms | 34.6 ms | 27.4% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.9 ms | 0.7% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.6% |
| **pipeline** | 500 | 74.4 ms | 130.5 ms | 137.2 ms | 100% |

Pipeline p50 74.4 ms of end-to-end p50 403.1 ms — the decomposition accounts for about 18% of the measured latency; the remaining 328.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T21:49:36Z.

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
| 1 | adapter | 1000 | 678.4 ms | 1207.9 ms | 1248.1 ms | 13.0 ms | 1259.7 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 387.8 ms | 579.5 ms | 588.8 ms | 7.4 ms | 590.6 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 406.4 ms | 632.3 ms | 643.7 ms | 5.1 ms | 645.7 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.6 ms | 0.8 ms | 1.1 ms | 0.8% |
| reconstruct | 1000 | 1.5 ms | 1.8 ms | 2.5 ms | 2.1% |
| outbox_commit | 1000 | 60.7 ms | 127.2 ms | 138.7 ms | 65.2% |
| drain | 1000 | 19.5 ms | 49.5 ms | 61.2 ms | 30.9% |
| publish | 1000 | 0.3 ms | 0.6 ms | 1.3 ms | 0.5% |
| store | 1000 | 0.3 ms | 0.6 ms | 0.9 ms | 0.4% |
| **pipeline** | 1000 | 86.8 ms | 135.4 ms | 146.2 ms | 100% |

Pipeline p50 86.8 ms of end-to-end p50 678.4 ms — the decomposition accounts for about 13% of the measured latency; the remaining 591.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.8 ms | 1.2 ms | 1.1% |
| reconstruct | 500 | 1.4 ms | 1.8 ms | 2.5 ms | 2.6% |
| outbox_commit | 500 | 57.6 ms | 123.4 ms | 132.1 ms | 68.8% |
| drain | 500 | 14.9 ms | 28.1 ms | 29.9 ms | 26.7% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 0.5% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 0.4% |
| **pipeline** | 500 | 76.6 ms | 129.6 ms | 135.9 ms | 100% |

Pipeline p50 76.6 ms of end-to-end p50 387.8 ms — the decomposition accounts for about 20% of the measured latency; the remaining 311.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.8 ms | 1.1 ms | 1.4% |
| reconstruct | 500 | 1.4 ms | 2.0 ms | 2.7 ms | 3.7% |
| outbox_commit | 500 | 52.7 ms | 121.2 ms | 131.8 ms | 66.7% |
| drain | 500 | 14.6 ms | 30.5 ms | 35.7 ms | 27.0% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 0.6% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.6% |
| **pipeline** | 500 | 74.0 ms | 127.8 ms | 136.9 ms | 100% |

Pipeline p50 74.0 ms of end-to-end p50 406.4 ms — the decomposition accounts for about 18% of the measured latency; the remaining 332.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

