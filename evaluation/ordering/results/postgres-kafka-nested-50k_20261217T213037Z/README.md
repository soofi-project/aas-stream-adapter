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

## postgres-kafka-nested-50k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T21:30:37Z.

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
| 1 | adapter | 1000 | 286.4 ms | 425.1 ms | 442.7 ms | 15.1 ms | 448.2 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 200.5 ms | 254.6 ms | 269.8 ms | 7.2 ms | 272.1 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 207.4 ms | 378.9 ms | 394.6 ms | 2.2 ms | 398.4 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.6 ms | 1.0 ms | 1.2 ms | 1.1% |
| reconstruct | 1000 | 0.7 ms | 1.1 ms | 1.6 ms | 1.4% |
| outbox_commit | 1000 | 37.9 ms | 84.5 ms | 92.5 ms | 58.3% |
| drain | 1000 | 19.7 ms | 45.4 ms | 61.3 ms | 37.9% |
| publish | 1000 | 0.3 ms | 0.6 ms | 1.0 ms | 0.6% |
| store | 1000 | 0.3 ms | 0.6 ms | 1.0 ms | 0.6% |
| **pipeline** | 1000 | 64.0 ms | 91.5 ms | 98.6 ms | 100% |

Pipeline p50 64.0 ms of end-to-end p50 286.4 ms — the decomposition accounts for about 22% of the measured latency; the remaining 222.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 1.0 ms | 1.4 ms | 1.7% |
| reconstruct | 500 | 0.8 ms | 1.2 ms | 1.5 ms | 2.2% |
| outbox_commit | 500 | 34.0 ms | 83.3 ms | 93.0 ms | 62.1% |
| drain | 500 | 13.1 ms | 29.3 ms | 33.7 ms | 32.5% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 0.8% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 0.6% |
| **pipeline** | 500 | 52.6 ms | 89.6 ms | 97.1 ms | 100% |

Pipeline p50 52.6 ms of end-to-end p50 200.5 ms — the decomposition accounts for about 26% of the measured latency; the remaining 148.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 1.0 ms | 1.1 ms | 2.3% |
| reconstruct | 500 | 0.7 ms | 1.2 ms | 1.4 ms | 2.8% |
| outbox_commit | 500 | 31.9 ms | 79.1 ms | 87.0 ms | 60.9% |
| drain | 500 | 12.4 ms | 26.8 ms | 30.8 ms | 32.1% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 1.0% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 0.9% |
| **pipeline** | 500 | 49.5 ms | 84.0 ms | 91.6 ms | 100% |

Pipeline p50 49.5 ms of end-to-end p50 207.4 ms — the decomposition accounts for about 24% of the measured latency; the remaining 157.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-50k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T21:32:22Z.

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
| 1 | adapter | 1000 | 303.4 ms | 459.7 ms | 500.0 ms | 12.6 ms | 509.1 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 168.1 ms | 227.2 ms | 242.1 ms | 7.2 ms | 245.0 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 235.8 ms | 328.3 ms | 339.2 ms | 2.0 ms | 341.5 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.6 ms | 1.0 ms | 1.3 ms | 1.1% |
| reconstruct | 1000 | 0.7 ms | 1.2 ms | 1.6 ms | 1.4% |
| outbox_commit | 1000 | 37.5 ms | 84.5 ms | 92.5 ms | 57.1% |
| drain | 1000 | 21.1 ms | 47.7 ms | 57.5 ms | 39.0% |
| publish | 1000 | 0.3 ms | 0.7 ms | 1.2 ms | 0.7% |
| store | 1000 | 0.3 ms | 0.7 ms | 1.1 ms | 0.6% |
| **pipeline** | 1000 | 65.0 ms | 92.4 ms | 98.5 ms | 100% |

Pipeline p50 65.0 ms of end-to-end p50 303.4 ms — the decomposition accounts for about 21% of the measured latency; the remaining 238.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 1.0 ms | 1.3 ms | 1.8% |
| reconstruct | 500 | 0.7 ms | 1.1 ms | 1.4 ms | 2.1% |
| outbox_commit | 500 | 29.3 ms | 77.5 ms | 86.5 ms | 59.6% |
| drain | 500 | 13.2 ms | 28.7 ms | 33.2 ms | 35.0% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.7 ms | 0.8% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.7% |
| **pipeline** | 500 | 48.6 ms | 83.0 ms | 91.1 ms | 100% |

Pipeline p50 48.6 ms of end-to-end p50 168.1 ms — the decomposition accounts for about 29% of the measured latency; the remaining 119.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 1.0 ms | 1.3 ms | 2.1% |
| reconstruct | 500 | 0.7 ms | 1.2 ms | 2.0 ms | 2.6% |
| outbox_commit | 500 | 33.9 ms | 81.5 ms | 93.7 ms | 60.2% |
| drain | 500 | 13.9 ms | 30.3 ms | 33.3 ms | 33.5% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 0.9% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.8% |
| **pipeline** | 500 | 53.7 ms | 87.6 ms | 98.4 ms | 100% |

Pipeline p50 53.7 ms of end-to-end p50 235.8 ms — the decomposition accounts for about 23% of the measured latency; the remaining 182.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-50k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T21:34:07Z.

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
| 1 | adapter | 1000 | 292.5 ms | 456.5 ms | 473.2 ms | 11.1 ms | 479.0 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 149.6 ms | 212.1 ms | 222.2 ms | 6.8 ms | 223.3 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 195.5 ms | 282.6 ms | 288.7 ms | 2.2 ms | 291.4 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.6 ms | 0.9 ms | 1.2 ms | 1.1% |
| reconstruct | 1000 | 0.7 ms | 1.1 ms | 1.7 ms | 1.5% |
| outbox_commit | 1000 | 37.6 ms | 83.5 ms | 90.2 ms | 57.2% |
| drain | 1000 | 20.4 ms | 47.5 ms | 57.7 ms | 38.8% |
| publish | 1000 | 0.3 ms | 0.7 ms | 1.1 ms | 0.7% |
| store | 1000 | 0.3 ms | 0.7 ms | 1.1 ms | 0.7% |
| **pipeline** | 1000 | 65.4 ms | 90.7 ms | 96.3 ms | 100% |

Pipeline p50 65.4 ms of end-to-end p50 292.5 ms — the decomposition accounts for about 22% of the measured latency; the remaining 227.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 0.9 ms | 1.2 ms | 1.7% |
| reconstruct | 500 | 0.7 ms | 1.0 ms | 1.4 ms | 2.1% |
| outbox_commit | 500 | 29.2 ms | 74.9 ms | 80.6 ms | 60.3% |
| drain | 500 | 13.5 ms | 28.1 ms | 30.5 ms | 34.4% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.9 ms | 0.8% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 0.7% |
| **pipeline** | 500 | 48.0 ms | 80.6 ms | 84.3 ms | 100% |

Pipeline p50 48.0 ms of end-to-end p50 149.6 ms — the decomposition accounts for about 32% of the measured latency; the remaining 101.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 0.9 ms | 1.1 ms | 2.4% |
| reconstruct | 500 | 0.7 ms | 1.1 ms | 1.4 ms | 2.9% |
| outbox_commit | 500 | 30.9 ms | 75.8 ms | 84.7 ms | 61.4% |
| drain | 500 | 11.0 ms | 27.4 ms | 32.1 ms | 31.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 1.1% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 1.0% |
| **pipeline** | 500 | 48.1 ms | 80.5 ms | 89.5 ms | 100% |

Pipeline p50 48.1 ms of end-to-end p50 195.5 ms — the decomposition accounts for about 25% of the measured latency; the remaining 147.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-50k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T21:35:52Z.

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
| 1 | adapter | 1000 | 289.4 ms | 458.1 ms | 468.7 ms | 13.2 ms | 474.1 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 180.3 ms | 244.7 ms | 251.6 ms | 7.4 ms | 254.0 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 206.8 ms | 316.0 ms | 323.2 ms | 2.2 ms | 324.8 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.6 ms | 1.0 ms | 1.2 ms | 1.1% |
| reconstruct | 1000 | 0.7 ms | 1.2 ms | 1.7 ms | 1.4% |
| outbox_commit | 1000 | 37.9 ms | 85.0 ms | 91.6 ms | 57.2% |
| drain | 1000 | 21.1 ms | 48.8 ms | 62.8 ms | 39.0% |
| publish | 1000 | 0.3 ms | 0.7 ms | 1.1 ms | 0.7% |
| store | 1000 | 0.3 ms | 0.7 ms | 1.1 ms | 0.7% |
| **pipeline** | 1000 | 66.1 ms | 91.6 ms | 96.6 ms | 100% |

Pipeline p50 66.1 ms of end-to-end p50 289.4 ms — the decomposition accounts for about 23% of the measured latency; the remaining 223.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 1.0 ms | 1.3 ms | 1.8% |
| reconstruct | 500 | 0.7 ms | 1.1 ms | 1.4 ms | 2.2% |
| outbox_commit | 500 | 31.3 ms | 80.1 ms | 88.2 ms | 61.2% |
| drain | 500 | 13.0 ms | 29.5 ms | 32.3 ms | 33.3% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 0.8% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.8% |
| **pipeline** | 500 | 50.6 ms | 85.8 ms | 93.8 ms | 100% |

Pipeline p50 50.6 ms of end-to-end p50 180.3 ms — the decomposition accounts for about 28% of the measured latency; the remaining 129.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 1.0 ms | 1.3 ms | 2.3% |
| reconstruct | 500 | 0.7 ms | 1.2 ms | 1.5 ms | 3.1% |
| outbox_commit | 500 | 29.5 ms | 81.1 ms | 90.9 ms | 60.5% |
| drain | 500 | 11.9 ms | 32.2 ms | 35.5 ms | 32.2% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 1.0% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.9% |
| **pipeline** | 500 | 48.6 ms | 87.7 ms | 96.2 ms | 100% |

Pipeline p50 48.6 ms of end-to-end p50 206.8 ms — the decomposition accounts for about 24% of the measured latency; the remaining 158.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-50k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T21:37:37Z.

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
| 1 | adapter | 1000 | 294.1 ms | 447.1 ms | 473.0 ms | 12.5 ms | 477.0 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 192.2 ms | 257.7 ms | 265.5 ms | 8.3 ms | 267.4 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 227.5 ms | 325.7 ms | 334.6 ms | 2.1 ms | 336.4 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.6 ms | 1.0 ms | 1.3 ms | 1.2% |
| reconstruct | 1000 | 0.8 ms | 1.2 ms | 1.7 ms | 1.5% |
| outbox_commit | 1000 | 37.6 ms | 87.0 ms | 93.6 ms | 58.4% |
| drain | 1000 | 20.0 ms | 43.1 ms | 51.4 ms | 37.4% |
| publish | 1000 | 0.3 ms | 0.7 ms | 1.0 ms | 0.8% |
| store | 1000 | 0.3 ms | 0.6 ms | 0.9 ms | 0.7% |
| **pipeline** | 1000 | 64.2 ms | 93.8 ms | 98.3 ms | 100% |

Pipeline p50 64.2 ms of end-to-end p50 294.1 ms — the decomposition accounts for about 22% of the measured latency; the remaining 229.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 1.0 ms | 1.3 ms | 1.7% |
| reconstruct | 500 | 0.7 ms | 1.1 ms | 1.7 ms | 2.1% |
| outbox_commit | 500 | 32.2 ms | 80.8 ms | 91.0 ms | 60.6% |
| drain | 500 | 14.4 ms | 29.7 ms | 33.6 ms | 34.1% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 0.8% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.7% |
| **pipeline** | 500 | 51.7 ms | 87.1 ms | 95.6 ms | 100% |

Pipeline p50 51.7 ms of end-to-end p50 192.2 ms — the decomposition accounts for about 27% of the measured latency; the remaining 140.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 1.0 ms | 1.3 ms | 2.5% |
| reconstruct | 500 | 0.7 ms | 1.2 ms | 1.4 ms | 3.0% |
| outbox_commit | 500 | 32.9 ms | 83.6 ms | 93.0 ms | 59.6% |
| drain | 500 | 14.5 ms | 29.7 ms | 32.2 ms | 32.8% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.7 ms | 1.1% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 0.9% |
| **pipeline** | 500 | 53.5 ms | 89.8 ms | 97.3 ms | 100% |

Pipeline p50 53.5 ms of end-to-end p50 227.5 ms — the decomposition accounts for about 23% of the measured latency; the remaining 174.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

