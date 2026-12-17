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

## postgres-kafka-nested-8.8k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T00:30:23Z.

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
| 1 | adapter | 1000 | 12.2 ms | 17.0 ms | 18.6 ms | 5.5 ms | 22.0 ms | 0 | 0 | 2.0 ms |
| 1 | adapter | 500 | 11.7 ms | 18.4 ms | 85.9 ms | 4.8 ms | 142.7 ms | 0 | 0 | 2.2 ms |
| 10 | adapter | 500 | 15.6 ms | 42.2 ms | 110.8 ms | 5.2 ms | 125.6 ms | 0 | 0 | 1.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.9 ms | 1.1 ms | 1.4 ms | 12.8% |
| reconstruct | 1000 | 1.0 ms | 1.4 ms | 1.8 ms | 14.8% |
| outbox_commit | 1000 | 3.9 ms | 6.2 ms | 7.0 ms | 52.7% |
| drain | 1000 | 0.3 ms | 0.4 ms | 1.5 ms | 4.2% |
| publish | 1000 | 0.6 ms | 1.0 ms | 1.4 ms | 8.5% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.2 ms | 7.0% |
| **pipeline** | 1000 | 7.1 ms | 10.1 ms | 11.3 ms | 100% |

Pipeline p50 7.1 ms of end-to-end p50 12.2 ms — the decomposition accounts for about 59% of the measured latency; the remaining 5.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.2 ms | 12.9% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.6 ms | 14.6% |
| outbox_commit | 500 | 3.9 ms | 6.7 ms | 22.3 ms | 55.5% |
| drain | 500 | 0.3 ms | 0.3 ms | 0.4 ms | 4.1% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 7.2% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 5.7% |
| **pipeline** | 500 | 7.0 ms | 10.2 ms | 25.1 ms | 100% |

Pipeline p50 7.0 ms of end-to-end p50 11.7 ms — the decomposition accounts for about 59% of the measured latency; the remaining 4.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.0 ms | 1.2 ms | 11.2% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.4 ms | 12.5% |
| outbox_commit | 500 | 4.8 ms | 7.8 ms | 8.5 ms | 58.8% |
| drain | 500 | 0.3 ms | 1.5 ms | 1.7 ms | 7.3% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 5.6% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 4.6% |
| **pipeline** | 500 | 8.0 ms | 11.0 ms | 11.7 ms | 100% |

Pipeline p50 8.0 ms of end-to-end p50 15.6 ms — the decomposition accounts for about 51% of the measured latency; the remaining 7.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-8.8k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T00:32:14Z.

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
| 1 | adapter | 1000 | 11.9 ms | 25.9 ms | 105.5 ms | 3.9 ms | 130.7 ms | 0 | 0 | 2.0 ms |
| 1 | adapter | 500 | 12.1 ms | 16.2 ms | 21.6 ms | 6.3 ms | 26.6 ms | 0 | 0 | 2.0 ms |
| 10 | adapter | 500 | 16.2 ms | 104.3 ms | 120.9 ms | 6.3 ms | 125.7 ms | 0 | 0 | 1.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.9 ms | 1.1 ms | 1.3 ms | 13.0% |
| reconstruct | 1000 | 1.0 ms | 1.4 ms | 1.8 ms | 15.1% |
| outbox_commit | 1000 | 3.8 ms | 5.8 ms | 7.0 ms | 51.9% |
| drain | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 4.1% |
| publish | 1000 | 0.5 ms | 1.0 ms | 1.2 ms | 8.6% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.2 ms | 7.2% |
| **pipeline** | 1000 | 7.0 ms | 9.6 ms | 11.1 ms | 100% |

Pipeline p50 7.0 ms of end-to-end p50 11.9 ms — the decomposition accounts for about 59% of the measured latency; the remaining 4.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.0 ms | 1.1 ms | 13.0% |
| reconstruct | 500 | 1.0 ms | 1.2 ms | 1.6 ms | 14.6% |
| outbox_commit | 500 | 4.0 ms | 5.9 ms | 6.9 ms | 55.1% |
| drain | 500 | 0.3 ms | 0.3 ms | 1.4 ms | 4.2% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 7.2% |
| store | 500 | 0.4 ms | 0.5 ms | 0.8 ms | 5.8% |
| **pipeline** | 500 | 7.0 ms | 9.3 ms | 10.3 ms | 100% |

Pipeline p50 7.0 ms of end-to-end p50 12.1 ms — the decomposition accounts for about 58% of the measured latency; the remaining 5.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.3 ms | 11.6% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.6 ms | 12.8% |
| outbox_commit | 500 | 4.6 ms | 7.3 ms | 8.3 ms | 57.6% |
| drain | 500 | 0.3 ms | 1.5 ms | 1.7 ms | 7.2% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 5.8% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 4.9% |
| **pipeline** | 500 | 7.7 ms | 10.6 ms | 11.4 ms | 100% |

Pipeline p50 7.7 ms of end-to-end p50 16.2 ms — the decomposition accounts for about 48% of the measured latency; the remaining 8.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-8.8k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T00:34:04Z.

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
| 1 | adapter | 1000 | 12.5 ms | 18.9 ms | 83.9 ms | 3.6 ms | 128.6 ms | 0 | 0 | 1.9 ms |
| 1 | adapter | 500 | 12.4 ms | 18.0 ms | 22.3 ms | 4.2 ms | 30.4 ms | 0 | 0 | 1.6 ms |
| 10 | adapter | 500 | 15.2 ms | 39.4 ms | 107.8 ms | 5.8 ms | 122.9 ms | 0 | 0 | 1.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.9 ms | 1.1 ms | 1.2 ms | 12.5% |
| reconstruct | 1000 | 1.0 ms | 1.3 ms | 1.9 ms | 14.4% |
| outbox_commit | 1000 | 4.0 ms | 6.3 ms | 7.0 ms | 53.8% |
| drain | 1000 | 0.3 ms | 0.4 ms | 1.5 ms | 4.1% |
| publish | 1000 | 0.5 ms | 1.1 ms | 1.4 ms | 8.3% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.3 ms | 6.9% |
| **pipeline** | 1000 | 7.2 ms | 10.0 ms | 11.1 ms | 100% |

Pipeline p50 7.2 ms of end-to-end p50 12.5 ms — the decomposition accounts for about 58% of the measured latency; the remaining 5.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.2 ms | 13.3% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.5 ms | 15.0% |
| outbox_commit | 500 | 3.8 ms | 6.1 ms | 8.0 ms | 53.2% |
| drain | 500 | 0.3 ms | 0.4 ms | 1.5 ms | 4.4% |
| publish | 500 | 0.6 ms | 0.8 ms | 1.0 ms | 7.9% |
| store | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 6.1% |
| **pipeline** | 500 | 7.1 ms | 9.6 ms | 11.7 ms | 100% |

Pipeline p50 7.1 ms of end-to-end p50 12.4 ms — the decomposition accounts for about 57% of the measured latency; the remaining 5.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.0 ms | 1.2 ms | 11.5% |
| reconstruct | 500 | 0.9 ms | 1.2 ms | 1.7 ms | 12.7% |
| outbox_commit | 500 | 4.6 ms | 7.5 ms | 8.4 ms | 58.4% |
| drain | 500 | 0.3 ms | 1.4 ms | 1.7 ms | 6.6% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.7 ms | 5.9% |
| store | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 4.8% |
| **pipeline** | 500 | 7.7 ms | 10.9 ms | 12.0 ms | 100% |

Pipeline p50 7.7 ms of end-to-end p50 15.2 ms — the decomposition accounts for about 51% of the measured latency; the remaining 7.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-8.8k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T00:35:54Z.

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
| 1 | adapter | 1000 | 12.4 ms | 18.6 ms | 86.4 ms | 4.9 ms | 124.9 ms | 0 | 0 | 1.9 ms |
| 1 | adapter | 500 | 11.9 ms | 30.5 ms | 101.4 ms | 4.9 ms | 124.9 ms | 0 | 0 | 1.9 ms |
| 10 | adapter | 500 | 15.1 ms | 19.4 ms | 21.1 ms | 5.1 ms | 24.5 ms | 0 | 0 | 1.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.9 ms | 1.1 ms | 1.3 ms | 12.7% |
| reconstruct | 1000 | 1.0 ms | 1.3 ms | 1.7 ms | 14.6% |
| outbox_commit | 1000 | 3.9 ms | 6.2 ms | 7.5 ms | 53.0% |
| drain | 1000 | 0.3 ms | 0.4 ms | 1.4 ms | 4.2% |
| publish | 1000 | 0.6 ms | 1.0 ms | 1.2 ms | 8.5% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.1 ms | 7.0% |
| **pipeline** | 1000 | 7.2 ms | 9.9 ms | 11.7 ms | 100% |

Pipeline p50 7.2 ms of end-to-end p50 12.4 ms — the decomposition accounts for about 58% of the measured latency; the remaining 5.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.8 ms | 1.0 ms | 1.1 ms | 13.0% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.6 ms | 14.7% |
| outbox_commit | 500 | 3.9 ms | 6.0 ms | 7.0 ms | 55.4% |
| drain | 500 | 0.3 ms | 0.3 ms | 1.3 ms | 4.2% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 6.9% |
| store | 500 | 0.4 ms | 0.5 ms | 0.8 ms | 5.8% |
| **pipeline** | 500 | 6.8 ms | 9.1 ms | 10.7 ms | 100% |

Pipeline p50 6.8 ms of end-to-end p50 11.9 ms — the decomposition accounts for about 58% of the measured latency; the remaining 5.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.0 ms | 1.2 ms | 11.4% |
| reconstruct | 500 | 0.9 ms | 1.2 ms | 1.4 ms | 12.5% |
| outbox_commit | 500 | 4.7 ms | 7.7 ms | 8.5 ms | 58.7% |
| drain | 500 | 0.3 ms | 1.4 ms | 1.7 ms | 7.1% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 5.6% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 4.7% |
| **pipeline** | 500 | 7.8 ms | 10.8 ms | 11.9 ms | 100% |

Pipeline p50 7.8 ms of end-to-end p50 15.1 ms — the decomposition accounts for about 52% of the measured latency; the remaining 7.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-8.8k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T00:37:44Z.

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
| 1 | adapter | 1000 | 12.3 ms | 35.9 ms | 105.9 ms | 4.4 ms | 126.3 ms | 0 | 0 | 2.1 ms |
| 1 | adapter | 500 | 12.0 ms | 27.1 ms | 100.6 ms | 5.1 ms | 123.5 ms | 0 | 0 | 2.2 ms |
| 10 | adapter | 500 | 16.2 ms | 74.0 ms | 114.1 ms | 7.2 ms | 125.8 ms | 0 | 0 | 1.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.9 ms | 1.1 ms | 1.3 ms | 12.7% |
| reconstruct | 1000 | 1.0 ms | 1.4 ms | 1.7 ms | 14.6% |
| outbox_commit | 1000 | 3.9 ms | 6.2 ms | 19.7 ms | 53.1% |
| drain | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 4.1% |
| publish | 1000 | 0.6 ms | 1.0 ms | 1.4 ms | 8.4% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.3 ms | 7.0% |
| **pipeline** | 1000 | 7.2 ms | 10.1 ms | 23.3 ms | 100% |

Pipeline p50 7.2 ms of end-to-end p50 12.3 ms — the decomposition accounts for about 58% of the measured latency; the remaining 5.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.0 ms | 1.1 ms | 13.0% |
| reconstruct | 500 | 1.0 ms | 1.2 ms | 1.6 ms | 14.8% |
| outbox_commit | 500 | 3.9 ms | 5.5 ms | 6.5 ms | 54.6% |
| drain | 500 | 0.3 ms | 0.3 ms | 0.4 ms | 4.2% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 7.4% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 5.9% |
| **pipeline** | 500 | 7.0 ms | 8.8 ms | 10.3 ms | 100% |

Pipeline p50 7.0 ms of end-to-end p50 12.0 ms — the decomposition accounts for about 58% of the measured latency; the remaining 5.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.0 ms | 1.2 ms | 11.3% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.4 ms | 12.5% |
| outbox_commit | 500 | 4.7 ms | 7.8 ms | 8.3 ms | 58.4% |
| drain | 500 | 0.3 ms | 1.4 ms | 1.6 ms | 7.1% |
| publish | 500 | 0.5 ms | 0.6 ms | 0.8 ms | 5.9% |
| store | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 4.8% |
| **pipeline** | 500 | 7.9 ms | 10.9 ms | 11.6 ms | 100% |

Pipeline p50 7.9 ms of end-to-end p50 16.2 ms — the decomposition accounts for about 49% of the measured latency; the remaining 8.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

