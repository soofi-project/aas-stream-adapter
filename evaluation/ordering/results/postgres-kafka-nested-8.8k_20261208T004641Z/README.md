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

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-08T00:46:41Z.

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
| 1 | adapter | 1000 | 18.2 ms | 25.5 ms | 89.7 ms | 5.6 ms | 129.5 ms | 0 | 0 | 1.8 ms |
| 1 | adapter | 500 | 18.2 ms | 30.7 ms | 55.5 ms | 7.8 ms | 68.6 ms | 0 | 0 | 1.0 ms |
| 10 | adapter | 500 | 22.6 ms | 28.9 ms | 31.0 ms | 9.5 ms | 38.9 ms | 0 | 0 | 1.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.7 ms | 1.0 ms | 1.2 ms | 7.9% |
| reconstruct | 1000 | 1.7 ms | 2.3 ms | 2.9 ms | 18.4% |
| outbox_commit | 1000 | 5.2 ms | 8.7 ms | 10.0 ms | 52.2% |
| drain | 1000 | 0.5 ms | 2.5 ms | 3.4 ms | 9.2% |
| publish | 1000 | 0.6 ms | 1.2 ms | 1.6 ms | 7.0% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.2 ms | 5.2% |
| **pipeline** | 1000 | 9.7 ms | 13.3 ms | 15.6 ms | 100% |

Pipeline p50 9.7 ms of end-to-end p50 18.2 ms — the decomposition accounts for about 53% of the measured latency; the remaining 8.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 0.9 ms | 1.2 ms | 7.9% |
| reconstruct | 500 | 1.6 ms | 2.1 ms | 2.4 ms | 18.3% |
| outbox_commit | 500 | 5.2 ms | 9.2 ms | 21.7 ms | 53.9% |
| drain | 500 | 0.5 ms | 2.3 ms | 5.4 ms | 9.9% |
| publish | 500 | 0.5 ms | 0.8 ms | 1.0 ms | 5.8% |
| store | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 4.2% |
| **pipeline** | 500 | 9.1 ms | 14.2 ms | 25.8 ms | 100% |

Pipeline p50 9.1 ms of end-to-end p50 18.2 ms — the decomposition accounts for about 50% of the measured latency; the remaining 9.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 0.9 ms | 1.1 ms | 6.8% |
| reconstruct | 500 | 1.6 ms | 2.2 ms | 2.5 ms | 15.9% |
| outbox_commit | 500 | 5.9 ms | 10.7 ms | 11.4 ms | 55.3% |
| drain | 500 | 0.6 ms | 3.0 ms | 3.7 ms | 13.7% |
| publish | 500 | 0.5 ms | 0.8 ms | 1.0 ms | 4.8% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 3.6% |
| **pipeline** | 500 | 10.6 ms | 14.7 ms | 16.4 ms | 100% |

Pipeline p50 10.6 ms of end-to-end p50 22.6 ms — the decomposition accounts for about 47% of the measured latency; the remaining 12.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-8.8k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-08T00:48:29Z.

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
| 1 | adapter | 1000 | 19.2 ms | 24.8 ms | 27.7 ms | 11.1 ms | 29.5 ms | 0 | 0 | 1.4 ms |
| 1 | adapter | 500 | 18.2 ms | 28.8 ms | 47.2 ms | 7.2 ms | 57.6 ms | 0 | 0 | 1.6 ms |
| 10 | adapter | 500 | 23.4 ms | 92.3 ms | 127.7 ms | 9.6 ms | 134.7 ms | 0 | 0 | 1.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.7 ms | 1.0 ms | 1.2 ms | 8.0% |
| reconstruct | 1000 | 1.7 ms | 2.3 ms | 2.7 ms | 18.3% |
| outbox_commit | 1000 | 5.3 ms | 8.8 ms | 10.2 ms | 51.9% |
| drain | 1000 | 0.5 ms | 2.5 ms | 3.1 ms | 9.7% |
| publish | 1000 | 0.6 ms | 1.2 ms | 1.6 ms | 7.0% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.4 ms | 5.1% |
| **pipeline** | 1000 | 9.7 ms | 13.7 ms | 15.4 ms | 100% |

Pipeline p50 9.7 ms of end-to-end p50 19.2 ms — the decomposition accounts for about 50% of the measured latency; the remaining 9.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 0.9 ms | 1.2 ms | 7.8% |
| reconstruct | 500 | 1.6 ms | 2.2 ms | 2.7 ms | 18.2% |
| outbox_commit | 500 | 5.3 ms | 8.8 ms | 16.7 ms | 53.6% |
| drain | 500 | 0.5 ms | 2.3 ms | 4.5 ms | 10.2% |
| publish | 500 | 0.5 ms | 0.8 ms | 1.1 ms | 5.9% |
| store | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 4.3% |
| **pipeline** | 500 | 9.3 ms | 13.6 ms | 20.7 ms | 100% |

Pipeline p50 9.3 ms of end-to-end p50 18.2 ms — the decomposition accounts for about 51% of the measured latency; the remaining 8.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 0.9 ms | 1.1 ms | 6.6% |
| reconstruct | 500 | 1.6 ms | 2.1 ms | 2.4 ms | 15.5% |
| outbox_commit | 500 | 6.0 ms | 10.7 ms | 11.6 ms | 55.8% |
| drain | 500 | 0.7 ms | 3.0 ms | 3.5 ms | 14.2% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.9 ms | 4.5% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 3.3% |
| **pipeline** | 500 | 10.8 ms | 14.9 ms | 15.7 ms | 100% |

Pipeline p50 10.8 ms of end-to-end p50 23.4 ms — the decomposition accounts for about 46% of the measured latency; the remaining 12.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-8.8k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-08T00:50:18Z.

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
| 1 | adapter | 1000 | 18.5 ms | 26.6 ms | 92.0 ms | 8.9 ms | 135.4 ms | 0 | 0 | 1.7 ms |
| 1 | adapter | 500 | 17.6 ms | 27.2 ms | 46.2 ms | 8.1 ms | 57.3 ms | 0 | 0 | 1.7 ms |
| 10 | adapter | 500 | 22.4 ms | 53.1 ms | 117.3 ms | 9.5 ms | 133.7 ms | 0 | 0 | 1.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.7 ms | 1.0 ms | 1.2 ms | 7.9% |
| reconstruct | 1000 | 1.7 ms | 2.4 ms | 2.8 ms | 18.4% |
| outbox_commit | 1000 | 5.3 ms | 8.8 ms | 10.2 ms | 52.4% |
| drain | 1000 | 0.5 ms | 2.4 ms | 3.1 ms | 9.1% |
| publish | 1000 | 0.6 ms | 1.2 ms | 1.5 ms | 7.0% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.2 ms | 5.2% |
| **pipeline** | 1000 | 9.6 ms | 13.2 ms | 15.4 ms | 100% |

Pipeline p50 9.6 ms of end-to-end p50 18.5 ms — the decomposition accounts for about 52% of the measured latency; the remaining 8.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 0.9 ms | 1.0 ms | 7.8% |
| reconstruct | 500 | 1.6 ms | 2.1 ms | 2.4 ms | 18.2% |
| outbox_commit | 500 | 5.2 ms | 8.6 ms | 17.4 ms | 53.7% |
| drain | 500 | 0.5 ms | 2.2 ms | 4.1 ms | 10.2% |
| publish | 500 | 0.5 ms | 0.8 ms | 1.0 ms | 5.7% |
| store | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 4.3% |
| **pipeline** | 500 | 9.2 ms | 13.2 ms | 21.3 ms | 100% |

Pipeline p50 9.2 ms of end-to-end p50 17.6 ms — the decomposition accounts for about 53% of the measured latency; the remaining 8.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 1.0 ms | 1.3 ms | 7.0% |
| reconstruct | 500 | 1.6 ms | 2.1 ms | 2.5 ms | 16.1% |
| outbox_commit | 500 | 5.9 ms | 10.6 ms | 12.3 ms | 54.8% |
| drain | 500 | 0.6 ms | 3.2 ms | 3.9 ms | 13.5% |
| publish | 500 | 0.5 ms | 0.8 ms | 1.1 ms | 4.9% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 3.6% |
| **pipeline** | 500 | 10.7 ms | 14.8 ms | 17.5 ms | 100% |

Pipeline p50 10.7 ms of end-to-end p50 22.4 ms — the decomposition accounts for about 48% of the measured latency; the remaining 11.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-8.8k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-08T00:52:07Z.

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
| 1 | adapter | 1000 | 19.2 ms | 80.7 ms | 119.0 ms | 8.5 ms | 132.6 ms | 0 | 0 | 1.8 ms |
| 1 | adapter | 500 | 18.7 ms | 31.7 ms | 53.5 ms | 11.1 ms | 65.6 ms | 0 | 0 | 1.3 ms |
| 10 | adapter | 500 | 22.9 ms | 31.4 ms | 118.4 ms | 6.3 ms | 139.7 ms | 0 | 0 | 1.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.7 ms | 1.0 ms | 1.2 ms | 7.9% |
| reconstruct | 1000 | 1.7 ms | 2.3 ms | 2.7 ms | 18.2% |
| outbox_commit | 1000 | 5.3 ms | 8.8 ms | 10.3 ms | 52.5% |
| drain | 1000 | 0.5 ms | 2.4 ms | 3.2 ms | 9.5% |
| publish | 1000 | 0.6 ms | 1.1 ms | 1.4 ms | 6.8% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.3 ms | 5.1% |
| **pipeline** | 1000 | 9.6 ms | 13.4 ms | 15.4 ms | 100% |

Pipeline p50 9.6 ms of end-to-end p50 19.2 ms — the decomposition accounts for about 50% of the measured latency; the remaining 9.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 0.9 ms | 1.0 ms | 7.6% |
| reconstruct | 500 | 1.6 ms | 2.2 ms | 2.7 ms | 18.0% |
| outbox_commit | 500 | 5.3 ms | 9.3 ms | 20.8 ms | 54.3% |
| drain | 500 | 0.5 ms | 2.5 ms | 5.1 ms | 10.3% |
| publish | 500 | 0.5 ms | 0.8 ms | 1.0 ms | 5.6% |
| store | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 4.1% |
| **pipeline** | 500 | 9.3 ms | 14.7 ms | 25.8 ms | 100% |

Pipeline p50 9.3 ms of end-to-end p50 18.7 ms — the decomposition accounts for about 50% of the measured latency; the remaining 9.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 1.0 ms | 1.2 ms | 6.9% |
| reconstruct | 500 | 1.6 ms | 2.2 ms | 2.8 ms | 16.1% |
| outbox_commit | 500 | 5.9 ms | 10.9 ms | 12.7 ms | 54.4% |
| drain | 500 | 0.6 ms | 3.3 ms | 4.5 ms | 14.0% |
| publish | 500 | 0.5 ms | 0.8 ms | 1.2 ms | 5.0% |
| store | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 3.6% |
| **pipeline** | 500 | 10.9 ms | 15.8 ms | 17.6 ms | 100% |

Pipeline p50 10.9 ms of end-to-end p50 22.9 ms — the decomposition accounts for about 48% of the measured latency; the remaining 12.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-8.8k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-08T00:53:55Z.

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
| 1 | adapter | 1000 | 19.0 ms | 34.9 ms | 113.3 ms | 11.1 ms | 135.1 ms | 0 | 0 | 0.9 ms |
| 1 | adapter | 500 | 17.9 ms | 26.4 ms | 56.7 ms | 4.1 ms | 69.4 ms | 0 | 0 | 1.7 ms |
| 10 | adapter | 500 | 21.6 ms | 29.0 ms | 31.3 ms | 8.3 ms | 33.6 ms | 0 | 0 | 1.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.7 ms | 1.0 ms | 1.3 ms | 7.8% |
| reconstruct | 1000 | 1.7 ms | 2.4 ms | 2.8 ms | 18.1% |
| outbox_commit | 1000 | 5.4 ms | 8.8 ms | 10.2 ms | 52.5% |
| drain | 1000 | 0.5 ms | 2.5 ms | 3.6 ms | 9.7% |
| publish | 1000 | 0.6 ms | 1.2 ms | 1.6 ms | 6.8% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.3 ms | 5.0% |
| **pipeline** | 1000 | 9.7 ms | 13.4 ms | 16.0 ms | 100% |

Pipeline p50 9.7 ms of end-to-end p50 19.0 ms — the decomposition accounts for about 51% of the measured latency; the remaining 9.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 0.9 ms | 1.1 ms | 7.8% |
| reconstruct | 500 | 1.6 ms | 2.2 ms | 2.6 ms | 18.4% |
| outbox_commit | 500 | 5.2 ms | 8.9 ms | 19.0 ms | 54.2% |
| drain | 500 | 0.5 ms | 2.3 ms | 4.4 ms | 9.7% |
| publish | 500 | 0.5 ms | 0.8 ms | 1.0 ms | 5.8% |
| store | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 4.2% |
| **pipeline** | 500 | 9.2 ms | 13.5 ms | 24.6 ms | 100% |

Pipeline p50 9.2 ms of end-to-end p50 17.9 ms — the decomposition accounts for about 51% of the measured latency; the remaining 8.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 1.0 ms | 1.2 ms | 7.2% |
| reconstruct | 500 | 1.6 ms | 2.2 ms | 2.5 ms | 16.7% |
| outbox_commit | 500 | 5.7 ms | 10.7 ms | 12.2 ms | 54.1% |
| drain | 500 | 0.6 ms | 2.9 ms | 3.8 ms | 13.4% |
| publish | 500 | 0.5 ms | 0.8 ms | 1.0 ms | 5.0% |
| store | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 3.6% |
| **pipeline** | 500 | 10.4 ms | 14.9 ms | 17.0 ms | 100% |

Pipeline p50 10.4 ms of end-to-end p50 21.6 ms — the decomposition accounts for about 48% of the measured latency; the remaining 11.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

