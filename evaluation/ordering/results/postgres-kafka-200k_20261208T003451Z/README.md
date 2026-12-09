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

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-08T00:34:51Z.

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
| 1 | adapter | 1000 | 17.0 ms | 28.4 ms | 95.0 ms | 9.1 ms | 128.5 ms | 0 | 0 | 1.9 ms |
| 1 | adapter | 500 | 15.5 ms | 22.8 ms | 38.2 ms | 6.4 ms | 53.0 ms | 0 | 0 | 1.8 ms |
| 10 | adapter | 500 | 25.4 ms | 109.5 ms | 130.7 ms | 9.2 ms | 139.5 ms | 0 | 0 | 1.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.8 ms | 1.0 ms | 1.3 ms | 9.0% |
| reconstruct | 1000 | 1.9 ms | 2.5 ms | 3.0 ms | 22.4% |
| outbox_commit | 1000 | 4.9 ms | 8.4 ms | 10.7 ms | 50.1% |
| drain | 1000 | 0.3 ms | 2.0 ms | 4.8 ms | 6.4% |
| publish | 1000 | 0.6 ms | 1.0 ms | 1.3 ms | 6.6% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.5 ms | 5.5% |
| **pipeline** | 1000 | 9.1 ms | 13.5 ms | 21.4 ms | 100% |

Pipeline p50 9.1 ms of end-to-end p50 17.0 ms — the decomposition accounts for about 53% of the measured latency; the remaining 7.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 0.9 ms | 1.1 ms | 9.4% |
| reconstruct | 500 | 1.8 ms | 2.2 ms | 2.5 ms | 23.6% |
| outbox_commit | 500 | 4.4 ms | 7.6 ms | 11.1 ms | 51.2% |
| drain | 500 | 0.3 ms | 1.4 ms | 2.4 ms | 5.2% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 5.7% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 4.9% |
| **pipeline** | 500 | 8.3 ms | 11.7 ms | 15.4 ms | 100% |

Pipeline p50 8.3 ms of end-to-end p50 15.5 ms — the decomposition accounts for about 54% of the measured latency; the remaining 7.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 1.0 ms | 1.3 ms | 7.2% |
| reconstruct | 500 | 1.8 ms | 2.5 ms | 2.8 ms | 18.1% |
| outbox_commit | 500 | 6.2 ms | 12.0 ms | 13.2 ms | 54.8% |
| drain | 500 | 0.5 ms | 3.0 ms | 3.6 ms | 12.1% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 4.2% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 3.6% |
| **pipeline** | 500 | 10.8 ms | 16.6 ms | 17.9 ms | 100% |

Pipeline p50 10.8 ms of end-to-end p50 25.4 ms — the decomposition accounts for about 42% of the measured latency; the remaining 14.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-08T00:37:23Z.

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
| 1 | adapter | 1000 | 16.1 ms | 24.0 ms | 87.3 ms | 7.6 ms | 125.8 ms | 0 | 0 | 1.8 ms |
| 1 | adapter | 500 | 15.6 ms | 64.8 ms | 138.3 ms | 7.9 ms | 159.6 ms | 0 | 0 | 1.7 ms |
| 10 | adapter | 500 | 23.7 ms | 84.3 ms | 117.2 ms | 8.7 ms | 127.0 ms | 0 | 0 | 1.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.7 ms | 1.0 ms | 1.3 ms | 9.3% |
| reconstruct | 1000 | 1.9 ms | 2.4 ms | 2.9 ms | 23.3% |
| outbox_commit | 1000 | 4.5 ms | 7.9 ms | 9.3 ms | 49.3% |
| drain | 1000 | 0.3 ms | 1.7 ms | 2.4 ms | 5.4% |
| publish | 1000 | 0.6 ms | 1.0 ms | 1.3 ms | 7.0% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.1 ms | 5.8% |
| **pipeline** | 1000 | 8.7 ms | 12.5 ms | 14.4 ms | 100% |

Pipeline p50 8.7 ms of end-to-end p50 16.1 ms — the decomposition accounts for about 54% of the measured latency; the remaining 7.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 0.9 ms | 1.3 ms | 9.2% |
| reconstruct | 500 | 1.8 ms | 2.2 ms | 3.1 ms | 23.8% |
| outbox_commit | 500 | 4.5 ms | 7.8 ms | 16.1 ms | 51.4% |
| drain | 500 | 0.3 ms | 1.4 ms | 3.5 ms | 5.1% |
| publish | 500 | 0.5 ms | 0.6 ms | 0.8 ms | 5.6% |
| store | 500 | 0.4 ms | 0.5 ms | 0.9 ms | 4.8% |
| **pipeline** | 500 | 8.5 ms | 12.7 ms | 20.5 ms | 100% |

Pipeline p50 8.5 ms of end-to-end p50 15.6 ms — the decomposition accounts for about 54% of the measured latency; the remaining 7.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 0.9 ms | 1.0 ms | 7.2% |
| reconstruct | 500 | 1.8 ms | 2.2 ms | 2.6 ms | 18.4% |
| outbox_commit | 500 | 5.6 ms | 12.9 ms | 15.8 ms | 55.2% |
| drain | 500 | 0.3 ms | 3.1 ms | 3.7 ms | 11.4% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 4.1% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 3.7% |
| **pipeline** | 500 | 10.1 ms | 16.9 ms | 20.1 ms | 100% |

Pipeline p50 10.1 ms of end-to-end p50 23.7 ms — the decomposition accounts for about 43% of the measured latency; the remaining 13.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-08T00:39:51Z.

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
| 1 | adapter | 1000 | 17.6 ms | 32.8 ms | 89.1 ms | 8.1 ms | 132.7 ms | 0 | 0 | 1.6 ms |
| 1 | adapter | 500 | 16.0 ms | 41.7 ms | 104.7 ms | 6.7 ms | 126.7 ms | 0 | 0 | 1.7 ms |
| 10 | adapter | 500 | 26.0 ms | 34.5 ms | 40.2 ms | 9.6 ms | 46.8 ms | 0 | 0 | 1.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.8 ms | 1.0 ms | 1.4 ms | 8.9% |
| reconstruct | 1000 | 1.9 ms | 2.5 ms | 3.0 ms | 22.1% |
| outbox_commit | 1000 | 4.8 ms | 8.9 ms | 14.3 ms | 50.0% |
| drain | 1000 | 0.3 ms | 2.1 ms | 6.6 ms | 6.8% |
| publish | 1000 | 0.6 ms | 1.0 ms | 1.3 ms | 6.6% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.3 ms | 5.6% |
| **pipeline** | 1000 | 9.0 ms | 14.3 ms | 25.2 ms | 100% |

Pipeline p50 9.0 ms of end-to-end p50 17.6 ms — the decomposition accounts for about 51% of the measured latency; the remaining 8.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 1.0 ms | 1.3 ms | 9.4% |
| reconstruct | 500 | 1.8 ms | 2.3 ms | 2.7 ms | 23.5% |
| outbox_commit | 500 | 4.5 ms | 8.2 ms | 14.4 ms | 51.2% |
| drain | 500 | 0.3 ms | 1.5 ms | 2.9 ms | 5.6% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 5.7% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 4.7% |
| **pipeline** | 500 | 8.5 ms | 12.7 ms | 18.5 ms | 100% |

Pipeline p50 8.5 ms of end-to-end p50 16.0 ms — the decomposition accounts for about 53% of the measured latency; the remaining 7.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.8 ms | 1.0 ms | 1.5 ms | 6.8% |
| reconstruct | 500 | 1.9 ms | 2.5 ms | 2.9 ms | 16.9% |
| outbox_commit | 500 | 7.1 ms | 13.1 ms | 15.4 ms | 55.7% |
| drain | 500 | 1.3 ms | 3.2 ms | 4.0 ms | 13.4% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 3.8% |
| store | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 3.4% |
| **pipeline** | 500 | 11.6 ms | 17.5 ms | 21.0 ms | 100% |

Pipeline p50 11.6 ms of end-to-end p50 26.0 ms — the decomposition accounts for about 45% of the measured latency; the remaining 14.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-08T00:42:18Z.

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
| 1 | adapter | 1000 | 18.0 ms | 80.1 ms | 117.4 ms | 10.3 ms | 131.7 ms | 0 | 0 | 1.7 ms |
| 1 | adapter | 500 | 16.4 ms | 28.2 ms | 42.1 ms | 8.6 ms | 54.1 ms | 0 | 0 | 1.6 ms |
| 10 | adapter | 500 | 27.3 ms | 99.4 ms | 132.3 ms | 5.6 ms | 142.2 ms | 0 | 0 | 1.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.7 ms | 1.0 ms | 1.2 ms | 8.7% |
| reconstruct | 1000 | 1.9 ms | 2.4 ms | 3.0 ms | 21.8% |
| outbox_commit | 1000 | 5.0 ms | 8.7 ms | 13.2 ms | 50.7% |
| drain | 1000 | 0.3 ms | 2.2 ms | 5.9 ms | 7.1% |
| publish | 1000 | 0.5 ms | 1.0 ms | 1.3 ms | 6.3% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.3 ms | 5.4% |
| **pipeline** | 1000 | 9.0 ms | 14.0 ms | 21.6 ms | 100% |

Pipeline p50 9.0 ms of end-to-end p50 18.0 ms — the decomposition accounts for about 50% of the measured latency; the remaining 9.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 1.0 ms | 1.2 ms | 8.9% |
| reconstruct | 500 | 1.8 ms | 2.2 ms | 2.6 ms | 22.4% |
| outbox_commit | 500 | 4.7 ms | 8.5 ms | 14.5 ms | 53.1% |
| drain | 500 | 0.3 ms | 1.4 ms | 2.9 ms | 5.3% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.9 ms | 5.6% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 4.6% |
| **pipeline** | 500 | 8.6 ms | 12.7 ms | 18.2 ms | 100% |

Pipeline p50 8.6 ms of end-to-end p50 16.4 ms — the decomposition accounts for about 53% of the measured latency; the remaining 7.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 1.1 ms | 1.4 ms | 6.7% |
| reconstruct | 500 | 1.8 ms | 2.5 ms | 3.2 ms | 16.5% |
| outbox_commit | 500 | 7.0 ms | 13.5 ms | 15.6 ms | 55.8% |
| drain | 500 | 1.3 ms | 3.3 ms | 4.2 ms | 13.8% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 3.8% |
| store | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 3.3% |
| **pipeline** | 500 | 11.7 ms | 17.7 ms | 20.5 ms | 100% |

Pipeline p50 11.7 ms of end-to-end p50 27.3 ms — the decomposition accounts for about 43% of the measured latency; the remaining 15.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-08T00:44:46Z.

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
| 1 | adapter | 1000 | 17.0 ms | 77.1 ms | 114.4 ms | 7.8 ms | 127.5 ms | 0 | 0 | 1.9 ms |
| 1 | adapter | 500 | 16.0 ms | 90.8 ms | 118.3 ms | 5.7 ms | 130.8 ms | 0 | 0 | 1.8 ms |
| 10 | adapter | 500 | 25.0 ms | 31.9 ms | 119.1 ms | 13.1 ms | 136.3 ms | 0 | 0 | 1.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.7 ms | 1.0 ms | 1.2 ms | 8.9% |
| reconstruct | 1000 | 1.9 ms | 2.4 ms | 2.8 ms | 22.4% |
| outbox_commit | 1000 | 4.8 ms | 8.5 ms | 10.9 ms | 50.6% |
| drain | 1000 | 0.3 ms | 1.9 ms | 5.2 ms | 6.1% |
| publish | 1000 | 0.5 ms | 1.0 ms | 1.3 ms | 6.5% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.3 ms | 5.5% |
| **pipeline** | 1000 | 9.0 ms | 13.2 ms | 20.0 ms | 100% |

Pipeline p50 9.0 ms of end-to-end p50 17.0 ms — the decomposition accounts for about 53% of the measured latency; the remaining 8.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 0.9 ms | 1.2 ms | 9.2% |
| reconstruct | 500 | 1.8 ms | 2.3 ms | 2.7 ms | 23.2% |
| outbox_commit | 500 | 4.7 ms | 8.2 ms | 15.4 ms | 52.1% |
| drain | 500 | 0.3 ms | 1.4 ms | 2.9 ms | 5.2% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 5.6% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 4.7% |
| **pipeline** | 500 | 8.5 ms | 12.6 ms | 19.3 ms | 100% |

Pipeline p50 8.5 ms of end-to-end p50 16.0 ms — the decomposition accounts for about 53% of the measured latency; the remaining 7.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 1.0 ms | 1.3 ms | 6.8% |
| reconstruct | 500 | 1.8 ms | 2.4 ms | 3.0 ms | 17.2% |
| outbox_commit | 500 | 6.9 ms | 12.6 ms | 13.2 ms | 55.8% |
| drain | 500 | 1.3 ms | 3.0 ms | 3.3 ms | 13.2% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 3.7% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 3.3% |
| **pipeline** | 500 | 11.4 ms | 16.7 ms | 17.4 ms | 100% |

Pipeline p50 11.4 ms of end-to-end p50 25.0 ms — the decomposition accounts for about 45% of the measured latency; the remaining 13.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

