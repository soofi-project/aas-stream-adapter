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

## postgres-kafka-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T01:11:49Z.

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
| 1 | adapter | 1000 | 17.2 ms | 33.6 ms | 86.6 ms | 3.7 ms | 132.3 ms | 0 | 0 | 1.8 ms |
| 1 | adapter | 500 | 16.2 ms | 48.5 ms | 105.8 ms | 5.2 ms | 131.2 ms | 0 | 0 | 1.8 ms |
| 10 | adapter | 500 | 36.3 ms | 100.2 ms | 130.9 ms | 6.3 ms | 145.3 ms | 0 | 0 | 1.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.9 ms | 1.1 ms | 1.2 ms | 10.5% |
| reconstruct | 1000 | 1.9 ms | 2.4 ms | 2.7 ms | 22.2% |
| outbox_commit | 1000 | 4.7 ms | 8.7 ms | 17.8 ms | 48.9% |
| drain | 1000 | 0.3 ms | 1.9 ms | 5.5 ms | 6.3% |
| publish | 1000 | 0.6 ms | 1.0 ms | 1.4 ms | 6.6% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.4 ms | 5.6% |
| **pipeline** | 1000 | 9.1 ms | 14.5 ms | 22.7 ms | 100% |

Pipeline p50 9.1 ms of end-to-end p50 17.2 ms — the decomposition accounts for about 53% of the measured latency; the remaining 8.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.0 ms | 1.2 ms | 10.6% |
| reconstruct | 500 | 1.8 ms | 2.2 ms | 2.6 ms | 23.0% |
| outbox_commit | 500 | 4.5 ms | 8.8 ms | 15.5 ms | 49.9% |
| drain | 500 | 0.3 ms | 1.6 ms | 3.7 ms | 5.9% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.9 ms | 5.7% |
| store | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 4.9% |
| **pipeline** | 500 | 8.7 ms | 13.3 ms | 20.4 ms | 100% |

Pipeline p50 8.7 ms of end-to-end p50 16.2 ms — the decomposition accounts for about 54% of the measured latency; the remaining 7.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.2 ms | 6.5% |
| reconstruct | 500 | 1.8 ms | 2.2 ms | 2.7 ms | 13.7% |
| outbox_commit | 500 | 9.1 ms | 19.4 ms | 21.5 ms | 58.1% |
| drain | 500 | 1.8 ms | 4.6 ms | 5.4 ms | 16.0% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.7 ms | 3.1% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 2.6% |
| **pipeline** | 500 | 14.5 ms | 24.2 ms | 26.2 ms | 100% |

Pipeline p50 14.5 ms of end-to-end p50 36.3 ms — the decomposition accounts for about 40% of the measured latency; the remaining 21.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T01:14:12Z.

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
| 1 | adapter | 1000 | 18.6 ms | 57.0 ms | 115.2 ms | 10.1 ms | 132.7 ms | 0 | 0 | 1.7 ms |
| 1 | adapter | 500 | 15.6 ms | 84.8 ms | 120.2 ms | 7.4 ms | 132.2 ms | 0 | 0 | 1.7 ms |
| 10 | adapter | 500 | 28.7 ms | 42.1 ms | 54.6 ms | 6.7 ms | 62.6 ms | 0 | 0 | 1.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.9 ms | 1.1 ms | 1.3 ms | 10.3% |
| reconstruct | 1000 | 1.9 ms | 2.3 ms | 2.7 ms | 21.6% |
| outbox_commit | 1000 | 4.8 ms | 8.9 ms | 12.9 ms | 49.5% |
| drain | 1000 | 0.3 ms | 2.1 ms | 5.1 ms | 7.0% |
| publish | 1000 | 0.6 ms | 1.0 ms | 1.3 ms | 6.4% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.4 ms | 5.3% |
| **pipeline** | 1000 | 9.1 ms | 14.6 ms | 20.7 ms | 100% |

Pipeline p50 9.1 ms of end-to-end p50 18.6 ms — the decomposition accounts for about 49% of the measured latency; the remaining 9.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.3 ms | 11.8% |
| reconstruct | 500 | 1.9 ms | 2.4 ms | 2.6 ms | 25.4% |
| outbox_commit | 500 | 4.3 ms | 6.5 ms | 8.3 ms | 46.8% |
| drain | 500 | 0.3 ms | 0.4 ms | 1.5 ms | 4.0% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.9 ms | 6.6% |
| store | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 5.4% |
| **pipeline** | 500 | 8.3 ms | 11.2 ms | 13.0 ms | 100% |

Pipeline p50 8.3 ms of end-to-end p50 15.6 ms — the decomposition accounts for about 53% of the measured latency; the remaining 7.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.3 ms | 7.3% |
| reconstruct | 500 | 1.8 ms | 2.4 ms | 2.9 ms | 15.7% |
| outbox_commit | 500 | 7.4 ms | 17.7 ms | 22.2 ms | 56.8% |
| drain | 500 | 1.4 ms | 3.6 ms | 4.4 ms | 13.6% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 3.5% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 3.0% |
| **pipeline** | 500 | 12.5 ms | 22.0 ms | 26.4 ms | 100% |

Pipeline p50 12.5 ms of end-to-end p50 28.7 ms — the decomposition accounts for about 43% of the measured latency; the remaining 16.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T01:16:42Z.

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
| 1 | adapter | 1000 | 17.9 ms | 28.3 ms | 82.4 ms | 8.5 ms | 126.6 ms | 0 | 0 | 1.8 ms |
| 1 | adapter | 500 | 16.3 ms | 51.0 ms | 103.6 ms | 6.9 ms | 125.3 ms | 0 | 0 | 1.7 ms |
| 10 | adapter | 500 | 28.1 ms | 109.6 ms | 134.0 ms | 4.6 ms | 142.2 ms | 0 | 0 | 1.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.9 ms | 1.1 ms | 1.3 ms | 10.2% |
| reconstruct | 1000 | 1.9 ms | 2.4 ms | 2.7 ms | 21.7% |
| outbox_commit | 1000 | 4.9 ms | 8.9 ms | 12.4 ms | 49.7% |
| drain | 1000 | 0.3 ms | 1.9 ms | 4.2 ms | 6.7% |
| publish | 1000 | 0.6 ms | 1.0 ms | 1.3 ms | 6.3% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.2 ms | 5.4% |
| **pipeline** | 1000 | 9.3 ms | 14.0 ms | 20.3 ms | 100% |

Pipeline p50 9.3 ms of end-to-end p50 17.9 ms — the decomposition accounts for about 52% of the measured latency; the remaining 8.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.0 ms | 1.2 ms | 10.7% |
| reconstruct | 500 | 1.9 ms | 2.3 ms | 2.6 ms | 22.9% |
| outbox_commit | 500 | 4.5 ms | 10.1 ms | 19.5 ms | 49.5% |
| drain | 500 | 0.3 ms | 2.2 ms | 5.3 ms | 6.4% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.9 ms | 5.7% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 4.8% |
| **pipeline** | 500 | 8.6 ms | 15.7 ms | 25.7 ms | 100% |

Pipeline p50 8.6 ms of end-to-end p50 16.3 ms — the decomposition accounts for about 53% of the measured latency; the remaining 7.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.0 ms | 1.3 ms | 7.8% |
| reconstruct | 500 | 1.8 ms | 2.3 ms | 2.6 ms | 16.5% |
| outbox_commit | 500 | 6.9 ms | 13.5 ms | 16.3 ms | 55.1% |
| drain | 500 | 1.4 ms | 3.3 ms | 3.9 ms | 13.7% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 3.8% |
| store | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 3.2% |
| **pipeline** | 500 | 11.8 ms | 17.9 ms | 21.0 ms | 100% |

Pipeline p50 11.8 ms of end-to-end p50 28.1 ms — the decomposition accounts for about 42% of the measured latency; the remaining 16.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T01:19:11Z.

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
| 1 | adapter | 1000 | 19.0 ms | 96.2 ms | 122.7 ms | 8.0 ms | 137.9 ms | 0 | 0 | 1.8 ms |
| 1 | adapter | 500 | 17.5 ms | 98.4 ms | 126.1 ms | 3.9 ms | 133.0 ms | 0 | 0 | 1.8 ms |
| 10 | adapter | 500 | 28.8 ms | 100.4 ms | 129.6 ms | 10.4 ms | 139.3 ms | 0 | 0 | 1.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.9 ms | 1.1 ms | 1.3 ms | 10.3% |
| reconstruct | 1000 | 1.9 ms | 2.4 ms | 2.8 ms | 22.0% |
| outbox_commit | 1000 | 4.8 ms | 8.7 ms | 11.8 ms | 49.1% |
| drain | 1000 | 0.3 ms | 2.0 ms | 3.9 ms | 6.7% |
| publish | 1000 | 0.6 ms | 1.0 ms | 1.3 ms | 6.4% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.3 ms | 5.5% |
| **pipeline** | 1000 | 9.1 ms | 13.8 ms | 19.7 ms | 100% |

Pipeline p50 9.1 ms of end-to-end p50 19.0 ms — the decomposition accounts for about 48% of the measured latency; the remaining 9.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.0 ms | 1.2 ms | 10.6% |
| reconstruct | 500 | 1.8 ms | 2.2 ms | 2.4 ms | 22.5% |
| outbox_commit | 500 | 4.6 ms | 9.3 ms | 16.9 ms | 50.2% |
| drain | 500 | 0.3 ms | 1.6 ms | 3.9 ms | 6.3% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 5.7% |
| store | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 4.8% |
| **pipeline** | 500 | 8.8 ms | 13.7 ms | 21.8 ms | 100% |

Pipeline p50 8.8 ms of end-to-end p50 17.5 ms — the decomposition accounts for about 50% of the measured latency; the remaining 8.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.2 ms | 7.6% |
| reconstruct | 500 | 1.8 ms | 2.3 ms | 2.6 ms | 16.1% |
| outbox_commit | 500 | 7.1 ms | 14.2 ms | 16.1 ms | 55.6% |
| drain | 500 | 1.4 ms | 3.4 ms | 4.0 ms | 14.0% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.7 ms | 3.6% |
| store | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 3.1% |
| **pipeline** | 500 | 12.1 ms | 19.1 ms | 20.4 ms | 100% |

Pipeline p50 12.1 ms of end-to-end p50 28.8 ms — the decomposition accounts for about 42% of the measured latency; the remaining 16.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T01:21:40Z.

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
| 1 | adapter | 1000 | 17.5 ms | 58.7 ms | 111.9 ms | 10.1 ms | 129.5 ms | 0 | 0 | 1.9 ms |
| 1 | adapter | 500 | 15.6 ms | 42.8 ms | 106.9 ms | 7.1 ms | 125.0 ms | 0 | 0 | 1.9 ms |
| 10 | adapter | 500 | 28.2 ms | 41.7 ms | 45.4 ms | 7.3 ms | 50.0 ms | 0 | 0 | 1.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.9 ms | 1.1 ms | 1.2 ms | 10.5% |
| reconstruct | 1000 | 1.9 ms | 2.4 ms | 2.8 ms | 22.3% |
| outbox_commit | 1000 | 4.8 ms | 8.8 ms | 11.1 ms | 49.0% |
| drain | 1000 | 0.3 ms | 1.8 ms | 3.6 ms | 6.2% |
| publish | 1000 | 0.6 ms | 1.0 ms | 1.3 ms | 6.6% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.2 ms | 5.5% |
| **pipeline** | 1000 | 9.2 ms | 13.8 ms | 18.0 ms | 100% |

Pipeline p50 9.2 ms of end-to-end p50 17.5 ms — the decomposition accounts for about 52% of the measured latency; the remaining 8.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.0 ms | 1.3 ms | 11.2% |
| reconstruct | 500 | 1.9 ms | 2.2 ms | 2.7 ms | 24.2% |
| outbox_commit | 500 | 4.4 ms | 8.0 ms | 14.6 ms | 48.2% |
| drain | 500 | 0.3 ms | 1.5 ms | 3.4 ms | 5.2% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.9 ms | 6.1% |
| store | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 5.0% |
| **pipeline** | 500 | 8.6 ms | 12.9 ms | 19.2 ms | 100% |

Pipeline p50 8.6 ms of end-to-end p50 15.6 ms — the decomposition accounts for about 55% of the measured latency; the remaining 7.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.2 ms | 7.4% |
| reconstruct | 500 | 1.9 ms | 2.3 ms | 2.6 ms | 15.7% |
| outbox_commit | 500 | 7.3 ms | 16.5 ms | 19.6 ms | 55.8% |
| drain | 500 | 1.5 ms | 3.9 ms | 4.7 ms | 14.3% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 3.7% |
| store | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 3.1% |
| **pipeline** | 500 | 12.5 ms | 20.8 ms | 24.1 ms | 100% |

Pipeline p50 12.5 ms of end-to-end p50 28.2 ms — the decomposition accounts for about 44% of the measured latency; the remaining 15.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

