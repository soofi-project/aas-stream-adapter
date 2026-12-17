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

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T00:39:44Z.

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
| 1 | adapter | 1000 | 13.3 ms | 57.0 ms | 111.3 ms | 4.9 ms | 129.5 ms | 0 | 0 | 2.1 ms |
| 1 | adapter | 500 | 12.5 ms | 27.0 ms | 104.0 ms | 3.9 ms | 124.5 ms | 0 | 0 | 1.9 ms |
| 10 | adapter | 500 | 16.3 ms | 91.5 ms | 121.6 ms | 6.8 ms | 129.9 ms | 0 | 0 | 1.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.9 ms | 1.1 ms | 1.3 ms | 12.3% |
| reconstruct | 1000 | 1.1 ms | 1.5 ms | 1.8 ms | 15.5% |
| outbox_commit | 1000 | 4.1 ms | 6.7 ms | 7.5 ms | 53.7% |
| drain | 1000 | 0.3 ms | 0.4 ms | 1.5 ms | 4.1% |
| publish | 1000 | 0.5 ms | 1.1 ms | 1.4 ms | 8.0% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.3 ms | 6.5% |
| **pipeline** | 1000 | 7.5 ms | 10.7 ms | 11.8 ms | 100% |

Pipeline p50 7.5 ms of end-to-end p50 13.3 ms — the decomposition accounts for about 56% of the measured latency; the remaining 5.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.0 ms | 1.2 ms | 12.4% |
| reconstruct | 500 | 1.1 ms | 1.4 ms | 1.9 ms | 15.8% |
| outbox_commit | 500 | 4.0 ms | 6.2 ms | 6.7 ms | 55.9% |
| drain | 500 | 0.2 ms | 0.3 ms | 0.6 ms | 3.8% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 6.7% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 5.5% |
| **pipeline** | 500 | 7.0 ms | 9.5 ms | 10.1 ms | 100% |

Pipeline p50 7.0 ms of end-to-end p50 12.5 ms — the decomposition accounts for about 56% of the measured latency; the remaining 5.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.0 ms | 1.2 ms | 11.2% |
| reconstruct | 500 | 1.1 ms | 1.4 ms | 1.6 ms | 13.8% |
| outbox_commit | 500 | 4.7 ms | 7.6 ms | 8.5 ms | 57.4% |
| drain | 500 | 0.3 ms | 1.4 ms | 1.8 ms | 7.2% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 5.7% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 4.6% |
| **pipeline** | 500 | 8.0 ms | 10.9 ms | 11.8 ms | 100% |

Pipeline p50 8.0 ms of end-to-end p50 16.3 ms — the decomposition accounts for about 49% of the measured latency; the remaining 8.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-50k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T00:41:38Z.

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
| 1 | adapter | 1000 | 12.6 ms | 24.3 ms | 101.5 ms | 6.2 ms | 126.3 ms | 0 | 0 | 2.0 ms |
| 1 | adapter | 500 | 12.1 ms | 29.7 ms | 111.0 ms | 2.9 ms | 135.9 ms | 0 | 0 | 1.9 ms |
| 10 | adapter | 500 | 15.8 ms | 88.7 ms | 119.6 ms | 7.9 ms | 126.9 ms | 0 | 0 | 1.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.9 ms | 1.1 ms | 1.3 ms | 12.6% |
| reconstruct | 1000 | 1.1 ms | 1.5 ms | 1.9 ms | 15.9% |
| outbox_commit | 1000 | 4.0 ms | 6.3 ms | 7.3 ms | 52.3% |
| drain | 1000 | 0.3 ms | 0.4 ms | 1.6 ms | 4.3% |
| publish | 1000 | 0.6 ms | 1.0 ms | 1.3 ms | 8.2% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.4 ms | 6.8% |
| **pipeline** | 1000 | 7.3 ms | 10.4 ms | 12.1 ms | 100% |

Pipeline p50 7.3 ms of end-to-end p50 12.6 ms — the decomposition accounts for about 57% of the measured latency; the remaining 5.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.0 ms | 1.2 ms | 13.2% |
| reconstruct | 500 | 1.1 ms | 1.3 ms | 1.7 ms | 16.5% |
| outbox_commit | 500 | 3.8 ms | 6.0 ms | 6.5 ms | 53.8% |
| drain | 500 | 0.3 ms | 0.3 ms | 0.4 ms | 3.9% |
| publish | 500 | 0.5 ms | 0.6 ms | 0.7 ms | 7.0% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 5.7% |
| **pipeline** | 500 | 6.9 ms | 9.2 ms | 9.9 ms | 100% |

Pipeline p50 6.9 ms of end-to-end p50 12.1 ms — the decomposition accounts for about 57% of the measured latency; the remaining 5.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.0 ms | 1.2 ms | 11.5% |
| reconstruct | 500 | 1.1 ms | 1.4 ms | 1.6 ms | 14.1% |
| outbox_commit | 500 | 4.5 ms | 7.4 ms | 8.3 ms | 56.7% |
| drain | 500 | 0.3 ms | 1.5 ms | 1.8 ms | 7.2% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 5.7% |
| store | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 4.8% |
| **pipeline** | 500 | 7.7 ms | 10.9 ms | 11.6 ms | 100% |

Pipeline p50 7.7 ms of end-to-end p50 15.8 ms — the decomposition accounts for about 49% of the measured latency; the remaining 8.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-50k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T00:43:37Z.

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
| 1 | adapter | 1000 | 12.6 ms | 17.9 ms | 25.7 ms | 3.3 ms | 39.4 ms | 0 | 0 | 1.8 ms |
| 1 | adapter | 500 | 12.4 ms | 74.6 ms | 113.8 ms | 4.9 ms | 125.0 ms | 0 | 0 | 2.0 ms |
| 10 | adapter | 500 | 15.9 ms | 86.3 ms | 119.8 ms | 7.2 ms | 129.0 ms | 0 | 0 | 1.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.9 ms | 1.1 ms | 1.2 ms | 12.6% |
| reconstruct | 1000 | 1.1 ms | 1.5 ms | 2.0 ms | 16.1% |
| outbox_commit | 1000 | 3.9 ms | 6.3 ms | 7.6 ms | 52.2% |
| drain | 1000 | 0.3 ms | 0.3 ms | 1.6 ms | 4.1% |
| publish | 1000 | 0.6 ms | 1.0 ms | 1.2 ms | 8.1% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.4 ms | 6.9% |
| **pipeline** | 1000 | 7.2 ms | 10.3 ms | 12.4 ms | 100% |

Pipeline p50 7.2 ms of end-to-end p50 12.6 ms — the decomposition accounts for about 57% of the measured latency; the remaining 5.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.2 ms | 13.0% |
| reconstruct | 500 | 1.1 ms | 1.4 ms | 1.6 ms | 16.2% |
| outbox_commit | 500 | 3.9 ms | 6.2 ms | 6.8 ms | 53.4% |
| drain | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 4.0% |
| publish | 500 | 0.5 ms | 0.7 ms | 1.0 ms | 7.5% |
| store | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 5.9% |
| **pipeline** | 500 | 7.0 ms | 9.5 ms | 10.1 ms | 100% |

Pipeline p50 7.0 ms of end-to-end p50 12.4 ms — the decomposition accounts for about 56% of the measured latency; the remaining 5.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.2 ms | 11.5% |
| reconstruct | 500 | 1.1 ms | 1.4 ms | 1.7 ms | 14.3% |
| outbox_commit | 500 | 4.6 ms | 7.6 ms | 8.5 ms | 56.6% |
| drain | 500 | 0.3 ms | 1.4 ms | 1.8 ms | 6.8% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 5.8% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 5.0% |
| **pipeline** | 500 | 7.8 ms | 11.0 ms | 12.1 ms | 100% |

Pipeline p50 7.8 ms of end-to-end p50 15.9 ms — the decomposition accounts for about 49% of the measured latency; the remaining 8.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-50k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T00:45:31Z.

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
| 1 | adapter | 1000 | 13.5 ms | 20.1 ms | 84.1 ms | 0.5 ms | 128.2 ms | 0 | 0 | 1.9 ms |
| 1 | adapter | 500 | 12.2 ms | 16.2 ms | 17.5 ms | 5.0 ms | 18.8 ms | 0 | 0 | 1.9 ms |
| 10 | adapter | 500 | 16.0 ms | 83.3 ms | 116.6 ms | 6.6 ms | 125.9 ms | 0 | 0 | 1.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.9 ms | 1.1 ms | 1.4 ms | 12.1% |
| reconstruct | 1000 | 1.1 ms | 1.5 ms | 1.9 ms | 15.2% |
| outbox_commit | 1000 | 4.1 ms | 6.5 ms | 7.6 ms | 54.3% |
| drain | 1000 | 0.3 ms | 0.3 ms | 2.0 ms | 4.2% |
| publish | 1000 | 0.6 ms | 1.0 ms | 1.4 ms | 7.8% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.4 ms | 6.5% |
| **pipeline** | 1000 | 7.5 ms | 10.5 ms | 12.4 ms | 100% |

Pipeline p50 7.5 ms of end-to-end p50 13.5 ms — the decomposition accounts for about 55% of the measured latency; the remaining 6.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.0 ms | 1.2 ms | 12.6% |
| reconstruct | 500 | 1.1 ms | 1.4 ms | 1.7 ms | 15.9% |
| outbox_commit | 500 | 3.9 ms | 6.1 ms | 6.6 ms | 55.4% |
| drain | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 3.8% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 6.8% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 5.6% |
| **pipeline** | 500 | 7.0 ms | 9.3 ms | 10.2 ms | 100% |

Pipeline p50 7.0 ms of end-to-end p50 12.2 ms — the decomposition accounts for about 57% of the measured latency; the remaining 5.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.0 ms | 1.2 ms | 11.3% |
| reconstruct | 500 | 1.1 ms | 1.4 ms | 1.6 ms | 14.2% |
| outbox_commit | 500 | 4.6 ms | 7.6 ms | 8.4 ms | 57.1% |
| drain | 500 | 0.3 ms | 1.4 ms | 1.8 ms | 7.1% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 5.7% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 4.7% |
| **pipeline** | 500 | 7.9 ms | 11.1 ms | 12.2 ms | 100% |

Pipeline p50 7.9 ms of end-to-end p50 16.0 ms — the decomposition accounts for about 49% of the measured latency; the remaining 8.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-50k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T00:47:25Z.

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
| 1 | adapter | 1000 | 14.4 ms | 58.4 ms | 111.5 ms | 4.3 ms | 129.8 ms | 0 | 0 | 1.9 ms |
| 1 | adapter | 500 | 12.1 ms | 20.7 ms | 105.7 ms | 6.9 ms | 127.6 ms | 0 | 0 | 2.1 ms |
| 10 | adapter | 500 | 15.7 ms | 21.2 ms | 24.2 ms | 4.1 ms | 128.0 ms | 0 | 0 | 1.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.9 ms | 1.1 ms | 1.3 ms | 12.2% |
| reconstruct | 1000 | 1.1 ms | 1.5 ms | 1.9 ms | 15.2% |
| outbox_commit | 1000 | 4.2 ms | 6.7 ms | 7.6 ms | 54.7% |
| drain | 1000 | 0.3 ms | 0.4 ms | 1.7 ms | 4.1% |
| publish | 1000 | 0.5 ms | 1.0 ms | 1.4 ms | 7.6% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.2 ms | 6.3% |
| **pipeline** | 1000 | 7.5 ms | 10.7 ms | 12.2 ms | 100% |

Pipeline p50 7.5 ms of end-to-end p50 14.4 ms — the decomposition accounts for about 52% of the measured latency; the remaining 6.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.0 ms | 1.2 ms | 13.0% |
| reconstruct | 500 | 1.1 ms | 1.4 ms | 1.9 ms | 16.4% |
| outbox_commit | 500 | 3.9 ms | 5.8 ms | 6.7 ms | 53.9% |
| drain | 500 | 0.3 ms | 0.3 ms | 0.4 ms | 4.0% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 7.0% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 5.7% |
| **pipeline** | 500 | 7.0 ms | 9.2 ms | 10.4 ms | 100% |

Pipeline p50 7.0 ms of end-to-end p50 12.1 ms — the decomposition accounts for about 58% of the measured latency; the remaining 5.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.2 ms | 11.4% |
| reconstruct | 500 | 1.1 ms | 1.4 ms | 1.6 ms | 13.9% |
| outbox_commit | 500 | 4.7 ms | 8.0 ms | 9.7 ms | 56.8% |
| drain | 500 | 0.3 ms | 1.5 ms | 2.0 ms | 7.1% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 5.9% |
| store | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 4.9% |
| **pipeline** | 500 | 8.0 ms | 11.4 ms | 13.3 ms | 100% |

Pipeline p50 8.0 ms of end-to-end p50 15.7 ms — the decomposition accounts for about 51% of the measured latency; the remaining 7.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

