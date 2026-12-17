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

## postgres-kafka-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-16T21:29:28Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 14.6 ms | 29.7 ms | 81.9 ms | 4.8 ms | 128.6 ms | 0 | 0 | 1.8 ms |
| 1 | adapter | 500 | 12.1 ms | 88.4 ms | 115.5 ms | 0.5 ms | 126.2 ms | 0 | 0 | 2.0 ms |
| 2 | adapter | 500 | 16.6 ms | 107.1 ms | 123.6 ms | 5.9 ms | 126.5 ms | 0 | 0 | 1.7 ms |
| 5 | adapter | 500 | 15.6 ms | 33.4 ms | 103.8 ms | 6.1 ms | 123.7 ms | 0 | 0 | 1.7 ms |
| 10 | adapter | 500 | 15.3 ms | 36.9 ms | 108.0 ms | 7.4 ms | 125.8 ms | 0 | 0 | 1.8 ms |
| 20 | adapter | 500 | 14.6 ms | 19.1 ms | 21.1 ms | 4.7 ms | 27.0 ms | 0 | 0 | 1.6 ms |
| 50 | adapter | 500 | 14.3 ms | 77.2 ms | 114.6 ms | 0.6 ms | 127.8 ms | 0 | 0 | 1.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 1.0 ms | 2.2 ms | 2.7 ms | 14.8% |
| reconstruct | 1000 | 1.0 ms | 1.4 ms | 1.8 ms | 13.2% |
| outbox_commit | 1000 | 4.2 ms | 7.9 ms | 15.2 ms | 52.6% |
| drain | 1000 | 0.3 ms | 1.9 ms | 7.4 ms | 5.2% |
| publish | 1000 | 0.6 ms | 1.1 ms | 1.3 ms | 7.8% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.2 ms | 6.3% |
| **pipeline** | 1000 | 7.7 ms | 13.4 ms | 29.4 ms | 100% |

Pipeline p50 7.7 ms of end-to-end p50 14.6 ms — the decomposition accounts for about 53% of the measured latency; the remaining 6.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.0 ms | 1.1 ms | 13.2% |
| reconstruct | 500 | 1.0 ms | 1.2 ms | 1.5 ms | 14.6% |
| outbox_commit | 500 | 3.8 ms | 5.3 ms | 7.2 ms | 54.3% |
| drain | 500 | 0.3 ms | 0.3 ms | 0.4 ms | 4.2% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 7.6% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 6.1% |
| **pipeline** | 500 | 6.9 ms | 8.5 ms | 11.7 ms | 100% |

Pipeline p50 6.9 ms of end-to-end p50 12.1 ms — the decomposition accounts for about 57% of the measured latency; the remaining 5.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.3 ms | 11.6% |
| reconstruct | 500 | 0.9 ms | 1.3 ms | 1.5 ms | 12.5% |
| outbox_commit | 500 | 4.7 ms | 7.6 ms | 9.4 ms | 57.9% |
| drain | 500 | 0.3 ms | 1.5 ms | 1.9 ms | 7.3% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 6.0% |
| store | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 4.9% |
| **pipeline** | 500 | 7.9 ms | 11.1 ms | 13.2 ms | 100% |

Pipeline p50 7.9 ms of end-to-end p50 16.6 ms — the decomposition accounts for about 48% of the measured latency; the remaining 8.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.2 ms | 11.4% |
| reconstruct | 500 | 0.9 ms | 1.3 ms | 1.4 ms | 12.3% |
| outbox_commit | 500 | 4.8 ms | 8.0 ms | 9.4 ms | 59.3% |
| drain | 500 | 0.3 ms | 1.5 ms | 2.0 ms | 6.4% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 5.7% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 4.8% |
| **pipeline** | 500 | 7.9 ms | 11.3 ms | 12.7 ms | 100% |

Pipeline p50 7.9 ms of end-to-end p50 15.6 ms — the decomposition accounts for about 51% of the measured latency; the remaining 7.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.2 ms | 11.5% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.6 ms | 12.6% |
| outbox_commit | 500 | 4.8 ms | 7.5 ms | 8.5 ms | 59.0% |
| drain | 500 | 0.3 ms | 1.4 ms | 2.0 ms | 7.1% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 5.2% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 4.5% |
| **pipeline** | 500 | 7.8 ms | 10.9 ms | 12.6 ms | 100% |

Pipeline p50 7.8 ms of end-to-end p50 15.3 ms — the decomposition accounts for about 51% of the measured latency; the remaining 7.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.2 ms | 12.0% |
| reconstruct | 500 | 0.9 ms | 1.3 ms | 1.7 ms | 13.2% |
| outbox_commit | 500 | 4.6 ms | 7.4 ms | 8.5 ms | 59.2% |
| drain | 500 | 0.3 ms | 1.2 ms | 1.4 ms | 6.0% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 5.2% |
| store | 500 | 0.3 ms | 0.5 ms | 0.5 ms | 4.4% |
| **pipeline** | 500 | 7.5 ms | 10.5 ms | 11.7 ms | 100% |

Pipeline p50 7.5 ms of end-to-end p50 14.6 ms — the decomposition accounts for about 51% of the measured latency; the remaining 7.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.8 ms | 1.0 ms | 1.1 ms | 12.3% |
| reconstruct | 500 | 0.9 ms | 1.2 ms | 1.6 ms | 13.3% |
| outbox_commit | 500 | 4.4 ms | 7.0 ms | 8.1 ms | 58.7% |
| drain | 500 | 0.3 ms | 1.1 ms | 1.4 ms | 5.7% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 5.4% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 4.6% |
| **pipeline** | 500 | 7.2 ms | 10.0 ms | 11.2 ms | 100% |

Pipeline p50 7.2 ms of end-to-end p50 14.3 ms — the decomposition accounts for about 51% of the measured latency; the remaining 7.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 6; duplicate commit keys 0.

## postgres-kafka-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-16T21:39:18Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 15.2 ms | 33.8 ms | 83.2 ms | 5.1 ms | 127.9 ms | 0 | 0 | 1.8 ms |
| 1 | adapter | 500 | 12.0 ms | 20.2 ms | 106.5 ms | 5.2 ms | 124.5 ms | 0 | 0 | 2.0 ms |
| 2 | adapter | 500 | 15.0 ms | 19.8 ms | 29.8 ms | 8.7 ms | 42.0 ms | 0 | 0 | 1.7 ms |
| 5 | adapter | 500 | 15.3 ms | 50.9 ms | 111.7 ms | 0.0 ms | 125.8 ms | 0 | 0 | 1.6 ms |
| 10 | adapter | 500 | 14.9 ms | 21.2 ms | 39.9 ms | 4.1 ms | 53.8 ms | 0 | 0 | 1.7 ms |
| 20 | adapter | 500 | 15.1 ms | 18.8 ms | 20.6 ms | 6.1 ms | 23.5 ms | 0 | 0 | 1.7 ms |
| 50 | adapter | 500 | 14.0 ms | 18.7 ms | 21.5 ms | 0.0 ms | 27.7 ms | 0 | 0 | 1.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 1.0 ms | 2.2 ms | 2.8 ms | 15.1% |
| reconstruct | 1000 | 1.0 ms | 1.3 ms | 1.8 ms | 12.8% |
| outbox_commit | 1000 | 4.3 ms | 8.2 ms | 14.5 ms | 53.4% |
| drain | 1000 | 0.3 ms | 1.8 ms | 6.4 ms | 5.7% |
| publish | 1000 | 0.6 ms | 0.9 ms | 1.3 ms | 7.1% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.1 ms | 6.0% |
| **pipeline** | 1000 | 7.9 ms | 13.0 ms | 26.2 ms | 100% |

Pipeline p50 7.9 ms of end-to-end p50 15.2 ms — the decomposition accounts for about 52% of the measured latency; the remaining 7.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.0 ms | 1.2 ms | 12.8% |
| reconstruct | 500 | 1.0 ms | 1.2 ms | 1.4 ms | 14.3% |
| outbox_commit | 500 | 4.0 ms | 5.8 ms | 6.8 ms | 55.6% |
| drain | 500 | 0.3 ms | 0.3 ms | 0.6 ms | 4.1% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.7 ms | 7.2% |
| store | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 6.0% |
| **pipeline** | 500 | 7.0 ms | 9.1 ms | 9.8 ms | 100% |

Pipeline p50 7.0 ms of end-to-end p50 12.0 ms — the decomposition accounts for about 58% of the measured latency; the remaining 5.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.3 ms | 11.6% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.7 ms | 12.8% |
| outbox_commit | 500 | 4.6 ms | 7.3 ms | 8.3 ms | 56.6% |
| drain | 500 | 0.3 ms | 1.5 ms | 11.8 ms | 7.8% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 6.0% |
| store | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 5.1% |
| **pipeline** | 500 | 7.7 ms | 10.9 ms | 18.7 ms | 100% |

Pipeline p50 7.7 ms of end-to-end p50 15.0 ms — the decomposition accounts for about 51% of the measured latency; the remaining 7.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.0 ms | 1.1 ms | 11.4% |
| reconstruct | 500 | 0.9 ms | 1.2 ms | 1.4 ms | 12.3% |
| outbox_commit | 500 | 4.8 ms | 7.5 ms | 8.3 ms | 59.3% |
| drain | 500 | 0.3 ms | 1.4 ms | 1.6 ms | 7.0% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 5.4% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 4.6% |
| **pipeline** | 500 | 7.9 ms | 10.7 ms | 11.7 ms | 100% |

Pipeline p50 7.9 ms of end-to-end p50 15.3 ms — the decomposition accounts for about 51% of the measured latency; the remaining 7.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.3 ms | 11.4% |
| reconstruct | 500 | 0.9 ms | 1.3 ms | 1.7 ms | 12.5% |
| outbox_commit | 500 | 4.6 ms | 7.2 ms | 8.1 ms | 56.6% |
| drain | 500 | 0.3 ms | 1.6 ms | 28.2 ms | 9.3% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.9 ms | 5.5% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 4.7% |
| **pipeline** | 500 | 7.8 ms | 11.5 ms | 34.1 ms | 100% |

Pipeline p50 7.8 ms of end-to-end p50 14.9 ms — the decomposition accounts for about 52% of the measured latency; the remaining 7.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.4 ms | 11.7% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.8 ms | 13.0% |
| outbox_commit | 500 | 4.7 ms | 7.4 ms | 8.0 ms | 59.3% |
| drain | 500 | 0.3 ms | 1.3 ms | 1.4 ms | 6.6% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 5.2% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 4.2% |
| **pipeline** | 500 | 7.7 ms | 10.5 ms | 11.2 ms | 100% |

Pipeline p50 7.7 ms of end-to-end p50 15.1 ms — the decomposition accounts for about 51% of the measured latency; the remaining 7.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.8 ms | 1.0 ms | 1.2 ms | 12.2% |
| reconstruct | 500 | 0.9 ms | 1.2 ms | 1.5 ms | 13.3% |
| outbox_commit | 500 | 4.5 ms | 7.2 ms | 8.8 ms | 59.3% |
| drain | 500 | 0.3 ms | 1.2 ms | 1.4 ms | 5.9% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 5.1% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 4.2% |
| **pipeline** | 500 | 7.2 ms | 10.3 ms | 12.2 ms | 100% |

Pipeline p50 7.2 ms of end-to-end p50 14.0 ms — the decomposition accounts for about 52% of the measured latency; the remaining 6.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 6; duplicate commit keys 0.

## postgres-kafka-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-16T21:49:00Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 14.8 ms | 67.4 ms | 111.7 ms | 3.9 ms | 133.9 ms | 0 | 0 | 2.0 ms |
| 1 | adapter | 500 | 11.7 ms | 16.3 ms | 18.5 ms | 6.6 ms | 23.0 ms | 0 | 0 | 2.1 ms |
| 2 | adapter | 500 | 15.1 ms | 20.0 ms | 21.9 ms | 5.7 ms | 22.9 ms | 0 | 0 | 1.9 ms |
| 5 | adapter | 500 | 15.0 ms | 40.4 ms | 107.4 ms | 6.1 ms | 124.2 ms | 0 | 0 | 1.7 ms |
| 10 | adapter | 500 | 14.4 ms | 18.6 ms | 19.8 ms | 3.9 ms | 22.4 ms | 0 | 0 | 1.8 ms |
| 20 | adapter | 500 | 14.9 ms | 19.6 ms | 21.6 ms | 3.5 ms | 22.7 ms | 0 | 0 | 1.6 ms |
| 50 | adapter | 500 | 13.9 ms | 19.0 ms | 23.9 ms | 2.3 ms | 27.8 ms | 0 | 0 | 1.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 1.0 ms | 2.1 ms | 2.8 ms | 14.8% |
| reconstruct | 1000 | 1.0 ms | 1.3 ms | 1.5 ms | 13.0% |
| outbox_commit | 1000 | 4.2 ms | 8.2 ms | 14.5 ms | 53.1% |
| drain | 1000 | 0.3 ms | 1.8 ms | 7.4 ms | 5.5% |
| publish | 1000 | 0.6 ms | 0.9 ms | 1.2 ms | 7.4% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.2 ms | 6.2% |
| **pipeline** | 1000 | 7.6 ms | 13.1 ms | 29.2 ms | 100% |

Pipeline p50 7.6 ms of end-to-end p50 14.8 ms — the decomposition accounts for about 52% of the measured latency; the remaining 7.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.2 ms | 13.2% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.4 ms | 14.8% |
| outbox_commit | 500 | 3.9 ms | 6.2 ms | 7.0 ms | 54.2% |
| drain | 500 | 0.3 ms | 0.3 ms | 0.6 ms | 4.2% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 7.4% |
| store | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 6.2% |
| **pipeline** | 500 | 7.0 ms | 9.4 ms | 10.5 ms | 100% |

Pipeline p50 7.0 ms of end-to-end p50 11.7 ms — the decomposition accounts for about 59% of the measured latency; the remaining 4.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.1 ms | 11.5% |
| reconstruct | 500 | 0.9 ms | 1.3 ms | 1.7 ms | 12.6% |
| outbox_commit | 500 | 4.7 ms | 7.9 ms | 9.1 ms | 58.6% |
| drain | 500 | 0.3 ms | 1.4 ms | 1.6 ms | 6.5% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.7 ms | 5.8% |
| store | 500 | 0.4 ms | 0.6 ms | 0.6 ms | 4.9% |
| **pipeline** | 500 | 7.9 ms | 11.1 ms | 12.2 ms | 100% |

Pipeline p50 7.9 ms of end-to-end p50 15.1 ms — the decomposition accounts for about 52% of the measured latency; the remaining 7.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.4 ms | 11.8% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.5 ms | 12.9% |
| outbox_commit | 500 | 4.5 ms | 7.3 ms | 8.1 ms | 57.8% |
| drain | 500 | 0.3 ms | 1.5 ms | 1.9 ms | 6.8% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 5.8% |
| store | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 4.9% |
| **pipeline** | 500 | 7.7 ms | 10.5 ms | 11.6 ms | 100% |

Pipeline p50 7.7 ms of end-to-end p50 15.0 ms — the decomposition accounts for about 51% of the measured latency; the remaining 7.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.2 ms | 12.0% |
| reconstruct | 500 | 0.9 ms | 1.3 ms | 1.7 ms | 13.3% |
| outbox_commit | 500 | 4.4 ms | 7.1 ms | 8.1 ms | 58.0% |
| drain | 500 | 0.3 ms | 1.3 ms | 1.5 ms | 6.4% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 5.6% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 4.7% |
| **pipeline** | 500 | 7.4 ms | 10.2 ms | 11.2 ms | 100% |

Pipeline p50 7.4 ms of end-to-end p50 14.4 ms — the decomposition accounts for about 52% of the measured latency; the remaining 7.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.8 ms | 1.0 ms | 1.2 ms | 11.5% |
| reconstruct | 500 | 0.9 ms | 1.2 ms | 1.4 ms | 12.5% |
| outbox_commit | 500 | 4.7 ms | 7.7 ms | 9.0 ms | 60.7% |
| drain | 500 | 0.3 ms | 1.2 ms | 1.5 ms | 6.3% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 4.9% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 4.1% |
| **pipeline** | 500 | 7.7 ms | 10.7 ms | 12.2 ms | 100% |

Pipeline p50 7.7 ms of end-to-end p50 14.9 ms — the decomposition accounts for about 52% of the measured latency; the remaining 7.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.3 ms | 12.2% |
| reconstruct | 500 | 0.9 ms | 1.3 ms | 1.7 ms | 13.3% |
| outbox_commit | 500 | 4.4 ms | 7.3 ms | 8.7 ms | 59.1% |
| drain | 500 | 0.3 ms | 1.2 ms | 1.7 ms | 5.9% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 5.1% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 4.3% |
| **pipeline** | 500 | 7.3 ms | 10.4 ms | 12.3 ms | 100% |

Pipeline p50 7.3 ms of end-to-end p50 13.9 ms — the decomposition accounts for about 52% of the measured latency; the remaining 6.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 6; duplicate commit keys 0.

## postgres-kafka-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-16T21:58:44Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 14.6 ms | 40.5 ms | 90.6 ms | 3.4 ms | 132.9 ms | 0 | 0 | 1.9 ms |
| 1 | adapter | 500 | 11.8 ms | 16.1 ms | 17.7 ms | 4.6 ms | 22.9 ms | 0 | 0 | 2.0 ms |
| 2 | adapter | 500 | 15.4 ms | 18.7 ms | 22.3 ms | 6.0 ms | 27.7 ms | 0 | 0 | 1.5 ms |
| 5 | adapter | 500 | 15.0 ms | 19.9 ms | 24.1 ms | 7.2 ms | 33.5 ms | 0 | 0 | 1.6 ms |
| 10 | adapter | 500 | 15.6 ms | 19.9 ms | 26.4 ms | 9.1 ms | 35.0 ms | 0 | 0 | 1.6 ms |
| 20 | adapter | 500 | 15.3 ms | 22.6 ms | 36.1 ms | 6.7 ms | 50.4 ms | 0 | 0 | 1.7 ms |
| 50 | adapter | 500 | 14.0 ms | 19.1 ms | 41.5 ms | 3.6 ms | 47.4 ms | 0 | 0 | 1.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 1.0 ms | 2.3 ms | 3.1 ms | 15.0% |
| reconstruct | 1000 | 1.0 ms | 1.3 ms | 1.7 ms | 12.6% |
| outbox_commit | 1000 | 4.2 ms | 8.5 ms | 14.3 ms | 53.4% |
| drain | 1000 | 0.3 ms | 1.9 ms | 9.5 ms | 5.7% |
| publish | 1000 | 0.6 ms | 0.9 ms | 1.2 ms | 7.2% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.1 ms | 6.1% |
| **pipeline** | 1000 | 7.7 ms | 13.3 ms | 31.3 ms | 100% |

Pipeline p50 7.7 ms of end-to-end p50 14.6 ms — the decomposition accounts for about 53% of the measured latency; the remaining 6.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.0 ms | 1.1 ms | 13.0% |
| reconstruct | 500 | 0.9 ms | 1.2 ms | 1.4 ms | 14.4% |
| outbox_commit | 500 | 3.9 ms | 6.0 ms | 7.0 ms | 55.5% |
| drain | 500 | 0.3 ms | 0.3 ms | 0.5 ms | 4.0% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 7.1% |
| store | 500 | 0.4 ms | 0.5 ms | 0.8 ms | 5.9% |
| **pipeline** | 500 | 6.9 ms | 9.1 ms | 10.7 ms | 100% |

Pipeline p50 6.9 ms of end-to-end p50 11.8 ms — the decomposition accounts for about 58% of the measured latency; the remaining 4.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.3 ms | 11.6% |
| reconstruct | 500 | 0.9 ms | 1.3 ms | 1.5 ms | 12.6% |
| outbox_commit | 500 | 4.7 ms | 7.2 ms | 7.9 ms | 57.8% |
| drain | 500 | 0.3 ms | 1.5 ms | 1.7 ms | 7.0% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.9 ms | 6.0% |
| store | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 5.0% |
| **pipeline** | 500 | 7.8 ms | 10.5 ms | 11.4 ms | 100% |

Pipeline p50 7.8 ms of end-to-end p50 15.4 ms — the decomposition accounts for about 51% of the measured latency; the remaining 7.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.3 ms | 11.4% |
| reconstruct | 500 | 0.9 ms | 1.2 ms | 1.8 ms | 12.3% |
| outbox_commit | 500 | 4.8 ms | 7.6 ms | 9.1 ms | 59.7% |
| drain | 500 | 0.3 ms | 1.3 ms | 1.8 ms | 6.8% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 5.4% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 4.5% |
| **pipeline** | 500 | 7.8 ms | 10.8 ms | 12.3 ms | 100% |

Pipeline p50 7.8 ms of end-to-end p50 15.0 ms — the decomposition accounts for about 52% of the measured latency; the remaining 7.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.3 ms | 11.4% |
| reconstruct | 500 | 1.0 ms | 1.4 ms | 1.7 ms | 12.6% |
| outbox_commit | 500 | 4.8 ms | 7.7 ms | 9.1 ms | 58.6% |
| drain | 500 | 0.3 ms | 1.4 ms | 2.3 ms | 7.3% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 5.5% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 4.8% |
| **pipeline** | 500 | 8.1 ms | 11.2 ms | 15.8 ms | 100% |

Pipeline p50 8.1 ms of end-to-end p50 15.6 ms — the decomposition accounts for about 52% of the measured latency; the remaining 7.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.4 ms | 11.4% |
| reconstruct | 500 | 0.9 ms | 1.4 ms | 1.7 ms | 12.6% |
| outbox_commit | 500 | 4.8 ms | 7.6 ms | 10.7 ms | 58.0% |
| drain | 500 | 0.3 ms | 1.5 ms | 21.2 ms | 8.5% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 5.2% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 4.3% |
| **pipeline** | 500 | 7.9 ms | 12.6 ms | 30.2 ms | 100% |

Pipeline p50 7.9 ms of end-to-end p50 15.3 ms — the decomposition accounts for about 52% of the measured latency; the remaining 7.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.3 ms | 12.3% |
| reconstruct | 500 | 0.9 ms | 1.2 ms | 1.5 ms | 13.3% |
| outbox_commit | 500 | 4.5 ms | 7.7 ms | 21.2 ms | 59.2% |
| drain | 500 | 0.3 ms | 1.1 ms | 1.5 ms | 5.4% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 5.4% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 4.5% |
| **pipeline** | 500 | 7.3 ms | 10.7 ms | 24.3 ms | 100% |

Pipeline p50 7.3 ms of end-to-end p50 14.0 ms — the decomposition accounts for about 52% of the measured latency; the remaining 6.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 6; duplicate commit keys 0.

## postgres-kafka-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-16T22:08:34Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 13.1 ms | 22.5 ms | 64.1 ms | 4.4 ms | 82.0 ms | 0 | 0 | 2.0 ms |
| 1 | adapter | 500 | 12.1 ms | 75.8 ms | 117.7 ms | 3.8 ms | 129.1 ms | 0 | 0 | 1.8 ms |
| 2 | adapter | 500 | 15.1 ms | 45.2 ms | 112.3 ms | 6.6 ms | 130.2 ms | 0 | 0 | 1.9 ms |
| 5 | adapter | 500 | 15.7 ms | 82.3 ms | 114.8 ms | 6.1 ms | 124.4 ms | 0 | 0 | 1.5 ms |
| 10 | adapter | 500 | 15.0 ms | 21.3 ms | 33.9 ms | 6.4 ms | 132.0 ms | 0 | 0 | 1.7 ms |
| 20 | adapter | 500 | 14.5 ms | 20.6 ms | 29.0 ms | 4.1 ms | 37.2 ms | 0 | 0 | 1.6 ms |
| 50 | adapter | 500 | 13.9 ms | 43.3 ms | 108.8 ms | 1.1 ms | 123.8 ms | 0 | 0 | 2.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 1.0 ms | 2.2 ms | 2.9 ms | 15.0% |
| reconstruct | 1000 | 1.0 ms | 1.3 ms | 1.7 ms | 13.2% |
| outbox_commit | 1000 | 4.1 ms | 8.1 ms | 14.6 ms | 52.5% |
| drain | 1000 | 0.3 ms | 1.9 ms | 7.5 ms | 5.5% |
| publish | 1000 | 0.6 ms | 1.0 ms | 1.3 ms | 7.6% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.2 ms | 6.3% |
| **pipeline** | 1000 | 7.5 ms | 13.0 ms | 30.2 ms | 100% |

Pipeline p50 7.5 ms of end-to-end p50 13.1 ms — the decomposition accounts for about 57% of the measured latency; the remaining 5.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.3 ms | 13.6% |
| reconstruct | 500 | 1.0 ms | 1.2 ms | 1.5 ms | 15.1% |
| outbox_commit | 500 | 3.8 ms | 5.6 ms | 6.6 ms | 52.9% |
| drain | 500 | 0.3 ms | 0.4 ms | 0.4 ms | 4.3% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.9 ms | 7.9% |
| store | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 6.2% |
| **pipeline** | 500 | 7.0 ms | 9.2 ms | 10.2 ms | 100% |

Pipeline p50 7.0 ms of end-to-end p50 12.1 ms — the decomposition accounts for about 58% of the measured latency; the remaining 5.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.2 ms | 11.7% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.7 ms | 13.0% |
| outbox_commit | 500 | 4.5 ms | 7.3 ms | 8.0 ms | 57.7% |
| drain | 500 | 0.3 ms | 1.4 ms | 1.6 ms | 6.6% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 6.0% |
| store | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 5.0% |
| **pipeline** | 500 | 7.7 ms | 10.5 ms | 11.6 ms | 100% |

Pipeline p50 7.7 ms of end-to-end p50 15.1 ms — the decomposition accounts for about 51% of the measured latency; the remaining 7.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.2 ms | 11.8% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.5 ms | 13.0% |
| outbox_commit | 500 | 4.5 ms | 7.3 ms | 8.2 ms | 57.7% |
| drain | 500 | 0.3 ms | 1.4 ms | 1.7 ms | 6.7% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 5.9% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 4.9% |
| **pipeline** | 500 | 7.6 ms | 10.5 ms | 11.8 ms | 100% |

Pipeline p50 7.6 ms of end-to-end p50 15.7 ms — the decomposition accounts for about 49% of the measured latency; the remaining 8.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.2 ms | 11.6% |
| reconstruct | 500 | 0.9 ms | 1.3 ms | 1.8 ms | 12.6% |
| outbox_commit | 500 | 4.7 ms | 7.7 ms | 14.7 ms | 59.1% |
| drain | 500 | 0.3 ms | 1.4 ms | 2.7 ms | 7.1% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 5.3% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 4.4% |
| **pipeline** | 500 | 7.7 ms | 10.9 ms | 18.9 ms | 100% |

Pipeline p50 7.7 ms of end-to-end p50 15.0 ms — the decomposition accounts for about 51% of the measured latency; the remaining 7.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.0 ms | 1.2 ms | 11.8% |
| reconstruct | 500 | 0.9 ms | 1.3 ms | 1.7 ms | 12.9% |
| outbox_commit | 500 | 4.5 ms | 7.5 ms | 9.6 ms | 58.7% |
| drain | 500 | 0.3 ms | 1.4 ms | 9.4 ms | 7.5% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.6 ms | 5.0% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 4.1% |
| **pipeline** | 500 | 7.5 ms | 10.8 ms | 16.6 ms | 100% |

Pipeline p50 7.5 ms of end-to-end p50 14.5 ms — the decomposition accounts for about 52% of the measured latency; the remaining 7.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.8 ms | 1.0 ms | 1.1 ms | 11.9% |
| reconstruct | 500 | 0.9 ms | 1.2 ms | 1.4 ms | 12.9% |
| outbox_commit | 500 | 4.6 ms | 9.5 ms | 21.5 ms | 60.3% |
| drain | 500 | 0.3 ms | 1.2 ms | 3.1 ms | 5.6% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.8 ms | 5.0% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 4.3% |
| **pipeline** | 500 | 7.3 ms | 14.0 ms | 24.4 ms | 100% |

Pipeline p50 7.3 ms of end-to-end p50 13.9 ms — the decomposition accounts for about 53% of the measured latency; the remaining 6.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 6; duplicate commit keys 0.

