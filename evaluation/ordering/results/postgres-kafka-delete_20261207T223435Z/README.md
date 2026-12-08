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

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-07T22:34:35Z.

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
| 1 | adapter | 1000 | 14.2 ms | 23.3 ms | 82.6 ms | 4.5 ms | 127.1 ms | 0 | 0 | 2.0 ms |
| 1 | adapter | 500 | 11.0 ms | 13.9 ms | 15.8 ms | 4.9 ms | 20.0 ms | 0 | 0 | 2.1 ms |
| 2 | adapter | 500 | 15.7 ms | 84.9 ms | 117.1 ms | 5.2 ms | 126.3 ms | 0 | 0 | 1.8 ms |
| 5 | adapter | 500 | 15.2 ms | 80.3 ms | 115.5 ms | 7.3 ms | 125.1 ms | 0 | 0 | 1.8 ms |
| 10 | adapter | 500 | 14.6 ms | 19.7 ms | 40.8 ms | 5.0 ms | 55.9 ms | 0 | 0 | 1.8 ms |
| 20 | adapter | 500 | 13.7 ms | 18.5 ms | 20.8 ms | 3.6 ms | 28.0 ms | 0 | 0 | 1.8 ms |
| 50 | adapter | 500 | 13.3 ms | 18.3 ms | 23.1 ms | 0.6 ms | 32.1 ms | 0 | 0 | 1.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.9 ms | 2.1 ms | 2.8 ms | 13.4% |
| reconstruct | 1000 | 1.0 ms | 1.3 ms | 1.6 ms | 12.8% |
| outbox_commit | 1000 | 4.5 ms | 7.6 ms | 10.4 ms | 55.6% |
| drain | 1000 | 0.3 ms | 1.4 ms | 5.7 ms | 4.9% |
| publish | 1000 | 0.5 ms | 0.9 ms | 1.1 ms | 7.2% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.1 ms | 6.0% |
| **pipeline** | 1000 | 7.8 ms | 11.6 ms | 20.2 ms | 100% |

Pipeline p50 7.8 ms of end-to-end p50 14.2 ms — the decomposition accounts for about 55% of the measured latency; the remaining 6.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 0.9 ms | 1.0 ms | 10.8% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.5 ms | 14.9% |
| outbox_commit | 500 | 3.9 ms | 5.1 ms | 6.3 ms | 56.4% |
| drain | 500 | 0.3 ms | 0.3 ms | 0.4 ms | 4.2% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 7.5% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 6.2% |
| **pipeline** | 500 | 6.8 ms | 8.1 ms | 9.7 ms | 100% |

Pipeline p50 6.8 ms of end-to-end p50 11.0 ms — the decomposition accounts for about 62% of the measured latency; the remaining 4.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 1.0 ms | 1.1 ms | 9.5% |
| reconstruct | 500 | 0.9 ms | 1.3 ms | 1.5 ms | 12.0% |
| outbox_commit | 500 | 5.1 ms | 7.7 ms | 8.6 ms | 61.8% |
| drain | 500 | 0.3 ms | 1.4 ms | 1.6 ms | 6.7% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 5.5% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 4.6% |
| **pipeline** | 500 | 8.0 ms | 10.6 ms | 11.4 ms | 100% |

Pipeline p50 8.0 ms of end-to-end p50 15.7 ms — the decomposition accounts for about 51% of the measured latency; the remaining 7.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 1.0 ms | 1.2 ms | 9.8% |
| reconstruct | 500 | 0.9 ms | 1.2 ms | 1.5 ms | 12.4% |
| outbox_commit | 500 | 4.8 ms | 7.6 ms | 8.7 ms | 61.4% |
| drain | 500 | 0.3 ms | 1.3 ms | 1.6 ms | 6.5% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 5.5% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 4.6% |
| **pipeline** | 500 | 7.7 ms | 10.6 ms | 11.5 ms | 100% |

Pipeline p50 7.7 ms of end-to-end p50 15.2 ms — the decomposition accounts for about 51% of the measured latency; the remaining 7.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 1.0 ms | 1.2 ms | 9.7% |
| reconstruct | 500 | 0.9 ms | 1.3 ms | 1.7 ms | 12.6% |
| outbox_commit | 500 | 4.7 ms | 7.3 ms | 8.1 ms | 58.8% |
| drain | 500 | 0.3 ms | 1.5 ms | 21.9 ms | 8.7% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 5.3% |
| store | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 4.9% |
| **pipeline** | 500 | 7.8 ms | 11.1 ms | 28.3 ms | 100% |

Pipeline p50 7.8 ms of end-to-end p50 14.6 ms — the decomposition accounts for about 53% of the measured latency; the remaining 6.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 0.9 ms | 1.1 ms | 10.1% |
| reconstruct | 500 | 0.9 ms | 1.2 ms | 1.4 ms | 12.9% |
| outbox_commit | 500 | 4.6 ms | 7.4 ms | 8.3 ms | 61.9% |
| drain | 500 | 0.3 ms | 1.1 ms | 1.4 ms | 5.6% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 5.2% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 4.3% |
| **pipeline** | 500 | 7.4 ms | 10.2 ms | 11.1 ms | 100% |

Pipeline p50 7.4 ms of end-to-end p50 13.7 ms — the decomposition accounts for about 54% of the measured latency; the remaining 6.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 0.9 ms | 1.2 ms | 10.7% |
| reconstruct | 500 | 0.9 ms | 1.3 ms | 1.6 ms | 13.8% |
| outbox_commit | 500 | 4.3 ms | 6.7 ms | 8.1 ms | 60.1% |
| drain | 500 | 0.3 ms | 1.1 ms | 1.5 ms | 5.6% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 5.3% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 4.4% |
| **pipeline** | 500 | 7.0 ms | 9.8 ms | 11.5 ms | 100% |

Pipeline p50 7.0 ms of end-to-end p50 13.3 ms — the decomposition accounts for about 53% of the measured latency; the remaining 6.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 6; duplicate commit keys 0.

## postgres-kafka-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-07T22:44:20Z.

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
| 1 | adapter | 1000 | 26.2 ms | 43.3 ms | 102.2 ms | 2.3 ms | 133.4 ms | 0 | 0 | 3.2 ms |
| 1 | adapter | 500 | 19.6 ms | 66.6 ms | 113.3 ms | 10.8 ms | 132.3 ms | 0 | 0 | 2.8 ms |
| 2 | adapter | 500 | 19.5 ms | 29.5 ms | 98.0 ms | 6.7 ms | 124.3 ms | 0 | 0 | 3.8 ms |
| 5 | adapter | 500 | 19.2 ms | 82.4 ms | 119.0 ms | 5.3 ms | 130.3 ms | 0 | 0 | 3.7 ms |
| 10 | adapter | 500 | 16.4 ms | 25.6 ms | 41.6 ms | 8.3 ms | 52.0 ms | 0 | 0 | 2.6 ms |
| 20 | adapter | 500 | 19.3 ms | 61.9 ms | 115.1 ms | 9.4 ms | 125.3 ms | 0 | 0 | 3.3 ms |
| 50 | adapter | 500 | 17.7 ms | 23.1 ms | 27.7 ms | 8.3 ms | 39.5 ms | 0 | 0 | 3.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.9 ms | 2.8 ms | 4.0 ms | 9.5% |
| reconstruct | 1000 | 1.0 ms | 1.3 ms | 1.6 ms | 7.5% |
| outbox_commit | 1000 | 9.2 ms | 14.7 ms | 19.1 ms | 71.0% |
| drain | 1000 | 0.3 ms | 2.0 ms | 3.5 ms | 4.4% |
| publish | 1000 | 0.5 ms | 0.9 ms | 1.2 ms | 4.1% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.2 ms | 3.5% |
| **pipeline** | 1000 | 13.1 ms | 19.5 ms | 25.4 ms | 100% |

Pipeline p50 13.1 ms of end-to-end p50 26.2 ms — the decomposition accounts for about 50% of the measured latency; the remaining 13.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 0.9 ms | 1.2 ms | 7.2% |
| reconstruct | 500 | 0.9 ms | 1.2 ms | 1.6 ms | 9.1% |
| outbox_commit | 500 | 7.9 ms | 10.5 ms | 12.9 ms | 72.9% |
| drain | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 2.8% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 4.4% |
| store | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 3.6% |
| **pipeline** | 500 | 10.8 ms | 13.9 ms | 16.4 ms | 100% |

Pipeline p50 10.8 ms of end-to-end p50 19.6 ms — the decomposition accounts for about 55% of the measured latency; the remaining 8.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 0.9 ms | 1.1 ms | 6.8% |
| reconstruct | 500 | 0.9 ms | 1.2 ms | 1.4 ms | 8.8% |
| outbox_commit | 500 | 8.1 ms | 11.4 ms | 15.9 ms | 74.3% |
| drain | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 2.8% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 4.0% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 3.3% |
| **pipeline** | 500 | 11.0 ms | 14.1 ms | 19.1 ms | 100% |

Pipeline p50 11.0 ms of end-to-end p50 19.5 ms — the decomposition accounts for about 56% of the measured latency; the remaining 8.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 0.9 ms | 1.1 ms | 7.0% |
| reconstruct | 500 | 0.9 ms | 1.2 ms | 1.5 ms | 9.0% |
| outbox_commit | 500 | 7.9 ms | 11.3 ms | 13.1 ms | 73.8% |
| drain | 500 | 0.3 ms | 0.4 ms | 1.6 ms | 3.2% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 3.9% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 3.2% |
| **pipeline** | 500 | 10.7 ms | 14.2 ms | 16.3 ms | 100% |

Pipeline p50 10.7 ms of end-to-end p50 19.2 ms — the decomposition accounts for about 56% of the measured latency; the remaining 8.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 1.0 ms | 1.2 ms | 8.1% |
| reconstruct | 500 | 0.9 ms | 1.4 ms | 1.7 ms | 10.5% |
| outbox_commit | 500 | 6.4 ms | 10.5 ms | 12.3 ms | 66.4% |
| drain | 500 | 0.3 ms | 1.5 ms | 13.9 ms | 6.5% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 4.6% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 3.8% |
| **pipeline** | 500 | 9.5 ms | 13.8 ms | 22.5 ms | 100% |

Pipeline p50 9.5 ms of end-to-end p50 16.4 ms — the decomposition accounts for about 58% of the measured latency; the remaining 6.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 0.9 ms | 1.1 ms | 7.1% |
| reconstruct | 500 | 0.9 ms | 1.2 ms | 1.4 ms | 8.9% |
| outbox_commit | 500 | 7.9 ms | 11.4 ms | 13.3 ms | 74.2% |
| drain | 500 | 0.3 ms | 0.5 ms | 1.9 ms | 3.5% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 3.5% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 2.8% |
| **pipeline** | 500 | 10.7 ms | 14.3 ms | 16.6 ms | 100% |

Pipeline p50 10.7 ms of end-to-end p50 19.3 ms — the decomposition accounts for about 55% of the measured latency; the remaining 8.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 0.9 ms | 1.1 ms | 7.3% |
| reconstruct | 500 | 0.9 ms | 1.1 ms | 1.3 ms | 9.2% |
| outbox_commit | 500 | 7.2 ms | 10.0 ms | 12.3 ms | 73.6% |
| drain | 500 | 0.3 ms | 0.4 ms | 1.2 ms | 3.2% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 3.7% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 3.0% |
| **pipeline** | 500 | 10.1 ms | 12.9 ms | 15.4 ms | 100% |

Pipeline p50 10.1 ms of end-to-end p50 17.7 ms — the decomposition accounts for about 57% of the measured latency; the remaining 7.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 6; duplicate commit keys 0.

## postgres-kafka-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-07T22:54:09Z.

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
| 1 | adapter | 1000 | 14.2 ms | 66.1 ms | 110.6 ms | 4.1 ms | 132.3 ms | 0 | 0 | 2.0 ms |
| 1 | adapter | 500 | 12.0 ms | 14.3 ms | 16.2 ms | 6.4 ms | 22.7 ms | 0 | 0 | 1.7 ms |
| 2 | adapter | 500 | 15.5 ms | 81.5 ms | 117.5 ms | 7.2 ms | 125.3 ms | 0 | 0 | 1.4 ms |
| 5 | adapter | 500 | 15.1 ms | 69.3 ms | 118.5 ms | 7.4 ms | 126.2 ms | 0 | 0 | 1.7 ms |
| 10 | adapter | 500 | 14.3 ms | 18.7 ms | 22.3 ms | 7.1 ms | 31.0 ms | 0 | 0 | 1.9 ms |
| 20 | adapter | 500 | 14.0 ms | 18.5 ms | 20.3 ms | 7.1 ms | 22.3 ms | 0 | 0 | 1.8 ms |
| 50 | adapter | 500 | 13.7 ms | 43.2 ms | 107.4 ms | 0.5 ms | 126.6 ms | 0 | 0 | 1.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.9 ms | 2.0 ms | 2.7 ms | 13.0% |
| reconstruct | 1000 | 1.0 ms | 1.4 ms | 1.8 ms | 12.9% |
| outbox_commit | 1000 | 4.4 ms | 7.5 ms | 14.5 ms | 55.2% |
| drain | 1000 | 0.3 ms | 1.7 ms | 7.3 ms | 5.4% |
| publish | 1000 | 0.5 ms | 1.0 ms | 1.3 ms | 7.4% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.1 ms | 6.1% |
| **pipeline** | 1000 | 7.6 ms | 12.0 ms | 27.8 ms | 100% |

Pipeline p50 7.6 ms of end-to-end p50 14.2 ms — the decomposition accounts for about 54% of the measured latency; the remaining 6.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 0.9 ms | 1.2 ms | 10.7% |
| reconstruct | 500 | 0.9 ms | 1.2 ms | 1.4 ms | 14.5% |
| outbox_commit | 500 | 4.0 ms | 5.0 ms | 6.4 ms | 57.3% |
| drain | 500 | 0.3 ms | 0.3 ms | 0.4 ms | 4.0% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 7.4% |
| store | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 6.2% |
| **pipeline** | 500 | 6.8 ms | 8.1 ms | 9.4 ms | 100% |

Pipeline p50 6.8 ms of end-to-end p50 12.0 ms — the decomposition accounts for about 57% of the measured latency; the remaining 5.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 0.9 ms | 1.2 ms | 9.4% |
| reconstruct | 500 | 0.9 ms | 1.3 ms | 1.7 ms | 12.3% |
| outbox_commit | 500 | 4.9 ms | 7.8 ms | 8.8 ms | 61.6% |
| drain | 500 | 0.3 ms | 1.3 ms | 1.5 ms | 6.0% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 5.8% |
| store | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 4.9% |
| **pipeline** | 500 | 7.8 ms | 10.7 ms | 12.0 ms | 100% |

Pipeline p50 7.8 ms of end-to-end p50 15.5 ms — the decomposition accounts for about 50% of the measured latency; the remaining 7.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 0.9 ms | 1.1 ms | 9.4% |
| reconstruct | 500 | 0.9 ms | 1.2 ms | 1.6 ms | 12.0% |
| outbox_commit | 500 | 5.0 ms | 7.9 ms | 8.7 ms | 62.2% |
| drain | 500 | 0.3 ms | 1.3 ms | 1.5 ms | 6.6% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 5.3% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 4.6% |
| **pipeline** | 500 | 8.0 ms | 10.9 ms | 11.4 ms | 100% |

Pipeline p50 8.0 ms of end-to-end p50 15.1 ms — the decomposition accounts for about 53% of the measured latency; the remaining 7.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 1.0 ms | 1.2 ms | 10.0% |
| reconstruct | 500 | 1.0 ms | 1.4 ms | 1.7 ms | 13.1% |
| outbox_commit | 500 | 4.6 ms | 7.2 ms | 8.2 ms | 59.7% |
| drain | 500 | 0.3 ms | 1.3 ms | 7.1 ms | 6.8% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 5.6% |
| store | 500 | 0.3 ms | 0.6 ms | 0.6 ms | 4.8% |
| **pipeline** | 500 | 7.6 ms | 10.5 ms | 17.3 ms | 100% |

Pipeline p50 7.6 ms of end-to-end p50 14.3 ms — the decomposition accounts for about 53% of the measured latency; the remaining 6.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 0.9 ms | 1.2 ms | 9.9% |
| reconstruct | 500 | 0.9 ms | 1.3 ms | 1.7 ms | 12.8% |
| outbox_commit | 500 | 4.6 ms | 7.6 ms | 8.8 ms | 62.0% |
| drain | 500 | 0.3 ms | 1.2 ms | 1.4 ms | 5.9% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 5.0% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 4.4% |
| **pipeline** | 500 | 7.4 ms | 10.5 ms | 11.9 ms | 100% |

Pipeline p50 7.4 ms of end-to-end p50 14.0 ms — the decomposition accounts for about 53% of the measured latency; the remaining 6.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 0.9 ms | 1.2 ms | 10.4% |
| reconstruct | 500 | 0.9 ms | 1.3 ms | 1.6 ms | 13.5% |
| outbox_commit | 500 | 4.5 ms | 7.0 ms | 8.2 ms | 61.0% |
| drain | 500 | 0.3 ms | 1.1 ms | 1.5 ms | 5.7% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 5.2% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 4.3% |
| **pipeline** | 500 | 7.2 ms | 9.9 ms | 12.1 ms | 100% |

Pipeline p50 7.2 ms of end-to-end p50 13.7 ms — the decomposition accounts for about 52% of the measured latency; the remaining 6.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 6; duplicate commit keys 0.

## postgres-kafka-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-07T23:03:55Z.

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
| 1 | adapter | 1000 | 13.2 ms | 50.8 ms | 108.1 ms | 6.7 ms | 126.0 ms | 0 | 0 | 2.2 ms |
| 1 | adapter | 500 | 12.0 ms | 16.7 ms | 43.1 ms | 5.0 ms | 48.7 ms | 0 | 0 | 2.1 ms |
| 2 | adapter | 500 | 15.5 ms | 45.4 ms | 108.1 ms | 6.0 ms | 124.1 ms | 0 | 0 | 1.8 ms |
| 5 | adapter | 500 | 16.0 ms | 64.2 ms | 118.8 ms | 7.2 ms | 127.3 ms | 0 | 0 | 1.7 ms |
| 10 | adapter | 500 | 14.8 ms | 19.2 ms | 36.9 ms | 8.4 ms | 54.3 ms | 0 | 0 | 1.5 ms |
| 20 | adapter | 500 | 14.1 ms | 18.5 ms | 21.7 ms | 5.0 ms | 125.9 ms | 0 | 0 | 1.7 ms |
| 50 | adapter | 500 | 13.8 ms | 81.2 ms | 116.1 ms | 4.2 ms | 124.8 ms | 0 | 0 | 1.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.9 ms | 2.0 ms | 2.6 ms | 13.0% |
| reconstruct | 1000 | 1.0 ms | 1.3 ms | 1.7 ms | 13.0% |
| outbox_commit | 1000 | 4.3 ms | 8.0 ms | 13.3 ms | 54.9% |
| drain | 1000 | 0.3 ms | 1.6 ms | 6.3 ms | 5.5% |
| publish | 1000 | 0.5 ms | 1.0 ms | 1.3 ms | 7.4% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.2 ms | 6.2% |
| **pipeline** | 1000 | 7.6 ms | 13.2 ms | 28.2 ms | 100% |

Pipeline p50 7.6 ms of end-to-end p50 13.2 ms — the decomposition accounts for about 57% of the measured latency; the remaining 5.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 0.9 ms | 1.1 ms | 10.1% |
| reconstruct | 500 | 0.9 ms | 1.2 ms | 1.7 ms | 14.0% |
| outbox_commit | 500 | 4.1 ms | 6.2 ms | 22.2 ms | 58.9% |
| drain | 500 | 0.3 ms | 0.3 ms | 0.4 ms | 4.0% |
| publish | 500 | 0.5 ms | 0.6 ms | 0.8 ms | 7.1% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 5.9% |
| **pipeline** | 500 | 7.0 ms | 9.3 ms | 25.3 ms | 100% |

Pipeline p50 7.0 ms of end-to-end p50 12.0 ms — the decomposition accounts for about 58% of the measured latency; the remaining 5.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 1.0 ms | 1.2 ms | 9.4% |
| reconstruct | 500 | 0.9 ms | 1.2 ms | 1.5 ms | 11.9% |
| outbox_commit | 500 | 5.1 ms | 7.8 ms | 9.1 ms | 61.6% |
| drain | 500 | 0.3 ms | 1.4 ms | 1.7 ms | 6.8% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 5.6% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 4.7% |
| **pipeline** | 500 | 8.0 ms | 10.7 ms | 12.3 ms | 100% |

Pipeline p50 8.0 ms of end-to-end p50 15.5 ms — the decomposition accounts for about 52% of the measured latency; the remaining 7.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.8 ms | 1.0 ms | 1.3 ms | 9.8% |
| reconstruct | 500 | 1.0 ms | 1.4 ms | 1.6 ms | 12.5% |
| outbox_commit | 500 | 5.0 ms | 8.4 ms | 10.8 ms | 60.9% |
| drain | 500 | 0.3 ms | 1.4 ms | 1.8 ms | 6.3% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 5.7% |
| store | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 4.8% |
| **pipeline** | 500 | 8.1 ms | 11.4 ms | 14.0 ms | 100% |

Pipeline p50 8.1 ms of end-to-end p50 16.0 ms — the decomposition accounts for about 50% of the measured latency; the remaining 8.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 1.0 ms | 1.3 ms | 9.9% |
| reconstruct | 500 | 0.9 ms | 1.4 ms | 1.7 ms | 13.0% |
| outbox_commit | 500 | 4.7 ms | 7.3 ms | 8.3 ms | 58.7% |
| drain | 500 | 0.3 ms | 1.4 ms | 25.2 ms | 8.4% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 5.5% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 4.5% |
| **pipeline** | 500 | 7.7 ms | 10.9 ms | 31.5 ms | 100% |

Pipeline p50 7.7 ms of end-to-end p50 14.8 ms — the decomposition accounts for about 52% of the measured latency; the remaining 7.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 0.9 ms | 1.2 ms | 10.2% |
| reconstruct | 500 | 0.9 ms | 1.3 ms | 1.8 ms | 13.1% |
| outbox_commit | 500 | 4.7 ms | 7.3 ms | 8.6 ms | 61.5% |
| drain | 500 | 0.3 ms | 1.2 ms | 1.4 ms | 6.0% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 5.1% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 4.3% |
| **pipeline** | 500 | 7.4 ms | 10.0 ms | 11.5 ms | 100% |

Pipeline p50 7.4 ms of end-to-end p50 14.1 ms — the decomposition accounts for about 53% of the measured latency; the remaining 6.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 0.9 ms | 1.4 ms | 10.5% |
| reconstruct | 500 | 0.9 ms | 1.3 ms | 1.7 ms | 13.3% |
| outbox_commit | 500 | 4.4 ms | 7.3 ms | 8.7 ms | 61.3% |
| drain | 500 | 0.3 ms | 1.1 ms | 1.6 ms | 5.3% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.8 ms | 5.2% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 4.4% |
| **pipeline** | 500 | 7.0 ms | 10.4 ms | 11.8 ms | 100% |

Pipeline p50 7.0 ms of end-to-end p50 13.8 ms — the decomposition accounts for about 51% of the measured latency; the remaining 6.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 6; duplicate commit keys 0.

## postgres-kafka-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-07T23:13:37Z.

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
| 1 | adapter | 1000 | 14.7 ms | 69.2 ms | 111.7 ms | 5.1 ms | 128.4 ms | 0 | 0 | 2.0 ms |
| 1 | adapter | 500 | 11.8 ms | 20.5 ms | 101.7 ms | 4.4 ms | 125.1 ms | 0 | 0 | 1.7 ms |
| 2 | adapter | 500 | 15.9 ms | 22.5 ms | 25.8 ms | 6.9 ms | 30.5 ms | 0 | 0 | 1.9 ms |
| 5 | adapter | 500 | 15.0 ms | 83.5 ms | 117.4 ms | 6.0 ms | 126.8 ms | 0 | 0 | 1.7 ms |
| 10 | adapter | 500 | 14.0 ms | 20.0 ms | 37.7 ms | 6.4 ms | 47.3 ms | 0 | 0 | 1.9 ms |
| 20 | adapter | 500 | 13.5 ms | 17.6 ms | 20.3 ms | 4.9 ms | 22.1 ms | 0 | 0 | 1.9 ms |
| 50 | adapter | 500 | 13.4 ms | 18.0 ms | 19.0 ms | 4.1 ms | 21.1 ms | 0 | 0 | 1.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.9 ms | 2.1 ms | 2.7 ms | 12.9% |
| reconstruct | 1000 | 1.0 ms | 1.3 ms | 1.7 ms | 12.5% |
| outbox_commit | 1000 | 4.5 ms | 8.2 ms | 20.6 ms | 55.8% |
| drain | 1000 | 0.3 ms | 1.7 ms | 12.5 ms | 5.9% |
| publish | 1000 | 0.5 ms | 0.9 ms | 1.2 ms | 7.0% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.1 ms | 5.9% |
| **pipeline** | 1000 | 7.8 ms | 12.9 ms | 28.7 ms | 100% |

Pipeline p50 7.8 ms of end-to-end p50 14.7 ms — the decomposition accounts for about 53% of the measured latency; the remaining 6.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 0.9 ms | 1.0 ms | 10.7% |
| reconstruct | 500 | 0.9 ms | 1.2 ms | 1.5 ms | 14.7% |
| outbox_commit | 500 | 3.9 ms | 5.0 ms | 6.2 ms | 56.9% |
| drain | 500 | 0.3 ms | 0.3 ms | 0.4 ms | 4.2% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 7.3% |
| store | 500 | 0.4 ms | 0.5 ms | 0.8 ms | 6.1% |
| **pipeline** | 500 | 6.7 ms | 8.3 ms | 9.2 ms | 100% |

Pipeline p50 6.7 ms of end-to-end p50 11.8 ms — the decomposition accounts for about 57% of the measured latency; the remaining 5.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 0.9 ms | 1.2 ms | 9.0% |
| reconstruct | 500 | 0.9 ms | 1.3 ms | 1.7 ms | 11.6% |
| outbox_commit | 500 | 5.3 ms | 9.5 ms | 12.1 ms | 63.1% |
| drain | 500 | 0.3 ms | 1.4 ms | 1.6 ms | 6.6% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 5.2% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 4.5% |
| **pipeline** | 500 | 8.4 ms | 12.4 ms | 15.1 ms | 100% |

Pipeline p50 8.4 ms of end-to-end p50 15.9 ms — the decomposition accounts for about 53% of the measured latency; the remaining 7.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 1.0 ms | 1.2 ms | 9.7% |
| reconstruct | 500 | 0.9 ms | 1.3 ms | 1.6 ms | 12.5% |
| outbox_commit | 500 | 4.8 ms | 7.5 ms | 8.4 ms | 60.9% |
| drain | 500 | 0.3 ms | 1.3 ms | 1.8 ms | 6.6% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 5.5% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 4.8% |
| **pipeline** | 500 | 7.7 ms | 10.5 ms | 12.0 ms | 100% |

Pipeline p50 7.7 ms of end-to-end p50 15.0 ms — the decomposition accounts for about 51% of the measured latency; the remaining 7.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 1.1 ms | 1.2 ms | 10.3% |
| reconstruct | 500 | 0.9 ms | 1.4 ms | 1.6 ms | 13.1% |
| outbox_commit | 500 | 4.7 ms | 7.7 ms | 10.1 ms | 59.4% |
| drain | 500 | 0.3 ms | 1.4 ms | 3.0 ms | 6.7% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 5.7% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 4.8% |
| **pipeline** | 500 | 7.6 ms | 10.9 ms | 15.8 ms | 100% |

Pipeline p50 7.6 ms of end-to-end p50 14.0 ms — the decomposition accounts for about 54% of the measured latency; the remaining 6.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 1.0 ms | 1.3 ms | 10.5% |
| reconstruct | 500 | 0.9 ms | 1.3 ms | 1.8 ms | 13.4% |
| outbox_commit | 500 | 4.4 ms | 7.1 ms | 7.9 ms | 61.0% |
| drain | 500 | 0.3 ms | 1.1 ms | 1.3 ms | 5.4% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 5.3% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 4.5% |
| **pipeline** | 500 | 7.1 ms | 9.8 ms | 10.4 ms | 100% |

Pipeline p50 7.1 ms of end-to-end p50 13.5 ms — the decomposition accounts for about 53% of the measured latency; the remaining 6.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 0.9 ms | 1.3 ms | 10.5% |
| reconstruct | 500 | 0.9 ms | 1.2 ms | 1.7 ms | 13.6% |
| outbox_commit | 500 | 4.5 ms | 6.7 ms | 8.1 ms | 60.5% |
| drain | 500 | 0.3 ms | 1.1 ms | 1.3 ms | 5.5% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 5.3% |
| store | 500 | 0.3 ms | 0.5 ms | 0.5 ms | 4.6% |
| **pipeline** | 500 | 7.1 ms | 9.7 ms | 11.1 ms | 100% |

Pipeline p50 7.1 ms of end-to-end p50 13.4 ms — the decomposition accounts for about 53% of the measured latency; the remaining 6.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 6; duplicate commit keys 0.

