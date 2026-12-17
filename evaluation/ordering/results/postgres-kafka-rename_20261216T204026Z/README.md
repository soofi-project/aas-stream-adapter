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

## postgres-kafka-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-16T20:40:26Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 501 | 501 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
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
| 1 | adapter | 1000 | 27.1 ms | 39.6 ms | 74.9 ms | 5.5 ms | 135.4 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 19.5 ms | 32.3 ms | 102.0 ms | 5.5 ms | 126.9 ms | 0 | 0 | 3.4 ms |
| 2 | adapter | 500 | 19.8 ms | 34.3 ms | 108.3 ms | 8.3 ms | 132.6 ms | 0 | 0 | 3.8 ms |
| 5 | adapter | 500 | 19.1 ms | 26.6 ms | 31.0 ms | 10.4 ms | 35.7 ms | 0 | 0 | 2.9 ms |
| 10 | adapter | 500 | 19.1 ms | 29.6 ms | 30.9 ms | 7.7 ms | 34.6 ms | 0 | 0 | 3.6 ms |
| 20 | adapter | 500 | 18.2 ms | 27.6 ms | 34.5 ms | 7.7 ms | 47.3 ms | 0 | 0 | 3.5 ms |
| 50 | adapter | 500 | 19.4 ms | 29.2 ms | 31.4 ms | 9.1 ms | 38.1 ms | 0 | 0 | 3.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 1.2 ms | 3.1 ms | 3.5 ms | 10.5% |
| reconstruct | 1000 | 1.0 ms | 1.4 ms | 1.7 ms | 7.6% |
| outbox_commit | 1000 | 9.9 ms | 15.2 ms | 18.6 ms | 69.6% |
| drain | 1000 | 0.3 ms | 2.0 ms | 5.3 ms | 4.9% |
| publish | 1000 | 0.5 ms | 0.9 ms | 1.3 ms | 4.1% |
| store | 1000 | 0.4 ms | 0.7 ms | 1.0 ms | 3.3% |
| **pipeline** | 1000 | 13.9 ms | 20.2 ms | 24.9 ms | 100% |

Pipeline p50 13.9 ms of end-to-end p50 27.1 ms — the decomposition accounts for about 51% of the measured latency; the remaining 13.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 501 | 0.9 ms | 1.0 ms | 1.2 ms | 8.1% |
| reconstruct | 501 | 1.0 ms | 1.2 ms | 1.4 ms | 9.0% |
| outbox_commit | 501 | 8.1 ms | 12.6 ms | 14.7 ms | 72.3% |
| drain | 501 | 0.3 ms | 0.6 ms | 1.5 ms | 2.9% |
| publish | 501 | 0.5 ms | 0.7 ms | 1.0 ms | 4.3% |
| store | 501 | 0.4 ms | 0.5 ms | 0.6 ms | 3.4% |
| **pipeline** | 501 | 11.2 ms | 15.8 ms | 18.5 ms | 100% |

Pipeline p50 11.2 ms of end-to-end p50 19.5 ms — the decomposition accounts for about 57% of the measured latency; the remaining 8.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.0 ms | 1.3 ms | 8.1% |
| reconstruct | 500 | 1.0 ms | 1.2 ms | 1.4 ms | 9.1% |
| outbox_commit | 500 | 8.1 ms | 13.6 ms | 15.6 ms | 72.5% |
| drain | 500 | 0.3 ms | 1.2 ms | 1.5 ms | 3.1% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 3.9% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 3.2% |
| **pipeline** | 500 | 11.2 ms | 17.1 ms | 19.3 ms | 100% |

Pipeline p50 11.2 ms of end-to-end p50 19.8 ms — the decomposition accounts for about 56% of the measured latency; the remaining 8.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.3 ms | 8.9% |
| reconstruct | 500 | 1.0 ms | 1.4 ms | 1.7 ms | 10.3% |
| outbox_commit | 500 | 7.1 ms | 11.7 ms | 13.7 ms | 68.0% |
| drain | 500 | 0.3 ms | 1.4 ms | 1.8 ms | 5.0% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 4.2% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 3.5% |
| **pipeline** | 500 | 10.4 ms | 14.7 ms | 17.1 ms | 100% |

Pipeline p50 10.4 ms of end-to-end p50 19.1 ms — the decomposition accounts for about 55% of the measured latency; the remaining 8.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.0 ms | 1.3 ms | 8.5% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.5 ms | 9.7% |
| outbox_commit | 500 | 7.7 ms | 13.0 ms | 14.9 ms | 71.6% |
| drain | 500 | 0.3 ms | 1.2 ms | 1.5 ms | 3.4% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 3.8% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 3.1% |
| **pipeline** | 500 | 10.9 ms | 16.2 ms | 18.3 ms | 100% |

Pipeline p50 10.9 ms of end-to-end p50 19.1 ms — the decomposition accounts for about 57% of the measured latency; the remaining 8.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.0 ms | 1.2 ms | 8.6% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.8 ms | 9.9% |
| outbox_commit | 500 | 7.5 ms | 11.6 ms | 14.1 ms | 71.5% |
| drain | 500 | 0.3 ms | 1.0 ms | 2.0 ms | 3.5% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 3.6% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 2.9% |
| **pipeline** | 500 | 10.5 ms | 15.2 ms | 17.7 ms | 100% |

Pipeline p50 10.5 ms of end-to-end p50 18.2 ms — the decomposition accounts for about 58% of the measured latency; the remaining 7.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.0 ms | 1.3 ms | 7.9% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.6 ms | 9.0% |
| outbox_commit | 500 | 8.2 ms | 13.2 ms | 14.3 ms | 73.4% |
| drain | 500 | 0.3 ms | 1.2 ms | 1.3 ms | 3.9% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 3.2% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 2.7% |
| **pipeline** | 500 | 11.4 ms | 16.2 ms | 17.7 ms | 100% |

Pipeline p50 11.4 ms of end-to-end p50 19.4 ms — the decomposition accounts for about 59% of the measured latency; the remaining 8.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-16T20:50:21Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 501 | 501 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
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
| 1 | adapter | 1000 | 14.4 ms | 48.3 ms | 109.7 ms | 3.9 ms | 132.4 ms | 0 | 0 | 1.9 ms |
| 1 | adapter | 500 | 12.5 ms | 70.6 ms | 114.3 ms | 3.7 ms | 122.4 ms | 0 | 0 | 2.0 ms |
| 2 | adapter | 500 | 16.2 ms | 87.3 ms | 124.6 ms | 2.1 ms | 134.7 ms | 0 | 0 | 1.7 ms |
| 5 | adapter | 500 | 15.7 ms | 46.4 ms | 109.7 ms | 8.0 ms | 126.8 ms | 0 | 0 | 1.7 ms |
| 10 | adapter | 500 | 15.4 ms | 21.6 ms | 33.5 ms | 6.7 ms | 124.4 ms | 0 | 0 | 1.6 ms |
| 20 | adapter | 500 | 15.5 ms | 49.0 ms | 111.3 ms | 6.5 ms | 127.2 ms | 0 | 0 | 1.7 ms |
| 50 | adapter | 500 | 14.1 ms | 19.3 ms | 24.0 ms | 1.5 ms | 33.7 ms | 0 | 0 | 1.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 1.0 ms | 2.1 ms | 2.8 ms | 14.8% |
| reconstruct | 1000 | 1.0 ms | 1.4 ms | 1.7 ms | 13.8% |
| outbox_commit | 1000 | 4.0 ms | 7.8 ms | 12.5 ms | 52.6% |
| drain | 1000 | 0.3 ms | 1.7 ms | 5.2 ms | 5.4% |
| publish | 1000 | 0.6 ms | 0.9 ms | 1.2 ms | 7.3% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.1 ms | 6.1% |
| **pipeline** | 1000 | 7.6 ms | 12.6 ms | 23.2 ms | 100% |

Pipeline p50 7.6 ms of end-to-end p50 14.4 ms — the decomposition accounts for about 53% of the measured latency; the remaining 6.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 501 | 0.9 ms | 1.1 ms | 1.2 ms | 12.9% |
| reconstruct | 501 | 1.0 ms | 1.3 ms | 1.6 ms | 14.9% |
| outbox_commit | 501 | 4.0 ms | 6.3 ms | 6.8 ms | 55.3% |
| drain | 501 | 0.3 ms | 0.3 ms | 0.4 ms | 4.0% |
| publish | 501 | 0.5 ms | 0.7 ms | 1.0 ms | 7.1% |
| store | 501 | 0.4 ms | 0.5 ms | 0.7 ms | 5.7% |
| **pipeline** | 501 | 7.0 ms | 9.5 ms | 10.3 ms | 100% |

Pipeline p50 7.0 ms of end-to-end p50 12.5 ms — the decomposition accounts for about 56% of the measured latency; the remaining 5.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.3 ms | 11.0% |
| reconstruct | 500 | 1.0 ms | 1.4 ms | 1.6 ms | 12.6% |
| outbox_commit | 500 | 5.0 ms | 7.9 ms | 8.9 ms | 58.2% |
| drain | 500 | 0.3 ms | 1.5 ms | 2.0 ms | 7.8% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 5.8% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 4.7% |
| **pipeline** | 500 | 8.2 ms | 11.4 ms | 14.2 ms | 100% |

Pipeline p50 8.2 ms of end-to-end p50 16.2 ms — the decomposition accounts for about 51% of the measured latency; the remaining 8.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.2 ms | 11.6% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.5 ms | 13.2% |
| outbox_commit | 500 | 4.6 ms | 7.6 ms | 8.2 ms | 58.2% |
| drain | 500 | 0.3 ms | 1.3 ms | 1.6 ms | 7.0% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 5.5% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 4.6% |
| **pipeline** | 500 | 7.7 ms | 10.8 ms | 11.6 ms | 100% |

Pipeline p50 7.7 ms of end-to-end p50 15.7 ms — the decomposition accounts for about 49% of the measured latency; the remaining 8.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.3 ms | 11.6% |
| reconstruct | 500 | 1.0 ms | 1.5 ms | 1.8 ms | 13.3% |
| outbox_commit | 500 | 4.7 ms | 7.7 ms | 9.0 ms | 57.3% |
| drain | 500 | 0.3 ms | 1.5 ms | 4.0 ms | 7.8% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 5.3% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 4.6% |
| **pipeline** | 500 | 7.9 ms | 11.4 ms | 13.8 ms | 100% |

Pipeline p50 7.9 ms of end-to-end p50 15.4 ms — the decomposition accounts for about 51% of the measured latency; the remaining 7.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.3 ms | 11.7% |
| reconstruct | 500 | 1.0 ms | 1.4 ms | 1.7 ms | 13.5% |
| outbox_commit | 500 | 4.6 ms | 7.5 ms | 8.6 ms | 59.2% |
| drain | 500 | 0.3 ms | 1.3 ms | 1.7 ms | 6.8% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 4.9% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 4.0% |
| **pipeline** | 500 | 7.7 ms | 10.6 ms | 12.3 ms | 100% |

Pipeline p50 7.7 ms of end-to-end p50 15.5 ms — the decomposition accounts for about 50% of the measured latency; the remaining 7.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.3 ms | 12.6% |
| reconstruct | 500 | 1.0 ms | 1.4 ms | 1.6 ms | 14.5% |
| outbox_commit | 500 | 4.2 ms | 7.2 ms | 8.5 ms | 57.0% |
| drain | 500 | 0.3 ms | 1.2 ms | 1.6 ms | 6.0% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.6 ms | 5.4% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 4.4% |
| **pipeline** | 500 | 7.3 ms | 10.5 ms | 11.8 ms | 100% |

Pipeline p50 7.3 ms of end-to-end p50 14.1 ms — the decomposition accounts for about 52% of the measured latency; the remaining 6.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-16T21:00:05Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 501 | 501 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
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
| 1 | adapter | 1000 | 26.1 ms | 92.3 ms | 126.5 ms | 6.0 ms | 148.1 ms | 0 | 0 | 3.1 ms |
| 1 | adapter | 500 | 20.2 ms | 29.7 ms | 33.1 ms | 6.2 ms | 130.3 ms | 0 | 0 | 3.2 ms |
| 2 | adapter | 500 | 20.5 ms | 31.0 ms | 33.3 ms | 7.0 ms | 126.7 ms | 0 | 0 | 3.8 ms |
| 5 | adapter | 500 | 23.0 ms | 76.4 ms | 120.4 ms | 7.6 ms | 127.6 ms | 0 | 0 | 4.5 ms |
| 10 | adapter | 500 | 19.3 ms | 37.1 ms | 98.5 ms | 5.0 ms | 127.5 ms | 0 | 0 | 3.7 ms |
| 20 | adapter | 500 | 19.1 ms | 29.5 ms | 31.7 ms | 8.8 ms | 48.5 ms | 0 | 0 | 3.5 ms |
| 50 | adapter | 500 | 19.2 ms | 30.1 ms | 32.9 ms | 5.2 ms | 43.6 ms | 0 | 0 | 3.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 1.0 ms | 2.8 ms | 3.3 ms | 10.1% |
| reconstruct | 1000 | 1.0 ms | 1.4 ms | 1.7 ms | 8.0% |
| outbox_commit | 1000 | 8.9 ms | 14.2 ms | 18.9 ms | 69.0% |
| drain | 1000 | 0.3 ms | 2.0 ms | 5.7 ms | 5.0% |
| publish | 1000 | 0.5 ms | 1.0 ms | 1.2 ms | 4.3% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.1 ms | 3.6% |
| **pipeline** | 1000 | 13.3 ms | 19.1 ms | 33.4 ms | 100% |

Pipeline p50 13.3 ms of end-to-end p50 26.1 ms — the decomposition accounts for about 51% of the measured latency; the remaining 12.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 501 | 0.9 ms | 1.0 ms | 1.4 ms | 7.8% |
| reconstruct | 501 | 1.0 ms | 1.2 ms | 1.4 ms | 8.6% |
| outbox_commit | 501 | 8.5 ms | 13.6 ms | 15.7 ms | 72.7% |
| drain | 501 | 0.3 ms | 1.4 ms | 1.7 ms | 3.4% |
| publish | 501 | 0.5 ms | 0.7 ms | 0.9 ms | 4.2% |
| store | 501 | 0.4 ms | 0.5 ms | 0.6 ms | 3.3% |
| **pipeline** | 501 | 11.7 ms | 17.0 ms | 18.7 ms | 100% |

Pipeline p50 11.7 ms of end-to-end p50 20.2 ms — the decomposition accounts for about 58% of the measured latency; the remaining 8.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.2 ms | 7.6% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.6 ms | 8.5% |
| outbox_commit | 500 | 8.6 ms | 13.9 ms | 14.5 ms | 73.4% |
| drain | 500 | 0.3 ms | 1.5 ms | 1.6 ms | 3.6% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 3.8% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 3.1% |
| **pipeline** | 500 | 11.7 ms | 17.2 ms | 17.8 ms | 100% |

Pipeline p50 11.7 ms of end-to-end p50 20.5 ms — the decomposition accounts for about 57% of the measured latency; the remaining 8.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.2 ms | 7.1% |
| reconstruct | 500 | 1.0 ms | 1.2 ms | 1.5 ms | 7.9% |
| outbox_commit | 500 | 9.8 ms | 14.8 ms | 17.9 ms | 75.8% |
| drain | 500 | 0.3 ms | 1.2 ms | 1.6 ms | 3.0% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 3.4% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 2.8% |
| **pipeline** | 500 | 12.8 ms | 18.0 ms | 21.1 ms | 100% |

Pipeline p50 12.8 ms of end-to-end p50 23.0 ms — the decomposition accounts for about 55% of the measured latency; the remaining 10.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.0 ms | 1.3 ms | 8.3% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.7 ms | 9.3% |
| outbox_commit | 500 | 7.9 ms | 13.4 ms | 15.7 ms | 71.8% |
| drain | 500 | 0.3 ms | 1.4 ms | 2.1 ms | 3.7% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 3.7% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 3.1% |
| **pipeline** | 500 | 11.0 ms | 16.7 ms | 19.3 ms | 100% |

Pipeline p50 11.0 ms of end-to-end p50 19.3 ms — the decomposition accounts for about 57% of the measured latency; the remaining 8.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.0 ms | 1.2 ms | 8.4% |
| reconstruct | 500 | 1.0 ms | 1.2 ms | 1.4 ms | 9.6% |
| outbox_commit | 500 | 7.8 ms | 12.4 ms | 14.1 ms | 72.2% |
| drain | 500 | 0.3 ms | 1.1 ms | 1.8 ms | 3.5% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 3.5% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 2.8% |
| **pipeline** | 500 | 10.8 ms | 15.7 ms | 17.2 ms | 100% |

Pipeline p50 10.8 ms of end-to-end p50 19.1 ms — the decomposition accounts for about 57% of the measured latency; the remaining 8.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.0 ms | 1.1 ms | 8.2% |
| reconstruct | 500 | 1.0 ms | 1.2 ms | 1.7 ms | 9.2% |
| outbox_commit | 500 | 8.0 ms | 13.0 ms | 15.4 ms | 73.2% |
| drain | 500 | 0.3 ms | 1.1 ms | 2.1 ms | 3.5% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 3.2% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 2.7% |
| **pipeline** | 500 | 10.9 ms | 16.6 ms | 19.3 ms | 100% |

Pipeline p50 10.9 ms of end-to-end p50 19.2 ms — the decomposition accounts for about 57% of the measured latency; the remaining 8.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-16T21:09:58Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 501 | 501 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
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
| 1 | adapter | 1000 | 15.3 ms | 41.1 ms | 110.3 ms | 5.7 ms | 128.3 ms | 0 | 0 | 1.8 ms |
| 1 | adapter | 500 | 11.7 ms | 15.8 ms | 16.6 ms | 4.6 ms | 20.9 ms | 0 | 0 | 1.9 ms |
| 2 | adapter | 500 | 16.2 ms | 52.3 ms | 116.4 ms | 6.4 ms | 129.8 ms | 0 | 0 | 1.7 ms |
| 5 | adapter | 500 | 15.4 ms | 36.4 ms | 105.4 ms | 8.8 ms | 126.3 ms | 0 | 0 | 1.6 ms |
| 10 | adapter | 500 | 15.4 ms | 89.7 ms | 126.5 ms | 8.7 ms | 131.1 ms | 0 | 0 | 1.7 ms |
| 20 | adapter | 500 | 14.7 ms | 29.4 ms | 103.9 ms | 7.3 ms | 117.9 ms | 0 | 0 | 1.8 ms |
| 50 | adapter | 500 | 14.2 ms | 19.3 ms | 24.6 ms | 0.5 ms | 29.4 ms | 0 | 0 | 1.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 1.1 ms | 2.3 ms | 2.9 ms | 15.3% |
| reconstruct | 1000 | 1.0 ms | 1.4 ms | 1.7 ms | 13.0% |
| outbox_commit | 1000 | 4.3 ms | 7.9 ms | 9.7 ms | 52.8% |
| drain | 1000 | 0.3 ms | 1.8 ms | 2.7 ms | 5.6% |
| publish | 1000 | 0.6 ms | 1.0 ms | 1.2 ms | 7.2% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.2 ms | 6.1% |
| **pipeline** | 1000 | 8.0 ms | 12.5 ms | 16.9 ms | 100% |

Pipeline p50 8.0 ms of end-to-end p50 15.3 ms — the decomposition accounts for about 52% of the measured latency; the remaining 7.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 501 | 0.9 ms | 1.0 ms | 1.3 ms | 13.2% |
| reconstruct | 501 | 1.0 ms | 1.3 ms | 1.6 ms | 15.2% |
| outbox_commit | 501 | 3.8 ms | 6.0 ms | 6.5 ms | 54.1% |
| drain | 501 | 0.3 ms | 0.3 ms | 0.4 ms | 4.0% |
| publish | 501 | 0.5 ms | 0.7 ms | 0.8 ms | 7.3% |
| store | 501 | 0.4 ms | 0.6 ms | 0.7 ms | 6.1% |
| **pipeline** | 501 | 7.0 ms | 9.2 ms | 10.1 ms | 100% |

Pipeline p50 7.0 ms of end-to-end p50 11.7 ms — the decomposition accounts for about 60% of the measured latency; the remaining 4.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.3 ms | 11.0% |
| reconstruct | 500 | 1.0 ms | 1.4 ms | 1.7 ms | 12.7% |
| outbox_commit | 500 | 5.0 ms | 7.9 ms | 9.3 ms | 58.2% |
| drain | 500 | 0.3 ms | 1.6 ms | 2.0 ms | 7.8% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 5.6% |
| store | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 4.7% |
| **pipeline** | 500 | 8.3 ms | 11.4 ms | 12.7 ms | 100% |

Pipeline p50 8.3 ms of end-to-end p50 16.2 ms — the decomposition accounts for about 51% of the measured latency; the remaining 8.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.0 ms | 1.1 ms | 11.6% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.5 ms | 13.2% |
| outbox_commit | 500 | 4.6 ms | 7.4 ms | 8.4 ms | 57.6% |
| drain | 500 | 0.3 ms | 1.4 ms | 1.8 ms | 6.9% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 5.8% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 4.9% |
| **pipeline** | 500 | 7.7 ms | 10.8 ms | 11.7 ms | 100% |

Pipeline p50 7.7 ms of end-to-end p50 15.4 ms — the decomposition accounts for about 50% of the measured latency; the remaining 7.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.3 ms | 11.7% |
| reconstruct | 500 | 1.0 ms | 1.4 ms | 1.7 ms | 13.5% |
| outbox_commit | 500 | 4.6 ms | 7.6 ms | 9.5 ms | 57.9% |
| drain | 500 | 0.3 ms | 1.4 ms | 2.1 ms | 7.1% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 5.3% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 4.5% |
| **pipeline** | 500 | 7.8 ms | 11.1 ms | 13.2 ms | 100% |

Pipeline p50 7.8 ms of end-to-end p50 15.4 ms — the decomposition accounts for about 51% of the measured latency; the remaining 7.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.2 ms | 12.0% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.8 ms | 13.8% |
| outbox_commit | 500 | 4.5 ms | 7.3 ms | 8.2 ms | 58.7% |
| drain | 500 | 0.3 ms | 1.2 ms | 1.5 ms | 6.1% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 5.2% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 4.3% |
| **pipeline** | 500 | 7.4 ms | 10.4 ms | 11.1 ms | 100% |

Pipeline p50 7.4 ms of end-to-end p50 14.7 ms — the decomposition accounts for about 51% of the measured latency; the remaining 7.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.4 ms | 12.2% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.6 ms | 14.1% |
| outbox_commit | 500 | 4.5 ms | 7.4 ms | 8.9 ms | 58.1% |
| drain | 500 | 0.3 ms | 1.2 ms | 1.7 ms | 6.0% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 5.2% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 4.3% |
| **pipeline** | 500 | 7.4 ms | 10.6 ms | 12.0 ms | 100% |

Pipeline p50 7.4 ms of end-to-end p50 14.2 ms — the decomposition accounts for about 52% of the measured latency; the remaining 6.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-16T21:19:38Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 501 | 501 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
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
| 1 | adapter | 1000 | 15.5 ms | 35.7 ms | 107.2 ms | 4.3 ms | 127.0 ms | 0 | 0 | 1.8 ms |
| 1 | adapter | 500 | 12.0 ms | 16.4 ms | 18.5 ms | 4.3 ms | 21.8 ms | 0 | 0 | 2.0 ms |
| 2 | adapter | 500 | 16.1 ms | 101.8 ms | 121.9 ms | 6.6 ms | 128.9 ms | 0 | 0 | 1.6 ms |
| 5 | adapter | 500 | 15.6 ms | 19.5 ms | 21.8 ms | 7.5 ms | 24.1 ms | 0 | 0 | 1.7 ms |
| 10 | adapter | 500 | 15.5 ms | 21.4 ms | 48.2 ms | 4.5 ms | 61.6 ms | 0 | 0 | 1.7 ms |
| 20 | adapter | 500 | 14.6 ms | 18.9 ms | 20.7 ms | 3.0 ms | 21.4 ms | 0 | 0 | 1.6 ms |
| 50 | adapter | 500 | 14.0 ms | 19.2 ms | 21.1 ms | 4.3 ms | 24.8 ms | 0 | 0 | 1.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 1.1 ms | 2.2 ms | 2.8 ms | 15.5% |
| reconstruct | 1000 | 1.0 ms | 1.4 ms | 1.7 ms | 13.2% |
| outbox_commit | 1000 | 4.4 ms | 7.7 ms | 10.7 ms | 52.9% |
| drain | 1000 | 0.3 ms | 1.8 ms | 5.6 ms | 5.3% |
| publish | 1000 | 0.6 ms | 0.9 ms | 1.2 ms | 7.1% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.2 ms | 6.0% |
| **pipeline** | 1000 | 8.1 ms | 12.3 ms | 20.7 ms | 100% |

Pipeline p50 8.1 ms of end-to-end p50 15.5 ms — the decomposition accounts for about 52% of the measured latency; the remaining 7.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 501 | 0.9 ms | 1.1 ms | 1.3 ms | 12.9% |
| reconstruct | 501 | 1.0 ms | 1.4 ms | 1.9 ms | 15.3% |
| outbox_commit | 501 | 4.0 ms | 6.0 ms | 6.8 ms | 54.6% |
| drain | 501 | 0.3 ms | 0.3 ms | 0.4 ms | 4.0% |
| publish | 501 | 0.5 ms | 0.7 ms | 1.0 ms | 7.3% |
| store | 501 | 0.4 ms | 0.5 ms | 0.7 ms | 5.8% |
| **pipeline** | 501 | 7.1 ms | 9.4 ms | 10.3 ms | 100% |

Pipeline p50 7.1 ms of end-to-end p50 12.0 ms — the decomposition accounts for about 59% of the measured latency; the remaining 4.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.2 ms | 11.2% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.4 ms | 12.8% |
| outbox_commit | 500 | 4.7 ms | 7.7 ms | 8.3 ms | 58.0% |
| drain | 500 | 0.3 ms | 1.5 ms | 1.8 ms | 7.5% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 5.6% |
| store | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 4.8% |
| **pipeline** | 500 | 7.9 ms | 10.9 ms | 11.7 ms | 100% |

Pipeline p50 7.9 ms of end-to-end p50 16.1 ms — the decomposition accounts for about 49% of the measured latency; the remaining 8.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.3 ms | 11.5% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.5 ms | 13.2% |
| outbox_commit | 500 | 4.7 ms | 7.7 ms | 8.8 ms | 57.8% |
| drain | 500 | 0.3 ms | 1.5 ms | 1.7 ms | 7.2% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 5.5% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 4.7% |
| **pipeline** | 500 | 8.0 ms | 11.2 ms | 11.8 ms | 100% |

Pipeline p50 8.0 ms of end-to-end p50 15.6 ms — the decomposition accounts for about 51% of the measured latency; the remaining 7.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.3 ms | 11.4% |
| reconstruct | 500 | 1.0 ms | 1.5 ms | 1.9 ms | 13.3% |
| outbox_commit | 500 | 4.6 ms | 7.5 ms | 8.5 ms | 55.9% |
| drain | 500 | 0.3 ms | 1.7 ms | 31.4 ms | 9.3% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 5.5% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 4.5% |
| **pipeline** | 500 | 8.0 ms | 11.7 ms | 38.8 ms | 100% |

Pipeline p50 8.0 ms of end-to-end p50 15.5 ms — the decomposition accounts for about 52% of the measured latency; the remaining 7.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.1 ms | 1.2 ms | 12.0% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.6 ms | 13.8% |
| outbox_commit | 500 | 4.5 ms | 7.0 ms | 7.8 ms | 58.8% |
| drain | 500 | 0.3 ms | 1.2 ms | 1.5 ms | 5.7% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 5.2% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 4.4% |
| **pipeline** | 500 | 7.4 ms | 10.3 ms | 11.0 ms | 100% |

Pipeline p50 7.4 ms of end-to-end p50 14.6 ms — the decomposition accounts for about 51% of the measured latency; the remaining 7.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.9 ms | 1.0 ms | 1.2 ms | 12.0% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.6 ms | 13.7% |
| outbox_commit | 500 | 4.6 ms | 7.6 ms | 8.7 ms | 59.2% |
| drain | 500 | 0.3 ms | 1.1 ms | 1.4 ms | 5.5% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 5.2% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 4.3% |
| **pipeline** | 500 | 7.5 ms | 10.7 ms | 12.0 ms | 100% |

Pipeline p50 7.5 ms of end-to-end p50 14.0 ms — the decomposition accounts for about 53% of the measured latency; the remaining 6.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

