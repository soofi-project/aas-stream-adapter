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

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-17T17:07:34Z.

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
| 1 | adapter | 1000 | 236.8 ms | 316.8 ms | 324.5 ms | 12.7 ms | 327.5 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 73.1 ms | 121.3 ms | 131.0 ms | 4.0 ms | 133.6 ms | 0 | 0 | 0.2 ms |
| 2 | adapter | 500 | 187.2 ms | 257.3 ms | 264.6 ms | 2.1 ms | 265.5 ms | 0 | 0 | 0.2 ms |
| 5 | adapter | 500 | 176.2 ms | 230.5 ms | 234.3 ms | 8.9 ms | 235.5 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 139.2 ms | 186.8 ms | 198.1 ms | 1.9 ms | 200.1 ms | 0 | 0 | 0.2 ms |
| 20 | adapter | 500 | 123.9 ms | 174.4 ms | 183.1 ms | 1.7 ms | 185.1 ms | 0 | 0 | 0.2 ms |
| 50 | adapter | 500 | 37.6 ms | 66.8 ms | 76.2 ms | 1.7 ms | 79.7 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.7 ms | 1.0 ms | 1.3 ms | 1.4% |
| reconstruct | 1000 | 0.5 ms | 1.0 ms | 1.3 ms | 1.3% |
| outbox_commit | 1000 | 31.8 ms | 77.1 ms | 83.8 ms | 57.4% |
| drain | 1000 | 17.3 ms | 39.9 ms | 51.7 ms | 38.4% |
| publish | 1000 | 0.3 ms | 0.6 ms | 0.9 ms | 0.8% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.8 ms | 0.7% |
| **pipeline** | 1000 | 55.7 ms | 84.2 ms | 87.3 ms | 100% |

Pipeline p50 55.7 ms of end-to-end p50 236.8 ms — the decomposition accounts for about 24% of the measured latency; the remaining 181.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 0.9 ms | 1.1 ms | 2.6% |
| reconstruct | 500 | 0.5 ms | 0.8 ms | 1.1 ms | 2.5% |
| outbox_commit | 500 | 17.1 ms | 51.5 ms | 62.5 ms | 58.8% |
| drain | 500 | 7.9 ms | 20.2 ms | 23.0 ms | 33.8% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.8 ms | 1.3% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 1.0% |
| **pipeline** | 500 | 28.7 ms | 57.0 ms | 65.7 ms | 100% |

Pipeline p50 28.7 ms of end-to-end p50 73.1 ms — the decomposition accounts for about 39% of the measured latency; the remaining 44.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.1 ms | 2.0% |
| reconstruct | 500 | 0.5 ms | 0.9 ms | 1.2 ms | 1.9% |
| outbox_commit | 500 | 27.1 ms | 66.2 ms | 75.9 ms | 60.0% |
| drain | 500 | 11.5 ms | 26.7 ms | 31.3 ms | 34.6% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 0.9% |
| store | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 0.7% |
| **pipeline** | 500 | 44.0 ms | 70.5 ms | 79.4 ms | 100% |

Pipeline p50 44.0 ms of end-to-end p50 187.2 ms — the decomposition accounts for about 24% of the measured latency; the remaining 143.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.1 ms | 1.9% |
| reconstruct | 500 | 0.5 ms | 1.0 ms | 1.6 ms | 2.0% |
| outbox_commit | 500 | 27.6 ms | 68.8 ms | 75.9 ms | 61.4% |
| drain | 500 | 11.6 ms | 25.7 ms | 28.1 ms | 33.3% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 0.7% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 0.7% |
| **pipeline** | 500 | 44.1 ms | 74.0 ms | 79.8 ms | 100% |

Pipeline p50 44.1 ms of end-to-end p50 176.2 ms — the decomposition accounts for about 25% of the measured latency; the remaining 132.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 1.0 ms | 1.2 ms | 2.9% |
| reconstruct | 500 | 0.5 ms | 1.0 ms | 1.3 ms | 2.9% |
| outbox_commit | 500 | 22.5 ms | 66.0 ms | 73.9 ms | 58.7% |
| drain | 500 | 10.1 ms | 25.0 ms | 33.9 ms | 33.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 1.2% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 1.1% |
| **pipeline** | 500 | 40.4 ms | 71.0 ms | 77.3 ms | 100% |

Pipeline p50 40.4 ms of end-to-end p50 139.2 ms — the decomposition accounts for about 29% of the measured latency; the remaining 98.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 0.8 ms | 1.2 ms | 3.9% |
| reconstruct | 500 | 0.5 ms | 0.8 ms | 1.2 ms | 3.6% |
| outbox_commit | 500 | 19.8 ms | 61.5 ms | 68.3 ms | 58.4% |
| drain | 500 | 8.2 ms | 21.6 ms | 23.7 ms | 31.4% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 1.5% |
| store | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 1.3% |
| **pipeline** | 500 | 34.6 ms | 66.2 ms | 71.7 ms | 100% |

Pipeline p50 34.6 ms of end-to-end p50 123.9 ms — the decomposition accounts for about 28% of the measured latency; the remaining 89.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 0.7 ms | 1.0 ms | 7.8% |
| reconstruct | 500 | 0.5 ms | 0.8 ms | 1.2 ms | 7.2% |
| outbox_commit | 500 | 6.8 ms | 25.8 ms | 34.8 ms | 52.8% |
| drain | 500 | 2.7 ms | 10.2 ms | 12.7 ms | 26.9% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 2.9% |
| store | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 2.4% |
| **pipeline** | 500 | 13.8 ms | 30.4 ms | 38.2 ms | 100% |

Pipeline p50 13.8 ms of end-to-end p50 37.6 ms — the decomposition accounts for about 37% of the measured latency; the remaining 23.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 6; duplicate commit keys 0.

## postgres-kafka-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-17T17:20:57Z.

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
| 1 | adapter | 1000 | 217.7 ms | 280.4 ms | 324.1 ms | 13.5 ms | 334.6 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 48.4 ms | 81.0 ms | 89.2 ms | 9.7 ms | 91.7 ms | 0 | 0 | 0.2 ms |
| 2 | adapter | 500 | 207.5 ms | 266.2 ms | 274.1 ms | 3.2 ms | 275.5 ms | 0 | 0 | 0.2 ms |
| 5 | adapter | 500 | 155.8 ms | 209.4 ms | 219.3 ms | 2.1 ms | 221.5 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 159.9 ms | 224.0 ms | 231.4 ms | 3.4 ms | 233.9 ms | 0 | 0 | 0.2 ms |
| 20 | adapter | 500 | 120.8 ms | 174.2 ms | 182.8 ms | 1.7 ms | 184.9 ms | 0 | 0 | 0.2 ms |
| 50 | adapter | 500 | 46.9 ms | 107.2 ms | 117.4 ms | 1.8 ms | 119.4 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.7 ms | 1.0 ms | 1.2 ms | 1.3% |
| reconstruct | 1000 | 0.6 ms | 0.9 ms | 1.5 ms | 1.2% |
| outbox_commit | 1000 | 32.3 ms | 76.8 ms | 85.0 ms | 55.7% |
| drain | 1000 | 19.7 ms | 43.3 ms | 59.9 ms | 40.4% |
| publish | 1000 | 0.3 ms | 0.6 ms | 1.0 ms | 0.7% |
| store | 1000 | 0.3 ms | 0.6 ms | 0.9 ms | 0.7% |
| **pipeline** | 1000 | 59.0 ms | 85.4 ms | 91.3 ms | 100% |

Pipeline p50 59.0 ms of end-to-end p50 217.7 ms — the decomposition accounts for about 27% of the measured latency; the remaining 158.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 0.8 ms | 1.1 ms | 3.1% |
| reconstruct | 500 | 0.5 ms | 0.9 ms | 1.3 ms | 3.1% |
| outbox_commit | 500 | 11.7 ms | 31.8 ms | 41.3 ms | 56.3% |
| drain | 500 | 5.9 ms | 15.4 ms | 19.7 ms | 34.9% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.7 ms | 1.4% |
| store | 500 | 0.2 ms | 0.4 ms | 0.4 ms | 1.3% |
| **pipeline** | 500 | 20.5 ms | 37.2 ms | 46.3 ms | 100% |

Pipeline p50 20.5 ms of end-to-end p50 48.4 ms — the decomposition accounts for about 42% of the measured latency; the remaining 28.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 1.0 ms | 1.2 ms | 2.0% |
| reconstruct | 500 | 0.5 ms | 0.9 ms | 1.3 ms | 1.8% |
| outbox_commit | 500 | 28.2 ms | 70.8 ms | 80.7 ms | 59.9% |
| drain | 500 | 12.2 ms | 30.0 ms | 33.3 ms | 34.7% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 0.9% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 0.7% |
| **pipeline** | 500 | 46.3 ms | 78.7 ms | 85.8 ms | 100% |

Pipeline p50 46.3 ms of end-to-end p50 207.5 ms — the decomposition accounts for about 22% of the measured latency; the remaining 161.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.1 ms | 2.7% |
| reconstruct | 500 | 0.5 ms | 0.9 ms | 1.2 ms | 2.6% |
| outbox_commit | 500 | 25.9 ms | 65.3 ms | 75.4 ms | 60.0% |
| drain | 500 | 10.9 ms | 25.8 ms | 29.2 ms | 32.7% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 1.1% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 0.9% |
| **pipeline** | 500 | 42.8 ms | 70.7 ms | 79.3 ms | 100% |

Pipeline p50 42.8 ms of end-to-end p50 155.8 ms — the decomposition accounts for about 27% of the measured latency; the remaining 113.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.3 ms | 2.0% |
| reconstruct | 500 | 0.6 ms | 1.0 ms | 1.5 ms | 2.3% |
| outbox_commit | 500 | 26.2 ms | 68.8 ms | 77.2 ms | 60.6% |
| drain | 500 | 11.0 ms | 27.0 ms | 33.9 ms | 33.5% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.8% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 0.7% |
| **pipeline** | 500 | 42.4 ms | 74.6 ms | 81.6 ms | 100% |

Pipeline p50 42.4 ms of end-to-end p50 159.9 ms — the decomposition accounts for about 27% of the measured latency; the remaining 117.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.1 ms | 3.4% |
| reconstruct | 500 | 0.5 ms | 0.9 ms | 1.2 ms | 3.3% |
| outbox_commit | 500 | 21.0 ms | 63.4 ms | 70.8 ms | 57.4% |
| drain | 500 | 9.9 ms | 25.7 ms | 28.3 ms | 33.4% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 1.3% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 1.2% |
| **pipeline** | 500 | 38.1 ms | 68.8 ms | 75.0 ms | 100% |

Pipeline p50 38.1 ms of end-to-end p50 120.8 ms — the decomposition accounts for about 32% of the measured latency; the remaining 82.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 0.9 ms | 1.2 ms | 6.9% |
| reconstruct | 500 | 0.5 ms | 0.9 ms | 1.2 ms | 6.5% |
| outbox_commit | 500 | 8.9 ms | 41.0 ms | 55.0 ms | 53.6% |
| drain | 500 | 3.5 ms | 16.3 ms | 21.7 ms | 27.7% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 2.9% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 2.4% |
| **pipeline** | 500 | 17.6 ms | 48.8 ms | 60.3 ms | 100% |

Pipeline p50 17.6 ms of end-to-end p50 46.9 ms — the decomposition accounts for about 38% of the measured latency; the remaining 29.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 6; duplicate commit keys 0.

## postgres-kafka-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-17T17:34:35Z.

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
| 1 | adapter | 1000 | 243.0 ms | 342.4 ms | 386.9 ms | 9.0 ms | 398.2 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 132.9 ms | 205.1 ms | 225.9 ms | 4.0 ms | 230.5 ms | 0 | 0 | 0.2 ms |
| 2 | adapter | 500 | 178.1 ms | 241.0 ms | 247.2 ms | 2.4 ms | 248.7 ms | 0 | 0 | 0.2 ms |
| 5 | adapter | 500 | 144.1 ms | 208.2 ms | 216.5 ms | 8.7 ms | 218.6 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 132.9 ms | 205.3 ms | 223.6 ms | 1.8 ms | 227.7 ms | 0 | 0 | 0.2 ms |
| 20 | adapter | 500 | 129.5 ms | 202.8 ms | 213.7 ms | 1.7 ms | 217.2 ms | 0 | 0 | 0.2 ms |
| 50 | adapter | 500 | 71.7 ms | 129.6 ms | 137.7 ms | 1.8 ms | 140.2 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.7 ms | 1.0 ms | 1.4 ms | 1.5% |
| reconstruct | 1000 | 0.5 ms | 1.0 ms | 1.4 ms | 1.4% |
| outbox_commit | 1000 | 30.9 ms | 76.0 ms | 85.4 ms | 58.7% |
| drain | 1000 | 15.5 ms | 36.2 ms | 48.8 ms | 36.9% |
| publish | 1000 | 0.3 ms | 0.6 ms | 0.9 ms | 0.8% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.7 ms | 0.7% |
| **pipeline** | 1000 | 52.4 ms | 83.7 ms | 90.1 ms | 100% |

Pipeline p50 52.4 ms of end-to-end p50 243.0 ms — the decomposition accounts for about 22% of the measured latency; the remaining 190.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.1 ms | 2.5% |
| reconstruct | 500 | 0.6 ms | 1.0 ms | 1.3 ms | 2.5% |
| outbox_commit | 500 | 21.0 ms | 67.1 ms | 77.9 ms | 59.7% |
| drain | 500 | 9.2 ms | 26.4 ms | 29.4 ms | 33.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 1.1% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 1.0% |
| **pipeline** | 500 | 36.8 ms | 73.7 ms | 81.5 ms | 100% |

Pipeline p50 36.8 ms of end-to-end p50 132.9 ms — the decomposition accounts for about 28% of the measured latency; the remaining 96.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 1.0 ms | 1.1 ms | 2.1% |
| reconstruct | 500 | 0.5 ms | 1.0 ms | 1.2 ms | 2.0% |
| outbox_commit | 500 | 26.5 ms | 68.7 ms | 77.1 ms | 60.8% |
| drain | 500 | 11.3 ms | 26.0 ms | 29.4 ms | 33.5% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.8% |
| store | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 0.8% |
| **pipeline** | 500 | 43.5 ms | 74.1 ms | 80.6 ms | 100% |

Pipeline p50 43.5 ms of end-to-end p50 178.1 ms — the decomposition accounts for about 24% of the measured latency; the remaining 134.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 0.9 ms | 1.2 ms | 2.0% |
| reconstruct | 500 | 0.5 ms | 1.0 ms | 1.3 ms | 2.0% |
| outbox_commit | 500 | 28.1 ms | 65.8 ms | 74.5 ms | 63.7% |
| drain | 500 | 10.2 ms | 23.1 ms | 25.7 ms | 30.8% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.7% |
| store | 500 | 0.2 ms | 0.3 ms | 0.6 ms | 0.7% |
| **pipeline** | 500 | 43.3 ms | 70.1 ms | 78.5 ms | 100% |

Pipeline p50 43.3 ms of end-to-end p50 144.1 ms — the decomposition accounts for about 30% of the measured latency; the remaining 100.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 0.7 ms | 0.9 ms | 3.3% |
| reconstruct | 500 | 0.5 ms | 0.8 ms | 1.0 ms | 3.1% |
| outbox_commit | 500 | 20.1 ms | 61.6 ms | 71.1 ms | 58.3% |
| drain | 500 | 8.7 ms | 24.6 ms | 33.4 ms | 32.9% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 1.3% |
| store | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 1.1% |
| **pipeline** | 500 | 36.7 ms | 66.6 ms | 75.2 ms | 100% |

Pipeline p50 36.7 ms of end-to-end p50 132.9 ms — the decomposition accounts for about 28% of the measured latency; the remaining 96.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.8 ms | 1.1 ms | 3.2% |
| reconstruct | 500 | 0.5 ms | 0.9 ms | 1.4 ms | 3.4% |
| outbox_commit | 500 | 22.5 ms | 67.0 ms | 74.8 ms | 59.5% |
| drain | 500 | 9.2 ms | 24.9 ms | 30.5 ms | 31.6% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 1.3% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 1.1% |
| **pipeline** | 500 | 39.2 ms | 73.0 ms | 79.2 ms | 100% |

Pipeline p50 39.2 ms of end-to-end p50 129.5 ms — the decomposition accounts for about 30% of the measured latency; the remaining 90.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.1 ms | 5.7% |
| reconstruct | 500 | 0.5 ms | 0.9 ms | 1.3 ms | 5.4% |
| outbox_commit | 500 | 13.0 ms | 54.6 ms | 65.3 ms | 54.3% |
| drain | 500 | 5.6 ms | 22.8 ms | 27.2 ms | 30.4% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 2.3% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 1.9% |
| **pipeline** | 500 | 26.0 ms | 60.8 ms | 68.7 ms | 100% |

Pipeline p50 26.0 ms of end-to-end p50 71.7 ms — the decomposition accounts for about 36% of the measured latency; the remaining 45.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 6; duplicate commit keys 0.

## postgres-kafka-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-17T17:47:56Z.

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
| 1 | adapter | 1000 | 239.9 ms | 327.5 ms | 337.9 ms | 13.1 ms | 342.8 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 81.7 ms | 104.6 ms | 110.3 ms | 4.4 ms | 112.8 ms | 0 | 0 | 0.2 ms |
| 2 | adapter | 500 | 200.8 ms | 268.2 ms | 275.8 ms | 2.8 ms | 277.9 ms | 0 | 0 | 0.2 ms |
| 5 | adapter | 500 | 168.3 ms | 222.5 ms | 230.2 ms | 10.0 ms | 231.6 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 161.6 ms | 228.4 ms | 241.1 ms | 2.2 ms | 243.0 ms | 0 | 0 | 0.2 ms |
| 20 | adapter | 500 | 112.6 ms | 177.5 ms | 187.1 ms | 1.7 ms | 189.5 ms | 0 | 0 | 0.2 ms |
| 50 | adapter | 500 | 55.1 ms | 100.6 ms | 112.5 ms | 1.7 ms | 115.1 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.7 ms | 1.1 ms | 1.5 ms | 1.3% |
| reconstruct | 1000 | 0.6 ms | 1.0 ms | 1.4 ms | 1.2% |
| outbox_commit | 1000 | 32.2 ms | 78.6 ms | 87.7 ms | 55.0% |
| drain | 1000 | 20.1 ms | 49.3 ms | 58.9 ms | 40.9% |
| publish | 1000 | 0.3 ms | 0.7 ms | 1.1 ms | 0.7% |
| store | 1000 | 0.3 ms | 0.6 ms | 1.2 ms | 0.7% |
| **pipeline** | 1000 | 58.5 ms | 87.2 ms | 94.6 ms | 100% |

Pipeline p50 58.5 ms of end-to-end p50 239.9 ms — the decomposition accounts for about 24% of the measured latency; the remaining 181.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 0.8 ms | 1.0 ms | 2.4% |
| reconstruct | 500 | 0.5 ms | 0.8 ms | 1.0 ms | 2.2% |
| outbox_commit | 500 | 17.8 ms | 46.6 ms | 51.8 ms | 58.3% |
| drain | 500 | 8.6 ms | 19.7 ms | 23.6 ms | 34.9% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 1.1% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 1.1% |
| **pipeline** | 500 | 31.2 ms | 50.7 ms | 56.7 ms | 100% |

Pipeline p50 31.2 ms of end-to-end p50 81.7 ms — the decomposition accounts for about 38% of the measured latency; the remaining 50.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 1.0 ms | 1.3 ms | 1.8% |
| reconstruct | 500 | 0.5 ms | 1.0 ms | 1.3 ms | 1.8% |
| outbox_commit | 500 | 27.5 ms | 72.4 ms | 81.0 ms | 58.7% |
| drain | 500 | 13.2 ms | 31.0 ms | 35.4 ms | 36.1% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 0.8% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 0.7% |
| **pipeline** | 500 | 47.1 ms | 78.6 ms | 85.8 ms | 100% |

Pipeline p50 47.1 ms of end-to-end p50 200.8 ms — the decomposition accounts for about 23% of the measured latency; the remaining 153.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.2 ms | 1.9% |
| reconstruct | 500 | 0.5 ms | 0.9 ms | 1.4 ms | 2.0% |
| outbox_commit | 500 | 26.5 ms | 67.5 ms | 73.9 ms | 58.3% |
| drain | 500 | 13.3 ms | 30.3 ms | 32.7 ms | 36.2% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 0.9% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 0.8% |
| **pipeline** | 500 | 46.3 ms | 72.9 ms | 78.0 ms | 100% |

Pipeline p50 46.3 ms of end-to-end p50 168.3 ms — the decomposition accounts for about 27% of the measured latency; the remaining 122.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 1.0 ms | 1.3 ms | 2.4% |
| reconstruct | 500 | 0.6 ms | 1.0 ms | 1.6 ms | 2.6% |
| outbox_commit | 500 | 26.1 ms | 71.3 ms | 78.2 ms | 57.9% |
| drain | 500 | 12.0 ms | 33.5 ms | 39.6 ms | 35.0% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.7 ms | 1.1% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 1.0% |
| **pipeline** | 500 | 47.4 ms | 77.5 ms | 83.3 ms | 100% |

Pipeline p50 47.4 ms of end-to-end p50 161.6 ms — the decomposition accounts for about 29% of the measured latency; the remaining 114.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 0.9 ms | 1.2 ms | 3.8% |
| reconstruct | 500 | 0.5 ms | 0.9 ms | 1.1 ms | 3.5% |
| outbox_commit | 500 | 20.6 ms | 64.7 ms | 75.3 ms | 58.4% |
| drain | 500 | 9.0 ms | 22.9 ms | 25.8 ms | 31.5% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 1.5% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 1.3% |
| **pipeline** | 500 | 37.2 ms | 69.9 ms | 80.2 ms | 100% |

Pipeline p50 37.2 ms of end-to-end p50 112.6 ms — the decomposition accounts for about 33% of the measured latency; the remaining 75.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.2 ms | 7.3% |
| reconstruct | 500 | 0.5 ms | 0.9 ms | 1.3 ms | 6.8% |
| outbox_commit | 500 | 9.0 ms | 38.9 ms | 52.4 ms | 52.1% |
| drain | 500 | 3.8 ms | 16.1 ms | 19.4 ms | 28.4% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 2.9% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 2.4% |
| **pipeline** | 500 | 19.5 ms | 45.8 ms | 57.2 ms | 100% |

Pipeline p50 19.5 ms of end-to-end p50 55.1 ms — the decomposition accounts for about 35% of the measured latency; the remaining 35.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 6; duplicate commit keys 0.

## postgres-kafka-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-17T18:01:21Z.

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
| 1 | adapter | 1000 | 191.6 ms | 265.7 ms | 274.7 ms | 12.7 ms | 283.4 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 106.7 ms | 231.8 ms | 250.8 ms | 4.1 ms | 255.8 ms | 0 | 0 | 0.2 ms |
| 2 | adapter | 500 | 172.1 ms | 248.4 ms | 256.5 ms | 2.0 ms | 257.7 ms | 0 | 0 | 0.2 ms |
| 5 | adapter | 500 | 163.6 ms | 225.5 ms | 234.1 ms | 7.4 ms | 236.2 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 144.8 ms | 194.8 ms | 204.0 ms | 3.9 ms | 208.3 ms | 0 | 0 | 0.2 ms |
| 20 | adapter | 500 | 100.8 ms | 168.4 ms | 178.2 ms | 1.8 ms | 180.5 ms | 0 | 0 | 0.2 ms |
| 50 | adapter | 500 | 47.4 ms | 101.0 ms | 111.4 ms | 1.7 ms | 114.3 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.7 ms | 0.9 ms | 1.3 ms | 1.5% |
| reconstruct | 1000 | 0.5 ms | 0.9 ms | 1.4 ms | 1.3% |
| outbox_commit | 1000 | 31.2 ms | 73.6 ms | 81.0 ms | 57.7% |
| drain | 1000 | 17.6 ms | 36.2 ms | 44.6 ms | 38.1% |
| publish | 1000 | 0.3 ms | 0.5 ms | 0.9 ms | 0.8% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.8 ms | 0.7% |
| **pipeline** | 1000 | 54.6 ms | 81.8 ms | 85.9 ms | 100% |

Pipeline p50 54.6 ms of end-to-end p50 191.6 ms — the decomposition accounts for about 28% of the measured latency; the remaining 137.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 0.8 ms | 1.0 ms | 2.3% |
| reconstruct | 500 | 0.5 ms | 0.9 ms | 1.3 ms | 2.2% |
| outbox_commit | 500 | 21.4 ms | 60.6 ms | 67.1 ms | 59.4% |
| drain | 500 | 9.9 ms | 23.0 ms | 25.1 ms | 34.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 1.1% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 0.9% |
| **pipeline** | 500 | 37.3 ms | 65.4 ms | 70.4 ms | 100% |

Pipeline p50 37.3 ms of end-to-end p50 106.7 ms — the decomposition accounts for about 35% of the measured latency; the remaining 69.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.1 ms | 2.1% |
| reconstruct | 500 | 0.5 ms | 1.0 ms | 1.2 ms | 2.0% |
| outbox_commit | 500 | 26.9 ms | 67.7 ms | 75.1 ms | 59.9% |
| drain | 500 | 12.1 ms | 28.5 ms | 35.9 ms | 34.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.9% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 0.8% |
| **pipeline** | 500 | 45.1 ms | 73.6 ms | 79.8 ms | 100% |

Pipeline p50 45.1 ms of end-to-end p50 172.1 ms — the decomposition accounts for about 26% of the measured latency; the remaining 127.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.2 ms | 2.0% |
| reconstruct | 500 | 0.5 ms | 1.0 ms | 1.4 ms | 2.1% |
| outbox_commit | 500 | 26.5 ms | 68.4 ms | 73.7 ms | 61.9% |
| drain | 500 | 10.7 ms | 24.9 ms | 28.1 ms | 32.4% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 0.8% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 0.7% |
| **pipeline** | 500 | 43.1 ms | 72.6 ms | 76.9 ms | 100% |

Pipeline p50 43.1 ms of end-to-end p50 163.6 ms — the decomposition accounts for about 26% of the measured latency; the remaining 120.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 0.9 ms | 1.1 ms | 2.5% |
| reconstruct | 500 | 0.5 ms | 0.9 ms | 1.2 ms | 2.7% |
| outbox_commit | 500 | 25.3 ms | 64.6 ms | 71.2 ms | 61.8% |
| drain | 500 | 9.5 ms | 23.0 ms | 31.7 ms | 31.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 1.0% |
| store | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 0.9% |
| **pipeline** | 500 | 41.1 ms | 69.0 ms | 74.6 ms | 100% |

Pipeline p50 41.1 ms of end-to-end p50 144.8 ms — the decomposition accounts for about 28% of the measured latency; the remaining 103.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 0.9 ms | 1.1 ms | 3.8% |
| reconstruct | 500 | 0.5 ms | 0.9 ms | 1.1 ms | 3.5% |
| outbox_commit | 500 | 19.8 ms | 62.8 ms | 75.2 ms | 58.5% |
| drain | 500 | 8.1 ms | 23.1 ms | 29.7 ms | 31.3% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 1.6% |
| store | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 1.3% |
| **pipeline** | 500 | 35.1 ms | 68.8 ms | 80.4 ms | 100% |

Pipeline p50 35.1 ms of end-to-end p50 100.8 ms — the decomposition accounts for about 35% of the measured latency; the remaining 65.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 0.8 ms | 1.2 ms | 6.2% |
| reconstruct | 500 | 0.5 ms | 0.8 ms | 1.2 ms | 5.7% |
| outbox_commit | 500 | 11.0 ms | 40.4 ms | 51.3 ms | 56.6% |
| drain | 500 | 3.8 ms | 14.0 ms | 15.7 ms | 27.1% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 2.3% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 2.0% |
| **pipeline** | 500 | 19.2 ms | 45.4 ms | 54.1 ms | 100% |

Pipeline p50 19.2 ms of end-to-end p50 47.4 ms — the decomposition accounts for about 40% of the measured latency; the remaining 28.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 6; duplicate commit keys 0.

