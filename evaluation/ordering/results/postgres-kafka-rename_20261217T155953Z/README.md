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

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T15:59:53Z.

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
| 1 | adapter | 1000 | 278.6 ms | 380.7 ms | 401.2 ms | 10.6 ms | 411.7 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 108.1 ms | 165.5 ms | 171.9 ms | 4.2 ms | 173.2 ms | 0 | 0 | 0.2 ms |
| 2 | adapter | 500 | 197.0 ms | 272.7 ms | 279.3 ms | 3.9 ms | 279.9 ms | 0 | 0 | 0.2 ms |
| 5 | adapter | 500 | 192.4 ms | 257.6 ms | 265.6 ms | 9.2 ms | 267.2 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 130.3 ms | 202.6 ms | 211.2 ms | 2.5 ms | 212.8 ms | 0 | 0 | 0.2 ms |
| 20 | adapter | 500 | 114.1 ms | 165.0 ms | 174.8 ms | 1.8 ms | 177.5 ms | 0 | 0 | 0.2 ms |
| 50 | adapter | 500 | 48.8 ms | 112.5 ms | 121.7 ms | 1.8 ms | 125.0 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.7 ms | 1.1 ms | 1.4 ms | 1.5% |
| reconstruct | 1000 | 0.6 ms | 1.0 ms | 1.5 ms | 1.4% |
| outbox_commit | 1000 | 33.2 ms | 81.8 ms | 90.8 ms | 58.8% |
| drain | 1000 | 17.0 ms | 39.0 ms | 46.2 ms | 37.0% |
| publish | 1000 | 0.3 ms | 0.6 ms | 1.0 ms | 0.7% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.7 ms | 0.6% |
| **pipeline** | 1000 | 56.7 ms | 89.0 ms | 95.0 ms | 100% |

Pipeline p50 56.7 ms of end-to-end p50 278.6 ms — the decomposition accounts for about 20% of the measured latency; the remaining 222.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 501 | 0.6 ms | 0.9 ms | 1.1 ms | 2.4% |
| reconstruct | 501 | 0.6 ms | 1.0 ms | 1.2 ms | 2.4% |
| outbox_commit | 501 | 21.6 ms | 65.3 ms | 78.6 ms | 60.0% |
| drain | 501 | 9.5 ms | 25.6 ms | 29.6 ms | 33.3% |
| publish | 501 | 0.2 ms | 0.4 ms | 0.7 ms | 1.0% |
| store | 501 | 0.2 ms | 0.3 ms | 0.5 ms | 0.9% |
| **pipeline** | 501 | 37.5 ms | 71.9 ms | 82.1 ms | 100% |

Pipeline p50 37.5 ms of end-to-end p50 108.1 ms — the decomposition accounts for about 35% of the measured latency; the remaining 70.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.1 ms | 1.7% |
| reconstruct | 500 | 0.6 ms | 1.0 ms | 1.2 ms | 1.7% |
| outbox_commit | 500 | 30.0 ms | 69.7 ms | 77.6 ms | 59.5% |
| drain | 500 | 14.0 ms | 29.8 ms | 34.1 ms | 35.6% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.8 ms | 0.8% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 0.7% |
| **pipeline** | 500 | 49.4 ms | 75.8 ms | 82.2 ms | 100% |

Pipeline p50 49.4 ms of end-to-end p50 197.0 ms — the decomposition accounts for about 25% of the measured latency; the remaining 147.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.8 ms | 1.4 ms | 1.7% |
| reconstruct | 500 | 0.6 ms | 1.0 ms | 1.4 ms | 1.9% |
| outbox_commit | 500 | 28.8 ms | 71.4 ms | 78.9 ms | 61.9% |
| drain | 500 | 11.7 ms | 27.5 ms | 30.4 ms | 33.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.7% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 0.6% |
| **pipeline** | 500 | 46.1 ms | 77.1 ms | 84.3 ms | 100% |

Pipeline p50 46.1 ms of end-to-end p50 192.4 ms — the decomposition accounts for about 24% of the measured latency; the remaining 146.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 0.9 ms | 1.1 ms | 3.0% |
| reconstruct | 500 | 0.5 ms | 1.0 ms | 1.2 ms | 3.0% |
| outbox_commit | 500 | 23.5 ms | 65.5 ms | 71.6 ms | 60.3% |
| drain | 500 | 9.5 ms | 24.8 ms | 29.9 ms | 31.7% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 1.1% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 0.9% |
| **pipeline** | 500 | 39.9 ms | 70.0 ms | 76.1 ms | 100% |

Pipeline p50 39.9 ms of end-to-end p50 130.3 ms — the decomposition accounts for about 31% of the measured latency; the remaining 90.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.1 ms | 3.9% |
| reconstruct | 500 | 0.5 ms | 0.9 ms | 1.5 ms | 4.0% |
| outbox_commit | 500 | 20.0 ms | 63.9 ms | 72.5 ms | 60.0% |
| drain | 500 | 7.6 ms | 20.1 ms | 22.7 ms | 29.5% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.6 ms | 1.4% |
| store | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 1.2% |
| **pipeline** | 500 | 34.3 ms | 69.0 ms | 77.1 ms | 100% |

Pipeline p50 34.3 ms of end-to-end p50 114.1 ms — the decomposition accounts for about 30% of the measured latency; the remaining 79.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.1 ms | 7.6% |
| reconstruct | 500 | 0.6 ms | 1.0 ms | 1.3 ms | 7.6% |
| outbox_commit | 500 | 9.2 ms | 41.6 ms | 58.0 ms | 52.5% |
| drain | 500 | 3.7 ms | 15.3 ms | 18.3 ms | 27.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 2.8% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 2.3% |
| **pipeline** | 500 | 18.5 ms | 48.3 ms | 62.5 ms | 100% |

Pipeline p50 18.5 ms of end-to-end p50 48.8 ms — the decomposition accounts for about 38% of the measured latency; the remaining 30.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T16:13:42Z.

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
| 1 | adapter | 1000 | 252.3 ms | 351.5 ms | 362.9 ms | 9.0 ms | 367.2 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 100.1 ms | 168.6 ms | 192.4 ms | 5.1 ms | 198.2 ms | 0 | 0 | 0.2 ms |
| 2 | adapter | 500 | 221.5 ms | 314.2 ms | 323.0 ms | 12.2 ms | 323.8 ms | 0 | 0 | 0.2 ms |
| 5 | adapter | 500 | 208.3 ms | 253.9 ms | 270.8 ms | 2.3 ms | 274.5 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 131.9 ms | 188.2 ms | 196.6 ms | 1.9 ms | 198.4 ms | 0 | 0 | 0.2 ms |
| 20 | adapter | 500 | 90.0 ms | 166.3 ms | 175.9 ms | 2.0 ms | 178.0 ms | 0 | 0 | 0.2 ms |
| 50 | adapter | 500 | 57.9 ms | 97.1 ms | 106.9 ms | 1.7 ms | 110.4 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.7 ms | 1.0 ms | 1.3 ms | 1.4% |
| reconstruct | 1000 | 0.6 ms | 1.0 ms | 1.4 ms | 1.4% |
| outbox_commit | 1000 | 34.3 ms | 78.2 ms | 85.9 ms | 57.3% |
| drain | 1000 | 19.0 ms | 41.5 ms | 55.1 ms | 38.3% |
| publish | 1000 | 0.3 ms | 0.7 ms | 1.0 ms | 0.8% |
| store | 1000 | 0.3 ms | 0.6 ms | 0.9 ms | 0.8% |
| **pipeline** | 1000 | 59.4 ms | 85.8 ms | 90.9 ms | 100% |

Pipeline p50 59.4 ms of end-to-end p50 252.3 ms — the decomposition accounts for about 24% of the measured latency; the remaining 192.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 501 | 0.6 ms | 1.0 ms | 1.3 ms | 2.3% |
| reconstruct | 501 | 0.6 ms | 1.0 ms | 1.2 ms | 2.3% |
| outbox_commit | 501 | 20.7 ms | 54.3 ms | 66.7 ms | 57.6% |
| drain | 501 | 10.3 ms | 24.5 ms | 28.1 ms | 35.4% |
| publish | 501 | 0.3 ms | 0.5 ms | 0.8 ms | 1.3% |
| store | 501 | 0.2 ms | 0.4 ms | 0.6 ms | 1.0% |
| **pipeline** | 501 | 35.8 ms | 61.9 ms | 70.3 ms | 100% |

Pipeline p50 35.8 ms of end-to-end p50 100.1 ms — the decomposition accounts for about 36% of the measured latency; the remaining 64.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 1.0 ms | 1.2 ms | 1.3% |
| reconstruct | 500 | 0.6 ms | 1.1 ms | 1.5 ms | 1.5% |
| outbox_commit | 500 | 32.8 ms | 74.5 ms | 82.2 ms | 59.1% |
| drain | 500 | 16.6 ms | 31.3 ms | 34.3 ms | 36.9% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.7 ms | 0.6% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.6% |
| **pipeline** | 500 | 52.6 ms | 80.6 ms | 88.3 ms | 100% |

Pipeline p50 52.6 ms of end-to-end p50 221.5 ms — the decomposition accounts for about 24% of the measured latency; the remaining 168.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.2 ms | 2.2% |
| reconstruct | 500 | 0.6 ms | 1.0 ms | 1.3 ms | 2.3% |
| outbox_commit | 500 | 28.8 ms | 69.8 ms | 77.0 ms | 61.2% |
| drain | 500 | 11.4 ms | 26.1 ms | 28.9 ms | 32.4% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.6 ms | 1.0% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.9% |
| **pipeline** | 500 | 44.9 ms | 74.7 ms | 80.5 ms | 100% |

Pipeline p50 44.9 ms of end-to-end p50 208.3 ms — the decomposition accounts for about 22% of the measured latency; the remaining 163.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 0.9 ms | 1.1 ms | 2.8% |
| reconstruct | 500 | 0.5 ms | 0.9 ms | 1.3 ms | 2.9% |
| outbox_commit | 500 | 24.4 ms | 64.6 ms | 69.7 ms | 59.6% |
| drain | 500 | 10.7 ms | 25.1 ms | 27.7 ms | 32.7% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 1.1% |
| store | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 0.9% |
| **pipeline** | 500 | 40.3 ms | 70.1 ms | 72.7 ms | 100% |

Pipeline p50 40.3 ms of end-to-end p50 131.9 ms — the decomposition accounts for about 31% of the measured latency; the remaining 91.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 0.8 ms | 1.1 ms | 3.8% |
| reconstruct | 500 | 0.5 ms | 1.0 ms | 1.2 ms | 3.9% |
| outbox_commit | 500 | 17.3 ms | 64.0 ms | 77.0 ms | 58.9% |
| drain | 500 | 7.1 ms | 21.9 ms | 24.6 ms | 30.7% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 1.5% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 1.3% |
| **pipeline** | 500 | 30.7 ms | 70.7 ms | 80.6 ms | 100% |

Pipeline p50 30.7 ms of end-to-end p50 90.0 ms — the decomposition accounts for about 34% of the measured latency; the remaining 59.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 0.8 ms | 1.1 ms | 7.1% |
| reconstruct | 500 | 0.5 ms | 1.0 ms | 1.8 ms | 7.6% |
| outbox_commit | 500 | 10.2 ms | 40.4 ms | 50.3 ms | 54.2% |
| drain | 500 | 3.8 ms | 13.3 ms | 17.1 ms | 26.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 2.7% |
| store | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 2.3% |
| **pipeline** | 500 | 20.1 ms | 45.0 ms | 53.6 ms | 100% |

Pipeline p50 20.1 ms of end-to-end p50 57.9 ms — the decomposition accounts for about 35% of the measured latency; the remaining 37.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T16:27:15Z.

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
| 1 | adapter | 1000 | 244.3 ms | 327.8 ms | 336.1 ms | 8.8 ms | 341.5 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 87.9 ms | 139.4 ms | 151.8 ms | 4.1 ms | 155.2 ms | 0 | 0 | 0.2 ms |
| 2 | adapter | 500 | 197.7 ms | 261.1 ms | 269.3 ms | 2.9 ms | 271.8 ms | 0 | 0 | 0.2 ms |
| 5 | adapter | 500 | 184.6 ms | 248.3 ms | 257.3 ms | 11.5 ms | 259.7 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 158.2 ms | 226.2 ms | 232.1 ms | 1.8 ms | 233.5 ms | 0 | 0 | 0.2 ms |
| 20 | adapter | 500 | 111.8 ms | 166.0 ms | 174.5 ms | 1.9 ms | 176.6 ms | 0 | 0 | 0.2 ms |
| 50 | adapter | 500 | 46.8 ms | 95.6 ms | 107.7 ms | 1.8 ms | 110.4 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.7 ms | 1.0 ms | 1.3 ms | 1.5% |
| reconstruct | 1000 | 0.6 ms | 1.0 ms | 1.4 ms | 1.5% |
| outbox_commit | 1000 | 33.1 ms | 79.4 ms | 88.1 ms | 58.8% |
| drain | 1000 | 16.6 ms | 36.0 ms | 41.6 ms | 36.7% |
| publish | 1000 | 0.3 ms | 0.5 ms | 0.9 ms | 0.8% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 0.7% |
| **pipeline** | 1000 | 55.8 ms | 85.1 ms | 93.0 ms | 100% |

Pipeline p50 55.8 ms of end-to-end p50 244.3 ms — the decomposition accounts for about 23% of the measured latency; the remaining 188.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 501 | 0.5 ms | 1.0 ms | 1.2 ms | 2.2% |
| reconstruct | 501 | 0.5 ms | 1.0 ms | 1.4 ms | 2.2% |
| outbox_commit | 501 | 20.1 ms | 56.8 ms | 72.1 ms | 56.4% |
| drain | 501 | 11.3 ms | 26.8 ms | 29.8 ms | 37.2% |
| publish | 501 | 0.2 ms | 0.5 ms | 0.7 ms | 1.1% |
| store | 501 | 0.2 ms | 0.4 ms | 0.5 ms | 0.9% |
| **pipeline** | 501 | 36.9 ms | 65.4 ms | 75.9 ms | 100% |

Pipeline p50 36.9 ms of end-to-end p50 87.9 ms — the decomposition accounts for about 42% of the measured latency; the remaining 51.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 1.0 ms | 1.3 ms | 1.9% |
| reconstruct | 500 | 0.6 ms | 1.0 ms | 1.3 ms | 1.9% |
| outbox_commit | 500 | 29.6 ms | 70.9 ms | 81.0 ms | 61.3% |
| drain | 500 | 11.8 ms | 27.7 ms | 30.9 ms | 33.4% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.8% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 0.7% |
| **pipeline** | 500 | 46.8 ms | 78.0 ms | 86.7 ms | 100% |

Pipeline p50 46.8 ms of end-to-end p50 197.7 ms — the decomposition accounts for about 24% of the measured latency; the remaining 150.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.2 ms | 1.8% |
| reconstruct | 500 | 0.6 ms | 1.1 ms | 1.5 ms | 1.9% |
| outbox_commit | 500 | 28.2 ms | 70.8 ms | 80.2 ms | 61.5% |
| drain | 500 | 11.5 ms | 26.8 ms | 30.8 ms | 33.5% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.7 ms | 0.7% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 0.6% |
| **pipeline** | 500 | 44.3 ms | 76.6 ms | 84.2 ms | 100% |

Pipeline p50 44.3 ms of end-to-end p50 184.6 ms — the decomposition accounts for about 24% of the measured latency; the remaining 140.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.2 ms | 2.6% |
| reconstruct | 500 | 0.5 ms | 1.0 ms | 1.3 ms | 2.7% |
| outbox_commit | 500 | 26.5 ms | 67.3 ms | 73.0 ms | 59.9% |
| drain | 500 | 11.4 ms | 27.0 ms | 32.5 ms | 32.8% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 1.1% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 1.0% |
| **pipeline** | 500 | 43.3 ms | 72.3 ms | 76.6 ms | 100% |

Pipeline p50 43.3 ms of end-to-end p50 158.2 ms — the decomposition accounts for about 27% of the measured latency; the remaining 114.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 0.9 ms | 1.1 ms | 3.5% |
| reconstruct | 500 | 0.5 ms | 1.0 ms | 1.4 ms | 3.8% |
| outbox_commit | 500 | 21.3 ms | 62.9 ms | 69.4 ms | 58.4% |
| drain | 500 | 9.6 ms | 21.8 ms | 23.8 ms | 31.9% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 1.3% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 1.2% |
| **pipeline** | 500 | 37.2 ms | 68.2 ms | 74.0 ms | 100% |

Pipeline p50 37.2 ms of end-to-end p50 111.8 ms — the decomposition accounts for about 33% of the measured latency; the remaining 74.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 0.9 ms | 1.1 ms | 7.4% |
| reconstruct | 500 | 0.5 ms | 0.9 ms | 1.1 ms | 7.4% |
| outbox_commit | 500 | 8.8 ms | 37.8 ms | 52.4 ms | 53.9% |
| drain | 500 | 3.5 ms | 12.0 ms | 16.6 ms | 26.4% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.6 ms | 2.7% |
| store | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 2.3% |
| **pipeline** | 500 | 16.6 ms | 44.2 ms | 57.0 ms | 100% |

Pipeline p50 16.6 ms of end-to-end p50 46.8 ms — the decomposition accounts for about 36% of the measured latency; the remaining 30.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T16:40:44Z.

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
| 1 | adapter | 1000 | 244.4 ms | 361.9 ms | 384.7 ms | 13.9 ms | 398.2 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 110.7 ms | 164.5 ms | 173.4 ms | 8.0 ms | 175.6 ms | 0 | 0 | 0.2 ms |
| 2 | adapter | 500 | 198.0 ms | 280.4 ms | 284.4 ms | 3.3 ms | 286.1 ms | 0 | 0 | 0.2 ms |
| 5 | adapter | 500 | 202.5 ms | 277.6 ms | 287.1 ms | 7.7 ms | 289.6 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 178.1 ms | 255.7 ms | 264.3 ms | 2.2 ms | 266.6 ms | 0 | 0 | 0.2 ms |
| 20 | adapter | 500 | 114.8 ms | 180.3 ms | 186.2 ms | 1.7 ms | 187.2 ms | 0 | 0 | 0.2 ms |
| 50 | adapter | 500 | 53.7 ms | 89.7 ms | 101.0 ms | 1.7 ms | 103.5 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.7 ms | 1.0 ms | 1.2 ms | 1.3% |
| reconstruct | 1000 | 0.6 ms | 1.1 ms | 1.5 ms | 1.3% |
| outbox_commit | 1000 | 33.7 ms | 78.1 ms | 90.1 ms | 57.0% |
| drain | 1000 | 19.2 ms | 41.1 ms | 50.6 ms | 39.1% |
| publish | 1000 | 0.3 ms | 0.6 ms | 0.9 ms | 0.7% |
| store | 1000 | 0.3 ms | 0.6 ms | 0.9 ms | 0.6% |
| **pipeline** | 1000 | 58.2 ms | 86.4 ms | 95.8 ms | 100% |

Pipeline p50 58.2 ms of end-to-end p50 244.4 ms — the decomposition accounts for about 24% of the measured latency; the remaining 186.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 501 | 0.6 ms | 0.9 ms | 1.4 ms | 1.9% |
| reconstruct | 501 | 0.6 ms | 1.0 ms | 1.3 ms | 2.0% |
| outbox_commit | 501 | 23.7 ms | 65.2 ms | 75.2 ms | 58.2% |
| drain | 501 | 12.2 ms | 28.2 ms | 34.4 ms | 36.2% |
| publish | 501 | 0.2 ms | 0.5 ms | 0.9 ms | 0.9% |
| store | 501 | 0.2 ms | 0.4 ms | 0.6 ms | 0.8% |
| **pipeline** | 501 | 42.7 ms | 72.3 ms | 79.5 ms | 100% |

Pipeline p50 42.7 ms of end-to-end p50 110.7 ms — the decomposition accounts for about 39% of the measured latency; the remaining 68.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.1 ms | 1.8% |
| reconstruct | 500 | 0.6 ms | 1.0 ms | 1.3 ms | 1.8% |
| outbox_commit | 500 | 30.0 ms | 73.0 ms | 82.0 ms | 61.4% |
| drain | 500 | 12.3 ms | 30.0 ms | 36.7 ms | 33.5% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.7 ms | 0.8% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.7% |
| **pipeline** | 500 | 48.3 ms | 78.4 ms | 85.9 ms | 100% |

Pipeline p50 48.3 ms of end-to-end p50 198.0 ms — the decomposition accounts for about 24% of the measured latency; the remaining 149.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 1.0 ms | 1.2 ms | 1.9% |
| reconstruct | 500 | 0.6 ms | 1.1 ms | 1.5 ms | 2.1% |
| outbox_commit | 500 | 30.2 ms | 72.6 ms | 81.8 ms | 61.4% |
| drain | 500 | 12.4 ms | 27.4 ms | 29.8 ms | 33.1% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.8% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 0.7% |
| **pipeline** | 500 | 47.8 ms | 77.8 ms | 85.2 ms | 100% |

Pipeline p50 47.8 ms of end-to-end p50 202.5 ms — the decomposition accounts for about 24% of the measured latency; the remaining 154.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.2 ms | 2.3% |
| reconstruct | 500 | 0.6 ms | 1.1 ms | 1.5 ms | 2.6% |
| outbox_commit | 500 | 28.9 ms | 72.0 ms | 81.1 ms | 60.1% |
| drain | 500 | 12.6 ms | 28.6 ms | 33.5 ms | 33.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.9% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.8% |
| **pipeline** | 500 | 47.2 ms | 79.2 ms | 85.4 ms | 100% |

Pipeline p50 47.2 ms of end-to-end p50 178.1 ms — the decomposition accounts for about 27% of the measured latency; the remaining 130.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.2 ms | 3.9% |
| reconstruct | 500 | 0.5 ms | 1.0 ms | 1.3 ms | 3.9% |
| outbox_commit | 500 | 19.9 ms | 64.9 ms | 77.0 ms | 58.3% |
| drain | 500 | 8.1 ms | 25.0 ms | 27.9 ms | 31.0% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 1.6% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 1.3% |
| **pipeline** | 500 | 35.9 ms | 72.2 ms | 81.2 ms | 100% |

Pipeline p50 35.9 ms of end-to-end p50 114.8 ms — the decomposition accounts for about 31% of the measured latency; the remaining 79.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.8 ms | 1.0 ms | 7.3% |
| reconstruct | 500 | 0.6 ms | 0.9 ms | 1.1 ms | 7.5% |
| outbox_commit | 500 | 8.8 ms | 36.6 ms | 46.5 ms | 53.9% |
| drain | 500 | 3.2 ms | 14.2 ms | 17.2 ms | 26.4% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 2.6% |
| store | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 2.2% |
| **pipeline** | 500 | 18.1 ms | 41.7 ms | 49.6 ms | 100% |

Pipeline p50 18.1 ms of end-to-end p50 53.7 ms — the decomposition accounts for about 34% of the measured latency; the remaining 35.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T16:54:07Z.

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
| 1 | adapter | 1000 | 279.2 ms | 374.4 ms | 398.6 ms | 14.2 ms | 402.9 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 103.0 ms | 144.1 ms | 154.9 ms | 4.2 ms | 156.7 ms | 0 | 0 | 0.2 ms |
| 2 | adapter | 500 | 214.3 ms | 290.7 ms | 294.2 ms | 4.1 ms | 295.0 ms | 0 | 0 | 0.2 ms |
| 5 | adapter | 500 | 184.4 ms | 245.0 ms | 250.0 ms | 10.3 ms | 251.8 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 141.5 ms | 186.0 ms | 198.1 ms | 2.0 ms | 199.9 ms | 0 | 0 | 0.2 ms |
| 20 | adapter | 500 | 96.4 ms | 161.9 ms | 169.5 ms | 1.7 ms | 171.8 ms | 0 | 0 | 0.2 ms |
| 50 | adapter | 500 | 62.3 ms | 103.6 ms | 113.4 ms | 1.6 ms | 116.6 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.7 ms | 1.1 ms | 1.4 ms | 1.3% |
| reconstruct | 1000 | 0.6 ms | 1.1 ms | 1.7 ms | 1.2% |
| outbox_commit | 1000 | 35.7 ms | 81.6 ms | 90.5 ms | 56.4% |
| drain | 1000 | 20.8 ms | 46.4 ms | 64.5 ms | 39.7% |
| publish | 1000 | 0.3 ms | 0.7 ms | 1.1 ms | 0.7% |
| store | 1000 | 0.3 ms | 0.7 ms | 0.9 ms | 0.7% |
| **pipeline** | 1000 | 62.4 ms | 90.9 ms | 96.0 ms | 100% |

Pipeline p50 62.4 ms of end-to-end p50 279.2 ms — the decomposition accounts for about 22% of the measured latency; the remaining 216.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 501 | 0.5 ms | 0.8 ms | 1.1 ms | 2.2% |
| reconstruct | 501 | 0.5 ms | 0.9 ms | 1.2 ms | 2.3% |
| outbox_commit | 501 | 20.9 ms | 60.0 ms | 70.7 ms | 57.8% |
| drain | 501 | 10.7 ms | 25.5 ms | 28.3 ms | 35.6% |
| publish | 501 | 0.2 ms | 0.5 ms | 0.7 ms | 1.1% |
| store | 501 | 0.2 ms | 0.4 ms | 0.6 ms | 1.0% |
| **pipeline** | 501 | 37.5 ms | 67.5 ms | 74.7 ms | 100% |

Pipeline p50 37.5 ms of end-to-end p50 103.0 ms — the decomposition accounts for about 36% of the measured latency; the remaining 65.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.2 ms | 1.8% |
| reconstruct | 500 | 0.6 ms | 1.0 ms | 1.2 ms | 1.8% |
| outbox_commit | 500 | 28.8 ms | 72.6 ms | 83.0 ms | 59.5% |
| drain | 500 | 13.3 ms | 29.7 ms | 34.0 ms | 35.4% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 0.8% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.7% |
| **pipeline** | 500 | 48.3 ms | 79.9 ms | 87.1 ms | 100% |

Pipeline p50 48.3 ms of end-to-end p50 214.3 ms — the decomposition accounts for about 23% of the measured latency; the remaining 166.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.1 ms | 1.8% |
| reconstruct | 500 | 0.6 ms | 1.1 ms | 1.4 ms | 1.9% |
| outbox_commit | 500 | 30.1 ms | 71.7 ms | 81.9 ms | 61.9% |
| drain | 500 | 12.3 ms | 26.3 ms | 29.2 ms | 33.1% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.7% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 0.6% |
| **pipeline** | 500 | 46.1 ms | 78.9 ms | 85.1 ms | 100% |

Pipeline p50 46.1 ms of end-to-end p50 184.4 ms — the decomposition accounts for about 25% of the measured latency; the remaining 138.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 0.9 ms | 1.2 ms | 2.7% |
| reconstruct | 500 | 0.5 ms | 1.0 ms | 1.4 ms | 2.8% |
| outbox_commit | 500 | 24.4 ms | 66.7 ms | 75.0 ms | 58.2% |
| drain | 500 | 11.9 ms | 26.2 ms | 30.6 ms | 34.4% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 1.1% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 0.9% |
| **pipeline** | 500 | 42.4 ms | 73.6 ms | 79.0 ms | 100% |

Pipeline p50 42.4 ms of end-to-end p50 141.5 ms — the decomposition accounts for about 30% of the measured latency; the remaining 99.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 0.9 ms | 1.1 ms | 3.8% |
| reconstruct | 500 | 0.5 ms | 0.9 ms | 1.3 ms | 3.8% |
| outbox_commit | 500 | 18.4 ms | 62.6 ms | 72.7 ms | 57.7% |
| drain | 500 | 7.9 ms | 23.2 ms | 26.1 ms | 31.8% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 1.6% |
| store | 500 | 0.2 ms | 0.3 ms | 0.6 ms | 1.3% |
| **pipeline** | 500 | 33.1 ms | 68.6 ms | 76.5 ms | 100% |

Pipeline p50 33.1 ms of end-to-end p50 96.4 ms — the decomposition accounts for about 34% of the measured latency; the remaining 63.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.8 ms | 1.1 ms | 6.8% |
| reconstruct | 500 | 0.5 ms | 0.8 ms | 1.2 ms | 6.7% |
| outbox_commit | 500 | 11.4 ms | 44.0 ms | 53.7 ms | 54.6% |
| drain | 500 | 4.3 ms | 15.1 ms | 17.2 ms | 27.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 2.6% |
| store | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 2.1% |
| **pipeline** | 500 | 22.2 ms | 49.3 ms | 56.8 ms | 100% |

Pipeline p50 22.2 ms of end-to-end p50 62.3 ms — the decomposition accounts for about 36% of the measured latency; the remaining 40.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

