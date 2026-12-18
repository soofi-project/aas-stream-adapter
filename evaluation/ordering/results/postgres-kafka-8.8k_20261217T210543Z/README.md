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

## postgres-kafka-8.8k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T21:05:43Z.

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
| 1 | adapter | 1000 | 171.2 ms | 265.2 ms | 304.6 ms | 11.5 ms | 313.8 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 116.5 ms | 167.3 ms | 174.8 ms | 8.8 ms | 177.3 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 183.7 ms | 247.7 ms | 255.2 ms | 2.3 ms | 257.4 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.6 ms | 0.9 ms | 1.2 ms | 1.3% |
| reconstruct | 1000 | 0.6 ms | 1.0 ms | 1.3 ms | 1.3% |
| outbox_commit | 1000 | 27.1 ms | 71.0 ms | 78.7 ms | 51.7% |
| drain | 1000 | 21.1 ms | 52.9 ms | 75.8 ms | 44.0% |
| publish | 1000 | 0.3 ms | 0.6 ms | 1.0 ms | 0.9% |
| store | 1000 | 0.3 ms | 0.6 ms | 0.8 ms | 0.8% |
| **pipeline** | 1000 | 57.5 ms | 86.3 ms | 95.9 ms | 100% |

Pipeline p50 57.5 ms of end-to-end p50 171.2 ms — the decomposition accounts for about 34% of the measured latency; the remaining 113.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.1 ms | 1.9% |
| reconstruct | 500 | 0.5 ms | 1.0 ms | 1.5 ms | 2.0% |
| outbox_commit | 500 | 23.8 ms | 64.0 ms | 73.5 ms | 58.8% |
| drain | 500 | 11.4 ms | 28.3 ms | 31.2 ms | 35.8% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.8% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 0.7% |
| **pipeline** | 500 | 41.0 ms | 70.2 ms | 77.0 ms | 100% |

Pipeline p50 41.0 ms of end-to-end p50 116.5 ms — the decomposition accounts for about 35% of the measured latency; the remaining 75.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 1.1 ms | 1.2 ms | 2.8% |
| reconstruct | 500 | 0.6 ms | 1.1 ms | 1.3 ms | 2.8% |
| outbox_commit | 500 | 24.9 ms | 71.7 ms | 80.8 ms | 57.2% |
| drain | 500 | 12.2 ms | 31.0 ms | 35.3 ms | 34.7% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.7 ms | 1.4% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 1.1% |
| **pipeline** | 500 | 44.5 ms | 78.4 ms | 86.4 ms | 100% |

Pipeline p50 44.5 ms of end-to-end p50 183.7 ms — the decomposition accounts for about 24% of the measured latency; the remaining 139.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-8.8k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T21:07:17Z.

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
| 1 | adapter | 1000 | 159.3 ms | 228.5 ms | 236.7 ms | 10.4 ms | 239.9 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 116.8 ms | 166.3 ms | 175.9 ms | 5.9 ms | 177.3 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 166.9 ms | 253.1 ms | 258.6 ms | 1.8 ms | 260.6 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.6 ms | 0.9 ms | 1.2 ms | 1.3% |
| reconstruct | 1000 | 0.6 ms | 1.0 ms | 1.4 ms | 1.4% |
| outbox_commit | 1000 | 26.6 ms | 69.0 ms | 76.3 ms | 53.1% |
| drain | 1000 | 18.2 ms | 59.0 ms | 70.4 ms | 42.5% |
| publish | 1000 | 0.3 ms | 0.6 ms | 0.9 ms | 0.9% |
| store | 1000 | 0.3 ms | 0.6 ms | 0.9 ms | 0.9% |
| **pipeline** | 1000 | 54.0 ms | 80.2 ms | 86.8 ms | 100% |

Pipeline p50 54.0 ms of end-to-end p50 159.3 ms — the decomposition accounts for about 34% of the measured latency; the remaining 105.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.3 ms | 2.3% |
| reconstruct | 500 | 0.5 ms | 0.9 ms | 1.2 ms | 2.3% |
| outbox_commit | 500 | 19.5 ms | 65.2 ms | 72.9 ms | 56.6% |
| drain | 500 | 10.6 ms | 29.3 ms | 32.7 ms | 36.7% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 1.1% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 1.0% |
| **pipeline** | 500 | 38.7 ms | 71.4 ms | 77.2 ms | 100% |

Pipeline p50 38.7 ms of end-to-end p50 116.8 ms — the decomposition accounts for about 33% of the measured latency; the remaining 78.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 1.0 ms | 1.1 ms | 2.7% |
| reconstruct | 500 | 0.5 ms | 1.0 ms | 1.5 ms | 2.7% |
| outbox_commit | 500 | 24.1 ms | 68.2 ms | 76.0 ms | 56.6% |
| drain | 500 | 12.4 ms | 31.3 ms | 37.4 ms | 35.9% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 1.2% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 1.0% |
| **pipeline** | 500 | 45.1 ms | 73.6 ms | 81.7 ms | 100% |

Pipeline p50 45.1 ms of end-to-end p50 166.9 ms — the decomposition accounts for about 27% of the measured latency; the remaining 121.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-8.8k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T21:08:51Z.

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
| 1 | adapter | 1000 | 190.6 ms | 238.1 ms | 247.4 ms | 12.4 ms | 251.2 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 111.7 ms | 164.3 ms | 170.5 ms | 7.0 ms | 172.4 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 155.3 ms | 241.9 ms | 248.0 ms | 2.0 ms | 249.3 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.6 ms | 0.9 ms | 1.2 ms | 1.2% |
| reconstruct | 1000 | 0.6 ms | 1.0 ms | 1.4 ms | 1.3% |
| outbox_commit | 1000 | 30.8 ms | 73.2 ms | 80.1 ms | 53.9% |
| drain | 1000 | 20.4 ms | 58.5 ms | 69.6 ms | 41.9% |
| publish | 1000 | 0.4 ms | 0.7 ms | 1.1 ms | 0.9% |
| store | 1000 | 0.3 ms | 0.7 ms | 1.1 ms | 0.8% |
| **pipeline** | 1000 | 60.7 ms | 85.2 ms | 92.2 ms | 100% |

Pipeline p50 60.7 ms of end-to-end p50 190.6 ms — the decomposition accounts for about 32% of the measured latency; the remaining 129.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.2 ms | 2.1% |
| reconstruct | 500 | 0.5 ms | 0.9 ms | 1.4 ms | 2.0% |
| outbox_commit | 500 | 21.2 ms | 64.9 ms | 76.3 ms | 57.0% |
| drain | 500 | 11.5 ms | 30.2 ms | 34.6 ms | 36.9% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 1.0% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 1.0% |
| **pipeline** | 500 | 40.1 ms | 72.9 ms | 80.3 ms | 100% |

Pipeline p50 40.1 ms of end-to-end p50 111.7 ms — the decomposition accounts for about 36% of the measured latency; the remaining 71.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 1.0 ms | 1.2 ms | 2.6% |
| reconstruct | 500 | 0.6 ms | 1.0 ms | 1.3 ms | 2.6% |
| outbox_commit | 500 | 25.2 ms | 70.4 ms | 78.8 ms | 57.8% |
| drain | 500 | 11.7 ms | 30.8 ms | 36.2 ms | 34.6% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.7 ms | 1.3% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 1.1% |
| **pipeline** | 500 | 45.5 ms | 75.4 ms | 82.9 ms | 100% |

Pipeline p50 45.5 ms of end-to-end p50 155.3 ms — the decomposition accounts for about 29% of the measured latency; the remaining 109.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-8.8k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T21:10:26Z.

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
| 1 | adapter | 1000 | 160.9 ms | 217.8 ms | 259.0 ms | 10.8 ms | 269.7 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 113.6 ms | 164.5 ms | 172.8 ms | 7.0 ms | 175.5 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 172.3 ms | 231.3 ms | 237.5 ms | 1.9 ms | 238.6 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.6 ms | 0.9 ms | 1.2 ms | 1.2% |
| reconstruct | 1000 | 0.6 ms | 0.9 ms | 1.4 ms | 1.3% |
| outbox_commit | 1000 | 25.0 ms | 67.6 ms | 78.0 ms | 44.4% |
| drain | 1000 | 27.6 ms | 87.9 ms | 104.8 ms | 51.3% |
| publish | 1000 | 0.4 ms | 0.7 ms | 1.0 ms | 1.0% |
| store | 1000 | 0.3 ms | 0.7 ms | 1.1 ms | 1.0% |
| **pipeline** | 1000 | 66.8 ms | 111.9 ms | 119.5 ms | 100% |

Pipeline p50 66.8 ms of end-to-end p50 160.9 ms — the decomposition accounts for about 42% of the measured latency; the remaining 94.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 0.9 ms | 1.1 ms | 2.0% |
| reconstruct | 500 | 0.5 ms | 0.8 ms | 1.3 ms | 2.0% |
| outbox_commit | 500 | 21.9 ms | 64.4 ms | 73.1 ms | 57.4% |
| drain | 500 | 11.1 ms | 29.8 ms | 32.4 ms | 36.6% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 1.1% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.9% |
| **pipeline** | 500 | 40.7 ms | 71.2 ms | 76.7 ms | 100% |

Pipeline p50 40.7 ms of end-to-end p50 113.6 ms — the decomposition accounts for about 36% of the measured latency; the remaining 72.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.2 ms | 2.8% |
| reconstruct | 500 | 0.6 ms | 1.0 ms | 1.1 ms | 2.8% |
| outbox_commit | 500 | 26.7 ms | 69.9 ms | 81.4 ms | 58.0% |
| drain | 500 | 12.3 ms | 28.9 ms | 33.9 ms | 33.9% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.7 ms | 1.4% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 1.1% |
| **pipeline** | 500 | 44.7 ms | 76.1 ms | 86.3 ms | 100% |

Pipeline p50 44.7 ms of end-to-end p50 172.3 ms — the decomposition accounts for about 26% of the measured latency; the remaining 127.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-8.8k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T21:12:00Z.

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
| 1 | adapter | 1000 | 199.5 ms | 305.3 ms | 352.5 ms | 10.5 ms | 365.0 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 126.3 ms | 193.9 ms | 216.7 ms | 8.0 ms | 221.1 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 179.2 ms | 245.2 ms | 249.8 ms | 1.9 ms | 250.8 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.6 ms | 0.9 ms | 1.2 ms | 1.2% |
| reconstruct | 1000 | 0.6 ms | 1.0 ms | 1.4 ms | 1.2% |
| outbox_commit | 1000 | 32.6 ms | 74.2 ms | 79.9 ms | 52.3% |
| drain | 1000 | 22.6 ms | 69.1 ms | 94.0 ms | 43.5% |
| publish | 1000 | 0.3 ms | 0.7 ms | 1.1 ms | 0.9% |
| store | 1000 | 0.3 ms | 0.7 ms | 1.0 ms | 0.8% |
| **pipeline** | 1000 | 64.4 ms | 100.8 ms | 108.2 ms | 100% |

Pipeline p50 64.4 ms of end-to-end p50 199.5 ms — the decomposition accounts for about 32% of the measured latency; the remaining 135.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.1 ms | 2.0% |
| reconstruct | 500 | 0.5 ms | 0.9 ms | 1.2 ms | 1.9% |
| outbox_commit | 500 | 22.3 ms | 64.5 ms | 72.3 ms | 58.1% |
| drain | 500 | 10.9 ms | 28.2 ms | 31.7 ms | 36.3% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 0.9% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.8% |
| **pipeline** | 500 | 41.4 ms | 70.4 ms | 76.0 ms | 100% |

Pipeline p50 41.4 ms of end-to-end p50 126.3 ms — the decomposition accounts for about 33% of the measured latency; the remaining 84.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 1.1 ms | 1.3 ms | 2.5% |
| reconstruct | 500 | 0.6 ms | 1.1 ms | 1.3 ms | 2.5% |
| outbox_commit | 500 | 27.7 ms | 75.2 ms | 85.1 ms | 58.5% |
| drain | 500 | 12.8 ms | 30.3 ms | 34.2 ms | 34.3% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 1.2% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 1.0% |
| **pipeline** | 500 | 46.4 ms | 80.8 ms | 89.1 ms | 100% |

Pipeline p50 46.4 ms of end-to-end p50 179.2 ms — the decomposition accounts for about 26% of the measured latency; the remaining 132.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

