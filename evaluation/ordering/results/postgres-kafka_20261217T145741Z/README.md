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

## postgres-kafka (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T14:57:41Z.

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
| 1 | adapter | 1000 | 240.7 ms | 332.0 ms | 343.3 ms | 12.4 ms | 346.9 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 110.9 ms | 152.4 ms | 159.6 ms | 4.7 ms | 161.9 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 166.8 ms | 228.4 ms | 236.6 ms | 1.8 ms | 237.6 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.6 ms | 1.0 ms | 1.3 ms | 1.4% |
| reconstruct | 1000 | 0.6 ms | 1.0 ms | 1.4 ms | 1.3% |
| outbox_commit | 1000 | 33.3 ms | 76.5 ms | 85.4 ms | 58.1% |
| drain | 1000 | 17.1 ms | 42.6 ms | 51.6 ms | 37.9% |
| publish | 1000 | 0.3 ms | 0.6 ms | 0.9 ms | 0.7% |
| store | 1000 | 0.2 ms | 0.6 ms | 0.9 ms | 0.7% |
| **pipeline** | 1000 | 56.4 ms | 84.9 ms | 90.3 ms | 100% |

Pipeline p50 56.4 ms of end-to-end p50 240.7 ms — the decomposition accounts for about 23% of the measured latency; the remaining 184.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 0.9 ms | 1.1 ms | 2.1% |
| reconstruct | 500 | 0.5 ms | 0.9 ms | 1.2 ms | 2.1% |
| outbox_commit | 500 | 22.5 ms | 63.3 ms | 70.4 ms | 58.0% |
| drain | 500 | 11.3 ms | 27.1 ms | 29.8 ms | 36.1% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 0.9% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 0.8% |
| **pipeline** | 500 | 39.4 ms | 69.5 ms | 73.7 ms | 100% |

Pipeline p50 39.4 ms of end-to-end p50 110.9 ms — the decomposition accounts for about 36% of the measured latency; the remaining 71.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.2 ms | 2.7% |
| reconstruct | 500 | 0.6 ms | 1.1 ms | 1.3 ms | 3.0% |
| outbox_commit | 500 | 25.7 ms | 69.6 ms | 79.1 ms | 58.8% |
| drain | 500 | 11.6 ms | 28.1 ms | 36.4 ms | 33.2% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.6 ms | 1.2% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 1.1% |
| **pipeline** | 500 | 44.4 ms | 74.7 ms | 83.1 ms | 100% |

Pipeline p50 44.4 ms of end-to-end p50 166.8 ms — the decomposition accounts for about 27% of the measured latency; the remaining 122.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T15:10:08Z.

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
| 1 | adapter | 1000 | 269.0 ms | 401.3 ms | 449.5 ms | 14.0 ms | 459.9 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 135.6 ms | 255.7 ms | 280.3 ms | 7.7 ms | 285.2 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 166.3 ms | 219.3 ms | 231.6 ms | 1.9 ms | 234.2 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.7 ms | 1.0 ms | 1.3 ms | 1.3% |
| reconstruct | 1000 | 0.6 ms | 1.0 ms | 1.3 ms | 1.2% |
| outbox_commit | 1000 | 33.8 ms | 79.7 ms | 88.3 ms | 56.9% |
| drain | 1000 | 19.8 ms | 41.6 ms | 47.6 ms | 39.2% |
| publish | 1000 | 0.3 ms | 0.6 ms | 1.0 ms | 0.7% |
| store | 1000 | 0.3 ms | 0.6 ms | 0.8 ms | 0.7% |
| **pipeline** | 1000 | 59.7 ms | 87.2 ms | 94.1 ms | 100% |

Pipeline p50 59.7 ms of end-to-end p50 269.0 ms — the decomposition accounts for about 22% of the measured latency; the remaining 209.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.2 ms | 2.0% |
| reconstruct | 500 | 0.6 ms | 1.0 ms | 1.3 ms | 2.0% |
| outbox_commit | 500 | 24.6 ms | 69.0 ms | 77.8 ms | 57.1% |
| drain | 500 | 13.1 ms | 31.5 ms | 35.5 ms | 36.8% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 1.1% |
| store | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 1.0% |
| **pipeline** | 500 | 46.2 ms | 76.1 ms | 82.6 ms | 100% |

Pipeline p50 46.2 ms of end-to-end p50 135.6 ms — the decomposition accounts for about 34% of the measured latency; the remaining 89.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.3 ms | 2.8% |
| reconstruct | 500 | 0.6 ms | 1.0 ms | 1.5 ms | 3.0% |
| outbox_commit | 500 | 25.5 ms | 71.0 ms | 80.0 ms | 58.4% |
| drain | 500 | 11.7 ms | 28.7 ms | 31.5 ms | 33.4% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 1.3% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 1.1% |
| **pipeline** | 500 | 44.9 ms | 77.1 ms | 83.6 ms | 100% |

Pipeline p50 44.9 ms of end-to-end p50 166.3 ms — the decomposition accounts for about 27% of the measured latency; the remaining 121.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T15:22:29Z.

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
| 1 | adapter | 1000 | 235.5 ms | 332.4 ms | 341.3 ms | 14.8 ms | 350.6 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 118.0 ms | 234.8 ms | 256.8 ms | 4.6 ms | 262.1 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 163.6 ms | 243.6 ms | 250.2 ms | 2.2 ms | 251.5 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.7 ms | 1.0 ms | 1.4 ms | 1.4% |
| reconstruct | 1000 | 0.6 ms | 1.0 ms | 1.3 ms | 1.3% |
| outbox_commit | 1000 | 31.8 ms | 78.0 ms | 85.9 ms | 57.0% |
| drain | 1000 | 18.3 ms | 40.6 ms | 56.2 ms | 38.8% |
| publish | 1000 | 0.3 ms | 0.7 ms | 1.0 ms | 0.8% |
| store | 1000 | 0.3 ms | 0.6 ms | 0.8 ms | 0.7% |
| **pipeline** | 1000 | 57.5 ms | 85.7 ms | 90.2 ms | 100% |

Pipeline p50 57.5 ms of end-to-end p50 235.5 ms — the decomposition accounts for about 24% of the measured latency; the remaining 178.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 0.9 ms | 1.1 ms | 2.0% |
| reconstruct | 500 | 0.5 ms | 0.9 ms | 1.2 ms | 1.9% |
| outbox_commit | 500 | 23.2 ms | 65.2 ms | 73.7 ms | 58.1% |
| drain | 500 | 11.9 ms | 30.7 ms | 45.0 ms | 36.2% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.9 ms | 0.9% |
| store | 500 | 0.2 ms | 0.4 ms | 0.8 ms | 0.9% |
| **pipeline** | 500 | 42.3 ms | 71.2 ms | 77.8 ms | 100% |

Pipeline p50 42.3 ms of end-to-end p50 118.0 ms — the decomposition accounts for about 36% of the measured latency; the remaining 75.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 1.0 ms | 1.2 ms | 2.7% |
| reconstruct | 500 | 0.5 ms | 1.0 ms | 1.6 ms | 3.0% |
| outbox_commit | 500 | 25.6 ms | 70.1 ms | 78.0 ms | 57.4% |
| drain | 500 | 13.0 ms | 29.8 ms | 33.2 ms | 34.5% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 1.2% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 1.1% |
| **pipeline** | 500 | 46.2 ms | 77.1 ms | 82.9 ms | 100% |

Pipeline p50 46.2 ms of end-to-end p50 163.6 ms — the decomposition accounts for about 28% of the measured latency; the remaining 117.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T15:34:58Z.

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
| 1 | adapter | 1000 | 238.2 ms | 309.7 ms | 320.2 ms | 12.1 ms | 323.6 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 108.3 ms | 164.0 ms | 174.6 ms | 4.5 ms | 175.7 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 194.5 ms | 242.2 ms | 258.8 ms | 2.1 ms | 263.2 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.7 ms | 1.0 ms | 1.3 ms | 1.3% |
| reconstruct | 1000 | 0.6 ms | 1.0 ms | 1.4 ms | 1.3% |
| outbox_commit | 1000 | 32.9 ms | 80.3 ms | 91.5 ms | 56.7% |
| drain | 1000 | 19.2 ms | 43.9 ms | 56.9 ms | 39.2% |
| publish | 1000 | 0.3 ms | 0.7 ms | 1.0 ms | 0.7% |
| store | 1000 | 0.3 ms | 0.6 ms | 0.9 ms | 0.7% |
| **pipeline** | 1000 | 58.6 ms | 92.0 ms | 98.4 ms | 100% |

Pipeline p50 58.6 ms of end-to-end p50 238.2 ms — the decomposition accounts for about 25% of the measured latency; the remaining 179.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.2 ms | 2.2% |
| reconstruct | 500 | 0.6 ms | 1.0 ms | 1.4 ms | 2.3% |
| outbox_commit | 500 | 20.9 ms | 66.7 ms | 74.3 ms | 56.8% |
| drain | 500 | 11.6 ms | 29.3 ms | 34.4 ms | 36.8% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 1.1% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 0.9% |
| **pipeline** | 500 | 39.4 ms | 73.8 ms | 77.8 ms | 100% |

Pipeline p50 39.4 ms of end-to-end p50 108.3 ms — the decomposition accounts for about 36% of the measured latency; the remaining 68.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.2 ms | 2.7% |
| reconstruct | 500 | 0.6 ms | 0.9 ms | 1.3 ms | 2.8% |
| outbox_commit | 500 | 24.7 ms | 69.7 ms | 76.7 ms | 56.7% |
| drain | 500 | 12.5 ms | 31.9 ms | 37.8 ms | 35.6% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.8 ms | 1.2% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 1.1% |
| **pipeline** | 500 | 46.2 ms | 75.4 ms | 80.9 ms | 100% |

Pipeline p50 46.2 ms of end-to-end p50 194.5 ms — the decomposition accounts for about 24% of the measured latency; the remaining 148.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T15:47:20Z.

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
| 1 | adapter | 1000 | 230.6 ms | 343.4 ms | 351.4 ms | 11.6 ms | 354.5 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 93.0 ms | 137.6 ms | 150.2 ms | 4.1 ms | 154.2 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 145.2 ms | 209.3 ms | 218.6 ms | 1.8 ms | 220.6 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.6 ms | 1.0 ms | 1.3 ms | 1.4% |
| reconstruct | 1000 | 0.6 ms | 1.0 ms | 1.6 ms | 1.4% |
| outbox_commit | 1000 | 32.1 ms | 77.1 ms | 85.8 ms | 58.4% |
| drain | 1000 | 16.8 ms | 36.4 ms | 48.3 ms | 37.4% |
| publish | 1000 | 0.3 ms | 0.6 ms | 0.9 ms | 0.7% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.8 ms | 0.7% |
| **pipeline** | 1000 | 54.9 ms | 84.1 ms | 90.4 ms | 100% |

Pipeline p50 54.9 ms of end-to-end p50 230.6 ms — the decomposition accounts for about 24% of the measured latency; the remaining 175.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 0.9 ms | 1.1 ms | 2.4% |
| reconstruct | 500 | 0.5 ms | 0.9 ms | 1.1 ms | 2.5% |
| outbox_commit | 500 | 18.9 ms | 57.2 ms | 71.5 ms | 58.1% |
| drain | 500 | 9.3 ms | 26.3 ms | 32.9 ms | 34.9% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 1.1% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 1.0% |
| **pipeline** | 500 | 34.4 ms | 64.0 ms | 74.9 ms | 100% |

Pipeline p50 34.4 ms of end-to-end p50 93.0 ms — the decomposition accounts for about 37% of the measured latency; the remaining 58.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 0.9 ms | 1.2 ms | 3.2% |
| reconstruct | 500 | 0.5 ms | 1.0 ms | 1.2 ms | 3.1% |
| outbox_commit | 500 | 23.7 ms | 67.0 ms | 74.9 ms | 57.3% |
| drain | 500 | 11.0 ms | 27.9 ms | 34.0 ms | 34.0% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.7 ms | 1.3% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 1.1% |
| **pipeline** | 500 | 42.2 ms | 72.7 ms | 78.6 ms | 100% |

Pipeline p50 42.2 ms of end-to-end p50 145.2 ms — the decomposition accounts for about 29% of the measured latency; the remaining 103.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

