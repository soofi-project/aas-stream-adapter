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

## postgres-kafka-nested-8.8k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T21:13:40Z.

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
| 1 | adapter | 1000 | 150.6 ms | 226.7 ms | 260.5 ms | 10.6 ms | 271.3 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 146.8 ms | 188.4 ms | 193.3 ms | 7.3 ms | 195.5 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 175.3 ms | 236.8 ms | 239.8 ms | 1.8 ms | 241.7 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.6 ms | 0.9 ms | 1.1 ms | 1.4% |
| reconstruct | 1000 | 0.6 ms | 1.0 ms | 1.3 ms | 1.5% |
| outbox_commit | 1000 | 26.5 ms | 70.1 ms | 76.9 ms | 55.7% |
| drain | 1000 | 16.2 ms | 37.9 ms | 54.7 ms | 39.5% |
| publish | 1000 | 0.3 ms | 0.6 ms | 1.0 ms | 1.0% |
| store | 1000 | 0.3 ms | 0.6 ms | 0.8 ms | 0.8% |
| **pipeline** | 1000 | 50.1 ms | 75.4 ms | 81.0 ms | 100% |

Pipeline p50 50.1 ms of end-to-end p50 150.6 ms — the decomposition accounts for about 33% of the measured latency; the remaining 100.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.2 ms | 1.9% |
| reconstruct | 500 | 0.6 ms | 1.0 ms | 2.1 ms | 2.0% |
| outbox_commit | 500 | 23.3 ms | 68.6 ms | 76.4 ms | 58.1% |
| drain | 500 | 11.6 ms | 30.0 ms | 33.3 ms | 36.2% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 1.0% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.8% |
| **pipeline** | 500 | 42.3 ms | 74.8 ms | 79.9 ms | 100% |

Pipeline p50 42.3 ms of end-to-end p50 146.8 ms — the decomposition accounts for about 29% of the measured latency; the remaining 104.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.1 ms | 2.7% |
| reconstruct | 500 | 0.6 ms | 0.9 ms | 1.2 ms | 2.7% |
| outbox_commit | 500 | 26.5 ms | 68.8 ms | 78.6 ms | 58.8% |
| drain | 500 | 11.8 ms | 28.3 ms | 30.8 ms | 33.4% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 1.3% |
| store | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 1.1% |
| **pipeline** | 500 | 44.9 ms | 76.1 ms | 83.4 ms | 100% |

Pipeline p50 44.9 ms of end-to-end p50 175.3 ms — the decomposition accounts for about 26% of the measured latency; the remaining 130.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-8.8k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T21:15:15Z.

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
| 1 | adapter | 1000 | 212.5 ms | 300.1 ms | 313.5 ms | 10.8 ms | 316.6 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 112.9 ms | 159.3 ms | 164.5 ms | 7.1 ms | 167.0 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 171.0 ms | 239.8 ms | 249.0 ms | 2.0 ms | 251.0 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.6 ms | 0.9 ms | 1.3 ms | 1.2% |
| reconstruct | 1000 | 0.6 ms | 1.0 ms | 1.4 ms | 1.2% |
| outbox_commit | 1000 | 31.3 ms | 74.5 ms | 81.6 ms | 52.6% |
| drain | 1000 | 22.1 ms | 61.2 ms | 70.7 ms | 43.3% |
| publish | 1000 | 0.3 ms | 0.7 ms | 1.2 ms | 0.9% |
| store | 1000 | 0.3 ms | 0.7 ms | 1.0 ms | 0.8% |
| **pipeline** | 1000 | 64.3 ms | 87.1 ms | 108.6 ms | 100% |

Pipeline p50 64.3 ms of end-to-end p50 212.5 ms — the decomposition accounts for about 30% of the measured latency; the remaining 148.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.1 ms | 2.3% |
| reconstruct | 500 | 0.5 ms | 0.8 ms | 1.3 ms | 2.2% |
| outbox_commit | 500 | 19.2 ms | 64.0 ms | 71.2 ms | 56.6% |
| drain | 500 | 11.2 ms | 28.4 ms | 32.3 ms | 36.9% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 1.1% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 1.0% |
| **pipeline** | 500 | 38.4 ms | 70.0 ms | 75.4 ms | 100% |

Pipeline p50 38.4 ms of end-to-end p50 112.9 ms — the decomposition accounts for about 34% of the measured latency; the remaining 74.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 1.0 ms | 1.2 ms | 2.7% |
| reconstruct | 500 | 0.6 ms | 1.1 ms | 1.5 ms | 2.9% |
| outbox_commit | 500 | 25.6 ms | 72.0 ms | 80.4 ms | 56.3% |
| drain | 500 | 13.7 ms | 31.6 ms | 35.8 ms | 35.5% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.9 ms | 1.4% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 1.2% |
| **pipeline** | 500 | 46.9 ms | 78.5 ms | 87.2 ms | 100% |

Pipeline p50 46.9 ms of end-to-end p50 171.0 ms — the decomposition accounts for about 27% of the measured latency; the remaining 124.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-8.8k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T21:16:49Z.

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
| 1 | adapter | 1000 | 155.5 ms | 277.9 ms | 306.8 ms | 10.6 ms | 315.6 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 114.8 ms | 172.2 ms | 176.6 ms | 8.0 ms | 178.2 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 142.9 ms | 310.2 ms | 325.5 ms | 1.9 ms | 329.0 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.6 ms | 0.9 ms | 1.1 ms | 1.3% |
| reconstruct | 1000 | 0.6 ms | 0.9 ms | 1.3 ms | 1.4% |
| outbox_commit | 1000 | 26.7 ms | 71.9 ms | 79.7 ms | 52.6% |
| drain | 1000 | 20.1 ms | 43.7 ms | 53.1 ms | 42.8% |
| publish | 1000 | 0.3 ms | 0.6 ms | 0.9 ms | 1.0% |
| store | 1000 | 0.3 ms | 0.6 ms | 0.8 ms | 0.9% |
| **pipeline** | 1000 | 53.9 ms | 78.3 ms | 84.0 ms | 100% |

Pipeline p50 53.9 ms of end-to-end p50 155.5 ms — the decomposition accounts for about 35% of the measured latency; the remaining 101.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 0.9 ms | 1.2 ms | 1.8% |
| reconstruct | 500 | 0.5 ms | 1.0 ms | 1.3 ms | 2.0% |
| outbox_commit | 500 | 23.5 ms | 65.5 ms | 75.4 ms | 59.1% |
| drain | 500 | 11.3 ms | 26.6 ms | 30.3 ms | 35.5% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 0.9% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 0.7% |
| **pipeline** | 500 | 40.6 ms | 72.3 ms | 79.6 ms | 100% |

Pipeline p50 40.6 ms of end-to-end p50 114.8 ms — the decomposition accounts for about 35% of the measured latency; the remaining 74.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.5 ms | 0.9 ms | 1.1 ms | 2.8% |
| reconstruct | 500 | 0.5 ms | 0.9 ms | 1.2 ms | 2.7% |
| outbox_commit | 500 | 24.9 ms | 64.6 ms | 69.8 ms | 58.4% |
| drain | 500 | 11.5 ms | 25.8 ms | 28.2 ms | 33.8% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 1.3% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 1.0% |
| **pipeline** | 500 | 42.0 ms | 69.4 ms | 72.9 ms | 100% |

Pipeline p50 42.0 ms of end-to-end p50 142.9 ms — the decomposition accounts for about 29% of the measured latency; the remaining 100.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-8.8k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T21:18:23Z.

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
| 1 | adapter | 1000 | 211.5 ms | 257.1 ms | 262.4 ms | 12.2 ms | 265.6 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 119.0 ms | 169.8 ms | 175.1 ms | 6.5 ms | 177.1 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 166.3 ms | 301.4 ms | 319.3 ms | 2.1 ms | 323.4 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.6 ms | 0.9 ms | 1.2 ms | 1.1% |
| reconstruct | 1000 | 0.6 ms | 1.0 ms | 1.5 ms | 1.2% |
| outbox_commit | 1000 | 31.3 ms | 73.1 ms | 81.0 ms | 52.4% |
| drain | 1000 | 22.8 ms | 65.3 ms | 74.3 ms | 43.7% |
| publish | 1000 | 0.3 ms | 0.7 ms | 1.2 ms | 0.8% |
| store | 1000 | 0.3 ms | 0.7 ms | 1.0 ms | 0.8% |
| **pipeline** | 1000 | 63.6 ms | 91.3 ms | 109.9 ms | 100% |

Pipeline p50 63.6 ms of end-to-end p50 211.5 ms — the decomposition accounts for about 30% of the measured latency; the remaining 148.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.2 ms | 1.9% |
| reconstruct | 500 | 0.5 ms | 0.9 ms | 1.2 ms | 1.8% |
| outbox_commit | 500 | 24.9 ms | 66.6 ms | 74.1 ms | 59.1% |
| drain | 500 | 12.2 ms | 27.7 ms | 31.1 ms | 35.6% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.9% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 0.7% |
| **pipeline** | 500 | 42.5 ms | 72.8 ms | 77.5 ms | 100% |

Pipeline p50 42.5 ms of end-to-end p50 119.0 ms — the decomposition accounts for about 36% of the measured latency; the remaining 76.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 1.0 ms | 1.2 ms | 2.7% |
| reconstruct | 500 | 0.6 ms | 1.0 ms | 1.3 ms | 2.7% |
| outbox_commit | 500 | 25.8 ms | 74.2 ms | 80.8 ms | 57.5% |
| drain | 500 | 12.6 ms | 32.7 ms | 35.6 ms | 34.8% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.7 ms | 1.2% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 1.1% |
| **pipeline** | 500 | 48.6 ms | 80.3 ms | 85.2 ms | 100% |

Pipeline p50 48.6 ms of end-to-end p50 166.3 ms — the decomposition accounts for about 29% of the measured latency; the remaining 117.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-8.8k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T21:19:58Z.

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
| 1 | adapter | 1000 | 218.1 ms | 278.6 ms | 304.0 ms | 10.0 ms | 314.3 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 142.0 ms | 191.2 ms | 197.3 ms | 9.6 ms | 198.3 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 164.4 ms | 239.7 ms | 244.8 ms | 1.9 ms | 246.8 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.6 ms | 0.8 ms | 1.2 ms | 1.0% |
| reconstruct | 1000 | 0.6 ms | 1.0 ms | 1.5 ms | 1.1% |
| outbox_commit | 1000 | 29.7 ms | 73.4 ms | 80.3 ms | 45.2% |
| drain | 1000 | 30.7 ms | 95.4 ms | 113.6 ms | 50.9% |
| publish | 1000 | 0.3 ms | 0.7 ms | 1.1 ms | 0.9% |
| store | 1000 | 0.3 ms | 0.7 ms | 1.1 ms | 0.8% |
| **pipeline** | 1000 | 71.9 ms | 132.1 ms | 136.7 ms | 100% |

Pipeline p50 71.9 ms of end-to-end p50 218.1 ms — the decomposition accounts for about 33% of the measured latency; the remaining 146.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.3 ms | 1.7% |
| reconstruct | 500 | 0.5 ms | 1.1 ms | 1.3 ms | 1.8% |
| outbox_commit | 500 | 25.9 ms | 70.0 ms | 77.9 ms | 57.9% |
| drain | 500 | 13.2 ms | 32.5 ms | 36.3 ms | 37.0% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 0.9% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.7% |
| **pipeline** | 500 | 46.4 ms | 77.1 ms | 81.6 ms | 100% |

Pipeline p50 46.4 ms of end-to-end p50 142.0 ms — the decomposition accounts for about 33% of the measured latency; the remaining 95.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.1 ms | 2.7% |
| reconstruct | 500 | 0.6 ms | 0.9 ms | 1.1 ms | 2.6% |
| outbox_commit | 500 | 25.7 ms | 69.1 ms | 76.9 ms | 57.3% |
| drain | 500 | 13.0 ms | 31.6 ms | 37.4 ms | 34.9% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 1.3% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 1.1% |
| **pipeline** | 500 | 45.9 ms | 74.7 ms | 81.6 ms | 100% |

Pipeline p50 45.9 ms of end-to-end p50 164.4 ms — the decomposition accounts for about 28% of the measured latency; the remaining 118.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

