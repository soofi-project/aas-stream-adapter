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

## postgres-kafka-nested-50k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-08T00:55:52Z.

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
| 1 | adapter | 1000 | 1999.5 ms | 3253.2 ms | 3373.7 ms | 20.9 ms | 3395.5 ms | 0 | 0 | 0.8 ms |
| 1 | adapter | 500 | 1107.1 ms | 1578.9 ms | 1622.9 ms | 17.5 ms | 1636.8 ms | 0 | 0 | 1.5 ms |
| 10 | adapter | 500 | 1223.9 ms | 1953.4 ms | 1984.2 ms | 17.0 ms | 1995.0 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.8 ms | 1.3 ms | 2.0 ms | 0.4% |
| reconstruct | 1000 | 5.1 ms | 6.8 ms | 7.6 ms | 2.3% |
| outbox_commit | 1000 | 209.8 ms | 401.4 ms | 438.1 ms | 73.6% |
| drain | 1000 | 48.7 ms | 94.7 ms | 122.0 ms | 23.0% |
| publish | 1000 | 0.8 ms | 2.1 ms | 2.9 ms | 0.5% |
| store | 1000 | 0.4 ms | 1.0 ms | 1.5 ms | 0.3% |
| **pipeline** | 1000 | 271.2 ms | 422.1 ms | 454.7 ms | 100% |

Pipeline p50 271.2 ms of end-to-end p50 1999.5 ms — the decomposition accounts for about 14% of the measured latency; the remaining 1728.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 1.3 ms | 1.8 ms | 0.4% |
| reconstruct | 500 | 5.0 ms | 6.4 ms | 7.2 ms | 2.7% |
| outbox_commit | 500 | 191.9 ms | 393.6 ms | 420.5 ms | 75.6% |
| drain | 500 | 38.2 ms | 78.5 ms | 82.5 ms | 20.6% |
| publish | 500 | 0.7 ms | 1.6 ms | 2.6 ms | 0.5% |
| store | 500 | 0.4 ms | 0.6 ms | 1.0 ms | 0.2% |
| **pipeline** | 500 | 243.2 ms | 412.7 ms | 438.1 ms | 100% |

Pipeline p50 243.2 ms of end-to-end p50 1107.1 ms — the decomposition accounts for about 22% of the measured latency; the remaining 863.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 1.4 ms | 1.8 ms | 0.5% |
| reconstruct | 500 | 5.0 ms | 6.7 ms | 7.6 ms | 3.0% |
| outbox_commit | 500 | 192.3 ms | 387.5 ms | 417.9 ms | 75.2% |
| drain | 500 | 38.8 ms | 77.2 ms | 83.2 ms | 20.7% |
| publish | 500 | 0.7 ms | 1.8 ms | 2.6 ms | 0.5% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 0.2% |
| **pipeline** | 500 | 245.1 ms | 404.8 ms | 433.4 ms | 100% |

Pipeline p50 245.1 ms of end-to-end p50 1223.9 ms — the decomposition accounts for about 20% of the measured latency; the remaining 978.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-50k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-08T00:57:57Z.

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
| 1 | adapter | 1000 | 2043.8 ms | 3335.3 ms | 3449.9 ms | 21.3 ms | 3471.7 ms | 0 | 0 | 1.6 ms |
| 1 | adapter | 500 | 1129.8 ms | 1789.5 ms | 1834.4 ms | 34.7 ms | 1841.3 ms | 0 | 0 | 0.6 ms |
| 10 | adapter | 500 | 1310.4 ms | 2074.3 ms | 2113.5 ms | 57.8 ms | 2119.7 ms | 0 | 0 | 1.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.8 ms | 1.3 ms | 1.7 ms | 0.3% |
| reconstruct | 1000 | 5.1 ms | 6.7 ms | 7.7 ms | 2.3% |
| outbox_commit | 1000 | 211.6 ms | 405.8 ms | 440.3 ms | 73.7% |
| drain | 1000 | 48.9 ms | 96.9 ms | 114.2 ms | 23.0% |
| publish | 1000 | 0.8 ms | 1.9 ms | 2.9 ms | 0.5% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.6 ms | 0.2% |
| **pipeline** | 1000 | 274.5 ms | 426.4 ms | 458.9 ms | 100% |

Pipeline p50 274.5 ms of end-to-end p50 2043.8 ms — the decomposition accounts for about 13% of the measured latency; the remaining 1769.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.8 ms | 1.2 ms | 1.8 ms | 0.4% |
| reconstruct | 500 | 5.1 ms | 6.7 ms | 7.9 ms | 2.9% |
| outbox_commit | 500 | 191.8 ms | 395.7 ms | 428.6 ms | 74.6% |
| drain | 500 | 39.9 ms | 78.7 ms | 84.0 ms | 21.4% |
| publish | 500 | 0.6 ms | 2.0 ms | 3.0 ms | 0.5% |
| store | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 0.2% |
| **pipeline** | 500 | 250.1 ms | 413.7 ms | 442.5 ms | 100% |

Pipeline p50 250.1 ms of end-to-end p50 1129.8 ms — the decomposition accounts for about 22% of the measured latency; the remaining 879.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 1.3 ms | 2.0 ms | 0.4% |
| reconstruct | 500 | 5.0 ms | 6.7 ms | 7.9 ms | 2.5% |
| outbox_commit | 500 | 202.2 ms | 396.1 ms | 427.3 ms | 75.3% |
| drain | 500 | 41.8 ms | 78.0 ms | 84.4 ms | 21.2% |
| publish | 500 | 0.6 ms | 1.5 ms | 2.8 ms | 0.4% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 0.2% |
| **pipeline** | 500 | 254.3 ms | 414.3 ms | 444.2 ms | 100% |

Pipeline p50 254.3 ms of end-to-end p50 1310.4 ms — the decomposition accounts for about 19% of the measured latency; the remaining 1056.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-50k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-08T01:00:02Z.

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
| 1 | adapter | 1000 | 1995.8 ms | 3243.7 ms | 3287.4 ms | 21.0 ms | 3316.3 ms | 0 | 0 | 1.4 ms |
| 1 | adapter | 500 | 1092.2 ms | 1730.8 ms | 1769.2 ms | 19.4 ms | 1779.6 ms | 0 | 0 | 1.3 ms |
| 10 | adapter | 500 | 1324.4 ms | 2039.9 ms | 2085.7 ms | 21.4 ms | 2097.4 ms | 0 | 0 | 1.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.8 ms | 1.3 ms | 1.7 ms | 0.4% |
| reconstruct | 1000 | 5.1 ms | 6.7 ms | 7.8 ms | 2.4% |
| outbox_commit | 1000 | 207.2 ms | 406.3 ms | 438.6 ms | 74.1% |
| drain | 1000 | 45.8 ms | 93.0 ms | 114.2 ms | 22.4% |
| publish | 1000 | 0.8 ms | 1.9 ms | 2.8 ms | 0.5% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.4 ms | 0.3% |
| **pipeline** | 1000 | 267.7 ms | 426.6 ms | 456.6 ms | 100% |

Pipeline p50 267.7 ms of end-to-end p50 1995.8 ms — the decomposition accounts for about 13% of the measured latency; the remaining 1728.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 1.3 ms | 1.8 ms | 0.4% |
| reconstruct | 500 | 5.0 ms | 6.6 ms | 7.4 ms | 3.0% |
| outbox_commit | 500 | 189.7 ms | 394.2 ms | 418.6 ms | 74.6% |
| drain | 500 | 38.8 ms | 80.7 ms | 94.1 ms | 21.2% |
| publish | 500 | 0.7 ms | 1.7 ms | 2.6 ms | 0.5% |
| store | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 0.2% |
| **pipeline** | 500 | 242.5 ms | 412.5 ms | 434.1 ms | 100% |

Pipeline p50 242.5 ms of end-to-end p50 1092.2 ms — the decomposition accounts for about 22% of the measured latency; the remaining 849.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 1.3 ms | 1.9 ms | 0.4% |
| reconstruct | 500 | 5.0 ms | 6.7 ms | 8.1 ms | 2.8% |
| outbox_commit | 500 | 200.7 ms | 395.6 ms | 432.4 ms | 75.0% |
| drain | 500 | 40.8 ms | 77.3 ms | 87.2 ms | 21.1% |
| publish | 500 | 0.7 ms | 1.9 ms | 2.7 ms | 0.4% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 0.2% |
| **pipeline** | 500 | 256.4 ms | 415.4 ms | 449.3 ms | 100% |

Pipeline p50 256.4 ms of end-to-end p50 1324.4 ms — the decomposition accounts for about 19% of the measured latency; the remaining 1068.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-50k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-08T01:02:01Z.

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
| 1 | adapter | 1000 | 1971.0 ms | 3281.3 ms | 3395.1 ms | 20.9 ms | 3419.8 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 500 | 1006.3 ms | 1554.1 ms | 1608.4 ms | 15.0 ms | 1621.3 ms | 0 | 0 | 0.4 ms |
| 10 | adapter | 500 | 1302.9 ms | 2030.9 ms | 2086.7 ms | 24.5 ms | 2097.4 ms | 0 | 0 | 1.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.8 ms | 1.3 ms | 1.8 ms | 0.4% |
| reconstruct | 1000 | 5.0 ms | 6.8 ms | 8.0 ms | 2.3% |
| outbox_commit | 1000 | 208.3 ms | 402.9 ms | 439.2 ms | 73.2% |
| drain | 1000 | 49.9 ms | 98.3 ms | 113.2 ms | 23.5% |
| publish | 1000 | 0.8 ms | 1.9 ms | 2.8 ms | 0.5% |
| store | 1000 | 0.5 ms | 1.0 ms | 1.4 ms | 0.3% |
| **pipeline** | 1000 | 271.9 ms | 423.3 ms | 454.9 ms | 100% |

Pipeline p50 271.9 ms of end-to-end p50 1971.0 ms — the decomposition accounts for about 14% of the measured latency; the remaining 1699.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 1.2 ms | 1.5 ms | 0.4% |
| reconstruct | 500 | 5.0 ms | 6.6 ms | 7.4 ms | 2.7% |
| outbox_commit | 500 | 194.1 ms | 393.3 ms | 423.1 ms | 75.2% |
| drain | 500 | 39.9 ms | 79.1 ms | 84.6 ms | 21.0% |
| publish | 500 | 0.7 ms | 1.9 ms | 2.9 ms | 0.4% |
| store | 500 | 0.4 ms | 0.6 ms | 1.0 ms | 0.2% |
| **pipeline** | 500 | 248.4 ms | 414.4 ms | 436.6 ms | 100% |

Pipeline p50 248.4 ms of end-to-end p50 1006.3 ms — the decomposition accounts for about 25% of the measured latency; the remaining 757.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.7 ms | 1.2 ms | 1.7 ms | 0.4% |
| reconstruct | 500 | 5.0 ms | 6.6 ms | 7.9 ms | 2.8% |
| outbox_commit | 500 | 202.4 ms | 398.1 ms | 433.8 ms | 75.5% |
| drain | 500 | 40.9 ms | 80.3 ms | 89.0 ms | 20.7% |
| publish | 500 | 0.7 ms | 1.7 ms | 2.4 ms | 0.4% |
| store | 500 | 0.4 ms | 0.6 ms | 0.9 ms | 0.2% |
| **pipeline** | 500 | 259.3 ms | 417.7 ms | 449.9 ms | 100% |

Pipeline p50 259.3 ms of end-to-end p50 1302.9 ms — the decomposition accounts for about 20% of the measured latency; the remaining 1043.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-50k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-08T01:04:06Z.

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
| 1 | adapter | 1000 | 2054.2 ms | 3423.7 ms | 3514.3 ms | 21.1 ms | 3535.2 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 500 | 1155.6 ms | 1771.8 ms | 1813.0 ms | 16.2 ms | 1826.3 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 1235.8 ms | 2084.0 ms | 2115.2 ms | 15.4 ms | 2123.6 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.8 ms | 1.3 ms | 1.9 ms | 0.4% |
| reconstruct | 1000 | 5.1 ms | 6.8 ms | 7.8 ms | 2.4% |
| outbox_commit | 1000 | 213.5 ms | 407.7 ms | 439.5 ms | 73.7% |
| drain | 1000 | 48.3 ms | 92.8 ms | 123.3 ms | 22.9% |
| publish | 1000 | 0.8 ms | 2.0 ms | 2.9 ms | 0.5% |
| store | 1000 | 0.4 ms | 1.0 ms | 1.4 ms | 0.3% |
| **pipeline** | 1000 | 275.4 ms | 428.5 ms | 455.4 ms | 100% |

Pipeline p50 275.4 ms of end-to-end p50 2054.2 ms — the decomposition accounts for about 13% of the measured latency; the remaining 1778.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.8 ms | 1.2 ms | 1.7 ms | 0.4% |
| reconstruct | 500 | 5.0 ms | 6.6 ms | 7.3 ms | 2.8% |
| outbox_commit | 500 | 196.0 ms | 392.0 ms | 425.1 ms | 75.0% |
| drain | 500 | 39.7 ms | 78.5 ms | 83.3 ms | 21.1% |
| publish | 500 | 0.7 ms | 1.6 ms | 2.6 ms | 0.4% |
| store | 500 | 0.4 ms | 0.6 ms | 1.3 ms | 0.2% |
| **pipeline** | 500 | 250.9 ms | 409.5 ms | 438.7 ms | 100% |

Pipeline p50 250.9 ms of end-to-end p50 1155.6 ms — the decomposition accounts for about 22% of the measured latency; the remaining 904.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.8 ms | 1.3 ms | 1.9 ms | 0.4% |
| reconstruct | 500 | 5.0 ms | 6.7 ms | 7.9 ms | 2.7% |
| outbox_commit | 500 | 202.8 ms | 395.7 ms | 429.1 ms | 75.3% |
| drain | 500 | 42.1 ms | 82.1 ms | 94.7 ms | 20.8% |
| publish | 500 | 0.7 ms | 1.6 ms | 3.0 ms | 0.4% |
| store | 500 | 0.4 ms | 0.7 ms | 1.1 ms | 0.2% |
| **pipeline** | 500 | 256.4 ms | 414.0 ms | 445.9 ms | 100% |

Pipeline p50 256.4 ms of end-to-end p50 1235.8 ms — the decomposition accounts for about 21% of the measured latency; the remaining 979.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

