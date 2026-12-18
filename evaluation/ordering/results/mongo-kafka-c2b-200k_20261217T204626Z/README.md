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

## mongo-kafka-c2b-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T20:46:26Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0065% | 4/61075 | 150 | 150 | 0/350 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | -50.3 ms | 7.1 ms | 8.2 ms | -121.0 ms | 17.3 ms | 767 | 0 | 60.0 ms |
| 1 | adapter | 1000 | 4221.9 ms | 9891.1 ms | 10354.7 ms | 23.3 ms | 10509.8 ms | 0 | 0 | 60.0 ms |
| 1 | basyx | 500 | -75.6 ms | -0.3 ms | 5.3 ms | -190.4 ms | 5.9 ms | 475 | 0 | 83.6 ms |
| 1 | adapter | 500 | 3274.0 ms | 5955.0 ms | 6231.4 ms | 26.4 ms | 6325.9 ms | 0 | 0 | 83.6 ms |
| 10 | basyx | 350 | -2081.8 ms | -435.8 ms | -182.8 ms | -3832.1 ms | -55.1 ms | 350 | 150 | 1958.7 ms |
| 10 | adapter | 500 | 3658.5 ms | 6820.8 ms | 7092.7 ms | 22.5 ms | 7148.4 ms | 0 | 0 | 1958.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.5 ms | 1.0 ms | 0.9% |
| reconstruct | 1000 | 19.5 ms | 26.8 ms | 28.9 ms | 93.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.7 ms | 1.2 ms | 2.1 ms | 3.4% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.5 ms | 2.0% |
| **pipeline** | 1000 | 20.9 ms | 28.4 ms | 30.5 ms | 100% |

Pipeline p50 20.9 ms of end-to-end p50 4221.9 ms — the decomposition accounts for about 0% of the measured latency; the remaining 4201.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.9 ms | 0.9% |
| reconstruct | 500 | 20.1 ms | 26.0 ms | 28.9 ms | 94.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.5 ms | 1.0 ms | 1.8 ms | 2.8% |
| store | 500 | 0.3 ms | 0.6 ms | 1.2 ms | 1.5% |
| **pipeline** | 500 | 21.1 ms | 27.6 ms | 30.2 ms | 100% |

Pipeline p50 21.1 ms of end-to-end p50 3274.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3252.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 1.0 ms | 0.9% |
| reconstruct | 500 | 19.8 ms | 26.3 ms | 28.1 ms | 94.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 0.9 ms | 1.6 ms | 2.8% |
| store | 500 | 0.3 ms | 0.6 ms | 1.3 ms | 1.5% |
| **pipeline** | 500 | 21.0 ms | 27.7 ms | 29.6 ms | 100% |

Pipeline p50 21.0 ms of end-to-end p50 3658.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3637.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T20:48:15Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0055% | 4/73153 | 117 | 117 | 0/383 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | -146.5 ms | -24.5 ms | -7.0 ms | -314.0 ms | 5.3 ms | 997 | 0 | 154.0 ms |
| 1 | adapter | 1000 | 6191.1 ms | 12558.1 ms | 13227.0 ms | 26.2 ms | 13363.9 ms | 0 | 0 | 154.0 ms |
| 1 | basyx | 500 | -333.7 ms | -69.0 ms | -7.3 ms | -406.4 ms | 5.4 ms | 496 | 0 | 341.1 ms |
| 1 | adapter | 500 | 3076.4 ms | 6291.7 ms | 6523.5 ms | 27.2 ms | 6565.6 ms | 0 | 0 | 341.1 ms |
| 10 | basyx | 383 | -2082.4 ms | -202.1 ms | -92.3 ms | -3933.6 ms | -73.5 ms | 383 | 117 | 2008.0 ms |
| 10 | adapter | 500 | 3550.6 ms | 6435.7 ms | 6765.3 ms | 4.6 ms | 6837.6 ms | 0 | 0 | 2008.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.5 ms | 0.7 ms | 0.8% |
| reconstruct | 1000 | 19.6 ms | 26.0 ms | 28.3 ms | 95.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.5 ms | 0.7 ms | 1.3 ms | 2.4% |
| store | 1000 | 0.2 ms | 0.6 ms | 1.6 ms | 1.3% |
| **pipeline** | 1000 | 20.5 ms | 27.2 ms | 29.6 ms | 100% |

Pipeline p50 20.5 ms of end-to-end p50 6191.1 ms — the decomposition accounts for about 0% of the measured latency; the remaining 6170.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.6 ms | 0.8% |
| reconstruct | 500 | 18.7 ms | 26.1 ms | 28.0 ms | 95.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.4 ms | 0.7 ms | 1.1 ms | 2.2% |
| store | 500 | 0.2 ms | 0.4 ms | 0.8 ms | 1.1% |
| **pipeline** | 500 | 19.5 ms | 27.2 ms | 29.4 ms | 100% |

Pipeline p50 19.5 ms of end-to-end p50 3076.4 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3056.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.8 ms | 0.9% |
| reconstruct | 500 | 19.7 ms | 26.2 ms | 27.9 ms | 95.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.5 ms | 0.7 ms | 1.0 ms | 2.4% |
| store | 500 | 0.2 ms | 0.4 ms | 1.2 ms | 1.2% |
| **pipeline** | 500 | 20.8 ms | 27.3 ms | 29.2 ms | 100% |

Pipeline p50 20.8 ms of end-to-end p50 3550.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3529.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T20:50:02Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0084% | 6/71631 | 121 | 121 | 0/379 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | -348.9 ms | -78.3 ms | -31.1 ms | -460.1 ms | 4.5 ms | 998 | 0 | 356.5 ms |
| 1 | adapter | 1000 | 6565.3 ms | 13150.3 ms | 13729.1 ms | 20.4 ms | 13858.5 ms | 0 | 0 | 356.5 ms |
| 1 | basyx | 500 | -263.3 ms | -77.8 ms | -20.7 ms | -340.8 ms | 3.7 ms | 498 | 0 | 270.5 ms |
| 1 | adapter | 500 | 3410.3 ms | 6328.3 ms | 6583.5 ms | 23.2 ms | 6644.7 ms | 0 | 0 | 270.5 ms |
| 10 | basyx | 379 | -2134.7 ms | -214.3 ms | -106.8 ms | -3858.9 ms | -73.3 ms | 379 | 121 | 2047.1 ms |
| 10 | adapter | 500 | 3111.7 ms | 5990.1 ms | 6242.6 ms | 3.7 ms | 6313.6 ms | 0 | 0 | 2047.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.5 ms | 0.7 ms | 0.8% |
| reconstruct | 1000 | 19.6 ms | 26.7 ms | 28.5 ms | 95.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.4 ms | 0.7 ms | 1.2 ms | 2.2% |
| store | 1000 | 0.2 ms | 0.4 ms | 1.0 ms | 1.2% |
| **pipeline** | 1000 | 20.5 ms | 27.8 ms | 29.7 ms | 100% |

Pipeline p50 20.5 ms of end-to-end p50 6565.3 ms — the decomposition accounts for about 0% of the measured latency; the remaining 6544.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.9 ms | 0.9% |
| reconstruct | 500 | 19.3 ms | 26.6 ms | 28.1 ms | 95.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.5 ms | 0.7 ms | 1.0 ms | 2.3% |
| store | 500 | 0.2 ms | 0.6 ms | 1.5 ms | 1.4% |
| **pipeline** | 500 | 20.4 ms | 27.8 ms | 29.6 ms | 100% |

Pipeline p50 20.4 ms of end-to-end p50 3410.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3389.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.8 ms | 0.8% |
| reconstruct | 500 | 18.8 ms | 23.2 ms | 24.4 ms | 95.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.5 ms | 0.7 ms | 1.2 ms | 2.6% |
| store | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 1.3% |
| **pipeline** | 500 | 19.8 ms | 24.2 ms | 25.6 ms | 100% |

Pipeline p50 19.8 ms of end-to-end p50 3111.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3092.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T20:51:50Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0013% | 1/77421 | 106 | 106 | 0/394 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | -245.6 ms | -80.3 ms | -10.1 ms | -329.4 ms | 5.1 ms | 995 | 0 | 253.8 ms |
| 1 | adapter | 1000 | 6796.6 ms | 13168.9 ms | 13751.1 ms | 20.9 ms | 13918.2 ms | 0 | 0 | 253.8 ms |
| 1 | basyx | 500 | -327.0 ms | -80.6 ms | -13.8 ms | -527.3 ms | 5.0 ms | 497 | 0 | 334.6 ms |
| 1 | adapter | 500 | 3240.0 ms | 6262.8 ms | 6524.6 ms | 24.7 ms | 6571.3 ms | 0 | 0 | 334.6 ms |
| 10 | basyx | 394 | -2160.6 ms | -237.0 ms | -108.7 ms | -3886.8 ms | -75.2 ms | 394 | 106 | 2082.1 ms |
| 10 | adapter | 500 | 3199.5 ms | 5940.7 ms | 6241.4 ms | -0.9 ms | 6308.9 ms | 1 | 0 | 2082.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.5 ms | 0.9 ms | 0.9% |
| reconstruct | 1000 | 19.7 ms | 26.3 ms | 28.3 ms | 95.6% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.4 ms | 0.7 ms | 1.2 ms | 2.2% |
| store | 1000 | 0.2 ms | 0.5 ms | 1.7 ms | 1.3% |
| **pipeline** | 1000 | 20.6 ms | 27.5 ms | 29.6 ms | 100% |

Pipeline p50 20.6 ms of end-to-end p50 6796.6 ms — the decomposition accounts for about 0% of the measured latency; the remaining 6776.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.8 ms | 0.9% |
| reconstruct | 500 | 19.7 ms | 24.3 ms | 26.8 ms | 95.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.4 ms | 0.7 ms | 1.1 ms | 2.2% |
| store | 500 | 0.2 ms | 0.4 ms | 1.3 ms | 1.3% |
| **pipeline** | 500 | 20.6 ms | 25.5 ms | 28.0 ms | 100% |

Pipeline p50 20.6 ms of end-to-end p50 3240.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3219.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.7 ms | 0.8% |
| reconstruct | 500 | 18.6 ms | 22.9 ms | 24.5 ms | 95.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.5 ms | 0.7 ms | 1.6 ms | 2.5% |
| store | 500 | 0.2 ms | 0.5 ms | 1.1 ms | 1.3% |
| **pipeline** | 500 | 19.6 ms | 24.1 ms | 25.7 ms | 100% |

Pipeline p50 19.6 ms of end-to-end p50 3199.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3179.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T20:53:38Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/78210 | 104 | 104 | 0/396 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | -239.7 ms | -30.4 ms | -8.5 ms | -369.7 ms | 4.9 ms | 997 | 0 | 248.0 ms |
| 1 | adapter | 1000 | 6857.0 ms | 13519.5 ms | 14026.7 ms | 21.7 ms | 14129.7 ms | 0 | 0 | 248.0 ms |
| 1 | basyx | 500 | -256.2 ms | -68.6 ms | -19.2 ms | -471.3 ms | 4.5 ms | 498 | 0 | 264.2 ms |
| 1 | adapter | 500 | 3223.4 ms | 6091.6 ms | 6301.9 ms | 24.0 ms | 6367.1 ms | 0 | 0 | 264.2 ms |
| 10 | basyx | 396 | -2124.1 ms | -238.1 ms | -123.4 ms | -3860.5 ms | -82.3 ms | 396 | 104 | 2034.1 ms |
| 10 | adapter | 500 | 3461.7 ms | 6865.0 ms | 7153.6 ms | -18.5 ms | 7233.8 ms | 2 | 0 | 2034.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.5 ms | 0.7 ms | 0.8% |
| reconstruct | 1000 | 19.9 ms | 26.6 ms | 28.5 ms | 95.6% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.5 ms | 0.7 ms | 1.4 ms | 2.3% |
| store | 1000 | 0.2 ms | 0.4 ms | 1.2 ms | 1.2% |
| **pipeline** | 1000 | 20.8 ms | 27.7 ms | 29.7 ms | 100% |

Pipeline p50 20.8 ms of end-to-end p50 6857.0 ms — the decomposition accounts for about 0% of the measured latency; the remaining 6836.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.7 ms | 0.8% |
| reconstruct | 500 | 19.1 ms | 25.4 ms | 27.9 ms | 95.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.4 ms | 0.7 ms | 1.4 ms | 2.3% |
| store | 500 | 0.2 ms | 0.5 ms | 1.0 ms | 1.2% |
| **pipeline** | 500 | 20.0 ms | 26.2 ms | 29.4 ms | 100% |

Pipeline p50 20.0 ms of end-to-end p50 3223.4 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3203.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.8 ms | 0.9% |
| reconstruct | 500 | 20.7 ms | 27.6 ms | 29.0 ms | 95.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.5 ms | 0.7 ms | 1.4 ms | 2.4% |
| store | 500 | 0.3 ms | 0.6 ms | 1.3 ms | 1.4% |
| **pipeline** | 500 | 21.7 ms | 28.7 ms | 30.4 ms | 100% |

Pipeline p50 21.7 ms of end-to-end p50 3461.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3440.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

