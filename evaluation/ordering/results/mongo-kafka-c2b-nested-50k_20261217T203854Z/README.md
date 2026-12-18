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

## mongo-kafka-c2b-nested-50k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T20:38:54Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0034% | 1/29161 | 258 | 258 | 0/242 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.5 ms | 8.3 ms | 9.2 ms | 3.9 ms | 23.2 ms | 0 | 0 | 2.1 ms |
| 1 | adapter | 1000 | 6.1 ms | 8.0 ms | 9.4 ms | 3.5 ms | 11.9 ms | 0 | 0 | 2.1 ms |
| 1 | basyx | 500 | 6.2 ms | 6.6 ms | 6.9 ms | 5.0 ms | 16.8 ms | 0 | 0 | 2.0 ms |
| 1 | adapter | 500 | 5.9 ms | 7.3 ms | 9.1 ms | 4.2 ms | 16.6 ms | 0 | 0 | 2.0 ms |
| 10 | basyx | 242 | -44.6 ms | -3.9 ms | 4.1 ms | -84.7 ms | 46.9 ms | 238 | 258 | 48.2 ms |
| 10 | adapter | 500 | 668.5 ms | 1284.4 ms | 1328.1 ms | 8.2 ms | 1341.8 ms | 0 | 0 | 48.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.2 ms | 0.3 ms | 0.9% |
| reconstruct | 1000 | 5.1 ms | 6.5 ms | 7.7 ms | 83.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.5 ms | 1.1 ms | 1.4 ms | 9.5% |
| store | 1000 | 0.3 ms | 0.8 ms | 1.2 ms | 6.2% |
| **pipeline** | 1000 | 6.1 ms | 7.9 ms | 9.0 ms | 100% |

Pipeline p50 6.1 ms of end-to-end p50 6.1 ms — the decomposition accounts for about 100% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.0% |
| reconstruct | 500 | 5.1 ms | 6.3 ms | 7.4 ms | 86.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 7.5% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 4.9% |
| **pipeline** | 500 | 5.9 ms | 7.1 ms | 8.5 ms | 100% |

Pipeline p50 5.9 ms of end-to-end p50 5.9 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 0.8% |
| reconstruct | 500 | 4.4 ms | 6.2 ms | 6.9 ms | 86.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.4 ms | 7.3% |
| store | 500 | 0.2 ms | 0.6 ms | 1.1 ms | 5.2% |
| **pipeline** | 500 | 5.3 ms | 7.2 ms | 8.1 ms | 100% |

Pipeline p50 5.3 ms of end-to-end p50 668.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 663.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-50k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T20:40:19Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0113% | 4/35245 | 234 | 234 | 0/266 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.9 ms | 6.3 ms | 7.0 ms | 4.3 ms | 11.8 ms | 0 | 0 | 2.0 ms |
| 1 | adapter | 1000 | 5.8 ms | 7.4 ms | 8.7 ms | 3.9 ms | 9.8 ms | 0 | 0 | 2.0 ms |
| 1 | basyx | 500 | 5.8 ms | 6.0 ms | 6.3 ms | 4.1 ms | 11.1 ms | 0 | 0 | 1.9 ms |
| 1 | adapter | 500 | 5.8 ms | 7.4 ms | 8.7 ms | 4.1 ms | 10.1 ms | 0 | 0 | 1.9 ms |
| 10 | basyx | 266 | -185.6 ms | -41.9 ms | -14.1 ms | -290.3 ms | 1.0 ms | 265 | 234 | 187.4 ms |
| 10 | adapter | 500 | 796.5 ms | 1571.8 ms | 1644.7 ms | 6.2 ms | 1663.8 ms | 0 | 0 | 187.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 1.0% |
| reconstruct | 1000 | 5.1 ms | 6.4 ms | 7.4 ms | 88.9% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 6.2% |
| store | 1000 | 0.2 ms | 0.4 ms | 0.4 ms | 3.9% |
| **pipeline** | 1000 | 5.7 ms | 7.2 ms | 8.3 ms | 100% |

Pipeline p50 5.7 ms of end-to-end p50 5.8 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.2 ms | 0.2 ms | 1.0% |
| reconstruct | 500 | 5.1 ms | 6.5 ms | 7.7 ms | 90.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 5.2% |
| store | 500 | 0.2 ms | 0.3 ms | 0.3 ms | 3.3% |
| **pipeline** | 500 | 5.7 ms | 7.2 ms | 8.3 ms | 100% |

Pipeline p50 5.7 ms of end-to-end p50 5.8 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 0.8% |
| reconstruct | 500 | 4.5 ms | 6.3 ms | 7.3 ms | 90.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.7 ms | 4.9% |
| store | 500 | 0.2 ms | 0.4 ms | 1.0 ms | 3.9% |
| **pipeline** | 500 | 5.0 ms | 7.0 ms | 7.9 ms | 100% |

Pipeline p50 5.0 ms of end-to-end p50 796.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 791.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-50k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T20:41:41Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/34716 | 236 | 236 | 0/264 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.8 ms | 6.0 ms | 6.2 ms | 4.5 ms | 7.4 ms | 0 | 0 | 1.8 ms |
| 1 | adapter | 1000 | 5.9 ms | 7.8 ms | 9.1 ms | 4.2 ms | 12.5 ms | 0 | 0 | 1.8 ms |
| 1 | basyx | 500 | 5.8 ms | 6.0 ms | 6.2 ms | 4.4 ms | 11.5 ms | 0 | 0 | 1.8 ms |
| 1 | adapter | 500 | 5.9 ms | 8.2 ms | 9.3 ms | 4.5 ms | 22.4 ms | 0 | 0 | 1.8 ms |
| 10 | basyx | 264 | -159.8 ms | -45.6 ms | -11.3 ms | -273.7 ms | 7.8 ms | 263 | 236 | 161.3 ms |
| 10 | adapter | 500 | 900.0 ms | 1701.2 ms | 1782.8 ms | 7.8 ms | 1804.3 ms | 0 | 0 | 161.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.2 ms | 0.3 ms | 1.0% |
| reconstruct | 1000 | 5.2 ms | 6.8 ms | 8.0 ms | 90.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 5.4% |
| store | 1000 | 0.2 ms | 0.3 ms | 0.3 ms | 3.3% |
| **pipeline** | 1000 | 5.7 ms | 7.5 ms | 8.7 ms | 100% |

Pipeline p50 5.7 ms of end-to-end p50 5.9 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.0% |
| reconstruct | 500 | 5.2 ms | 7.1 ms | 8.0 ms | 90.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 5.5% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 3.4% |
| **pipeline** | 500 | 5.8 ms | 8.0 ms | 8.7 ms | 100% |

Pipeline p50 5.8 ms of end-to-end p50 5.9 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 0.9% |
| reconstruct | 500 | 4.8 ms | 6.8 ms | 7.7 ms | 90.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.0 ms | 4.8% |
| store | 500 | 0.2 ms | 0.4 ms | 1.2 ms | 3.7% |
| **pipeline** | 500 | 5.4 ms | 7.6 ms | 8.5 ms | 100% |

Pipeline p50 5.4 ms of end-to-end p50 900.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 894.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-50k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T20:43:02Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/33411 | 241 | 241 | 0/259 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.7 ms | 6.0 ms | 6.1 ms | 4.3 ms | 17.0 ms | 0 | 0 | 1.9 ms |
| 1 | adapter | 1000 | 5.8 ms | 7.8 ms | 8.9 ms | 4.1 ms | 10.1 ms | 0 | 0 | 1.9 ms |
| 1 | basyx | 500 | 5.6 ms | 5.9 ms | 6.1 ms | 4.3 ms | 6.3 ms | 0 | 0 | 1.9 ms |
| 1 | adapter | 500 | 5.7 ms | 6.3 ms | 7.8 ms | 4.5 ms | 8.6 ms | 0 | 0 | 1.9 ms |
| 10 | basyx | 259 | -168.0 ms | -33.8 ms | -8.7 ms | -323.8 ms | -3.8 ms | 259 | 241 | 173.6 ms |
| 10 | adapter | 500 | 760.0 ms | 1442.7 ms | 1497.7 ms | 8.4 ms | 1508.0 ms | 0 | 0 | 173.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.2 ms | 0.2 ms | 1.0% |
| reconstruct | 1000 | 5.1 ms | 6.8 ms | 7.8 ms | 90.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 5.1% |
| store | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 3.1% |
| **pipeline** | 1000 | 5.6 ms | 7.5 ms | 8.5 ms | 100% |

Pipeline p50 5.6 ms of end-to-end p50 5.8 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 0.9% |
| reconstruct | 500 | 5.0 ms | 5.6 ms | 6.9 ms | 90.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 5.1% |
| store | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 3.2% |
| **pipeline** | 500 | 5.6 ms | 6.1 ms | 7.6 ms | 100% |

Pipeline p50 5.6 ms of end-to-end p50 5.7 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 0.7% |
| reconstruct | 500 | 4.3 ms | 6.0 ms | 6.4 ms | 90.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.2 ms | 0.4 ms | 1.4 ms | 5.0% |
| store | 500 | 0.2 ms | 0.3 ms | 0.8 ms | 3.6% |
| **pipeline** | 500 | 4.8 ms | 6.7 ms | 7.8 ms | 100% |

Pipeline p50 4.8 ms of end-to-end p50 760.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 755.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-50k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T20:44:22Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0029% | 1/34453 | 237 | 237 | 0/263 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.7 ms | 5.9 ms | 6.2 ms | 4.4 ms | 18.5 ms | 0 | 0 | 1.8 ms |
| 1 | adapter | 1000 | 5.8 ms | 7.2 ms | 8.5 ms | 4.4 ms | 10.5 ms | 0 | 0 | 1.8 ms |
| 1 | basyx | 500 | 5.7 ms | 5.9 ms | 6.0 ms | 4.3 ms | 9.9 ms | 0 | 0 | 1.9 ms |
| 1 | adapter | 500 | 5.8 ms | 7.6 ms | 8.8 ms | 4.4 ms | 10.2 ms | 0 | 0 | 1.9 ms |
| 10 | basyx | 263 | -249.3 ms | -46.0 ms | -5.4 ms | -425.9 ms | 6.2 ms | 262 | 237 | 253.3 ms |
| 10 | adapter | 500 | 769.3 ms | 1429.2 ms | 1478.8 ms | 7.3 ms | 1489.5 ms | 0 | 0 | 253.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.2 ms | 0.2 ms | 1.0% |
| reconstruct | 1000 | 5.1 ms | 6.3 ms | 7.6 ms | 90.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 5.1% |
| store | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 3.1% |
| **pipeline** | 1000 | 5.6 ms | 6.9 ms | 8.2 ms | 100% |

Pipeline p50 5.6 ms of end-to-end p50 5.8 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.2 ms | 0.3 ms | 1.0% |
| reconstruct | 500 | 5.1 ms | 6.8 ms | 7.7 ms | 90.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 5.4% |
| store | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 3.5% |
| **pipeline** | 500 | 5.7 ms | 7.5 ms | 8.7 ms | 100% |

Pipeline p50 5.7 ms of end-to-end p50 5.8 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 0.7% |
| reconstruct | 500 | 4.3 ms | 5.9 ms | 6.5 ms | 91.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 4.7% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 3.6% |
| **pipeline** | 500 | 4.7 ms | 6.5 ms | 7.4 ms | 100% |

Pipeline p50 4.7 ms of end-to-end p50 769.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 764.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

