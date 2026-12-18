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

## mongo-kafka-c2b-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T20:56:12Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0045% | 3/66795 | 134 | 134 | 0/366 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.9 ms | 9.1 ms | 11.7 ms | 3.1 ms | 24.5 ms | 0 | 0 | 4.5 ms |
| 1 | adapter | 1000 | 67.1 ms | 259.5 ms | 319.0 ms | 14.9 ms | 333.4 ms | 0 | 0 | 4.5 ms |
| 1 | basyx | 500 | 6.0 ms | 7.1 ms | 7.8 ms | 2.1 ms | 16.8 ms | 0 | 0 | 4.6 ms |
| 1 | adapter | 500 | 492.2 ms | 854.8 ms | 872.1 ms | 19.2 ms | 876.0 ms | 0 | 0 | 4.6 ms |
| 10 | basyx | 366 | -798.8 ms | -78.4 ms | -28.6 ms | -1605.0 ms | 7.3 ms | 364 | 134 | 792.3 ms |
| 10 | adapter | 500 | 3248.3 ms | 6003.5 ms | 6245.2 ms | 19.5 ms | 6314.3 ms | 0 | 0 | 792.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.3 ms | 0.9 ms | 1.0 ms | 1.5% |
| reconstruct | 1000 | 18.6 ms | 24.6 ms | 27.5 ms | 92.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.7 ms | 1.2 ms | 1.6 ms | 3.6% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.2 ms | 2.1% |
| **pipeline** | 1000 | 20.1 ms | 26.1 ms | 29.7 ms | 100% |

Pipeline p50 20.1 ms of end-to-end p50 67.1 ms — the decomposition accounts for about 30% of the measured latency; the remaining 47.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.8 ms | 0.8% |
| reconstruct | 500 | 18.1 ms | 22.9 ms | 24.5 ms | 94.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.5 ms | 0.8 ms | 1.5 ms | 2.8% |
| store | 500 | 0.3 ms | 0.5 ms | 0.9 ms | 1.6% |
| **pipeline** | 500 | 19.1 ms | 24.1 ms | 25.6 ms | 100% |

Pipeline p50 19.1 ms of end-to-end p50 492.2 ms — the decomposition accounts for about 4% of the measured latency; the remaining 473.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.6 ms | 0.7% |
| reconstruct | 500 | 19.1 ms | 23.2 ms | 24.2 ms | 94.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.5 ms | 0.8 ms | 1.5 ms | 2.7% |
| store | 500 | 0.3 ms | 0.6 ms | 1.1 ms | 1.6% |
| **pipeline** | 500 | 20.2 ms | 24.4 ms | 25.6 ms | 100% |

Pipeline p50 20.2 ms of end-to-end p50 3248.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3228.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T20:58:00Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0110% | 9/81810 | 95 | 95 | 0/405 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.9 ms | 6.7 ms | 7.2 ms | 3.9 ms | 13.9 ms | 0 | 0 | 4.3 ms |
| 1 | adapter | 1000 | 1118.0 ms | 2659.6 ms | 2763.9 ms | 21.5 ms | 2800.3 ms | 0 | 0 | 4.3 ms |
| 1 | basyx | 500 | 5.7 ms | 6.5 ms | 6.9 ms | -1.4 ms | 8.2 ms | 1 | 0 | 4.3 ms |
| 1 | adapter | 500 | 664.8 ms | 1336.6 ms | 1407.7 ms | 18.4 ms | 1417.0 ms | 0 | 0 | 4.3 ms |
| 10 | basyx | 405 | -1347.0 ms | -194.4 ms | -57.9 ms | -2516.5 ms | 7.4 ms | 404 | 95 | 1243.2 ms |
| 10 | adapter | 500 | 3152.0 ms | 5890.0 ms | 6086.7 ms | 20.8 ms | 6129.4 ms | 0 | 0 | 1243.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.5 ms | 0.8 ms | 0.8% |
| reconstruct | 1000 | 18.3 ms | 23.5 ms | 26.2 ms | 95.5% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.4 ms | 0.8 ms | 1.3 ms | 2.4% |
| store | 1000 | 0.2 ms | 0.5 ms | 1.1 ms | 1.3% |
| **pipeline** | 1000 | 19.2 ms | 24.6 ms | 27.3 ms | 100% |

Pipeline p50 19.2 ms of end-to-end p50 1118.0 ms — the decomposition accounts for about 2% of the measured latency; the remaining 1098.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.8 ms | 0.8% |
| reconstruct | 500 | 18.1 ms | 23.8 ms | 28.6 ms | 95.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.4 ms | 0.7 ms | 1.0 ms | 2.2% |
| store | 500 | 0.2 ms | 0.4 ms | 0.9 ms | 1.2% |
| **pipeline** | 500 | 18.8 ms | 25.4 ms | 29.6 ms | 100% |

Pipeline p50 18.8 ms of end-to-end p50 664.8 ms — the decomposition accounts for about 3% of the measured latency; the remaining 646.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.7 ms | 0.8% |
| reconstruct | 500 | 18.5 ms | 23.2 ms | 24.2 ms | 95.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.4 ms | 0.7 ms | 1.4 ms | 2.3% |
| store | 500 | 0.2 ms | 0.5 ms | 1.0 ms | 1.1% |
| **pipeline** | 500 | 19.5 ms | 24.2 ms | 25.2 ms | 100% |

Pipeline p50 19.5 ms of end-to-end p50 3152.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3132.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T20:59:46Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0011% | 1/92235 | 70 | 70 | 0/430 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.6 ms | 6.5 ms | 6.9 ms | 3.2 ms | 16.9 ms | 0 | 0 | 4.5 ms |
| 1 | adapter | 1000 | 1999.1 ms | 3912.1 ms | 3945.1 ms | 22.4 ms | 3954.3 ms | 0 | 0 | 4.5 ms |
| 1 | basyx | 500 | 5.6 ms | 6.4 ms | 6.9 ms | 3.6 ms | 17.2 ms | 0 | 0 | 4.5 ms |
| 1 | adapter | 500 | 974.5 ms | 1566.9 ms | 1644.9 ms | 19.5 ms | 1658.9 ms | 0 | 0 | 4.5 ms |
| 10 | basyx | 430 | -1137.9 ms | -206.5 ms | -62.4 ms | -2398.2 ms | 4.7 ms | 429 | 70 | 1146.8 ms |
| 10 | adapter | 500 | 3140.6 ms | 5762.2 ms | 6039.3 ms | 17.9 ms | 6098.3 ms | 0 | 0 | 1146.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.5 ms | 0.8 ms | 0.9% |
| reconstruct | 1000 | 19.7 ms | 26.3 ms | 29.1 ms | 95.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.4 ms | 0.7 ms | 1.5 ms | 2.3% |
| store | 1000 | 0.2 ms | 0.5 ms | 0.9 ms | 1.1% |
| **pipeline** | 1000 | 20.6 ms | 27.5 ms | 30.2 ms | 100% |

Pipeline p50 20.6 ms of end-to-end p50 1999.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 1978.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 1.1 ms | 0.8% |
| reconstruct | 500 | 18.5 ms | 24.6 ms | 29.6 ms | 95.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.4 ms | 0.7 ms | 1.9 ms | 2.3% |
| store | 500 | 0.2 ms | 0.5 ms | 1.2 ms | 1.2% |
| **pipeline** | 500 | 19.4 ms | 25.9 ms | 31.1 ms | 100% |

Pipeline p50 19.4 ms of end-to-end p50 974.5 ms — the decomposition accounts for about 2% of the measured latency; the remaining 955.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.6 ms | 0.7% |
| reconstruct | 500 | 18.6 ms | 23.2 ms | 24.3 ms | 95.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.4 ms | 0.7 ms | 1.3 ms | 2.3% |
| store | 500 | 0.2 ms | 0.5 ms | 1.3 ms | 1.4% |
| **pipeline** | 500 | 19.5 ms | 24.3 ms | 25.3 ms | 100% |

Pipeline p50 19.5 ms of end-to-end p50 3140.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3121.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T21:01:33Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0100% | 9/90100 | 75 | 75 | 0/425 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.7 ms | 6.6 ms | 7.2 ms | 2.4 ms | 16.2 ms | 0 | 0 | 4.4 ms |
| 1 | adapter | 1000 | 1661.0 ms | 3355.4 ms | 3497.4 ms | 19.8 ms | 3599.5 ms | 0 | 0 | 4.4 ms |
| 1 | basyx | 500 | 5.5 ms | 6.4 ms | 6.9 ms | 3.2 ms | 16.3 ms | 0 | 0 | 4.4 ms |
| 1 | adapter | 500 | 803.3 ms | 2101.1 ms | 2239.0 ms | 18.7 ms | 2259.7 ms | 0 | 0 | 4.4 ms |
| 10 | basyx | 425 | -1337.6 ms | -210.5 ms | -68.6 ms | -2665.0 ms | -3.8 ms | 425 | 75 | 1350.1 ms |
| 10 | adapter | 500 | 3125.7 ms | 5837.3 ms | 6075.9 ms | 24.2 ms | 6117.2 ms | 0 | 0 | 1350.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.5 ms | 0.7 ms | 0.8% |
| reconstruct | 1000 | 18.9 ms | 25.3 ms | 28.6 ms | 95.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.4 ms | 0.7 ms | 1.2 ms | 2.2% |
| store | 1000 | 0.2 ms | 0.4 ms | 1.0 ms | 1.2% |
| **pipeline** | 1000 | 19.8 ms | 26.4 ms | 29.7 ms | 100% |

Pipeline p50 19.8 ms of end-to-end p50 1661.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 1641.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.8 ms | 0.8% |
| reconstruct | 500 | 19.6 ms | 26.3 ms | 28.6 ms | 95.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.4 ms | 2.2% |
| store | 500 | 0.2 ms | 0.6 ms | 1.7 ms | 1.3% |
| **pipeline** | 500 | 20.5 ms | 27.4 ms | 29.9 ms | 100% |

Pipeline p50 20.5 ms of end-to-end p50 803.3 ms — the decomposition accounts for about 3% of the measured latency; the remaining 782.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.6 ms | 0.7% |
| reconstruct | 500 | 18.5 ms | 23.0 ms | 24.9 ms | 95.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.4 ms | 0.9 ms | 2.0 ms | 2.5% |
| store | 500 | 0.2 ms | 0.5 ms | 0.9 ms | 1.3% |
| **pipeline** | 500 | 19.5 ms | 24.3 ms | 26.0 ms | 100% |

Pipeline p50 19.5 ms of end-to-end p50 3125.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3106.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T21:03:20Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0043% | 4/93961 | 66 | 66 | 0/434 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.6 ms | 6.5 ms | 7.0 ms | 3.4 ms | 19.3 ms | 0 | 0 | 4.2 ms |
| 1 | adapter | 1000 | 2154.7 ms | 4089.8 ms | 4228.8 ms | 18.9 ms | 4235.5 ms | 0 | 0 | 4.2 ms |
| 1 | basyx | 500 | 5.6 ms | 6.4 ms | 6.8 ms | 4.0 ms | 7.2 ms | 0 | 0 | 4.4 ms |
| 1 | adapter | 500 | 918.5 ms | 1511.1 ms | 1588.1 ms | 21.1 ms | 1604.7 ms | 0 | 0 | 4.4 ms |
| 10 | basyx | 434 | -1343.2 ms | -203.5 ms | -47.2 ms | -2642.5 ms | -9.6 ms | 434 | 66 | 1325.8 ms |
| 10 | adapter | 500 | 3379.7 ms | 6093.3 ms | 6297.0 ms | 4.4 ms | 6352.6 ms | 0 | 0 | 1325.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.5 ms | 0.7 ms | 0.8% |
| reconstruct | 1000 | 19.1 ms | 25.8 ms | 28.1 ms | 95.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.4 ms | 0.8 ms | 1.5 ms | 2.2% |
| store | 1000 | 0.2 ms | 0.5 ms | 1.1 ms | 1.1% |
| **pipeline** | 1000 | 20.0 ms | 26.8 ms | 29.0 ms | 100% |

Pipeline p50 20.0 ms of end-to-end p50 2154.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2134.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.7 ms | 0.7% |
| reconstruct | 500 | 18.0 ms | 24.0 ms | 27.5 ms | 96.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.4 ms | 0.6 ms | 1.3 ms | 2.1% |
| store | 500 | 0.2 ms | 0.4 ms | 0.8 ms | 1.1% |
| **pipeline** | 500 | 18.7 ms | 24.9 ms | 28.9 ms | 100% |

Pipeline p50 18.7 ms of end-to-end p50 918.5 ms — the decomposition accounts for about 2% of the measured latency; the remaining 899.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.7 ms | 0.8% |
| reconstruct | 500 | 19.3 ms | 23.8 ms | 26.6 ms | 95.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.4 ms | 0.7 ms | 1.1 ms | 2.3% |
| store | 500 | 0.2 ms | 0.5 ms | 1.3 ms | 1.3% |
| **pipeline** | 500 | 20.3 ms | 24.7 ms | 27.7 ms | 100% |

Pipeline p50 20.3 ms of end-to-end p50 3379.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3359.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

