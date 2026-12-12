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

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T02:13:20Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/11325 | 349 | 349 | 0/151 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.7 ms | 9.3 ms | 11.2 ms | -11.5 ms | 15.5 ms | 2 | 0 | 5.3 ms |
| 1 | adapter | 1000 | 824.1 ms | 2215.2 ms | 2318.2 ms | 15.5 ms | 2326.4 ms | 0 | 0 | 5.3 ms |
| 1 | basyx | 500 | 6.0 ms | 6.9 ms | 9.1 ms | 3.2 ms | 14.8 ms | 0 | 0 | 5.2 ms |
| 1 | adapter | 500 | 1116.1 ms | 1922.8 ms | 1968.2 ms | 17.1 ms | 1975.4 ms | 0 | 0 | 5.2 ms |
| 10 | basyx | 151 | -1457.3 ms | -177.3 ms | 7.4 ms | -2823.3 ms | 9.6 ms | 149 | 349 | 1509.0 ms |
| 10 | adapter | 500 | 2595.7 ms | 4705.9 ms | 4876.1 ms | 19.5 ms | 4918.1 ms | 0 | 0 | 1509.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.6 ms | 0.9 ms | 1.2% |
| reconstruct | 1000 | 16.1 ms | 18.4 ms | 20.2 ms | 90.1% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.9 ms | 1.7 ms | 2.1 ms | 5.3% |
| store | 1000 | 0.5 ms | 1.1 ms | 1.9 ms | 3.4% |
| **pipeline** | 1000 | 17.8 ms | 20.7 ms | 22.9 ms | 100% |

Pipeline p50 17.8 ms of end-to-end p50 824.1 ms — the decomposition accounts for about 2% of the measured latency; the remaining 806.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.6 ms | 0.8 ms | 1.1% |
| reconstruct | 500 | 15.7 ms | 17.7 ms | 19.6 ms | 91.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.7 ms | 1.2 ms | 1.9 ms | 4.6% |
| store | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 2.8% |
| **pipeline** | 500 | 17.1 ms | 19.3 ms | 21.0 ms | 100% |

Pipeline p50 17.1 ms of end-to-end p50 1116.1 ms — the decomposition accounts for about 2% of the measured latency; the remaining 1099.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 1.0 ms | 1.1% |
| reconstruct | 500 | 15.1 ms | 19.4 ms | 21.2 ms | 90.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.8 ms | 1.4 ms | 1.9 ms | 5.0% |
| store | 500 | 0.5 ms | 1.0 ms | 1.3 ms | 3.1% |
| **pipeline** | 500 | 16.6 ms | 21.7 ms | 23.6 ms | 100% |

Pipeline p50 16.6 ms of end-to-end p50 2595.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2579.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T02:14:58Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0129% | 1/7750 | 375 | 375 | 0/125 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.8 ms | 6.7 ms | 9.8 ms | 2.2 ms | 14.6 ms | 0 | 0 | 5.2 ms |
| 1 | adapter | 1000 | 2496.7 ms | 4396.6 ms | 4521.1 ms | 18.0 ms | 4539.0 ms | 0 | 0 | 5.2 ms |
| 1 | basyx | 500 | 5.4 ms | 6.2 ms | 9.6 ms | 0.0 ms | 11.6 ms | 0 | 0 | 5.1 ms |
| 1 | adapter | 500 | 1411.0 ms | 2417.2 ms | 2482.5 ms | 15.8 ms | 2487.1 ms | 0 | 0 | 5.1 ms |
| 10 | basyx | 125 | -1605.1 ms | -194.5 ms | -101.0 ms | -2847.3 ms | 5.9 ms | 124 | 375 | 1547.9 ms |
| 10 | adapter | 500 | 2562.0 ms | 4698.2 ms | 4916.9 ms | 22.9 ms | 4966.6 ms | 0 | 0 | 1547.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.5 ms | 0.9 ms | 1.1% |
| reconstruct | 1000 | 15.8 ms | 18.1 ms | 21.1 ms | 92.6% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.6 ms | 1.1 ms | 1.6 ms | 3.9% |
| store | 1000 | 0.4 ms | 0.6 ms | 0.9 ms | 2.4% |
| **pipeline** | 1000 | 17.0 ms | 19.6 ms | 22.5 ms | 100% |

Pipeline p50 17.0 ms of end-to-end p50 2496.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2479.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.8 ms | 1.1% |
| reconstruct | 500 | 15.5 ms | 17.7 ms | 18.8 ms | 92.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 1.2 ms | 1.6 ms | 3.7% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 2.2% |
| **pipeline** | 500 | 16.7 ms | 19.0 ms | 20.2 ms | 100% |

Pipeline p50 16.7 ms of end-to-end p50 1411.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 1394.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.8 ms | 1.1% |
| reconstruct | 500 | 15.0 ms | 17.7 ms | 20.3 ms | 92.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 1.2 ms | 1.4 ms | 4.0% |
| store | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 2.4% |
| **pipeline** | 500 | 16.3 ms | 19.2 ms | 21.8 ms | 100% |

Pipeline p50 16.3 ms of end-to-end p50 2562.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2545.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T02:16:37Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/9730 | 360 | 360 | 0/140 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.3 ms | 6.0 ms | 7.8 ms | -6.0 ms | 12.2 ms | 2 | 0 | 5.2 ms |
| 1 | adapter | 1000 | 2869.6 ms | 4758.5 ms | 4885.1 ms | 19.0 ms | 4903.3 ms | 0 | 0 | 5.2 ms |
| 1 | basyx | 500 | 5.4 ms | 6.0 ms | 7.5 ms | 0.6 ms | 8.8 ms | 0 | 0 | 5.0 ms |
| 1 | adapter | 500 | 1426.7 ms | 2434.4 ms | 2494.3 ms | 15.9 ms | 2502.9 ms | 0 | 0 | 5.0 ms |
| 10 | basyx | 140 | -1490.8 ms | -178.1 ms | -20.8 ms | -2912.7 ms | 5.9 ms | 139 | 360 | 1520.3 ms |
| 10 | adapter | 500 | 2636.7 ms | 4645.5 ms | 4844.8 ms | 22.0 ms | 4882.3 ms | 0 | 0 | 1520.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.5 ms | 0.8 ms | 1.1% |
| reconstruct | 1000 | 15.5 ms | 17.6 ms | 19.5 ms | 93.0% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.5 ms | 1.0 ms | 1.5 ms | 3.7% |
| store | 1000 | 0.3 ms | 0.6 ms | 1.0 ms | 2.2% |
| **pipeline** | 1000 | 16.6 ms | 18.8 ms | 20.9 ms | 100% |

Pipeline p50 16.6 ms of end-to-end p50 2869.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2853.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.8 ms | 1.1% |
| reconstruct | 500 | 15.5 ms | 17.6 ms | 19.7 ms | 92.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.5 ms | 1.0 ms | 1.6 ms | 3.7% |
| store | 500 | 0.3 ms | 0.6 ms | 1.1 ms | 2.2% |
| **pipeline** | 500 | 16.7 ms | 18.8 ms | 20.9 ms | 100% |

Pipeline p50 16.7 ms of end-to-end p50 1426.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 1410.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.7 ms | 1.1% |
| reconstruct | 500 | 14.8 ms | 18.4 ms | 21.2 ms | 92.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 1.1 ms | 1.4 ms | 4.0% |
| store | 500 | 0.4 ms | 0.7 ms | 1.1 ms | 2.5% |
| **pipeline** | 500 | 16.1 ms | 20.0 ms | 22.7 ms | 100% |

Pipeline p50 16.1 ms of end-to-end p50 2636.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2620.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T02:18:14Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/10296 | 356 | 356 | 0/144 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.4 ms | 6.2 ms | 9.0 ms | -1.1 ms | 10.9 ms | 1 | 0 | 5.1 ms |
| 1 | adapter | 1000 | 2983.3 ms | 5081.6 ms | 5239.8 ms | 18.3 ms | 5260.3 ms | 0 | 0 | 5.1 ms |
| 1 | basyx | 500 | 5.3 ms | 6.3 ms | 9.5 ms | 0.0 ms | 12.7 ms | 0 | 0 | 5.1 ms |
| 1 | adapter | 500 | 1458.0 ms | 2562.9 ms | 2638.5 ms | 17.0 ms | 2645.4 ms | 0 | 0 | 5.1 ms |
| 10 | basyx | 144 | -1445.2 ms | -300.0 ms | -101.2 ms | -2902.6 ms | -90.7 ms | 144 | 356 | 1560.8 ms |
| 10 | adapter | 500 | 2601.8 ms | 4631.6 ms | 4835.6 ms | 14.6 ms | 4874.4 ms | 0 | 0 | 1560.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.5 ms | 0.8 ms | 1.1% |
| reconstruct | 1000 | 15.5 ms | 17.8 ms | 19.8 ms | 92.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.6 ms | 1.1 ms | 1.6 ms | 3.8% |
| store | 1000 | 0.3 ms | 0.6 ms | 0.9 ms | 2.3% |
| **pipeline** | 1000 | 16.7 ms | 19.1 ms | 20.9 ms | 100% |

Pipeline p50 16.7 ms of end-to-end p50 2983.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2966.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.9 ms | 1.2% |
| reconstruct | 500 | 15.3 ms | 17.3 ms | 18.6 ms | 92.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 1.1 ms | 1.6 ms | 3.8% |
| store | 500 | 0.3 ms | 0.7 ms | 1.0 ms | 2.3% |
| **pipeline** | 500 | 16.5 ms | 18.7 ms | 20.6 ms | 100% |

Pipeline p50 16.5 ms of end-to-end p50 1458.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 1441.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.7 ms | 1.1% |
| reconstruct | 500 | 14.8 ms | 18.0 ms | 20.5 ms | 92.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 1.2 ms | 1.6 ms | 4.1% |
| store | 500 | 0.4 ms | 0.7 ms | 1.0 ms | 2.5% |
| **pipeline** | 500 | 16.0 ms | 19.8 ms | 22.6 ms | 100% |

Pipeline p50 16.0 ms of end-to-end p50 2601.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2585.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T02:19:52Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/9870 | 359 | 359 | 0/141 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.3 ms | 6.0 ms | 8.8 ms | -1.6 ms | 10.4 ms | 2 | 0 | 5.0 ms |
| 1 | adapter | 1000 | 2943.0 ms | 5115.6 ms | 5265.3 ms | 17.6 ms | 5294.0 ms | 0 | 0 | 5.0 ms |
| 1 | basyx | 500 | 5.3 ms | 6.0 ms | 9.0 ms | 2.3 ms | 13.7 ms | 0 | 0 | 5.0 ms |
| 1 | adapter | 500 | 1522.9 ms | 2562.9 ms | 2635.8 ms | 17.2 ms | 2648.2 ms | 0 | 0 | 5.0 ms |
| 10 | basyx | 141 | -1476.4 ms | -199.5 ms | -56.6 ms | -2860.8 ms | 5.0 ms | 140 | 359 | 1523.7 ms |
| 10 | adapter | 500 | 2552.1 ms | 4628.3 ms | 4800.5 ms | 18.1 ms | 4844.7 ms | 0 | 0 | 1523.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.5 ms | 0.8 ms | 1.1% |
| reconstruct | 1000 | 15.4 ms | 17.4 ms | 18.7 ms | 93.0% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.5 ms | 1.0 ms | 1.5 ms | 3.7% |
| store | 1000 | 0.3 ms | 0.6 ms | 0.8 ms | 2.2% |
| **pipeline** | 1000 | 16.6 ms | 18.6 ms | 20.3 ms | 100% |

Pipeline p50 16.6 ms of end-to-end p50 2943.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2926.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.7 ms | 1.1% |
| reconstruct | 500 | 15.4 ms | 17.5 ms | 20.0 ms | 93.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.5 ms | 1.2 ms | 1.7 ms | 3.7% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 2.2% |
| **pipeline** | 500 | 16.6 ms | 18.8 ms | 21.7 ms | 100% |

Pipeline p50 16.6 ms of end-to-end p50 1522.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 1506.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.7 ms | 1.1% |
| reconstruct | 500 | 14.8 ms | 17.8 ms | 20.2 ms | 92.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 1.2 ms | 1.5 ms | 4.0% |
| store | 500 | 0.4 ms | 0.7 ms | 1.0 ms | 2.4% |
| **pipeline** | 500 | 16.0 ms | 18.9 ms | 22.1 ms | 100% |

Pipeline p50 16.0 ms of end-to-end p50 2552.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2536.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

