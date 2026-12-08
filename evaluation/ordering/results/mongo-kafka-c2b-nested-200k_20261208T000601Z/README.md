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

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-08T00:06:01Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0040% | 1/25200 | 275 | 275 | 0/225 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 2.7 ms | 5.4 ms | 8.7 ms | -0.6 ms | 13.3 ms | 1 | 0 | 5.8 ms |
| 1 | adapter | 1000 | 105.5 ms | 309.2 ms | 332.4 ms | 7.5 ms | 339.2 ms | 0 | 0 | 5.8 ms |
| 1 | basyx | 500 | 2.2 ms | 3.6 ms | 7.6 ms | 0.0 ms | 12.3 ms | 0 | 0 | 5.6 ms |
| 1 | adapter | 500 | 305.3 ms | 482.7 ms | 498.4 ms | 18.8 ms | 502.4 ms | 0 | 0 | 5.6 ms |
| 10 | basyx | 225 | -831.7 ms | -54.7 ms | 16.9 ms | -1148.4 ms | 29.4 ms | 222 | 275 | 743.9 ms |
| 10 | adapter | 500 | 2877.1 ms | 4677.2 ms | 4874.2 ms | 23.3 ms | 4920.9 ms | 0 | 0 | 743.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.3 ms | 0.9 ms | 1.3 ms | 1.8% |
| reconstruct | 1000 | 16.3 ms | 18.4 ms | 19.8 ms | 82.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 2.2 ms | 4.1 ms | 5.0 ms | 12.4% |
| store | 1000 | 0.6 ms | 1.2 ms | 1.6 ms | 3.5% |
| **pipeline** | 1000 | 19.9 ms | 22.3 ms | 23.9 ms | 100% |

Pipeline p50 19.9 ms of end-to-end p50 105.5 ms — the decomposition accounts for about 19% of the measured latency; the remaining 85.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.7 ms | 1.4 ms | 1.2% |
| reconstruct | 500 | 15.9 ms | 17.9 ms | 19.7 ms | 83.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 1.9 ms | 4.0 ms | 4.9 ms | 12.3% |
| store | 500 | 0.5 ms | 0.8 ms | 1.1 ms | 2.8% |
| **pipeline** | 500 | 18.9 ms | 21.5 ms | 23.2 ms | 100% |

Pipeline p50 18.9 ms of end-to-end p50 305.3 ms — the decomposition accounts for about 6% of the measured latency; the remaining 286.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.9 ms | 0.9% |
| reconstruct | 500 | 15.0 ms | 24.5 ms | 27.5 ms | 84.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 1.9 ms | 4.1 ms | 6.4 ms | 11.7% |
| store | 500 | 0.5 ms | 1.0 ms | 1.5 ms | 2.9% |
| **pipeline** | 500 | 17.7 ms | 28.4 ms | 33.1 ms | 100% |

Pipeline p50 17.7 ms of end-to-end p50 2877.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2859.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-08T00:07:46Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0202% | 5/24753 | 277 | 277 | 0/223 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 2.1 ms | 3.2 ms | 7.9 ms | -0.5 ms | 11.1 ms | 1 | 0 | 5.7 ms |
| 1 | adapter | 1000 | 656.7 ms | 1336.0 ms | 1353.2 ms | 19.1 ms | 1362.5 ms | 0 | 0 | 5.7 ms |
| 1 | basyx | 500 | 1.7 ms | 2.6 ms | 6.5 ms | -0.5 ms | 10.8 ms | 1 | 0 | 5.6 ms |
| 1 | adapter | 500 | 565.4 ms | 944.8 ms | 955.0 ms | 18.5 ms | 958.4 ms | 0 | 0 | 5.6 ms |
| 10 | basyx | 223 | -1461.8 ms | -266.9 ms | -72.6 ms | -2389.9 ms | 5.6 ms | 222 | 277 | 1430.7 ms |
| 10 | adapter | 500 | 2679.1 ms | 4751.1 ms | 4928.2 ms | 23.9 ms | 4977.1 ms | 0 | 0 | 1430.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.6 ms | 1.0 ms | 1.1% |
| reconstruct | 1000 | 16.0 ms | 18.9 ms | 21.5 ms | 85.2% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 1.8 ms | 3.9 ms | 4.7 ms | 11.2% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.3 ms | 2.5% |
| **pipeline** | 1000 | 18.8 ms | 22.3 ms | 24.8 ms | 100% |

Pipeline p50 18.8 ms of end-to-end p50 656.7 ms — the decomposition accounts for about 3% of the measured latency; the remaining 637.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.6 ms | 0.9 ms | 1.1% |
| reconstruct | 500 | 15.9 ms | 18.1 ms | 21.3 ms | 85.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 1.8 ms | 3.8 ms | 4.3 ms | 11.3% |
| store | 500 | 0.4 ms | 0.8 ms | 1.3 ms | 2.4% |
| **pipeline** | 500 | 18.6 ms | 21.3 ms | 23.9 ms | 100% |

Pipeline p50 18.6 ms of end-to-end p50 565.4 ms — the decomposition accounts for about 3% of the measured latency; the remaining 546.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.8 ms | 1.0% |
| reconstruct | 500 | 15.0 ms | 20.8 ms | 24.0 ms | 85.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 1.7 ms | 3.7 ms | 4.6 ms | 11.1% |
| store | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 2.5% |
| **pipeline** | 500 | 17.5 ms | 24.4 ms | 29.2 ms | 100% |

Pipeline p50 17.5 ms of end-to-end p50 2679.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2661.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-08T00:09:30Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0089% | 2/22366 | 288 | 288 | 0/212 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.6 ms | 2.4 ms | 4.4 ms | -0.8 ms | 12.7 ms | 3 | 0 | 5.6 ms |
| 1 | adapter | 1000 | 982.6 ms | 1632.9 ms | 1644.1 ms | 19.2 ms | 1649.4 ms | 0 | 0 | 5.6 ms |
| 1 | basyx | 500 | 1.7 ms | 2.6 ms | 4.2 ms | -1.4 ms | 7.8 ms | 2 | 0 | 5.6 ms |
| 1 | adapter | 500 | 544.0 ms | 860.4 ms | 868.2 ms | 20.0 ms | 870.1 ms | 0 | 0 | 5.6 ms |
| 10 | basyx | 212 | -1428.5 ms | -198.2 ms | -68.2 ms | -2349.0 ms | -35.0 ms | 212 | 288 | 1410.5 ms |
| 10 | adapter | 500 | 2655.8 ms | 4718.7 ms | 4885.7 ms | 26.6 ms | 4936.2 ms | 0 | 0 | 1410.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.5 ms | 0.9 ms | 1.0% |
| reconstruct | 1000 | 15.7 ms | 17.8 ms | 19.6 ms | 85.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 1.6 ms | 3.8 ms | 4.4 ms | 10.8% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.2 ms | 2.4% |
| **pipeline** | 1000 | 18.2 ms | 20.9 ms | 23.3 ms | 100% |

Pipeline p50 18.2 ms of end-to-end p50 982.6 ms — the decomposition accounts for about 2% of the measured latency; the remaining 964.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.6 ms | 0.9 ms | 1.1% |
| reconstruct | 500 | 15.9 ms | 18.2 ms | 19.6 ms | 85.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 1.8 ms | 3.9 ms | 5.0 ms | 11.4% |
| store | 500 | 0.4 ms | 0.8 ms | 1.0 ms | 2.4% |
| **pipeline** | 500 | 18.5 ms | 21.5 ms | 23.3 ms | 100% |

Pipeline p50 18.5 ms of end-to-end p50 544.0 ms — the decomposition accounts for about 3% of the measured latency; the remaining 525.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.6 ms | 1.3 ms | 1.1% |
| reconstruct | 500 | 14.9 ms | 21.4 ms | 25.2 ms | 85.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 1.7 ms | 3.7 ms | 5.0 ms | 11.2% |
| store | 500 | 0.4 ms | 0.8 ms | 1.3 ms | 2.5% |
| **pipeline** | 500 | 17.5 ms | 25.4 ms | 28.5 ms | 100% |

Pipeline p50 17.5 ms of end-to-end p50 2655.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2638.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-08T00:11:14Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0112% | 3/26796 | 268 | 268 | 0/232 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.6 ms | 2.6 ms | 3.8 ms | -15.3 ms | 9.4 ms | 7 | 0 | 5.6 ms |
| 1 | adapter | 1000 | 1039.6 ms | 1912.0 ms | 1925.6 ms | 22.9 ms | 1936.2 ms | 0 | 0 | 5.6 ms |
| 1 | basyx | 500 | 1.6 ms | 2.4 ms | 4.5 ms | -0.5 ms | 7.9 ms | 1 | 0 | 5.5 ms |
| 1 | adapter | 500 | 683.9 ms | 1183.2 ms | 1193.5 ms | 17.2 ms | 1195.4 ms | 0 | 0 | 5.5 ms |
| 10 | basyx | 232 | -1439.8 ms | -243.6 ms | -45.9 ms | -2536.3 ms | 1.6 ms | 231 | 268 | 1502.0 ms |
| 10 | adapter | 500 | 2639.6 ms | 4663.2 ms | 4856.5 ms | 18.4 ms | 4897.1 ms | 0 | 0 | 1502.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.5 ms | 0.9 ms | 1.0% |
| reconstruct | 1000 | 15.9 ms | 18.7 ms | 21.7 ms | 85.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 1.7 ms | 3.8 ms | 4.6 ms | 10.9% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.2 ms | 2.4% |
| **pipeline** | 1000 | 18.5 ms | 21.8 ms | 24.1 ms | 100% |

Pipeline p50 18.5 ms of end-to-end p50 1039.6 ms — the decomposition accounts for about 2% of the measured latency; the remaining 1021.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.6 ms | 1.0 ms | 1.1% |
| reconstruct | 500 | 15.8 ms | 18.1 ms | 21.9 ms | 85.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 1.8 ms | 3.9 ms | 4.8 ms | 11.5% |
| store | 500 | 0.4 ms | 0.8 ms | 1.2 ms | 2.3% |
| **pipeline** | 500 | 18.5 ms | 21.3 ms | 26.1 ms | 100% |

Pipeline p50 18.5 ms of end-to-end p50 683.9 ms — the decomposition accounts for about 3% of the measured latency; the remaining 665.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.8 ms | 1.0% |
| reconstruct | 500 | 15.0 ms | 21.2 ms | 26.5 ms | 85.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 1.6 ms | 3.9 ms | 5.0 ms | 11.0% |
| store | 500 | 0.4 ms | 0.9 ms | 1.3 ms | 2.5% |
| **pipeline** | 500 | 17.5 ms | 24.9 ms | 30.6 ms | 100% |

Pipeline p50 17.5 ms of end-to-end p50 2639.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2622.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-08T00:12:58Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0208% | 5/24090 | 280 | 280 | 0/220 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.6 ms | 2.6 ms | 4.5 ms | 0.0 ms | 8.9 ms | 0 | 0 | 5.6 ms |
| 1 | adapter | 1000 | 1317.7 ms | 2262.3 ms | 2281.9 ms | 19.0 ms | 2290.0 ms | 0 | 0 | 5.6 ms |
| 1 | basyx | 500 | 1.6 ms | 2.6 ms | 4.9 ms | -0.7 ms | 9.0 ms | 1 | 0 | 5.5 ms |
| 1 | adapter | 500 | 763.0 ms | 1207.4 ms | 1221.5 ms | 17.9 ms | 1227.8 ms | 0 | 0 | 5.5 ms |
| 10 | basyx | 220 | -1278.1 ms | -186.3 ms | -66.1 ms | -2473.2 ms | 0.5 ms | 219 | 280 | 1440.2 ms |
| 10 | adapter | 500 | 2656.7 ms | 4740.1 ms | 4918.4 ms | 25.0 ms | 4957.9 ms | 0 | 0 | 1440.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.6 ms | 0.8 ms | 1.1% |
| reconstruct | 1000 | 15.8 ms | 18.1 ms | 20.6 ms | 85.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 1.6 ms | 3.8 ms | 4.7 ms | 10.9% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.4 ms | 2.4% |
| **pipeline** | 1000 | 18.4 ms | 21.2 ms | 24.2 ms | 100% |

Pipeline p50 18.4 ms of end-to-end p50 1317.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 1299.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.8 ms | 1.0% |
| reconstruct | 500 | 15.8 ms | 18.1 ms | 20.4 ms | 86.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 1.6 ms | 3.6 ms | 4.1 ms | 10.5% |
| store | 500 | 0.4 ms | 0.9 ms | 1.2 ms | 2.3% |
| **pipeline** | 500 | 18.3 ms | 21.2 ms | 24.0 ms | 100% |

Pipeline p50 18.3 ms of end-to-end p50 763.0 ms — the decomposition accounts for about 2% of the measured latency; the remaining 744.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.4 ms | 0.7 ms | 0.9% |
| reconstruct | 500 | 14.9 ms | 20.9 ms | 23.4 ms | 85.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 1.6 ms | 3.7 ms | 4.7 ms | 10.8% |
| store | 500 | 0.4 ms | 0.8 ms | 1.3 ms | 2.5% |
| **pipeline** | 500 | 17.3 ms | 24.3 ms | 27.9 ms | 100% |

Pipeline p50 17.3 ms of end-to-end p50 2656.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2639.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

