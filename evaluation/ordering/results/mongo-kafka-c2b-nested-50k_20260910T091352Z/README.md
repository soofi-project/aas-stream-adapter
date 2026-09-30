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

Where a cell shows fewer **events** than **commits** on an MQTT run, part of the gap is transport, not publisher: BaSyx' MQTT feature publishes at QoS 0, so the broker is free to drop under load, and a subscription cannot ask for more than was published. Each dropped message either raises `Lost` by one (it carried a value nothing else carried) or lowers `Stale` by one (it was the duplicate), and which of the two is not recoverable — so the publisher's own loss in such a cell is bounded below by `Stale` and above by `Lost` rather than being a single number. Cells with `Events` = `Commits` are unaffected, as are all Kafka cells.

## mongo-kafka-c2b-nested-50k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:14:48Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0075% | 1/13366 | 336 | 336 | 0/164 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 2.2 ms | 5.4 ms | 8.1 ms | -0.5 ms | 13.6 ms | 1 | 0 | 4.5 ms |
| 1 | adapter | 1000 | 7.3 ms | 10.3 ms | 13.3 ms | 2.1 ms | 19.6 ms | 0 | 0 | 4.5 ms |
| 1 | basyx | 500 | 1.6 ms | 3.6 ms | 6.1 ms | 0.0 ms | 8.4 ms | 0 | 0 | 4.6 ms |
| 1 | adapter | 500 | 6.9 ms | 9.4 ms | 11.7 ms | 2.1 ms | 13.6 ms | 0 | 0 | 4.6 ms |
| 10 | basyx | 164 | -22.9 ms | 31.8 ms | 55.1 ms | -48.3 ms | 56.8 ms | 143 | 336 | 27.7 ms |
| 10 | adapter | 500 | 630.5 ms | 884.5 ms | 929.7 ms | 13.3 ms | 945.3 ms | 0 | 0 | 27.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.3 ms | 0.5 ms | 1.6% |
| reconstruct | 1000 | 5.2 ms | 6.3 ms | 7.6 ms | 72.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 1.2 ms | 2.0 ms | 3.4 ms | 18.1% |
| store | 1000 | 0.5 ms | 1.0 ms | 2.4 ms | 8.0% |
| **pipeline** | 1000 | 7.2 ms | 9.1 ms | 11.1 ms | 100% |

Pipeline p50 7.2 ms of end-to-end p50 7.3 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.3 ms | 0.4 ms | 1.6% |
| reconstruct | 500 | 5.0 ms | 6.2 ms | 7.5 ms | 75.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 1.1 ms | 1.6 ms | 2.6 ms | 16.6% |
| store | 500 | 0.4 ms | 0.6 ms | 0.9 ms | 6.5% |
| **pipeline** | 500 | 6.7 ms | 8.4 ms | 9.7 ms | 100% |

Pipeline p50 6.7 ms of end-to-end p50 6.9 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.2 ms | 0.3 ms | 0.8% |
| reconstruct | 500 | 4.9 ms | 8.5 ms | 10.0 ms | 74.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 1.0 ms | 2.3 ms | 3.6 ms | 16.9% |
| store | 500 | 0.4 ms | 1.1 ms | 2.3 ms | 7.4% |
| **pipeline** | 500 | 6.5 ms | 11.8 ms | 13.7 ms | 100% |

Pipeline p50 6.5 ms of end-to-end p50 630.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 624.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-50k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:16:15Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/10153 | 357 | 357 | 0/143 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.6 ms | 4.1 ms | 7.1 ms | -3.3 ms | 14.3 ms | 6 | 0 | 4.5 ms |
| 1 | adapter | 1000 | 7.0 ms | 10.5 ms | 15.7 ms | 2.1 ms | 51.9 ms | 0 | 0 | 4.5 ms |
| 1 | basyx | 500 | 1.1 ms | 3.7 ms | 7.1 ms | -5.3 ms | 10.6 ms | 7 | 0 | 4.3 ms |
| 1 | adapter | 500 | 6.9 ms | 9.8 ms | 12.8 ms | 1.7 ms | 16.9 ms | 0 | 0 | 4.3 ms |
| 10 | basyx | 143 | -286.2 ms | -38.4 ms | -19.5 ms | -437.6 ms | -5.3 ms | 143 | 357 | 297.3 ms |
| 10 | adapter | 500 | 781.9 ms | 1376.0 ms | 1435.0 ms | 9.3 ms | 1447.3 ms | 0 | 0 | 297.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.3 ms | 0.5 ms | 1.9% |
| reconstruct | 1000 | 5.3 ms | 7.1 ms | 8.4 ms | 77.0% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 1.0 ms | 1.6 ms | 2.8 ms | 15.4% |
| store | 1000 | 0.3 ms | 0.6 ms | 1.3 ms | 5.5% |
| **pipeline** | 1000 | 6.8 ms | 9.2 ms | 11.0 ms | 100% |

Pipeline p50 6.8 ms of end-to-end p50 7.0 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.3 ms | 0.4 ms | 1.8% |
| reconstruct | 500 | 5.1 ms | 6.9 ms | 7.8 ms | 78.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.9 ms | 1.5 ms | 2.7 ms | 14.7% |
| store | 500 | 0.3 ms | 0.5 ms | 1.0 ms | 5.3% |
| **pipeline** | 500 | 6.6 ms | 8.9 ms | 9.9 ms | 100% |

Pipeline p50 6.6 ms of end-to-end p50 6.9 ms — the decomposition accounts for about 96% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 0.8% |
| reconstruct | 500 | 4.6 ms | 6.9 ms | 8.8 ms | 78.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.8 ms | 1.9 ms | 2.9 ms | 14.9% |
| store | 500 | 0.3 ms | 0.6 ms | 1.2 ms | 5.7% |
| **pipeline** | 500 | 5.7 ms | 9.0 ms | 11.3 ms | 100% |

Pipeline p50 5.7 ms of end-to-end p50 781.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 776.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-50k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:17:38Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0084% | 1/11935 | 345 | 345 | 0/155 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.0 ms | 3.0 ms | 4.7 ms | -11.7 ms | 9.5 ms | 7 | 0 | 4.5 ms |
| 1 | adapter | 1000 | 6.6 ms | 8.8 ms | 12.1 ms | 2.1 ms | 17.4 ms | 0 | 0 | 4.5 ms |
| 1 | basyx | 500 | 1.0 ms | 3.0 ms | 4.9 ms | -1.5 ms | 6.6 ms | 6 | 0 | 4.2 ms |
| 1 | adapter | 500 | 6.8 ms | 9.2 ms | 11.4 ms | 2.1 ms | 13.6 ms | 0 | 0 | 4.2 ms |
| 10 | basyx | 155 | -361.4 ms | -51.8 ms | -14.1 ms | -437.4 ms | -7.3 ms | 155 | 345 | 358.2 ms |
| 10 | adapter | 500 | 748.8 ms | 1435.8 ms | 1487.5 ms | 10.0 ms | 1504.4 ms | 0 | 0 | 358.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.3 ms | 0.4 ms | 1.7% |
| reconstruct | 1000 | 5.0 ms | 5.7 ms | 7.2 ms | 78.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.9 ms | 1.4 ms | 2.0 ms | 14.7% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 5.2% |
| **pipeline** | 1000 | 6.4 ms | 7.5 ms | 8.9 ms | 100% |

Pipeline p50 6.4 ms of end-to-end p50 6.6 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.3 ms | 0.4 ms | 1.6% |
| reconstruct | 500 | 5.1 ms | 5.9 ms | 7.1 ms | 78.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.9 ms | 1.5 ms | 2.0 ms | 14.9% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 5.1% |
| **pipeline** | 500 | 6.5 ms | 7.8 ms | 9.2 ms | 100% |

Pipeline p50 6.5 ms of end-to-end p50 6.8 ms — the decomposition accounts for about 96% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.2 ms | 0.3 ms | 1.0% |
| reconstruct | 500 | 4.6 ms | 6.5 ms | 8.2 ms | 78.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.8 ms | 1.7 ms | 3.3 ms | 15.0% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 5.5% |
| **pipeline** | 500 | 5.8 ms | 8.8 ms | 10.9 ms | 100% |

Pipeline p50 5.8 ms of end-to-end p50 748.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 743.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-50k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:19:00Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/12880 | 339 | 339 | 0/161 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.0 ms | 2.9 ms | 4.5 ms | -2.6 ms | 10.4 ms | 8 | 0 | 4.3 ms |
| 1 | adapter | 1000 | 6.6 ms | 8.9 ms | 10.7 ms | 1.6 ms | 16.2 ms | 0 | 0 | 4.3 ms |
| 1 | basyx | 500 | 1.1 ms | 2.2 ms | 4.4 ms | -6.9 ms | 11.1 ms | 5 | 0 | 4.4 ms |
| 1 | adapter | 500 | 6.7 ms | 8.5 ms | 9.6 ms | 1.6 ms | 16.4 ms | 0 | 0 | 4.4 ms |
| 10 | basyx | 161 | -329.5 ms | -32.9 ms | -6.6 ms | -404.8 ms | -2.8 ms | 161 | 339 | 327.7 ms |
| 10 | adapter | 500 | 735.5 ms | 1420.7 ms | 1477.7 ms | 9.0 ms | 1489.9 ms | 0 | 0 | 327.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.3 ms | 0.4 ms | 1.6% |
| reconstruct | 1000 | 5.0 ms | 5.9 ms | 7.2 ms | 78.6% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.9 ms | 1.4 ms | 2.0 ms | 14.5% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 5.2% |
| **pipeline** | 1000 | 6.4 ms | 7.7 ms | 9.0 ms | 100% |

Pipeline p50 6.4 ms of end-to-end p50 6.6 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.3 ms | 0.4 ms | 1.7% |
| reconstruct | 500 | 5.0 ms | 6.0 ms | 7.1 ms | 78.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.1% |
| publish | 500 | 0.9 ms | 1.3 ms | 1.6 ms | 14.4% |
| store | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 5.3% |
| **pipeline** | 500 | 6.5 ms | 7.9 ms | 9.0 ms | 100% |

Pipeline p50 6.5 ms of end-to-end p50 6.7 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 0.8% |
| reconstruct | 500 | 4.6 ms | 6.7 ms | 7.6 ms | 78.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.8 ms | 1.7 ms | 2.5 ms | 14.7% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 5.6% |
| **pipeline** | 500 | 5.8 ms | 8.6 ms | 10.3 ms | 100% |

Pipeline p50 5.8 ms of end-to-end p50 735.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 729.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-50k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:20:22Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0077% | 1/13041 | 338 | 338 | 0/162 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.0 ms | 2.1 ms | 4.0 ms | -1.9 ms | 6.2 ms | 6 | 0 | 4.2 ms |
| 1 | adapter | 1000 | 6.7 ms | 9.1 ms | 11.8 ms | 1.6 ms | 15.4 ms | 0 | 0 | 4.2 ms |
| 1 | basyx | 500 | 1.0 ms | 2.1 ms | 4.4 ms | -2.0 ms | 8.7 ms | 1 | 0 | 4.3 ms |
| 1 | adapter | 500 | 6.7 ms | 8.9 ms | 12.2 ms | 1.5 ms | 14.2 ms | 0 | 0 | 4.3 ms |
| 10 | basyx | 162 | -372.4 ms | -28.9 ms | -11.0 ms | -483.6 ms | 1.6 ms | 161 | 338 | 373.1 ms |
| 10 | adapter | 500 | 727.4 ms | 1363.4 ms | 1416.0 ms | 9.6 ms | 1434.8 ms | 0 | 0 | 373.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.3 ms | 0.4 ms | 1.6% |
| reconstruct | 1000 | 5.0 ms | 5.9 ms | 7.2 ms | 78.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.9 ms | 1.4 ms | 2.3 ms | 14.4% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.7 ms | 5.1% |
| **pipeline** | 1000 | 6.4 ms | 7.8 ms | 9.0 ms | 100% |

Pipeline p50 6.4 ms of end-to-end p50 6.7 ms — the decomposition accounts for about 96% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 1.7% |
| reconstruct | 500 | 5.1 ms | 6.0 ms | 7.3 ms | 78.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.9 ms | 1.4 ms | 2.2 ms | 14.8% |
| store | 500 | 0.3 ms | 0.5 ms | 1.5 ms | 5.4% |
| **pipeline** | 500 | 6.5 ms | 8.1 ms | 9.3 ms | 100% |

Pipeline p50 6.5 ms of end-to-end p50 6.7 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.2 ms | 0.3 ms | 0.8% |
| reconstruct | 500 | 4.4 ms | 6.4 ms | 8.4 ms | 79.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.7 ms | 1.6 ms | 2.4 ms | 14.1% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 5.6% |
| **pipeline** | 500 | 5.5 ms | 8.4 ms | 10.8 ms | 100% |

Pipeline p50 5.5 ms of end-to-end p50 727.4 ms — the decomposition accounts for about 1% of the measured latency; the remaining 721.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

