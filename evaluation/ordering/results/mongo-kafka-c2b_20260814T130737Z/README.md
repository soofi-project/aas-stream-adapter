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

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T13:09:17Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0080% | 1/12561 | 341 | 341 | 0/159 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 2.1 ms | 5.2 ms | 8.5 ms | 0.0 ms | 11.2 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 2.1 ms | 4.3 ms | 7.5 ms | 0.0 ms | 10.2 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 1.6 ms | 3.3 ms | 5.7 ms | 0.0 ms | 7.0 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.8 ms | 3.5 ms | 5.9 ms | 0.0 ms | 7.3 ms | 0 | 0 | 3.7 ms |
| 10 | basyx | 159 | -5.0 ms | 18.9 ms | 49.3 ms | -12.8 ms | 50.4 ms | 140 | 341 | 9.8 ms |
| 10 | adapter | 500 | 49.0 ms | 79.7 ms | 88.2 ms | 1.6 ms | 91.5 ms | 0 | 0 | 9.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 1.8% |
| reconstruct | 1000 | 0.9 ms | 1.6 ms | 1.8 ms | 44.1% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.8 ms | 1.3 ms | 1.9 ms | 32.5% |
| store | 1000 | 0.5 ms | 0.9 ms | 1.2 ms | 21.5% |
| **pipeline** | 1000 | 2.3 ms | 3.4 ms | 4.6 ms | 100% |

Pipeline p50 2.3 ms of end-to-end p50 2.1 ms — the decomposition accounts for about 112% of the measured latency; the remaining -0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.9% |
| reconstruct | 500 | 0.9 ms | 1.6 ms | 1.8 ms | 50.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.5 ms | 0.8 ms | 0.9 ms | 27.3% |
| store | 500 | 0.4 ms | 0.6 ms | 0.9 ms | 20.0% |
| **pipeline** | 500 | 2.0 ms | 2.6 ms | 3.2 ms | 100% |

Pipeline p50 2.0 ms of end-to-end p50 1.8 ms — the decomposition accounts for about 112% of the measured latency; the remaining -0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.2% |
| reconstruct | 500 | 1.4 ms | 2.8 ms | 3.5 ms | 45.2% |
| handoff | 500 | 0.0 ms | 1.3 ms | 3.0 ms | 7.4% |
| publish | 500 | 0.8 ms | 1.5 ms | 2.1 ms | 23.6% |
| store | 500 | 0.7 ms | 1.6 ms | 3.2 ms | 22.6% |
| **pipeline** | 500 | 3.4 ms | 6.0 ms | 19.8 ms | 100% |

Pipeline p50 3.4 ms of end-to-end p50 49.0 ms — the decomposition accounts for about 7% of the measured latency; the remaining 45.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T13:10:37Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0157% | 2/12720 | 340 | 340 | 0/160 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.2 ms | 3.8 ms | 5.8 ms | -4.6 ms | 14.5 ms | 6 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 1.6 ms | 4.4 ms | 6.4 ms | -3.1 ms | 13.2 ms | 4 | 0 | 3.7 ms |
| 1 | basyx | 500 | 1.1 ms | 2.9 ms | 5.3 ms | -1.6 ms | 7.0 ms | 1 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.5 ms | 3.5 ms | 6.0 ms | -1.6 ms | 8.3 ms | 1 | 0 | 3.7 ms |
| 10 | basyx | 160 | -5.7 ms | -2.6 ms | 1.7 ms | -12.5 ms | 3.4 ms | 157 | 340 | 8.4 ms |
| 10 | adapter | 500 | 135.3 ms | 186.9 ms | 190.3 ms | 2.2 ms | 192.6 ms | 0 | 0 | 8.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 2.0% |
| reconstruct | 1000 | 0.9 ms | 1.7 ms | 2.4 ms | 55.1% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.7 ms | 1.0 ms | 24.2% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.7 ms | 18.5% |
| **pipeline** | 1000 | 1.9 ms | 2.8 ms | 4.2 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 116% of the measured latency; the remaining -0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 2.2% |
| reconstruct | 500 | 0.9 ms | 1.7 ms | 1.9 ms | 56.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 23.7% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 17.2% |
| **pipeline** | 500 | 1.8 ms | 2.6 ms | 2.8 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 1.5 ms — the decomposition accounts for about 117% of the measured latency; the remaining -0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 1.1 ms | 2.1 ms | 2.7 ms | 55.6% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.7 ms | 2.5% |
| publish | 500 | 0.5 ms | 0.9 ms | 1.1 ms | 21.2% |
| store | 500 | 0.4 ms | 0.8 ms | 1.0 ms | 19.3% |
| **pipeline** | 500 | 2.2 ms | 3.5 ms | 4.2 ms | 100% |

Pipeline p50 2.2 ms of end-to-end p50 135.3 ms — the decomposition accounts for about 2% of the measured latency; the remaining 133.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T13:11:54Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0082% | 1/12246 | 343 | 343 | 0/157 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.0 ms | 2.8 ms | 5.1 ms | -0.8 ms | 12.7 ms | 1 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 1.5 ms | 3.2 ms | 5.8 ms | -0.8 ms | 13.2 ms | 1 | 0 | 3.8 ms |
| 1 | basyx | 500 | 1.0 ms | 2.4 ms | 4.3 ms | 0.0 ms | 13.1 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.5 ms | 3.0 ms | 5.8 ms | 0.0 ms | 14.0 ms | 0 | 0 | 3.7 ms |
| 10 | basyx | 157 | -5.8 ms | -2.4 ms | -0.5 ms | -14.9 ms | 0.5 ms | 156 | 343 | 8.5 ms |
| 10 | adapter | 500 | 132.2 ms | 170.6 ms | 171.5 ms | 1.6 ms | 172.3 ms | 0 | 0 | 8.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 2.1% |
| reconstruct | 1000 | 0.9 ms | 1.6 ms | 1.8 ms | 57.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.8 ms | 23.3% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 17.1% |
| **pipeline** | 1000 | 1.7 ms | 2.4 ms | 2.9 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.5 ms — the decomposition accounts for about 109% of the measured latency; the remaining -0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 2.1% |
| reconstruct | 500 | 0.9 ms | 1.5 ms | 1.7 ms | 57.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 23.5% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 17.3% |
| **pipeline** | 500 | 1.7 ms | 2.4 ms | 2.7 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.5 ms — the decomposition accounts for about 112% of the measured latency; the remaining -0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 1.0 ms | 1.9 ms | 2.2 ms | 54.4% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.7 ms | 2.8% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.2 ms | 22.1% |
| store | 500 | 0.4 ms | 0.7 ms | 1.0 ms | 19.5% |
| **pipeline** | 500 | 2.1 ms | 3.3 ms | 3.8 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 132.2 ms — the decomposition accounts for about 2% of the measured latency; the remaining 130.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T13:13:10Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0295% | 3/10153 | 357 | 357 | 0/143 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.8 ms | 3.0 ms | 5.4 ms | -1.9 ms | 13.6 ms | 4 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 1.4 ms | 3.8 ms | 6.7 ms | -0.9 ms | 14.4 ms | 2 | 0 | 3.7 ms |
| 1 | basyx | 500 | 0.5 ms | 2.8 ms | 5.4 ms | 0.0 ms | 6.1 ms | 0 | 0 | 3.6 ms |
| 1 | adapter | 500 | 1.4 ms | 3.6 ms | 6.2 ms | 0.0 ms | 7.3 ms | 0 | 0 | 3.6 ms |
| 10 | basyx | 143 | -5.9 ms | -3.1 ms | -1.9 ms | -11.1 ms | 1.1 ms | 142 | 357 | 8.7 ms |
| 10 | adapter | 500 | 125.8 ms | 158.8 ms | 160.8 ms | 2.1 ms | 162.4 ms | 0 | 0 | 8.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 1.9% |
| reconstruct | 1000 | 0.9 ms | 1.6 ms | 2.7 ms | 57.5% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 1.4 ms | 23.1% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.7 ms | 17.3% |
| **pipeline** | 1000 | 1.7 ms | 2.5 ms | 3.8 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.4 ms — the decomposition accounts for about 119% of the measured latency; the remaining -0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 2.1% |
| reconstruct | 500 | 0.9 ms | 1.5 ms | 1.9 ms | 58.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 22.6% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 17.0% |
| **pipeline** | 500 | 1.6 ms | 2.3 ms | 3.1 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.4 ms — the decomposition accounts for about 114% of the measured latency; the remaining -0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 1.0 ms | 1.9 ms | 2.5 ms | 56.4% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.7 ms | 2.1% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.4 ms | 21.5% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 18.6% |
| **pipeline** | 500 | 1.9 ms | 3.3 ms | 4.2 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 125.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 123.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T13:14:25Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0170% | 2/11781 | 346 | 346 | 0/154 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.7 ms | 2.1 ms | 3.9 ms | -6.8 ms | 12.8 ms | 2 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 1.5 ms | 3.1 ms | 5.1 ms | -0.6 ms | 14.1 ms | 1 | 0 | 3.7 ms |
| 1 | basyx | 500 | 1.0 ms | 3.0 ms | 5.1 ms | 0.0 ms | 12.6 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.5 ms | 3.6 ms | 5.7 ms | 0.0 ms | 13.0 ms | 0 | 0 | 3.7 ms |
| 10 | basyx | 154 | -7.1 ms | -4.2 ms | 1.2 ms | -23.1 ms | 1.9 ms | 151 | 346 | 9.9 ms |
| 10 | adapter | 500 | 174.2 ms | 217.9 ms | 223.4 ms | 1.5 ms | 224.5 ms | 0 | 0 | 9.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 2.0% |
| reconstruct | 1000 | 0.9 ms | 1.6 ms | 1.8 ms | 57.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.8 ms | 22.9% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 17.3% |
| **pipeline** | 1000 | 1.7 ms | 2.4 ms | 2.9 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.5 ms — the decomposition accounts for about 114% of the measured latency; the remaining -0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 2.0% |
| reconstruct | 500 | 0.9 ms | 1.6 ms | 1.7 ms | 57.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 23.7% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 17.2% |
| **pipeline** | 500 | 1.7 ms | 2.4 ms | 2.9 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.5 ms — the decomposition accounts for about 111% of the measured latency; the remaining -0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 1.2 ms | 2.3 ms | 2.8 ms | 55.3% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.8 ms | 2.4% |
| publish | 500 | 0.5 ms | 1.0 ms | 1.6 ms | 21.9% |
| store | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 19.1% |
| **pipeline** | 500 | 2.4 ms | 3.9 ms | 4.7 ms | 100% |

Pipeline p50 2.4 ms of end-to-end p50 174.2 ms — the decomposition accounts for about 1% of the measured latency; the remaining 171.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

