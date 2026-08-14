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

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T13:17:40Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0248% | 3/12090 | 344 | 344 | 0/156 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/1540 | 444 | 444 | 0/56 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 2.0 ms | 6.1 ms | 9.3 ms | 0.0 ms | 15.6 ms | 0 | 0 | 3.6 ms |
| 1 | adapter | 1000 | 2.1 ms | 5.5 ms | 8.5 ms | 0.0 ms | 15.6 ms | 0 | 0 | 3.6 ms |
| 1 | basyx | 500 | 1.5 ms | 4.9 ms | 7.3 ms | -0.6 ms | 8.4 ms | 1 | 0 | 3.6 ms |
| 1 | adapter | 500 | 1.7 ms | 5.4 ms | 7.5 ms | 0.0 ms | 10.5 ms | 0 | 0 | 3.6 ms |
| 10 | basyx | 156 | -4.9 ms | 0.0 ms | 42.1 ms | -20.5 ms | 43.9 ms | 148 | 344 | 8.9 ms |
| 10 | adapter | 56 | 4.9 ms | 24.5 ms | 40.5 ms | -6.9 ms | 40.5 ms | 1 | 444 | 8.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 1.7% |
| reconstruct | 1000 | 0.9 ms | 1.6 ms | 1.9 ms | 44.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.7 ms | 1.3 ms | 2.0 ms | 31.6% |
| store | 1000 | 0.5 ms | 0.9 ms | 1.5 ms | 21.8% |
| **pipeline** | 1000 | 2.3 ms | 3.6 ms | 4.7 ms | 100% |

Pipeline p50 2.3 ms of end-to-end p50 2.1 ms — the decomposition accounts for about 108% of the measured latency; the remaining -0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.9% |
| reconstruct | 500 | 0.9 ms | 1.6 ms | 1.9 ms | 51.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.5 ms | 0.7 ms | 1.6 ms | 26.6% |
| store | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 20.0% |
| **pipeline** | 500 | 1.9 ms | 2.7 ms | 4.3 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 1.7 ms — the decomposition accounts for about 113% of the measured latency; the remaining -0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.3% |
| reconstruct | 500 | 1.3 ms | 2.7 ms | 3.4 ms | 47.7% |
| handoff | 500 | 0.0 ms | 1.0 ms | 1.4 ms | 5.8% |
| publish | 500 | 0.7 ms | 1.4 ms | 2.0 ms | 23.5% |
| store | 500 | 0.6 ms | 1.3 ms | 1.6 ms | 21.7% |
| **pipeline** | 500 | 3.0 ms | 5.1 ms | 6.4 ms | 100% |

Pipeline p50 3.0 ms of end-to-end p50 4.9 ms — the decomposition accounts for about 61% of the measured latency; the remaining 1.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T13:18:59Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0092% | 1/10878 | 352 | 352 | 0/148 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/120 | 484 | 484 | 0/16 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.5 ms | 3.1 ms | 5.0 ms | 0.0 ms | 7.7 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 2.0 ms | 3.6 ms | 5.4 ms | 0.0 ms | 8.6 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 1.0 ms | 2.6 ms | 5.5 ms | 0.0 ms | 6.8 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.6 ms | 3.7 ms | 6.1 ms | 0.0 ms | 7.8 ms | 0 | 0 | 3.8 ms |
| 10 | basyx | 148 | -5.8 ms | -2.7 ms | 1.9 ms | -11.0 ms | 3.1 ms | 146 | 352 | 8.7 ms |
| 10 | adapter | 16 | 9.6 ms | 126.0 ms | 126.0 ms | 1.1 ms | 126.0 ms | 0 | 484 | 8.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 2.1% |
| reconstruct | 1000 | 1.0 ms | 1.8 ms | 2.2 ms | 54.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.5 ms | 0.8 ms | 1.0 ms | 24.6% |
| store | 1000 | 0.3 ms | 0.6 ms | 0.8 ms | 18.7% |
| **pipeline** | 1000 | 2.0 ms | 3.0 ms | 3.7 ms | 100% |

Pipeline p50 2.0 ms of end-to-end p50 2.0 ms — the decomposition accounts for about 101% of the measured latency; the remaining -0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 2.2% |
| reconstruct | 500 | 0.9 ms | 1.6 ms | 1.8 ms | 56.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 23.4% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 17.3% |
| **pipeline** | 500 | 1.8 ms | 2.5 ms | 2.9 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 114% of the measured latency; the remaining -0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 1.1 ms | 2.1 ms | 2.8 ms | 53.9% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.8 ms | 3.3% |
| publish | 500 | 0.5 ms | 0.9 ms | 1.2 ms | 21.5% |
| store | 500 | 0.4 ms | 0.8 ms | 1.2 ms | 20.1% |
| **pipeline** | 500 | 2.2 ms | 3.6 ms | 4.3 ms | 100% |

Pipeline p50 2.2 ms of end-to-end p50 9.6 ms — the decomposition accounts for about 23% of the measured latency; the remaining 7.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T13:20:16Z.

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
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/91 | 486 | 486 | 0/14 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.0 ms | 2.8 ms | 5.7 ms | -1.1 ms | 8.3 ms | 2 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 1.5 ms | 3.7 ms | 6.5 ms | 0.0 ms | 8.3 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 1.1 ms | 2.9 ms | 5.7 ms | -4.9 ms | 7.1 ms | 2 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.6 ms | 3.4 ms | 6.4 ms | -0.5 ms | 7.8 ms | 1 | 0 | 3.7 ms |
| 10 | basyx | 140 | -6.0 ms | -2.2 ms | -1.6 ms | -17.6 ms | -0.5 ms | 140 | 360 | 8.8 ms |
| 10 | adapter | 14 | 7.9 ms | 176.1 ms | 176.1 ms | -2.1 ms | 176.1 ms | 1 | 486 | 8.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 2.0% |
| reconstruct | 1000 | 0.9 ms | 1.6 ms | 1.9 ms | 56.9% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.8 ms | 23.6% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 17.5% |
| **pipeline** | 1000 | 1.7 ms | 2.4 ms | 3.5 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.5 ms — the decomposition accounts for about 118% of the measured latency; the remaining -0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 2.1% |
| reconstruct | 500 | 0.9 ms | 1.7 ms | 1.9 ms | 55.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 24.0% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 17.8% |
| **pipeline** | 500 | 1.8 ms | 2.6 ms | 3.1 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 115% of the measured latency; the remaining -0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 1.1 ms | 2.2 ms | 2.9 ms | 54.3% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.8 ms | 3.0% |
| publish | 500 | 0.5 ms | 0.9 ms | 1.4 ms | 21.4% |
| store | 500 | 0.4 ms | 0.9 ms | 1.3 ms | 20.0% |
| **pipeline** | 500 | 2.2 ms | 3.8 ms | 4.7 ms | 100% |

Pipeline p50 2.2 ms of end-to-end p50 7.9 ms — the decomposition accounts for about 28% of the measured latency; the remaining 5.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T13:21:32Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0093% | 1/10731 | 353 | 353 | 0/147 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/231 | 478 | 478 | 0/22 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.0 ms | 2.6 ms | 4.6 ms | 0.0 ms | 7.6 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 1.6 ms | 3.2 ms | 5.4 ms | 0.0 ms | 8.2 ms | 0 | 0 | 3.7 ms |
| 1 | basyx | 500 | 0.5 ms | 2.3 ms | 4.7 ms | -1.5 ms | 7.9 ms | 3 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.4 ms | 3.4 ms | 6.2 ms | -1.0 ms | 7.1 ms | 1 | 0 | 3.8 ms |
| 10 | basyx | 147 | -5.9 ms | -2.3 ms | -1.5 ms | -16.7 ms | 1.1 ms | 146 | 353 | 8.7 ms |
| 10 | adapter | 22 | 8.1 ms | 97.0 ms | 134.0 ms | 1.1 ms | 134.0 ms | 0 | 478 | 8.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 2.0% |
| reconstruct | 1000 | 0.9 ms | 1.6 ms | 1.8 ms | 56.0% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.4 ms | 0.7 ms | 0.8 ms | 23.9% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.7 ms | 17.9% |
| **pipeline** | 1000 | 1.8 ms | 2.5 ms | 2.9 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 109% of the measured latency; the remaining -0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.8% |
| reconstruct | 500 | 0.9 ms | 1.6 ms | 2.8 ms | 58.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.8 ms | 22.3% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 17.3% |
| **pipeline** | 500 | 1.6 ms | 2.4 ms | 4.1 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.4 ms — the decomposition accounts for about 118% of the measured latency; the remaining -0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.2% |
| reconstruct | 500 | 1.0 ms | 2.0 ms | 2.5 ms | 54.9% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.4 ms | 3.4% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.5 ms | 21.0% |
| store | 500 | 0.4 ms | 0.7 ms | 1.6 ms | 19.5% |
| **pipeline** | 500 | 2.0 ms | 3.7 ms | 5.4 ms | 100% |

Pipeline p50 2.0 ms of end-to-end p50 8.1 ms — the decomposition accounts for about 25% of the measured latency; the remaining 6.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T13:22:48Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0209% | 2/9591 | 361 | 361 | 0/139 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/190 | 480 | 480 | 0/20 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.7 ms | 3.1 ms | 5.4 ms | -7.1 ms | 12.5 ms | 8 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 1.5 ms | 4.1 ms | 6.6 ms | -0.9 ms | 13.8 ms | 6 | 0 | 3.7 ms |
| 1 | basyx | 500 | 0.5 ms | 2.7 ms | 5.0 ms | -6.1 ms | 10.7 ms | 3 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.4 ms | 3.4 ms | 6.4 ms | -2.3 ms | 11.6 ms | 2 | 0 | 3.8 ms |
| 10 | basyx | 139 | -6.3 ms | -3.1 ms | 1.0 ms | -11.0 ms | 2.6 ms | 136 | 361 | 8.6 ms |
| 10 | adapter | 20 | 6.8 ms | 110.4 ms | 126.7 ms | 0.5 ms | 126.7 ms | 0 | 480 | 8.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 1.9% |
| reconstruct | 1000 | 0.9 ms | 1.6 ms | 2.2 ms | 57.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.4 ms | 0.6 ms | 1.7 ms | 23.1% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.7 ms | 17.4% |
| **pipeline** | 1000 | 1.6 ms | 2.4 ms | 4.2 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for about 108% of the measured latency; the remaining -0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.9 ms | 1.5 ms | 1.7 ms | 58.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 22.6% |
| store | 500 | 0.3 ms | 0.4 ms | 0.4 ms | 16.9% |
| **pipeline** | 500 | 1.6 ms | 2.3 ms | 2.6 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.4 ms — the decomposition accounts for about 116% of the measured latency; the remaining -0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 1.0 ms | 1.9 ms | 2.4 ms | 54.9% |
| handoff | 500 | 0.0 ms | 0.4 ms | 1.2 ms | 3.0% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.9 ms | 21.7% |
| store | 500 | 0.4 ms | 0.7 ms | 1.1 ms | 19.1% |
| **pipeline** | 500 | 1.9 ms | 3.4 ms | 4.6 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 6.8 ms — the decomposition accounts for about 29% of the measured latency; the remaining 4.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

