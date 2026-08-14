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

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T10:27:44Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0215% | 2/9316 | 363 | 363 | 0/137 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/2346 | 431 | 431 | 0/69 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 2.9 ms | 7.1 ms | 10.3 ms | 0.5 ms | 15.5 ms | 0 | 0 | 4.5 ms |
| 1 | adapter | 1000 | 2.7 ms | 4.9 ms | 6.4 ms | 0.5 ms | 12.9 ms | 0 | 0 | 4.5 ms |
| 1 | basyx | 500 | 2.1 ms | 3.4 ms | 6.2 ms | 0.0 ms | 9.1 ms | 0 | 0 | 4.2 ms |
| 1 | adapter | 500 | 2.2 ms | 3.7 ms | 6.2 ms | 0.0 ms | 11.3 ms | 0 | 0 | 4.2 ms |
| 10 | basyx | 137 | -4.9 ms | 43.7 ms | 52.4 ms | -13.4 ms | 103.4 ms | 120 | 363 | 9.7 ms |
| 10 | adapter | 69 | 4.8 ms | 21.4 ms | 31.1 ms | -2.1 ms | 31.1 ms | 3 | 431 | 9.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.2 ms | 0.3 ms | 2.0% |
| reconstruct | 1000 | 1.3 ms | 2.1 ms | 2.5 ms | 42.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.5% |
| publish | 1000 | 0.9 ms | 2.0 ms | 2.6 ms | 32.4% |
| store | 1000 | 0.6 ms | 1.5 ms | 2.2 ms | 22.3% |
Matched commits 1000; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.2 ms | 0.3 ms | 2.1% |
| reconstruct | 500 | 1.1 ms | 1.9 ms | 2.5 ms | 48.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.6% |
| publish | 500 | 0.7 ms | 1.1 ms | 1.5 ms | 28.2% |
| store | 500 | 0.5 ms | 0.8 ms | 1.2 ms | 20.2% |
Matched commits 500; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.2 ms | 0.3 ms | 1.4% |
| reconstruct | 500 | 1.6 ms | 2.8 ms | 3.5 ms | 48.6% |
| handoff | 500 | 0.0 ms | 1.1 ms | 2.5 ms | 6.4% |
| publish | 500 | 0.7 ms | 1.4 ms | 2.7 ms | 22.5% |
| store | 500 | 0.7 ms | 1.4 ms | 2.8 ms | 21.2% |
Matched commits 500; unmatched 0; orphan spans 0.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T10:29:06Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0233% | 3/12880 | 339 | 339 | 0/161 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/153 | 482 | 482 | 0/18 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.5 ms | 3.3 ms | 6.0 ms | -0.9 ms | 12.2 ms | 1 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 2.0 ms | 3.9 ms | 6.5 ms | -0.9 ms | 8.5 ms | 1 | 0 | 3.8 ms |
| 1 | basyx | 500 | 1.5 ms | 2.8 ms | 4.0 ms | -1.6 ms | 7.5 ms | 2 | 0 | 4.3 ms |
| 1 | adapter | 500 | 2.1 ms | 3.6 ms | 4.6 ms | -0.5 ms | 7.5 ms | 1 | 0 | 4.3 ms |
| 10 | basyx | 161 | -5.9 ms | -1.9 ms | 17.5 ms | -14.2 ms | 18.0 ms | 158 | 339 | 8.9 ms |
| 10 | adapter | 18 | 17.3 ms | 203.0 ms | 203.0 ms | 0.5 ms | 203.0 ms | 0 | 482 | 8.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.2 ms | 0.3 ms | 2.2% |
| reconstruct | 1000 | 1.1 ms | 1.9 ms | 2.3 ms | 55.9% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.7% |
| publish | 1000 | 0.5 ms | 0.8 ms | 1.0 ms | 22.8% |
| store | 1000 | 0.4 ms | 0.6 ms | 0.8 ms | 18.4% |
Matched commits 1000; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.2 ms | 0.3 ms | 2.2% |
| reconstruct | 500 | 1.3 ms | 2.1 ms | 2.4 ms | 56.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.7% |
| publish | 500 | 0.5 ms | 0.8 ms | 1.0 ms | 22.7% |
| store | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 18.2% |
Matched commits 500; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.2% |
| reconstruct | 500 | 1.1 ms | 2.3 ms | 2.9 ms | 52.8% |
| handoff | 500 | 0.0 ms | 0.7 ms | 1.2 ms | 4.5% |
| publish | 500 | 0.5 ms | 1.1 ms | 1.6 ms | 21.8% |
| store | 500 | 0.5 ms | 1.1 ms | 1.4 ms | 19.7% |
Matched commits 500; unmatched 0; orphan spans 0.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T10:30:21Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0189% | 2/10585 | 354 | 354 | 0/146 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/91 | 486 | 486 | 0/14 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.0 ms | 2.5 ms | 4.2 ms | 0.0 ms | 6.6 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 1.7 ms | 3.1 ms | 5.0 ms | 0.0 ms | 7.4 ms | 0 | 0 | 3.7 ms |
| 1 | basyx | 500 | 1.2 ms | 2.6 ms | 5.3 ms | 0.0 ms | 7.7 ms | 0 | 0 | 3.6 ms |
| 1 | adapter | 500 | 1.9 ms | 3.3 ms | 5.5 ms | 0.0 ms | 7.7 ms | 0 | 0 | 3.6 ms |
| 10 | basyx | 146 | -5.4 ms | -2.2 ms | -1.0 ms | -11.6 ms | -0.5 ms | 146 | 354 | 8.6 ms |
| 10 | adapter | 14 | 9.0 ms | 110.5 ms | 110.5 ms | -2.8 ms | 110.5 ms | 1 | 486 | 8.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.2 ms | 0.2 ms | 2.1% |
| reconstruct | 1000 | 1.0 ms | 1.7 ms | 1.9 ms | 58.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.7% |
| publish | 1000 | 0.4 ms | 0.7 ms | 0.9 ms | 21.5% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.7 ms | 17.3% |
Matched commits 1000; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.2 ms | 0.2 ms | 2.3% |
| reconstruct | 500 | 1.1 ms | 1.7 ms | 2.0 ms | 57.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.7% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 21.9% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 17.4% |
Matched commits 500; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.2% |
| reconstruct | 500 | 1.1 ms | 2.1 ms | 2.7 ms | 53.6% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.3 ms | 4.3% |
| publish | 500 | 0.5 ms | 0.9 ms | 1.5 ms | 21.3% |
| store | 500 | 0.4 ms | 0.9 ms | 1.5 ms | 19.6% |
Matched commits 500; unmatched 0; orphan spans 0.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T10:31:36Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/9180 | 364 | 364 | 0/136 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/136 | 483 | 483 | 0/17 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.1 ms | 3.1 ms | 4.9 ms | -2.1 ms | 8.5 ms | 2 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 2.0 ms | 3.9 ms | 5.9 ms | -2.1 ms | 9.3 ms | 2 | 0 | 3.8 ms |
| 1 | basyx | 500 | 0.8 ms | 2.5 ms | 4.5 ms | 0.0 ms | 5.8 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.7 ms | 3.6 ms | 5.8 ms | 0.0 ms | 12.1 ms | 0 | 0 | 3.7 ms |
| 10 | basyx | 136 | -6.2 ms | -2.2 ms | 1.7 ms | -14.8 ms | 2.1 ms | 134 | 364 | 9.0 ms |
| 10 | adapter | 17 | 7.9 ms | 54.6 ms | 54.6 ms | -1.7 ms | 54.6 ms | 1 | 483 | 9.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.2 ms | 0.3 ms | 2.2% |
| reconstruct | 1000 | 1.1 ms | 1.9 ms | 2.4 ms | 57.2% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.7% |
| publish | 1000 | 0.4 ms | 0.7 ms | 1.0 ms | 22.0% |
| store | 1000 | 0.3 ms | 0.6 ms | 0.7 ms | 17.8% |
Matched commits 1000; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 2.1% |
| reconstruct | 500 | 1.0 ms | 1.6 ms | 1.8 ms | 59.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.7% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 20.7% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 16.8% |
Matched commits 500; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.4% |
| reconstruct | 500 | 1.0 ms | 2.1 ms | 2.6 ms | 55.9% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.6 ms | 2.8% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.2 ms | 20.8% |
| store | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 19.1% |
Matched commits 500; unmatched 0; orphan spans 0.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T10:32:51Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/9316 | 363 | 363 | 0/137 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/153 | 482 | 482 | 0/18 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.1 ms | 3.7 ms | 5.8 ms | 0.0 ms | 7.9 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 2.0 ms | 4.5 ms | 6.6 ms | 0.0 ms | 8.3 ms | 0 | 0 | 3.7 ms |
| 1 | basyx | 500 | 0.8 ms | 2.1 ms | 4.7 ms | 0.0 ms | 8.7 ms | 0 | 0 | 3.6 ms |
| 1 | adapter | 500 | 1.6 ms | 3.0 ms | 6.1 ms | 0.0 ms | 10.4 ms | 0 | 0 | 3.6 ms |
| 10 | basyx | 137 | -5.8 ms | -2.6 ms | -0.5 ms | -14.2 ms | 1.1 ms | 136 | 363 | 8.3 ms |
| 10 | adapter | 18 | 3.7 ms | 78.4 ms | 78.4 ms | 0.6 ms | 78.4 ms | 0 | 482 | 8.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.2 ms | 0.2 ms | 2.2% |
| reconstruct | 1000 | 1.2 ms | 1.8 ms | 2.0 ms | 57.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.7% |
| publish | 1000 | 0.4 ms | 0.7 ms | 0.9 ms | 21.9% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.7 ms | 17.5% |
Matched commits 1000; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.2 ms | 0.2 ms | 2.2% |
| reconstruct | 500 | 1.0 ms | 1.6 ms | 1.8 ms | 59.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.8% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 20.8% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 17.1% |
Matched commits 500; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 1.0 ms | 1.9 ms | 2.2 ms | 56.3% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.6 ms | 2.7% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 20.8% |
| store | 500 | 0.4 ms | 0.7 ms | 1.0 ms | 18.9% |
Matched commits 500; unmatched 0; orphan spans 0.

