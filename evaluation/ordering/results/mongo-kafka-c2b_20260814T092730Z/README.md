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

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T09:29:13Z.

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
| 1 | basyx | 1000 | 2.5 ms | 5.9 ms | 8.9 ms | 0.0 ms | 12.1 ms | 0 | 0 | 4.0 ms |
| 1 | adapter | 1000 | 2.4 ms | 4.0 ms | 7.0 ms | 0.0 ms | 12.1 ms | 0 | 0 | 4.0 ms |
| 1 | basyx | 500 | 1.9 ms | 3.1 ms | 6.0 ms | 0.0 ms | 8.1 ms | 0 | 0 | 4.1 ms |
| 1 | adapter | 500 | 2.1 ms | 3.3 ms | 6.1 ms | 0.0 ms | 7.4 ms | 0 | 0 | 4.1 ms |
| 10 | basyx | 144 | -5.2 ms | 34.8 ms | 57.4 ms | -20.3 ms | 57.9 ms | 125 | 356 | 9.9 ms |
| 10 | adapter | 500 | 101.1 ms | 185.2 ms | 209.9 ms | -7.8 ms | 217.1 ms | 5 | 0 | 9.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.2 ms | 0.2 ms | 2.1% |
| reconstruct | 1000 | 1.2 ms | 1.8 ms | 2.1 ms | 44.2% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.6% |
| publish | 1000 | 0.8 ms | 1.6 ms | 2.0 ms | 31.4% |
| store | 1000 | 0.5 ms | 1.1 ms | 1.7 ms | 21.6% |
Matched commits 1000; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.2 ms | 0.3 ms | 2.3% |
| reconstruct | 500 | 1.1 ms | 1.7 ms | 2.1 ms | 49.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.6% |
| publish | 500 | 0.6 ms | 1.0 ms | 1.2 ms | 27.2% |
| store | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 20.1% |
Matched commits 500; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.2% |
| reconstruct | 500 | 1.6 ms | 3.1 ms | 3.7 ms | 44.1% |
| handoff | 500 | 0.0 ms | 1.4 ms | 36.2 ms | 9.4% |
| publish | 500 | 0.8 ms | 1.8 ms | 36.1 ms | 23.6% |
| store | 500 | 0.8 ms | 1.7 ms | 9.4 ms | 21.7% |
Matched commits 500; unmatched 0; orphan spans 0.

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T09:30:33Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7750 | 375 | 375 | 0/125 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.6 ms | 2.8 ms | 4.2 ms | 0.0 ms | 8.6 ms | 0 | 0 | 4.1 ms |
| 1 | adapter | 1000 | 2.0 ms | 3.1 ms | 4.2 ms | 0.0 ms | 8.6 ms | 0 | 0 | 4.1 ms |
| 1 | basyx | 500 | 1.3 ms | 2.1 ms | 3.0 ms | 0.0 ms | 6.5 ms | 0 | 0 | 4.0 ms |
| 1 | adapter | 500 | 1.8 ms | 2.9 ms | 3.8 ms | 0.0 ms | 6.5 ms | 0 | 0 | 4.0 ms |
| 10 | basyx | 125 | -6.8 ms | -2.6 ms | -1.3 ms | -27.7 ms | 0.0 ms | 124 | 375 | 10.2 ms |
| 10 | adapter | 500 | 96.2 ms | 114.3 ms | 116.1 ms | 2.1 ms | 119.0 ms | 0 | 0 | 10.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.2 ms | 0.3 ms | 2.4% |
| reconstruct | 1000 | 1.1 ms | 1.8 ms | 2.1 ms | 54.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.7% |
| publish | 1000 | 0.5 ms | 0.8 ms | 1.0 ms | 23.9% |
| store | 1000 | 0.4 ms | 0.6 ms | 0.8 ms | 18.3% |
Matched commits 1000; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.2 ms | 0.2 ms | 2.4% |
| reconstruct | 500 | 1.0 ms | 1.7 ms | 2.1 ms | 56.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.7% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 22.5% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 17.7% |
Matched commits 500; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 1.1 ms | 2.3 ms | 2.7 ms | 53.9% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.7 ms | 3.8% |
| publish | 500 | 0.5 ms | 1.0 ms | 1.2 ms | 21.5% |
| store | 500 | 0.4 ms | 0.9 ms | 1.4 ms | 19.5% |
Matched commits 500; unmatched 0; orphan spans 0.

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T09:31:49Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0086% | 1/11628 | 347 | 347 | 0/153 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.2 ms | 2.5 ms | 4.7 ms | -0.5 ms | 8.7 ms | 1 | 0 | 3.9 ms |
| 1 | adapter | 1000 | 1.7 ms | 3.0 ms | 4.9 ms | 0.0 ms | 8.7 ms | 0 | 0 | 3.9 ms |
| 1 | basyx | 500 | 1.3 ms | 2.4 ms | 4.0 ms | -1.9 ms | 7.9 ms | 1 | 0 | 3.9 ms |
| 1 | adapter | 500 | 1.8 ms | 3.1 ms | 4.0 ms | 0.0 ms | 7.0 ms | 0 | 0 | 3.9 ms |
| 10 | basyx | 153 | -5.8 ms | -2.6 ms | 1.5 ms | -12.8 ms | 1.5 ms | 151 | 347 | 9.1 ms |
| 10 | adapter | 500 | 201.6 ms | 229.7 ms | 231.5 ms | 2.5 ms | 233.2 ms | 0 | 0 | 9.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.2 ms | 0.2 ms | 2.4% |
| reconstruct | 1000 | 1.0 ms | 1.7 ms | 2.0 ms | 57.6% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.7% |
| publish | 1000 | 0.4 ms | 0.7 ms | 0.9 ms | 22.0% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.7 ms | 17.3% |
Matched commits 1000; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.2 ms | 0.2 ms | 2.3% |
| reconstruct | 500 | 1.0 ms | 1.8 ms | 2.1 ms | 57.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.7% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 22.0% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 17.4% |
Matched commits 500; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.3% |
| reconstruct | 500 | 1.1 ms | 2.4 ms | 3.0 ms | 52.9% |
| handoff | 500 | 0.0 ms | 0.7 ms | 1.2 ms | 4.4% |
| publish | 500 | 0.5 ms | 1.1 ms | 1.6 ms | 21.8% |
| store | 500 | 0.5 ms | 1.0 ms | 1.4 ms | 19.6% |
Matched commits 500; unmatched 0; orphan spans 0.

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T09:33:04Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0125% | 1/8001 | 373 | 373 | 0/127 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.2 ms | 2.3 ms | 3.2 ms | 0.0 ms | 6.5 ms | 0 | 0 | 4.0 ms |
| 1 | adapter | 1000 | 1.8 ms | 3.0 ms | 3.9 ms | 0.0 ms | 7.7 ms | 0 | 0 | 4.0 ms |
| 1 | basyx | 500 | 1.1 ms | 2.1 ms | 3.5 ms | 0.0 ms | 5.6 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 500 | 1.7 ms | 3.2 ms | 4.2 ms | 0.5 ms | 5.6 ms | 0 | 0 | 3.9 ms |
| 10 | basyx | 127 | -6.6 ms | -3.2 ms | -2.0 ms | -13.0 ms | 1.1 ms | 126 | 373 | 9.1 ms |
| 10 | adapter | 500 | 192.1 ms | 243.1 ms | 262.1 ms | 2.1 ms | 269.9 ms | 0 | 0 | 9.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.2 ms | 0.2 ms | 2.5% |
| reconstruct | 1000 | 1.1 ms | 1.8 ms | 2.1 ms | 57.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.7% |
| publish | 1000 | 0.4 ms | 0.7 ms | 0.9 ms | 22.2% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.7 ms | 17.3% |
Matched commits 1000; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.2 ms | 0.2 ms | 2.3% |
| reconstruct | 500 | 1.0 ms | 1.7 ms | 1.8 ms | 58.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.7% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 21.5% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 16.8% |
Matched commits 500; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 1.1 ms | 2.2 ms | 2.9 ms | 55.8% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.7 ms | 3.0% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.6 ms | 21.1% |
| store | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 18.8% |
Matched commits 500; unmatched 0; orphan spans 0.

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T09:34:20Z.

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
| 1 | basyx | 1000 | 1.2 ms | 2.2 ms | 3.7 ms | -1.2 ms | 5.5 ms | 2 | 0 | 4.0 ms |
| 1 | adapter | 1000 | 1.7 ms | 3.1 ms | 4.5 ms | 0.0 ms | 7.1 ms | 0 | 0 | 4.0 ms |
| 1 | basyx | 500 | 1.1 ms | 2.0 ms | 3.7 ms | 0.0 ms | 8.4 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 500 | 1.7 ms | 2.8 ms | 4.6 ms | 0.0 ms | 8.9 ms | 0 | 0 | 3.9 ms |
| 10 | basyx | 141 | -6.2 ms | -2.9 ms | -1.9 ms | -14.2 ms | -1.1 ms | 141 | 359 | 8.9 ms |
| 10 | adapter | 500 | 147.9 ms | 206.0 ms | 207.5 ms | 2.1 ms | 208.5 ms | 0 | 0 | 8.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.2 ms | 0.2 ms | 2.4% |
| reconstruct | 1000 | 1.0 ms | 1.7 ms | 2.0 ms | 57.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.7% |
| publish | 1000 | 0.4 ms | 0.7 ms | 0.9 ms | 22.2% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 17.4% |
Matched commits 1000; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.2 ms | 0.2 ms | 2.3% |
| reconstruct | 500 | 1.0 ms | 1.7 ms | 1.8 ms | 58.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.8% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 21.7% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 17.2% |
Matched commits 500; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.2% |
| reconstruct | 500 | 1.1 ms | 2.2 ms | 2.8 ms | 55.2% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.9 ms | 3.4% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.3 ms | 21.2% |
| store | 500 | 0.4 ms | 0.8 ms | 1.3 ms | 18.9% |
Matched commits 500; unmatched 0; orphan spans 0.

