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

## postgres-kafka (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T10:16:04Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 670.4 ms | 953.4 ms | 959.1 ms | 10.5 ms | 966.8 ms | 0 | 0 | 2.3 ms |
| 1 | adapter | 500 | 296.3 ms | 501.1 ms | 505.1 ms | 2.3 ms | 508.3 ms | 0 | 0 | 2.1 ms |
| 10 | adapter | 500 | 776.8 ms | 1144.1 ms | 1192.2 ms | 1.0 ms | 1201.3 ms | 0 | 0 | 2.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 1000 | 0.8 ms | 1.2 ms | 1.7 ms | 11.2% |
| handoff | 1000 | 4.9 ms | 7.3 ms | 12.2 ms | 65.6% |
| publish | 1000 | 1.0 ms | 1.8 ms | 2.6 ms | 13.9% |
| store | 1000 | 0.6 ms | 1.4 ms | 2.1 ms | 9.3% |
Matched commits 1000; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.7 ms | 1.1 ms | 1.3 ms | 12.0% |
| handoff | 500 | 4.5 ms | 6.2 ms | 6.9 ms | 68.0% |
| publish | 500 | 0.8 ms | 1.2 ms | 1.5 ms | 12.1% |
| store | 500 | 0.5 ms | 0.8 ms | 1.1 ms | 7.9% |
Matched commits 500; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.8 ms | 1.2 ms | 1.4 ms | 13.0% |
| handoff | 500 | 4.5 ms | 6.0 ms | 7.8 ms | 67.5% |
| publish | 500 | 0.8 ms | 1.1 ms | 1.3 ms | 11.7% |
| store | 500 | 0.5 ms | 0.8 ms | 1.0 ms | 7.9% |
Matched commits 500; unmatched 0; orphan spans 0.

## postgres-kafka (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T10:17:18Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 309.9 ms | 513.6 ms | 520.2 ms | 1.8 ms | 522.2 ms | 0 | 0 | 2.2 ms |
| 1 | adapter | 500 | 140.6 ms | 237.2 ms | 239.3 ms | 0.0 ms | 241.5 ms | 0 | 0 | 2.1 ms |
| 10 | adapter | 500 | 779.9 ms | 1073.5 ms | 1098.8 ms | 2.1 ms | 1101.4 ms | 0 | 0 | 2.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 1000 | 0.8 ms | 1.2 ms | 1.5 ms | 13.1% |
| handoff | 1000 | 4.3 ms | 5.7 ms | 6.4 ms | 68.2% |
| publish | 1000 | 0.7 ms | 1.0 ms | 1.3 ms | 11.3% |
| store | 1000 | 0.4 ms | 0.7 ms | 0.9 ms | 7.4% |
Matched commits 1000; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.8 ms | 1.1 ms | 1.2 ms | 13.3% |
| handoff | 500 | 4.2 ms | 5.6 ms | 6.2 ms | 69.5% |
| publish | 500 | 0.6 ms | 0.9 ms | 1.1 ms | 10.7% |
| store | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 6.6% |
Matched commits 500; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.7 ms | 1.0 ms | 1.4 ms | 13.1% |
| handoff | 500 | 4.4 ms | 5.8 ms | 7.3 ms | 71.2% |
| publish | 500 | 0.6 ms | 0.9 ms | 1.1 ms | 9.4% |
| store | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 6.3% |
Matched commits 500; unmatched 0; orphan spans 0.

## postgres-kafka (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T10:18:32Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 197.7 ms | 356.8 ms | 372.4 ms | 2.2 ms | 377.2 ms | 0 | 0 | 2.4 ms |
| 1 | adapter | 500 | 144.5 ms | 237.2 ms | 239.8 ms | 1.6 ms | 242.1 ms | 0 | 0 | 2.3 ms |
| 10 | adapter | 500 | 779.2 ms | 1102.4 ms | 1135.7 ms | 2.0 ms | 1141.7 ms | 0 | 0 | 2.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 1000 | 0.8 ms | 1.4 ms | 1.8 ms | 13.9% |
| handoff | 1000 | 4.4 ms | 5.9 ms | 6.9 ms | 69.1% |
| publish | 1000 | 0.6 ms | 1.1 ms | 1.5 ms | 10.5% |
| store | 1000 | 0.4 ms | 0.7 ms | 1.1 ms | 6.6% |
Matched commits 1000; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.8 ms | 1.2 ms | 1.6 ms | 13.5% |
| handoff | 500 | 4.3 ms | 5.8 ms | 7.0 ms | 70.0% |
| publish | 500 | 0.6 ms | 1.0 ms | 1.3 ms | 10.2% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 6.3% |
Matched commits 500; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.8 ms | 1.2 ms | 1.5 ms | 13.9% |
| handoff | 500 | 4.6 ms | 5.8 ms | 7.2 ms | 69.9% |
| publish | 500 | 0.6 ms | 0.9 ms | 1.2 ms | 10.0% |
| store | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 6.2% |
Matched commits 500; unmatched 0; orphan spans 0.

## postgres-kafka (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T10:19:47Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 157.2 ms | 258.2 ms | 269.6 ms | 1.5 ms | 271.6 ms | 0 | 0 | 2.4 ms |
| 1 | adapter | 500 | 52.0 ms | 96.1 ms | 100.1 ms | 0.9 ms | 101.6 ms | 0 | 0 | 2.2 ms |
| 10 | adapter | 500 | 788.3 ms | 1132.7 ms | 1161.8 ms | 2.1 ms | 1168.7 ms | 0 | 0 | 2.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 1000 | 0.8 ms | 1.4 ms | 1.8 ms | 14.6% |
| handoff | 1000 | 4.3 ms | 5.6 ms | 6.4 ms | 68.7% |
| publish | 1000 | 0.6 ms | 1.1 ms | 1.4 ms | 10.2% |
| store | 1000 | 0.3 ms | 0.7 ms | 1.1 ms | 6.5% |
Matched commits 1000; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.8 ms | 1.4 ms | 3.8 ms | 16.2% |
| handoff | 500 | 4.2 ms | 5.4 ms | 6.0 ms | 66.6% |
| publish | 500 | 0.6 ms | 1.1 ms | 1.4 ms | 10.6% |
| store | 500 | 0.4 ms | 0.7 ms | 1.0 ms | 6.6% |
Matched commits 500; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.8 ms | 1.2 ms | 1.7 ms | 14.1% |
| handoff | 500 | 4.5 ms | 5.9 ms | 7.0 ms | 69.9% |
| publish | 500 | 0.6 ms | 1.0 ms | 1.2 ms | 10.0% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 6.0% |
Matched commits 500; unmatched 0; orphan spans 0.

## postgres-kafka (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T10:21:02Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 143.0 ms | 309.9 ms | 317.9 ms | 0.5 ms | 323.6 ms | 0 | 0 | 2.3 ms |
| 1 | adapter | 500 | 57.7 ms | 129.2 ms | 133.9 ms | 3.2 ms | 136.5 ms | 0 | 0 | 2.4 ms |
| 10 | adapter | 500 | 749.6 ms | 1159.5 ms | 1180.5 ms | 2.4 ms | 1182.7 ms | 0 | 0 | 2.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 1000 | 0.8 ms | 1.5 ms | 1.8 ms | 14.3% |
| handoff | 1000 | 4.3 ms | 5.8 ms | 6.9 ms | 69.2% |
| publish | 1000 | 0.6 ms | 1.1 ms | 1.4 ms | 10.2% |
| store | 1000 | 0.3 ms | 0.7 ms | 1.0 ms | 6.3% |
Matched commits 1000; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.9 ms | 1.7 ms | 4.3 ms | 15.9% |
| handoff | 500 | 4.5 ms | 5.8 ms | 6.8 ms | 67.2% |
| publish | 500 | 0.6 ms | 1.2 ms | 1.6 ms | 10.5% |
| store | 500 | 0.4 ms | 0.7 ms | 1.0 ms | 6.5% |
Matched commits 500; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.8 ms | 1.1 ms | 1.5 ms | 13.6% |
| handoff | 500 | 4.7 ms | 5.8 ms | 6.8 ms | 71.3% |
| publish | 500 | 0.6 ms | 0.8 ms | 1.3 ms | 9.3% |
| store | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 5.8% |
Matched commits 500; unmatched 0; orphan spans 0.

