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

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T09:22:12Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0272% | 3/11026 | 351 | 351 | 0/149 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 2.6 ms | 5.3 ms | 8.2 ms | 0.0 ms | 14.2 ms | 0 | 0 | 4.0 ms |
| 1 | adapter | 1000 | 2.5 ms | 3.9 ms | 6.3 ms | 0.0 ms | 11.8 ms | 0 | 0 | 4.0 ms |
| 1 | basyx | 500 | 1.9 ms | 3.0 ms | 5.4 ms | 0.0 ms | 9.7 ms | 0 | 0 | 4.0 ms |
| 1 | adapter | 500 | 2.0 ms | 3.2 ms | 5.1 ms | 0.5 ms | 8.7 ms | 0 | 0 | 4.0 ms |
| 10 | basyx | 149 | -5.3 ms | 38.2 ms | 47.5 ms | -16.8 ms | 51.1 ms | 129 | 351 | 10.2 ms |
| 10 | adapter | 500 | 29.4 ms | 58.9 ms | 64.0 ms | 1.5 ms | 71.3 ms | 0 | 0 | 10.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.2 ms | 0.3 ms | 4.3% |
| reconstruct | 1000 | 1.1 ms | 1.8 ms | 2.1 ms | 94.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 1.3% |
Matched commits 1000; unmatched 0; orphan spans 2000.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.2 ms | 0.3 ms | 4.2% |
| reconstruct | 500 | 1.0 ms | 1.7 ms | 2.0 ms | 94.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.3% |
Matched commits 500; unmatched 0; orphan spans 1000.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 2.7% |
| reconstruct | 500 | 1.5 ms | 3.1 ms | 3.9 ms | 83.2% |
| handoff | 500 | 0.0 ms | 1.4 ms | 23.4 ms | 14.2% |
Matched commits 500; unmatched 0; orphan spans 1000.

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T09:23:32Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/10878 | 352 | 352 | 0/148 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.5 ms | 2.8 ms | 5.9 ms | 0.0 ms | 7.5 ms | 0 | 0 | 4.0 ms |
| 1 | adapter | 1000 | 2.0 ms | 3.4 ms | 6.2 ms | 0.0 ms | 8.3 ms | 0 | 0 | 4.0 ms |
| 1 | basyx | 500 | 1.4 ms | 2.3 ms | 3.8 ms | 0.0 ms | 6.3 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 500 | 1.8 ms | 3.0 ms | 4.8 ms | 0.0 ms | 6.9 ms | 0 | 0 | 3.9 ms |
| 10 | basyx | 148 | -6.7 ms | -2.7 ms | 2.3 ms | -17.4 ms | 11.0 ms | 145 | 352 | 9.8 ms |
| 10 | adapter | 500 | 143.9 ms | 212.7 ms | 216.3 ms | 2.3 ms | 218.0 ms | 0 | 0 | 9.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.2 ms | 0.2 ms | 3.9% |
| reconstruct | 1000 | 1.1 ms | 1.8 ms | 2.2 ms | 94.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 1.3% |
Matched commits 1000; unmatched 0; orphan spans 2000.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.2 ms | 0.2 ms | 4.1% |
| reconstruct | 500 | 1.1 ms | 1.7 ms | 2.1 ms | 94.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.2% |
Matched commits 500; unmatched 0; orphan spans 1000.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 2.4% |
| reconstruct | 500 | 1.3 ms | 2.8 ms | 3.6 ms | 90.2% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.0 ms | 7.4% |
Matched commits 500; unmatched 0; orphan spans 1000.

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T09:24:49Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0378% | 4/10585 | 354 | 354 | 0/146 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.3 ms | 2.4 ms | 4.9 ms | 0.0 ms | 8.9 ms | 0 | 0 | 4.0 ms |
| 1 | adapter | 1000 | 1.8 ms | 3.0 ms | 5.3 ms | 0.0 ms | 9.9 ms | 0 | 0 | 4.0 ms |
| 1 | basyx | 500 | 1.5 ms | 2.9 ms | 5.5 ms | 0.0 ms | 6.9 ms | 0 | 0 | 4.2 ms |
| 1 | adapter | 500 | 2.0 ms | 3.7 ms | 5.7 ms | 0.0 ms | 8.0 ms | 0 | 0 | 4.2 ms |
| 10 | basyx | 146 | -6.1 ms | -2.6 ms | 1.3 ms | -10.4 ms | 2.5 ms | 143 | 354 | 8.9 ms |
| 10 | adapter | 500 | 166.7 ms | 197.5 ms | 199.6 ms | 2.5 ms | 200.3 ms | 0 | 0 | 8.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.2 ms | 0.2 ms | 4.0% |
| reconstruct | 1000 | 1.1 ms | 1.8 ms | 2.1 ms | 94.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 1.3% |
Matched commits 1000; unmatched 0; orphan spans 2000.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.2 ms | 0.3 ms | 3.8% |
| reconstruct | 500 | 1.3 ms | 2.2 ms | 3.2 ms | 94.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.3% |
Matched commits 500; unmatched 0; orphan spans 1000.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 2.1% |
| reconstruct | 500 | 1.1 ms | 2.2 ms | 2.5 ms | 91.6% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.9 ms | 6.3% |
Matched commits 500; unmatched 0; orphan spans 1000.

