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

## postgres-kafka-8.8k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:42:16Z.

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
| 1 | adapter | 1000 | 937.0 ms | 1269.5 ms | 1273.5 ms | 3.8 ms | 1280.3 ms | 0 | 0 | 1.3 ms |
| 1 | adapter | 500 | 424.1 ms | 629.8 ms | 639.2 ms | 2.2 ms | 642.7 ms | 0 | 0 | 1.7 ms |
| 10 | adapter | 500 | 751.9 ms | 976.8 ms | 1008.0 ms | 3.3 ms | 1014.6 ms | 0 | 0 | 2.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 1000 | 0.6 ms | 0.8 ms | 1.9 ms | 10.7% |
| handoff | 1000 | 4.4 ms | 6.7 ms | 9.4 ms | 71.2% |
| publish | 1000 | 0.5 ms | 1.2 ms | 2.5 ms | 10.2% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.3 ms | 7.8% |
| **pipeline** | 1000 | 6.2 ms | 9.6 ms | 12.1 ms | 100% |

Pipeline p50 6.2 ms of end-to-end p50 937.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 930.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.6 ms | 0.8 ms | 1.3 ms | 10.9% |
| handoff | 500 | 4.3 ms | 6.2 ms | 7.1 ms | 73.6% |
| publish | 500 | 0.5 ms | 0.6 ms | 1.4 ms | 8.5% |
| store | 500 | 0.4 ms | 0.5 ms | 0.8 ms | 7.0% |
| **pipeline** | 500 | 5.8 ms | 7.9 ms | 9.0 ms | 100% |

Pipeline p50 5.8 ms of end-to-end p50 424.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 418.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.6 ms | 0.8 ms | 2.9 ms | 11.7% |
| handoff | 500 | 4.4 ms | 6.3 ms | 7.3 ms | 73.1% |
| publish | 500 | 0.4 ms | 0.7 ms | 1.9 ms | 8.5% |
| store | 500 | 0.3 ms | 0.5 ms | 1.0 ms | 6.8% |
| **pipeline** | 500 | 6.0 ms | 8.1 ms | 9.6 ms | 100% |

Pipeline p50 6.0 ms of end-to-end p50 751.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 745.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-8.8k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:43:30Z.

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
| 1 | adapter | 1000 | 721.0 ms | 1084.8 ms | 1089.9 ms | 1.6 ms | 1093.2 ms | 0 | 0 | 1.8 ms |
| 1 | adapter | 500 | 281.2 ms | 419.5 ms | 423.7 ms | 1.0 ms | 427.6 ms | 0 | 0 | 2.0 ms |
| 10 | adapter | 500 | 709.4 ms | 981.1 ms | 996.4 ms | 1.7 ms | 1000.9 ms | 0 | 0 | 1.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 1000 | 0.6 ms | 0.8 ms | 1.1 ms | 11.0% |
| handoff | 1000 | 4.3 ms | 6.3 ms | 7.3 ms | 74.8% |
| publish | 1000 | 0.4 ms | 0.6 ms | 1.1 ms | 7.9% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.7 ms | 6.2% |
| **pipeline** | 1000 | 5.7 ms | 7.8 ms | 9.0 ms | 100% |

Pipeline p50 5.7 ms of end-to-end p50 721.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 715.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.6 ms | 0.8 ms | 2.1 ms | 11.8% |
| handoff | 500 | 4.2 ms | 6.1 ms | 7.2 ms | 75.3% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 7.3% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 5.6% |
| **pipeline** | 500 | 5.6 ms | 7.5 ms | 8.7 ms | 100% |

Pipeline p50 5.6 ms of end-to-end p50 281.2 ms — the decomposition accounts for about 2% of the measured latency; the remaining 275.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.6 ms | 0.8 ms | 2.0 ms | 11.6% |
| handoff | 500 | 4.3 ms | 5.7 ms | 6.8 ms | 76.3% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.9 ms | 6.9% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 5.1% |
| **pipeline** | 500 | 5.8 ms | 7.2 ms | 8.2 ms | 100% |

Pipeline p50 5.8 ms of end-to-end p50 709.4 ms — the decomposition accounts for about 1% of the measured latency; the remaining 703.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-8.8k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:44:43Z.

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
| 1 | adapter | 1000 | 561.5 ms | 878.2 ms | 883.0 ms | 1.5 ms | 886.0 ms | 0 | 0 | 2.0 ms |
| 1 | adapter | 500 | 261.7 ms | 405.2 ms | 412.9 ms | 4.7 ms | 415.2 ms | 0 | 0 | 1.9 ms |
| 10 | adapter | 500 | 743.4 ms | 971.2 ms | 988.4 ms | 1.5 ms | 997.2 ms | 0 | 0 | 2.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 1000 | 0.6 ms | 0.8 ms | 2.6 ms | 11.8% |
| handoff | 1000 | 4.3 ms | 6.1 ms | 7.5 ms | 76.6% |
| publish | 1000 | 0.3 ms | 0.5 ms | 1.3 ms | 6.5% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.7 ms | 5.1% |
| **pipeline** | 1000 | 5.6 ms | 7.7 ms | 9.0 ms | 100% |

Pipeline p50 5.6 ms of end-to-end p50 561.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 556.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.6 ms | 0.8 ms | 2.5 ms | 11.8% |
| handoff | 500 | 4.3 ms | 5.8 ms | 6.9 ms | 76.9% |
| publish | 500 | 0.3 ms | 0.5 ms | 1.0 ms | 6.3% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 4.9% |
| **pipeline** | 500 | 5.5 ms | 7.2 ms | 8.1 ms | 100% |

Pipeline p50 5.5 ms of end-to-end p50 261.7 ms — the decomposition accounts for about 2% of the measured latency; the remaining 256.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.6 ms | 0.8 ms | 1.6 ms | 11.3% |
| handoff | 500 | 4.4 ms | 6.2 ms | 7.9 ms | 77.5% |
| publish | 500 | 0.3 ms | 0.5 ms | 1.2 ms | 6.3% |
| store | 500 | 0.3 ms | 0.3 ms | 0.4 ms | 4.8% |
| **pipeline** | 500 | 5.7 ms | 7.7 ms | 9.1 ms | 100% |

Pipeline p50 5.7 ms of end-to-end p50 743.4 ms — the decomposition accounts for about 1% of the measured latency; the remaining 737.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-8.8k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:45:57Z.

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
| 1 | adapter | 1000 | 486.8 ms | 785.4 ms | 791.9 ms | 1.3 ms | 797.7 ms | 0 | 0 | 1.9 ms |
| 1 | adapter | 500 | 206.6 ms | 348.6 ms | 351.5 ms | 1.6 ms | 353.9 ms | 0 | 0 | 1.7 ms |
| 10 | adapter | 500 | 736.6 ms | 966.5 ms | 992.3 ms | 1.0 ms | 997.5 ms | 0 | 0 | 1.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 1000 | 0.6 ms | 0.8 ms | 1.5 ms | 11.8% |
| handoff | 1000 | 4.2 ms | 5.8 ms | 6.9 ms | 76.5% |
| publish | 1000 | 0.3 ms | 0.5 ms | 0.7 ms | 6.5% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 5.2% |
| **pipeline** | 1000 | 5.5 ms | 7.2 ms | 8.2 ms | 100% |

Pipeline p50 5.5 ms of end-to-end p50 486.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 481.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.6 ms | 0.9 ms | 2.4 ms | 12.3% |
| handoff | 500 | 4.2 ms | 5.9 ms | 7.3 ms | 76.2% |
| publish | 500 | 0.3 ms | 0.5 ms | 1.9 ms | 6.6% |
| store | 500 | 0.3 ms | 0.3 ms | 0.4 ms | 4.9% |
| **pipeline** | 500 | 5.4 ms | 7.3 ms | 8.5 ms | 100% |

Pipeline p50 5.4 ms of end-to-end p50 206.6 ms — the decomposition accounts for about 3% of the measured latency; the remaining 201.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.6 ms | 0.8 ms | 0.9 ms | 11.3% |
| handoff | 500 | 4.3 ms | 5.8 ms | 7.7 ms | 77.0% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 6.5% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 5.1% |
| **pipeline** | 500 | 5.6 ms | 7.0 ms | 9.1 ms | 100% |

Pipeline p50 5.6 ms of end-to-end p50 736.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 731.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-8.8k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:47:10Z.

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
| 1 | adapter | 1000 | 423.5 ms | 708.8 ms | 712.8 ms | 0.0 ms | 716.2 ms | 0 | 0 | 2.0 ms |
| 1 | adapter | 500 | 192.6 ms | 351.8 ms | 354.1 ms | 1.7 ms | 355.1 ms | 0 | 0 | 1.6 ms |
| 10 | adapter | 500 | 716.2 ms | 1162.4 ms | 1184.3 ms | 1.6 ms | 1190.9 ms | 0 | 0 | 1.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 1000 | 0.6 ms | 0.9 ms | 2.6 ms | 11.9% |
| handoff | 1000 | 4.4 ms | 6.1 ms | 7.2 ms | 75.9% |
| publish | 1000 | 0.3 ms | 0.6 ms | 1.1 ms | 6.9% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 5.2% |
| **pipeline** | 1000 | 5.7 ms | 7.6 ms | 8.5 ms | 100% |

Pipeline p50 5.7 ms of end-to-end p50 423.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 417.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.6 ms | 0.8 ms | 1.9 ms | 12.0% |
| handoff | 500 | 4.3 ms | 5.6 ms | 6.7 ms | 75.9% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 6.7% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 5.3% |
| **pipeline** | 500 | 5.5 ms | 7.0 ms | 8.1 ms | 100% |

Pipeline p50 5.5 ms of end-to-end p50 192.6 ms — the decomposition accounts for about 3% of the measured latency; the remaining 187.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.6 ms | 0.8 ms | 1.3 ms | 11.1% |
| handoff | 500 | 4.7 ms | 6.9 ms | 13.4 ms | 77.4% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.9 ms | 6.4% |
| store | 500 | 0.3 ms | 0.4 ms | 0.7 ms | 5.1% |
| **pipeline** | 500 | 5.9 ms | 8.6 ms | 15.5 ms | 100% |

Pipeline p50 5.9 ms of end-to-end p50 716.2 ms — the decomposition accounts for about 1% of the measured latency; the remaining 710.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

