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

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T13:00:13Z.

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
| 1 | adapter | 1000 | 1073.6 ms | 1504.9 ms | 1521.8 ms | 3.6 ms | 1526.9 ms | 0 | 0 | 1.7 ms |
| 1 | adapter | 500 | 367.5 ms | 614.2 ms | 618.8 ms | 3.0 ms | 621.6 ms | 0 | 0 | 1.8 ms |
| 10 | adapter | 500 | 786.7 ms | 1018.6 ms | 1039.7 ms | 2.4 ms | 1042.9 ms | 0 | 0 | 2.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 1000 | 0.6 ms | 0.8 ms | 1.4 ms | 10.2% |
| handoff | 1000 | 4.5 ms | 6.6 ms | 8.1 ms | 72.8% |
| publish | 1000 | 0.6 ms | 0.9 ms | 1.4 ms | 9.6% |
| store | 1000 | 0.4 ms | 0.7 ms | 1.6 ms | 7.4% |
| **pipeline** | 1000 | 6.3 ms | 8.7 ms | 10.6 ms | 100% |

Pipeline p50 6.3 ms of end-to-end p50 1073.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 1067.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.6 ms | 0.8 ms | 1.3 ms | 11.1% |
| handoff | 500 | 4.3 ms | 6.1 ms | 7.4 ms | 73.4% |
| publish | 500 | 0.5 ms | 0.7 ms | 1.1 ms | 8.5% |
| store | 500 | 0.4 ms | 0.5 ms | 0.8 ms | 7.0% |
| **pipeline** | 500 | 5.8 ms | 7.8 ms | 9.0 ms | 100% |

Pipeline p50 5.8 ms of end-to-end p50 367.5 ms — the decomposition accounts for about 2% of the measured latency; the remaining 361.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.6 ms | 0.8 ms | 2.7 ms | 11.5% |
| handoff | 500 | 4.1 ms | 6.5 ms | 8.5 ms | 73.3% |
| publish | 500 | 0.5 ms | 0.7 ms | 2.6 ms | 8.6% |
| store | 500 | 0.3 ms | 0.5 ms | 1.4 ms | 6.6% |
| **pipeline** | 500 | 5.9 ms | 8.6 ms | 10.7 ms | 100% |

Pipeline p50 5.9 ms of end-to-end p50 786.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 780.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T13:01:29Z.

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
| 1 | adapter | 1000 | 767.5 ms | 1197.6 ms | 1203.4 ms | 2.6 ms | 1205.1 ms | 0 | 0 | 1.9 ms |
| 1 | adapter | 500 | 597.4 ms | 697.1 ms | 701.9 ms | 1.0 ms | 707.9 ms | 0 | 0 | 2.0 ms |
| 10 | adapter | 500 | 757.9 ms | 1042.4 ms | 1069.8 ms | 1.9 ms | 1073.3 ms | 0 | 0 | 2.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 1000 | 0.6 ms | 0.8 ms | 2.1 ms | 11.3% |
| handoff | 1000 | 4.4 ms | 6.4 ms | 7.3 ms | 74.6% |
| publish | 1000 | 0.4 ms | 0.6 ms | 1.6 ms | 7.9% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.8 ms | 6.2% |
| **pipeline** | 1000 | 5.8 ms | 8.0 ms | 8.9 ms | 100% |

Pipeline p50 5.8 ms of end-to-end p50 767.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 761.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.6 ms | 0.9 ms | 2.1 ms | 11.1% |
| handoff | 500 | 4.5 ms | 9.2 ms | 10.4 ms | 77.0% |
| publish | 500 | 0.4 ms | 0.6 ms | 1.3 ms | 6.8% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 5.1% |
| **pipeline** | 500 | 5.9 ms | 10.6 ms | 12.3 ms | 100% |

Pipeline p50 5.9 ms of end-to-end p50 597.4 ms — the decomposition accounts for about 1% of the measured latency; the remaining 591.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.6 ms | 0.9 ms | 2.5 ms | 11.9% |
| handoff | 500 | 4.3 ms | 7.3 ms | 18.0 ms | 75.0% |
| publish | 500 | 0.4 ms | 0.6 ms | 2.5 ms | 7.6% |
| store | 500 | 0.3 ms | 0.4 ms | 1.1 ms | 5.5% |
| **pipeline** | 500 | 5.8 ms | 9.0 ms | 20.8 ms | 100% |

Pipeline p50 5.8 ms of end-to-end p50 757.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 752.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T13:02:44Z.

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
| 1 | adapter | 1000 | 596.2 ms | 898.5 ms | 903.3 ms | 3.9 ms | 908.3 ms | 0 | 0 | 2.0 ms |
| 1 | adapter | 500 | 323.9 ms | 471.8 ms | 473.8 ms | 1.2 ms | 476.5 ms | 0 | 0 | 2.0 ms |
| 10 | adapter | 500 | 736.9 ms | 971.7 ms | 992.6 ms | 2.3 ms | 995.1 ms | 0 | 0 | 2.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 1000 | 0.6 ms | 0.8 ms | 2.0 ms | 11.8% |
| handoff | 1000 | 4.3 ms | 6.1 ms | 6.9 ms | 75.8% |
| publish | 1000 | 0.3 ms | 0.5 ms | 1.6 ms | 7.0% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.7 ms | 5.4% |
| **pipeline** | 1000 | 5.6 ms | 7.5 ms | 8.5 ms | 100% |

Pipeline p50 5.6 ms of end-to-end p50 596.2 ms — the decomposition accounts for about 1% of the measured latency; the remaining 590.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.6 ms | 0.7 ms | 0.9 ms | 11.3% |
| handoff | 500 | 4.4 ms | 6.2 ms | 7.8 ms | 76.9% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 6.6% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 5.3% |
| **pipeline** | 500 | 5.6 ms | 7.6 ms | 9.3 ms | 100% |

Pipeline p50 5.6 ms of end-to-end p50 323.9 ms — the decomposition accounts for about 2% of the measured latency; the remaining 318.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.6 ms | 0.8 ms | 1.2 ms | 11.7% |
| handoff | 500 | 4.3 ms | 6.0 ms | 7.2 ms | 75.9% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 7.0% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 5.3% |
| **pipeline** | 500 | 5.7 ms | 7.4 ms | 8.6 ms | 100% |

Pipeline p50 5.7 ms of end-to-end p50 736.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 731.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T13:03:58Z.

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
| 1 | adapter | 1000 | 536.5 ms | 856.7 ms | 867.1 ms | 0.0 ms | 870.5 ms | 0 | 0 | 2.0 ms |
| 1 | adapter | 500 | 241.6 ms | 369.0 ms | 371.8 ms | 2.0 ms | 372.5 ms | 0 | 0 | 2.0 ms |
| 10 | adapter | 500 | 746.1 ms | 968.3 ms | 985.0 ms | 3.6 ms | 989.0 ms | 0 | 0 | 2.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 1000 | 0.6 ms | 0.9 ms | 2.3 ms | 11.9% |
| handoff | 1000 | 4.3 ms | 6.2 ms | 8.0 ms | 76.0% |
| publish | 1000 | 0.3 ms | 0.6 ms | 1.3 ms | 6.8% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 5.3% |
| **pipeline** | 1000 | 5.5 ms | 7.9 ms | 9.9 ms | 100% |

Pipeline p50 5.5 ms of end-to-end p50 536.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 531.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.6 ms | 0.8 ms | 2.5 ms | 12.1% |
| handoff | 500 | 4.3 ms | 5.8 ms | 6.7 ms | 76.2% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 6.6% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 5.1% |
| **pipeline** | 500 | 5.6 ms | 7.2 ms | 8.1 ms | 100% |

Pipeline p50 5.6 ms of end-to-end p50 241.6 ms — the decomposition accounts for about 2% of the measured latency; the remaining 236.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.6 ms | 0.9 ms | 2.5 ms | 12.2% |
| handoff | 500 | 4.2 ms | 6.0 ms | 7.7 ms | 75.7% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 6.9% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 5.2% |
| **pipeline** | 500 | 5.7 ms | 7.5 ms | 9.2 ms | 100% |

Pipeline p50 5.7 ms of end-to-end p50 746.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 740.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T13:05:13Z.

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
| 1 | adapter | 1000 | 521.3 ms | 829.6 ms | 843.3 ms | 1.9 ms | 845.4 ms | 0 | 0 | 2.2 ms |
| 1 | adapter | 500 | 276.1 ms | 443.6 ms | 446.2 ms | 1.5 ms | 448.1 ms | 0 | 0 | 1.9 ms |
| 10 | adapter | 500 | 761.9 ms | 1009.8 ms | 1030.0 ms | 3.7 ms | 1033.1 ms | 0 | 0 | 2.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 1000 | 0.6 ms | 0.9 ms | 1.2 ms | 11.9% |
| handoff | 1000 | 4.3 ms | 6.0 ms | 7.9 ms | 75.7% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.9 ms | 7.2% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 5.2% |
| **pipeline** | 1000 | 5.6 ms | 7.4 ms | 9.7 ms | 100% |

Pipeline p50 5.6 ms of end-to-end p50 521.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 515.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.6 ms | 0.9 ms | 2.2 ms | 12.6% |
| handoff | 500 | 4.3 ms | 5.9 ms | 7.8 ms | 73.7% |
| publish | 500 | 0.4 ms | 0.7 ms | 1.7 ms | 8.0% |
| store | 500 | 0.3 ms | 0.5 ms | 1.2 ms | 5.7% |
| **pipeline** | 500 | 5.7 ms | 7.7 ms | 9.6 ms | 100% |

Pipeline p50 5.7 ms of end-to-end p50 276.1 ms — the decomposition accounts for about 2% of the measured latency; the remaining 270.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.6 ms | 0.9 ms | 1.1 ms | 11.7% |
| handoff | 500 | 4.8 ms | 5.8 ms | 7.5 ms | 75.8% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 7.4% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 5.1% |
| **pipeline** | 500 | 6.2 ms | 7.5 ms | 8.9 ms | 100% |

Pipeline p50 6.2 ms of end-to-end p50 761.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 755.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

