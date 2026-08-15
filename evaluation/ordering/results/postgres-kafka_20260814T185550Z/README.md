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

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T19:01:05Z.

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
| 1 | adapter | 1000 | 808.6 ms | 1260.3 ms | 1277.0 ms | 3.6 ms | 1279.9 ms | 0 | 0 | 2.0 ms |
| 1 | adapter | 500 | 400.6 ms | 780.2 ms | 782.7 ms | 2.1 ms | 784.3 ms | 0 | 0 | 2.3 ms |
| 10 | adapter | 500 | 819.9 ms | 1158.5 ms | 1196.5 ms | 3.3 ms | 1199.1 ms | 0 | 0 | 2.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 1000 | 0.7 ms | 1.0 ms | 1.3 ms | 10.4% |
| handoff | 1000 | 4.7 ms | 6.5 ms | 7.9 ms | 69.3% |
| publish | 1000 | 0.8 ms | 1.4 ms | 1.6 ms | 12.2% |
| store | 1000 | 0.5 ms | 0.9 ms | 1.3 ms | 8.1% |
| **pipeline** | 1000 | 6.9 ms | 9.3 ms | 10.5 ms | 100% |

Pipeline p50 6.9 ms of end-to-end p50 808.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 801.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.7 ms | 0.9 ms | 1.2 ms | 10.4% |
| handoff | 500 | 5.0 ms | 8.8 ms | 10.2 ms | 73.0% |
| publish | 500 | 0.7 ms | 1.0 ms | 1.2 ms | 10.1% |
| store | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 6.5% |
| **pipeline** | 500 | 6.8 ms | 10.8 ms | 12.6 ms | 100% |

Pipeline p50 6.8 ms of end-to-end p50 400.6 ms — the decomposition accounts for about 2% of the measured latency; the remaining 393.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.8 ms | 1.1 ms | 1.7 ms | 12.3% |
| handoff | 500 | 4.7 ms | 6.4 ms | 7.8 ms | 69.4% |
| publish | 500 | 0.7 ms | 1.0 ms | 1.5 ms | 11.1% |
| store | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 7.2% |
| **pipeline** | 500 | 6.8 ms | 8.9 ms | 10.4 ms | 100% |

Pipeline p50 6.8 ms of end-to-end p50 819.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 813.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T19:02:21Z.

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
| 1 | adapter | 1000 | 614.3 ms | 909.8 ms | 925.1 ms | 1.3 ms | 933.1 ms | 0 | 0 | 2.1 ms |
| 1 | adapter | 500 | 229.8 ms | 378.8 ms | 382.4 ms | 2.6 ms | 384.8 ms | 0 | 0 | 2.2 ms |
| 10 | adapter | 500 | 762.4 ms | 1037.8 ms | 1064.7 ms | 2.6 ms | 1069.0 ms | 0 | 0 | 2.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 1000 | 0.7 ms | 1.0 ms | 1.3 ms | 12.1% |
| handoff | 1000 | 4.4 ms | 6.2 ms | 9.1 ms | 70.8% |
| publish | 1000 | 0.6 ms | 1.0 ms | 1.2 ms | 10.3% |
| store | 1000 | 0.4 ms | 0.6 ms | 0.8 ms | 6.9% |
| **pipeline** | 1000 | 6.2 ms | 8.2 ms | 12.0 ms | 100% |

Pipeline p50 6.2 ms of end-to-end p50 614.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 608.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.8 ms | 1.2 ms | 1.7 ms | 13.2% |
| handoff | 500 | 4.3 ms | 5.8 ms | 7.0 ms | 70.0% |
| publish | 500 | 0.6 ms | 1.0 ms | 1.3 ms | 10.1% |
| store | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 6.7% |
| **pipeline** | 500 | 6.2 ms | 8.1 ms | 9.9 ms | 100% |

Pipeline p50 6.2 ms of end-to-end p50 229.8 ms — the decomposition accounts for about 3% of the measured latency; the remaining 223.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.7 ms | 1.0 ms | 1.2 ms | 12.7% |
| handoff | 500 | 4.4 ms | 6.0 ms | 7.2 ms | 72.4% |
| publish | 500 | 0.5 ms | 0.8 ms | 0.9 ms | 9.1% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 5.8% |
| **pipeline** | 500 | 6.1 ms | 7.8 ms | 8.9 ms | 100% |

Pipeline p50 6.1 ms of end-to-end p50 762.4 ms — the decomposition accounts for about 1% of the measured latency; the remaining 756.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T19:03:37Z.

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
| 1 | adapter | 1000 | 431.5 ms | 721.7 ms | 730.0 ms | 2.0 ms | 733.2 ms | 0 | 0 | 2.2 ms |
| 1 | adapter | 500 | 207.5 ms | 374.5 ms | 387.5 ms | 2.4 ms | 389.7 ms | 0 | 0 | 2.1 ms |
| 10 | adapter | 500 | 825.4 ms | 1066.9 ms | 1084.1 ms | 2.7 ms | 1090.8 ms | 0 | 0 | 2.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 1000 | 0.7 ms | 1.0 ms | 1.3 ms | 12.7% |
| handoff | 1000 | 4.3 ms | 5.6 ms | 6.8 ms | 72.7% |
| publish | 1000 | 0.5 ms | 0.8 ms | 1.0 ms | 8.8% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 5.8% |
| **pipeline** | 1000 | 5.9 ms | 7.3 ms | 8.9 ms | 100% |

Pipeline p50 5.9 ms of end-to-end p50 431.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 425.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.7 ms | 1.1 ms | 1.4 ms | 12.9% |
| handoff | 500 | 4.2 ms | 5.8 ms | 6.8 ms | 71.9% |
| publish | 500 | 0.5 ms | 0.8 ms | 0.9 ms | 9.1% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 6.1% |
| **pipeline** | 500 | 5.9 ms | 7.8 ms | 9.6 ms | 100% |

Pipeline p50 5.9 ms of end-to-end p50 207.5 ms — the decomposition accounts for about 3% of the measured latency; the remaining 201.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.8 ms | 1.1 ms | 1.3 ms | 13.0% |
| handoff | 500 | 4.5 ms | 6.4 ms | 8.2 ms | 72.4% |
| publish | 500 | 0.5 ms | 0.8 ms | 1.0 ms | 8.7% |
| store | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 5.8% |
| **pipeline** | 500 | 6.3 ms | 8.4 ms | 10.5 ms | 100% |

Pipeline p50 6.3 ms of end-to-end p50 825.4 ms — the decomposition accounts for about 1% of the measured latency; the remaining 819.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T19:04:52Z.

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
| 1 | adapter | 1000 | 430.0 ms | 668.7 ms | 672.6 ms | 2.1 ms | 674.7 ms | 0 | 0 | 2.2 ms |
| 1 | adapter | 500 | 154.5 ms | 288.1 ms | 290.0 ms | 1.6 ms | 291.4 ms | 0 | 0 | 2.1 ms |
| 10 | adapter | 500 | 871.1 ms | 1089.7 ms | 1111.0 ms | 1.6 ms | 1116.9 ms | 0 | 0 | 2.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 1000 | 0.7 ms | 1.0 ms | 1.4 ms | 12.9% |
| handoff | 1000 | 4.4 ms | 5.7 ms | 7.1 ms | 72.8% |
| publish | 1000 | 0.5 ms | 0.7 ms | 1.0 ms | 8.7% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 5.6% |
| **pipeline** | 1000 | 6.0 ms | 7.5 ms | 9.7 ms | 100% |

Pipeline p50 6.0 ms of end-to-end p50 430.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 424.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.7 ms | 1.0 ms | 1.2 ms | 13.3% |
| handoff | 500 | 4.1 ms | 5.5 ms | 6.0 ms | 71.6% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.9 ms | 9.1% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 6.0% |
| **pipeline** | 500 | 5.7 ms | 7.3 ms | 8.3 ms | 100% |

Pipeline p50 5.7 ms of end-to-end p50 154.5 ms — the decomposition accounts for about 4% of the measured latency; the remaining 148.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.7 ms | 1.0 ms | 1.2 ms | 12.3% |
| handoff | 500 | 4.5 ms | 6.1 ms | 18.7 ms | 74.1% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 8.3% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 5.3% |
| **pipeline** | 500 | 6.2 ms | 7.9 ms | 20.2 ms | 100% |

Pipeline p50 6.2 ms of end-to-end p50 871.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 864.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-08-14T19:06:08Z.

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
| 1 | adapter | 1000 | 421.9 ms | 652.8 ms | 656.5 ms | 1.0 ms | 659.5 ms | 0 | 0 | 2.3 ms |
| 1 | adapter | 500 | 235.6 ms | 366.9 ms | 368.6 ms | 1.5 ms | 370.1 ms | 0 | 0 | 2.2 ms |
| 10 | adapter | 500 | 747.6 ms | 1057.9 ms | 1080.2 ms | 1.4 ms | 1082.1 ms | 0 | 0 | 2.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 1000 | 0.7 ms | 1.0 ms | 1.3 ms | 12.9% |
| handoff | 1000 | 4.3 ms | 5.6 ms | 6.8 ms | 72.7% |
| publish | 1000 | 0.5 ms | 0.7 ms | 0.9 ms | 8.8% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 5.6% |
| **pipeline** | 1000 | 5.9 ms | 7.4 ms | 8.7 ms | 100% |

Pipeline p50 5.9 ms of end-to-end p50 421.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 416.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.7 ms | 1.0 ms | 1.5 ms | 13.3% |
| handoff | 500 | 4.3 ms | 5.7 ms | 7.0 ms | 72.1% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.9 ms | 8.8% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 5.8% |
| **pipeline** | 500 | 5.9 ms | 7.6 ms | 8.6 ms | 100% |

Pipeline p50 5.9 ms of end-to-end p50 235.6 ms — the decomposition accounts for about 3% of the measured latency; the remaining 229.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.7 ms | 1.0 ms | 1.3 ms | 12.8% |
| handoff | 500 | 4.5 ms | 5.8 ms | 6.7 ms | 72.5% |
| publish | 500 | 0.5 ms | 0.7 ms | 1.0 ms | 8.9% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 5.7% |
| **pipeline** | 500 | 6.2 ms | 7.5 ms | 8.3 ms | 100% |

Pipeline p50 6.2 ms of end-to-end p50 747.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 741.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

