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

## postgres-kafka-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T10:28:52Z.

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
| 1 | adapter | 1000 | 1037.6 ms | 1698.3 ms | 1708.0 ms | 10.4 ms | 1712.9 ms | 0 | 0 | 1.6 ms |
| 1 | adapter | 500 | 419.6 ms | 617.5 ms | 627.4 ms | 2.9 ms | 630.4 ms | 0 | 0 | 1.4 ms |
| 10 | adapter | 500 | 746.9 ms | 1030.0 ms | 1055.5 ms | 2.9 ms | 1061.0 ms | 0 | 0 | 2.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 1000 | 0.6 ms | 0.7 ms | 1.0 ms | 9.2% |
| handoff | 1000 | 5.0 ms | 8.2 ms | 10.0 ms | 74.5% |
| publish | 1000 | 0.5 ms | 1.1 ms | 1.9 ms | 9.3% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.1 ms | 7.0% |
| **pipeline** | 1000 | 6.6 ms | 10.2 ms | 13.0 ms | 100% |

Pipeline p50 6.6 ms of end-to-end p50 1037.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 1030.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.6 ms | 0.8 ms | 1.0 ms | 10.6% |
| handoff | 500 | 4.5 ms | 6.3 ms | 7.5 ms | 74.4% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.9 ms | 8.3% |
| store | 500 | 0.4 ms | 0.5 ms | 0.8 ms | 6.8% |
| **pipeline** | 500 | 6.0 ms | 7.8 ms | 9.5 ms | 100% |

Pipeline p50 6.0 ms of end-to-end p50 419.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 413.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.6 ms | 0.8 ms | 1.1 ms | 10.5% |
| handoff | 500 | 4.5 ms | 7.3 ms | 9.2 ms | 74.8% |
| publish | 500 | 0.5 ms | 0.7 ms | 1.0 ms | 8.3% |
| store | 500 | 0.3 ms | 0.5 ms | 0.9 ms | 6.4% |
| **pipeline** | 500 | 6.1 ms | 8.9 ms | 11.0 ms | 100% |

Pipeline p50 6.1 ms of end-to-end p50 746.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 740.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T10:30:06Z.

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
| 1 | adapter | 1000 | 609.4 ms | 1011.8 ms | 1022.6 ms | 0.0 ms | 1024.6 ms | 0 | 0 | 1.9 ms |
| 1 | adapter | 500 | 308.2 ms | 451.3 ms | 453.0 ms | 1.6 ms | 453.6 ms | 0 | 0 | 1.7 ms |
| 10 | adapter | 500 | 739.6 ms | 1001.8 ms | 1022.5 ms | 1.1 ms | 1029.7 ms | 0 | 0 | 2.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 1000 | 0.6 ms | 0.8 ms | 1.6 ms | 11.0% |
| handoff | 1000 | 4.3 ms | 6.1 ms | 7.1 ms | 74.5% |
| publish | 1000 | 0.4 ms | 0.6 ms | 2.4 ms | 8.2% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.7 ms | 6.2% |
| **pipeline** | 1000 | 5.7 ms | 7.8 ms | 8.8 ms | 100% |

Pipeline p50 5.7 ms of end-to-end p50 609.4 ms — the decomposition accounts for about 1% of the measured latency; the remaining 603.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.6 ms | 0.8 ms | 1.9 ms | 11.9% |
| handoff | 500 | 4.3 ms | 6.1 ms | 7.2 ms | 74.7% |
| publish | 500 | 0.4 ms | 0.6 ms | 1.0 ms | 7.7% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 5.7% |
| **pipeline** | 500 | 5.6 ms | 7.7 ms | 8.9 ms | 100% |

Pipeline p50 5.6 ms of end-to-end p50 308.2 ms — the decomposition accounts for about 2% of the measured latency; the remaining 302.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.6 ms | 0.8 ms | 1.4 ms | 11.6% |
| handoff | 500 | 4.5 ms | 5.8 ms | 7.8 ms | 76.2% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 6.8% |
| store | 500 | 0.3 ms | 0.4 ms | 0.7 ms | 5.3% |
| **pipeline** | 500 | 5.8 ms | 7.7 ms | 9.0 ms | 100% |

Pipeline p50 5.8 ms of end-to-end p50 739.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 733.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T10:31:20Z.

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
| 1 | adapter | 1000 | 448.6 ms | 891.2 ms | 903.7 ms | 1.8 ms | 907.0 ms | 0 | 0 | 1.7 ms |
| 1 | adapter | 500 | 245.9 ms | 395.3 ms | 398.5 ms | 3.6 ms | 400.2 ms | 0 | 0 | 1.6 ms |
| 10 | adapter | 500 | 735.4 ms | 971.5 ms | 994.8 ms | 1.6 ms | 997.1 ms | 0 | 0 | 1.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 1000 | 0.6 ms | 0.8 ms | 2.3 ms | 11.8% |
| handoff | 1000 | 4.3 ms | 6.2 ms | 10.2 ms | 76.6% |
| publish | 1000 | 0.3 ms | 0.5 ms | 1.4 ms | 6.5% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 5.1% |
| **pipeline** | 1000 | 5.6 ms | 7.8 ms | 11.5 ms | 100% |

Pipeline p50 5.6 ms of end-to-end p50 448.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 443.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.6 ms | 0.8 ms | 2.6 ms | 12.0% |
| handoff | 500 | 4.4 ms | 6.1 ms | 7.2 ms | 76.3% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 6.5% |
| store | 500 | 0.3 ms | 0.3 ms | 1.1 ms | 5.2% |
| **pipeline** | 500 | 5.6 ms | 7.9 ms | 8.6 ms | 100% |

Pipeline p50 5.6 ms of end-to-end p50 245.9 ms — the decomposition accounts for about 2% of the measured latency; the remaining 240.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.6 ms | 0.7 ms | 0.9 ms | 11.5% |
| handoff | 500 | 4.4 ms | 6.2 ms | 7.2 ms | 76.9% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.5 ms | 6.4% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 5.1% |
| **pipeline** | 500 | 5.7 ms | 7.5 ms | 8.6 ms | 100% |

Pipeline p50 5.7 ms of end-to-end p50 735.4 ms — the decomposition accounts for about 1% of the measured latency; the remaining 729.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T10:32:33Z.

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
| 1 | adapter | 1000 | 463.8 ms | 770.6 ms | 783.2 ms | 1.6 ms | 789.4 ms | 0 | 0 | 1.9 ms |
| 1 | adapter | 500 | 215.0 ms | 358.2 ms | 364.8 ms | 1.7 ms | 367.1 ms | 0 | 0 | 1.9 ms |
| 10 | adapter | 500 | 714.5 ms | 984.9 ms | 1004.5 ms | 2.2 ms | 1007.5 ms | 0 | 0 | 1.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 1000 | 0.6 ms | 0.8 ms | 2.1 ms | 11.8% |
| handoff | 1000 | 4.3 ms | 6.0 ms | 7.3 ms | 76.3% |
| publish | 1000 | 0.3 ms | 0.5 ms | 1.0 ms | 6.6% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 5.3% |
| **pipeline** | 1000 | 5.6 ms | 7.3 ms | 8.9 ms | 100% |

Pipeline p50 5.6 ms of end-to-end p50 463.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 458.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.6 ms | 0.8 ms | 1.9 ms | 12.0% |
| handoff | 500 | 4.4 ms | 5.7 ms | 6.7 ms | 76.1% |
| publish | 500 | 0.3 ms | 0.5 ms | 1.2 ms | 6.6% |
| store | 500 | 0.3 ms | 0.4 ms | 1.5 ms | 5.4% |
| **pipeline** | 500 | 5.6 ms | 7.2 ms | 8.1 ms | 100% |

Pipeline p50 5.6 ms of end-to-end p50 215.0 ms — the decomposition accounts for about 3% of the measured latency; the remaining 209.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.6 ms | 0.8 ms | 2.2 ms | 11.6% |
| handoff | 500 | 4.5 ms | 6.1 ms | 8.1 ms | 76.8% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 6.6% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 5.0% |
| **pipeline** | 500 | 5.8 ms | 7.5 ms | 9.5 ms | 100% |

Pipeline p50 5.8 ms of end-to-end p50 714.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 708.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T10:33:47Z.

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
| 1 | adapter | 1000 | 446.6 ms | 729.8 ms | 742.6 ms | 1.4 ms | 744.8 ms | 0 | 0 | 1.9 ms |
| 1 | adapter | 500 | 240.0 ms | 382.2 ms | 387.4 ms | 1.4 ms | 389.4 ms | 0 | 0 | 1.9 ms |
| 10 | adapter | 500 | 730.6 ms | 961.1 ms | 971.8 ms | 0.0 ms | 974.5 ms | 0 | 0 | 1.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 1000 | 0.6 ms | 0.8 ms | 2.7 ms | 12.4% |
| handoff | 1000 | 4.3 ms | 5.9 ms | 7.2 ms | 76.0% |
| publish | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 6.4% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 5.2% |
| **pipeline** | 1000 | 5.5 ms | 7.2 ms | 8.5 ms | 100% |

Pipeline p50 5.5 ms of end-to-end p50 446.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 441.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.6 ms | 0.8 ms | 2.8 ms | 12.4% |
| handoff | 500 | 4.4 ms | 5.9 ms | 7.3 ms | 75.7% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 6.5% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 5.3% |
| **pipeline** | 500 | 5.6 ms | 7.4 ms | 8.8 ms | 100% |

Pipeline p50 5.6 ms of end-to-end p50 240.0 ms — the decomposition accounts for about 2% of the measured latency; the remaining 234.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 0.6 ms | 0.8 ms | 2.4 ms | 12.1% |
| handoff | 500 | 4.2 ms | 5.8 ms | 7.0 ms | 76.3% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 6.6% |
| store | 500 | 0.3 ms | 0.3 ms | 0.4 ms | 5.0% |
| **pipeline** | 500 | 5.6 ms | 7.0 ms | 8.3 ms | 100% |

Pipeline p50 5.6 ms of end-to-end p50 730.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 725.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

