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

## mongo-kafka-c2b-200k-bigbatch (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T18:49:51Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0144% | 2/13861 | 333 | 333 | 0/167 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.3 ms | 4.3 ms | 6.2 ms | -19.0 ms | 11.1 ms | 226 | 0 | 6.5 ms |
| 1 | adapter | 1000 | 5016.0 ms | 9133.9 ms | 9506.7 ms | 24.1 ms | 9599.1 ms | 0 | 0 | 6.5 ms |
| 1 | basyx | 500 | -236.9 ms | -33.5 ms | -6.9 ms | -553.3 ms | 2.4 ms | 497 | 0 | 243.2 ms |
| 1 | adapter | 500 | 2934.0 ms | 4954.1 ms | 5200.1 ms | 21.4 ms | 5256.3 ms | 0 | 0 | 243.2 ms |
| 10 | basyx | 167 | -2468.9 ms | -313.5 ms | -15.1 ms | -4294.1 ms | 0.0 ms | 166 | 333 | 2323.5 ms |
| 10 | adapter | 500 | 2954.1 ms | 5264.5 ms | 5497.7 ms | 26.4 ms | 5545.8 ms | 0 | 0 | 2323.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.5 ms | 0.8 ms | 0.9% |
| reconstruct | 1000 | 19.0 ms | 23.1 ms | 25.6 ms | 91.0% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.9 ms | 1.7 ms | 2.8 ms | 4.9% |
| store | 1000 | 0.6 ms | 1.3 ms | 2.5 ms | 3.3% |
| **pipeline** | 1000 | 20.9 ms | 25.5 ms | 28.1 ms | 100% |

Pipeline p50 20.9 ms of end-to-end p50 5016.0 ms — the decomposition accounts for about 0% of the measured latency; the remaining 4995.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.6 ms | 1.0 ms | 1.0% |
| reconstruct | 500 | 19.1 ms | 23.5 ms | 25.4 ms | 91.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.8 ms | 1.5 ms | 1.9 ms | 4.3% |
| store | 500 | 0.5 ms | 1.1 ms | 1.6 ms | 2.8% |
| **pipeline** | 500 | 20.9 ms | 25.6 ms | 28.3 ms | 100% |

Pipeline p50 20.9 ms of end-to-end p50 2934.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2913.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.8 ms | 0.9% |
| reconstruct | 500 | 18.9 ms | 25.1 ms | 30.5 ms | 91.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.8 ms | 1.7 ms | 3.1 ms | 4.6% |
| store | 500 | 0.5 ms | 1.2 ms | 1.7 ms | 2.8% |
| **pipeline** | 500 | 20.6 ms | 27.7 ms | 32.4 ms | 100% |

Pipeline p50 20.6 ms of end-to-end p50 2954.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2933.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-200k-bigbatch (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T18:51:39Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0079% | 1/12720 | 340 | 340 | 0/160 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | -734.8 ms | -75.4 ms | -23.5 ms | -1384.8 ms | 0.6 ms | 999 | 0 | 741.1 ms |
| 1 | adapter | 1000 | 5797.0 ms | 9904.3 ms | 10389.7 ms | 24.3 ms | 10517.4 ms | 0 | 0 | 741.1 ms |
| 1 | basyx | 500 | -19.3 ms | -8.0 ms | 0.0 ms | -49.7 ms | 4.4 ms | 494 | 0 | 25.8 ms |
| 1 | adapter | 500 | 3540.5 ms | 5897.9 ms | 6098.1 ms | 21.7 ms | 6152.1 ms | 0 | 0 | 25.8 ms |
| 10 | basyx | 160 | -2058.1 ms | -276.0 ms | -40.2 ms | -3513.5 ms | -0.6 ms | 160 | 340 | 1895.7 ms |
| 10 | adapter | 500 | 3474.8 ms | 6286.2 ms | 6493.9 ms | 22.7 ms | 6552.6 ms | 0 | 0 | 1895.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.6 ms | 0.9 ms | 1.0% |
| reconstruct | 1000 | 19.2 ms | 24.1 ms | 27.9 ms | 93.1% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.7 ms | 1.2 ms | 2.4 ms | 3.6% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.5 ms | 2.3% |
| **pipeline** | 1000 | 20.6 ms | 26.0 ms | 29.9 ms | 100% |

Pipeline p50 20.6 ms of end-to-end p50 5797.0 ms — the decomposition accounts for about 0% of the measured latency; the remaining 5776.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.6 ms | 0.8 ms | 1.0% |
| reconstruct | 500 | 18.6 ms | 23.4 ms | 27.7 ms | 93.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 1.4 ms | 2.2 ms | 3.5% |
| store | 500 | 0.4 ms | 0.8 ms | 1.3 ms | 2.2% |
| **pipeline** | 500 | 20.0 ms | 24.9 ms | 29.3 ms | 100% |

Pipeline p50 20.0 ms of end-to-end p50 3540.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3520.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.6 ms | 1.0 ms | 1.0% |
| reconstruct | 500 | 18.9 ms | 24.1 ms | 26.9 ms | 92.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.7 ms | 1.3 ms | 2.4 ms | 3.7% |
| store | 500 | 0.4 ms | 0.9 ms | 1.2 ms | 2.3% |
| **pipeline** | 500 | 20.4 ms | 26.0 ms | 29.3 ms | 100% |

Pipeline p50 20.4 ms of end-to-end p50 3474.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3454.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-200k-bigbatch (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T18:53:26Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0076% | 1/13203 | 337 | 337 | 0/163 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | -45.9 ms | -10.7 ms | -3.9 ms | -82.3 ms | 0.5 ms | 996 | 0 | 52.0 ms |
| 1 | adapter | 1000 | 7175.5 ms | 12981.0 ms | 13499.3 ms | 19.2 ms | 13591.8 ms | 0 | 0 | 52.0 ms |
| 1 | basyx | 500 | -586.3 ms | -56.1 ms | -11.1 ms | -995.0 ms | 0.8 ms | 498 | 0 | 542.3 ms |
| 1 | adapter | 500 | 2926.1 ms | 5149.4 ms | 5439.7 ms | 19.0 ms | 5520.2 ms | 0 | 0 | 542.3 ms |
| 10 | basyx | 163 | -2541.8 ms | -526.1 ms | -79.0 ms | -4445.1 ms | -27.5 ms | 163 | 337 | 2468.7 ms |
| 10 | adapter | 500 | 2795.5 ms | 5192.2 ms | 5415.6 ms | 27.7 ms | 5495.6 ms | 0 | 0 | 2468.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.6 ms | 1.0 ms | 1.0% |
| reconstruct | 1000 | 19.8 ms | 24.6 ms | 27.7 ms | 93.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.7 ms | 1.2 ms | 2.0 ms | 3.4% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.4 ms | 2.3% |
| **pipeline** | 1000 | 21.1 ms | 26.2 ms | 29.8 ms | 100% |

Pipeline p50 21.1 ms of end-to-end p50 7175.5 ms — the decomposition accounts for about 0% of the measured latency; the remaining 7154.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 1.1 ms | 1.0% |
| reconstruct | 500 | 19.1 ms | 23.0 ms | 26.0 ms | 93.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 1.3 ms | 2.5 ms | 3.6% |
| store | 500 | 0.4 ms | 0.8 ms | 1.5 ms | 2.3% |
| **pipeline** | 500 | 20.6 ms | 24.6 ms | 28.0 ms | 100% |

Pipeline p50 20.6 ms of end-to-end p50 2926.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2905.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.6 ms | 0.8 ms | 1.0% |
| reconstruct | 500 | 18.7 ms | 24.3 ms | 27.5 ms | 92.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.7 ms | 1.6 ms | 3.2 ms | 4.0% |
| store | 500 | 0.4 ms | 1.0 ms | 1.7 ms | 2.4% |
| **pipeline** | 500 | 20.2 ms | 25.9 ms | 30.2 ms | 100% |

Pipeline p50 20.2 ms of end-to-end p50 2795.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2775.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-200k-bigbatch (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T18:55:13Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/10011 | 358 | 358 | 0/142 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | -1406.0 ms | -134.7 ms | -26.5 ms | -2527.5 ms | 0.0 ms | 997 | 0 | 1408.2 ms |
| 1 | adapter | 1000 | 5871.3 ms | 10426.5 ms | 10876.4 ms | 27.2 ms | 10968.3 ms | 0 | 0 | 1408.2 ms |
| 1 | basyx | 500 | -683.2 ms | -95.3 ms | -15.2 ms | -1230.3 ms | 0.5 ms | 499 | 0 | 688.4 ms |
| 1 | adapter | 500 | 2963.3 ms | 5525.5 ms | 5809.6 ms | 18.5 ms | 5886.3 ms | 0 | 0 | 688.4 ms |
| 10 | basyx | 142 | -2506.5 ms | -354.8 ms | -54.5 ms | -4654.2 ms | 0.0 ms | 141 | 358 | 2441.2 ms |
| 10 | adapter | 500 | 2856.2 ms | 5335.5 ms | 5545.8 ms | 25.1 ms | 5599.4 ms | 0 | 0 | 2441.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.6 ms | 0.9 ms | 1.0% |
| reconstruct | 1000 | 19.6 ms | 23.4 ms | 26.9 ms | 93.2% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.7 ms | 1.2 ms | 1.8 ms | 3.5% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.3 ms | 2.3% |
| **pipeline** | 1000 | 21.1 ms | 25.2 ms | 28.8 ms | 100% |

Pipeline p50 21.1 ms of end-to-end p50 5871.3 ms — the decomposition accounts for about 0% of the measured latency; the remaining 5850.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.6 ms | 1.0 ms | 1.0% |
| reconstruct | 500 | 19.7 ms | 24.0 ms | 27.6 ms | 93.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.7 ms | 1.2 ms | 1.7 ms | 3.4% |
| store | 500 | 0.4 ms | 0.8 ms | 1.5 ms | 2.2% |
| **pipeline** | 500 | 21.1 ms | 26.0 ms | 29.0 ms | 100% |

Pipeline p50 21.1 ms of end-to-end p50 2963.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2942.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.6 ms | 1.4 ms | 1.1% |
| reconstruct | 500 | 19.2 ms | 23.6 ms | 27.0 ms | 92.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.7 ms | 1.5 ms | 2.9 ms | 3.9% |
| store | 500 | 0.4 ms | 0.9 ms | 1.5 ms | 2.3% |
| **pipeline** | 500 | 20.7 ms | 25.5 ms | 28.5 ms | 100% |

Pipeline p50 20.7 ms of end-to-end p50 2856.2 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2835.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-200k-bigbatch (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T18:57:02Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/11628 | 347 | 347 | 0/153 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | -1575.9 ms | -153.6 ms | -34.3 ms | -2422.8 ms | -1.0 ms | 1000 | 0 | 1581.9 ms |
| 1 | adapter | 1000 | 5694.5 ms | 10365.3 ms | 10793.3 ms | 21.7 ms | 10916.9 ms | 0 | 0 | 1581.9 ms |
| 1 | basyx | 500 | -881.9 ms | -98.0 ms | -16.4 ms | -1690.6 ms | 0.0 ms | 499 | 0 | 829.5 ms |
| 1 | adapter | 500 | 3021.2 ms | 5079.3 ms | 5342.6 ms | 24.8 ms | 5400.0 ms | 0 | 0 | 829.5 ms |
| 10 | basyx | 153 | -2131.9 ms | -291.4 ms | -130.5 ms | -3893.5 ms | -91.6 ms | 153 | 347 | 1940.8 ms |
| 10 | adapter | 500 | 3325.8 ms | 5809.7 ms | 6041.6 ms | 22.1 ms | 6089.1 ms | 0 | 0 | 1940.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.6 ms | 1.1 ms | 1.1% |
| reconstruct | 1000 | 19.1 ms | 23.2 ms | 25.6 ms | 93.0% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.6 ms | 1.4 ms | 2.7 ms | 3.6% |
| store | 1000 | 0.4 ms | 0.9 ms | 2.0 ms | 2.3% |
| **pipeline** | 1000 | 20.5 ms | 24.9 ms | 27.3 ms | 100% |

Pipeline p50 20.5 ms of end-to-end p50 5694.5 ms — the decomposition accounts for about 0% of the measured latency; the remaining 5674.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.6 ms | 1.0 ms | 1.0% |
| reconstruct | 500 | 19.8 ms | 24.4 ms | 28.1 ms | 93.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 1.4 ms | 2.3 ms | 3.5% |
| store | 500 | 0.4 ms | 0.9 ms | 1.5 ms | 2.2% |
| **pipeline** | 500 | 21.2 ms | 26.1 ms | 29.8 ms | 100% |

Pipeline p50 21.2 ms of end-to-end p50 3021.2 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2999.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.6 ms | 1.0 ms | 1.0% |
| reconstruct | 500 | 18.6 ms | 23.2 ms | 26.5 ms | 93.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 1.2 ms | 2.6 ms | 3.6% |
| store | 500 | 0.4 ms | 0.8 ms | 1.3 ms | 2.2% |
| **pipeline** | 500 | 20.1 ms | 24.8 ms | 28.6 ms | 100% |

Pipeline p50 20.1 ms of end-to-end p50 3325.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3305.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

