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

## postgres-kafka-nested-8.8k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:49:11Z.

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
| 1 | adapter | 1000 | 5839.5 ms | 10231.3 ms | 10643.9 ms | 19.6 ms | 10746.0 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 500 | 2702.0 ms | 4878.5 ms | 5073.7 ms | 20.4 ms | 5121.2 ms | 0 | 0 | 1.3 ms |
| 10 | adapter | 500 | 3293.4 ms | 5753.9 ms | 6021.1 ms | 29.2 ms | 6077.1 ms | 0 | 0 | 1.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 1000 | 13.8 ms | 18.9 ms | 22.0 ms | 91.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.7 ms | 1.5 ms | 2.2 ms | 5.4% |
| store | 1000 | 0.4 ms | 1.0 ms | 1.7 ms | 3.3% |
| **pipeline** | 1000 | 15.0 ms | 21.1 ms | 24.3 ms | 100% |

Pipeline p50 15.0 ms of end-to-end p50 5839.5 ms — the decomposition accounts for about 0% of the measured latency; the remaining 5824.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 13.2 ms | 17.7 ms | 19.7 ms | 92.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 1.1 ms | 1.4 ms | 4.7% |
| store | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 2.9% |
| **pipeline** | 500 | 14.3 ms | 19.0 ms | 20.9 ms | 100% |

Pipeline p50 14.3 ms of end-to-end p50 2702.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2687.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 13.2 ms | 20.9 ms | 24.7 ms | 92.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 1.2 ms | 1.9 ms | 4.7% |
| store | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 2.7% |
| **pipeline** | 500 | 14.3 ms | 22.2 ms | 26.3 ms | 100% |

Pipeline p50 14.3 ms of end-to-end p50 3293.4 ms — the decomposition accounts for about 0% of the measured latency; the remaining 3279.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-8.8k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:50:43Z.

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
| 1 | adapter | 1000 | 5689.1 ms | 10025.6 ms | 10396.0 ms | 21.4 ms | 10492.6 ms | 0 | 0 | 1.2 ms |
| 1 | adapter | 500 | 2800.3 ms | 5029.1 ms | 5224.1 ms | 20.7 ms | 5269.7 ms | 0 | 0 | 1.4 ms |
| 10 | adapter | 500 | 3034.9 ms | 5481.9 ms | 5696.3 ms | 21.4 ms | 5740.9 ms | 0 | 0 | 0.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 1000 | 13.4 ms | 17.7 ms | 20.0 ms | 93.1% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.6 ms | 1.1 ms | 1.4 ms | 4.2% |
| store | 1000 | 0.4 ms | 0.5 ms | 1.2 ms | 2.6% |
| **pipeline** | 1000 | 14.5 ms | 19.0 ms | 21.9 ms | 100% |

Pipeline p50 14.5 ms of end-to-end p50 5689.1 ms — the decomposition accounts for about 0% of the measured latency; the remaining 5674.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 13.4 ms | 18.7 ms | 19.8 ms | 93.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.5 ms | 1.0 ms | 1.6 ms | 3.9% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 2.3% |
| **pipeline** | 500 | 14.3 ms | 19.8 ms | 21.7 ms | 100% |

Pipeline p50 14.3 ms of end-to-end p50 2800.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2786.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 12.7 ms | 17.9 ms | 19.9 ms | 93.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.5 ms | 0.9 ms | 1.3 ms | 3.8% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 2.3% |
| **pipeline** | 500 | 13.6 ms | 18.9 ms | 21.1 ms | 100% |

Pipeline p50 13.6 ms of end-to-end p50 3034.9 ms — the decomposition accounts for about 0% of the measured latency; the remaining 3021.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-8.8k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:52:15Z.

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
| 1 | adapter | 1000 | 5626.3 ms | 9918.9 ms | 10305.2 ms | 17.8 ms | 10410.4 ms | 0 | 0 | 1.1 ms |
| 1 | adapter | 500 | 2754.9 ms | 5046.4 ms | 5229.5 ms | 24.0 ms | 5277.8 ms | 0 | 0 | 1.3 ms |
| 10 | adapter | 500 | 3059.5 ms | 5544.3 ms | 5749.8 ms | 27.2 ms | 5794.1 ms | 0 | 0 | 1.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 1000 | 13.1 ms | 18.1 ms | 19.9 ms | 94.1% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.5 ms | 1.0 ms | 1.3 ms | 3.7% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 2.2% |
| **pipeline** | 1000 | 13.9 ms | 19.2 ms | 21.0 ms | 100% |

Pipeline p50 13.9 ms of end-to-end p50 5626.3 ms — the decomposition accounts for about 0% of the measured latency; the remaining 5612.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 13.5 ms | 18.5 ms | 20.5 ms | 94.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.5 ms | 1.0 ms | 1.4 ms | 3.7% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 2.1% |
| **pipeline** | 500 | 14.4 ms | 19.5 ms | 21.7 ms | 100% |

Pipeline p50 14.4 ms of end-to-end p50 2754.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2740.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 12.7 ms | 18.9 ms | 21.1 ms | 94.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.5 ms | 0.9 ms | 1.4 ms | 3.6% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 2.1% |
| **pipeline** | 500 | 13.5 ms | 19.8 ms | 22.2 ms | 100% |

Pipeline p50 13.5 ms of end-to-end p50 3059.5 ms — the decomposition accounts for about 0% of the measured latency; the remaining 3046.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-8.8k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:53:47Z.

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
| 1 | adapter | 1000 | 5627.5 ms | 9939.8 ms | 10315.9 ms | 27.7 ms | 10411.8 ms | 0 | 0 | 0.3 ms |
| 1 | adapter | 500 | 2754.2 ms | 4889.4 ms | 5075.4 ms | 19.8 ms | 5131.9 ms | 0 | 0 | 0.6 ms |
| 10 | adapter | 500 | 3009.2 ms | 5654.7 ms | 5896.7 ms | 32.1 ms | 5956.7 ms | 0 | 0 | 0.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 1000 | 13.2 ms | 18.1 ms | 20.3 ms | 94.2% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.5 ms | 0.9 ms | 1.5 ms | 3.6% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 2.1% |
| **pipeline** | 1000 | 14.1 ms | 19.1 ms | 21.4 ms | 100% |

Pipeline p50 14.1 ms of end-to-end p50 5627.5 ms — the decomposition accounts for about 0% of the measured latency; the remaining 5613.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 13.4 ms | 17.9 ms | 21.0 ms | 94.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.5 ms | 0.8 ms | 1.2 ms | 3.7% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 2.2% |
| **pipeline** | 500 | 14.4 ms | 18.9 ms | 21.9 ms | 100% |

Pipeline p50 14.4 ms of end-to-end p50 2754.2 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2739.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 13.1 ms | 19.1 ms | 21.6 ms | 93.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.5 ms | 0.1% |
| publish | 500 | 0.5 ms | 0.9 ms | 1.4 ms | 3.9% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 2.1% |
| **pipeline** | 500 | 14.1 ms | 20.0 ms | 23.0 ms | 100% |

Pipeline p50 14.1 ms of end-to-end p50 3009.2 ms — the decomposition accounts for about 0% of the measured latency; the remaining 2995.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-8.8k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:55:19Z.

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
| 1 | adapter | 1000 | 5421.8 ms | 9767.2 ms | 10145.4 ms | 17.5 ms | 10244.2 ms | 0 | 0 | 1.2 ms |
| 1 | adapter | 500 | 2741.4 ms | 4842.6 ms | 5038.1 ms | 21.5 ms | 5090.2 ms | 0 | 0 | 0.5 ms |
| 10 | adapter | 500 | 3086.9 ms | 5700.1 ms | 5938.6 ms | 24.0 ms | 5997.5 ms | 0 | 0 | 0.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 1000 | 13.0 ms | 17.8 ms | 21.0 ms | 94.1% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.5 ms | 1.0 ms | 2.1 ms | 3.7% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 2.2% |
| **pipeline** | 1000 | 13.8 ms | 19.0 ms | 22.5 ms | 100% |

Pipeline p50 13.8 ms of end-to-end p50 5421.8 ms — the decomposition accounts for about 0% of the measured latency; the remaining 5407.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 12.8 ms | 18.0 ms | 19.2 ms | 94.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.5 ms | 0.9 ms | 1.5 ms | 3.7% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 2.2% |
| **pipeline** | 500 | 13.6 ms | 18.9 ms | 20.2 ms | 100% |

Pipeline p50 13.6 ms of end-to-end p50 2741.4 ms — the decomposition accounts for about 0% of the measured latency; the remaining 2727.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| reconstruct | 500 | 13.1 ms | 18.9 ms | 21.3 ms | 94.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.5 ms | 0.9 ms | 1.3 ms | 3.6% |
| store | 500 | 0.3 ms | 0.5 ms | 1.2 ms | 2.2% |
| **pipeline** | 500 | 14.0 ms | 19.8 ms | 22.4 ms | 100% |

Pipeline p50 14.0 ms of end-to-end p50 3086.9 ms — the decomposition accounts for about 0% of the measured latency; the remaining 3072.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

