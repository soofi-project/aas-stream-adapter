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

## mongo-kafka-c2b-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:32:15Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0237% | 5/21115 | 294 | 294 | 0/206 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 2.9 ms | 6.5 ms | 9.3 ms | -14.4 ms | 14.6 ms | 2 | 0 | 5.8 ms |
| 1 | adapter | 1000 | 453.6 ms | 1443.2 ms | 1505.9 ms | 16.9 ms | 1517.7 ms | 0 | 0 | 5.8 ms |
| 1 | basyx | 500 | 2.4 ms | 4.0 ms | 6.4 ms | -1.2 ms | 8.9 ms | 3 | 0 | 5.7 ms |
| 1 | adapter | 500 | 913.0 ms | 1499.1 ms | 1504.9 ms | 24.1 ms | 1506.2 ms | 0 | 0 | 5.7 ms |
| 10 | basyx | 206 | -1538.7 ms | -121.7 ms | -34.2 ms | -1764.8 ms | -6.3 ms | 206 | 294 | 1426.3 ms |
| 10 | adapter | 500 | 3215.1 ms | 5867.4 ms | 6133.9 ms | 34.1 ms | 6199.9 ms | 0 | 0 | 1426.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.8 ms | 1.2 ms | 1.1% |
| reconstruct | 1000 | 19.4 ms | 22.4 ms | 24.7 ms | 82.9% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 2.7 ms | 5.0 ms | 6.2 ms | 13.1% |
| store | 1000 | 0.6 ms | 1.3 ms | 2.6 ms | 3.0% |
| **pipeline** | 1000 | 23.2 ms | 28.1 ms | 30.9 ms | 100% |

Pipeline p50 23.2 ms of end-to-end p50 453.6 ms — the decomposition accounts for about 5% of the measured latency; the remaining 430.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.6 ms | 1.1 ms | 0.9% |
| reconstruct | 500 | 18.9 ms | 21.8 ms | 23.9 ms | 84.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 2.5 ms | 4.5 ms | 5.3 ms | 12.4% |
| store | 500 | 0.5 ms | 1.0 ms | 2.0 ms | 2.6% |
| **pipeline** | 500 | 22.3 ms | 26.0 ms | 28.2 ms | 100% |

Pipeline p50 22.3 ms of end-to-end p50 913.0 ms — the decomposition accounts for about 2% of the measured latency; the remaining 890.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.6 ms | 1.2 ms | 0.8% |
| reconstruct | 500 | 18.3 ms | 26.6 ms | 30.8 ms | 84.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 2.4 ms | 4.9 ms | 6.6 ms | 12.2% |
| store | 500 | 0.5 ms | 0.9 ms | 1.3 ms | 2.4% |
| **pipeline** | 500 | 21.7 ms | 31.5 ms | 35.8 ms | 100% |

Pipeline p50 21.7 ms of end-to-end p50 3215.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3193.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:34:07Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0058% | 1/17391 | 313 | 313 | 0/187 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 2.1 ms | 3.7 ms | 6.8 ms | -1.8 ms | 11.5 ms | 5 | 0 | 5.9 ms |
| 1 | adapter | 1000 | 1907.4 ms | 3379.6 ms | 3437.2 ms | 23.9 ms | 3451.5 ms | 0 | 0 | 5.9 ms |
| 1 | basyx | 500 | 1.8 ms | 3.9 ms | 7.7 ms | -3.6 ms | 11.1 ms | 6 | 0 | 5.7 ms |
| 1 | adapter | 500 | 1046.0 ms | 1986.9 ms | 2056.3 ms | 21.1 ms | 2063.0 ms | 0 | 0 | 5.7 ms |
| 10 | basyx | 187 | -1780.9 ms | -293.5 ms | -2.9 ms | -2767.2 ms | 2.3 ms | 186 | 313 | 1726.5 ms |
| 10 | adapter | 500 | 3167.8 ms | 5972.2 ms | 6224.8 ms | 23.6 ms | 6292.0 ms | 0 | 0 | 1726.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.6 ms | 1.0 ms | 0.9% |
| reconstruct | 1000 | 18.7 ms | 21.8 ms | 24.2 ms | 84.9% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 2.3 ms | 4.5 ms | 5.8 ms | 12.2% |
| store | 1000 | 0.4 ms | 0.7 ms | 1.3 ms | 2.1% |
| **pipeline** | 1000 | 22.1 ms | 26.0 ms | 28.3 ms | 100% |

Pipeline p50 22.1 ms of end-to-end p50 1907.4 ms — the decomposition accounts for about 1% of the measured latency; the remaining 1885.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.6 ms | 1.0 ms | 0.9% |
| reconstruct | 500 | 18.8 ms | 21.7 ms | 25.7 ms | 84.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 2.3 ms | 4.4 ms | 5.5 ms | 12.2% |
| store | 500 | 0.4 ms | 0.7 ms | 1.5 ms | 2.0% |
| **pipeline** | 500 | 22.2 ms | 26.2 ms | 30.6 ms | 100% |

Pipeline p50 22.2 ms of end-to-end p50 1046.0 ms — the decomposition accounts for about 2% of the measured latency; the remaining 1023.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.9 ms | 0.8% |
| reconstruct | 500 | 18.3 ms | 24.1 ms | 27.2 ms | 85.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 2.2 ms | 4.6 ms | 6.0 ms | 11.8% |
| store | 500 | 0.4 ms | 0.7 ms | 1.3 ms | 2.1% |
| **pipeline** | 500 | 21.5 ms | 28.6 ms | 32.2 ms | 100% |

Pipeline p50 21.5 ms of end-to-end p50 3167.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3146.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:35:59Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0085% | 2/23653 | 282 | 282 | 0/218 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.7 ms | 3.1 ms | 4.4 ms | -3.2 ms | 8.4 ms | 8 | 0 | 5.7 ms |
| 1 | adapter | 1000 | 2168.1 ms | 3722.7 ms | 3816.2 ms | 25.8 ms | 3827.2 ms | 0 | 0 | 5.7 ms |
| 1 | basyx | 500 | 1.7 ms | 4.0 ms | 8.2 ms | -2.2 ms | 10.8 ms | 6 | 0 | 5.7 ms |
| 1 | adapter | 500 | 1125.4 ms | 1808.6 ms | 1840.9 ms | 22.9 ms | 1842.8 ms | 0 | 0 | 5.7 ms |
| 10 | basyx | 218 | -1820.7 ms | -307.0 ms | -101.6 ms | -2756.0 ms | 3.2 ms | 217 | 282 | 1682.1 ms |
| 10 | adapter | 500 | 3011.9 ms | 5654.9 ms | 5885.7 ms | 31.3 ms | 5945.8 ms | 0 | 0 | 1682.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.6 ms | 0.9 ms | 0.9% |
| reconstruct | 1000 | 18.5 ms | 21.1 ms | 23.0 ms | 85.2% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 2.3 ms | 4.3 ms | 5.0 ms | 11.9% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.3 ms | 2.0% |
| **pipeline** | 1000 | 21.8 ms | 25.1 ms | 27.3 ms | 100% |

Pipeline p50 21.8 ms of end-to-end p50 2168.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2146.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.6 ms | 1.1 ms | 0.9% |
| reconstruct | 500 | 18.8 ms | 21.2 ms | 22.5 ms | 85.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 2.2 ms | 4.4 ms | 5.2 ms | 11.9% |
| store | 500 | 0.4 ms | 0.7 ms | 1.3 ms | 2.0% |
| **pipeline** | 500 | 21.9 ms | 25.1 ms | 27.3 ms | 100% |

Pipeline p50 21.9 ms of end-to-end p50 1125.4 ms — the decomposition accounts for about 2% of the measured latency; the remaining 1103.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.6 ms | 1.0 ms | 0.9% |
| reconstruct | 500 | 17.6 ms | 24.5 ms | 27.5 ms | 84.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 2.2 ms | 4.8 ms | 6.0 ms | 12.0% |
| store | 500 | 0.4 ms | 0.8 ms | 1.3 ms | 2.2% |
| **pipeline** | 500 | 20.6 ms | 29.0 ms | 32.7 ms | 100% |

Pipeline p50 20.6 ms of end-to-end p50 3011.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2991.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:37:49Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0050% | 1/19900 | 300 | 300 | 0/200 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.7 ms | 3.2 ms | 5.4 ms | -10.2 ms | 8.0 ms | 9 | 0 | 5.8 ms |
| 1 | adapter | 1000 | 2276.4 ms | 3887.7 ms | 3964.3 ms | 21.5 ms | 3978.0 ms | 0 | 0 | 5.8 ms |
| 1 | basyx | 500 | 1.6 ms | 3.4 ms | 4.8 ms | -2.0 ms | 8.9 ms | 6 | 0 | 5.8 ms |
| 1 | adapter | 500 | 1178.5 ms | 2056.7 ms | 2145.8 ms | 22.0 ms | 2156.7 ms | 0 | 0 | 5.8 ms |
| 10 | basyx | 200 | -1627.6 ms | -354.4 ms | -81.3 ms | -2678.1 ms | -67.9 ms | 200 | 300 | 1533.1 ms |
| 10 | adapter | 500 | 3134.5 ms | 5763.6 ms | 6038.6 ms | 27.7 ms | 6110.1 ms | 0 | 0 | 1533.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.6 ms | 1.1 ms | 0.9% |
| reconstruct | 1000 | 18.6 ms | 21.3 ms | 23.1 ms | 84.9% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 2.2 ms | 4.5 ms | 5.8 ms | 12.1% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.7 ms | 2.1% |
| **pipeline** | 1000 | 21.9 ms | 25.5 ms | 27.1 ms | 100% |

Pipeline p50 21.9 ms of end-to-end p50 2276.4 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2254.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.9 ms | 0.9% |
| reconstruct | 500 | 18.7 ms | 21.4 ms | 22.8 ms | 85.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 2.2 ms | 4.4 ms | 5.2 ms | 12.0% |
| store | 500 | 0.4 ms | 0.7 ms | 1.8 ms | 2.0% |
| **pipeline** | 500 | 21.9 ms | 25.7 ms | 27.1 ms | 100% |

Pipeline p50 21.9 ms of end-to-end p50 1178.5 ms — the decomposition accounts for about 2% of the measured latency; the remaining 1156.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 1.0 ms | 0.9% |
| reconstruct | 500 | 17.7 ms | 23.7 ms | 27.0 ms | 85.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 2.1 ms | 4.2 ms | 5.8 ms | 11.6% |
| store | 500 | 0.4 ms | 0.7 ms | 2.2 ms | 2.2% |
| **pipeline** | 500 | 20.8 ms | 28.0 ms | 30.9 ms | 100% |

Pipeline p50 20.8 ms of end-to-end p50 3134.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3113.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:39:40Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0047% | 1/21321 | 293 | 293 | 0/207 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.6 ms | 3.1 ms | 5.7 ms | -5.7 ms | 11.4 ms | 10 | 0 | 5.8 ms |
| 1 | adapter | 1000 | 2360.8 ms | 4210.3 ms | 4312.9 ms | 41.7 ms | 4319.2 ms | 0 | 0 | 5.8 ms |
| 1 | basyx | 500 | 1.6 ms | 3.3 ms | 5.5 ms | -11.4 ms | 6.6 ms | 16 | 0 | 6.0 ms |
| 1 | adapter | 500 | 1253.5 ms | 2115.1 ms | 2151.8 ms | 25.4 ms | 2157.0 ms | 0 | 0 | 6.0 ms |
| 10 | basyx | 207 | -1774.6 ms | -329.7 ms | -118.0 ms | -2910.1 ms | -0.6 ms | 207 | 293 | 1755.8 ms |
| 10 | adapter | 500 | 3095.7 ms | 5668.3 ms | 5899.6 ms | 21.8 ms | 5954.1 ms | 0 | 0 | 1755.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.5 ms | 1.0 ms | 0.9% |
| reconstruct | 1000 | 18.5 ms | 21.3 ms | 22.8 ms | 85.1% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 2.2 ms | 4.4 ms | 5.4 ms | 11.9% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.9 ms | 2.1% |
| **pipeline** | 1000 | 21.7 ms | 25.6 ms | 27.7 ms | 100% |

Pipeline p50 21.7 ms of end-to-end p50 2360.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2339.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.7 ms | 1.2 ms | 1.0% |
| reconstruct | 500 | 18.6 ms | 21.0 ms | 22.3 ms | 85.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 2.2 ms | 4.3 ms | 6.3 ms | 11.9% |
| store | 500 | 0.4 ms | 0.8 ms | 2.0 ms | 2.1% |
| **pipeline** | 500 | 21.6 ms | 25.2 ms | 27.3 ms | 100% |

Pipeline p50 21.6 ms of end-to-end p50 1253.5 ms — the decomposition accounts for about 2% of the measured latency; the remaining 1231.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.6 ms | 1.0 ms | 0.9% |
| reconstruct | 500 | 17.5 ms | 23.8 ms | 26.5 ms | 85.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 2.1 ms | 4.1 ms | 5.3 ms | 11.7% |
| store | 500 | 0.4 ms | 0.7 ms | 1.5 ms | 2.1% |
| **pipeline** | 500 | 20.7 ms | 27.9 ms | 30.7 ms | 100% |

Pipeline p50 20.7 ms of end-to-end p50 3095.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3075.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

