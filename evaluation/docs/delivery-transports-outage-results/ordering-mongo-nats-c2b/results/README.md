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

Where a cell shows fewer **events** than **commits** on an MQTT run, BaSyx failed to send some publishes after their writes had committed: its MQTT client rejects a publish while its window of QoS 1 publishes in flight is full, and BaSyx only logs the failure. That is a second dual-write loss, at publish time rather than at the re-read. `Rejected` counts the failures BaSyx logged in the cell, and `Events` + `Rejected` = `Commits` when nothing else dropped a message. Each rejected publish either raises `Lost` by one (it carried a value nothing else carried) or lowers `Stale` by one (it was the duplicate), and which of the two is not recoverable — so the re-read loss in such a cell is bounded below by `Stale` and above by `Lost` rather than being a single number. Cells with `Events` = `Commits` are unaffected, as are all Kafka cells.

## mongo-nats-c2b (nats)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T04:27:36Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 1.1 ms | 2.5 ms | 4.4 ms | 0.5 ms | 7.7 ms | 0 | 0 | 3.6 ms |
| 1 | adapter | 500 | 1.1 ms | 2.4 ms | 2.8 ms | 0.0 ms | 6.5 ms | 0 | 0 | 3.7 ms |
| 2 | adapter | 500 | 1.6 ms | 2.7 ms | 3.2 ms | 0.5 ms | 3.4 ms | 0 | 0 | 4.2 ms |
| 5 | adapter | 500 | 2.7 ms | 4.8 ms | 5.4 ms | 0.5 ms | 6.9 ms | 0 | 0 | 6.3 ms |
| 10 | adapter | 500 | 73.1 ms | 96.3 ms | 98.0 ms | 1.6 ms | 99.4 ms | 0 | 0 | 7.9 ms |
| 20 | adapter | 500 | 157.0 ms | 198.2 ms | 205.1 ms | 4.2 ms | 206.2 ms | 0 | 0 | 13.4 ms |
| 50 | adapter | 500 | 170.8 ms | 213.5 ms | 217.7 ms | 3.7 ms | 218.8 ms | 0 | 0 | 24.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 2.0% |
| reconstruct | 1000 | 0.8 ms | 1.6 ms | 1.9 ms | 57.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 24.3% |
| store | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 16.2% |
| **pipeline** | 1000 | 1.4 ms | 2.3 ms | 2.7 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 2.0% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 1.9 ms | 57.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 24.2% |
| store | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 16.2% |
| **pipeline** | 500 | 1.4 ms | 2.4 ms | 2.7 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 2.0% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 1.9 ms | 56.1% |
| handoff | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 0.9% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 24.4% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 16.7% |
| **pipeline** | 500 | 1.5 ms | 2.5 ms | 2.7 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 93% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.7% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.4 ms | 57.0% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.7 ms | 2.4% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.0 ms | 22.4% |
| store | 500 | 0.2 ms | 0.5 ms | 0.7 ms | 16.5% |
| **pipeline** | 500 | 1.5 ms | 2.9 ms | 3.3 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 2.7 ms — the decomposition accounts for about 57% of the measured latency; the remaining 1.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.2 ms | 57.4% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.8 ms | 2.9% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.1 ms | 22.2% |
| store | 500 | 0.2 ms | 0.5 ms | 0.6 ms | 16.0% |
| **pipeline** | 500 | 1.5 ms | 2.9 ms | 3.3 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 73.1 ms — the decomposition accounts for about 2% of the measured latency; the remaining 71.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.6 ms | 59.9% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.9 ms | 2.5% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.3 ms | 21.0% |
| store | 500 | 0.2 ms | 0.5 ms | 0.7 ms | 15.2% |
| **pipeline** | 500 | 1.5 ms | 3.1 ms | 4.1 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 157.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 155.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 2.6 ms | 62.0% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.8 ms | 1.7% |
| publish | 500 | 0.2 ms | 0.7 ms | 1.5 ms | 20.4% |
| store | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 14.7% |
| **pipeline** | 500 | 1.1 ms | 2.9 ms | 4.9 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 170.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 169.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-nats-c2b (nats)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T04:29:55Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 1.1 ms | 2.4 ms | 4.8 ms | 0.0 ms | 6.5 ms | 0 | 0 | 4.2 ms |
| 1 | adapter | 500 | 1.1 ms | 2.4 ms | 4.0 ms | -6.3 ms | 7.2 ms | 1 | 0 | 3.8 ms |
| 2 | adapter | 500 | 1.1 ms | 2.7 ms | 4.0 ms | 0.0 ms | 7.0 ms | 0 | 0 | 4.4 ms |
| 5 | adapter | 500 | 2.6 ms | 4.4 ms | 5.3 ms | -3.1 ms | 6.4 ms | 3 | 0 | 6.3 ms |
| 10 | adapter | 500 | 72.6 ms | 110.4 ms | 111.5 ms | 0.5 ms | 113.1 ms | 0 | 0 | 7.8 ms |
| 20 | adapter | 500 | 192.5 ms | 262.5 ms | 279.5 ms | 1.4 ms | 281.5 ms | 0 | 0 | 14.1 ms |
| 50 | adapter | 500 | 173.0 ms | 282.1 ms | 294.3 ms | 1.1 ms | 298.9 ms | 0 | 0 | 61.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.9% |
| reconstruct | 1000 | 0.8 ms | 1.6 ms | 1.9 ms | 58.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 23.6% |
| store | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 15.9% |
| **pipeline** | 1000 | 1.3 ms | 2.3 ms | 2.5 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.9% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 2.0 ms | 58.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 23.4% |
| store | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 15.7% |
| **pipeline** | 500 | 1.3 ms | 2.4 ms | 2.7 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 2.0 ms | 57.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 0.6% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 23.4% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 16.5% |
| **pipeline** | 500 | 1.4 ms | 2.5 ms | 2.7 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.1 ms | 58.1% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.4 ms | 2.3% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.0 ms | 22.3% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 15.9% |
| **pipeline** | 500 | 1.5 ms | 2.8 ms | 3.2 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 2.6 ms — the decomposition accounts for about 56% of the measured latency; the remaining 1.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.0 ms | 58.8% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.6 ms | 2.3% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.1 ms | 22.1% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 15.5% |
| **pipeline** | 500 | 1.4 ms | 2.8 ms | 3.3 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 72.6 ms — the decomposition accounts for about 2% of the measured latency; the remaining 71.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 2.2 ms | 60.7% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.9 ms | 2.4% |
| publish | 500 | 0.3 ms | 0.6 ms | 1.2 ms | 20.5% |
| store | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 15.2% |
| **pipeline** | 500 | 1.3 ms | 2.7 ms | 3.7 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 192.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 191.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.7 ms | 1.5 ms | 2.3 ms | 63.3% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.7 ms | 1.5% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.2 ms | 19.6% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 14.5% |
| **pipeline** | 500 | 1.1 ms | 2.6 ms | 4.4 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 173.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 171.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-nats-c2b (nats)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T04:32:12Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 1.1 ms | 2.5 ms | 2.8 ms | 0.0 ms | 4.8 ms | 0 | 0 | 3.4 ms |
| 1 | adapter | 500 | 1.1 ms | 2.6 ms | 2.8 ms | 0.0 ms | 3.2 ms | 0 | 0 | 3.4 ms |
| 2 | adapter | 500 | 1.1 ms | 2.6 ms | 2.8 ms | 0.0 ms | 3.7 ms | 0 | 0 | 4.1 ms |
| 5 | adapter | 500 | 2.7 ms | 4.9 ms | 5.9 ms | -21.7 ms | 6.6 ms | 40 | 0 | 6.2 ms |
| 10 | adapter | 500 | 69.9 ms | 102.4 ms | 103.7 ms | -4.7 ms | 105.1 ms | 7 | 0 | 8.2 ms |
| 20 | adapter | 500 | 168.7 ms | 239.1 ms | 243.7 ms | 2.1 ms | 244.3 ms | 0 | 0 | 13.8 ms |
| 50 | adapter | 500 | 153.3 ms | 267.5 ms | 278.6 ms | 1.4 ms | 282.2 ms | 0 | 0 | 95.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 1000 | 0.7 ms | 1.6 ms | 1.9 ms | 58.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 23.4% |
| store | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 16.4% |
| **pipeline** | 1000 | 1.3 ms | 2.3 ms | 2.6 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 1.9 ms | 59.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 23.0% |
| store | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 16.1% |
| **pipeline** | 500 | 1.3 ms | 2.4 ms | 2.7 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.7% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 1.9 ms | 58.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.4% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 22.7% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 16.3% |
| **pipeline** | 500 | 1.3 ms | 2.4 ms | 2.7 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.6% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.1 ms | 58.4% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.5 ms | 2.0% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.0 ms | 22.1% |
| store | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 15.9% |
| **pipeline** | 500 | 1.4 ms | 2.8 ms | 3.2 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 2.7 ms — the decomposition accounts for about 53% of the measured latency; the remaining 1.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.1 ms | 59.7% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.7 ms | 2.3% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.1 ms | 21.4% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 15.4% |
| **pipeline** | 500 | 1.3 ms | 2.9 ms | 3.5 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 69.9 ms — the decomposition accounts for about 2% of the measured latency; the remaining 68.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 2.3 ms | 61.3% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.6 ms | 1.9% |
| publish | 500 | 0.2 ms | 0.6 ms | 0.9 ms | 20.7% |
| store | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 15.0% |
| **pipeline** | 500 | 1.2 ms | 2.7 ms | 3.6 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 168.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 167.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.7 ms | 1.5 ms | 2.0 ms | 63.0% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.8 ms | 1.6% |
| publish | 500 | 0.2 ms | 0.6 ms | 1.1 ms | 19.7% |
| store | 500 | 0.2 ms | 0.4 ms | 0.9 ms | 14.6% |
| **pipeline** | 500 | 1.1 ms | 2.5 ms | 3.7 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 153.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 152.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

