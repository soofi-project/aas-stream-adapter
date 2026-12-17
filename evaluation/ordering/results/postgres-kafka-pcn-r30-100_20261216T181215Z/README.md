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

## postgres-kafka-pcn-r30-100 (kafka)

Probe element `Records.R.ManufacturerChangeID` on `urn:aas-stream-adapter:ordering:pcn:1797444735445155700-1:0:0`, 2026-12-16T18:12:15Z.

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

### Attribution

An `identity` arm delivers one value per event, and a repeated value is a duplicate. A `snapshot` arm's event may carry several records, so a value counts as delivered by the first event that carries it. `Redundant` events delivered no new value, `Coalesced` events more than one. `Carried over` values belong to an earlier cell, and `Foreign` events concern submodels outside the run (the stack's seed). Both are excluded from scoring. `Per-submodel inversions` compare the order within each submodel only. `Events` counts the events that carry a value of the run, so events without a value (the outbox's `submodel.updated.v1`) and foreign ones are not in it.

| N | Arm | Mode | Events | Deliveries | Redundant | Coalesced | Carried over | Foreign | Submodels | Per-submodel inversions |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | snapshot | 1000 | 1000 | 0 | 0 | 0 | 0 | 10 | 0/49500 |
| 1 | adapter | snapshot | 500 | 500 | 0 | 0 | 0 | 0 | 10 | 0/12250 |
| 10 | adapter | snapshot | 500 | 500 | 0 | 0 | 0 | 0 | 10 | 0/12250 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 7.5 ms | 13.8 ms | 15.6 ms | -28.8 ms | 56.3 ms | 2 | 0 | 3.3 ms |
| 1 | adapter | 500 | 7.2 ms | 12.9 ms | 15.7 ms | 0.5 ms | 26.1 ms | 0 | 0 | 3.1 ms |
| 10 | adapter | 500 | 6.5 ms | 10.6 ms | 12.8 ms | 0.0 ms | 15.3 ms | 0 | 0 | 3.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 1.5 ms | 2.0 ms | 3.0 ms | 20.5% |
| reconstruct | 1000 | 1.0 ms | 1.3 ms | 1.7 ms | 13.9% |
| outbox_commit | 1000 | 3.1 ms | 4.3 ms | 5.6 ms | 44.2% |
| drain | 1000 | 0.2 ms | 0.3 ms | 0.5 ms | 3.2% |
| publish | 1000 | 0.8 ms | 1.1 ms | 1.2 ms | 10.6% |
| store | 1000 | 0.5 ms | 0.8 ms | 1.1 ms | 7.5% |
| **pipeline** | 1000 | 7.2 ms | 9.0 ms | 11.1 ms | 100% |

Pipeline p50 7.2 ms of end-to-end p50 7.5 ms — the decomposition accounts for about 96% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.5 ms | 2.0 ms | 2.7 ms | 22.2% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.6 ms | 14.8% |
| outbox_commit | 500 | 2.9 ms | 4.4 ms | 5.9 ms | 42.3% |
| drain | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 3.5% |
| publish | 500 | 0.7 ms | 0.9 ms | 0.9 ms | 10.1% |
| store | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 7.1% |
| **pipeline** | 500 | 6.9 ms | 9.0 ms | 10.8 ms | 100% |

Pipeline p50 6.9 ms of end-to-end p50 7.2 ms — the decomposition accounts for about 95% of the measured latency; the remaining 0.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.2 ms | 1.5 ms | 2.0 ms | 19.2% |
| reconstruct | 500 | 0.9 ms | 1.2 ms | 1.7 ms | 14.7% |
| outbox_commit | 500 | 3.0 ms | 5.1 ms | 7.1 ms | 49.0% |
| drain | 500 | 0.2 ms | 0.3 ms | 0.3 ms | 3.4% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 7.8% |
| store | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 5.9% |
| **pipeline** | 500 | 6.3 ms | 8.9 ms | 10.9 ms | 100% |

Pipeline p50 6.3 ms of end-to-end p50 6.5 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-pcn-r30-100 (kafka)

Probe element `Records.R.ManufacturerChangeID` on `urn:aas-stream-adapter:ordering:pcn:1797445310239436800-1:0:0`, 2026-12-16T18:21:50Z.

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

### Attribution

An `identity` arm delivers one value per event, and a repeated value is a duplicate. A `snapshot` arm's event may carry several records, so a value counts as delivered by the first event that carries it. `Redundant` events delivered no new value, `Coalesced` events more than one. `Carried over` values belong to an earlier cell, and `Foreign` events concern submodels outside the run (the stack's seed). Both are excluded from scoring. `Per-submodel inversions` compare the order within each submodel only. `Events` counts the events that carry a value of the run, so events without a value (the outbox's `submodel.updated.v1`) and foreign ones are not in it.

| N | Arm | Mode | Events | Deliveries | Redundant | Coalesced | Carried over | Foreign | Submodels | Per-submodel inversions |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | snapshot | 1000 | 1000 | 0 | 0 | 0 | 0 | 10 | 0/49500 |
| 1 | adapter | snapshot | 500 | 500 | 0 | 0 | 0 | 0 | 10 | 0/12250 |
| 10 | adapter | snapshot | 500 | 500 | 0 | 0 | 0 | 0 | 10 | 0/12250 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 6.4 ms | 11.3 ms | 12.5 ms | -8.1 ms | 24.4 ms | 1 | 0 | 2.1 ms |
| 1 | adapter | 500 | 6.4 ms | 11.0 ms | 12.9 ms | 0.5 ms | 24.9 ms | 0 | 0 | 2.1 ms |
| 10 | adapter | 500 | 5.1 ms | 8.6 ms | 10.6 ms | 0.5 ms | 16.1 ms | 0 | 0 | 1.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 1.5 ms | 1.9 ms | 2.3 ms | 23.9% |
| reconstruct | 1000 | 1.0 ms | 1.4 ms | 1.8 ms | 17.2% |
| outbox_commit | 1000 | 1.9 ms | 3.0 ms | 4.2 ms | 33.4% |
| drain | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 3.8% |
| publish | 1000 | 0.8 ms | 1.1 ms | 1.3 ms | 12.8% |
| store | 1000 | 0.5 ms | 0.8 ms | 1.1 ms | 9.0% |
| **pipeline** | 1000 | 6.1 ms | 7.6 ms | 9.2 ms | 100% |

Pipeline p50 6.1 ms of end-to-end p50 6.4 ms — the decomposition accounts for about 96% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.5 ms | 2.2 ms | 3.3 ms | 25.2% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.5 ms | 16.7% |
| outbox_commit | 500 | 1.9 ms | 3.0 ms | 6.3 ms | 34.1% |
| drain | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 3.9% |
| publish | 500 | 0.7 ms | 0.9 ms | 1.1 ms | 12.1% |
| store | 500 | 0.5 ms | 0.6 ms | 0.9 ms | 8.0% |
| **pipeline** | 500 | 6.0 ms | 7.9 ms | 10.0 ms | 100% |

Pipeline p50 6.0 ms of end-to-end p50 6.4 ms — the decomposition accounts for about 95% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.2 ms | 1.5 ms | 1.9 ms | 22.9% |
| reconstruct | 500 | 0.9 ms | 1.2 ms | 1.6 ms | 17.8% |
| outbox_commit | 500 | 1.8 ms | 2.8 ms | 3.1 ms | 37.7% |
| drain | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 4.3% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 9.8% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 7.5% |
| **pipeline** | 500 | 5.1 ms | 6.4 ms | 7.0 ms | 100% |

Pipeline p50 5.1 ms of end-to-end p50 5.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-pcn-r30-100 (kafka)

Probe element `Records.R.ManufacturerChangeID` on `urn:aas-stream-adapter:ordering:pcn:1797445871088030700-1:0:0`, 2026-12-16T18:31:11Z.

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

### Attribution

An `identity` arm delivers one value per event, and a repeated value is a duplicate. A `snapshot` arm's event may carry several records, so a value counts as delivered by the first event that carries it. `Redundant` events delivered no new value, `Coalesced` events more than one. `Carried over` values belong to an earlier cell, and `Foreign` events concern submodels outside the run (the stack's seed). Both are excluded from scoring. `Per-submodel inversions` compare the order within each submodel only. `Events` counts the events that carry a value of the run, so events without a value (the outbox's `submodel.updated.v1`) and foreign ones are not in it.

| N | Arm | Mode | Events | Deliveries | Redundant | Coalesced | Carried over | Foreign | Submodels | Per-submodel inversions |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | snapshot | 1000 | 1000 | 0 | 0 | 0 | 0 | 10 | 0/49500 |
| 1 | adapter | snapshot | 500 | 500 | 0 | 0 | 0 | 0 | 10 | 0/12250 |
| 10 | adapter | snapshot | 500 | 500 | 0 | 0 | 0 | 0 | 10 | 0/12250 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 6.5 ms | 11.8 ms | 12.9 ms | 0.5 ms | 20.9 ms | 0 | 0 | 2.3 ms |
| 1 | adapter | 500 | 6.0 ms | 10.8 ms | 12.0 ms | 0.0 ms | 14.3 ms | 0 | 0 | 2.3 ms |
| 10 | adapter | 500 | 5.3 ms | 8.9 ms | 10.6 ms | 0.5 ms | 11.9 ms | 0 | 0 | 2.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 1.4 ms | 2.0 ms | 2.6 ms | 23.7% |
| reconstruct | 1000 | 1.0 ms | 1.4 ms | 1.7 ms | 16.4% |
| outbox_commit | 1000 | 1.9 ms | 3.0 ms | 3.9 ms | 34.3% |
| drain | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 3.8% |
| publish | 1000 | 0.8 ms | 1.1 ms | 1.3 ms | 13.0% |
| store | 1000 | 0.5 ms | 0.8 ms | 1.1 ms | 8.8% |
| **pipeline** | 1000 | 6.0 ms | 7.6 ms | 9.1 ms | 100% |

Pipeline p50 6.0 ms of end-to-end p50 6.5 ms — the decomposition accounts for about 93% of the measured latency; the remaining 0.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.4 ms | 1.7 ms | 2.1 ms | 23.9% |
| reconstruct | 500 | 0.9 ms | 1.2 ms | 1.5 ms | 16.3% |
| outbox_commit | 500 | 2.0 ms | 3.0 ms | 3.5 ms | 36.7% |
| drain | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 3.9% |
| publish | 500 | 0.7 ms | 0.8 ms | 0.9 ms | 11.2% |
| store | 500 | 0.5 ms | 0.6 ms | 0.9 ms | 8.1% |
| **pipeline** | 500 | 5.8 ms | 7.1 ms | 7.7 ms | 100% |

Pipeline p50 5.8 ms of end-to-end p50 6.0 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.2 ms | 1.7 ms | 2.1 ms | 23.5% |
| reconstruct | 500 | 0.9 ms | 1.2 ms | 1.5 ms | 17.6% |
| outbox_commit | 500 | 1.9 ms | 2.9 ms | 3.3 ms | 37.8% |
| drain | 500 | 0.2 ms | 0.3 ms | 0.3 ms | 4.2% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 9.4% |
| store | 500 | 0.4 ms | 0.5 ms | 0.8 ms | 7.4% |
| **pipeline** | 500 | 5.3 ms | 6.6 ms | 7.1 ms | 100% |

Pipeline p50 5.3 ms of end-to-end p50 5.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-pcn-r30-100 (kafka)

Probe element `Records.R.ManufacturerChangeID` on `urn:aas-stream-adapter:ordering:pcn:1797446431510427900-1:0:0`, 2026-12-16T18:40:31Z.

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

### Attribution

An `identity` arm delivers one value per event, and a repeated value is a duplicate. A `snapshot` arm's event may carry several records, so a value counts as delivered by the first event that carries it. `Redundant` events delivered no new value, `Coalesced` events more than one. `Carried over` values belong to an earlier cell, and `Foreign` events concern submodels outside the run (the stack's seed). Both are excluded from scoring. `Per-submodel inversions` compare the order within each submodel only. `Events` counts the events that carry a value of the run, so events without a value (the outbox's `submodel.updated.v1`) and foreign ones are not in it.

| N | Arm | Mode | Events | Deliveries | Redundant | Coalesced | Carried over | Foreign | Submodels | Per-submodel inversions |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | snapshot | 1000 | 1000 | 0 | 0 | 0 | 0 | 10 | 0/49500 |
| 1 | adapter | snapshot | 500 | 500 | 0 | 0 | 0 | 0 | 10 | 0/12250 |
| 10 | adapter | snapshot | 500 | 500 | 0 | 0 | 0 | 0 | 10 | 0/12250 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 6.4 ms | 11.6 ms | 12.9 ms | 0.0 ms | 31.8 ms | 0 | 0 | 2.3 ms |
| 1 | adapter | 500 | 6.0 ms | 10.7 ms | 11.5 ms | 0.5 ms | 12.0 ms | 0 | 0 | 2.2 ms |
| 10 | adapter | 500 | 5.3 ms | 9.2 ms | 10.2 ms | 0.3 ms | 11.3 ms | 0 | 0 | 1.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 1.4 ms | 1.8 ms | 2.2 ms | 23.1% |
| reconstruct | 1000 | 1.0 ms | 1.3 ms | 1.8 ms | 16.4% |
| outbox_commit | 1000 | 2.0 ms | 3.1 ms | 3.3 ms | 34.9% |
| drain | 1000 | 0.2 ms | 0.3 ms | 0.5 ms | 3.8% |
| publish | 1000 | 0.8 ms | 1.1 ms | 1.3 ms | 12.8% |
| store | 1000 | 0.5 ms | 0.8 ms | 1.2 ms | 9.0% |
| **pipeline** | 1000 | 6.1 ms | 7.5 ms | 8.5 ms | 100% |

Pipeline p50 6.1 ms of end-to-end p50 6.4 ms — the decomposition accounts for about 95% of the measured latency; the remaining 0.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.4 ms | 1.9 ms | 2.3 ms | 24.3% |
| reconstruct | 500 | 1.0 ms | 1.2 ms | 1.6 ms | 16.7% |
| outbox_commit | 500 | 2.0 ms | 3.0 ms | 3.3 ms | 35.5% |
| drain | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 3.9% |
| publish | 500 | 0.7 ms | 0.8 ms | 0.9 ms | 11.4% |
| store | 500 | 0.5 ms | 0.6 ms | 1.0 ms | 8.3% |
| **pipeline** | 500 | 5.8 ms | 7.2 ms | 8.2 ms | 100% |

Pipeline p50 5.8 ms of end-to-end p50 6.0 ms — the decomposition accounts for about 96% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.2 ms | 1.6 ms | 1.9 ms | 23.7% |
| reconstruct | 500 | 0.9 ms | 1.2 ms | 1.7 ms | 17.7% |
| outbox_commit | 500 | 1.8 ms | 2.8 ms | 3.5 ms | 37.3% |
| drain | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 4.2% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 9.7% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 7.3% |
| **pipeline** | 500 | 5.3 ms | 6.6 ms | 7.4 ms | 100% |

Pipeline p50 5.3 ms of end-to-end p50 5.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-pcn-r30-100 (kafka)

Probe element `Records.R.ManufacturerChangeID` on `urn:aas-stream-adapter:ordering:pcn:1797446994045741800-1:0:0`, 2026-12-16T18:49:54Z.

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

### Attribution

An `identity` arm delivers one value per event, and a repeated value is a duplicate. A `snapshot` arm's event may carry several records, so a value counts as delivered by the first event that carries it. `Redundant` events delivered no new value, `Coalesced` events more than one. `Carried over` values belong to an earlier cell, and `Foreign` events concern submodels outside the run (the stack's seed). Both are excluded from scoring. `Per-submodel inversions` compare the order within each submodel only. `Events` counts the events that carry a value of the run, so events without a value (the outbox's `submodel.updated.v1`) and foreign ones are not in it.

| N | Arm | Mode | Events | Deliveries | Redundant | Coalesced | Carried over | Foreign | Submodels | Per-submodel inversions |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | snapshot | 1000 | 1000 | 0 | 0 | 0 | 0 | 10 | 0/49500 |
| 1 | adapter | snapshot | 500 | 500 | 0 | 0 | 0 | 0 | 10 | 0/12250 |
| 10 | adapter | snapshot | 500 | 500 | 0 | 0 | 0 | 0 | 10 | 0/12250 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 6.3 ms | 11.3 ms | 12.9 ms | -21.2 ms | 14.9 ms | 2 | 0 | 2.3 ms |
| 1 | adapter | 500 | 6.0 ms | 10.8 ms | 11.8 ms | 0.5 ms | 12.5 ms | 0 | 0 | 2.3 ms |
| 10 | adapter | 500 | 5.1 ms | 8.6 ms | 9.9 ms | 0.5 ms | 11.6 ms | 0 | 0 | 2.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 1.4 ms | 1.8 ms | 2.1 ms | 22.6% |
| reconstruct | 1000 | 1.0 ms | 1.2 ms | 1.6 ms | 16.5% |
| outbox_commit | 1000 | 2.0 ms | 3.0 ms | 3.4 ms | 35.5% |
| drain | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 3.8% |
| publish | 1000 | 0.8 ms | 1.1 ms | 1.3 ms | 12.8% |
| store | 1000 | 0.5 ms | 0.8 ms | 1.1 ms | 8.9% |
| **pipeline** | 1000 | 6.0 ms | 7.4 ms | 8.6 ms | 100% |

Pipeline p50 6.0 ms of end-to-end p50 6.3 ms — the decomposition accounts for about 95% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.2 ms | 1.6 ms | 1.9 ms | 21.8% |
| reconstruct | 500 | 0.9 ms | 1.3 ms | 1.6 ms | 16.8% |
| outbox_commit | 500 | 2.0 ms | 3.1 ms | 3.5 ms | 37.5% |
| drain | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 4.0% |
| publish | 500 | 0.7 ms | 0.9 ms | 1.0 ms | 11.6% |
| store | 500 | 0.5 ms | 0.6 ms | 0.7 ms | 8.3% |
| **pipeline** | 500 | 5.7 ms | 7.1 ms | 7.7 ms | 100% |

Pipeline p50 5.7 ms of end-to-end p50 6.0 ms — the decomposition accounts for about 95% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.2 ms | 1.4 ms | 1.5 ms | 22.7% |
| reconstruct | 500 | 0.9 ms | 1.1 ms | 1.6 ms | 17.9% |
| outbox_commit | 500 | 1.8 ms | 2.9 ms | 3.9 ms | 37.9% |
| drain | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 4.3% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 9.8% |
| store | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 7.5% |
| **pipeline** | 500 | 5.1 ms | 6.6 ms | 7.8 ms | 100% |

Pipeline p50 5.1 ms of end-to-end p50 5.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

