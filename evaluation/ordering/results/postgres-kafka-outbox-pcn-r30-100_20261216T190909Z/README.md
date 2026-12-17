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

## postgres-kafka-outbox-pcn-r30-100 (kafka)

Probe element `Records.R.ManufacturerChangeID` on `urn:aas-stream-adapter:ordering:pcn:1797447566085814300-1:0:0`, 2026-12-16T18:59:26Z.

### Sanity gate (concurrency 1)

Passed: every arm met its gate criterion without concurrency.

The `basyx-outbox` arm is gated on loss, staleness, unexpected values and the order within each submodel. Its global inversions are information only: BaSyx Go's outbox orders per submodel, not across submodels.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | basyx-outbox | `basyx-outbox-events` | 1000 | 1000 | 0.2354% | 1176/499500 | 0 | 0 | 0/0 | 1000 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | basyx-outbox | `basyx-outbox-events` | 500 | 500 | 0.5042% | 629/124750 | 0 | 0 | 0/0 | 500 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx-outbox | `basyx-outbox-events` | 500 | 500 | 0.1756% | 219/124750 | 0 | 0 | 0/0 | 500 | 0 |

### Attribution

An `identity` arm delivers one value per event, and a repeated value is a duplicate. A `snapshot` arm's event may carry several records, so a value counts as delivered by the first event that carries it. `Redundant` events delivered no new value, `Coalesced` events more than one. `Carried over` values belong to an earlier cell, and `Foreign` events concern submodels outside the run (the stack's seed). Both are excluded from scoring. `Per-submodel inversions` compare the order within each submodel only. `Events` counts the events that carry a value of the run, so events without a value (the outbox's `submodel.updated.v1`) and foreign ones are not in it.

| N | Arm | Mode | Events | Deliveries | Redundant | Coalesced | Carried over | Foreign | Submodels | Per-submodel inversions |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | snapshot | 1000 | 1000 | 0 | 0 | 0 | 0 | 10 | 0/49500 |
| 1 | basyx-outbox | identity | 1000 | 1000 | 0 | 0 | 0 | 0 | 10 | 0/49500 |
| 1 | adapter | snapshot | 500 | 500 | 0 | 0 | 0 | 0 | 10 | 0/12250 |
| 1 | basyx-outbox | identity | 500 | 500 | 0 | 0 | 0 | 0 | 10 | 0/12250 |
| 10 | adapter | snapshot | 500 | 500 | 0 | 0 | 0 | 0 | 10 | 0/12250 |
| 10 | basyx-outbox | identity | 500 | 500 | 0 | 0 | 0 | 0 | 10 | 0/12250 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 7.4 ms | 15.0 ms | 18.7 ms | -0.5 ms | 78.9 ms | 1 | 0 | 3.3 ms |
| 1 | basyx-outbox | 1000 | 128.8 ms | 253.7 ms | 268.2 ms | -16.7 ms | 341.0 ms | 1 | 0 | 3.3 ms |
| 1 | adapter | 500 | 7.1 ms | 14.1 ms | 17.7 ms | 0.0 ms | 19.4 ms | 0 | 0 | 3.4 ms |
| 1 | basyx-outbox | 500 | 128.7 ms | 256.7 ms | 567.0 ms | 5.0 ms | 790.4 ms | 0 | 0 | 3.4 ms |
| 10 | adapter | 500 | 16.8 ms | 23.9 ms | 27.7 ms | 3.7 ms | 35.8 ms | 0 | 0 | 7.3 ms |
| 10 | basyx-outbox | 500 | 33.1 ms | 134.8 ms | 164.8 ms | 4.9 ms | 216.7 ms | 0 | 0 | 7.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 1.3 ms | 1.9 ms | 3.0 ms | 19.1% |
| reconstruct | 1000 | 1.0 ms | 1.4 ms | 1.8 ms | 14.4% |
| outbox_commit | 1000 | 3.1 ms | 5.2 ms | 6.2 ms | 46.1% |
| drain | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 3.4% |
| publish | 1000 | 0.7 ms | 1.1 ms | 1.3 ms | 10.1% |
| store | 1000 | 0.5 ms | 0.8 ms | 1.1 ms | 6.9% |
| **pipeline** | 1000 | 7.1 ms | 9.6 ms | 10.7 ms | 100% |

Pipeline p50 7.1 ms of end-to-end p50 7.4 ms — the decomposition accounts for about 96% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.2 ms | 1.6 ms | 2.0 ms | 18.3% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.7 ms | 14.2% |
| outbox_commit | 500 | 3.1 ms | 6.0 ms | 7.4 ms | 49.6% |
| drain | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 3.4% |
| publish | 500 | 0.6 ms | 0.7 ms | 0.9 ms | 8.3% |
| store | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 6.1% |
| **pipeline** | 500 | 6.8 ms | 9.6 ms | 11.2 ms | 100% |

Pipeline p50 6.8 ms of end-to-end p50 7.1 ms — the decomposition accounts for about 96% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.4 ms | 1.7 ms | 1.8 ms | 13.8% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.6 ms | 10.3% |
| outbox_commit | 500 | 8.1 ms | 11.1 ms | 13.8 ms | 65.9% |
| drain | 500 | 0.3 ms | 0.4 ms | 0.4 ms | 2.9% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.9 ms | 4.1% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 3.1% |
| **pipeline** | 500 | 11.6 ms | 14.8 ms | 17.4 ms | 100% |

Pipeline p50 11.6 ms of end-to-end p50 16.8 ms — the decomposition accounts for about 69% of the measured latency; the remaining 5.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-outbox-pcn-r30-100 (kafka)

Probe element `Records.R.ManufacturerChangeID` on `urn:aas-stream-adapter:ordering:pcn:1797448148954962400-1:0:0`, 2026-12-16T19:09:09Z.

### Sanity gate (concurrency 1)

Passed: every arm met its gate criterion without concurrency.

The `basyx-outbox` arm is gated on loss, staleness, unexpected values and the order within each submodel. Its global inversions are information only: BaSyx Go's outbox orders per submodel, not across submodels.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | basyx-outbox | `basyx-outbox-events` | 1000 | 1000 | 0.2476% | 1237/499500 | 0 | 0 | 0/0 | 1000 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | basyx-outbox | `basyx-outbox-events` | 500 | 500 | 0.5234% | 653/124750 | 0 | 0 | 0/0 | 500 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx-outbox | `basyx-outbox-events` | 500 | 500 | 0.8457% | 1055/124750 | 0 | 0 | 0/0 | 500 | 0 |

### Attribution

An `identity` arm delivers one value per event, and a repeated value is a duplicate. A `snapshot` arm's event may carry several records, so a value counts as delivered by the first event that carries it. `Redundant` events delivered no new value, `Coalesced` events more than one. `Carried over` values belong to an earlier cell, and `Foreign` events concern submodels outside the run (the stack's seed). Both are excluded from scoring. `Per-submodel inversions` compare the order within each submodel only. `Events` counts the events that carry a value of the run, so events without a value (the outbox's `submodel.updated.v1`) and foreign ones are not in it.

| N | Arm | Mode | Events | Deliveries | Redundant | Coalesced | Carried over | Foreign | Submodels | Per-submodel inversions |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | snapshot | 1000 | 1000 | 0 | 0 | 0 | 0 | 10 | 0/49500 |
| 1 | basyx-outbox | identity | 1000 | 1000 | 0 | 0 | 0 | 0 | 10 | 0/49500 |
| 1 | adapter | snapshot | 500 | 500 | 0 | 0 | 0 | 0 | 10 | 0/12250 |
| 1 | basyx-outbox | identity | 500 | 500 | 0 | 0 | 0 | 0 | 10 | 0/12250 |
| 10 | adapter | snapshot | 500 | 500 | 0 | 0 | 0 | 0 | 10 | 0/12250 |
| 10 | basyx-outbox | identity | 500 | 500 | 0 | 0 | 0 | 0 | 10 | 0/12250 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 6.2 ms | 14.1 ms | 17.2 ms | 0.0 ms | 22.2 ms | 0 | 0 | 2.3 ms |
| 1 | basyx-outbox | 1000 | 129.1 ms | 252.2 ms | 262.6 ms | 0.7 ms | 367.1 ms | 0 | 0 | 2.3 ms |
| 1 | adapter | 500 | 6.2 ms | 14.4 ms | 16.2 ms | 0.0 ms | 16.9 ms | 0 | 0 | 2.2 ms |
| 1 | basyx-outbox | 500 | 128.6 ms | 254.1 ms | 261.8 ms | 4.1 ms | 264.3 ms | 0 | 0 | 2.2 ms |
| 10 | adapter | 500 | 6.3 ms | 10.6 ms | 38.5 ms | 0.5 ms | 43.9 ms | 0 | 0 | 2.2 ms |
| 10 | basyx-outbox | 500 | 126.0 ms | 258.0 ms | 307.5 ms | 3.2 ms | 378.9 ms | 0 | 0 | 2.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 1.4 ms | 2.2 ms | 2.9 ms | 23.8% |
| reconstruct | 1000 | 1.0 ms | 1.3 ms | 1.6 ms | 17.0% |
| outbox_commit | 1000 | 2.0 ms | 3.1 ms | 3.7 ms | 35.4% |
| drain | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 4.0% |
| publish | 1000 | 0.7 ms | 1.0 ms | 1.3 ms | 11.8% |
| store | 1000 | 0.5 ms | 0.7 ms | 0.9 ms | 8.0% |
| **pipeline** | 1000 | 5.9 ms | 7.6 ms | 8.6 ms | 100% |

Pipeline p50 5.9 ms of end-to-end p50 6.2 ms — the decomposition accounts for about 95% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.4 ms | 2.0 ms | 2.7 ms | 24.7% |
| reconstruct | 500 | 1.0 ms | 1.2 ms | 1.5 ms | 17.0% |
| outbox_commit | 500 | 2.0 ms | 3.1 ms | 3.9 ms | 37.0% |
| drain | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 4.0% |
| publish | 500 | 0.6 ms | 0.7 ms | 0.9 ms | 10.0% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 7.2% |
| **pipeline** | 500 | 5.8 ms | 7.4 ms | 8.4 ms | 100% |

Pipeline p50 5.8 ms of end-to-end p50 6.2 ms — the decomposition accounts for about 94% of the measured latency; the remaining 0.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.4 ms | 1.7 ms | 2.0 ms | 23.7% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.7 ms | 18.4% |
| outbox_commit | 500 | 1.9 ms | 3.9 ms | 19.1 ms | 40.0% |
| drain | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 4.1% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 7.9% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 5.9% |
| **pipeline** | 500 | 5.6 ms | 8.0 ms | 22.2 ms | 100% |

Pipeline p50 5.6 ms of end-to-end p50 6.3 ms — the decomposition accounts for about 89% of the measured latency; the remaining 0.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-outbox-pcn-r30-100 (kafka)

Probe element `Records.R.ManufacturerChangeID` on `urn:aas-stream-adapter:ordering:pcn:1797448717880559400-1:0:0`, 2026-12-16T19:18:38Z.

### Sanity gate (concurrency 1)

Passed: every arm met its gate criterion without concurrency.

The `basyx-outbox` arm is gated on loss, staleness, unexpected values and the order within each submodel. Its global inversions are information only: BaSyx Go's outbox orders per submodel, not across submodels.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | basyx-outbox | `basyx-outbox-events` | 1000 | 1000 | 0.2360% | 1179/499500 | 0 | 0 | 0/0 | 1000 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | basyx-outbox | `basyx-outbox-events` | 500 | 500 | 0.4425% | 552/124750 | 0 | 0 | 0/0 | 500 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx-outbox | `basyx-outbox-events` | 500 | 500 | 0.7703% | 961/124750 | 0 | 0 | 0/0 | 500 | 0 |

### Attribution

An `identity` arm delivers one value per event, and a repeated value is a duplicate. A `snapshot` arm's event may carry several records, so a value counts as delivered by the first event that carries it. `Redundant` events delivered no new value, `Coalesced` events more than one. `Carried over` values belong to an earlier cell, and `Foreign` events concern submodels outside the run (the stack's seed). Both are excluded from scoring. `Per-submodel inversions` compare the order within each submodel only. `Events` counts the events that carry a value of the run, so events without a value (the outbox's `submodel.updated.v1`) and foreign ones are not in it.

| N | Arm | Mode | Events | Deliveries | Redundant | Coalesced | Carried over | Foreign | Submodels | Per-submodel inversions |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | snapshot | 1000 | 1000 | 0 | 0 | 0 | 0 | 10 | 0/49500 |
| 1 | basyx-outbox | identity | 1000 | 1000 | 0 | 0 | 0 | 0 | 10 | 0/49500 |
| 1 | adapter | snapshot | 500 | 500 | 0 | 0 | 0 | 0 | 10 | 0/12250 |
| 1 | basyx-outbox | identity | 500 | 500 | 0 | 0 | 0 | 0 | 10 | 0/12250 |
| 10 | adapter | snapshot | 500 | 500 | 0 | 0 | 0 | 0 | 10 | 0/12250 |
| 10 | basyx-outbox | identity | 500 | 500 | 0 | 0 | 0 | 0 | 10 | 0/12250 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 6.1 ms | 14.0 ms | 17.0 ms | 0.0 ms | 20.4 ms | 0 | 0 | 2.2 ms |
| 1 | basyx-outbox | 1000 | 128.8 ms | 252.2 ms | 260.9 ms | -5.9 ms | 266.2 ms | 1 | 0 | 2.2 ms |
| 1 | adapter | 500 | 6.3 ms | 14.4 ms | 16.0 ms | 0.5 ms | 21.2 ms | 0 | 0 | 2.8 ms |
| 1 | basyx-outbox | 500 | 125.4 ms | 251.0 ms | 259.3 ms | 4.0 ms | 269.9 ms | 0 | 0 | 2.8 ms |
| 10 | adapter | 500 | 5.8 ms | 9.7 ms | 11.0 ms | 0.5 ms | 17.9 ms | 0 | 0 | 2.1 ms |
| 10 | basyx-outbox | 500 | 121.4 ms | 244.4 ms | 266.3 ms | 3.4 ms | 277.9 ms | 0 | 0 | 2.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 1.4 ms | 2.1 ms | 3.2 ms | 24.6% |
| reconstruct | 1000 | 1.0 ms | 1.3 ms | 1.7 ms | 17.2% |
| outbox_commit | 1000 | 1.9 ms | 3.0 ms | 3.7 ms | 34.3% |
| drain | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 3.9% |
| publish | 1000 | 0.7 ms | 1.0 ms | 1.1 ms | 11.7% |
| store | 1000 | 0.5 ms | 0.7 ms | 0.9 ms | 8.2% |
| **pipeline** | 1000 | 5.9 ms | 7.6 ms | 9.6 ms | 100% |

Pipeline p50 5.9 ms of end-to-end p50 6.1 ms — the decomposition accounts for about 96% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.5 ms | 2.2 ms | 2.9 ms | 24.0% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.7 ms | 16.2% |
| outbox_commit | 500 | 2.6 ms | 4.0 ms | 7.1 ms | 40.2% |
| drain | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 3.7% |
| publish | 500 | 0.6 ms | 0.7 ms | 0.8 ms | 9.2% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 6.6% |
| **pipeline** | 500 | 6.2 ms | 8.5 ms | 11.4 ms | 100% |

Pipeline p50 6.2 ms of end-to-end p50 6.3 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.4 ms | 1.7 ms | 2.0 ms | 24.7% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.8 ms | 19.0% |
| outbox_commit | 500 | 1.9 ms | 3.5 ms | 4.4 ms | 38.1% |
| drain | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 4.2% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 8.1% |
| store | 500 | 0.3 ms | 0.5 ms | 0.5 ms | 6.0% |
| **pipeline** | 500 | 5.5 ms | 7.4 ms | 8.6 ms | 100% |

Pipeline p50 5.5 ms of end-to-end p50 5.8 ms — the decomposition accounts for about 93% of the measured latency; the remaining 0.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-outbox-pcn-r30-100 (kafka)

Probe element `Records.R.ManufacturerChangeID` on `urn:aas-stream-adapter:ordering:pcn:1797449280821585800-1:0:0`, 2026-12-16T19:28:01Z.

### Sanity gate (concurrency 1)

Passed: every arm met its gate criterion without concurrency.

The `basyx-outbox` arm is gated on loss, staleness, unexpected values and the order within each submodel. Its global inversions are information only: BaSyx Go's outbox orders per submodel, not across submodels.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | basyx-outbox | `basyx-outbox-events` | 1000 | 1000 | 0.2394% | 1196/499500 | 0 | 0 | 0/0 | 1000 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | basyx-outbox | `basyx-outbox-events` | 500 | 500 | 0.4810% | 600/124750 | 0 | 0 | 0/0 | 500 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx-outbox | `basyx-outbox-events` | 500 | 500 | 0.9242% | 1153/124750 | 0 | 0 | 0/0 | 500 | 0 |

### Attribution

An `identity` arm delivers one value per event, and a repeated value is a duplicate. A `snapshot` arm's event may carry several records, so a value counts as delivered by the first event that carries it. `Redundant` events delivered no new value, `Coalesced` events more than one. `Carried over` values belong to an earlier cell, and `Foreign` events concern submodels outside the run (the stack's seed). Both are excluded from scoring. `Per-submodel inversions` compare the order within each submodel only. `Events` counts the events that carry a value of the run, so events without a value (the outbox's `submodel.updated.v1`) and foreign ones are not in it.

| N | Arm | Mode | Events | Deliveries | Redundant | Coalesced | Carried over | Foreign | Submodels | Per-submodel inversions |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | snapshot | 1000 | 1000 | 0 | 0 | 0 | 0 | 10 | 0/49500 |
| 1 | basyx-outbox | identity | 1000 | 1000 | 0 | 0 | 0 | 0 | 10 | 0/49500 |
| 1 | adapter | snapshot | 500 | 500 | 0 | 0 | 0 | 0 | 10 | 0/12250 |
| 1 | basyx-outbox | identity | 500 | 500 | 0 | 0 | 0 | 0 | 10 | 0/12250 |
| 10 | adapter | snapshot | 500 | 500 | 0 | 0 | 0 | 0 | 10 | 0/12250 |
| 10 | basyx-outbox | identity | 500 | 500 | 0 | 0 | 0 | 0 | 10 | 0/12250 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 6.2 ms | 13.9 ms | 16.5 ms | 0.0 ms | 19.1 ms | 0 | 0 | 2.3 ms |
| 1 | basyx-outbox | 1000 | 128.2 ms | 251.0 ms | 261.9 ms | 4.3 ms | 266.2 ms | 0 | 0 | 2.3 ms |
| 1 | adapter | 500 | 6.0 ms | 14.2 ms | 15.8 ms | 0.5 ms | 42.5 ms | 0 | 0 | 2.2 ms |
| 1 | basyx-outbox | 500 | 126.8 ms | 247.5 ms | 258.4 ms | 3.5 ms | 325.3 ms | 0 | 0 | 2.2 ms |
| 10 | adapter | 500 | 6.1 ms | 9.5 ms | 10.5 ms | 0.0 ms | 16.6 ms | 0 | 0 | 2.0 ms |
| 10 | basyx-outbox | 500 | 121.7 ms | 248.4 ms | 267.4 ms | 3.5 ms | 273.1 ms | 0 | 0 | 2.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 1.4 ms | 1.9 ms | 2.8 ms | 23.9% |
| reconstruct | 1000 | 1.0 ms | 1.4 ms | 1.7 ms | 17.2% |
| outbox_commit | 1000 | 2.0 ms | 3.1 ms | 3.7 ms | 35.0% |
| drain | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 3.9% |
| publish | 1000 | 0.7 ms | 1.0 ms | 1.2 ms | 11.9% |
| store | 1000 | 0.5 ms | 0.7 ms | 1.0 ms | 8.1% |
| **pipeline** | 1000 | 6.0 ms | 7.6 ms | 9.0 ms | 100% |

Pipeline p50 6.0 ms of end-to-end p50 6.2 ms — the decomposition accounts for about 96% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.5 ms | 2.2 ms | 3.3 ms | 25.6% |
| reconstruct | 500 | 1.0 ms | 1.2 ms | 1.5 ms | 17.0% |
| outbox_commit | 500 | 1.9 ms | 3.3 ms | 3.8 ms | 36.3% |
| drain | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 3.9% |
| publish | 500 | 0.6 ms | 0.7 ms | 0.9 ms | 9.9% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 7.2% |
| **pipeline** | 500 | 5.7 ms | 7.5 ms | 8.4 ms | 100% |

Pipeline p50 5.7 ms of end-to-end p50 6.0 ms — the decomposition accounts for about 95% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.4 ms | 1.7 ms | 2.1 ms | 24.9% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.7 ms | 19.1% |
| outbox_commit | 500 | 1.8 ms | 3.4 ms | 3.8 ms | 37.2% |
| drain | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 4.2% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 8.3% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 6.3% |
| **pipeline** | 500 | 5.4 ms | 7.2 ms | 8.2 ms | 100% |

Pipeline p50 5.4 ms of end-to-end p50 6.1 ms — the decomposition accounts for about 89% of the measured latency; the remaining 0.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-outbox-pcn-r30-100 (kafka)

Probe element `Records.R.ManufacturerChangeID` on `urn:aas-stream-adapter:ordering:pcn:1797449852287254100-1:0:0`, 2026-12-16T19:37:32Z.

### Sanity gate (concurrency 1)

Passed: every arm met its gate criterion without concurrency.

The `basyx-outbox` arm is gated on loss, staleness, unexpected values and the order within each submodel. Its global inversions are information only: BaSyx Go's outbox orders per submodel, not across submodels.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | basyx-outbox | `basyx-outbox-events` | 1000 | 1000 | 0.2466% | 1232/499500 | 0 | 0 | 0/0 | 1000 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | basyx-outbox | `basyx-outbox-events` | 500 | 500 | 0.4826% | 602/124750 | 0 | 0 | 0/0 | 500 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx-outbox | `basyx-outbox-events` | 500 | 500 | 0.7447% | 929/124750 | 0 | 0 | 0/0 | 500 | 0 |

### Attribution

An `identity` arm delivers one value per event, and a repeated value is a duplicate. A `snapshot` arm's event may carry several records, so a value counts as delivered by the first event that carries it. `Redundant` events delivered no new value, `Coalesced` events more than one. `Carried over` values belong to an earlier cell, and `Foreign` events concern submodels outside the run (the stack's seed). Both are excluded from scoring. `Per-submodel inversions` compare the order within each submodel only. `Events` counts the events that carry a value of the run, so events without a value (the outbox's `submodel.updated.v1`) and foreign ones are not in it.

| N | Arm | Mode | Events | Deliveries | Redundant | Coalesced | Carried over | Foreign | Submodels | Per-submodel inversions |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | snapshot | 1000 | 1000 | 0 | 0 | 0 | 0 | 10 | 0/49500 |
| 1 | basyx-outbox | identity | 1000 | 1000 | 0 | 0 | 0 | 0 | 10 | 0/49500 |
| 1 | adapter | snapshot | 500 | 500 | 0 | 0 | 0 | 0 | 10 | 0/12250 |
| 1 | basyx-outbox | identity | 500 | 500 | 0 | 0 | 0 | 0 | 10 | 0/12250 |
| 10 | adapter | snapshot | 500 | 500 | 0 | 0 | 0 | 0 | 10 | 0/12250 |
| 10 | basyx-outbox | identity | 500 | 500 | 0 | 0 | 0 | 0 | 10 | 0/12250 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 6.2 ms | 13.2 ms | 16.2 ms | 0.0 ms | 19.5 ms | 0 | 0 | 2.3 ms |
| 1 | basyx-outbox | 1000 | 128.2 ms | 251.6 ms | 262.8 ms | 3.1 ms | 360.8 ms | 0 | 0 | 2.3 ms |
| 1 | adapter | 500 | 5.8 ms | 13.6 ms | 15.3 ms | 0.0 ms | 16.4 ms | 0 | 0 | 2.2 ms |
| 1 | basyx-outbox | 500 | 130.2 ms | 253.9 ms | 265.0 ms | 3.6 ms | 361.6 ms | 0 | 0 | 2.2 ms |
| 10 | adapter | 500 | 6.0 ms | 10.9 ms | 31.0 ms | 0.5 ms | 40.7 ms | 0 | 0 | 1.9 ms |
| 10 | basyx-outbox | 500 | 123.6 ms | 255.3 ms | 337.4 ms | 3.1 ms | 362.2 ms | 0 | 0 | 1.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 1.4 ms | 1.9 ms | 2.6 ms | 23.3% |
| reconstruct | 1000 | 1.0 ms | 1.3 ms | 1.6 ms | 17.1% |
| outbox_commit | 1000 | 2.0 ms | 3.2 ms | 3.9 ms | 35.4% |
| drain | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 4.0% |
| publish | 1000 | 0.7 ms | 1.0 ms | 1.2 ms | 12.0% |
| store | 1000 | 0.5 ms | 0.7 ms | 0.9 ms | 8.2% |
| **pipeline** | 1000 | 5.9 ms | 7.5 ms | 8.6 ms | 100% |

Pipeline p50 5.9 ms of end-to-end p50 6.2 ms — the decomposition accounts for about 96% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.3 ms | 1.6 ms | 1.8 ms | 22.7% |
| reconstruct | 500 | 1.0 ms | 1.2 ms | 1.6 ms | 17.5% |
| outbox_commit | 500 | 2.0 ms | 3.0 ms | 3.7 ms | 37.7% |
| drain | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 4.2% |
| publish | 500 | 0.6 ms | 0.7 ms | 0.9 ms | 10.4% |
| store | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 7.4% |
| **pipeline** | 500 | 5.6 ms | 6.8 ms | 7.6 ms | 100% |

Pipeline p50 5.6 ms of end-to-end p50 5.8 ms — the decomposition accounts for about 95% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.3 ms | 1.7 ms | 1.9 ms | 24.1% |
| reconstruct | 500 | 1.0 ms | 1.3 ms | 1.7 ms | 18.7% |
| outbox_commit | 500 | 1.8 ms | 3.6 ms | 11.0 ms | 38.3% |
| drain | 500 | 0.2 ms | 0.3 ms | 1.9 ms | 4.5% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 8.2% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 6.2% |
| **pipeline** | 500 | 5.5 ms | 7.5 ms | 16.8 ms | 100% |

Pipeline p50 5.5 ms of end-to-end p50 6.0 ms — the decomposition accounts for about 90% of the measured latency; the remaining 0.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

