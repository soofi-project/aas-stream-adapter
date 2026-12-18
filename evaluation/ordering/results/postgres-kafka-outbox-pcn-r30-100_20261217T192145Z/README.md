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

Probe element `Records.R.ManufacturerChangeID` on `urn:aas-stream-adapter:ordering:pcn:1797535304505926352-1:0:0`, 2026-12-17T19:21:45Z.

### Sanity gate (concurrency 1)

Passed: every arm met its gate criterion without concurrency.

The `basyx-outbox` arm is gated on loss, staleness, unexpected values and the order within each submodel. Its global inversions are information only: BaSyx Go's outbox orders per submodel, not across submodels.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | basyx-outbox | `basyx-outbox-events` | 1000 | 1000 | 0.2555% | 1276/499500 | 0 | 0 | 0/0 | 1000 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | basyx-outbox | `basyx-outbox-events` | 500 | 500 | 0.5691% | 710/124750 | 0 | 0 | 0/0 | 500 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx-outbox | `basyx-outbox-events` | 500 | 500 | 0.8649% | 1079/124750 | 0 | 0 | 0/0 | 500 | 0 |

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
| 1 | adapter | 1000 | 3.2 ms | 3.9 ms | 4.9 ms | 2.2 ms | 13.5 ms | 0 | 0 | 0.4 ms |
| 1 | basyx-outbox | 1000 | 127.2 ms | 241.4 ms | 251.5 ms | 1.1 ms | 257.4 ms | 0 | 0 | 0.4 ms |
| 1 | adapter | 500 | 3.0 ms | 3.6 ms | 4.2 ms | 2.4 ms | 6.3 ms | 0 | 0 | 0.4 ms |
| 1 | basyx-outbox | 500 | 128.2 ms | 244.1 ms | 252.4 ms | 1.3 ms | 345.4 ms | 0 | 0 | 0.4 ms |
| 10 | adapter | 500 | 2.2 ms | 2.7 ms | 3.2 ms | 1.6 ms | 8.8 ms | 0 | 0 | 0.3 ms |
| 10 | basyx-outbox | 500 | 126.2 ms | 240.6 ms | 251.6 ms | 0.7 ms | 254.1 ms | 0 | 0 | 0.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.9 ms | 1.1 ms | 1.3 ms | 31.3% |
| reconstruct | 1000 | 0.8 ms | 1.0 ms | 1.5 ms | 26.3% |
| outbox_commit | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 8.2% |
| drain | 1000 | 0.1 ms | 0.1 ms | 0.2 ms | 3.7% |
| publish | 1000 | 0.5 ms | 1.0 ms | 1.1 ms | 18.7% |
| store | 1000 | 0.3 ms | 0.8 ms | 1.0 ms | 11.9% |
| **pipeline** | 1000 | 3.0 ms | 3.9 ms | 4.7 ms | 100% |

Pipeline p50 3.0 ms of end-to-end p50 3.2 ms — the decomposition accounts for about 94% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.0 ms | 1.2 ms | 1.4 ms | 37.1% |
| reconstruct | 500 | 0.7 ms | 0.9 ms | 1.4 ms | 26.1% |
| outbox_commit | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 8.9% |
| drain | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 3.9% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 15.7% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 8.3% |
| **pipeline** | 500 | 2.7 ms | 3.3 ms | 4.1 ms | 100% |

Pipeline p50 2.7 ms of end-to-end p50 3.0 ms — the decomposition accounts for about 90% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.8 ms | 0.9 ms | 1.1 ms | 37.3% |
| reconstruct | 500 | 0.6 ms | 0.8 ms | 1.0 ms | 28.3% |
| outbox_commit | 500 | 0.2 ms | 0.2 ms | 0.3 ms | 9.5% |
| drain | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 4.8% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 12.0% |
| store | 500 | 0.2 ms | 0.3 ms | 0.3 ms | 8.1% |
| **pipeline** | 500 | 2.1 ms | 2.6 ms | 3.1 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 2.2 ms — the decomposition accounts for about 95% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-outbox-pcn-r30-100 (kafka)

Probe element `Records.R.ManufacturerChangeID` on `urn:aas-stream-adapter:ordering:pcn:1797536127901314377-1:0:0`, 2026-12-17T19:35:28Z.

### Sanity gate (concurrency 1)

Passed: every arm met its gate criterion without concurrency.

The `basyx-outbox` arm is gated on loss, staleness, unexpected values and the order within each submodel. Its global inversions are information only: BaSyx Go's outbox orders per submodel, not across submodels.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | basyx-outbox | `basyx-outbox-events` | 1000 | 1000 | 0.2607% | 1302/499500 | 0 | 0 | 0/0 | 1000 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | basyx-outbox | `basyx-outbox-events` | 500 | 500 | 0.5186% | 647/124750 | 0 | 0 | 0/0 | 500 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx-outbox | `basyx-outbox-events` | 500 | 500 | 0.7030% | 877/124750 | 0 | 0 | 0/0 | 500 | 0 |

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
| 1 | adapter | 1000 | 3.2 ms | 4.2 ms | 4.7 ms | 2.6 ms | 11.0 ms | 0 | 0 | 0.4 ms |
| 1 | basyx-outbox | 1000 | 127.8 ms | 245.0 ms | 253.8 ms | 1.4 ms | 341.8 ms | 0 | 0 | 0.4 ms |
| 1 | adapter | 500 | 3.0 ms | 3.9 ms | 4.5 ms | 2.5 ms | 11.4 ms | 0 | 0 | 0.4 ms |
| 1 | basyx-outbox | 500 | 127.6 ms | 242.1 ms | 252.0 ms | 0.9 ms | 254.0 ms | 0 | 0 | 0.4 ms |
| 10 | adapter | 500 | 2.2 ms | 3.3 ms | 4.2 ms | 1.9 ms | 7.9 ms | 0 | 0 | 0.3 ms |
| 10 | basyx-outbox | 500 | 132.5 ms | 243.6 ms | 252.3 ms | 1.0 ms | 259.4 ms | 0 | 0 | 0.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 1.0 ms | 1.3 ms | 1.5 ms | 33.9% |
| reconstruct | 1000 | 0.8 ms | 1.2 ms | 1.5 ms | 26.5% |
| outbox_commit | 1000 | 0.2 ms | 0.3 ms | 0.5 ms | 7.6% |
| drain | 1000 | 0.1 ms | 0.2 ms | 0.2 ms | 3.8% |
| publish | 1000 | 0.5 ms | 0.9 ms | 1.2 ms | 17.7% |
| store | 1000 | 0.3 ms | 0.7 ms | 0.9 ms | 10.5% |
| **pipeline** | 1000 | 3.0 ms | 4.1 ms | 4.8 ms | 100% |

Pipeline p50 3.0 ms of end-to-end p50 3.2 ms — the decomposition accounts for about 94% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.0 ms | 1.3 ms | 1.5 ms | 36.5% |
| reconstruct | 500 | 0.7 ms | 1.2 ms | 1.5 ms | 27.1% |
| outbox_commit | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 8.7% |
| drain | 500 | 0.1 ms | 0.2 ms | 0.2 ms | 4.1% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 15.0% |
| store | 500 | 0.2 ms | 0.4 ms | 0.4 ms | 8.6% |
| **pipeline** | 500 | 2.8 ms | 3.7 ms | 4.3 ms | 100% |

Pipeline p50 2.8 ms of end-to-end p50 3.0 ms — the decomposition accounts for about 93% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.8 ms | 1.0 ms | 1.3 ms | 36.3% |
| reconstruct | 500 | 0.6 ms | 1.0 ms | 1.5 ms | 28.7% |
| outbox_commit | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 9.5% |
| drain | 500 | 0.1 ms | 0.1 ms | 0.3 ms | 4.7% |
| publish | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 12.2% |
| store | 500 | 0.2 ms | 0.3 ms | 0.3 ms | 8.6% |
| **pipeline** | 500 | 2.1 ms | 3.1 ms | 4.0 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 2.2 ms — the decomposition accounts for about 95% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-outbox-pcn-r30-100 (kafka)

Probe element `Records.R.ManufacturerChangeID` on `urn:aas-stream-adapter:ordering:pcn:1797536921207781404-1:0:0`, 2026-12-17T19:48:41Z.

### Sanity gate (concurrency 1)

Passed: every arm met its gate criterion without concurrency.

The `basyx-outbox` arm is gated on loss, staleness, unexpected values and the order within each submodel. Its global inversions are information only: BaSyx Go's outbox orders per submodel, not across submodels.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | basyx-outbox | `basyx-outbox-events` | 1000 | 1000 | 0.2529% | 1263/499500 | 0 | 0 | 0/0 | 1000 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | basyx-outbox | `basyx-outbox-events` | 500 | 500 | 0.4208% | 525/124750 | 0 | 0 | 0/0 | 500 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx-outbox | `basyx-outbox-events` | 500 | 500 | 0.7238% | 903/124750 | 0 | 0 | 0/0 | 500 | 0 |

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
| 1 | adapter | 1000 | 3.1 ms | 3.8 ms | 5.1 ms | 2.1 ms | 16.9 ms | 0 | 0 | 0.4 ms |
| 1 | basyx-outbox | 1000 | 128.9 ms | 242.6 ms | 252.0 ms | 1.2 ms | 329.7 ms | 0 | 0 | 0.4 ms |
| 1 | adapter | 500 | 3.0 ms | 3.9 ms | 15.2 ms | 2.6 ms | 37.3 ms | 0 | 0 | 0.4 ms |
| 1 | basyx-outbox | 500 | 108.3 ms | 237.5 ms | 250.4 ms | 1.3 ms | 305.6 ms | 0 | 0 | 0.4 ms |
| 10 | adapter | 500 | 2.3 ms | 24.2 ms | 46.3 ms | 1.7 ms | 58.1 ms | 0 | 0 | 0.3 ms |
| 10 | basyx-outbox | 500 | 133.7 ms | 245.9 ms | 284.4 ms | 0.8 ms | 304.8 ms | 0 | 0 | 0.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.9 ms | 1.1 ms | 1.2 ms | 32.3% |
| reconstruct | 1000 | 0.8 ms | 1.0 ms | 1.4 ms | 26.7% |
| outbox_commit | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 8.7% |
| drain | 1000 | 0.1 ms | 0.1 ms | 0.2 ms | 3.8% |
| publish | 1000 | 0.5 ms | 0.8 ms | 1.0 ms | 18.1% |
| store | 1000 | 0.3 ms | 0.6 ms | 0.8 ms | 10.4% |
| **pipeline** | 1000 | 2.9 ms | 3.7 ms | 5.1 ms | 100% |

Pipeline p50 2.9 ms of end-to-end p50 3.1 ms — the decomposition accounts for about 92% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.0 ms | 1.2 ms | 1.4 ms | 35.2% |
| reconstruct | 500 | 0.7 ms | 1.0 ms | 1.5 ms | 26.5% |
| outbox_commit | 500 | 0.2 ms | 0.3 ms | 11.6 ms | 10.9% |
| drain | 500 | 0.1 ms | 0.2 ms | 0.2 ms | 4.2% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 15.2% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 8.1% |
| **pipeline** | 500 | 2.7 ms | 3.5 ms | 14.9 ms | 100% |

Pipeline p50 2.7 ms of end-to-end p50 3.0 ms — the decomposition accounts for about 90% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.8 ms | 1.0 ms | 1.3 ms | 34.5% |
| reconstruct | 500 | 0.6 ms | 0.9 ms | 1.5 ms | 27.2% |
| outbox_commit | 500 | 0.2 ms | 18.1 ms | 21.9 ms | 14.3% |
| drain | 500 | 0.1 ms | 0.3 ms | 0.8 ms | 4.9% |
| publish | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 11.5% |
| store | 500 | 0.2 ms | 0.3 ms | 0.3 ms | 7.6% |
| **pipeline** | 500 | 2.1 ms | 20.5 ms | 25.2 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 2.3 ms — the decomposition accounts for about 94% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-outbox-pcn-r30-100 (kafka)

Probe element `Records.R.ManufacturerChangeID` on `urn:aas-stream-adapter:ordering:pcn:1797537714533352142-1:0:0`, 2026-12-17T20:01:54Z.

### Sanity gate (concurrency 1)

Passed: every arm met its gate criterion without concurrency.

The `basyx-outbox` arm is gated on loss, staleness, unexpected values and the order within each submodel. Its global inversions are information only: BaSyx Go's outbox orders per submodel, not across submodels.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | basyx-outbox | `basyx-outbox-events` | 1000 | 1000 | 0.2567% | 1282/499500 | 0 | 0 | 0/0 | 1000 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | basyx-outbox | `basyx-outbox-events` | 500 | 500 | 0.4850% | 605/124750 | 0 | 0 | 0/0 | 500 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx-outbox | `basyx-outbox-events` | 500 | 500 | 0.7583% | 946/124750 | 0 | 0 | 0/0 | 500 | 0 |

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
| 1 | adapter | 1000 | 3.1 ms | 3.9 ms | 4.5 ms | 2.6 ms | 11.9 ms | 0 | 0 | 0.4 ms |
| 1 | basyx-outbox | 1000 | 127.3 ms | 243.2 ms | 252.7 ms | 1.1 ms | 307.3 ms | 0 | 0 | 0.4 ms |
| 1 | adapter | 500 | 3.0 ms | 3.8 ms | 13.2 ms | 2.5 ms | 14.0 ms | 0 | 0 | 0.4 ms |
| 1 | basyx-outbox | 500 | 123.5 ms | 238.9 ms | 251.2 ms | 1.2 ms | 271.9 ms | 0 | 0 | 0.4 ms |
| 10 | adapter | 500 | 2.3 ms | 3.1 ms | 3.9 ms | 1.5 ms | 14.4 ms | 0 | 0 | 0.3 ms |
| 10 | basyx-outbox | 500 | 127.3 ms | 242.4 ms | 251.4 ms | 1.2 ms | 255.1 ms | 0 | 0 | 0.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.9 ms | 1.1 ms | 1.3 ms | 31.5% |
| reconstruct | 1000 | 0.8 ms | 1.0 ms | 1.4 ms | 26.4% |
| outbox_commit | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 8.2% |
| drain | 1000 | 0.1 ms | 0.1 ms | 0.2 ms | 3.9% |
| publish | 1000 | 0.5 ms | 0.9 ms | 1.1 ms | 18.7% |
| store | 1000 | 0.3 ms | 0.7 ms | 0.8 ms | 11.3% |
| **pipeline** | 1000 | 2.9 ms | 3.8 ms | 4.5 ms | 100% |

Pipeline p50 2.9 ms of end-to-end p50 3.1 ms — the decomposition accounts for about 93% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.0 ms | 1.2 ms | 1.4 ms | 35.0% |
| reconstruct | 500 | 0.7 ms | 1.0 ms | 1.6 ms | 26.1% |
| outbox_commit | 500 | 0.2 ms | 0.3 ms | 10.3 ms | 9.9% |
| drain | 500 | 0.1 ms | 0.2 ms | 0.2 ms | 4.0% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 15.6% |
| store | 500 | 0.2 ms | 0.5 ms | 0.6 ms | 9.4% |
| **pipeline** | 500 | 2.8 ms | 3.7 ms | 13.0 ms | 100% |

Pipeline p50 2.8 ms of end-to-end p50 3.0 ms — the decomposition accounts for about 93% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.8 ms | 1.1 ms | 1.3 ms | 36.5% |
| reconstruct | 500 | 0.6 ms | 0.9 ms | 1.2 ms | 28.4% |
| outbox_commit | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 9.5% |
| drain | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 4.8% |
| publish | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 12.1% |
| store | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 8.8% |
| **pipeline** | 500 | 2.2 ms | 3.0 ms | 3.5 ms | 100% |

Pipeline p50 2.2 ms of end-to-end p50 2.3 ms — the decomposition accounts for about 96% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-outbox-pcn-r30-100 (kafka)

Probe element `Records.R.ManufacturerChangeID` on `urn:aas-stream-adapter:ordering:pcn:1797538507535524040-1:0:0`, 2026-12-17T20:15:07Z.

### Sanity gate (concurrency 1)

Passed: every arm met its gate criterion without concurrency.

The `basyx-outbox` arm is gated on loss, staleness, unexpected values and the order within each submodel. Its global inversions are information only: BaSyx Go's outbox orders per submodel, not across submodels.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | basyx-outbox | `basyx-outbox-events` | 1000 | 1000 | 0.2601% | 1299/499500 | 0 | 0 | 0/0 | 1000 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | basyx-outbox | `basyx-outbox-events` | 500 | 500 | 0.4890% | 610/124750 | 0 | 0 | 0/0 | 500 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx-outbox | `basyx-outbox-events` | 500 | 500 | 0.5451% | 680/124750 | 0 | 0 | 0/0 | 500 | 0 |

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
| 1 | adapter | 1000 | 3.3 ms | 4.3 ms | 4.9 ms | 2.5 ms | 11.7 ms | 0 | 0 | 0.4 ms |
| 1 | basyx-outbox | 1000 | 128.0 ms | 242.6 ms | 252.8 ms | 1.5 ms | 344.9 ms | 0 | 0 | 0.4 ms |
| 1 | adapter | 500 | 3.0 ms | 3.8 ms | 15.3 ms | 2.5 ms | 23.6 ms | 0 | 0 | 0.4 ms |
| 1 | basyx-outbox | 500 | 113.9 ms | 240.2 ms | 251.7 ms | 1.2 ms | 294.3 ms | 0 | 0 | 0.4 ms |
| 10 | adapter | 500 | 2.2 ms | 2.8 ms | 3.6 ms | 1.8 ms | 5.8 ms | 0 | 0 | 0.3 ms |
| 10 | basyx-outbox | 500 | 62.2 ms | 150.4 ms | 167.3 ms | 0.7 ms | 175.0 ms | 0 | 0 | 0.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 1.0 ms | 1.3 ms | 1.5 ms | 33.0% |
| reconstruct | 1000 | 0.8 ms | 1.3 ms | 1.5 ms | 25.6% |
| outbox_commit | 1000 | 0.2 ms | 0.3 ms | 0.5 ms | 7.4% |
| drain | 1000 | 0.1 ms | 0.2 ms | 0.3 ms | 3.6% |
| publish | 1000 | 0.6 ms | 0.9 ms | 1.2 ms | 18.3% |
| store | 1000 | 0.4 ms | 0.7 ms | 1.0 ms | 12.1% |
| **pipeline** | 1000 | 3.2 ms | 4.2 ms | 5.0 ms | 100% |

Pipeline p50 3.2 ms of end-to-end p50 3.3 ms — the decomposition accounts for about 96% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.0 ms | 1.2 ms | 1.5 ms | 36.4% |
| reconstruct | 500 | 0.7 ms | 1.0 ms | 1.6 ms | 25.5% |
| outbox_commit | 500 | 0.2 ms | 0.3 ms | 11.7 ms | 10.2% |
| drain | 500 | 0.1 ms | 0.2 ms | 0.2 ms | 3.8% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.6 ms | 15.5% |
| store | 500 | 0.2 ms | 0.5 ms | 0.5 ms | 8.5% |
| **pipeline** | 500 | 2.8 ms | 3.6 ms | 15.4 ms | 100% |

Pipeline p50 2.8 ms of end-to-end p50 3.0 ms — the decomposition accounts for about 91% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.8 ms | 1.0 ms | 1.3 ms | 37.0% |
| reconstruct | 500 | 0.6 ms | 0.8 ms | 1.1 ms | 27.9% |
| outbox_commit | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 9.4% |
| drain | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 4.6% |
| publish | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 12.0% |
| store | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 9.2% |
| **pipeline** | 500 | 2.1 ms | 2.8 ms | 3.4 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 2.2 ms — the decomposition accounts for about 96% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

