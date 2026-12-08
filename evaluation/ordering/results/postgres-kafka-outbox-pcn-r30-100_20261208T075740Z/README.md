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

Probe element `Records.R.ManufacturerChangeID` on `urn:aas-stream-adapter:ordering:pcn:1796716659913505000-1:0:0`, 2026-12-08T07:57:40Z.

### Sanity gate (concurrency 1)

Passed: every arm met its gate criterion without concurrency.

The `basyx-outbox` arm is gated on loss, staleness, unexpected values and the order within each submodel. Its global inversions are information only: BaSyx Go's outbox orders per submodel, not across submodels.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | basyx-outbox | `basyx-outbox-events` | 1000 | 1000 | 0.2284% | 1141/499500 | 0 | 0 | 0/0 | 1000 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | basyx-outbox | `basyx-outbox-events` | 500 | 500 | 0.4609% | 575/124750 | 0 | 0 | 0/0 | 500 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx-outbox | `basyx-outbox-events` | 500 | 500 | 0.2541% | 317/124750 | 0 | 0 | 0/0 | 500 | 0 |

### Attribution

An `identity` arm delivers one value per event, and a repeated value is a duplicate. A `snapshot` arm's event carries the whole Records collection, so a value counts as delivered by the first event that carries it. `Redundant` events delivered no new value, `Coalesced` events more than one. `Carried over` values belong to an earlier cell, and `Foreign` events concern submodels outside the run (the stack's seed). Both are excluded from scoring. `Per-submodel inversions` compare the order within each submodel only. `Events` counts the events that carry a value of the run, so events without a value (the outbox's `submodel.updated.v1`) and foreign ones are not in it.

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
| 1 | adapter | 1000 | 8.5 ms | 15.7 ms | 20.2 ms | 0.5 ms | 33.4 ms | 0 | 0 | 3.3 ms |
| 1 | basyx-outbox | 1000 | 127.2 ms | 250.9 ms | 263.9 ms | 4.6 ms | 271.5 ms | 0 | 0 | 3.3 ms |
| 1 | adapter | 500 | 7.9 ms | 16.5 ms | 19.7 ms | 0.5 ms | 20.8 ms | 0 | 0 | 3.7 ms |
| 1 | basyx-outbox | 500 | 124.5 ms | 251.8 ms | 266.5 ms | 5.0 ms | 271.1 ms | 0 | 0 | 3.7 ms |
| 10 | adapter | 500 | 16.7 ms | 22.5 ms | 26.7 ms | 1.5 ms | 31.2 ms | 0 | 0 | 6.9 ms |
| 10 | basyx-outbox | 500 | 48.2 ms | 136.0 ms | 153.5 ms | 6.2 ms | 165.6 ms | 0 | 0 | 6.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 1.1 ms | 2.4 ms | 3.7 ms | 14.8% |
| reconstruct | 1000 | 2.0 ms | 3.0 ms | 4.4 ms | 24.0% |
| outbox_commit | 1000 | 3.2 ms | 5.3 ms | 6.7 ms | 39.2% |
| drain | 1000 | 0.4 ms | 0.6 ms | 0.8 ms | 5.1% |
| publish | 1000 | 0.8 ms | 1.1 ms | 1.3 ms | 10.6% |
| store | 1000 | 0.5 ms | 0.7 ms | 0.9 ms | 6.4% |
| **pipeline** | 1000 | 8.2 ms | 11.8 ms | 14.4 ms | 100% |

Pipeline p50 8.2 ms of end-to-end p50 8.5 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.1 ms | 2.5 ms | 3.6 ms | 16.2% |
| reconstruct | 500 | 1.5 ms | 2.2 ms | 2.7 ms | 19.4% |
| outbox_commit | 500 | 3.3 ms | 5.4 ms | 7.1 ms | 46.3% |
| drain | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 4.3% |
| publish | 500 | 0.6 ms | 0.8 ms | 1.3 ms | 8.4% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 5.4% |
| **pipeline** | 500 | 7.5 ms | 10.5 ms | 12.2 ms | 100% |

Pipeline p50 7.5 ms of end-to-end p50 7.9 ms — the decomposition accounts for about 95% of the measured latency; the remaining 0.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.1 ms | 1.6 ms | 3.3 ms | 10.7% |
| reconstruct | 500 | 1.6 ms | 2.2 ms | 3.5 ms | 14.8% |
| outbox_commit | 500 | 7.1 ms | 10.1 ms | 11.8 ms | 63.3% |
| drain | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 3.7% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.9 ms | 4.4% |
| store | 500 | 0.3 ms | 0.4 ms | 0.7 ms | 3.0% |
| **pipeline** | 500 | 11.0 ms | 14.2 ms | 16.4 ms | 100% |

Pipeline p50 11.0 ms of end-to-end p50 16.7 ms — the decomposition accounts for about 66% of the measured latency; the remaining 5.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-outbox-pcn-r30-100 (kafka)

Probe element `Records.R.ManufacturerChangeID` on `urn:aas-stream-adapter:ordering:pcn:1796717224075741900-1:0:0`, 2026-12-08T08:07:04Z.

### Sanity gate (concurrency 1)

Passed: every arm met its gate criterion without concurrency.

The `basyx-outbox` arm is gated on loss, staleness, unexpected values and the order within each submodel. Its global inversions are information only: BaSyx Go's outbox orders per submodel, not across submodels.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | basyx-outbox | `basyx-outbox-events` | 1000 | 1000 | 0.2352% | 1175/499500 | 0 | 0 | 0/0 | 1000 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | basyx-outbox | `basyx-outbox-events` | 500 | 500 | 0.4786% | 597/124750 | 0 | 0 | 0/0 | 500 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx-outbox | `basyx-outbox-events` | 500 | 500 | 0.6990% | 872/124750 | 0 | 0 | 0/0 | 500 | 0 |

### Attribution

An `identity` arm delivers one value per event, and a repeated value is a duplicate. A `snapshot` arm's event carries the whole Records collection, so a value counts as delivered by the first event that carries it. `Redundant` events delivered no new value, `Coalesced` events more than one. `Carried over` values belong to an earlier cell, and `Foreign` events concern submodels outside the run (the stack's seed). Both are excluded from scoring. `Per-submodel inversions` compare the order within each submodel only. `Events` counts the events that carry a value of the run, so events without a value (the outbox's `submodel.updated.v1`) and foreign ones are not in it.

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
| 1 | adapter | 1000 | 7.4 ms | 13.8 ms | 18.0 ms | 0.0 ms | 20.9 ms | 0 | 0 | 2.3 ms |
| 1 | basyx-outbox | 1000 | 130.0 ms | 252.7 ms | 261.2 ms | 0.5 ms | 331.6 ms | 0 | 0 | 2.3 ms |
| 1 | adapter | 500 | 6.4 ms | 11.0 ms | 15.4 ms | 0.0 ms | 17.8 ms | 0 | 0 | 2.2 ms |
| 1 | basyx-outbox | 500 | 126.8 ms | 250.7 ms | 258.8 ms | 1.7 ms | 263.9 ms | 0 | 0 | 2.2 ms |
| 10 | adapter | 500 | 6.7 ms | 15.8 ms | 39.1 ms | 0.5 ms | 44.1 ms | 0 | 0 | 2.5 ms |
| 10 | basyx-outbox | 500 | 109.0 ms | 250.5 ms | 275.7 ms | 2.4 ms | 285.1 ms | 0 | 0 | 2.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 1.1 ms | 1.7 ms | 2.9 ms | 16.1% |
| reconstruct | 1000 | 1.9 ms | 3.2 ms | 4.4 ms | 27.1% |
| outbox_commit | 1000 | 2.1 ms | 3.8 ms | 4.5 ms | 32.0% |
| drain | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 5.6% |
| publish | 1000 | 0.8 ms | 1.2 ms | 2.0 ms | 12.0% |
| store | 1000 | 0.5 ms | 0.8 ms | 1.2 ms | 7.2% |
| **pipeline** | 1000 | 7.2 ms | 9.6 ms | 10.8 ms | 100% |

Pipeline p50 7.2 ms of end-to-end p50 7.4 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.1 ms | 1.7 ms | 2.5 ms | 18.4% |
| reconstruct | 500 | 1.5 ms | 2.0 ms | 2.6 ms | 23.8% |
| outbox_commit | 500 | 2.0 ms | 3.1 ms | 4.1 ms | 34.8% |
| drain | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 5.3% |
| publish | 500 | 0.7 ms | 0.8 ms | 1.9 ms | 10.8% |
| store | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 7.0% |
| **pipeline** | 500 | 6.2 ms | 7.9 ms | 9.2 ms | 100% |

Pipeline p50 6.2 ms of end-to-end p50 6.4 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.1 ms | 1.8 ms | 3.2 ms | 17.9% |
| reconstruct | 500 | 1.6 ms | 2.2 ms | 3.4 ms | 24.6% |
| outbox_commit | 500 | 2.1 ms | 4.4 ms | 16.0 ms | 37.5% |
| drain | 500 | 0.3 ms | 0.5 ms | 1.5 ms | 5.5% |
| publish | 500 | 0.5 ms | 0.7 ms | 1.3 ms | 8.6% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 5.9% |
| **pipeline** | 500 | 6.2 ms | 9.8 ms | 23.4 ms | 100% |

Pipeline p50 6.2 ms of end-to-end p50 6.7 ms — the decomposition accounts for about 92% of the measured latency; the remaining 0.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-outbox-pcn-r30-100 (kafka)

Probe element `Records.R.ManufacturerChangeID` on `urn:aas-stream-adapter:ordering:pcn:1796717792892866400-1:0:0`, 2026-12-08T08:16:33Z.

### Sanity gate (concurrency 1)

Passed: every arm met its gate criterion without concurrency.

The `basyx-outbox` arm is gated on loss, staleness, unexpected values and the order within each submodel. Its global inversions are information only: BaSyx Go's outbox orders per submodel, not across submodels.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | basyx-outbox | `basyx-outbox-events` | 1000 | 1000 | 0.2276% | 1137/499500 | 0 | 0 | 0/0 | 1000 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | basyx-outbox | `basyx-outbox-events` | 500 | 500 | 0.4882% | 609/124750 | 0 | 0 | 0/0 | 500 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx-outbox | `basyx-outbox-events` | 500 | 500 | 0.7615% | 950/124750 | 0 | 0 | 0/0 | 500 | 0 |

### Attribution

An `identity` arm delivers one value per event, and a repeated value is a duplicate. A `snapshot` arm's event carries the whole Records collection, so a value counts as delivered by the first event that carries it. `Redundant` events delivered no new value, `Coalesced` events more than one. `Carried over` values belong to an earlier cell, and `Foreign` events concern submodels outside the run (the stack's seed). Both are excluded from scoring. `Per-submodel inversions` compare the order within each submodel only. `Events` counts the events that carry a value of the run, so events without a value (the outbox's `submodel.updated.v1`) and foreign ones are not in it.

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
| 1 | adapter | 1000 | 7.3 ms | 13.7 ms | 17.8 ms | 0.0 ms | 20.7 ms | 0 | 0 | 2.2 ms |
| 1 | basyx-outbox | 1000 | 127.4 ms | 249.3 ms | 261.0 ms | -11.9 ms | 266.3 ms | 1 | 0 | 2.2 ms |
| 1 | adapter | 500 | 7.0 ms | 11.4 ms | 16.0 ms | 0.5 ms | 22.2 ms | 0 | 0 | 2.2 ms |
| 1 | basyx-outbox | 500 | 126.6 ms | 250.9 ms | 260.0 ms | 2.6 ms | 264.2 ms | 0 | 0 | 2.2 ms |
| 10 | adapter | 500 | 6.5 ms | 9.9 ms | 12.7 ms | 0.5 ms | 17.1 ms | 0 | 0 | 2.3 ms |
| 10 | basyx-outbox | 500 | 117.3 ms | 242.9 ms | 261.7 ms | 3.8 ms | 278.1 ms | 0 | 0 | 2.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 1.1 ms | 1.7 ms | 2.3 ms | 16.4% |
| reconstruct | 1000 | 1.9 ms | 2.9 ms | 3.4 ms | 27.1% |
| outbox_commit | 1000 | 2.0 ms | 3.1 ms | 4.0 ms | 31.1% |
| drain | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 5.7% |
| publish | 1000 | 0.8 ms | 1.2 ms | 2.8 ms | 12.2% |
| store | 1000 | 0.5 ms | 0.7 ms | 2.6 ms | 7.5% |
| **pipeline** | 1000 | 7.1 ms | 9.0 ms | 10.2 ms | 100% |

Pipeline p50 7.1 ms of end-to-end p50 7.3 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.2 ms | 3.1 ms | 3.7 ms | 19.5% |
| reconstruct | 500 | 1.6 ms | 3.5 ms | 4.1 ms | 25.2% |
| outbox_commit | 500 | 2.0 ms | 3.8 ms | 4.9 ms | 34.0% |
| drain | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 5.1% |
| publish | 500 | 0.6 ms | 0.8 ms | 1.2 ms | 9.8% |
| store | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 6.5% |
| **pipeline** | 500 | 6.8 ms | 8.9 ms | 9.8 ms | 100% |

Pipeline p50 6.8 ms of end-to-end p50 7.0 ms — the decomposition accounts for about 96% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.0 ms | 1.4 ms | 1.9 ms | 17.4% |
| reconstruct | 500 | 1.6 ms | 2.3 ms | 3.8 ms | 26.0% |
| outbox_commit | 500 | 2.0 ms | 3.7 ms | 5.1 ms | 36.7% |
| drain | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 5.4% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.9 ms | 8.5% |
| store | 500 | 0.3 ms | 0.5 ms | 1.1 ms | 6.0% |
| **pipeline** | 500 | 6.0 ms | 8.5 ms | 9.8 ms | 100% |

Pipeline p50 6.0 ms of end-to-end p50 6.5 ms — the decomposition accounts for about 92% of the measured latency; the remaining 0.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-outbox-pcn-r30-100 (kafka)

Probe element `Records.R.ManufacturerChangeID` on `urn:aas-stream-adapter:ordering:pcn:1796718361894411300-1:0:0`, 2026-12-08T08:26:02Z.

### Sanity gate (concurrency 1)

Passed: every arm met its gate criterion without concurrency.

The `basyx-outbox` arm is gated on loss, staleness, unexpected values and the order within each submodel. Its global inversions are information only: BaSyx Go's outbox orders per submodel, not across submodels.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | basyx-outbox | `basyx-outbox-events` | 1000 | 1000 | 0.2496% | 1247/499500 | 0 | 0 | 0/0 | 1000 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | basyx-outbox | `basyx-outbox-events` | 500 | 500 | 0.4665% | 582/124750 | 0 | 0 | 0/0 | 500 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx-outbox | `basyx-outbox-events` | 500 | 500 | 0.7078% | 883/124750 | 0 | 0 | 0/0 | 500 | 0 |

### Attribution

An `identity` arm delivers one value per event, and a repeated value is a duplicate. A `snapshot` arm's event carries the whole Records collection, so a value counts as delivered by the first event that carries it. `Redundant` events delivered no new value, `Coalesced` events more than one. `Carried over` values belong to an earlier cell, and `Foreign` events concern submodels outside the run (the stack's seed). Both are excluded from scoring. `Per-submodel inversions` compare the order within each submodel only. `Events` counts the events that carry a value of the run, so events without a value (the outbox's `submodel.updated.v1`) and foreign ones are not in it.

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
| 1 | adapter | 1000 | 7.6 ms | 15.1 ms | 18.0 ms | 0.0 ms | 31.4 ms | 0 | 0 | 2.2 ms |
| 1 | basyx-outbox | 1000 | 128.3 ms | 252.3 ms | 263.2 ms | 0.0 ms | 339.9 ms | 0 | 0 | 2.2 ms |
| 1 | adapter | 500 | 6.7 ms | 13.1 ms | 16.7 ms | 0.0 ms | 83.0 ms | 0 | 0 | 2.3 ms |
| 1 | basyx-outbox | 500 | 124.1 ms | 247.5 ms | 260.8 ms | 4.1 ms | 262.5 ms | 0 | 0 | 2.3 ms |
| 10 | adapter | 500 | 6.7 ms | 10.1 ms | 12.2 ms | 0.0 ms | 19.0 ms | 0 | 0 | 2.2 ms |
| 10 | basyx-outbox | 500 | 113.0 ms | 240.4 ms | 265.9 ms | 1.7 ms | 284.8 ms | 0 | 0 | 2.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 1.1 ms | 1.7 ms | 3.3 ms | 16.5% |
| reconstruct | 1000 | 2.0 ms | 3.0 ms | 3.9 ms | 27.6% |
| outbox_commit | 1000 | 2.1 ms | 3.2 ms | 3.9 ms | 31.5% |
| drain | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 5.6% |
| publish | 1000 | 0.8 ms | 1.1 ms | 1.2 ms | 11.8% |
| store | 1000 | 0.5 ms | 0.7 ms | 0.9 ms | 7.1% |
| **pipeline** | 1000 | 7.0 ms | 9.1 ms | 10.7 ms | 100% |

Pipeline p50 7.0 ms of end-to-end p50 7.6 ms — the decomposition accounts for about 93% of the measured latency; the remaining 0.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.2 ms | 2.0 ms | 3.3 ms | 19.3% |
| reconstruct | 500 | 1.5 ms | 2.1 ms | 2.5 ms | 23.4% |
| outbox_commit | 500 | 2.1 ms | 3.6 ms | 4.8 ms | 35.5% |
| drain | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 5.1% |
| publish | 500 | 0.6 ms | 0.8 ms | 1.0 ms | 10.1% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 6.6% |
| **pipeline** | 500 | 6.4 ms | 8.6 ms | 10.0 ms | 100% |

Pipeline p50 6.4 ms of end-to-end p50 6.7 ms — the decomposition accounts for about 95% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.1 ms | 1.8 ms | 2.5 ms | 18.1% |
| reconstruct | 500 | 1.6 ms | 2.1 ms | 2.7 ms | 25.4% |
| outbox_commit | 500 | 2.0 ms | 3.8 ms | 4.8 ms | 36.4% |
| drain | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 5.4% |
| publish | 500 | 0.5 ms | 0.7 ms | 2.5 ms | 8.8% |
| store | 500 | 0.3 ms | 0.5 ms | 1.1 ms | 5.9% |
| **pipeline** | 500 | 6.1 ms | 8.2 ms | 9.2 ms | 100% |

Pipeline p50 6.1 ms of end-to-end p50 6.7 ms — the decomposition accounts for about 91% of the measured latency; the remaining 0.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-outbox-pcn-r30-100 (kafka)

Probe element `Records.R.ManufacturerChangeID` on `urn:aas-stream-adapter:ordering:pcn:1796718924196438200-1:0:0`, 2026-12-08T08:35:24Z.

### Sanity gate (concurrency 1)

Passed: every arm met its gate criterion without concurrency.

The `basyx-outbox` arm is gated on loss, staleness, unexpected values and the order within each submodel. Its global inversions are information only: BaSyx Go's outbox orders per submodel, not across submodels.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | basyx-outbox | `basyx-outbox-events` | 1000 | 1000 | 0.2356% | 1177/499500 | 0 | 0 | 0/0 | 1000 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | basyx-outbox | `basyx-outbox-events` | 500 | 500 | 0.5210% | 650/124750 | 0 | 0 | 0/0 | 500 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx-outbox | `basyx-outbox-events` | 500 | 500 | 0.6509% | 812/124750 | 0 | 0 | 0/0 | 500 | 0 |

### Attribution

An `identity` arm delivers one value per event, and a repeated value is a duplicate. A `snapshot` arm's event carries the whole Records collection, so a value counts as delivered by the first event that carries it. `Redundant` events delivered no new value, `Coalesced` events more than one. `Carried over` values belong to an earlier cell, and `Foreign` events concern submodels outside the run (the stack's seed). Both are excluded from scoring. `Per-submodel inversions` compare the order within each submodel only. `Events` counts the events that carry a value of the run, so events without a value (the outbox's `submodel.updated.v1`) and foreign ones are not in it.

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
| 1 | adapter | 1000 | 7.3 ms | 11.5 ms | 16.3 ms | 0.5 ms | 21.4 ms | 0 | 0 | 2.2 ms |
| 1 | basyx-outbox | 1000 | 127.5 ms | 249.3 ms | 260.0 ms | 3.7 ms | 268.7 ms | 0 | 0 | 2.2 ms |
| 1 | adapter | 500 | 6.5 ms | 12.6 ms | 15.9 ms | 0.5 ms | 17.0 ms | 0 | 0 | 2.1 ms |
| 1 | basyx-outbox | 500 | 126.4 ms | 253.9 ms | 261.8 ms | 2.5 ms | 263.9 ms | 0 | 0 | 2.1 ms |
| 10 | adapter | 500 | 6.7 ms | 11.4 ms | 15.8 ms | 0.0 ms | 34.4 ms | 0 | 0 | 2.6 ms |
| 10 | basyx-outbox | 500 | 95.5 ms | 234.7 ms | 253.2 ms | 1.3 ms | 264.2 ms | 0 | 0 | 2.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 1.1 ms | 1.7 ms | 2.3 ms | 16.0% |
| reconstruct | 1000 | 2.0 ms | 2.8 ms | 3.5 ms | 27.2% |
| outbox_commit | 1000 | 2.0 ms | 3.2 ms | 4.2 ms | 31.1% |
| drain | 1000 | 0.4 ms | 0.6 ms | 0.8 ms | 5.7% |
| publish | 1000 | 0.8 ms | 1.2 ms | 2.9 ms | 12.3% |
| store | 1000 | 0.5 ms | 0.8 ms | 2.7 ms | 7.7% |
| **pipeline** | 1000 | 7.1 ms | 9.1 ms | 10.6 ms | 100% |

Pipeline p50 7.1 ms of end-to-end p50 7.3 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.1 ms | 1.8 ms | 3.3 ms | 18.8% |
| reconstruct | 500 | 1.5 ms | 2.3 ms | 4.1 ms | 24.6% |
| outbox_commit | 500 | 2.0 ms | 3.4 ms | 4.2 ms | 34.5% |
| drain | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 5.1% |
| publish | 500 | 0.6 ms | 0.8 ms | 0.9 ms | 10.2% |
| store | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 6.8% |
| **pipeline** | 500 | 6.3 ms | 8.3 ms | 9.6 ms | 100% |

Pipeline p50 6.3 ms of end-to-end p50 6.5 ms — the decomposition accounts for about 96% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 1.1 ms | 1.5 ms | 2.4 ms | 17.4% |
| reconstruct | 500 | 1.6 ms | 2.1 ms | 2.6 ms | 24.8% |
| outbox_commit | 500 | 2.5 ms | 4.4 ms | 6.5 ms | 39.1% |
| drain | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 5.2% |
| publish | 500 | 0.5 ms | 0.7 ms | 1.0 ms | 8.1% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 5.4% |
| **pipeline** | 500 | 6.2 ms | 8.7 ms | 10.4 ms | 100% |

Pipeline p50 6.2 ms of end-to-end p50 6.7 ms — the decomposition accounts for about 93% of the measured latency; the remaining 0.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

