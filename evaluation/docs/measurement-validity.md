# Which recorded measurements still hold

A ledger over the evaluation result sets: which commit produced each set, what
the adapter's event-content and identity changes did *after* it, and whether
the figures still stand. Written after the adapter's event content and identity
resolution were moved onto the database log rather than a read-back, so the
sorted answer survives in one place instead of being re-derived per claim.

What changed in the adapter since the result sets below were collected:

- **Event values** come from the log, not from a re-read — including the
  multi-row detail values of BaSyx Go's normalised schema, whose handler
  rewrites all rows on every update.
- **Numeric values** are emitted in their exact lexical form (a value around
  10^6 was previously rendered as scientific notation and arrived as a payload
  the reader could not parse back).
- **Identity** is resolved from an embedded index fed by the log, not by a live
  query; the index storage moved to a named volume between the two latency runs
  below (all the index-affected figures in the latency report are from after
  that move).

## Result sets

| Result set | Producing commit | Adapter changes after | Still holds |
|---|---|---|---|
| Commit-to-broker latency, PostgreSQL | `d3f9bd1` | re-verified against the identity-index fixes below | yes |
| Commit-to-broker latency, MongoDB (c2a / c2b) | `8a32e7d` | none on the MongoDB arms | yes |
| Ordering defect counts, MongoDB (c2a / c2b) | `b2e2f69` | PostgreSQL-path only | yes |
| Event-semantics divergence | measured 2026-08-10 | not applicable — probes are `xs:string` | yes |
| Write-path, all six arms | `2ea1fcf` | see note below | yes |
| Publish-latency encoding benchmark | `cadaa63` | none — reconstruction never exercised | yes |
| Commit-to-broker latency, MongoDB bridge arm | `d447314` | none — first measurement of this arm | yes |

### Commit-to-broker latency, PostgreSQL

Re-run at `d3f9bd1` to check the `a8062d9`-era baseline against two identity-index
fixes that landed 2026-09-05 (`a618f8a`): `idshort_path` writes are now skipped
on TOASTed-unchanged WAL tuples instead of clobbering the index with an empty
path, and `submodelIdentifier` resolutions are memoized per transaction. Both
touch the identity-index mechanism the report's Notes section attributes the
PostgreSQL arm's latency to, so the prior "Stands" verdict was unverified
against them rather than a considered judgment.

The re-run (5 repeats, 500 ops/cell, N=1 and N=10, same synthetic dataset and
probe element, same snapshot as the original) found no measurable change:
handoff p50 4.2-4.7 ms and pipeline p50 5.5-5.9 ms, matching the prior run's
4.3-4.5 ms / 5.9-6.2 ms inside noise. This is expected, not a coincidence — the
default value-sweep workload writes one row per commit, so the per-transaction
memoization never triggers (it only pays off on structural writes touching many
rows under one root), and the TOASTed-column fix changes correctness of the
index, not the fsync volume the figures are attributed to. All 5 repeats clean
on both cells (zero lost/stale/unexpected/skipped, zero misaddressed, zero
inversions).

The `postgres-kafka-noindex` and `postgres-kafka-tmpfs` control arms were not
re-run: neither appears in the Result sets table above, so there was no
existing "still holds" claim to invalidate for them, and this re-run gives no
evidence the identity-index fixes would move either control's numbers. Stands.

### Commit-to-broker latency, MongoDB (c2a / c2b)

The MongoDB arms were measured during the pipeline-span-instrumentation session
at `8a32e7d`. Between that commit and the report's stated `a8062d9`, the adapter
changes are the PostgreSQL identity-index storage move (compose-level, on the
PostgreSQL volume) and a span-recorder change — measurement instrumentation,
not event content. Neither touches what the MongoDB arms publish. Stands.

### Ordering defect counts, MongoDB (c2a / c2b)

The five-repeat defect-count sweeps of both pre-image arms ran at `b2e2f69`
(13 Aug). Everything after that that could touch event content or identity
behavior is confined to the PostgreSQL source (identity index, value and
numeric fixes); the one MongoDB-source change in the window is span
instrumentation, which defect counts do not depend on. Stands.

### Event-semantics divergence

The divergence harness writes only `xs:string` probe values (initial /
out-of-band / changed), so no numeric value above ~10^6 was ever compared — the
lexical-form fix cannot have touched this result set. The value and identity
changes alter what the *adapter* publishes; the divergence measurement compares
whether each mechanism *fires* for a given mutation, which is orthogonal. No
re-run. See `semantics-divergence-measured.md` for the provenance.

### Write-path, all six arms

Measured at `2ea1fcf` — the run constant records that commit, and it predates
the identity index. The measurement is client-observed REST latency: the
adapter's own work reaches it only through CPU or storage contention on the
shared Docker VM, and both changes are small against the request pipeline the
harness drives. The MongoDB arms are untouched by PostgreSQL-path-only changes.
Stands; the run constant is deliberately not updated, because it names the
software measured.

### Publish-latency encoding benchmark

The benchmark encodes the wire payload of pre-built events and measures
producer-to-broker publish latency; the adapter's change-stream reconstruction
is never on its path. Stands; the run constant records `cadaa63`.

### Commit-to-broker latency, MongoDB bridge arm

Measured at `d447314`, the commit that merged the bridge benchmark harness
(`ArmBridge`, `ORDERING_INCLUDE_BRIDGE`, the bridge compose overlay and BEE
registration). Unlike the other rows in this table, there is no earlier
baseline to diff against — `cmd/bridge` never had a commit-to-broker figure
before this run, so this measurement is the baseline itself, not a
re-validation of a prior one. Five repeats at N=1/N=10 against the same
40k-shell/240k-submodel synthetic dataset and probe element as the adapter
rows, adapter and bridge scored simultaneously against the same load. All
repeats clean on both arms (zero lost/stale/unexpected/skipped, zero
misaddressed, zero inversions). Stands.

## 2026-11-16 campaign reruns

| Result set | Status |
|---|---|
| Ordering (three MongoDB arms, six levels, 5 repeats) | Rerun at `1aaa9ac` (tag `eval-2026-11`), replaces the single 2026-08-10 sweep as the source of the summary table. Zero adapter defects with pre-images in every cell. Without pre-images the adapter loses 420-481 of 500 at N=10. A first attempt the same day served repeats from the Go test cache (`run-ordering.sh` lacked `-count=1`) and was discarded. |
| Matrix S1-S9, sinks, observable cell | Rerun, all pass. |
| Encoding benchmark | Rerun on the current encoder (`json` 650 / 3,285 / 21,768 B), isolated (only three idle containers live) after a first contended set the same day whose ranges were about five times wider. Not comparable cell by cell with the 2026-08-28 and 2026-08-11 sets. The runs used the tag tree plus an uncommitted `compare_test.go` (sizes for all four modes). |
| Write-path (2026-09-09, `117a1c7`) | Not rerun. Between `117a1c7` and the tag the adapter changed only on the reader and event-content side (among others: the MongoDB sources now fail fast without pre-images, and the EventPayload carries spec-conformant references). The measurement is client-observed REST latency with the adapter off the request path, and the pre-image switch on the collection is unchanged, so the figures stand. |
| Commit-to-broker latency (2026-08-14, `8a32e7d`/`d447314`) | The curated report is not rerun. The EventPayload was changed to spec-conformant references after it. An isolated run of the pre-image arm at the tag (`ordering/results/mongo-kafka-c2b_20261116T122508Z`, only three idle containers live) gave N=1 p50 1.6 ms (1.3-1.7) and N=10 p50 123.7 ms (29.3-153.9) with pipeline p50 2.2 ms at N=10, against 1.5 / 132.2 / 2.2 ms in the curated set. The reported figures came from the tag run until campaign `eval-2026-12-15` (below). A contended run the same day (another stack live on the host) gave 2.1 / 193.9 / 2.7 ms and is not quoted. |
| Size axis (2026-09-10) | Not rerun. Same payload change applies. |
| BaSyx versions | Pinned and stated: BaSyx Java milestone-10, BaSyx Go 1.0.0-rc.6 (no eventing), as at the tag `eval-2026-11`. The pin moved to 1.1.5 only on 2026-11-25 and to 1.1.6 for the campaign (below). |

## MongoDB decoder fix after the 2026-11-16 reruns

`470f73c` changed how the MongoDB sources decode stored documents.
A Blob value, which BaSyx Java stores as BSON Binary, now becomes base64. Before, the SDK rejected every submodel that held a Blob, and the stream dropped every change to it.
`type` is now rewritten only on a Reference and its keys, so a qualifier's free-text type stays as written.

Every MongoDB result set above still holds.
The seed data, the matrix fixtures and the dataset contain no Blob.
The campaign logs contain no dropped-event messages.
The only qualifier in the fixtures has the type `"Offered"` (`deploy/compose/aasx/MiR100_Type.json`). That is no enum value, so the old decoder left it unchanged too.
`run-arm.sh` starts with an empty seed folder anyway.

## MQTT delivery fix after the 2026-11-16 reruns

The MQTT sink and checkpoint store no longer use Paho's AutoReconnect.
Paho's reconnect could report a publish as acknowledged before the broker's PUBACK.
The checkpoint load now waits for a marker instead of taking five seconds of silence for an empty store.
The compose Mosquitto config now sets `persistence true`.

Every MQTT result set above still holds.
The pipeline arm of `mongo-mqtt-c2b` has 0 defects in every repetition, so no event was lost in the measured path.
Every arm starts fresh: `run-ordering.sh` and `run-arm.sh` run `down -v` first, which also drops a persisted checkpoint, and no step restarts the broker within a run.

## Kafka first-write retry after the 2026-11-16 reruns

Checkpoint and event writes now retry while the broker reports a topic unknown.
Before, the first checkpoint write could fail within milliseconds of the topic's creation, and a restart after that failure would start live.

Every Kafka result set above still holds.
The adapter starts after the seed restore, and its first checkpoint write follows the first workload event, seconds after the topics were created.
The 2026-11-16 matrix logs contain no `Unknown Topic Or Partition` and no adapter restart.
The ordering and write-path runs kept no adapter logs, so for them this rests on the timing alone.

## S7 on PostgreSQL: no event for unchanged content

In the 2026-11-16 matrix logs S7 (NoOpWrite) passes on PostgreSQL against the expectation of that time: the adapter emits `SmeUpdated(Prop1)`, and the bridge routes it to R1 and R4.
Later, the PostgreSQL source compares every UPDATE with the replica's state before the commit and derives no event for unchanged content; both PostgreSQL cells expect no event for S7, as on MongoDB.
No other matrix cell changes. The campaign matrix on 1.1.6 is the source of the reported results.

## Sink review fixes after the 2026-11-16 reruns

The Kafka sink now creates the event and checkpoint topics with the broker's default replication factor, still with one partition, and warns when an existing event topic has more than one partition.
The NATS sink now uses an existing stream or KV bucket as it is, instead of resetting its configuration.
A routed Kafka topic that collides with an existing one is skipped instead of stopping the bridge.

Every result set above still holds.
The campaign runs one Kafka broker, whose default replication factor is 1, so the topics are created as before.
Every run starts with fresh containers, so no stream, bucket or topic exists before the adapter creates it, and no routed topic name collides.
The HTTP changes (301/302/303 not followed, Retry-After, redacted URLs) touch no measured path: HTTP is tested for correctness only.

## MQTT QoS of the ordering run, corrected before the campaign

The MQTT ordering overlay ran the adapter at QoS 0, on the premise that BaSyx Java publishes at QoS 0.
The premise was wrong.
BaSyx sets no QoS, so Paho's default of 1 applies.
The earlier check subscribed with `mosquitto_sub` without `-q`, at QoS 0, and MQTT delivers at the lower of the two levels.
A subscription at QoS 1 shows every BaSyx message at QoS 1 (one sweep, 2026-12-03).
The overlay now pins the adapter to QoS 1, so both arms have the same delivery guarantee again.

The BaSyx events missing on MQTT are not broker drops.
BaSyx's client rejects a publish while its window of QoS 1 publishes in flight is full, and BaSyx only logs `Could not send mqtt message`.
In the check, 93 of 500 events were missing at N=50, and the log held exactly 93 failures.
The harness now counts these per cell (`Rejected`, `ordering/rejected.go`).

What this means for the earlier MQTT result sets:
the BaSyx arm always ran at QoS 1, so its numbers stand, but its loss includes rejected publishes and is an upper bound of the re-read loss.
The adapter arm's zero defects were measured at QoS 0, outside the guarantee the adapter is deployed with.
The campaign regenerates `ordering-results.md` and `latency-results.md`, and the renders committed before it stay as they were measured.

## Dropped spans make a decomposition void

The span recorder drops a span when its buffer is full, so that it never blocks the pipeline.
The pipeline decomposition joins a commit as soon as one of its spans arrived, and a phase without a span counts as zero time.
A dropped publish or store span therefore lowers that commit's pipeline total, which is the figure reported as time inside the pipeline.
Before the fix, the recorder reported drops only every 100 and at shutdown, and the harness read neither report.

Now the recorder reports the first drop at once, and the harness reads the reports per cell.
A decomposition counts only with zero dropped spans; otherwise the report says "not recorded" and gives the count (`spans_dropped`).
The delivery verdicts and the end-to-end latency of the cell do not depend on spans and stand either way.
The recorder reports a drop within a second, and the harness reads the log once the brokers went quiet.
A span writer still behind at that moment reports the drop in the next cell's window, which then counts as not recorded instead of this one.
The same backlog shows in this cell as unmatched commits.

The result sets above cannot be checked afterwards: their raw container logs were not kept.
A drop is unlikely there, since the default buffer of 16384 spans holds a whole repeat of a cell (about 500 commits at five to eight spans each), so the writer would have had to stall for most of a repeat.
The campaign run records the count.

## Size axis: one run set per cell

The curated latency directory held the `mongo-kafka-c2b-200k-bigbatch` diagnostic beside the curated `mongo-kafka-c2b-200k` set.
The size-axis table therefore showed two MongoDB top-level 200 kB rows, and the renderer would have based a group's ratios on whichever set sorted first had the doubled size been the smallest.
The diagnostic files are now out of `latency-results/` (identical copies stay in `../ordering/results/mongo-kafka-c2b-200k-bigbatch/`), and the renderer refuses a cell fed by two run labels.

Every size-axis figure still holds.
The doubled row was not the base of its group, and the reported PostgreSQL nested ratio (26.46× at N=1) renders unchanged from the remaining set.
`latency-results.md` keeps the doubled row until the campaign regenerates it.

## Write-path capture column rendered

The headline capture column (the adapter with pre-images against no eventing) had no delta table and was computed by hand from the per-arm medians.
The report now renders it as `C2b-C0`.

Every write-path figure still holds.
Rendering `writepath-results/` reproduces the twelve hand-computed values exactly.
`writepath-results.md` gains the table when the campaign regenerates it.

## BaSyx Go pin moves to 1.1.6 for the campaign

The 2026-11-16 reruns above ran on BaSyx Go 1.0.0-rc.6, the pin at the tag `eval-2026-11`, and their rows keep that version. The pin moved to 1.1.5 only on 2026-11-25.
The campaign moves to 1.1.6 (schema v1.2.4).
BaSyx Go runs with its own eventing off, as shipped (`eventing.enabled`, `eventing.feed.enabled`, `history.mode` and `rebac.enabled` all off), except in the outbox arm C1. Every mutating write still upserts `resource_revision` in its transaction.
Its only schema change stores `xs:date`, `xs:time` and `xs:dateTime` values of Property and Range as text and drops the typed columns.
No evaluation scenario writes a temporal value, so the change does not touch any measured quantity.
PostgreSQL figures are valid for reporting only once the campaign has rerun them on 1.1.6, which it has (below).
The report renderers now default to 1.1.6. To re-render an older result set, set `WRITEPATH_REPORT_BASYX_GO` or `ORDERING_REPORT_BASYX_GO` to its version.

## PostgreSQL snapshot migrated to schema v1.2.4

The 40k write-path snapshot `synthetic.postgres.dump` was seeded on 2026-11-20 on BaSyx Go rc.6 (schema `v1.1.4`).
`seed-snapshot.sh restore postgres` used `pg_restore --clean --if-exists` and did not trust its exit status.
Into a database that BaSyx Go 1.1.6 had already migrated, that restore leaves a mixed schema: marker `v1.1.4, clean`, the 1.1.6 tables present, `aas.auth_uuid` missing, the typed temporal columns still there, four foreign keys not created.
Its only check, the shell count, still read 40000, and the adapter's schema guard accepts `v1.1.4`.

No stored result is affected.
No PostgreSQL write-path, ordering or size-axis result was written after the pin left rc.6 on 2026-11-25. The mixed schema showed up in the smoke run for the outbox arm on 2026-12-03, whose results were not kept.
The rename/delete smoke on `eval-2026-12` (2026-11-20) restored this snapshot right after it was taken, on rc.6, the dump's own version.
The result JSONs record only the commits `1aaa9ac` and `c1fbcc8`, both pinned to rc.6.

The snapshot is now migrated once by BaSyx Go's configuration service 1.1.6 and dumped again (sha256 and provenance in `campaign-runbook.md`).
Marker `v1.2.4, clean`, counts unchanged (40000 / 240000 / 14640000 / 14400000 / 0), 88 foreign keys validated. Columns, foreign keys and indexes are identical to an empty database migrated by the same service.
The restore now fails closed: it checks the marker before it runs, refuses on any `pg_restore` message (a same-version restore prints none), and afterwards compares the dump's foreign keys, the row counts and a schema fingerprint against a sidecar written at snapshot time.

## Campaign `eval-2026-12-15` replaces every curated set

Its MongoDB sets were later replaced by campaign `eval-2026-12-m17` (next section).

All curated result sets now come from one campaign at adapter commit `401bae7` (tag `eval-2026-12-15`), run 2026-12-07/08 on BaSyx Java 2.0.0-milestone-10 and BaSyx Go 1.1.6. The protocol, each block's check and every deviation are in `campaign-runbook.md` (manifest rows 1-8) and in the campaign folder's `README.md`. Before every block the Docker VM held only the idle buildkit container.

| Result set | Status |
|---|---|
| Encoding benchmark | Rerun (blocks B1). Wire sizes unchanged. The +2.5 % publish latency of `+blob` on the medium fixture in the 2026-11-16 set did not recur (+0.2 %). |
| Matrix S1-S9, sinks, observable cell | Rerun (B2), all pass. |
| Event-semantics divergence | Rerun (B3), same outcome per case. |
| Write-path | Rerun (B4a/B4b), now with the PostgreSQL arms on the replica build and BaSyx Go's outbox (c0-c3). Replaces the 2026-09-09 MongoDB arms and the 2026-08-11 PostgreSQL arms (`2ea1fcf`). Each write-path arm is one stack start. The replica's commit fsync on the disk it shares with BaSyx' database is the likely mechanism of most of the PostgreSQL adapter cost at low concurrency (diagnosis in the campaign folder, `diag-c2-n2/FINDING.md`). |
| Ordering defect counts | Rerun (B5). Replaces the 2026-11-16 sets as the source of the summary ordering table. The MQTT table now counts the baseline's rejected publishes. |
| Commit-to-broker latency, rename/delete, PCN, size axis | Rerun (B6a, B6b, B6c, B7). Unlike the write path, these PostgreSQL cells use one stack start per repeat. PCN L-off start 4 was replaced by its rerun under the rule fixed before the campaign. Replaces the 2026-08-14 and 2026-09-10 sets and the 2026-11-16 tag run. |

The sections above this one describe the earlier sets and stay as history. Their statements about which figures are reported applied until this campaign.

## Campaign `eval-2026-12-m17` replaces the MongoDB sets

The MongoDB half of `eval-2026-12-15` was rerun on BaSyx Java 2.0.0-milestone-17 as campaign `eval-2026-12-m17` at adapter commit `8b77ce4` (tag `eval-2026-12-m17`), 2026-12-12.
Between `401bae7` and `8b77ce4` only the harness and its configuration changed: the BaSyx Java pin, the Spring Boot 4 variable names `SPRING_MONGODB_*`, the MQTT topic of the ordering arm, the rejected-publish log wording, `TestBasyxJavaPreflight` and the transport cells. `git diff eval-2026-12-15 eval-2026-12-m17 -- cmd internal ':!internal/itest'` touches only `cmd/importer/roundtrip_integration_test.go`. The PostgreSQL sets (BaSyx Go 1.1.6) therefore stay on `eval-2026-12-15` unchanged.
Protocol, blocks and deviations are in `campaign-runbook.md` (manifest of `eval-2026-12-m17`) and in the campaign folder's `README.md`. Before every block the Docker VM held only the idle buildkit container.

| Result set | Status |
|---|---|
| Matrix S1-S9 on MongoDB, transport cells, observable cell, sink smokes | Rerun (B2-mongo, 10 blocks incl. `TestBasyxJavaPreflight`), all pass. Four further BaSyx Java tests outside the queue pass as well. |
| Event-semantics divergence | Rerun (B3), same outcome per case. Only ids, timestamps and the key order of BaSyx' `SME_UPDATED` payload differ. |
| Write-path, MongoDB arms | Rerun (B4a), replaces the `eval-2026-12-15` MongoDB arms. The write-path snapshot is the one BaSyx Java milestone-10 seeded on 2026-11-20 (deviation 1). In-band publication now costs the client far more than capture: `C2b-C1` has the lower p50 and higher throughput at all six levels with no overlap. Capture against no eventing (`C2b-C0`) costs -0.2 to +9.4 % p50 and 0.9 to 13.3 % throughput, with the p50 ranges overlapping at five of six levels. |
| Ordering defect counts, MongoDB | Rerun (B5), replaces the `eval-2026-12-15` sets as the source of the summary ordering table. B5-mongo-kafka-c2b is the second rerun, curated under a rule fixed before any rerun number was read. The adapter arm is clean in every cell of the two summary-table sets (`mongo-kafka-c2b`, `mongo-mqtt-c2b`). `mongo-kafka-c2a` stays the degraded diagnostic. In those two sets the in-request baseline loses 189-248 of 500 values at N=2 and 322-399 from N=5 (medians), and over MQTT it shows inversions from N=5 in 2 of 5 sweeps. |
| Commit-to-broker latency, MongoDB (c2b, c2a, bridge, rename/delete, size axis) | Rerun (B6a, B7 on reseeded milestone-17 snapshots), replaces the `eval-2026-12-15` MongoDB sets. On Kafka, BaSyx' in-request arm has a p50 of about 6 ms at N=1, above the adapter's 1.4-1.6 ms, and the closed-loop write rate is lower than on milestone-10. An explanatory control outside the campaign ties this to the BaSyx producer's `linger.ms` of 5 ms (`basyx-java-linger-control-results.md`). The adapter arm is clean in the c2b sets and the size axis, and the bridge arm is clean. `mongo-kafka-c2a` and its rename/delete sets stay the degraded diagnostic. |

Until the next campaign, `eval-2026-12-15` held the reported PostgreSQL numbers, `eval-2026-12-m17` the MongoDB numbers. The reports stated both campaigns in their run constants.

## Campaign `eval-2026-12-16` on a dedicated host replaces every curated set

All curated result sets now come from campaign `eval-2026-12-16` at adapter commit `02144bf` (element-granular events), both backends, BaSyx Go 1.1.6 and BaSyx Java 2.0.0-milestone-17. It ran on 2026-12-17/18 on a dedicated Linux host (2 x 16 cores, 251 GiB, local NVMe SSD) with the host's other containers stopped and a monitor that found no other container with CPU load, checked every 5 s. Every block of the main queue ended green at its first run. Protocol, diagnostic blocks and deviations are in `campaign-runbook.md` (manifest of `eval-2026-12-16`). A first run of the same campaign on a laptop's Docker VM is superseded and stays in git history.

| Result set | Status |
|---|---|
| Encoding benchmark | Rerun (B1). Wire sizes unchanged. Without the Docker VM's network the large fixture's publish latency has no 46 ms floor, and `json+blob` costs a measurable 41-128 µs there. |
| Matrix, observable cell, sink smokes | Rerun (B2), all pass. |
| Event-semantics divergence | Rerun (B3), same outcome per case. |
| Write-path | Rerun (B4a/B4b). At N=1 a write without eventing takes 2.3 (MongoDB) to 3.7 (PostgreSQL) times less time than on the laptop (p50 1.91 against 4.30 ms, 0.84 against 3.15 ms). The adapter's PostgreSQL cost falls to a fraction of a millisecond, and the two-level PostgreSQL latency of the laptop does not reproduce (diagnostic blocks D2-D4). |
| Ordering defect counts, MongoDB | Rerun (B5), the source of the summary ordering table. The adapter arm is clean in the two summary-table sets. |
| Commit-to-broker latency, rename/delete, PCN, size axis | Rerun (B6a, B6b, B6c, B7). In the closed-loop sweeps the writers outpace the adapter on PostgreSQL, in most MongoDB cells from N=10 and in the MongoDB 200 kB cells already at N=1, so those latencies measure queue wait and the notes read them by capacity. The fixed-rate PCN cells stay below capacity. |

## Where each result set lives

| Result set | Report | Raw results | Run constants |
|---|---|---|---|
| Commit-to-broker latency (both backends, rename/delete, PCN, size axis) | `latency-results.md` (notes in `latency-results-notes.md`) | `latency-results/`, run directories with `wal-<i>.txt` in `../ordering/results/` | embedded in the report, `../ordering/results/RUN-CONSTANTS.md` |
| Ordering defect counts, MongoDB | `ordering-results.md` | `../ordering/results/` | `../ordering/results/RUN-CONSTANTS.md` |
| Event-semantics divergence | `semantics-divergence-generated.md` | harness-written, overwritten | `semantics-divergence-measured.md` |
| Write-path | `writepath-results.md` | `writepath-results/` | embedded in the report |
| Encoding benchmark | `encoding-results.md` (current), `encoding-results-20260811.md` (earlier revision, publish latency) | `encoding-results/`, `encoding-results-20260811/` | embedded in the report |
