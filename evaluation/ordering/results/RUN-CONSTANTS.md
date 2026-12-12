# Ordering run — recorded constants

Recorded alongside the numbers so the run is reproducible, the way the
write-path results do it (`../../docs/writepath-results.md`). `README.md` in
this directory is re-rendered on every run; this file is hand-maintained.

## Result files

| File / directory | Run | Adapter commit |
|---|---|---|
| `mongo-kafka_20260810T091905Z.json` | Kafka arm, first successful sweep (2026-08-10) | `e39737e` — main at `6fc851f` plus two local fixes (see below) |
| `mongo-mqtt_20260810T122152Z.json` | MQTT arm, first successful sweep (2026-08-10) | `e39737e` — same image tag as the Kafka arm |
| `mongo-kafka-c2b_20260813T073652Z/` | pre-image arm, defect-count sweeps, latency pass superseded by 2026-08-14 (2026-08-13) | `b2e2f69` |
| `mongo-kafka-c2a_20260813T074459Z/` | no-pre-image arm, defect-count sweeps, latency pass superseded by 2026-08-14 (2026-08-13) | `b2e2f69` |
| `mongo-kafka-c2b_20260814T130737Z/` | pre-image arm, latency runs (2026-08-14) | `8a32e7d` |
| `mongo-kafka-c2a_20260814T131559Z/` | no-pre-image arm, latency runs (2026-08-14) | `8a32e7d` |
| `postgres-kafka_20260814T185550Z/` | PostgreSQL arm, latency runs (2026-08-14) | `a8062d9` |
| `mongo-kafka-c2b_20261116T103059Z/` | pre-image arm, six levels (1, 2, 5, 10, 20, 50), 5 repeats, 500 ops (2026-11-16) | `1aaa9ac` (tag `eval-2026-11`, run from a worktree) |
| `mongo-mqtt-c2b_20261116T104447Z/` | pre-image arm over MQTT, same protocol, adapter pinned to QoS 0 (2026-11-16) | `1aaa9ac` |
| `mongo-kafka-c2a_20261116T105840Z/` | no-pre-image arm, same protocol (2026-11-16) | `1aaa9ac` |
| `mongo-kafka-c2b_20261116T122508Z/` | pre-image arm, commit-to-broker latency at N=1 and N=10, 5 repeats, 500 ops, only three idle containers live on the host (2026-11-16, 13:25) | `1aaa9ac` |
| `mongo-kafka-c2b_20261212T034327Z/` | pre-image arm, six levels (1, 2, 5, 10, 20, 50), 5 repeats, 500 ops, campaign `eval-2026-12-m17` block B5, second rerun (`campaign-eval-2026-12-m17-b5rerun2`, 2026-12-12), see the note below | `8b77ce4` (tag `eval-2026-12-m17`) |
| `mongo-mqtt-c2b_20261212T004457Z/` | pre-image arm over MQTT, same protocol, adapter pinned to QoS 1 by the overlay, BaSyx at Paho's default 1. BaSyx milestone-17 publishes a value PATCH on `.../submodelElements/OrderingProbe/value/updated` (observed live), which this set subscribes to. Block B5 (2026-12-12) | `8b77ce4` |
| `mongo-kafka-c2a_20261212T003126Z/` | no-pre-image arm, same protocol, block B5 (2026-12-12) | `8b77ce4` |
| `mongo-kafka-c2b_20261212T011214Z/` | commit-to-broker latency at N=1 and N=10, block B6a-lat | `8b77ce4` |
| `mongo-kafka-c2a_20261212T012013Z/` | no-pre-image arm, latency at N=1 and N=10, block B6a-lat | `8b77ce4` |
| `mongo-kafka-c2b-bridge_20261212T012946Z/` | latency with `cmd/bridge` as third arm, block B6a-lat | `8b77ce4` |
| `mongo-kafka-c2b-rename_20261212T023255Z/` | #199 rename at 1, 2, 5, 10, 20, 50, 500 ops, block B6a-f199 | `8b77ce4` |
| `mongo-kafka-c2b-delete_20261212T024633Z/` | #199 delete, same protocol, block B6a-f199 | `8b77ce4` |
| `mongo-kafka-c2a-rename_20261212T030003Z/` | #199 rename, no-pre-image arm (degraded), block B6a-f199 | `8b77ce4` |
| `mongo-kafka-c2a-delete_20261212T031341Z/` | #199 delete, no-pre-image arm (degraded), block B6a-f199 | `8b77ce4` |
| `mongo-kafka-c2b-8.8k_20261212T014237Z/` | size axis, MongoDB top-level, axis-8.8k reseeded on milestone-17, block B7 | `8b77ce4` |
| `mongo-kafka-c2b-nested-8.8k_20261212T015005Z/` | size axis, MongoDB nested, axis-8.8k, block B7 | `8b77ce4` |
| `mongo-kafka-c2b-50k_20261212T015740Z/` | size axis, MongoDB top-level, axis-50k, block B7 | `8b77ce4` |
| `mongo-kafka-c2b-nested-50k_20261212T020518Z/` | size axis, MongoDB nested, axis-50k, block B7 | `8b77ce4` |
| `mongo-kafka-c2b-200k_20261212T021320Z/` | size axis, MongoDB top-level, axis-200k, block B7 | `8b77ce4` |
| `mongo-kafka-c2b-nested-200k_20261212T022214Z/` | size axis, MongoDB nested, axis-200k, block B7 | `8b77ce4` |
| `postgres-kafka_20261207T210246Z/` | PostgreSQL latency at N=1 and N=10, 5 stack starts with `wal-<i>.txt`, block B6b-lat | `401bae7` |
| `postgres-kafka-rename_20261207T214544Z/` | #199 rename on PostgreSQL, 5 stack starts, block B6b-f199 | `401bae7` |
| `postgres-kafka-delete_20261207T223435Z/` | #199 delete on PostgreSQL, 5 stack starts, block B6b-f199 | `401bae7` |
| `postgres-kafka-pcn-r30-100_20261207T200809Z/` | PCN L-off (adapter alone) at 30/100 writes/s, K=10, 5 stack starts: starts 1-3 and 5 of block B6c-pcn-loff plus the rerun of start 4 (block B6c-pcn-loff-rerun1, 2026-12-08, its `wal-1.txt` renamed `wal-4.txt`, its harness README as `README-rerun1.md`). The missed start 4 and its `wal-4.txt` are in `superseded/` | `401bae7` |
| `postgres-kafka-outbox-pcn-r30-100_20261208T075740Z/` | PCN L-on (adapter and BaSyx Go's outbox on the same commits), same rates, 5 stack starts, block B6c-pcn-lon | `401bae7` |
| `postgres-kafka-8.8k_20261208T001524Z/` | size axis, PostgreSQL top-level, axis-8.8k, 5 stack starts, block B7 | `401bae7` |
| `postgres-kafka-nested-8.8k_20261208T004641Z/` | size axis, PostgreSQL nested, axis-8.8k, 5 stack starts, block B7 | `401bae7` |
| `postgres-kafka-50k_20261208T002437Z/` | size axis, PostgreSQL top-level, axis-50k, 5 stack starts, block B7 | `401bae7` |
| `postgres-kafka-nested-50k_20261208T005552Z/` | size axis, PostgreSQL nested, axis-50k, 5 stack starts, block B7 | `401bae7` |
| `postgres-kafka-200k_20261208T003451Z/` | size axis, PostgreSQL top-level, axis-200k, 5 stack starts, block B7 | `401bae7` |
| `postgres-kafka-nested-200k_20261208T010645Z/` | size axis, PostgreSQL nested, axis-200k, 5 stack starts, block B7 | `401bae7` |

The MongoDB sets of campaign `eval-2026-12-m17` (`8b77ce4`, BaSyx Java 2.0.0-milestone-17, 2026-12-12) replace those of campaign `eval-2026-12-15` (`401bae7`, BaSyx Java 2.0.0-milestone-10, run directories dated 2026-12-07/08), which were removed from this directory and stay in git history. Adapter and bridge code are identical between the two commits. The two pre-image sets `mongo-kafka-c2b_20261212T034327Z` and `mongo-mqtt-c2b_20261212T004457Z` are the source of the paper's `tab:ordering`. With `mongo-kafka-c2a_20261212T003126Z` they are rendered to `../../docs/ordering-results.md`. The campaign's no-pre-image set is a diagnostic that the paper does not quote. In the MQTT set the harness counts the baseline's rejected publishes (BaSyx log lines "Could not send mqtt message", mostly a full QoS 1 in-flight window), which is the table's extra column. In the c2a table the pipeline arm's worst defect count adds `Lost` and `Stale`, which are equal there, so it can exceed the 500 commits.

`mongo-kafka-c2b_20261212T034327Z` is the second rerun of block B5-mongo-kafka-c2b. The block's first run overlapped with `go vet` and `go test` on the host during its first repeat, and the first rerun overlapped with `go vet` during its fourth repeat. Before any rerun number was read, the campaign log fixed that the second rerun is curated unconditionally. The campaign log's only entry stamped inside it (04:50, a subagent computing write rates) is misdated: that work's output files are dated 04:30-04:31, inside the first rerun. No other host work is recorded for the second rerun's window. The first run and the first rerun stay in the campaign folders as raw data (`campaign-runbook.md`, manifest of `eval-2026-12-m17`).

The 2026-11-16 sets stay here as history (`mongo-kafka-c2b_20261116T122508Z` was a latency set and is replaced by the B6a latency runs).

The 2026-11-16 sets were run with `GOFLAGS=-count=1`. A first attempt that day without it produced only 1 (Kafka) and 2 (MQTT) result files instead of 5, because `run-ordering.sh` called `go test` without `-count=1` and Go served the repeats from its test cache while the script still reported "5 measured run(s)". Those partial sets were discarded and `-count=1` is now in the script. The `soofi-agent` stack was live in the Docker VM during the 2026-11-16 runs. During the campaign runs no other container was running (`head.txt` per block).

All rows dated 2026-12-12 without a block name come from campaign `eval-2026-12-m17` (blocks B6a, B7), all rows dated 2026-12-07/08 without a block name from campaign `eval-2026-12-15` (blocks B6b, B6c, B7). The commit-to-broker latency report (`../../docs/latency-results.md`) renders from the B6/B7 run directories above, whose JSONs are copied flat into `../../docs/latency-results/` (the missed PCN start 4 into its `superseded/`). The paragraphs below describe the earlier sets, kept as history.

The 2026-08-14 c2a/c2b and PostgreSQL runs were the curated set the commit-to-
broker latency report (`../../docs/latency-results.md`) rendered from; their
result files were copied into `../../docs/latency-results/`. The report's single
"Adapter commit" constant recorded `a8062d9`, the PostgreSQL run's commit —
between `8a32e7d` (c2a/c2b) and `a8062d9` the only adapter change that affects
what the arms publish is the PostgreSQL identity-index storage move; the
event-pipeline span recorder also changed in that window, but that is
measurement instrumentation, not event content.

Three further PostgreSQL runs exist and are **not** in the curated set:
`postgres-kafka_20260813T080533Z/` and `postgres-kafka_20260813T082928Z/` were
taken mid-session while the numeric and value fixes were landing and were
superseded, and `postgres-kafka_20260814T125512Z/` ran with the identity index
on the container's writable layer — the volume-mounted re-measure at
`a8062d9` replaced it, and the report then cited that earlier
run as its "prior run" while the curated set holds only the replacement. See
`../../docs/measurement-validity.md` for which adapter changes followed each
curated run and why the figures still hold.

The sections below describe the 2026-08-10 mongo-kafka / mongo-mqtt runs in
detail. The later c2a/c2b and PostgreSQL runs reuse the same overlays, limits,
dataset and the restore-then-start sequence (see the *ordering run* section of
`../../compose/README.md`); the PostgreSQL arm swaps MongoDB for PostgreSQL and
BaSyx Java for BaSyx Go, and probes `OrderingProbe` on
`urn:synthetic:writepath:submodel:000009:00` rather than `…:000000:00` (the latency report's run constants at that time were the
authoritative record for it).

## Stack constants

| Constant | Value | Source |
|----------|-------|--------|
| BaSyx Java | `2.0.0-milestone-10` for the sets before campaign `eval-2026-12-m17` (up to 2026-12-07/08), `2.0.0-milestone-17` for the MongoDB sets of `eval-2026-12-m17` (2026-12-12) | `BASYX_VERSION` in `deploy/compose/.env` |
| MongoDB | `8.0.9` | `MONGODB_VERSION` |
| Kafka | `7.9.1` (Confluent cp-kafka, KRaft single-node) | `KAFKA_VERSION` |
| Mosquitto | `2.1.2` (image tag `eclipse-mosquitto:2`) | `MOSQUITTO_VERSION`, version read off the broker log |
| Pre-image retention | `3600 s` | `docker-compose.writepath.preimage-retention.yml` |
| BaSyx limit | 4 CPU / 4 GiB | `docker-compose.writepath.limits.yml` |
| Database limit | 4 CPU / 8 GiB | `docker-compose.writepath.limits.yml` |
| Kafka limit | 2 CPU / 2 GiB | `docker-compose.writepath.limits.yml` |
| Adapter limit | 2 CPU / 1 GiB | `docker-compose.writepath.mongo-adapter.yml` |
| Host headroom | 24 CPUs / 31 GiB in the Docker VM; harness runs on the host | `docker info` |

The MQTT run swaps the broker and nothing else: same BaSyx, same MongoDB, same
limits, same dataset, same probe, same parameters. Mosquitto carries no
resource limit — the limits overlay shapes `kafka`, and the broker was never the
bottleneck in either run.

Same constants as the write-path runs — the two evaluations share the
overlays and the limits on purpose.

## Dataset

Synthetic dataset (`evaluation/dataset/`): **40,000 shells / 240,000
submodels**, idPrefix `urn:synthetic:writepath`, restored from the
`synthetic.mongo.archive.gz` snapshot — the identical dataset and snapshot
the write-path runs measured against. Seeded into an arm brought up with an
empty seed directory (the committed `deploy/compose/aasx/` seed cannot start
the Java stack), adapter started only after the restore.

Probe: element `OrderingProbe` (`xs:long`, created by the harness) on
submodel `urn:synthetic:writepath:submodel:000000:00`.

## Adapter under test

Image `aas-stream-adapter:e39737e` — main at `6fc851f` plus the two bug
fixes this run exposed, merged locally for the build:

- `2494a2a` — kafka sink `BatchSize=1`; without it every event cost
  ~2.1 s (kafka-go default batching) and the first attempt of this run
  collapsed before the gate.
- `2170153` — `fullDocument=whenAvailable` on the submodel/aas sources;
  the first attempt measured the UpdateLookup fetch-time race:
  lost=98 / stale=98 of 100 at concurrency 1.

Once both fixes are merged the measured state is main.

The **same image tag** ran both transports — pinned via `ADAPTER_IMAGE_VERSION`
rather than left to default to the branch HEAD. The two runs are meant to differ
in the broker and in nothing else; a rebuilt adapter binary between them would
have been a second variable, however innocuous the intervening commits.

## Harness parameters

Identical across both runs except for the transport and the topics it implies.

| Parameter | Value |
|---|---|
| `ORDERING_CONFIG` | `mongo-kafka` / `mongo-mqtt` |
| Gate ops / sweep ops per cell | 100 / 500 |
| Concurrency levels | 1, 2, 5, 10, 20, 50 |
| Settle | 15 s |
| Topics (Kafka) | `submodel-events` (BaSyx), `ordering-adapter` (adapter), one partition each |
| Topics (MQTT) | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` (BaSyx, derived from the probe), `ordering-adapter` (adapter) |
| QoS (MQTT) | Adapter pinned to 0 via `SINK_MQTT_QOS`, BaSyx at 1. The pin rested on the premise that BaSyx publishes at 0, which was a misreading: BaSyx sets no QoS, so Paho's default of 1 applies, and the check had subscribed at QoS 0. Corrected in #289: the overlay now pins the adapter to 1, and result sets from then on run both arms at 1 (`../../docs/measurement-validity.md`) |

## Protocol notes

- One run per configuration. The write-path warm-up finding (first sweep is
  JVM warm-up) does not transfer: the ordering metrics are defect counts,
  not latencies, and the sanity gate precedes the sweep.
- The sanity gate settled the open question: after the two fixes it
  passes (both arms all-zero at concurrency 1); the pre-fix attempt is the
  evidence recorded in the two findings above.
- Bring-up per the *ordering run* section of `../../compose/README.md`,
  with the dataset overlay on an empty seed directory and the
  snapshot-restore sequence of `run-arm.sh` (adapter last).
- The MQTT run was preceded by a `down -v`, which drops `mosquitto_data`
  along with the databases. Retained messages persist in that volume, and the
  adapter's checkpoint is retained by design — a surviving one would have made
  the adapter resume from the previous run's stream position.
- MQTT delivered fewer events than commits in the two densest cells (486/500
  at 20 sessions, 455/500 at 50). This was first read as QoS 0 drops. It is
  BaSyx's own client rejecting publishes while its window of QoS 1 publishes
  in flight is full, which BaSyx only logs (#289; these runs did not count
  them). The rendered report states how it bounds those cells' numbers.
