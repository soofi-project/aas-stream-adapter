# BaSyx Java producer linger.ms — control run beside campaign eval-2026-12-m17

**Not campaign data.** This is an explanatory control. None of its numbers feed a curated report or a published table, with one exception: the paper quotes the dedicated-host D1 value for BaSyx Java at N=1 with `linger.ms` 0 (0.5 ms, section "Repeat on the dedicated host") to show what the default linger adds.

## Question

On BaSyx Java 2.0.0-milestone-17 the Kafka cells of campaign `eval-2026-12-m17` differ from those of `eval-2026-12-15` (milestone-10).
In block B6a-lat-mongo-kafka-c2b the BaSyx arm's commit-to-broker p50 at N=1 is 5.9 ms on milestone-17 against 0.6 ms on milestone-10.
The closed-loop write rate at N=1 is 87 against 160 writes/s, and the adapter's p50 at N=10 is 6.1 against 77.8 ms.
The MQTT ordering cells do not show the shift in write rate or BaSyx p50 (the campaign folder's `RATES.md`, machine-local).
The control asks whether the BaSyx Kafka producer's `linger.ms` setting accounts for it.

## Setup

- **Tree:** adapter commit `8b77ce4` (tag `eval-2026-12-m17`) plus an uncommitted overlay, [`worktree.diff`](basyx-java-linger-control-results/worktree.diff).
  The overlay sets `SPRING_APPLICATION_JSON` on `aas-environment` in `evaluation/compose/docker-compose.ordering.kafka.yml`, which sets `spring.kafka.producer.properties.linger.ms=0`.
  The adapter and bridge code are those of the campaign.
- **Runs:** two, with [`run.sh`](basyx-java-linger-control-results/run.sh).
  `default` is the tree without the overlay, i.e. milestone-17 as shipped.
  `linger0` is the tree with the overlay.
- **Arm and protocol:** ordering arm `mongo-kafka-c2b`, concurrency 1 and 10 only, 500 ops per cell, 3 repeats on one stack start per run.
  This is the invocation of block B6a-lat-mongo-kafka-c2b with 3 repeats instead of 5, from `CAMPAIGN_ALLOW_UNTAGGED=1` because the tree carries the overlay.
  Snapshots from `<workdir>/eval-snapshots-m17`.
- **Effective producer config**, read from the `aas-environment` log (`ProducerConfig values`, see `producer-config.txt` per run):
  `default` has `linger.ms = 5`, `linger0` has `linger.ms = 0`.
  Both have `acks = -1`, `enable.idempotence = true` and `batch.size = 16384`.
  The `linger0` file was re-read from the live `linger0` container, because the watcher of `run.sh` first captured the log of the previous container.
- **When and where:** 2026-12-12, result files 04:16-04:25 UTC, on the campaign host, after the campaign queue and its B5 reruns.
  `head.txt` of `default` lists only the idle buildkit container.
  `head.txt` of `linger0` also lists the stack of the `default` run (each container under 2 % CPU), which `run-ordering.sh` tears down with `down -v` before it starts.
  Neither the extra BaSyx Java tests nor the gap measurements of that night have files dated inside the control's window.

## Result

Medians over the 3 repeats. The write rate is `ops / duration_sec` per cell, the latencies are the adapter's and BaSyx' commit-to-broker p50 as rendered by `TestRenderLatencyReport` from the run's result files.

| Run | N | Write rate (writes/s) | Adapter p50 (ms) | BaSyx p50 (ms) |
|---|---:|---:|---:|---:|
| `default` (linger.ms 5) | 1 | 87 (81-88) | 1.4 (1.4-1.7) | 6.1 (6.0-6.3) |
| `default` (linger.ms 5) | 10 | 712 (492-713) | 5.6 (5.6-13.7) | 0.0 (0.0-2.7) |
| `linger0` (linger.ms 0) | 1 | 160 (133-163) | 1.0 (1.0-1.6) | 0.9 (0.8-1.5) |
| `linger0` (linger.ms 0) | 10 | 919 (613-944) | 80.9 (80.6-104.8) | -5.3 (-5.6 to -4.8) |

For reference, block B6a-lat-mongo-kafka-c2b of the two campaigns (5 repeats each, medians):

| Campaign | N | Write rate (writes/s) | Adapter p50 (ms) | BaSyx p50 (ms) |
|---|---:|---:|---:|---:|
| `eval-2026-12-m17` (milestone-17) | 1 | 87 | 1.4 | 5.9 |
| `eval-2026-12-m17` (milestone-17) | 10 | 709 | 6.1 | 0.0 |
| `eval-2026-12-15` (milestone-10) | 1 | 160 | 1.2 | 0.6 |
| `eval-2026-12-15` (milestone-10) | 10 | 904 | 77.8 | -5.8 |

The milestone-10 rows are the `eval-2026-12-15` latency cells (`B6a-lat-mongo-kafka-c2b`). The raw README in `basyx-java-linger-control-results/` compares against the milestone-10 ordering cells (B5) instead, so its reference numbers differ slightly.

With `linger.ms=0`, milestone-17 comes close to the milestone-10 cells in the write rate, the BaSyx p50 at N=1 and the adapter's p50 at N=10.
As shipped, it reproduces the milestone-17 campaign cells.
On this control the shift of the Kafka cells follows the BaSyx producer's `linger.ms`.
The control has 3 repeats on one stack start per run and covers only N=1 and N=10 of one arm.

## Repeat on the dedicated host (campaign eval-2026-12-16, blocks D1)

The control was repeated as diagnostic blocks D1-linger-default and D1-linger0 of campaign `eval-2026-12-16` (adapter commit `02144bf`, BaSyx Java 2.0.0-milestone-17) on the dedicated Linux host (2 x 16 cores, 251 GiB, local NVMe SSD) that ran the campaign, on 2026-12-17 after its main queue.
Same arm, protocol and overlay: `mongo-kafka-c2b`, N=1 and N=10, 500 ops per cell, 3 repeats on one stack start per run, and `linger0` adds exactly [`linger0.diff`](basyx-java-linger-control-results/host-linger0/linger0.diff), which is byte-identical to `worktree.diff`.
The producer log states `linger.ms = 5` in `default` and `linger.ms = 0` in `linger0`, both with `acks = -1`, `enable.idempotence = true` and `batch.size = 16384`.

| Run | N | Write rate (writes/s) | Adapter p50 (ms) | BaSyx p50 (ms) |
|---|---:|---:|---:|---:|
| `default` (linger.ms 5) | 1 | 126 (109-130) | 1.3 (1.3-1.5) | 5.5 (5.5-6.0) |
| `default` (linger.ms 5) | 10 | 1169 (844-1221) | 73.6 (42.2-116.2) | 1.8 (1.7-2.1) |
| `linger0` (linger.ms 0) | 1 | 413 (298-419) | 1.3 (1.2-1.3) | 0.5 (0.4-0.8) |
| `linger0` (linger.ms 0) | 10 | 1879 (1086-2498) | 175.1 (109.8-192.6) | -15.7 (-39.9 to -3.8) |

Block B6a-lat-mongo-kafka-c2b of the same campaign on the same host (5 repeats, medians) matches the `default` run in the write rates and BaSyx' p50: 131 and 1197 writes/s, BaSyx p50 5.5 and 1.9 ms at N=1 and N=10. The adapter's p50 is 1.3 ms at N=1 and 108.8 ms at N=10, which lies inside the `default` run's N=10 range of 42-116 ms (queue wait).
On this host too, the BaSyx producer's `linger.ms` sets BaSyx' own commit-to-broker p50 at N=1 (5.5 against 0.5 ms) and the writers' rate (126 against 413 writes/s at N=1).
The adapter's p50 at N=1 does not move (1.3 ms in both runs).
At N=10 the writers outpace the adapter, so its p50 there measures queue wait, and it is larger in the faster `linger0` run.
The BaSyx arm at N=10 loses 278-300 of the 500 values in every run (concurrent writes to one element), and its p50 rests on the 200-222 survivors.
Its negative p50 with `linger.ms = 0` means that those survivors reached the broker before the change stream reported their commit, as in the milestone-10 cells above.

## Where the 5 ms comes from

The `default` run's producer log states `linger.ms = 5`.
According to the campaign log, the milestone-17 image ships kafka-clients 4.4.0 (milestone-10: 3.9.1), whose producer default for `linger.ms` is 5 ms (0 before Kafka 4.0).
Neither BaSyx' `application.properties` nor this repository's compose files set `linger.ms`, so the 5 ms is that default.
BaSyx Java milestone-17 publishes synchronously inside the request (`KafkaSubmodelEventDistributer.java:61`: `template.send(...).get(3, TimeUnit.SECONDS)`), so the linger time is spent on the request thread.
The adapter's own producer does not use these settings.

## Files

The repeat on the dedicated host is in `host-default/` and `host-linger0/`: per run `producer-config.txt` and `results/` with the three result JSONs and the harness README, and in `host-linger0/` the overlay `linger0.diff`.
[`basyx-java-linger-control-results/`](basyx-java-linger-control-results/) holds the control's own `README.md`, `worktree.diff`, `run.sh`, and per run (`default/`, `linger0/`) `head.txt`, `producer-config.txt`, `run.log` and `results/` with the three result JSONs and the harness README.
The raw folder is `<workdir>/campaign-eval-2026-12-m17-ctl-linger` (machine-local).
