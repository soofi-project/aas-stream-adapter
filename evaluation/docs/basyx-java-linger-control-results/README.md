# Control: BaSyx Java m17 Kafka producer with linger.ms=0 (explanatory only)

Not campaign data. Worktree <workdir>/aas-ctl-linger = 8b77ce4 + worktree.diff (SPRING_APPLICATION_JSON
sets spring.kafka.producer.properties.linger.ms=0 on aas-environment in the ordering Kafka overlay).
Question: does the m17 shift (BaSyx N=1 ~6 ms vs 0.5 on m10, lower write rate, adapter N=10 ~6 vs ~75 ms)
come from kafka-clients 4.x' linger.ms default of 5 ms? Arm mongo-kafka-c2b, CONC 1,10, REPEATS=3,
same invocation as block B6a-lat-mongo-kafka-c2b. Effective config read from the aas-environment log.

## Result (2026-12-12 ~05:25, 3 repeats each, same host, same session)

Effective config (aas-environment log, ProducerConfig): default linger.ms=5, linger0 run linger.ms=0
(acks=-1, enable.idempotence=true, batch.size=16384 in both). Note: default/producer-config.txt is the
default run's; linger0/producer-config.txt was re-read from the live linger0 container (the watcher had
captured the previous container's log first).

| Run | N | write rate (median, writes/s) | adapter p50 (ms) | BaSyx p50 (ms) |
|---|---|---|---|---|
| default (m17 as shipped) | 1 | 87 | 1.4 | 6.1 |
| default | 10 | 712 | 5.6 | 0.0 |
| linger.ms=0 | 1 | 160 | 1.0 | 0.9 |
| linger.ms=0 | 10 | 919 | 80.9 | -5.3 |
| m10 campaign (for reference) | 1 | 165 | 1.2 | 0.5 |
| m10 campaign | 10 | 928 | 74.8 | -5.7 |

Cause level: confirmed by control. The m17 shift on Kafka comes from the BaSyx producer's linger.ms=5
(kafka-clients 4.x default); with linger.ms=0 m17 reproduces the m10 picture.
