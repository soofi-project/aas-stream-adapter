#!/usr/bin/env bash
# run.sh <label> <tree>: one mongo-kafka-c2b ordering run (CONC 1,10, REPEATS=3), capturing the producer config.
set -uo pipefail
label=$1; tree=$2; D=${WORKDIR}/campaign-eval-2026-12-m17-ctl-linger/$label; mkdir -p $D/results
export SNAPSHOT_DIR=${WORKDIR}/eval-snapshots-m17
( cd $tree && git log --oneline -1 > $D/head.txt && git diff --stat >> $D/head.txt; docker stats --no-stream --format '{{.Name}} {{.CPUPerc}}' >> $D/head.txt )
( for i in $(seq 1 120); do docker logs aas-environment 2>&1 | grep -A80 "ProducerConfig values" | grep -E "linger.ms|batch.size|acks|enable.idempotence|client.id" > $D/producer-config.txt && [[ -s $D/producer-config.txt ]] && break; sleep 10; done ) &
w=$!
cd $tree && CAMPAIGN_ALLOW_UNTAGGED=1 REPEATS=3 ORDERING_OUT=$D/results evaluation/compose/run-ordering.sh mongo-kafka-c2b urn:synthetic:writepath:submodel:000009:00 > $D/run.log 2>&1
echo "$label rc=$?"
kill $w 2>/dev/null; wait $w 2>/dev/null
cat $D/producer-config.txt
