# Commit-to-broker event latency

**Generated — do not hand-edit.** Rendered by `ordering.RenderLatencyReport` via `TestRenderLatencyReport`.

## What is measured

The write-path evaluation measures what the adapter *costs BaSyx*. This measures what the adapter itself *takes*: the interval between a commit landing in the database log and the corresponding event reaching the broker. Taking publication off the request path is only worth having if what replaces it arrives in time, and that is the question the defect counters do not answer.

Concretely: **broker arrival minus arrival at a minimal independent reader of the database log**, both stamped with `time.Now()` in the harness process. Both readers live in that one process, so the difference is free of clock skew by construction. The database's own commit timestamp is *not* subtracted from a broker-side one: those are two foreign clocks and nothing reconciles them.

### Three limits, stated up front

1. **It under-reports.** The ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. `Reader lag` bounds it — the gap between host receipt and the database's own commit instant — but that gap also contains the host-to-database clock offset and cannot be separated from it, so it is a bound and not a correction.
2. **Negative samples are real, not noise.** BaSyx' repository features publish inside the request, so an event can reach the broker before the commit is readable from the log at all. Samples are kept signed; clamping at zero would erase exactly the in-request publisher's head start, which is a finding and not an artefact.
3. **Ack semantics differ by transport.** MQTT runs are pinned to QoS 0 to match what BaSyx Java publishes at, and QoS 0 returns on handoff rather than on ack. A Kafka figure and an MQTT figure are therefore not the same quantity, and the comparison to draw is between arms within a transport, never across transports.

### Which cell compares the arms

**N=1 is the comparison.** There both arms deliver every committed value, so the two percentile columns describe the same population and the difference between them is the mechanism — what it costs to publish from the log rather than from inside the request.

**At N=10 only the adapter's figure is interpretable.** The in-request arm loses most of its events there, so its distribution is over survivors — and the survivors are not a random sample. A re-read publisher publishes whatever the read returned, which is the value of whichever write committed last before that read; the events that survive are therefore systematically the ones whose commit was most recent, i.e. the fast ones. Its N=10 latency is biased low by an amount the data cannot recover. Read that row as *behaviour under load for the arm that delivered everything*, not as a comparison.

### What is not measured

The decomposition below is the adapter's own *pipeline* time — what a change costs once its log record is in hand — and it does not include the wait between the commit and the adapter pulling the record from the log. That wait is upstream of the spans (in the database log the source pulls from, which the adapter does not control), so the end-to-end figure above and the sum of the spans can differ by exactly that upstream delay. The spans are also host-clock time *inside the adapter container*; the end-to-end figures are host-clock time in the harness process, so the two are compared by shape, not subtracted.

## Run constants

| Constant | Value |
|---|---|
| Dataset | synthetic, 40000 shells / 240000 submodels (seed-snapshot 'synthetic'), probe element OrderingProbe (xs:long) on urn:synthetic:writepath:submodel:000009:00 |
| Submodel size | ~8.8 kB p50 (generator default; the size axis is tracked separately) |
| Container limits | BaSyx 4 CPU / 4 GiB, database 4 CPU / 8 GiB, Kafka 2 CPU / 2 GiB, adapter 2 CPU / 1 GiB |
| BaSyx Java | 2.0.0-milestone-10 |
| BaSyx Go | 1.0.0-rc.6 |
| Adapter commit | 55c149f (pipeline span instrumentation: commit-id join via the oplog clusterTime, spans collected from stderr) |

## mongo-kafka-c2a (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1.9 ms (1.6–2.2) | 3.6 ms (3.0–3.7) | 5.8 ms (4.6–6.2) | 1 | 0 | 3.7 ms (3.6–4.3) |
| 1 | basyx | 5 | 2500 | 1.2 ms (0.8–2.1) | 2.6 ms (2.1–3.4) | 4.7 ms (4.0–6.2) | 2 | 0 | 3.7 ms (3.6–4.3) |
| 10 | adapter | 5 | 136 | 7.9 ms (3.7–17.3) | 78.4 ms (21.4–203.0) | 78.4 ms (31.1–203.0) | 5 | 2364 | 8.9 ms (8.3–9.7) |
| 10 | basyx | 5 | 717 | -5.8 ms (-6.2–-4.9) | -2.2 ms (-2.6–43.7) | 1.7 ms (-1.0–52.4) | 694 | 1783 | 8.9 ms (8.3–9.7) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 2.2% (2.1–2.3%) |
| reconstruct | 2500 | 1.1 ms (1.0–1.3) | 57.7% (48.8–59.7%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.7% (0.6–0.8%) |
| publish | 2500 | 0.4 ms (0.4–0.7) | 21.9% (20.7–28.2%) |
| store | 2500 | 0.3 ms (0.3–0.5) | 17.4% (16.8–20.2%) |
Matched commits 2500; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.3% (1.2–1.4%) |
| reconstruct | 2500 | 1.1 ms (1.0–1.6) | 53.6% (48.6–56.3%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 4.3% (2.7–6.4%) |
| publish | 2500 | 0.5 ms (0.4–0.7) | 21.3% (20.8–22.5%) |
| store | 2500 | 0.4 ms (0.4–0.7) | 19.6% (18.9–21.2%) |
Matched commits 2500; unmatched 0; orphan spans 0.

## mongo-kafka-c2b (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1.8 ms (1.7–2.1) | 3.1 ms (2.8–3.3) | 4.2 ms (3.8–6.1) | 0 | 0 | 3.9 ms (3.9–4.1) |
| 1 | basyx | 5 | 2500 | 1.3 ms (1.1–1.9) | 2.1 ms (2.0–3.1) | 3.7 ms (3.0–6.0) | 1 | 0 | 3.9 ms (3.9–4.1) |
| 10 | adapter | 5 | 2500 | 147.9 ms (96.2–201.6) | 206.0 ms (114.3–243.1) | 209.9 ms (116.1–262.1) | 5 | 0 | 9.1 ms (8.9–10.2) |
| 10 | basyx | 5 | 690 | -6.2 ms (-6.8–-5.2) | -2.6 ms (-3.2–34.8) | -1.3 ms (-2.0–57.4) | 667 | 1810 | 9.1 ms (8.9–10.2) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 2.3% (2.3–2.4%) |
| reconstruct | 2500 | 1.0 ms (1.0–1.1) | 57.5% (49.8–58.7%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.7% (0.6–0.8%) |
| publish | 2500 | 0.4 ms (0.4–0.6) | 22.0% (21.5–27.2%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 17.4% (16.8–20.1%) |
Matched commits 2500; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.3% (1.2–1.4%) |
| reconstruct | 2500 | 1.1 ms (1.1–1.6) | 53.9% (44.1–55.8%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 3.8% (3.0–9.4%) |
| publish | 2500 | 0.5 ms (0.4–0.8) | 21.5% (21.1–23.6%) |
| store | 2500 | 0.4 ms (0.4–0.8) | 19.5% (18.8–21.7%) |
Matched commits 2500; unmatched 0; orphan spans 0.

## postgres-kafka (postgresql, kafka)

5 repeat(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 140.6 ms (52.0–296.3) | 237.2 ms (96.1–501.1) | 239.3 ms (100.1–505.1) | 0 | 0 | 2.2 ms (2.1–2.4) |
| 10 | adapter | 5 | 2500 | 779.2 ms (749.6–788.3) | 1132.7 ms (1073.5–1159.5) | 1161.8 ms (1098.8–1192.2) | 0 | 0 | 2.6 ms (2.4–2.7) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| reconstruct | 2500 | 0.8 ms (0.7–0.9) | 13.5% (12.0–16.2%) |
| handoff | 2500 | 4.3 ms (4.2–4.5) | 68.0% (66.6–70.0%) |
| publish | 2500 | 0.6 ms (0.6–0.8) | 10.6% (10.2–12.1%) |
| store | 2500 | 0.4 ms (0.3–0.5) | 6.6% (6.3–7.9%) |
Matched commits 2500; unmatched 0; orphan spans 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the database commit instant.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| reconstruct | 2500 | 0.8 ms (0.7–0.8) | 13.6% (13.0–14.1%) |
| handoff | 2500 | 4.5 ms (4.4–4.7) | 69.9% (67.5–71.3%) |
| publish | 2500 | 0.6 ms (0.6–0.8) | 10.0% (9.3–11.7%) |
| store | 2500 | 0.3 ms (0.3–0.5) | 6.2% (5.8–7.9%) |
Matched commits 2500; unmatched 0; orphan spans 0.

## Notes

All three arms re-run on 2026-08-14 with the pipeline span instrumentation in place; span decomposition added. Session replaces the 2026-08-13 numbers, which predate the instrumentation.
