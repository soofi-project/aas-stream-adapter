# Commit-to-broker event latency

**Generated — do not hand-edit.** Rendered by `ordering.RenderLatencyReport` via `TestRenderLatencyReport`.

## What is measured

The write-path evaluation measures what the adapter *costs BaSyx*. This measures what the adapter itself *takes*: the interval between a commit landing in the database log and the corresponding event reaching the broker. Taking publication off the request path is only worth having if what replaces it arrives in time, and that is the question the defect counters do not answer.

Concretely: **broker arrival minus arrival at a minimal independent reader of the database log**, both stamped with `time.Now()` in the harness process. Both readers live in that one process, so the difference is free of clock skew by construction. The database's own commit timestamp is *not* subtracted from a broker-side one: those are two foreign clocks and nothing reconciles them.

### Three limits, stated up front

1. **It under-reports.** The ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. `Reader lag` bounds it — the gap between host receipt and the database's own commit instant — but that gap also contains the host-to-database clock offset and cannot be separated from it, so it is a bound and not a correction.
2. **Negative samples are real, not noise.** BaSyx' repository features publish inside the request, so an event can reach the broker before the commit is readable from the log at all. Samples are kept signed; clamping at zero would erase exactly the in-request publisher's head start, which is a finding and not an artefact.
3. **Ack semantics differ by transport.** Both arms publish to MQTT at QoS 1, which is acknowledged once the broker holds the message, while Kafka runs wait for `acks=all`, the replicated write. A Kafka figure and an MQTT figure are therefore not the same quantity, and the comparison to draw is between arms within a transport, never across transports. MQTT sets measured before the campaign of 2026-12 ran the adapter at QoS 0, which returns on handoff (`docs/measurement-validity.md`). Over NATS the adapter publishes through JetStream and waits for the stream's ack, the stored write. Runs on PostgreSQL and over NATS have the adapter arm alone.

### Which cell compares the arms

**N=1 is the comparison.** There both arms deliver every committed value, so the two percentile columns describe the same population and the difference between them is the mechanism — what it costs to publish from the log rather than from inside the request.

**At N=10 only the adapter's figure is interpretable.** The in-request arm loses most of its events there, so its distribution is over survivors — and the survivors are not a random sample. A re-read publisher publishes whatever the read returned, which is the value of whichever write committed last before that read; the events that survive are therefore systematically the ones whose commit was most recent, i.e. the fast ones. Its N=10 latency is biased low by an amount the data cannot recover. Read that row as *behaviour under load for the arm that delivered everything*, not as a comparison.

### What is not measured

The decomposition below is the adapter's own *pipeline* time — what a change costs once its log record is in hand — and it does not include the wait between the commit and the adapter pulling the record from the log. That wait is upstream of the spans (in the database log the source pulls from, which the adapter does not control), so the end-to-end figure above and the sum of the spans can differ by exactly that upstream delay. The spans are also host-clock time *inside the adapter container*; the end-to-end figures are host-clock time in the harness process, so the two are compared by shape, not subtracted.

## Run constants

| Constant | Value |
|---|---|
| Dataset | synthetic, 40000 shells / 240000 submodels (seed-snapshot 'synthetic'; size-axis cells on the axis-8.8k/50k/200k snapshots, 200 shells each, the MongoDB ones seeded on milestone-17). Value sweeps probe OrderingProbe on urn:synthetic:writepath:submodel:000009:00; rename, nested, delete and PCN workloads probe elements of their own, recorded per result file |
| Submodel size | ~8.8 kB p50 (generator default; the per-run sizes of a sweep are recorded in each result file and rendered by the size-axis table) |
| Container limits | BaSyx 4 CPU / 4 GiB, database 4 CPU / 8 GiB, Kafka 2 CPU / 2 GiB, adapter 2 CPU / 1 GiB, adapter replica (PostgreSQL) 4 CPU / 8 GiB; the bridge runs without a limit |
| BaSyx Java | 2.0.0-milestone-17 |
| BaSyx Go | 1.1.6 |
| Adapter commit | 02144bf (tag eval-2026-12-16), both backends |

## mongo-kafka-c2a (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1.3 ms (1.3–1.5) | 2.4 ms (2.2–2.7) | 2.8 ms (2.4–3.2) | 0 | 0 | 1.5 ms (1.5–1.6) |
| 1 | basyx | 5 | 2500 | 5.5 ms (5.5–6.0) | 5.7 ms (5.6–6.3) | 5.8 ms (5.6–6.7) | 0 | 0 | 1.5 ms (1.5–1.6) |
| 10 | adapter | 5 | 145 | 9.4 ms (3.6–18.5) | 83.5 ms (32.6–123.6) | 97.9 ms (45.4–166.0) | 3 | 2355 | 2.8 ms (2.6–2.9) |
| 10 | basyx | 5 | 1102 | 1.8 ms (1.6–2.3) | 4.8 ms (4.6–5.5) | 5.7 ms (5.5–13.3) | 111 | 1398 | 2.8 ms (2.6–2.9) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.3% (1.2–1.4%) |
| reconstruct | 2500 | 0.9 ms (0.9–0.9) | 67.5% (59.4–69.3%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.1% (0.1–0.1%) |
| publish | 2500 | 0.3 ms (0.2–0.4) | 18.5% (17.2–23.1%) |
| store | 2500 | 0.2 ms (0.2–0.3) | 12.5% (12.1–16.1%) |
| **pipeline** | 2500 | 1.3 ms (1.3–1.6) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.0% (0.9–1.1%) |
| reconstruct | 2500 | 0.9 ms (0.8–0.9) | 72.0% (63.3–73.4%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.4% (0.2–1.7%) |
| publish | 2500 | 0.2 ms (0.2–0.2) | 14.9% (13.9–18.7%) |
| store | 2500 | 0.1 ms (0.1–0.2) | 11.7% (11.6–15.3%) |
| **pipeline** | 2500 | 1.2 ms (1.1–1.5) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.2 ms of end-to-end p50 9.4 ms — the decomposition accounts for about 13% of the measured latency; the remaining 8.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a-delete (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 0.5 ms (0.4–0.6) | 0.6 ms (0.5–0.9) | 0.9 ms (0.8–1.0) | 1 | 0 | 1.4 ms (1.4–1.5) |
| 1 | basyx | 5 | 2500 | 5.6 ms (5.5–6.0) | 5.7 ms (5.6–6.5) | 5.8 ms (5.7–7.2) | 0 | 0 | 1.4 ms (1.4–1.5) |
| 2 | adapter | 5 | 1620 | 0.4 ms (0.4–0.6) | 0.7 ms (0.6–0.9) | 1.1 ms (0.9–1.1) | 0 | 880 | 1.5 ms (1.5–1.5) |
| 2 | basyx | 5 | 1356 | 5.4 ms (5.3–5.8) | 5.5 ms (5.5–6.2) | 5.7 ms (5.5–8.7) | 0 | 1144 | 1.5 ms (1.5–1.5) |
| 5 | adapter | 5 | 1182 | 0.4 ms (0.4–1.0) | 1.1 ms (0.9–93.3) | 1.4 ms (1.1–108.8) | 4 | 1318 | 1.6 ms (1.5–1.7) |
| 5 | basyx | 5 | 979 | 4.6 ms (4.5–5.0) | 5.4 ms (5.3–6.0) | 5.5 ms (5.4–7.9) | 0 | 1521 | 1.6 ms (1.5–1.7) |
| 10 | adapter | 5 | 1036 | 0.5 ms (0.4–0.7) | 1.3 ms (1.0–1.9) | 2.0 ms (1.6–2.6) | 2 | 1464 | 1.5 ms (1.5–1.7) |
| 10 | basyx | 5 | 1026 | 3.5 ms (2.9–4.2) | 5.3 ms (4.9–5.6) | 5.7 ms (5.3–7.7) | 6 | 1474 | 1.5 ms (1.5–1.7) |
| 20 | adapter | 5 | 256 | 1.7 ms (0.9–2.1) | 7.4 ms (2.6–15.1) | 14.4 ms (9.3–22.8) | 1 | 2244 | 1.7 ms (1.6–1.7) |
| 20 | basyx | 5 | 956 | 2.5 ms (2.4–2.7) | 5.9 ms (5.7–9.1) | 12.3 ms (8.6–45.8) | 28 | 1544 | 1.7 ms (1.6–1.7) |
| 50 | adapter | 5 | 121 | 21.4 ms (10.7–33.8) | 60.4 ms (39.8–69.3) | 67.4 ms (54.1–80.8) | 0 | 2379 | 1.8 ms (1.8–1.9) |
| 50 | basyx | 5 | 1044 | 2.3 ms (1.9–2.8) | 5.3 ms (5.2–26.4) | 7.4 ms (5.6–66.1) | 54 | 1456 | 1.8 ms (1.8–1.9) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 2.6% (2.0–2.7%) |
| reconstruct | 2500 | 0.1 ms (0.1–0.1) | 13.0% (9.8–13.8%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.3% (0.2–0.3%) |
| publish | 2500 | 0.2 ms (0.2–0.3) | 49.3% (49.0–52.1%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 34.7% (33.9–35.9%) |
| **pipeline** | 2500 | 0.5 ms (0.5–0.7) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 0.5 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 2.3% (2.1–2.4%) |
| reconstruct | 2500 | 0.1 ms (0.1–0.1) | 12.0% (9.9–12.8%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 19.1% (18.3–20.9%) |
| publish | 2500 | 0.2 ms (0.2–0.2) | 38.0% (37.0–38.8%) |
| store | 2500 | 0.1 ms (0.1–0.2) | 28.6% (27.5–29.1%) |
| **pipeline** | 2500 | 0.5 ms (0.4–0.6) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 0.5 ms of end-to-end p50 0.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 2.2% (1.7–2.2%) |
| reconstruct | 2500 | 0.1 ms (0.1–0.1) | 12.5% (8.2–12.7%) |
| handoff | 2500 | 0.2 ms (0.1–0.3) | 23.9% (22.8–29.3%) |
| publish | 2500 | 0.1 ms (0.1–0.2) | 33.5% (32.7–34.0%) |
| store | 2500 | 0.1 ms (0.1–0.2) | 28.1% (27.1–28.6%) |
| **pipeline** | 2500 | 0.5 ms (0.5–0.8) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 0.5 ms of end-to-end p50 0.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 2.1% (1.9–2.2%) |
| reconstruct | 2500 | 0.1 ms (0.0–0.1) | 12.2% (10.1–12.6%) |
| handoff | 2500 | 0.2 ms (0.2–0.2) | 26.0% (24.0–30.8%) |
| publish | 2500 | 0.2 ms (0.1–0.2) | 32.2% (31.0–33.1%) |
| store | 2500 | 0.1 ms (0.1–0.1) | 27.3% (26.2–28.2%) |
| **pipeline** | 2500 | 0.5 ms (0.4–0.6) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 0.5 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.8% (1.6–2.0%) |
| reconstruct | 2500 | 0.1 ms (0.1–0.1) | 10.2% (8.4–11.0%) |
| handoff | 2500 | 0.2 ms (0.2–0.3) | 36.2% (34.2–37.8%) |
| publish | 2500 | 0.2 ms (0.1–0.2) | 28.0% (27.8–28.6%) |
| store | 2500 | 0.1 ms (0.1–0.2) | 23.8% (23.0–24.4%) |
| **pipeline** | 2500 | 0.6 ms (0.5–0.7) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 0.6 ms of end-to-end p50 1.7 ms — the decomposition accounts for about 33% of the measured latency; the remaining 1.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 2.1% (1.8–19.0%) |
| reconstruct | 2327 | 0.1 ms (0.1–0.1) | 9.1% (8.1–10.2%) |
| handoff | 2327 | 0.2 ms (0.2–0.2) | 37.3% (30.6–38.3%) |
| publish | 2327 | 0.1 ms (0.1–0.2) | 27.0% (22.1–27.7%) |
| store | 2327 | 0.1 ms (0.1–0.1) | 22.7% (18.8–23.9%) |
| **pipeline** | 2500 | 0.5 ms (0.5–0.6) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 0.5 ms of end-to-end p50 21.4 ms — the decomposition accounts for about 2% of the measured latency; the remaining 20.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 25; duplicate commit keys 0.

## mongo-kafka-c2a-rename (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1.3 ms (1.3–1.4) | 2.5 ms (2.4–2.7) | 3.0 ms (2.8–3.2) | 0 | 0 | 1.5 ms (1.5–1.6) |
| 1 | basyx | 5 | 2500 | 5.5 ms (5.5–5.9) | 5.7 ms (5.6–6.2) | 5.8 ms (5.7–6.5) | 0 | 0 | 1.5 ms (1.5–1.6) |
| 2 | adapter | 5 | 1478 | 1.1 ms (1.0–1.3) | 2.3 ms (2.1–2.6) | 3.0 ms (2.7–3.4) | 3 | 1022 | 1.8 ms (1.7–1.9) |
| 2 | basyx | 5 | 1305 | 5.1 ms (5.0–5.3) | 5.3 ms (5.1–5.9) | 5.7 ms (5.6–8.2) | 0 | 1195 | 1.8 ms (1.7–1.9) |
| 5 | adapter | 5 | 1005 | 1.9 ms (1.4–2.0) | 5.3 ms (4.9–5.5) | 6.3 ms (5.3–6.4) | 61 | 1495 | 2.3 ms (2.1–2.4) |
| 5 | basyx | 5 | 1047 | 3.7 ms (3.6–3.8) | 4.7 ms (4.6–5.4) | 6.1 ms (5.1–7.6) | 0 | 1453 | 2.3 ms (2.1–2.4) |
| 10 | adapter | 5 | 120 | 17.4 ms (9.2–27.4) | 110.4 ms (94.7–119.8) | 134.1 ms (123.4–156.7) | 3 | 2380 | 2.8 ms (2.6–2.9) |
| 10 | basyx | 5 | 1067 | 1.6 ms (1.5–1.7) | 5.0 ms (4.1–5.0) | 9.4 ms (5.4–13.4) | 148 | 1433 | 2.8 ms (2.6–2.9) |
| 20 | adapter | 5 | 123 | 35.4 ms (25.4–65.9) | 175.2 ms (91.2–262.4) | 186.3 ms (91.2–274.5) | 17 | 2377 | 29.4 ms (7.5–38.4) |
| 20 | basyx | 5 | 1009 | -26.3 ms (-35.5–-3.3) | -3.1 ms (-4.7–5.3) | 2.4 ms (-1.2–29.9) | 935 | 1491 | 29.4 ms (7.5–38.4) |
| 50 | adapter | 5 | 131 | 38.9 ms (-18.1–72.2) | 111.6 ms (64.6–173.0) | 171.8 ms (69.5–346.9) | 37 | 2369 | 72.9 ms (37.6–94.1) |
| 50 | basyx | 5 | 1102 | -66.0 ms (-88.1–-30.5) | -12.7 ms (-19.4–0.3) | -3.5 ms (-7.2–2.8) | 1081 | 1398 | 72.9 ms (37.6–94.1) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2505 | 0.0 ms (0.0–0.0) | 1.4% (1.3–1.5%) |
| reconstruct | 2505 | 0.9 ms (0.9–1.0) | 70.1% (62.3–71.0%) |
| handoff | 2505 | 0.0 ms (0.0–0.0) | 0.1% (0.1–0.1%) |
| publish | 2505 | 0.2 ms (0.2–0.3) | 17.1% (16.6–21.8%) |
| store | 2505 | 0.2 ms (0.2–0.2) | 11.2% (10.8–14.4%) |
| **pipeline** | 2505 | 1.3 ms (1.3–1.5) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2505; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.3% (1.1–1.3%) |
| reconstruct | 2500 | 0.9 ms (0.9–1.0) | 71.3% (68.2–73.4%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.1% (0.1–0.3%) |
| publish | 2500 | 0.2 ms (0.2–0.2) | 15.4% (14.3–17.4%) |
| store | 2500 | 0.2 ms (0.1–0.2) | 12.0% (11.1–13.0%) |
| **pipeline** | 2500 | 1.3 ms (1.2–1.4) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.3 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.2% (1.2–1.3%) |
| reconstruct | 2500 | 1.0 ms (0.9–1.0) | 73.3% (68.8–74.6%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.2% (0.1–0.5%) |
| publish | 2500 | 0.2 ms (0.2–0.2) | 14.3% (13.6–16.8%) |
| store | 2500 | 0.1 ms (0.1–0.2) | 11.1% (10.3–12.7%) |
| **pipeline** | 2500 | 1.3 ms (1.3–1.5) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.3 ms of end-to-end p50 1.9 ms — the decomposition accounts for about 72% of the measured latency; the remaining 0.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.0% (0.9–1.1%) |
| reconstruct | 2500 | 0.9 ms (0.9–1.0) | 72.9% (68.4–75.1%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.7% (0.4–1.3%) |
| publish | 2500 | 0.2 ms (0.1–0.2) | 14.3% (13.3–16.6%) |
| store | 2500 | 0.1 ms (0.1–0.2) | 11.1% (10.2–12.7%) |
| **pipeline** | 2500 | 1.3 ms (1.1–1.4) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.3 ms of end-to-end p50 17.4 ms — the decomposition accounts for about 8% of the measured latency; the remaining 16.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 0.9% (0.9–1.0%) |
| reconstruct | 2500 | 0.9 ms (0.9–0.9) | 71.4% (66.3–74.3%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.7% (0.5–2.3%) |
| publish | 2500 | 0.2 ms (0.1–0.2) | 14.8% (13.4–17.1%) |
| store | 2500 | 0.1 ms (0.1–0.2) | 11.4% (10.8–13.3%) |
| **pipeline** | 2500 | 1.2 ms (1.1–1.4) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.2 ms of end-to-end p50 35.4 ms — the decomposition accounts for about 3% of the measured latency; the remaining 34.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.0% (0.9–1.1%) |
| reconstruct | 2500 | 0.9 ms (0.9–0.9) | 71.2% (69.9–75.1%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 1.2% (0.7–1.7%) |
| publish | 2500 | 0.2 ms (0.1–0.2) | 14.6% (13.1–15.4%) |
| store | 2500 | 0.1 ms (0.1–0.1) | 11.9% (10.2–12.1%) |
| **pipeline** | 2500 | 1.2 ms (1.1–1.3) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.2 ms of end-to-end p50 38.9 ms — the decomposition accounts for about 3% of the measured latency; the remaining 37.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1.3 ms (1.3–1.5) | 2.5 ms (2.5–2.6) | 2.9 ms (2.9–3.1) | 0 | 0 | 1.5 ms (1.4–1.6) |
| 1 | basyx | 5 | 2500 | 5.5 ms (5.5–6.1) | 5.7 ms (5.6–6.4) | 5.8 ms (5.6–6.8) | 0 | 0 | 1.5 ms (1.4–1.6) |
| 10 | adapter | 5 | 2500 | 108.8 ms (23.5–120.8) | 181.4 ms (70.4–193.4) | 184.1 ms (76.0–198.6) | 0 | 0 | 2.9 ms (2.7–3.0) |
| 10 | basyx | 5 | 1056 | 1.9 ms (1.4–2.4) | 4.9 ms (4.5–7.2) | 6.5 ms (5.7–19.1) | 102 | 1444 | 2.9 ms (2.7–3.0) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.3% (1.3–1.4%) |
| reconstruct | 2500 | 0.9 ms (0.9–0.9) | 68.1% (58.7–69.8%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.1% (0.1–0.1%) |
| publish | 2500 | 0.2 ms (0.2–0.4) | 17.9% (16.9–24.4%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 12.7% (11.8–15.6%) |
| **pipeline** | 2500 | 1.3 ms (1.3–1.6) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.0% (0.9–1.1%) |
| reconstruct | 2500 | 0.9 ms (0.8–0.9) | 72.1% (62.8–73.1%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.6% (0.3–2.3%) |
| publish | 2500 | 0.2 ms (0.2–0.2) | 14.5% (14.1–18.7%) |
| store | 2500 | 0.1 ms (0.1–0.2) | 11.9% (11.6–15.3%) |
| **pipeline** | 2500 | 1.3 ms (1.2–1.5) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.3 ms of end-to-end p50 108.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 107.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-200k (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 3240.0 ms (3076.4–3410.3) | 6262.8 ms (5955.0–6328.3) | 6523.5 ms (6231.4–6583.5) | 0 | 0 | 270.5 ms (83.6–341.1) |
| 1 | basyx | 5 | 2500 | -263.3 ms (-333.7–-75.6) | -69.0 ms (-80.6–-0.3) | -13.8 ms (-20.7–5.3) | 2464 | 0 | 270.5 ms (83.6–341.1) |
| 10 | adapter | 5 | 2500 | 3461.7 ms (3111.7–3658.5) | 6435.7 ms (5940.7–6865.0) | 6765.3 ms (6241.4–7153.6) | 3 | 0 | 2034.1 ms (1958.7–2082.1) |
| 10 | basyx | 5 | 1902 | -2124.1 ms (-2160.6–-2081.8) | -237.0 ms (-435.8–-202.1) | -108.7 ms (-182.8–-92.3) | 1902 | 598 | 2034.1 ms (1958.7–2082.1) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.1 ms (0.1–0.1) | 0.9% (0.8–0.9%) |
| reconstruct | 2500 | 19.3 ms (18.7–20.1) | 95.6% (94.8–95.8%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| publish | 2500 | 0.4 ms (0.4–0.5) | 2.3% (2.2–2.8%) |
| store | 2500 | 0.2 ms (0.2–0.3) | 1.3% (1.1–1.5%) |
| **pipeline** | 2500 | 20.4 ms (19.5–21.1) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 20.4 ms of end-to-end p50 3240.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3219.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.1 ms (0.1–0.1) | 0.9% (0.8–0.9%) |
| reconstruct | 2500 | 19.7 ms (18.6–20.7) | 95.3% (94.8–95.5%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| publish | 2500 | 0.5 ms (0.5–0.6) | 2.5% (2.4–2.8%) |
| store | 2500 | 0.2 ms (0.2–0.3) | 1.3% (1.2–1.5%) |
| **pipeline** | 2500 | 20.8 ms (19.6–21.7) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 20.8 ms of end-to-end p50 3461.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3440.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-50k (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 5.6 ms (5.5–5.8) | 7.7 ms (5.9–9.0) | 8.8 ms (6.7–15.3) | 0 | 0 | 1.8 ms (1.7–1.8) |
| 1 | basyx | 5 | 2500 | 5.3 ms (5.3–5.8) | 5.5 ms (5.5–6.3) | 5.7 ms (5.5–6.7) | 0 | 0 | 1.8 ms (1.7–1.8) |
| 10 | adapter | 5 | 2500 | 761.6 ms (725.5–845.1) | 1455.9 ms (1423.3–1478.9) | 1500.9 ms (1465.9–1530.7) | 0 | 0 | 393.9 ms (254.7–415.3) |
| 10 | basyx | 5 | 1307 | -408.7 ms (-453.0–-252.6) | -57.4 ms (-102.1–-35.0) | -15.3 ms (-20.9–-9.9) | 1305 | 1193 | 393.9 ms (254.7–415.3) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 0.9% (0.8–1.0%) |
| reconstruct | 2500 | 5.0 ms (4.9–5.2) | 91.3% (88.1–91.9%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| publish | 2500 | 0.3 ms (0.2–0.4) | 4.7% (4.4–6.6%) |
| store | 2500 | 0.2 ms (0.1–0.2) | 3.0% (2.8–4.4%) |
| **pipeline** | 2500 | 5.5 ms (5.4–5.7) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 5.5 ms of end-to-end p50 5.6 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 0.7% (0.7–0.7%) |
| reconstruct | 2500 | 4.3 ms (4.3–4.3) | 90.8% (89.0–91.3%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.1%) |
| publish | 2500 | 0.2 ms (0.2–0.3) | 4.7% (4.5–5.8%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 3.8% (3.4–4.4%) |
| **pipeline** | 2500 | 4.7 ms (4.7–4.8) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 4.7 ms of end-to-end p50 761.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 756.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-8.8k (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1.2 ms (1.2–1.4) | 2.2 ms (2.2–2.6) | 2.4 ms (2.3–2.8) | 0 | 0 | 1.5 ms (1.5–1.5) |
| 1 | basyx | 5 | 2500 | 5.5 ms (5.4–5.9) | 5.6 ms (5.6–6.3) | 5.8 ms (5.7–6.6) | 0 | 0 | 1.5 ms (1.5–1.5) |
| 10 | adapter | 5 | 2500 | 93.4 ms (65.9–109.3) | 149.8 ms (94.3–176.6) | 153.7 ms (97.1–179.1) | 0 | 0 | 2.7 ms (2.7–2.8) |
| 10 | basyx | 5 | 1100 | 1.9 ms (1.6–2.1) | 5.0 ms (4.8–5.6) | 6.0 ms (5.5–8.2) | 126 | 1400 | 2.7 ms (2.7–2.8) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.2% (1.2–1.4%) |
| reconstruct | 2500 | 0.9 ms (0.9–0.9) | 70.7% (63.4–72.3%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.1% (0.1–0.1%) |
| publish | 2500 | 0.2 ms (0.2–0.3) | 16.2% (15.4–20.7%) |
| store | 2500 | 0.2 ms (0.1–0.2) | 11.7% (11.0–14.4%) |
| **pipeline** | 2500 | 1.2 ms (1.2–1.5) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.2 ms of end-to-end p50 1.2 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.0% (0.9–1.0%) |
| reconstruct | 2500 | 0.8 ms (0.8–0.9) | 73.7% (65.6–75.8%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.3% (0.1–1.2%) |
| publish | 2500 | 0.2 ms (0.1–0.2) | 13.5% (12.8–17.6%) |
| store | 2500 | 0.1 ms (0.1–0.2) | 11.5% (10.4–14.7%) |
| **pipeline** | 2500 | 1.2 ms (1.1–1.3) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.2 ms of end-to-end p50 93.4 ms — the decomposition accounts for about 1% of the measured latency; the remaining 92.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-bridge (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1.4 ms (1.3–1.4) | 2.5 ms (2.4–2.6) | 2.9 ms (2.7–3.0) | 0 | 0 | 1.5 ms (1.5–1.6) |
| 1 | basyx | 5 | 2500 | 5.5 ms (5.4–5.9) | 5.8 ms (5.5–6.2) | 6.1 ms (5.6–6.7) | 0 | 0 | 1.5 ms (1.5–1.6) |
| 1 | bridge | 5 | 2500 | 1.8 ms (1.7–1.8) | 3.4 ms (2.0–3.5) | 3.7 ms (2.3–3.8) | 0 | 0 | 1.5 ms (1.5–1.6) |
| 10 | adapter | 5 | 2500 | 107.8 ms (64.5–120.3) | 179.1 ms (103.9–192.4) | 182.5 ms (106.0–196.6) | 0 | 0 | 3.1 ms (3.0–3.3) |
| 10 | basyx | 5 | 1040 | 1.6 ms (1.4–2.4) | 4.1 ms (3.7–5.7) | 5.6 ms (5.1–16.8) | 134 | 1460 | 3.1 ms (3.0–3.3) |
| 10 | bridge | 5 | 2500 | 226.1 ms (68.5–232.3) | 307.3 ms (147.9–320.0) | 316.7 ms (153.5–328.4) | 0 | 0 | 3.1 ms (3.0–3.3) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.4% (1.4–1.6%) |
| reconstruct | 2500 | 0.9 ms (0.9–1.0) | 70.7% (67.0–72.1%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.1% (0.1–0.1%) |
| publish | 2500 | 0.2 ms (0.2–0.3) | 16.4% (15.2–18.3%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 11.3% (11.0–13.2%) |
| **pipeline** | 2500 | 1.4 ms (1.3–1.5) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.4 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Bridge pipeline decomposition for N=1: **not recorded** — the bridge's span stream was not readable (container log or EVENT_METRICS).

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.0% (0.9–1.1%) |
| reconstruct | 2500 | 0.9 ms (0.9–0.9) | 71.9% (67.9–74.3%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.6% (0.4–1.5%) |
| publish | 2500 | 0.2 ms (0.2–0.2) | 14.6% (13.3–16.6%) |
| store | 2500 | 0.1 ms (0.1–0.2) | 11.7% (11.0–13.0%) |
| **pipeline** | 2500 | 1.2 ms (1.2–1.4) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.2 ms of end-to-end p50 107.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 106.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Bridge pipeline decomposition for N=10: **not recorded** — the bridge's span stream was not readable (container log or EVENT_METRICS).

## mongo-kafka-c2b-delete (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 0.4 ms (0.4–0.5) | 0.6 ms (0.5–0.8) | 0.9 ms (0.7–1.0) | 1 | 0 | 1.4 ms (1.4–1.5) |
| 1 | basyx | 5 | 2500 | 5.5 ms (5.5–6.0) | 5.7 ms (5.6–6.4) | 5.8 ms (5.7–6.6) | 0 | 0 | 1.4 ms (1.4–1.5) |
| 2 | adapter | 5 | 2500 | 0.5 ms (0.4–0.7) | 0.8 ms (0.8–1.2) | 1.2 ms (1.0–2.2) | 5 | 0 | 1.5 ms (1.4–1.6) |
| 2 | basyx | 5 | 1333 | 5.4 ms (5.4–5.8) | 5.6 ms (5.5–6.3) | 5.7 ms (5.6–6.5) | 0 | 1167 | 1.5 ms (1.4–1.6) |
| 5 | adapter | 5 | 2500 | 0.6 ms (0.6–1.1) | 1.3 ms (1.1–2.2) | 1.8 ms (1.4–4.9) | 2 | 0 | 1.6 ms (1.5–1.7) |
| 5 | basyx | 5 | 961 | 4.5 ms (4.4–5.0) | 5.4 ms (5.4–6.0) | 5.5 ms (5.4–9.9) | 0 | 1539 | 1.6 ms (1.5–1.7) |
| 10 | adapter | 5 | 2500 | 0.7 ms (0.5–1.5) | 1.7 ms (1.6–2.8) | 2.9 ms (2.0–21.7) | 0 | 0 | 1.5 ms (1.5–1.7) |
| 10 | basyx | 5 | 1061 | 3.5 ms (3.2–4.0) | 5.4 ms (5.2–5.8) | 12.8 ms (5.6–20.3) | 1 | 1439 | 1.5 ms (1.5–1.7) |
| 20 | adapter | 5 | 2500 | 2.9 ms (1.8–10.9) | 5.7 ms (3.8–17.6) | 11.8 ms (5.0–18.8) | 12 | 0 | 1.6 ms (1.6–1.7) |
| 20 | basyx | 5 | 936 | 2.8 ms (2.3–2.9) | 5.3 ms (5.0–5.9) | 5.7 ms (5.6–35.3) | 36 | 1564 | 1.6 ms (1.6–1.7) |
| 50 | adapter | 5 | 2500 | 57.9 ms (31.5–93.1) | 84.1 ms (37.1–130.2) | 84.7 ms (40.7–135.1) | 0 | 0 | 1.9 ms (1.8–2.0) |
| 50 | basyx | 5 | 1034 | 1.9 ms (1.6–3.1) | 4.9 ms (4.6–61.8) | 5.5 ms (5.1–72.2) | 98 | 1466 | 1.9 ms (1.8–2.0) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 2.6% (2.2–2.8%) |
| reconstruct | 2500 | 0.1 ms (0.1–0.1) | 13.1% (10.5–13.9%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.3% (0.2–0.3%) |
| publish | 2500 | 0.3 ms (0.2–0.3) | 50.0% (49.3–51.2%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 34.1% (33.7–35.8%) |
| **pipeline** | 2500 | 0.5 ms (0.5–0.6) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 0.5 ms of end-to-end p50 0.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 2.1% (1.8–2.2%) |
| reconstruct | 2500 | 0.1 ms (0.1–0.1) | 11.4% (8.9–11.9%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 18.5% (17.1–21.0%) |
| publish | 2500 | 0.2 ms (0.2–0.3) | 37.9% (37.3–39.1%) |
| store | 2500 | 0.2 ms (0.1–0.2) | 30.3% (28.4–30.4%) |
| **pipeline** | 2500 | 0.5 ms (0.5–0.7) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 0.5 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 2.0% (1.6–2.2%) |
| reconstruct | 2500 | 0.1 ms (0.1–0.1) | 11.6% (8.1–12.3%) |
| handoff | 2500 | 0.2 ms (0.1–0.3) | 24.3% (22.6–28.7%) |
| publish | 2500 | 0.2 ms (0.1–0.3) | 33.4% (32.5–34.5%) |
| store | 2500 | 0.1 ms (0.1–0.2) | 28.3% (28.0–29.2%) |
| **pipeline** | 2500 | 0.5 ms (0.5–0.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 0.5 ms of end-to-end p50 0.6 ms — the decomposition accounts for about 79% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.9% (1.8–2.0%) |
| reconstruct | 2500 | 0.1 ms (0.1–0.1) | 11.1% (9.4–12.5%) |
| handoff | 2500 | 0.2 ms (0.1–0.2) | 25.8% (23.2–29.8%) |
| publish | 2500 | 0.1 ms (0.1–0.2) | 32.2% (31.3–33.4%) |
| store | 2500 | 0.1 ms (0.1–0.2) | 28.0% (26.8–30.0%) |
| **pipeline** | 2500 | 0.5 ms (0.5–0.7) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 0.5 ms of end-to-end p50 0.7 ms — the decomposition accounts for about 74% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.8% (1.4–1.9%) |
| reconstruct | 2500 | 0.1 ms (0.0–0.1) | 10.0% (7.7–10.9%) |
| handoff | 2500 | 0.2 ms (0.2–0.3) | 34.0% (32.0–38.9%) |
| publish | 2500 | 0.2 ms (0.1–0.2) | 28.4% (27.3–29.2%) |
| store | 2500 | 0.1 ms (0.1–0.2) | 25.5% (24.3–26.4%) |
| **pipeline** | 2500 | 0.6 ms (0.5–0.8) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 0.6 ms of end-to-end p50 2.9 ms — the decomposition accounts for about 20% of the measured latency; the remaining 2.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.7% (1.4–1.8%) |
| reconstruct | 2500 | 0.1 ms (0.0–0.1) | 9.8% (8.2–10.3%) |
| handoff | 2500 | 0.2 ms (0.2–0.2) | 37.8% (37.2–39.2%) |
| publish | 2500 | 0.2 ms (0.1–0.2) | 27.1% (26.5–27.7%) |
| store | 2500 | 0.1 ms (0.1–0.1) | 23.5% (23.0–24.6%) |
| **pipeline** | 2500 | 0.6 ms (0.5–0.6) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 0.6 ms of end-to-end p50 57.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 57.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 25; duplicate commit keys 0.

## mongo-kafka-c2b-nested-200k (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 803.3 ms (492.2–974.5) | 1511.1 ms (854.8–2101.1) | 1588.1 ms (872.1–2239.0) | 0 | 0 | 4.4 ms (4.3–4.6) |
| 1 | basyx | 5 | 2500 | 5.6 ms (5.5–6.0) | 6.4 ms (6.4–7.1) | 6.9 ms (6.8–7.8) | 1 | 0 | 4.4 ms (4.3–4.6) |
| 10 | adapter | 5 | 2500 | 3152.0 ms (3125.7–3379.7) | 5890.0 ms (5762.2–6093.3) | 6086.7 ms (6039.3–6297.0) | 0 | 0 | 1243.2 ms (792.3–1350.1) |
| 10 | basyx | 5 | 2060 | -1337.6 ms (-1347.0–-798.8) | -203.5 ms (-210.5–-78.4) | -57.9 ms (-68.6–-28.6) | 2056 | 440 | 1243.2 ms (792.3–1350.1) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.1 ms (0.1–0.1) | 0.8% (0.7–0.8%) |
| reconstruct | 2500 | 18.1 ms (18.0–19.6) | 95.7% (94.9–96.0%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| publish | 2500 | 0.4 ms (0.4–0.5) | 2.2% (2.1–2.8%) |
| store | 2500 | 0.2 ms (0.2–0.3) | 1.2% (1.1–1.6%) |
| **pipeline** | 2500 | 19.1 ms (18.7–20.5) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 19.1 ms of end-to-end p50 803.3 ms — the decomposition accounts for about 2% of the measured latency; the remaining 784.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.1 ms (0.1–0.1) | 0.7% (0.7–0.8%) |
| reconstruct | 2500 | 18.6 ms (18.5–19.3) | 95.5% (94.9–95.8%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| publish | 2500 | 0.4 ms (0.4–0.5) | 2.3% (2.3–2.7%) |
| store | 2500 | 0.2 ms (0.2–0.3) | 1.3% (1.1–1.6%) |
| **pipeline** | 2500 | 19.5 ms (19.5–20.3) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 19.5 ms of end-to-end p50 3152.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3132.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-50k (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 5.8 ms (5.7–5.9) | 7.4 ms (6.3–8.2) | 8.8 ms (7.8–9.3) | 0 | 0 | 1.9 ms (1.8–2.0) |
| 1 | basyx | 5 | 2500 | 5.8 ms (5.6–6.2) | 6.0 ms (5.9–6.6) | 6.2 ms (6.0–6.9) | 0 | 0 | 1.9 ms (1.8–2.0) |
| 10 | adapter | 5 | 2500 | 769.3 ms (668.5–900.0) | 1442.7 ms (1284.4–1701.2) | 1497.7 ms (1328.1–1782.8) | 0 | 0 | 173.6 ms (48.2–253.3) |
| 10 | basyx | 5 | 1294 | -168.0 ms (-249.3–-44.6) | -41.9 ms (-46.0–-3.9) | -8.7 ms (-14.1–4.1) | 1287 | 1206 | 173.6 ms (48.2–253.3) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.0% (0.9–1.0%) |
| reconstruct | 2500 | 5.1 ms (5.0–5.2) | 90.0% (86.6–90.7%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.1%) |
| publish | 2500 | 0.3 ms (0.3–0.4) | 5.4% (5.1–7.5%) |
| store | 2500 | 0.2 ms (0.2–0.3) | 3.4% (3.2–4.9%) |
| **pipeline** | 2500 | 5.7 ms (5.6–5.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 5.7 ms of end-to-end p50 5.8 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 0.8% (0.7–0.9%) |
| reconstruct | 2500 | 4.4 ms (4.3–4.8) | 90.5% (86.7–91.0%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.1%) |
| publish | 2500 | 0.2 ms (0.2–0.3) | 4.9% (4.7–7.3%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 3.7% (3.6–5.2%) |
| **pipeline** | 2500 | 5.0 ms (4.7–5.4) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 5.0 ms of end-to-end p50 769.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 764.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-8.8k (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1.3 ms (1.2–1.5) | 2.5 ms (2.3–2.6) | 2.9 ms (2.6–3.0) | 0 | 0 | 1.5 ms (1.3–1.6) |
| 1 | basyx | 5 | 2500 | 5.6 ms (5.6–6.0) | 5.8 ms (5.7–6.2) | 5.9 ms (5.9–6.4) | 0 | 0 | 1.5 ms (1.3–1.6) |
| 10 | adapter | 5 | 2500 | 72.2 ms (8.2–99.9) | 143.9 ms (15.5–157.4) | 146.2 ms (18.8–158.4) | 0 | 0 | 2.7 ms (2.7–2.9) |
| 10 | basyx | 5 | 1085 | 1.6 ms (1.5–2.5) | 5.0 ms (4.4–6.4) | 6.3 ms (5.8–22.8) | 140 | 1415 | 2.7 ms (2.7–2.9) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.4% (1.3–1.5%) |
| reconstruct | 2500 | 0.9 ms (0.9–0.9) | 69.0% (61.3–71.0%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.1% (0.1–0.1%) |
| publish | 2500 | 0.2 ms (0.2–0.4) | 17.0% (16.1–22.5%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 12.5% (11.4–14.8%) |
| **pipeline** | 2500 | 1.3 ms (1.3–1.5) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.0% (1.0–1.1%) |
| reconstruct | 2500 | 0.9 ms (0.9–0.9) | 71.8% (63.8–73.6%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.6% (0.3–1.4%) |
| publish | 2500 | 0.2 ms (0.2–0.2) | 15.1% (13.9–18.7%) |
| store | 2500 | 0.1 ms (0.1–0.2) | 11.6% (11.0–15.1%) |
| **pipeline** | 2500 | 1.2 ms (1.2–1.4) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.2 ms of end-to-end p50 72.2 ms — the decomposition accounts for about 2% of the measured latency; the remaining 71.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-rename (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1.3 ms (1.3–1.6) | 2.5 ms (2.4–2.8) | 2.9 ms (2.5–3.3) | 1 | 0 | 1.5 ms (1.4–1.5) |
| 1 | basyx | 5 | 2500 | 5.6 ms (5.5–6.0) | 5.7 ms (5.6–6.3) | 5.7 ms (5.7–6.6) | 0 | 0 | 1.5 ms (1.4–1.5) |
| 2 | adapter | 5 | 2500 | 1.6 ms (1.6–1.7) | 3.0 ms (2.9–3.1) | 3.8 ms (3.2–3.9) | 0 | 0 | 1.8 ms (1.7–1.8) |
| 2 | basyx | 5 | 1304 | 5.1 ms (5.0–5.4) | 5.5 ms (5.2–5.9) | 5.7 ms (5.5–7.8) | 0 | 1196 | 1.8 ms (1.7–1.8) |
| 5 | adapter | 5 | 2500 | 2.7 ms (2.5–3.0) | 5.0 ms (4.6–5.6) | 5.9 ms (5.0–7.7) | 0 | 0 | 2.3 ms (2.3–2.4) |
| 5 | basyx | 5 | 993 | 3.7 ms (3.6–4.0) | 4.7 ms (4.6–5.8) | 5.8 ms (5.1–7.7) | 0 | 1507 | 2.3 ms (2.3–2.4) |
| 10 | adapter | 5 | 2500 | 107.6 ms (102.2–116.2) | 178.0 ms (166.8–187.1) | 182.7 ms (172.0–189.7) | 0 | 0 | 2.8 ms (2.6–2.9) |
| 10 | basyx | 5 | 1031 | 1.8 ms (1.5–2.2) | 5.0 ms (4.4–5.1) | 6.2 ms (5.8–11.0) | 125 | 1469 | 2.8 ms (2.6–2.9) |
| 20 | adapter | 5 | 2500 | 172.9 ms (155.8–206.2) | 307.7 ms (272.4–332.8) | 317.7 ms (281.3–348.9) | 0 | 0 | 32.6 ms (7.9–40.9) |
| 20 | basyx | 5 | 1058 | -29.1 ms (-38.4–-3.5) | -3.0 ms (-5.1–4.9) | 1.4 ms (1.0–23.2) | 995 | 1442 | 32.6 ms (7.9–40.9) |
| 50 | adapter | 5 | 2500 | 194.1 ms (162.3–233.2) | 325.0 ms (289.0–371.4) | 338.1 ms (299.0–377.5) | 0 | 0 | 92.3 ms (39.0–104.5) |
| 50 | basyx | 5 | 1153 | -87.0 ms (-101.2–-32.3) | -7.5 ms (-17.5–0.4) | -1.6 ms (-2.3–4.8) | 1135 | 1347 | 92.3 ms (39.0–104.5) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2505 | 0.0 ms (0.0–0.0) | 1.5% (1.3–1.5%) |
| reconstruct | 2505 | 0.9 ms (0.9–1.0) | 68.9% (59.6–70.4%) |
| handoff | 2505 | 0.0 ms (0.0–0.0) | 0.1% (0.1–0.1%) |
| publish | 2505 | 0.2 ms (0.2–0.4) | 17.3% (16.7–23.5%) |
| store | 2505 | 0.2 ms (0.2–0.3) | 11.9% (11.3–15.3%) |
| **pipeline** | 2505 | 1.4 ms (1.3–1.7) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.4 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2505; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.3% (1.2–1.4%) |
| reconstruct | 2500 | 0.9 ms (0.9–0.9) | 71.5% (63.2–72.5%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.2% (0.1–0.3%) |
| publish | 2500 | 0.2 ms (0.2–0.3) | 15.6% (14.7–20.2%) |
| store | 2500 | 0.1 ms (0.1–0.2) | 11.4% (10.7–15.3%) |
| **pipeline** | 2500 | 1.3 ms (1.3–1.5) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.3 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 79% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.2% (1.1–1.2%) |
| reconstruct | 2500 | 0.9 ms (0.9–1.0) | 74.2% (65.1–75.6%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.2% (0.1–1.0%) |
| publish | 2500 | 0.2 ms (0.2–0.3) | 13.7% (13.0–17.7%) |
| store | 2500 | 0.1 ms (0.1–0.2) | 10.8% (10.1–15.1%) |
| **pipeline** | 2500 | 1.2 ms (1.2–1.5) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.2 ms of end-to-end p50 2.7 ms — the decomposition accounts for about 45% of the measured latency; the remaining 1.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.0% (1.0–1.0%) |
| reconstruct | 2500 | 0.9 ms (0.9–0.9) | 73.2% (65.5–75.4%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.4% (0.3–1.5%) |
| publish | 2500 | 0.2 ms (0.1–0.2) | 14.1% (13.0–17.6%) |
| store | 2500 | 0.1 ms (0.1–0.2) | 11.2% (10.2–14.4%) |
| **pipeline** | 2500 | 1.2 ms (1.2–1.4) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.2 ms of end-to-end p50 107.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 106.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.0% (0.9–1.0%) |
| reconstruct | 2500 | 0.9 ms (0.9–0.9) | 72.6% (66.4–73.5%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.8% (0.4–1.9%) |
| publish | 2500 | 0.2 ms (0.2–0.2) | 14.2% (14.0–17.0%) |
| store | 2500 | 0.1 ms (0.1–0.2) | 11.9% (11.2–13.7%) |
| **pipeline** | 2500 | 1.2 ms (1.2–1.4) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.2 ms of end-to-end p50 172.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 171.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 0.9% (0.9–1.0%) |
| reconstruct | 2500 | 0.9 ms (0.8–0.9) | 71.4% (67.7–74.1%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 1.1% (0.8–2.1%) |
| publish | 2500 | 0.2 ms (0.1–0.2) | 14.5% (13.2–15.8%) |
| store | 2500 | 0.1 ms (0.1–0.2) | 12.3% (11.1–13.3%) |
| **pipeline** | 2500 | 1.2 ms (1.1–1.3) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.2 ms of end-to-end p50 194.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 192.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 110.9 ms (93.0–135.6) | 164.0 ms (137.6–255.7) | 174.6 ms (150.2–280.3) | 0 | 0 | 0.2 ms (0.2–0.2) |
| 10 | adapter | 5 | 2500 | 166.3 ms (145.2–194.5) | 228.4 ms (209.3–243.6) | 236.6 ms (218.6–258.8) | 0 | 0 | 0.2 ms (0.2–0.2) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.5 ms (0.5–0.6) | 2.1% (2.0–2.4%) |
| reconstruct | 2500 | 0.5 ms (0.5–0.6) | 2.1% (1.9–2.5%) |
| outbox_commit | 2500 | 22.5 ms (18.9–24.6) | 58.0% (56.8–58.1%) |
| drain | 2500 | 11.6 ms (9.3–13.1) | 36.2% (34.9–36.8%) |
| publish | 2500 | 0.2 ms (0.2–0.3) | 1.1% (0.9–1.1%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 0.9% (0.8–1.0%) |
| **pipeline** | 2500 | 39.4 ms (34.4–46.2) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 39.4 ms of end-to-end p50 110.9 ms — the decomposition accounts for about 36% of the measured latency; the remaining 71.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.6 ms (0.5–0.6) | 2.7% (2.7–3.2%) |
| reconstruct | 2500 | 0.6 ms (0.5–0.6) | 3.0% (2.8–3.1%) |
| outbox_commit | 2500 | 25.5 ms (23.7–25.7) | 57.4% (56.7–58.8%) |
| drain | 2500 | 11.7 ms (11.0–13.0) | 34.0% (33.2–35.6%) |
| publish | 2500 | 0.2 ms (0.2–0.2) | 1.2% (1.2–1.3%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 1.1% (1.1–1.1%) |
| **pipeline** | 2500 | 44.9 ms (42.2–46.2) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 44.9 ms of end-to-end p50 166.3 ms — the decomposition accounts for about 27% of the measured latency; the remaining 121.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-200k (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 396.8 ms (381.2–409.4) | 598.5 ms (563.5–622.2) | 609.8 ms (572.2–631.7) | 0 | 0 | 0.2 ms (0.2–0.2) |
| 10 | adapter | 5 | 2500 | 404.6 ms (386.7–437.8) | 652.3 ms (632.3–700.9) | 657.6 ms (643.7–709.4) | 0 | 0 | 0.2 ms (0.2–0.2) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.6 ms (0.6–0.6) | 1.1% (1.0–1.1%) |
| reconstruct | 2500 | 1.4 ms (1.4–1.5) | 2.6% (2.5–2.8%) |
| outbox_commit | 2500 | 57.2 ms (53.2–58.3) | 68.1% (66.8–69.1%) |
| drain | 2500 | 15.3 ms (14.0–15.9) | 27.0% (26.3–28.4%) |
| publish | 2500 | 0.2 ms (0.2–0.2) | 0.5% (0.5–0.5%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 0.4% (0.4–0.5%) |
| **pipeline** | 2500 | 76.6 ms (75.7–78.5) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 76.6 ms of end-to-end p50 396.8 ms — the decomposition accounts for about 19% of the measured latency; the remaining 320.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.6 ms (0.6–0.6) | 1.4% (1.4–1.6%) |
| reconstruct | 2500 | 1.4 ms (1.4–1.4) | 3.7% (3.7–4.1%) |
| outbox_commit | 2500 | 53.0 ms (52.0–56.6) | 66.7% (65.8–67.8%) |
| drain | 2500 | 14.6 ms (14.5–15.6) | 27.0% (26.0–27.4%) |
| publish | 2500 | 0.2 ms (0.2–0.2) | 0.6% (0.6–0.8%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 0.6% (0.5–0.7%) |
| **pipeline** | 2500 | 74.4 ms (73.9–76.5) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 74.4 ms of end-to-end p50 404.6 ms — the decomposition accounts for about 18% of the measured latency; the remaining 330.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-50k (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 167.2 ms (163.2–178.7) | 216.5 ms (212.2–242.7) | 226.5 ms (220.8–259.3) | 0 | 0 | 0.2 ms (0.2–0.2) |
| 10 | adapter | 5 | 2500 | 192.3 ms (168.7–220.7) | 297.6 ms (245.9–321.1) | 308.4 ms (254.6–332.8) | 0 | 0 | 0.2 ms (0.2–0.2) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.6 ms (0.6–0.6) | 1.8% (1.6–1.9%) |
| reconstruct | 2500 | 0.7 ms (0.7–0.7) | 2.2% (1.9–2.3%) |
| outbox_commit | 2500 | 29.6 ms (28.5–32.1) | 60.2% (58.8–61.8%) |
| drain | 2500 | 12.9 ms (12.1–14.7) | 34.5% (33.2–35.6%) |
| publish | 2500 | 0.2 ms (0.2–0.3) | 0.9% (0.7–0.9%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 0.8% (0.6–0.9%) |
| **pipeline** | 2500 | 49.1 ms (47.7–50.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 49.1 ms of end-to-end p50 167.2 ms — the decomposition accounts for about 29% of the measured latency; the remaining 118.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.6 ms (0.5–0.6) | 2.5% (2.2–2.6%) |
| reconstruct | 2500 | 0.7 ms (0.6–0.7) | 3.0% (2.8–3.2%) |
| outbox_commit | 2500 | 29.4 ms (26.4–32.0) | 59.9% (59.1–60.4%) |
| drain | 2500 | 12.5 ms (10.9–14.6) | 32.3% (32.1–34.0%) |
| publish | 2500 | 0.2 ms (0.2–0.2) | 1.1% (1.0–1.2%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 1.0% (0.9–1.0%) |
| **pipeline** | 2500 | 48.0 ms (45.0–54.6) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 48.0 ms of end-to-end p50 192.3 ms — the decomposition accounts for about 25% of the measured latency; the remaining 144.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-8.8k (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 116.5 ms (111.7–126.3) | 166.3 ms (164.3–193.9) | 174.8 ms (170.5–216.7) | 0 | 0 | 0.2 ms (0.2–0.2) |
| 10 | adapter | 5 | 2500 | 172.3 ms (155.3–183.7) | 245.2 ms (231.3–253.1) | 249.8 ms (237.5–258.6) | 0 | 0 | 0.2 ms (0.2–0.2) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.6 ms (0.5–0.6) | 2.0% (1.9–2.3%) |
| reconstruct | 2500 | 0.5 ms (0.5–0.5) | 2.0% (1.9–2.3%) |
| outbox_commit | 2500 | 21.9 ms (19.5–23.8) | 57.4% (56.6–58.8%) |
| drain | 2500 | 11.1 ms (10.6–11.5) | 36.6% (35.8–36.9%) |
| publish | 2500 | 0.2 ms (0.2–0.3) | 1.0% (0.8–1.1%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 0.9% (0.7–1.0%) |
| **pipeline** | 2500 | 40.7 ms (38.7–41.4) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 40.7 ms of end-to-end p50 116.5 ms — the decomposition accounts for about 35% of the measured latency; the remaining 75.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.6 ms (0.5–0.6) | 2.7% (2.5–2.8%) |
| reconstruct | 2500 | 0.6 ms (0.5–0.6) | 2.7% (2.5–2.8%) |
| outbox_commit | 2500 | 25.2 ms (24.1–27.7) | 57.8% (56.6–58.5%) |
| drain | 2500 | 12.3 ms (11.7–12.8) | 34.6% (33.9–35.9%) |
| publish | 2500 | 0.2 ms (0.2–0.2) | 1.3% (1.2–1.4%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 1.1% (1.0–1.1%) |
| **pipeline** | 2500 | 45.1 ms (44.5–46.4) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 45.1 ms of end-to-end p50 172.3 ms — the decomposition accounts for about 26% of the measured latency; the remaining 127.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-delete (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 81.7 ms (48.4–132.9) | 121.3 ms (81.0–231.8) | 131.0 ms (89.2–250.8) | 0 | 0 | 0.2 ms (0.2–0.2) |
| 2 | adapter | 5 | 2500 | 187.2 ms (172.1–207.5) | 257.3 ms (241.0–268.2) | 264.6 ms (247.2–275.8) | 0 | 0 | 0.2 ms (0.2–0.2) |
| 5 | adapter | 5 | 2500 | 163.6 ms (144.1–176.2) | 222.5 ms (208.2–230.5) | 230.2 ms (216.5–234.3) | 0 | 0 | 0.2 ms (0.2–0.2) |
| 10 | adapter | 5 | 2500 | 144.8 ms (132.9–161.6) | 205.3 ms (186.8–228.4) | 223.6 ms (198.1–241.1) | 0 | 0 | 0.2 ms (0.2–0.2) |
| 20 | adapter | 5 | 2500 | 120.8 ms (100.8–129.5) | 174.4 ms (168.4–202.8) | 183.1 ms (178.2–213.7) | 0 | 0 | 0.2 ms (0.2–0.2) |
| 50 | adapter | 5 | 2500 | 47.4 ms (37.6–71.7) | 101.0 ms (66.8–129.6) | 112.5 ms (76.2–137.7) | 0 | 0 | 0.2 ms (0.2–0.2) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.5 ms (0.5–0.6) | 2.5% (2.3–3.1%) |
| reconstruct | 2500 | 0.5 ms (0.5–0.6) | 2.5% (2.2–3.1%) |
| outbox_commit | 2500 | 17.8 ms (11.7–21.4) | 58.8% (56.3–59.7%) |
| drain | 2500 | 8.6 ms (5.9–9.9) | 34.2% (33.2–34.9%) |
| publish | 2500 | 0.2 ms (0.2–0.2) | 1.1% (1.1–1.4%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 1.0% (0.9–1.3%) |
| **pipeline** | 2500 | 31.2 ms (20.5–37.3) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 31.2 ms of end-to-end p50 81.7 ms — the decomposition accounts for about 38% of the measured latency; the remaining 50.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.6 ms (0.6–0.6) | 2.0% (1.8–2.1%) |
| reconstruct | 2500 | 0.5 ms (0.5–0.5) | 1.9% (1.8–2.0%) |
| outbox_commit | 2500 | 27.1 ms (26.5–28.2) | 59.9% (58.7–60.8%) |
| drain | 2500 | 12.1 ms (11.3–13.2) | 34.6% (33.5–36.1%) |
| publish | 2500 | 0.2 ms (0.2–0.2) | 0.9% (0.8–0.9%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 0.7% (0.7–0.8%) |
| **pipeline** | 2500 | 45.1 ms (43.5–47.1) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 45.1 ms of end-to-end p50 187.2 ms — the decomposition accounts for about 24% of the measured latency; the remaining 142.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.6 ms (0.5–0.6) | 2.0% (1.9–2.7%) |
| reconstruct | 2500 | 0.5 ms (0.5–0.5) | 2.0% (2.0–2.6%) |
| outbox_commit | 2500 | 26.5 ms (25.9–28.1) | 61.4% (58.3–63.7%) |
| drain | 2500 | 10.9 ms (10.2–13.3) | 32.7% (30.8–36.2%) |
| publish | 2500 | 0.2 ms (0.2–0.2) | 0.8% (0.7–1.1%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 0.7% (0.7–0.9%) |
| **pipeline** | 2500 | 43.3 ms (42.8–46.3) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 43.3 ms of end-to-end p50 163.6 ms — the decomposition accounts for about 26% of the measured latency; the remaining 120.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.5 ms (0.5–0.6) | 2.5% (2.0–3.3%) |
| reconstruct | 2500 | 0.5 ms (0.5–0.6) | 2.7% (2.3–3.1%) |
| outbox_commit | 2500 | 25.3 ms (20.1–26.2) | 58.7% (57.9–61.8%) |
| drain | 2500 | 10.1 ms (8.7–12.0) | 33.2% (31.2–35.0%) |
| publish | 2500 | 0.2 ms (0.2–0.2) | 1.1% (0.8–1.3%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 1.0% (0.7–1.1%) |
| **pipeline** | 2500 | 41.1 ms (36.7–47.4) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 41.1 ms of end-to-end p50 144.8 ms — the decomposition accounts for about 28% of the measured latency; the remaining 103.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.5 ms (0.5–0.6) | 3.8% (3.2–3.9%) |
| reconstruct | 2500 | 0.5 ms (0.5–0.5) | 3.5% (3.3–3.6%) |
| outbox_commit | 2500 | 20.6 ms (19.8–22.5) | 58.4% (57.4–59.5%) |
| drain | 2500 | 9.0 ms (8.1–9.9) | 31.5% (31.3–33.4%) |
| publish | 2500 | 0.2 ms (0.2–0.2) | 1.5% (1.3–1.6%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 1.3% (1.1–1.3%) |
| **pipeline** | 2500 | 37.2 ms (34.6–39.2) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 37.2 ms of end-to-end p50 120.8 ms — the decomposition accounts for about 31% of the measured latency; the remaining 83.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.5 ms (0.5–0.6) | 6.9% (5.7–7.8%) |
| reconstruct | 2500 | 0.5 ms (0.5–0.5) | 6.5% (5.4–7.2%) |
| outbox_commit | 2500 | 9.0 ms (6.8–13.0) | 53.6% (52.1–56.6%) |
| drain | 2500 | 3.8 ms (2.7–5.6) | 27.7% (26.9–30.4%) |
| publish | 2500 | 0.2 ms (0.2–0.2) | 2.9% (2.3–2.9%) |
| store | 2500 | 0.2 ms (0.1–0.2) | 2.4% (1.9–2.4%) |
| **pipeline** | 2500 | 19.2 ms (13.8–26.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 19.2 ms of end-to-end p50 47.4 ms — the decomposition accounts for about 40% of the measured latency; the remaining 28.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 30; duplicate commit keys 0.

## postgres-kafka-nested-200k (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 376.1 ms (355.6–407.9) | 610.1 ms (557.0–627.9) | 621.6 ms (568.3–639.8) | 0 | 0 | 0.2 ms (0.1–0.2) |
| 10 | adapter | 5 | 2500 | 402.6 ms (391.6–456.3) | 688.9 ms (649.3–724.1) | 697.5 ms (653.3–731.9) | 0 | 0 | 0.2 ms (0.1–0.2) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.6 ms (0.6–0.6) | 1.1% (1.0–1.1%) |
| reconstruct | 2500 | 1.4 ms (1.4–1.4) | 2.7% (2.5–2.8%) |
| outbox_commit | 2500 | 54.4 ms (53.4–58.3) | 68.0% (67.3–68.2%) |
| drain | 2500 | 15.3 ms (13.9–15.8) | 27.5% (26.9–27.9%) |
| publish | 2500 | 0.2 ms (0.2–0.2) | 0.5% (0.5–0.6%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 0.4% (0.4–0.6%) |
| **pipeline** | 2500 | 75.9 ms (71.9–78.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 75.9 ms of end-to-end p50 376.1 ms — the decomposition accounts for about 20% of the measured latency; the remaining 300.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.6 ms (0.6–0.6) | 1.5% (1.4–1.6%) |
| reconstruct | 2500 | 1.5 ms (1.4–1.5) | 3.9% (3.5–3.9%) |
| outbox_commit | 2500 | 56.5 ms (52.0–58.9) | 66.9% (66.4–68.1%) |
| drain | 2500 | 14.5 ms (13.2–16.2) | 26.3% (25.2–27.1%) |
| publish | 2500 | 0.2 ms (0.2–0.2) | 0.7% (0.6–0.8%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 0.6% (0.5–0.7%) |
| **pipeline** | 2500 | 75.9 ms (73.9–81.1) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 75.9 ms of end-to-end p50 402.6 ms — the decomposition accounts for about 19% of the measured latency; the remaining 326.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-50k (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 180.3 ms (149.6–200.5) | 244.7 ms (212.1–257.7) | 251.6 ms (222.2–269.8) | 0 | 0 | 0.2 ms (0.2–0.2) |
| 10 | adapter | 5 | 2500 | 207.4 ms (195.5–235.8) | 325.7 ms (282.6–378.9) | 334.6 ms (288.7–394.6) | 0 | 0 | 0.2 ms (0.2–0.2) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.6 ms (0.5–0.6) | 1.7% (1.7–1.8%) |
| reconstruct | 2500 | 0.7 ms (0.7–0.8) | 2.1% (2.1–2.2%) |
| outbox_commit | 2500 | 31.3 ms (29.2–34.0) | 60.6% (59.6–62.1%) |
| drain | 2500 | 13.2 ms (13.0–14.4) | 34.1% (32.5–35.0%) |
| publish | 2500 | 0.2 ms (0.2–0.2) | 0.8% (0.8–0.8%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 0.7% (0.6–0.8%) |
| **pipeline** | 2500 | 50.6 ms (48.0–52.6) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 50.6 ms of end-to-end p50 180.3 ms — the decomposition accounts for about 28% of the measured latency; the remaining 129.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.6 ms (0.5–0.6) | 2.3% (2.1–2.5%) |
| reconstruct | 2500 | 0.7 ms (0.7–0.7) | 2.9% (2.6–3.1%) |
| outbox_commit | 2500 | 31.9 ms (29.5–33.9) | 60.5% (59.6–61.4%) |
| drain | 2500 | 12.4 ms (11.0–14.5) | 32.2% (31.2–33.5%) |
| publish | 2500 | 0.2 ms (0.2–0.2) | 1.0% (0.9–1.1%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 0.9% (0.8–1.0%) |
| **pipeline** | 2500 | 49.5 ms (48.1–53.7) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 49.5 ms of end-to-end p50 207.4 ms — the decomposition accounts for about 24% of the measured latency; the remaining 157.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-8.8k (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 119.0 ms (112.9–146.8) | 172.2 ms (159.3–191.2) | 176.6 ms (164.5–197.3) | 0 | 0 | 0.2 ms (0.2–0.2) |
| 10 | adapter | 5 | 2500 | 166.3 ms (142.9–175.3) | 239.8 ms (236.8–310.2) | 249.0 ms (239.8–325.5) | 0 | 0 | 0.2 ms (0.2–0.2) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.6 ms (0.5–0.6) | 1.9% (1.7–2.3%) |
| reconstruct | 2500 | 0.5 ms (0.5–0.6) | 2.0% (1.8–2.2%) |
| outbox_commit | 2500 | 23.5 ms (19.2–25.9) | 58.1% (56.6–59.1%) |
| drain | 2500 | 11.6 ms (11.2–13.2) | 36.2% (35.5–37.0%) |
| publish | 2500 | 0.2 ms (0.2–0.3) | 0.9% (0.9–1.1%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 0.7% (0.7–1.0%) |
| **pipeline** | 2500 | 42.3 ms (38.4–46.4) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 42.3 ms of end-to-end p50 119.0 ms — the decomposition accounts for about 36% of the measured latency; the remaining 76.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.6 ms (0.5–0.6) | 2.7% (2.7–2.8%) |
| reconstruct | 2500 | 0.6 ms (0.5–0.6) | 2.7% (2.6–2.9%) |
| outbox_commit | 2500 | 25.7 ms (24.9–26.5) | 57.5% (56.3–58.8%) |
| drain | 2500 | 12.6 ms (11.5–13.7) | 34.8% (33.4–35.5%) |
| publish | 2500 | 0.2 ms (0.2–0.3) | 1.3% (1.2–1.4%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 1.1% (1.0–1.2%) |
| **pipeline** | 2500 | 45.9 ms (42.0–48.6) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 45.9 ms of end-to-end p50 166.3 ms — the decomposition accounts for about 28% of the measured latency; the remaining 120.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-outbox-pcn-r30-100 (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

Fixed write rate per concurrency level: 30, 100 writes/s.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 3.0 ms (3.0–3.0) | 3.8 ms (3.6–3.9) | 13.2 ms (4.2–15.3) | 0 | 0 | 0.4 ms (0.4–0.4) |
| 1 | basyx-outbox | 5 | 2500 | 123.5 ms (108.3–128.2) | 240.2 ms (237.5–244.1) | 251.7 ms (250.4–252.4) | 0 | 0 | 0.4 ms (0.4–0.4) |
| 10 | adapter | 5 | 2500 | 2.2 ms (2.2–2.3) | 3.1 ms (2.7–24.2) | 3.9 ms (3.2–46.3) | 0 | 0 | 0.3 ms (0.3–0.3) |
| 10 | basyx-outbox | 5 | 2500 | 127.3 ms (62.2–133.7) | 242.4 ms (150.4–245.9) | 251.6 ms (167.3–284.4) | 0 | 0 | 0.3 ms (0.3–0.3) |

### Client write time

Time from sending a write to the server's answer, measured by the load generator. It is what a writer pays for the configuration under test, independent of any broker.

Late writes started more than 1ms after their scheduled time because the writer's previous write had not returned. Every write is timed from its send, so a late write's wait is not in these percentiles.

| N | k | Writes | Target rate | Achieved rate | Late | p50 | p95 | p99 |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 5 | 2500 | 30/s | 30.0/s (30.0–30.0) | 0 | 6.8 ms (6.6–7.1) | 9.3 ms (8.8–9.8) | 18.6 ms (9.3–21.5) |
| 10 | 5 | 2500 | 100/s | 100.0/s (100.0–100.0) | 0 | 6.4 ms (6.0–6.4) | 9.1 ms (8.5–20.1) | 10.5 ms (9.4–27.8) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 1.0 ms (1.0–1.0) | 36.4% (35.0–37.1%) |
| reconstruct | 2500 | 0.7 ms (0.7–0.7) | 26.1% (25.5–27.1%) |
| outbox_commit | 2500 | 0.2 ms (0.2–0.2) | 9.9% (8.7–10.9%) |
| drain | 2500 | 0.1 ms (0.1–0.1) | 4.0% (3.8–4.2%) |
| publish | 2500 | 0.4 ms (0.4–0.4) | 15.5% (15.0–15.7%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 8.5% (8.1–9.4%) |
| **pipeline** | 2500 | 2.8 ms (2.7–2.8) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 2.8 ms of end-to-end p50 3.0 ms — the decomposition accounts for about 92% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.8 ms (0.8–0.8) | 36.5% (34.5–37.3%) |
| reconstruct | 2500 | 0.6 ms (0.6–0.6) | 28.3% (27.2–28.7%) |
| outbox_commit | 2500 | 0.2 ms (0.2–0.2) | 9.5% (9.4–14.3%) |
| drain | 2500 | 0.1 ms (0.1–0.1) | 4.8% (4.6–4.9%) |
| publish | 2500 | 0.3 ms (0.2–0.3) | 12.0% (11.5–12.2%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 8.6% (7.6–9.2%) |
| **pipeline** | 2500 | 2.1 ms (2.1–2.2) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 2.1 ms of end-to-end p50 2.2 ms — the decomposition accounts for about 95% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-pcn-r30-100 (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

Fixed write rate per concurrency level: 30, 100 writes/s.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 3.2 ms (3.2–3.2) | 3.8 ms (3.6–4.1) | 5.1 ms (4.1–14.2) | 0 | 0 | 0.4 ms (0.4–0.4) |
| 10 | adapter | 5 | 2500 | 2.3 ms (2.3–2.4) | 2.7 ms (2.7–3.0) | 3.5 ms (3.4–3.8) | 0 | 0 | 0.3 ms (0.3–0.3) |

### Client write time

Time from sending a write to the server's answer, measured by the load generator. It is what a writer pays for the configuration under test, independent of any broker.

Late writes started more than 1ms after their scheduled time because the writer's previous write had not returned. Every write is timed from its send, so a late write's wait is not in these percentiles.

| N | k | Writes | Target rate | Achieved rate | Late | p50 | p95 | p99 |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 5 | 2500 | 30/s | 30.0/s (30.0–30.0) | 0 | 1.7 ms (1.7–1.9) | 2.4 ms (2.3–2.6) | 2.9 ms (2.7–13.0) |
| 10 | 5 | 2500 | 100/s | 100.0/s (100.0–100.0) | 0 | 1.3 ms (1.3–1.3) | 2.0 ms (1.7–2.4) | 2.6 ms (2.5–2.7) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 1.0 ms (1.0–1.1) | 34.1% (32.3–35.8%) |
| reconstruct | 2500 | 0.7 ms (0.7–0.7) | 23.1% (22.1–24.2%) |
| outbox_commit | 2500 | 0.2 ms (0.2–0.2) | 8.1% (7.9–9.5%) |
| drain | 2500 | 0.1 ms (0.1–0.1) | 3.6% (3.5–3.8%) |
| publish | 2500 | 0.5 ms (0.5–0.6) | 18.3% (17.4–19.6%) |
| store | 2500 | 0.4 ms (0.3–0.5) | 12.6% (10.5–13.3%) |
| **pipeline** | 2500 | 3.0 ms (2.9–3.1) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 3.0 ms of end-to-end p50 3.2 ms — the decomposition accounts for about 94% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.8 ms (0.8–0.8) | 34.5% (34.1–34.6%) |
| reconstruct | 2500 | 0.6 ms (0.6–0.6) | 25.8% (24.8–26.4%) |
| outbox_commit | 2500 | 0.2 ms (0.2–0.2) | 8.7% (8.5–9.0%) |
| drain | 2500 | 0.1 ms (0.1–0.1) | 4.3% (4.2–4.4%) |
| publish | 2500 | 0.3 ms (0.3–0.4) | 15.0% (14.8–16.0%) |
| store | 2500 | 0.3 ms (0.2–0.3) | 11.7% (11.0–12.3%) |
| **pipeline** | 2500 | 2.3 ms (2.2–2.3) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 2.3 ms of end-to-end p50 2.3 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-rename (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 103.0 ms (87.9–110.7) | 164.5 ms (139.4–168.6) | 171.9 ms (151.8–192.4) | 0 | 0 | 0.2 ms (0.2–0.2) |
| 2 | adapter | 5 | 2500 | 198.0 ms (197.0–221.5) | 280.4 ms (261.1–314.2) | 284.4 ms (269.3–323.0) | 0 | 0 | 0.2 ms (0.2–0.2) |
| 5 | adapter | 5 | 2500 | 192.4 ms (184.4–208.3) | 253.9 ms (245.0–277.6) | 265.6 ms (250.0–287.1) | 0 | 0 | 0.2 ms (0.2–0.2) |
| 10 | adapter | 5 | 2500 | 141.5 ms (130.3–178.1) | 202.6 ms (186.0–255.7) | 211.2 ms (196.6–264.3) | 0 | 0 | 0.2 ms (0.2–0.2) |
| 20 | adapter | 5 | 2500 | 111.8 ms (90.0–114.8) | 166.0 ms (161.9–180.3) | 174.8 ms (169.5–186.2) | 0 | 0 | 0.2 ms (0.2–0.2) |
| 50 | adapter | 5 | 2500 | 53.7 ms (46.8–62.3) | 97.1 ms (89.7–112.5) | 107.7 ms (101.0–121.7) | 0 | 0 | 0.2 ms (0.2–0.2) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2505 | 0.6 ms (0.5–0.6) | 2.2% (1.9–2.4%) |
| reconstruct | 2505 | 0.6 ms (0.5–0.6) | 2.3% (2.0–2.4%) |
| outbox_commit | 2505 | 20.9 ms (20.1–23.7) | 57.8% (56.4–60.0%) |
| drain | 2505 | 10.7 ms (9.5–12.2) | 35.6% (33.3–37.2%) |
| publish | 2505 | 0.2 ms (0.2–0.3) | 1.1% (0.9–1.3%) |
| store | 2505 | 0.2 ms (0.2–0.2) | 0.9% (0.8–1.0%) |
| **pipeline** | 2505 | 37.5 ms (35.8–42.7) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 37.5 ms of end-to-end p50 103.0 ms — the decomposition accounts for about 36% of the measured latency; the remaining 65.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2505; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.6 ms (0.6–0.6) | 1.8% (1.3–1.9%) |
| reconstruct | 2500 | 0.6 ms (0.6–0.6) | 1.8% (1.5–1.9%) |
| outbox_commit | 2500 | 30.0 ms (28.8–32.8) | 59.5% (59.1–61.4%) |
| drain | 2500 | 13.3 ms (11.8–16.6) | 35.4% (33.4–36.9%) |
| publish | 2500 | 0.2 ms (0.2–0.2) | 0.8% (0.6–0.8%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 0.7% (0.6–0.7%) |
| **pipeline** | 2500 | 48.3 ms (46.8–52.6) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 48.3 ms of end-to-end p50 198.0 ms — the decomposition accounts for about 24% of the measured latency; the remaining 149.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.6 ms (0.6–0.6) | 1.8% (1.7–2.2%) |
| reconstruct | 2500 | 0.6 ms (0.6–0.6) | 1.9% (1.9–2.3%) |
| outbox_commit | 2500 | 28.8 ms (28.2–30.2) | 61.5% (61.2–61.9%) |
| drain | 2500 | 11.7 ms (11.4–12.4) | 33.1% (32.4–33.5%) |
| publish | 2500 | 0.2 ms (0.2–0.2) | 0.7% (0.7–1.0%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 0.6% (0.6–0.9%) |
| **pipeline** | 2500 | 46.1 ms (44.3–47.8) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 46.1 ms of end-to-end p50 192.4 ms — the decomposition accounts for about 24% of the measured latency; the remaining 146.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.5 ms (0.5–0.6) | 2.7% (2.3–3.0%) |
| reconstruct | 2500 | 0.5 ms (0.5–0.6) | 2.8% (2.6–3.0%) |
| outbox_commit | 2500 | 24.4 ms (23.5–28.9) | 59.9% (58.2–60.3%) |
| drain | 2500 | 11.4 ms (9.5–12.6) | 32.8% (31.7–34.4%) |
| publish | 2500 | 0.2 ms (0.2–0.2) | 1.1% (0.9–1.1%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 0.9% (0.8–1.0%) |
| **pipeline** | 2500 | 42.4 ms (39.9–47.2) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 42.4 ms of end-to-end p50 141.5 ms — the decomposition accounts for about 30% of the measured latency; the remaining 99.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.5 ms (0.5–0.6) | 3.8% (3.5–3.9%) |
| reconstruct | 2500 | 0.5 ms (0.5–0.5) | 3.9% (3.8–4.0%) |
| outbox_commit | 2500 | 19.9 ms (17.3–21.3) | 58.4% (57.7–60.0%) |
| drain | 2500 | 7.9 ms (7.1–9.6) | 31.0% (29.5–31.9%) |
| publish | 2500 | 0.2 ms (0.2–0.2) | 1.5% (1.3–1.6%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 1.3% (1.2–1.3%) |
| **pipeline** | 2500 | 34.3 ms (30.7–37.2) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 34.3 ms of end-to-end p50 111.8 ms — the decomposition accounts for about 31% of the measured latency; the remaining 77.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.6 ms (0.5–0.6) | 7.3% (6.8–7.6%) |
| reconstruct | 2500 | 0.5 ms (0.5–0.6) | 7.5% (6.7–7.6%) |
| outbox_commit | 2500 | 9.2 ms (8.8–11.4) | 53.9% (52.5–54.6%) |
| drain | 2500 | 3.7 ms (3.2–4.3) | 26.4% (26.2–27.2%) |
| publish | 2500 | 0.2 ms (0.2–0.2) | 2.7% (2.6–2.8%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 2.3% (2.1–2.3%) |
| **pipeline** | 2500 | 18.5 ms (16.6–22.2) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 18.5 ms of end-to-end p50 53.7 ms — the decomposition accounts for about 34% of the measured latency; the remaining 35.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## Submodel-size axis

The commit-to-broker p50 of the adapter arm at the measured dataset sizes, one snapshot and stack rebuild per size. Only the adapter arm is shown: at N=10 the in-request arm's distribution is over survivors (see above) and its figure is not interpretable. `vs. smallest` is the row's p50 over the smallest size of its group — the Stage-1 ~8.8 kB baseline when it is present, whose ratio is 1.0 by definition. Groups are kept apart by transport as well as backend and placement: a Kafka figure and an MQTT figure are not the same quantity, so mixing them into one ratio base would be the same defect the main table warns about.

The two placements are the ticket's trap table. A **top-level** probe's root is one row, so on PostgreSQL the document size never reaches the publish path; a probe **nested inside the dataset's Payload container** has the whole submodel as its root, so on PostgreSQL the cost scales with the submodel like it already does on MongoDB — where every PATCH rewrites and re-emits the whole document regardless of placement. A flat PostgreSQL/nested column would therefore be an artefact of the probe's position, and measuring only one placement could not tell that apart from a backend property.

| Backend | Transport | Placement | Submodel | N=1 p50 | N=10 p50 | N=1 vs. smallest | N=10 vs. smallest |
|---|---|---|---:|---:|---:|---:|---:|
| mongodb | kafka | nested | 8800 B | 1.3 ms (1.2–1.5) | 72.2 ms (8.2–99.9) | 1.00× | 1.00× |
| mongodb | kafka | nested | 50000 B | 5.8 ms (5.7–5.9) | 769.3 ms (668.5–900.0) | 4.38× | 10.65× |
| mongodb | kafka | nested | 200000 B | 803.3 ms (492.2–974.5) | 3152.0 ms (3125.7–3379.7) | 603.12× | 43.65× |
| mongodb | kafka | top-level | 8800 B | 1.2 ms (1.2–1.4) | 93.4 ms (65.9–109.3) | 1.00× | 1.00× |
| mongodb | kafka | top-level | 50000 B | 5.6 ms (5.5–5.8) | 761.6 ms (725.5–845.1) | 4.54× | 8.16× |
| mongodb | kafka | top-level | 200000 B | 3240.0 ms (3076.4–3410.3) | 3461.7 ms (3111.7–3658.5) | 2610.24× | 37.07× |
| postgresql | kafka | nested | 8800 B | 119.0 ms (112.9–146.8) | 166.3 ms (142.9–175.3) | 1.00× | 1.00× |
| postgresql | kafka | nested | 50000 B | 180.3 ms (149.6–200.5) | 207.4 ms (195.5–235.8) | 1.52× | 1.25× |
| postgresql | kafka | nested | 200000 B | 376.1 ms (355.6–407.9) | 402.6 ms (391.6–456.3) | 3.16× | 2.42× |
| postgresql | kafka | top-level | 8800 B | 116.5 ms (111.7–126.3) | 172.3 ms (155.3–183.7) | 1.00× | 1.00× |
| postgresql | kafka | top-level | 50000 B | 167.2 ms (163.2–178.7) | 192.3 ms (168.7–220.7) | 1.44× | 1.12× |
| postgresql | kafka | top-level | 200000 B | 396.8 ms (381.2–409.4) | 404.6 ms (386.7–437.8) | 3.41× | 2.35× |

## Notes

All runs come from campaign `eval-2026-12-16` at adapter commit `02144bf`, run on 2026-12-17 on one Linux host (2 x AMD EPYC 9124, 32 cores without SMT, 251 GiB, one local NVMe SSD, CPU governor `performance`, no CPU pinning). MongoDB runs on BaSyx Java 2.0.0-milestone-17 and PostgreSQL on BaSyx Go 1.1.6. The host ran no other workload: its other containers were stopped for the campaign, and a monitor checked every 5 s during each block for containers outside the measured stack and found none with CPU load. The adapter reports a change at the element that changed (a list or an annotated relationship element as a whole). For the top-level probe of the value sweeps that is the same element as before. Each cell has 500 ops after a 1000-op sanity gate at N=1, 5 repeats via `evaluation/compose/run-ordering.sh`. MongoDB repeats share one stack per invocation. Every PostgreSQL repeat is its own stack start (`STACK_PER_REPEAT=1`), with `wal-<i>.txt` per start in the run directories under `evaluation/ordering/results/`. The probe is a single element of a single submodel, so the value sweeps pass every event through one serial pipeline, and their N=10 figures include the queue in front of it. These sets replace the laptop run of the same campaign, which git history keeps.

**The value sweeps are a stress test, not a realistic load.** The writers issue their writes back to back, each as soon as the previous one returns, with no pause. On this host BaSyx accepts them faster than the event pipeline processes them, so in every PostgreSQL closed-loop cell and in most MongoDB cells from N=10 on the events queue up, and the latency median measures how long the queue has grown rather than what one event costs. Such a cell is read by its capacity instead. The writer rate is `ops / duration_sec` of the result JSONs. The pipeline's capacity is `ops / (p99 + duration_sec)`: the last writes meet the full backlog, so the time until nearly all events have arrived bounds how fast the pipeline drains. Where the pipeline keeps up, this capacity sits just below the writer rate and is only a lower bound. Medians over repeats throughout. The fixed-rate PCN cells are the realistic case.

**PostgreSQL runs through the adapter's replica.** The adapter applies each commit to its own replica database and reconstructs from there. In `postgres-kafka` the writers reach 955 writes/s (N=1) and 1061 (N=10). The pipeline processes 712 and 698 commits/s, so a backlog builds, and the end-to-end p50 is 110.9 ms at N=1 and 166.3 ms at N=10. Under backlog the adapter writes all pending commits in one replica transaction, so the spans of `outbox_commit` (p50 22.5 ms at N=1) and `drain` (11.6 ms) include the wait for the rest of the batch and are not per-commit costs. `reconstruct` is not batched and stays at 0.54 ms (N=1). Across all PostgreSQL closed-loop cells below 200 kB (value sweep, rename, delete and the 8.8 and 50 kB size-axis cells, top-level and nested, every level) the capacity is 627-780 commits/s. `sync_ms_per_sync` lies between 0.04 and 0.20 in every stack start of every PostgreSQL cell (`wal-<i>.txt`): about 0.04 in the size-axis cells, 0.04-0.09 in the value, rename and delete cells and 0.06-0.20 in PCN.

**Fixed rate against closed loop.** The PCN cells write at a fixed rate (30 writes/s at N=1, 100 at N=10). Every start held the rate, and no write was late. There no backlog builds. The adapter's p50 is 3.2 / 2.3 ms (L-off, adapter alone) and 3.0 / 2.2 ms (L-on, with BaSyx Go's outbox on the same commits). The time the adapter spends on one commit (sum of its phase times per commit, mean) is 3.1 / 2.3 ms and 3.0 / 2.3 ms, so the end-to-end time is the adapter's own work. The value sweep differs from PCN in rate and also in submodel, element and operation (PATCH of a value against POST of a record), so its figures and the PCN cells' are not comparable. A record POST is reported as the creation of that record, so each PCN event carries one record.

**PCN delivery, adapter against BaSyx Go's outbox.** On the same commits (L-on), the outbox's events reach the broker at p50 123.5 ms (N=1) and 127.3 ms (N=10), against 3.0 and 2.2 ms for the adapter. Its four workers per sink poll and wait 250 ms after an empty poll (BaSyx Go 1.1.6 source, see the runbook; not from these data). The outbox keeps commit order within each submodel and exchanges events of different submodels: 1.05-2.16 inverted pairs per event, median 1.22 at N=1 and 1.81 at N=10 (gate 1263-1302 inverted pairs of 1000 events, N=1 525-710 of 500, N=10 680-1079 of 500), no loss. The pair rate divides by n(n-1)/2, so quote it per event, not as a percentage. The client write time at the same rate is 1.7 / 1.3 ms p50 in the L-off cell and 6.8 / 6.4 ms in the L-on cell. The two cells ran back to back, but each start is its own stack, so the difference is not isolated to the outbox. A write is timed from its actual send, so a late write's wait would not be in these percentiles.

**BaSyx' Kafka arm on milestone-17.** In the MongoDB Kafka sets the in-request arm (basyx) has a p50 of 5.4-6.1 ms per repeat at N=1 (`mongo-kafka-c2b`, `mongo-kafka-c2a`, `mongo-kafka-c2b-bridge`), above the adapter's 1.3-1.5 ms per repeat in the same runs. The campaign's control block D1 relates this to the BaSyx producer's `linger.ms` of 5 ms: on the same protocol the basyx p50 at N=1 is 5.5-6.0 ms per repeat with `linger.ms` 5 and 0.4-0.8 ms with 0 (`basyx-java-linger-control-results.md`). At N=10 the MongoDB writers reach about 1200 writes/s and outpace the pipeline in `mongo-kafka-c2b` (capacity 834 commits/s), so the adapter's N=10 p50 of 108.8 ms is backlog. `mongo-kafka-c2a` (pre-images off) matches only 23-38 of 500 events per repeat at N=10, so its figures there describe survivors.

**Bridge.** `mongo-kafka-c2b-bridge` adds `cmd/bridge` as a third arm on the same load. At N=1 the bridge's p50 is 1.78 ms against the adapter's 1.4 ms, above it in every repeat by 0.27-0.48 ms. At N=10 the bridge consumes the adapter's backlogged stream and adds its own queue: p50 226.1 ms against the adapter's 107.8 ms, capacity 678 against 832 commits/s. The bridge arm was clean in all 5 repeats, with no duplicate.

**Rename and delete.** `*-rename` and `*-delete` run the protocol at levels 1, 2, 5, 10, 20, 50 with 500 ops. The adapter arm is clean at every level in `mongo-kafka-c2b` and `postgres-kafka`. `mongo-kafka-c2a` (pre-images off) is a degraded diagnostic: from N=2 on many of its events cannot be matched (rename: 267-345 of 500 samples per repeat at N=2, 15-45 from N=10 on), so its latency rows there describe survivors. On MongoDB the in-request arm (basyx) loses 44-49 % of the committed values at N=2 and 50-67 % from N=5 on, per repeat, on both workloads and in both the c2a and the c2b cells: it emits an event per write, but those events carry stale values. On rename it loses 1 of 501 at N=1 in every repeat. On rename at N=1 the truth counts 501 commits per repeat against 500 adapter samples with nothing lost, on both backends: the adapter delivers one value twice, and the latency counts only the first arrival of a value.

**Size axis.** The size-axis cells run on their own snapshots (`axis-8.8k`, `axis-50k`, `axis-200k`, 200 shells each, the MongoDB ones seeded on BaSyx Java 2.0.0-milestone-17), not on the 40,000-shell dataset. On PostgreSQL every size-axis cell runs in backlog, and the capacity falls with the submodel size: 739 / 648 / 447 commits/s for the top-level probe and 739 / 645 / 454 for the nested one at 8.8 / 50 / 200 kB (N=1), while `reconstruct` grows only from 0.54 to 1.43 ms (N=1) and `outbox_commit`, a batch wait under backlog, from 21.9 to 57.2 ms (top-level, N=1). On MongoDB each write replaces the whole document and the adapter compares the two states, so the time per commit grows with the size: 1.38 / 5.55 / 21.02 ms (top-level) and 1.51 / 5.75 / 19.96 ms (nested) at N=1, almost all of it in `reconstruct` (p50 19.30 / 18.15 ms at 200 kB). At N=1 the writers stay below that up to 50 kB. At 200 kB the top-level writer reaches 112 writes/s against a capacity of 46 commits/s, and the p50 grows to 3.24 s. The nested writer reaches 53 writes/s against 45, and its repeats share one stack: the p50 rises from 492 ms to 974 ms over the first three and stays at 803-918 ms (492, 665, 974, 803, 918 ms). At N=10 every MongoDB size-axis cell runs in backlog.
