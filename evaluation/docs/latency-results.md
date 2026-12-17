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
| 1 | adapter | 5 | 2500 | 1.5 ms (1.5–1.8) | 2.9 ms (2.8–4.4) | 5.9 ms (5.7–8.4) | 0 | 0 | 3.7 ms (3.7–4.0) |
| 1 | basyx | 5 | 2500 | 6.0 ms (5.9–6.5) | 6.7 ms (6.6–8.8) | 10.5 ms (9.9–13.0) | 0 | 0 | 3.7 ms (3.7–4.0) |
| 10 | adapter | 5 | 431 | 2.1 ms (1.8–4.0) | 6.6 ms (5.3–75.2) | 10.2 ms (6.8–107.0) | 26 | 2069 | 7.3 ms (7.0–7.7) |
| 10 | basyx | 5 | 656 | 0.0 ms (-1.1–0.5) | 3.7 ms (3.1–4.7) | 4.6 ms (3.3–6.7) | 327 | 1844 | 7.3 ms (7.0–7.7) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.8% (1.6–1.8%) |
| reconstruct | 2500 | 0.8 ms (0.8–0.9) | 54.5% (46.9–55.5%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.1% (0.1–0.1%) |
| publish | 2500 | 0.4 ms (0.4–0.6) | 25.2% (24.4–31.1%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 18.3% (18.2–20.3%) |
| **pipeline** | 2500 | 1.6 ms (1.6–1.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.2% (1.2–1.3%) |
| reconstruct | 2500 | 0.9 ms (0.9–1.0) | 55.2% (43.6–57.3%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 2.9% (1.9–8.4%) |
| publish | 2500 | 0.4 ms (0.3–0.7) | 21.7% (21.3–24.7%) |
| store | 2500 | 0.3 ms (0.3–0.6) | 18.8% (18.1–22.1%) |
| **pipeline** | 2500 | 1.8 ms (1.7–2.8) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.8 ms of end-to-end p50 2.1 ms — the decomposition accounts for about 85% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a-delete (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 0.5 ms (0.5–1.0) | 5.0 ms (4.8–6.2) | 6.8 ms (5.9–8.4) | 0 | 0 | 3.7 ms (3.6–3.9) |
| 1 | basyx | 5 | 2500 | 6.1 ms (6.0–6.6) | 10.3 ms (10.0–11.9) | 12.3 ms (11.6–14.1) | 0 | 0 | 3.7 ms (3.6–3.9) |
| 2 | adapter | 5 | 1371 | 0.5 ms (0.5–1.0) | 2.6 ms (1.0–4.8) | 5.8 ms (5.4–6.9) | 0 | 1129 | 4.0 ms (3.9–4.3) |
| 2 | basyx | 5 | 1267 | 5.9 ms (5.8–6.4) | 8.3 ms (6.4–10.3) | 11.6 ms (10.9–12.0) | 0 | 1233 | 4.0 ms (3.9–4.3) |
| 5 | adapter | 5 | 1082 | 0.5 ms (0.5–1.1) | 1.6 ms (1.3–31.3) | 6.1 ms (1.8–101.7) | 1 | 1418 | 5.2 ms (5.2–5.5) |
| 5 | basyx | 5 | 563 | 3.9 ms (3.5–4.4) | 5.2 ms (4.9–7.5) | 6.1 ms (5.9–28.2) | 14 | 1937 | 5.2 ms (5.2–5.5) |
| 10 | adapter | 5 | 841 | 1.0 ms (0.9–1.5) | 2.8 ms (2.5–82.4) | 4.2 ms (3.5–108.0) | 0 | 1659 | 5.9 ms (5.7–6.2) |
| 10 | basyx | 5 | 607 | 0.5 ms (0.5–1.7) | 4.5 ms (4.3–6.4) | 5.8 ms (4.6–8.6) | 159 | 1893 | 5.9 ms (5.7–6.2) |
| 20 | adapter | 5 | 220 | 2.9 ms (2.0–4.2) | 13.2 ms (4.9–98.3) | 13.6 ms (9.9–110.7) | 0 | 2280 | 7.4 ms (6.7–8.0) |
| 20 | basyx | 5 | 552 | -1.1 ms (-2.5–-1.0) | 3.7 ms (3.1–15.7) | 4.7 ms (4.1–41.0) | 339 | 1948 | 7.4 ms (6.7–8.0) |
| 50 | adapter | 5 | 51 | 4.9 ms (2.5–5.4) | 46.8 ms (7.3–130.9) | 46.8 ms (7.3–130.9) | 0 | 2449 | 9.2 ms (9.1–9.6) |
| 50 | basyx | 5 | 590 | -4.6 ms (-4.9–-4.1) | 1.3 ms (1.0–6.3) | 3.8 ms (2.4–47.9) | 520 | 1910 | 9.2 ms (9.1–9.6) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 2.6% (2.1–2.6%) |
| reconstruct | 2500 | 0.1 ms (0.1–0.1) | 9.6% (7.5–9.8%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.2% (0.2–0.3%) |
| publish | 2500 | 0.4 ms (0.4–0.6) | 50.7% (50.3–54.5%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 36.7% (35.7–37.1%) |
| **pipeline** | 2500 | 0.8 ms (0.8–1.2) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.8% (1.4–1.8%) |
| reconstruct | 2500 | 0.1 ms (0.1–0.1) | 6.8% (5.4–7.0%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 26.2% (25.9–26.9%) |
| publish | 2500 | 0.3 ms (0.3–0.5) | 36.7% (36.3–39.8%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 28.5% (27.1–28.9%) |
| **pipeline** | 2500 | 1.0 ms (0.9–1.3) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.0 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.7% (1.5–1.7%) |
| reconstruct | 2500 | 0.1 ms (0.1–0.1) | 6.8% (5.9–6.8%) |
| handoff | 2500 | 0.4 ms (0.4–0.5) | 29.1% (28.6–30.0%) |
| publish | 2500 | 0.3 ms (0.3–0.4) | 34.2% (33.9–34.8%) |
| store | 2500 | 0.3 ms (0.2–0.3) | 28.3% (27.7–28.7%) |
| **pipeline** | 2500 | 1.0 ms (1.0–1.2) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.0 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.6% (1.5–1.7%) |
| reconstruct | 2500 | 0.1 ms (0.1–0.1) | 6.4% (5.9–6.6%) |
| handoff | 2500 | 0.4 ms (0.4–0.6) | 31.9% (31.3–33.0%) |
| publish | 2500 | 0.3 ms (0.3–0.5) | 32.4% (31.9–33.0%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 27.7% (27.6–27.9%) |
| **pipeline** | 2500 | 1.1 ms (1.1–1.5) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.1 ms of end-to-end p50 1.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.3% (1.2–1.4%) |
| reconstruct | 2500 | 0.1 ms (0.1–0.1) | 5.5% (4.7–5.8%) |
| handoff | 2500 | 0.5 ms (0.5–0.7) | 40.3% (38.0–42.7%) |
| publish | 2500 | 0.3 ms (0.3–0.4) | 27.7% (27.2–28.8%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 25.3% (24.0–26.1%) |
| **pipeline** | 2500 | 1.3 ms (1.1–1.7) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.3 ms of end-to-end p50 2.9 ms — the decomposition accounts for about 44% of the measured latency; the remaining 1.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 31.4% (1.2–48.9%) |
| reconstruct | 1871 | 0.1 ms (0.1–0.1) | 3.9% (2.8–5.9%) |
| handoff | 1871 | 0.5 ms (0.4–0.6) | 29.3% (21.9–42.1%) |
| publish | 1871 | 0.3 ms (0.3–0.4) | 18.5% (13.7–27.0%) |
| store | 1871 | 0.3 ms (0.2–0.3) | 16.9% (12.7–24.4%) |
| **pipeline** | 2500 | 1.0 ms (0.9–1.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.0 ms of end-to-end p50 4.9 ms — the decomposition accounts for about 20% of the measured latency; the remaining 3.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 25; duplicate commit keys 0.

## mongo-kafka-c2a-rename (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1.5 ms (1.4–1.7) | 4.6 ms (3.8–5.3) | 7.1 ms (6.9–7.2) | 0 | 0 | 3.7 ms (3.7–3.9) |
| 1 | basyx | 5 | 2500 | 6.0 ms (6.0–6.5) | 9.9 ms (8.7–10.2) | 11.3 ms (10.8–11.6) | 0 | 0 | 3.7 ms (3.7–3.9) |
| 2 | adapter | 5 | 1452 | 1.6 ms (1.5–1.7) | 2.8 ms (2.6–2.9) | 4.2 ms (3.5–5.3) | 5 | 1048 | 4.5 ms (4.4–4.7) |
| 2 | basyx | 5 | 1264 | 5.7 ms (5.4–5.9) | 6.2 ms (6.1–6.9) | 6.6 ms (6.3–9.5) | 0 | 1236 | 4.5 ms (4.4–4.7) |
| 5 | adapter | 5 | 1110 | 1.6 ms (1.3–1.7) | 3.6 ms (3.1–70.7) | 6.3 ms (4.2–103.9) | 36 | 1390 | 5.9 ms (5.8–6.0) |
| 5 | basyx | 5 | 594 | 2.6 ms (2.2–2.7) | 4.9 ms (3.9–5.7) | 6.9 ms (5.9–11.2) | 38 | 1906 | 5.9 ms (5.8–6.0) |
| 10 | adapter | 5 | 523 | 2.0 ms (1.6–2.4) | 6.4 ms (4.8–6.5) | 7.3 ms (6.0–10.9) | 29 | 1977 | 7.2 ms (7.1–7.3) |
| 10 | basyx | 5 | 643 | 0.0 ms (-0.5–1.0) | 4.0 ms (3.7–4.2) | 4.9 ms (4.5–5.7) | 315 | 1857 | 7.2 ms (7.1–7.3) |
| 20 | adapter | 5 | 63 | 4.2 ms (2.1–8.4) | 189.4 ms (40.0–208.4) | 189.4 ms (40.0–208.4) | 6 | 2437 | 11.4 ms (10.4–12.2) |
| 20 | basyx | 5 | 518 | -5.7 ms (-6.1–-4.7) | 1.0 ms (-1.0–1.4) | 4.0 ms (0.5–6.3) | 486 | 1982 | 11.4 ms (10.4–12.2) |
| 50 | adapter | 5 | 51 | 17.8 ms (-4.0–62.7) | 203.6 ms (137.2–284.8) | 203.6 ms (137.2–284.8) | 21 | 2449 | 58.8 ms (21.4–88.0) |
| 50 | basyx | 5 | 620 | -53.6 ms (-83.9–-15.3) | -18.4 ms (-20.2–28.7) | -9.3 ms (-14.7–36.6) | 599 | 1880 | 58.8 ms (21.4–88.0) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2505 | 0.0 ms (0.0–0.0) | 1.8% (1.7–1.9%) |
| reconstruct | 2505 | 0.9 ms (0.8–0.9) | 54.8% (46.3–55.9%) |
| handoff | 2505 | 0.0 ms (0.0–0.0) | 0.2% (0.2–0.2%) |
| publish | 2505 | 0.4 ms (0.4–0.6) | 24.8% (24.2–31.4%) |
| store | 2505 | 0.3 ms (0.3–0.4) | 17.9% (17.8–20.4%) |
| **pipeline** | 2505 | 1.6 ms (1.5–2.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2505; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.5% (1.3–1.6%) |
| reconstruct | 2500 | 0.8 ms (0.8–0.9) | 56.3% (46.6–57.3%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 1.7% (1.1–7.3%) |
| publish | 2500 | 0.4 ms (0.4–0.6) | 23.0% (22.7–26.0%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 17.4% (17.1–18.8%) |
| **pipeline** | 2500 | 1.6 ms (1.6–2.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.6 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.4% (1.3–1.4%) |
| reconstruct | 2500 | 0.8 ms (0.8–0.9) | 57.2% (50.3–57.7%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 2.1% (1.5–5.3%) |
| publish | 2500 | 0.3 ms (0.3–0.4) | 21.9% (21.6–23.4%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 17.9% (17.6–19.7%) |
| **pipeline** | 2500 | 1.6 ms (1.6–1.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.6 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.3% (1.3–1.4%) |
| reconstruct | 2500 | 0.9 ms (0.9–0.9) | 54.8% (50.8–56.5%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 3.2% (2.6–4.9%) |
| publish | 2500 | 0.4 ms (0.4–0.5) | 22.2% (21.6–23.1%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 18.3% (18.1–19.9%) |
| **pipeline** | 2500 | 1.8 ms (1.7–2.1) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.8 ms of end-to-end p50 2.0 ms — the decomposition accounts for about 92% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.2% (1.1–1.2%) |
| reconstruct | 2500 | 0.9 ms (0.9–0.9) | 58.4% (54.6–59.0%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 2.2% (2.0–3.9%) |
| publish | 2500 | 0.3 ms (0.3–0.4) | 21.0% (20.3–21.9%) |
| store | 2500 | 0.3 ms (0.3–0.3) | 17.5% (17.3–18.5%) |
| **pipeline** | 2500 | 1.6 ms (1.5–1.8) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.6 ms of end-to-end p50 4.2 ms — the decomposition accounts for about 37% of the measured latency; the remaining 2.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.0% (1.0–1.1%) |
| reconstruct | 2500 | 0.8 ms (0.8–0.9) | 60.5% (56.9–60.6%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 1.7% (1.6–2.9%) |
| publish | 2500 | 0.3 ms (0.2–0.3) | 19.9% (19.7–21.1%) |
| store | 2500 | 0.2 ms (0.2–0.3) | 17.0% (16.8–18.1%) |
| **pipeline** | 2500 | 1.3 ms (1.3–1.4) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.3 ms of end-to-end p50 17.8 ms — the decomposition accounts for about 8% of the measured latency; the remaining 16.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1.5 ms (1.4–1.7) | 3.1 ms (3.0–5.0) | 6.8 ms (5.7–7.9) | 0 | 0 | 3.7 ms (3.6–3.9) |
| 1 | basyx | 5 | 2500 | 6.1 ms (6.0–6.5) | 7.7 ms (6.6–9.7) | 10.5 ms (10.1–12.4) | 0 | 0 | 3.7 ms (3.6–3.9) |
| 10 | adapter | 5 | 2500 | 6.7 ms (4.4–31.3) | 10.4 ms (7.9–123.1) | 11.8 ms (9.2–136.9) | 1 | 0 | 7.2 ms (6.9–7.7) |
| 10 | basyx | 5 | 611 | -0.5 ms (-1.1–1.0) | 3.6 ms (3.6–34.2) | 5.1 ms (4.3–52.3) | 320 | 1889 | 7.2 ms (6.9–7.7) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.8% (1.6–1.8%) |
| reconstruct | 2500 | 0.8 ms (0.8–0.9) | 54.5% (46.5–55.0%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.1% (0.1–0.1%) |
| publish | 2500 | 0.4 ms (0.4–0.6) | 25.2% (24.8–31.5%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 18.4% (18.3–20.3%) |
| **pipeline** | 2500 | 1.6 ms (1.6–1.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.3% (1.3–1.4%) |
| reconstruct | 2500 | 0.9 ms (0.8–1.1) | 55.1% (42.6–56.4%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 2.5% (2.4–9.3%) |
| publish | 2500 | 0.4 ms (0.4–0.7) | 22.3% (21.9–24.7%) |
| store | 2500 | 0.3 ms (0.3–0.6) | 18.8% (17.9–22.1%) |
| **pipeline** | 2500 | 1.7 ms (1.6–2.8) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.7 ms of end-to-end p50 6.7 ms — the decomposition accounts for about 25% of the measured latency; the remaining 5.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-200k (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1994.7 ms (1667.0–2010.8) | 3351.1 ms (2871.2–3490.7) | 3449.8 ms (2939.6–3602.1) | 0 | 0 | 5.2 ms (5.0–5.2) |
| 1 | basyx | 5 | 2500 | 5.3 ms (5.2–5.9) | 7.4 ms (6.7–7.6) | 10.0 ms (9.7–10.7) | 18 | 0 | 5.2 ms (5.0–5.2) |
| 10 | adapter | 5 | 2500 | 3108.5 ms (3025.8–3148.8) | 5642.0 ms (5517.8–5789.0) | 5880.3 ms (5727.7–6050.2) | 0 | 0 | 1543.8 ms (1539.2–1567.0) |
| 10 | basyx | 5 | 680 | -1433.1 ms (-1720.7–-1360.7) | -177.9 ms (-238.6–-152.5) | -25.9 ms (-124.0–-22.3) | 677 | 1820 | 1543.8 ms (1539.2–1567.0) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.1 ms (0.1–0.1) | 0.9% (0.9–0.9%) |
| reconstruct | 2500 | 17.6 ms (17.4–17.9) | 93.9% (92.5–94.1%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| publish | 2500 | 0.5 ms (0.5–0.7) | 3.2% (3.1–4.0%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 2.0% (2.0–2.5%) |
| **pipeline** | 2500 | 18.7 ms (18.5–19.2) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 18.7 ms of end-to-end p50 1994.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 1976.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.1 ms (0.1–0.1) | 0.9% (0.8–0.9%) |
| reconstruct | 2500 | 17.2 ms (16.9–17.6) | 93.4% (92.1–93.6%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| publish | 2500 | 0.6 ms (0.6–0.7) | 3.4% (3.4–4.2%) |
| store | 2500 | 0.4 ms (0.4–0.5) | 2.2% (2.2–2.7%) |
| **pipeline** | 2500 | 18.6 ms (18.1–18.7) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 18.6 ms of end-to-end p50 3108.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3089.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-50k (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 5.8 ms (5.7–6.0) | 7.8 ms (7.0–8.1) | 10.0 ms (9.0–10.3) | 0 | 0 | 4.1 ms (3.9–4.2) |
| 1 | basyx | 5 | 2500 | 5.8 ms (5.7–6.2) | 7.3 ms (6.7–8.3) | 10.0 ms (9.0–11.0) | 0 | 0 | 4.1 ms (3.9–4.2) |
| 10 | adapter | 5 | 2500 | 848.5 ms (823.9–851.2) | 1482.0 ms (1451.9–1512.8) | 1540.5 ms (1519.0–1564.4) | 0 | 0 | 217.1 ms (212.2–261.0) |
| 10 | basyx | 5 | 652 | -212.4 ms (-285.1–-207.6) | -31.3 ms (-42.5–-5.9) | -17.2 ms (-20.6–7.9) | 648 | 1848 | 217.1 ms (212.2–261.0) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.1 ms (0.1–0.1) | 1.2% (1.2–1.5%) |
| reconstruct | 2500 | 4.8 ms (4.8–5.0) | 84.4% (80.4–84.7%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.1%) |
| publish | 2500 | 0.5 ms (0.4–0.6) | 8.5% (8.1–11.3%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 5.9% (5.8–7.1%) |
| **pipeline** | 2500 | 5.8 ms (5.6–5.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 5.8 ms of end-to-end p50 5.8 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 0.8% (0.8–0.8%) |
| reconstruct | 2500 | 4.4 ms (4.3–4.5) | 85.4% (82.0–85.6%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| publish | 2500 | 0.3 ms (0.3–0.5) | 7.7% (7.4–9.6%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 6.1% (5.9–7.6%) |
| **pipeline** | 2500 | 5.1 ms (5.0–5.5) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 5.1 ms of end-to-end p50 848.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 843.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-8.8k (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1.5 ms (1.4–1.7) | 4.2 ms (2.9–4.7) | 6.1 ms (5.9–7.2) | 2 | 0 | 3.9 ms (3.7–3.9) |
| 1 | basyx | 5 | 2500 | 6.0 ms (5.9–6.5) | 8.8 ms (7.6–9.1) | 11.3 ms (10.1–11.4) | 0 | 0 | 3.9 ms (3.7–3.9) |
| 10 | adapter | 5 | 2500 | 19.5 ms (10.7–23.2) | 27.9 ms (16.2–67.9) | 30.2 ms (18.0–72.3) | 1 | 0 | 7.0 ms (6.9–7.7) |
| 10 | basyx | 5 | 616 | 0.0 ms (-0.5–1.6) | 3.8 ms (3.6–4.9) | 5.4 ms (4.9–9.9) | 282 | 1884 | 7.0 ms (6.9–7.7) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.7% (1.6–1.8%) |
| reconstruct | 2500 | 0.8 ms (0.8–0.9) | 54.8% (47.1–56.4%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.1% (0.1–0.2%) |
| publish | 2500 | 0.4 ms (0.4–0.6) | 25.1% (23.7–30.9%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 18.7% (18.1–20.3%) |
| **pipeline** | 2500 | 1.6 ms (1.5–1.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.2% (1.1–1.3%) |
| reconstruct | 2500 | 0.9 ms (0.9–1.2) | 55.7% (44.2–56.1%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 3.1% (2.8–7.9%) |
| publish | 2500 | 0.4 ms (0.3–0.7) | 21.9% (21.5–24.7%) |
| store | 2500 | 0.3 ms (0.3–0.6) | 18.3% (18.1–22.0%) |
| **pipeline** | 2500 | 1.8 ms (1.7–2.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.8 ms of end-to-end p50 19.5 ms — the decomposition accounts for about 9% of the measured latency; the remaining 17.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-bridge (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1.6 ms (1.6–1.7) | 5.6 ms (4.9–7.0) | 7.6 ms (7.4–8.4) | 0 | 0 | 3.6 ms (3.5–3.8) |
| 1 | basyx | 5 | 2500 | 6.0 ms (5.9–6.4) | 9.5 ms (8.9–10.3) | 11.5 ms (11.1–12.7) | 0 | 0 | 3.6 ms (3.5–3.8) |
| 1 | bridge | 5 | 2500 | 1.7 ms (1.6–2.0) | 5.6 ms (5.1–7.3) | 7.6 ms (7.1–8.6) | 0 | 0 | 3.6 ms (3.5–3.8) |
| 10 | adapter | 5 | 2500 | 8.6 ms (7.1–27.3) | 15.7 ms (11.1–44.7) | 18.6 ms (13.3–52.3) | 0 | 0 | 9.5 ms (9.0–9.8) |
| 10 | basyx | 5 | 740 | -2.9 ms (-3.6–-1.0) | 3.3 ms (2.7–14.5) | 5.2 ms (3.7–22.4) | 459 | 1760 | 9.5 ms (9.0–9.8) |
| 10 | bridge | 5 | 2500 | 8.1 ms (6.0–33.9) | 17.1 ms (9.5–41.8) | 22.3 ms (10.3–43.0) | 0 | 0 | 9.5 ms (9.0–9.8) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.8% (1.8–1.9%) |
| reconstruct | 2500 | 0.9 ms (0.9–0.9) | 54.4% (52.9–55.2%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.2% (0.1–0.2%) |
| publish | 2500 | 0.5 ms (0.5–0.5) | 26.4% (25.9–27.5%) |
| store | 2500 | 0.3 ms (0.3–0.3) | 17.3% (17.0–17.5%) |
| **pipeline** | 2500 | 1.8 ms (1.7–1.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.8 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Bridge pipeline decomposition for N=1: **not recorded** — the bridge's span stream was not readable (container log or EVENT_METRICS).

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.4% (1.3–1.4%) |
| reconstruct | 2500 | 1.1 ms (1.0–1.3) | 54.7% (50.9–56.8%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 3.0% (2.1–5.3%) |
| publish | 2500 | 0.5 ms (0.4–0.6) | 21.9% (21.3–22.5%) |
| store | 2500 | 0.4 ms (0.3–0.5) | 18.5% (18.3–20.1%) |
| **pipeline** | 2500 | 2.2 ms (2.0–2.7) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 2.2 ms of end-to-end p50 8.6 ms — the decomposition accounts for about 25% of the measured latency; the remaining 6.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Bridge pipeline decomposition for N=10: **not recorded** — the bridge's span stream was not readable (container log or EVENT_METRICS).

## mongo-kafka-c2b-delete (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 0.5 ms (0.5–1.0) | 5.3 ms (5.2–6.1) | 7.0 ms (6.8–8.1) | 0 | 0 | 3.7 ms (3.6–4.0) |
| 1 | basyx | 5 | 2500 | 6.2 ms (6.1–6.6) | 10.8 ms (10.7–11.9) | 12.9 ms (12.4–13.5) | 0 | 0 | 3.7 ms (3.6–4.0) |
| 2 | adapter | 5 | 2500 | 0.7 ms (0.5–1.3) | 2.7 ms (2.4–6.6) | 6.0 ms (5.7–76.4) | 0 | 0 | 4.2 ms (4.2–4.3) |
| 2 | basyx | 5 | 1266 | 5.9 ms (5.9–6.4) | 6.7 ms (6.3–7.8) | 11.0 ms (10.1–11.6) | 0 | 1234 | 4.2 ms (4.2–4.3) |
| 5 | adapter | 5 | 2500 | 1.1 ms (1.0–1.4) | 2.4 ms (2.1–11.5) | 6.7 ms (6.0–34.5) | 0 | 0 | 5.2 ms (5.1–5.3) |
| 5 | basyx | 5 | 557 | 4.2 ms (3.7–4.5) | 5.2 ms (5.0–27.8) | 7.4 ms (6.0–41.9) | 13 | 1943 | 5.2 ms (5.1–5.3) |
| 10 | adapter | 5 | 2500 | 1.6 ms (1.5–2.2) | 3.9 ms (3.4–95.5) | 5.5 ms (4.9–109.6) | 0 | 0 | 5.8 ms (5.6–6.0) |
| 10 | basyx | 5 | 669 | 0.7 ms (0.5–1.1) | 5.1 ms (4.6–5.2) | 6.2 ms (5.4–6.5) | 160 | 1831 | 5.8 ms (5.6–6.0) |
| 20 | adapter | 5 | 2500 | 7.3 ms (5.2–112.9) | 12.8 ms (9.0–194.1) | 14.6 ms (10.1–206.8) | 0 | 0 | 7.1 ms (6.9–7.8) |
| 20 | basyx | 5 | 590 | -1.4 ms (-1.6–-0.5) | 3.5 ms (3.0–31.5) | 4.3 ms (4.1–35.4) | 342 | 1910 | 7.1 ms (6.9–7.8) |
| 50 | adapter | 5 | 2500 | 125.9 ms (43.3–135.3) | 159.7 ms (67.3–162.0) | 162.8 ms (84.1–164.5) | 0 | 0 | 9.4 ms (8.9–9.9) |
| 50 | basyx | 5 | 582 | -5.0 ms (-5.2–-4.5) | 1.0 ms (0.5–40.1) | 6.0 ms (3.1–44.3) | 507 | 1918 | 9.4 ms (8.9–9.9) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 2.5% (2.0–2.6%) |
| reconstruct | 2500 | 0.1 ms (0.1–0.1) | 9.4% (7.3–9.6%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.2% (0.2–0.3%) |
| publish | 2500 | 0.4 ms (0.4–0.6) | 51.4% (50.8–54.5%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 36.2% (36.0–37.2%) |
| **pipeline** | 2500 | 0.8 ms (0.8–1.2) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.6% (1.3–1.7%) |
| reconstruct | 2500 | 0.1 ms (0.1–0.1) | 6.9% (4.9–7.0%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 26.4% (25.8–27.5%) |
| publish | 2500 | 0.3 ms (0.3–0.6) | 37.3% (36.8–39.1%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 28.3% (27.2–28.6%) |
| **pipeline** | 2500 | 1.0 ms (1.0–1.4) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.0 ms of end-to-end p50 0.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.6% (1.4–1.7%) |
| reconstruct | 2500 | 0.1 ms (0.1–0.1) | 6.7% (5.8–6.9%) |
| handoff | 2500 | 0.4 ms (0.4–0.5) | 30.2% (28.8–31.6%) |
| publish | 2500 | 0.3 ms (0.3–0.4) | 33.9% (33.6–34.5%) |
| store | 2500 | 0.3 ms (0.3–0.3) | 27.9% (27.2–28.1%) |
| **pipeline** | 2500 | 1.0 ms (1.0–1.2) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.0 ms of end-to-end p50 1.1 ms — the decomposition accounts for about 91% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.5% (1.4–1.6%) |
| reconstruct | 2500 | 0.1 ms (0.1–0.1) | 6.4% (6.0–6.5%) |
| handoff | 2500 | 0.4 ms (0.4–0.5) | 32.3% (31.0–33.6%) |
| publish | 2500 | 0.3 ms (0.3–0.4) | 32.5% (31.8–32.7%) |
| store | 2500 | 0.3 ms (0.3–0.3) | 27.5% (26.5–28.3%) |
| **pipeline** | 2500 | 1.1 ms (1.1–1.3) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.1 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 71% of the measured latency; the remaining 0.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.3% (1.2–1.3%) |
| reconstruct | 2500 | 0.1 ms (0.1–0.1) | 5.6% (4.7–5.9%) |
| handoff | 2500 | 0.5 ms (0.5–0.8) | 39.1% (38.0–42.9%) |
| publish | 2500 | 0.3 ms (0.3–0.5) | 27.9% (27.0–28.7%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 26.1% (24.2–26.2%) |
| **pipeline** | 2500 | 1.2 ms (1.2–1.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.2 ms of end-to-end p50 7.3 ms — the decomposition accounts for about 17% of the measured latency; the remaining 6.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.2% (1.1–1.2%) |
| reconstruct | 2500 | 0.1 ms (0.1–0.1) | 5.5% (5.4–5.8%) |
| handoff | 2500 | 0.5 ms (0.4–0.5) | 42.4% (42.2–42.9%) |
| publish | 2500 | 0.3 ms (0.3–0.3) | 26.5% (26.1–26.8%) |
| store | 2500 | 0.3 ms (0.2–0.3) | 24.4% (24.0–24.5%) |
| **pipeline** | 2500 | 1.0 ms (1.0–1.1) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.0 ms of end-to-end p50 125.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 124.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 25; duplicate commit keys 0.

## mongo-kafka-c2b-nested-200k (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 105.5 ms (21.8–179.8) | 152.2 ms (27.3–203.3) | 161.8 ms (30.7–211.6) | 0 | 0 | 5.9 ms (5.7–6.1) |
| 1 | basyx | 5 | 2500 | 6.9 ms (6.9–7.5) | 8.7 ms (8.3–9.6) | 10.2 ms (10.1–12.2) | 36 | 0 | 5.9 ms (5.7–6.1) |
| 10 | adapter | 5 | 2500 | 2727.1 ms (2674.7–3157.6) | 5293.7 ms (5068.6–5983.7) | 5497.8 ms (5288.5–6986.0) | 0 | 0 | 1971.8 ms (1120.3–2032.3) |
| 10 | basyx | 5 | 847 | -1990.7 ms (-2208.0–-1046.2) | -241.5 ms (-343.1–-68.5) | -48.1 ms (-100.8–-19.5) | 844 | 1653 | 1971.8 ms (1120.3–2032.3) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.2 ms (0.2–0.3) | 1.5% (1.3–1.7%) |
| reconstruct | 2500 | 19.3 ms (18.8–19.7) | 93.0% (91.5–93.1%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| publish | 2500 | 0.6 ms (0.6–0.8) | 3.5% (3.4–4.0%) |
| store | 2500 | 0.4 ms (0.4–0.5) | 2.1% (2.1–2.8%) |
| **pipeline** | 2500 | 20.7 ms (20.3–21.1) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 20.7 ms of end-to-end p50 105.5 ms — the decomposition accounts for about 20% of the measured latency; the remaining 84.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.1 ms (0.1–0.1) | 0.9% (0.8–0.9%) |
| reconstruct | 2500 | 17.8 ms (17.6–18.0) | 93.3% (92.3–93.5%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| publish | 2500 | 0.6 ms (0.6–0.8) | 3.5% (3.4–4.1%) |
| store | 2500 | 0.4 ms (0.4–0.5) | 2.3% (2.1–2.6%) |
| **pipeline** | 2500 | 19.1 ms (19.0–19.2) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 19.1 ms of end-to-end p50 2727.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2708.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-50k (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 5.7 ms (5.7–5.9) | 7.4 ms (6.6–8.0) | 11.3 ms (8.8–12.5) | 0 | 0 | 4.1 ms (4.1–4.2) |
| 1 | basyx | 5 | 2500 | 6.0 ms (5.9–6.4) | 8.0 ms (6.8–8.3) | 12.4 ms (8.9–12.6) | 0 | 0 | 4.1 ms (4.1–4.2) |
| 10 | adapter | 5 | 2500 | 878.7 ms (868.2–901.6) | 1451.8 ms (1418.4–1492.1) | 1512.5 ms (1465.5–1548.3) | 0 | 0 | 152.7 ms (25.0–160.9) |
| 10 | basyx | 5 | 568 | -144.6 ms (-200.4–-18.0) | -20.0 ms (-32.3–0.5) | -9.4 ms (-21.3–4.7) | 557 | 1932 | 152.7 ms (25.0–160.9) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.1 ms (0.1–0.1) | 1.2% (1.2–1.2%) |
| reconstruct | 2500 | 4.8 ms (4.8–4.8) | 83.5% (79.8–83.9%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| publish | 2500 | 0.5 ms (0.5–0.7) | 9.2% (8.8–11.6%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 6.2% (5.9–7.4%) |
| **pipeline** | 2500 | 5.7 ms (5.7–6.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 5.7 ms of end-to-end p50 5.7 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 0.9% (0.8–0.9%) |
| reconstruct | 2500 | 4.4 ms (4.3–4.8) | 84.5% (80.8–84.8%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.1%) |
| publish | 2500 | 0.4 ms (0.4–0.6) | 8.1% (7.8–10.3%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 6.4% (6.3–8.0%) |
| **pipeline** | 2500 | 5.2 ms (5.1–6.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 5.2 ms of end-to-end p50 878.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 873.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-8.8k (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1.5 ms (1.4–1.8) | 5.8 ms (4.7–6.1) | 7.9 ms (7.1–8.7) | 6 | 0 | 3.8 ms (3.7–3.9) |
| 1 | basyx | 5 | 2500 | 6.1 ms (6.0–6.5) | 10.0 ms (8.8–10.3) | 12.3 ms (11.2–12.8) | 0 | 0 | 3.8 ms (3.7–3.9) |
| 10 | adapter | 5 | 2500 | 9.0 ms (6.8–17.9) | 14.2 ms (13.8–148.7) | 16.0 ms (15.3–162.8) | 0 | 0 | 7.2 ms (7.1–8.2) |
| 10 | basyx | 5 | 530 | 0.5 ms (0.0–1.2) | 4.2 ms (4.0–44.1) | 7.1 ms (4.7–46.1) | 210 | 1970 | 7.2 ms (7.1–8.2) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.7% (1.7–1.7%) |
| reconstruct | 2500 | 0.8 ms (0.8–0.9) | 54.1% (46.6–55.1%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.1% (0.1–0.1%) |
| publish | 2500 | 0.4 ms (0.4–0.6) | 25.4% (24.8–31.0%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 18.6% (18.1–20.6%) |
| **pipeline** | 2500 | 1.6 ms (1.6–1.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.2% (1.1–1.3%) |
| reconstruct | 2500 | 0.9 ms (0.9–1.1) | 54.5% (43.5–55.3%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 3.3% (3.2–9.3%) |
| publish | 2500 | 0.4 ms (0.4–0.7) | 21.9% (21.8–24.5%) |
| store | 2500 | 0.3 ms (0.3–0.6) | 18.9% (18.5–21.5%) |
| **pipeline** | 2500 | 1.8 ms (1.8–2.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.8 ms of end-to-end p50 9.0 ms — the decomposition accounts for about 20% of the measured latency; the remaining 7.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-rename (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1.5 ms (1.4–1.8) | 4.7 ms (4.1–6.3) | 6.5 ms (6.2–7.9) | 0 | 0 | 3.8 ms (3.7–3.8) |
| 1 | basyx | 5 | 2500 | 6.1 ms (6.0–6.5) | 8.9 ms (8.7–10.5) | 10.9 ms (10.7–11.7) | 0 | 0 | 3.8 ms (3.7–3.8) |
| 2 | adapter | 5 | 2500 | 1.7 ms (1.6–2.1) | 3.7 ms (3.5–6.2) | 5.3 ms (4.9–8.5) | 0 | 0 | 4.5 ms (4.3–4.6) |
| 2 | basyx | 5 | 1265 | 5.8 ms (3.9–6.2) | 6.2 ms (6.0–7.1) | 8.2 ms (7.0–10.1) | 0 | 1235 | 4.5 ms (4.3–4.6) |
| 5 | adapter | 5 | 2500 | 2.3 ms (2.2–2.9) | 4.5 ms (4.3–6.4) | 7.6 ms (5.3–42.7) | 19 | 0 | 5.8 ms (5.6–6.6) |
| 5 | basyx | 5 | 614 | 2.5 ms (2.1–3.1) | 4.9 ms (3.7–6.7) | 6.7 ms (6.3–39.2) | 46 | 1886 | 5.8 ms (5.6–6.6) |
| 10 | adapter | 5 | 2500 | 6.4 ms (5.2–15.5) | 10.6 ms (8.9–80.5) | 12.6 ms (9.8–110.5) | 0 | 0 | 7.2 ms (7.0–7.3) |
| 10 | basyx | 5 | 612 | -0.5 ms (-1.1–1.4) | 4.1 ms (3.8–10.9) | 6.4 ms (6.3–53.4) | 293 | 1888 | 7.2 ms (7.0–7.3) |
| 20 | adapter | 5 | 2500 | 166.8 ms (149.4–206.8) | 217.5 ms (213.8–239.4) | 219.7 ms (216.0–240.6) | 0 | 0 | 10.6 ms (10.3–11.3) |
| 20 | basyx | 5 | 506 | -5.3 ms (-6.0–-4.4) | 0.5 ms (0.0–1.9) | 3.0 ms (1.6–6.7) | 461 | 1994 | 10.6 ms (10.3–11.3) |
| 50 | adapter | 5 | 2500 | 175.6 ms (164.8–202.4) | 266.1 ms (220.7–303.3) | 269.8 ms (227.0–312.4) | 0 | 0 | 62.3 ms (23.2–71.1) |
| 50 | basyx | 5 | 626 | -57.6 ms (-66.7–-19.0) | -21.7 ms (-23.3–22.9) | -7.4 ms (-18.5–27.4) | 612 | 1874 | 62.3 ms (23.2–71.1) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2505 | 0.0 ms (0.0–0.0) | 1.8% (1.6–1.8%) |
| reconstruct | 2505 | 0.9 ms (0.8–0.9) | 54.5% (46.7–55.5%) |
| handoff | 2505 | 0.0 ms (0.0–0.0) | 0.2% (0.2–0.2%) |
| publish | 2505 | 0.4 ms (0.4–0.6) | 25.5% (24.6–31.3%) |
| store | 2505 | 0.3 ms (0.3–0.4) | 18.0% (17.9–20.2%) |
| **pipeline** | 2505 | 1.7 ms (1.6–2.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.7 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2505; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.5% (1.3–1.5%) |
| reconstruct | 2500 | 0.9 ms (0.8–0.9) | 56.5% (46.6–57.3%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 1.8% (1.4–7.5%) |
| publish | 2500 | 0.4 ms (0.4–0.5) | 23.1% (22.4–25.8%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 17.4% (17.1–18.8%) |
| **pipeline** | 2500 | 1.6 ms (1.6–2.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.6 ms of end-to-end p50 1.7 ms — the decomposition accounts for about 92% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.4% (1.2–1.4%) |
| reconstruct | 2500 | 0.8 ms (0.8–0.9) | 56.8% (47.5–57.5%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 2.0% (1.6–6.5%) |
| publish | 2500 | 0.3 ms (0.3–0.5) | 21.7% (21.5–24.5%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 18.4% (17.9–20.3%) |
| **pipeline** | 2500 | 1.6 ms (1.6–2.1) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.6 ms of end-to-end p50 2.3 ms — the decomposition accounts for about 71% of the measured latency; the remaining 0.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.3% (1.2–1.5%) |
| reconstruct | 2500 | 0.9 ms (0.9–1.0) | 56.5% (50.6–57.0%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 2.3% (2.0–5.5%) |
| publish | 2500 | 0.4 ms (0.4–0.5) | 21.8% (21.4–22.9%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 18.1% (18.0–19.8%) |
| **pipeline** | 2500 | 1.7 ms (1.7–2.1) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.7 ms of end-to-end p50 6.4 ms — the decomposition accounts for about 27% of the measured latency; the remaining 4.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.2% (1.1–1.2%) |
| reconstruct | 2500 | 0.9 ms (0.9–0.9) | 58.2% (54.6–59.2%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 2.3% (1.8–3.5%) |
| publish | 2500 | 0.3 ms (0.3–0.4) | 20.9% (20.3–22.0%) |
| store | 2500 | 0.3 ms (0.3–0.3) | 17.7% (17.3–18.7%) |
| **pipeline** | 2500 | 1.6 ms (1.5–1.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.6 ms of end-to-end p50 166.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 165.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.0% (1.0–1.1%) |
| reconstruct | 2500 | 0.8 ms (0.8–0.9) | 60.4% (57.6–60.6%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 1.9% (1.7–2.7%) |
| publish | 2500 | 0.3 ms (0.2–0.3) | 20.3% (19.9–21.0%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 16.8% (16.7–17.6%) |
| **pipeline** | 2500 | 1.3 ms (1.3–1.4) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.3 ms of end-to-end p50 175.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 174.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 12.4 ms (11.8–20.2) | 26.9 ms (16.2–35.0) | 101.9 ms (17.6–103.7) | 0 | 0 | 2.1 ms (1.9–3.3) |
| 10 | adapter | 5 | 2500 | 15.8 ms (14.8–19.8) | 84.0 ms (30.3–95.6) | 117.7 ms (30.8–119.0) | 0 | 0 | 1.8 ms (1.7–3.7) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.9 ms (0.8–1.0) | 12.3% (8.7–13.3%) |
| reconstruct | 2500 | 1.0 ms (1.0–1.1) | 14.4% (9.7–15.3%) |
| outbox_commit | 2500 | 4.1 ms (3.8–8.2) | 56.5% (53.5–69.2%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 3.9% (3.6–4.2%) |
| publish | 2500 | 0.5 ms (0.5–0.5) | 7.1% (4.8–7.6%) |
| store | 2500 | 0.4 ms (0.4–0.4) | 5.8% (4.0–6.1%) |
| **pipeline** | 2500 | 7.2 ms (6.8–11.8) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 7.2 ms of end-to-end p50 12.4 ms — the decomposition accounts for about 58% of the measured latency; the remaining 5.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.9 ms (0.9–1.0) | 11.7% (8.0–12.2%) |
| reconstruct | 2500 | 1.0 ms (1.0–1.1) | 13.2% (9.0–13.8%) |
| outbox_commit | 2500 | 4.5 ms (4.4–8.2) | 57.4% (54.9–72.6%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 6.5% (3.2–6.8%) |
| publish | 2500 | 0.4 ms (0.4–0.6) | 6.0% (3.9–6.7%) |
| store | 2500 | 0.4 ms (0.3–0.4) | 5.0% (3.2–5.5%) |
| **pipeline** | 2500 | 7.9 ms (7.6–11.3) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 7.9 ms of end-to-end p50 15.8 ms — the decomposition accounts for about 50% of the measured latency; the remaining 7.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-200k (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 16.3 ms (15.6–17.3) | 76.6 ms (44.6–104.2) | 119.1 ms (108.5–128.0) | 0 | 0 | 1.7 ms (1.5–1.9) |
| 10 | adapter | 5 | 2500 | 31.8 ms (30.3–39.3) | 113.2 ms (45.4–122.3) | 133.9 ms (54.0–146.0) | 0 | 0 | 1.6 ms (1.6–1.7) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.9 ms (0.8–0.9) | 11.0% (10.6–11.1%) |
| reconstruct | 2500 | 1.8 ms (1.8–1.9) | 23.3% (22.4–24.1%) |
| outbox_commit | 2500 | 4.5 ms (4.4–4.6) | 49.4% (48.6–50.4%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 5.7% (5.0–6.1%) |
| publish | 2500 | 0.5 ms (0.5–0.5) | 5.7% (5.7–6.0%) |
| store | 2500 | 0.4 ms (0.4–0.4) | 4.9% (4.7–5.0%) |
| **pipeline** | 2500 | 8.5 ms (8.4–8.8) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 8.5 ms of end-to-end p50 16.3 ms — the decomposition accounts for about 52% of the measured latency; the remaining 7.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.9 ms (0.8–0.9) | 6.9% (5.9–7.1%) |
| reconstruct | 2500 | 1.8 ms (1.8–1.8) | 14.7% (12.7–15.2%) |
| outbox_commit | 2500 | 7.9 ms (7.6–10.2) | 57.6% (56.8–59.5%) |
| drain | 2500 | 1.5 ms (1.4–2.2) | 15.0% (13.8–16.5%) |
| publish | 2500 | 0.4 ms (0.4–0.4) | 3.2% (2.8–3.4%) |
| store | 2500 | 0.3 ms (0.3–0.3) | 2.9% (2.6–2.9%) |
| **pipeline** | 2500 | 13.1 ms (12.9–16.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 13.1 ms of end-to-end p50 31.8 ms — the decomposition accounts for about 41% of the measured latency; the remaining 18.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-50k (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 12.2 ms (12.1–12.5) | 27.0 ms (16.2–74.6) | 105.7 ms (17.5–113.8) | 0 | 0 | 1.9 ms (1.9–2.1) |
| 10 | adapter | 5 | 2500 | 15.9 ms (15.7–16.3) | 86.3 ms (21.2–91.5) | 119.6 ms (24.2–121.6) | 0 | 0 | 1.7 ms (1.4–1.7) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.9 ms (0.9–0.9) | 13.0% (12.4–13.2%) |
| reconstruct | 2500 | 1.1 ms (1.1–1.1) | 16.2% (15.8–16.5%) |
| outbox_commit | 2500 | 3.9 ms (3.8–4.0) | 53.9% (53.4–55.9%) |
| drain | 2500 | 0.3 ms (0.2–0.3) | 3.9% (3.8–4.0%) |
| publish | 2500 | 0.5 ms (0.5–0.5) | 7.0% (6.7–7.5%) |
| store | 2500 | 0.4 ms (0.4–0.4) | 5.7% (5.5–5.9%) |
| **pipeline** | 2500 | 7.0 ms (6.9–7.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 7.0 ms of end-to-end p50 12.2 ms — the decomposition accounts for about 57% of the measured latency; the remaining 5.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.9 ms (0.9–0.9) | 11.4% (11.2–11.5%) |
| reconstruct | 2500 | 1.1 ms (1.1–1.1) | 14.1% (13.8–14.3%) |
| outbox_commit | 2500 | 4.6 ms (4.5–4.7) | 56.8% (56.6–57.4%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 7.1% (6.8–7.2%) |
| publish | 2500 | 0.4 ms (0.4–0.5) | 5.7% (5.7–5.9%) |
| store | 2500 | 0.4 ms (0.3–0.4) | 4.8% (4.6–5.0%) |
| **pipeline** | 2500 | 7.9 ms (7.7–8.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 7.9 ms of end-to-end p50 15.9 ms — the decomposition accounts for about 50% of the measured latency; the remaining 8.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-8.8k (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 11.8 ms (11.6–12.1) | 16.1 ms (15.6–32.2) | 19.8 ms (18.5–111.8) | 0 | 0 | 2.0 ms (2.0–2.2) |
| 10 | adapter | 5 | 2500 | 15.8 ms (15.1–16.3) | 88.1 ms (19.2–104.9) | 119.4 ms (21.1–122.3) | 0 | 0 | 1.7 ms (1.6–1.8) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.8 ms (0.8–0.9) | 12.9% (12.9–13.3%) |
| reconstruct | 2500 | 1.0 ms (1.0–1.0) | 14.7% (14.6–15.0%) |
| outbox_commit | 2500 | 3.9 ms (3.8–3.9) | 55.1% (54.2–55.3%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 4.2% (4.0–4.3%) |
| publish | 2500 | 0.5 ms (0.5–0.5) | 7.2% (7.2–7.4%) |
| store | 2500 | 0.4 ms (0.4–0.4) | 5.9% (5.8–6.0%) |
| **pipeline** | 2500 | 6.9 ms (6.9–7.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 6.9 ms of end-to-end p50 11.8 ms — the decomposition accounts for about 59% of the measured latency; the remaining 4.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.9 ms (0.8–0.9) | 11.1% (11.0–11.6%) |
| reconstruct | 2500 | 0.9 ms (0.9–0.9) | 12.3% (12.2–12.8%) |
| outbox_commit | 2500 | 4.8 ms (4.6–4.9) | 59.4% (58.0–60.2%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 6.8% (6.2–7.1%) |
| publish | 2500 | 0.4 ms (0.4–0.4) | 5.7% (5.5–5.9%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 4.7% (4.6–5.0%) |
| **pipeline** | 2500 | 7.9 ms (7.6–8.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 7.9 ms of end-to-end p50 15.8 ms — the decomposition accounts for about 50% of the measured latency; the remaining 8.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-delete (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 12.0 ms (11.7–12.1) | 20.2 ms (16.1–88.4) | 106.5 ms (17.7–117.7) | 0 | 0 | 2.0 ms (1.8–2.1) |
| 2 | adapter | 5 | 2500 | 15.1 ms (15.0–16.6) | 20.0 ms (18.7–107.1) | 29.8 ms (21.9–123.6) | 0 | 0 | 1.7 ms (1.5–1.9) |
| 5 | adapter | 5 | 2500 | 15.3 ms (15.0–15.7) | 40.4 ms (19.9–82.3) | 107.4 ms (24.1–114.8) | 0 | 0 | 1.6 ms (1.5–1.7) |
| 10 | adapter | 5 | 2500 | 15.0 ms (14.4–15.6) | 21.2 ms (18.6–36.9) | 33.9 ms (19.8–108.0) | 0 | 0 | 1.7 ms (1.6–1.8) |
| 20 | adapter | 5 | 2500 | 14.9 ms (14.5–15.3) | 19.6 ms (18.8–22.6) | 21.6 ms (20.6–36.1) | 0 | 0 | 1.6 ms (1.6–1.7) |
| 50 | adapter | 5 | 2500 | 14.0 ms (13.9–14.3) | 19.1 ms (18.7–77.2) | 41.5 ms (21.5–114.6) | 0 | 0 | 1.8 ms (1.7–2.0) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.9 ms (0.9–0.9) | 13.2% (12.8–13.6%) |
| reconstruct | 2500 | 1.0 ms (0.9–1.0) | 14.6% (14.3–15.1%) |
| outbox_commit | 2500 | 3.9 ms (3.8–4.0) | 54.3% (52.9–55.6%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 4.2% (4.0–4.3%) |
| publish | 2500 | 0.5 ms (0.5–0.5) | 7.4% (7.1–7.9%) |
| store | 2500 | 0.4 ms (0.4–0.4) | 6.1% (5.9–6.2%) |
| **pipeline** | 2500 | 7.0 ms (6.9–7.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 7.0 ms of end-to-end p50 12.0 ms — the decomposition accounts for about 58% of the measured latency; the remaining 5.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.9 ms (0.9–0.9) | 11.6% (11.5–11.7%) |
| reconstruct | 2500 | 0.9 ms (0.9–1.0) | 12.6% (12.5–13.0%) |
| outbox_commit | 2500 | 4.7 ms (4.5–4.7) | 57.8% (56.6–58.6%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 7.0% (6.5–7.8%) |
| publish | 2500 | 0.5 ms (0.4–0.5) | 6.0% (5.8–6.0%) |
| store | 2500 | 0.4 ms (0.4–0.4) | 5.0% (4.9–5.1%) |
| **pipeline** | 2500 | 7.8 ms (7.7–7.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 7.8 ms of end-to-end p50 15.1 ms — the decomposition accounts for about 52% of the measured latency; the remaining 7.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.9 ms (0.9–0.9) | 11.4% (11.4–11.8%) |
| reconstruct | 2500 | 0.9 ms (0.9–1.0) | 12.3% (12.3–13.0%) |
| outbox_commit | 2500 | 4.8 ms (4.5–4.8) | 59.3% (57.7–59.7%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 6.8% (6.4–7.0%) |
| publish | 2500 | 0.4 ms (0.4–0.4) | 5.7% (5.4–5.9%) |
| store | 2500 | 0.4 ms (0.3–0.4) | 4.8% (4.5–4.9%) |
| **pipeline** | 2500 | 7.8 ms (7.6–7.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 7.8 ms of end-to-end p50 15.3 ms — the decomposition accounts for about 51% of the measured latency; the remaining 7.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.9 ms (0.9–0.9) | 11.5% (11.4–12.0%) |
| reconstruct | 2500 | 0.9 ms (0.9–1.0) | 12.6% (12.5–13.3%) |
| outbox_commit | 2500 | 4.7 ms (4.4–4.8) | 58.6% (56.6–59.1%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 7.1% (6.4–9.3%) |
| publish | 2500 | 0.4 ms (0.4–0.4) | 5.5% (5.2–5.6%) |
| store | 2500 | 0.3 ms (0.3–0.3) | 4.7% (4.4–4.8%) |
| **pipeline** | 2500 | 7.8 ms (7.4–8.1) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 7.8 ms of end-to-end p50 15.0 ms — the decomposition accounts for about 52% of the measured latency; the remaining 7.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.9 ms (0.8–0.9) | 11.7% (11.4–12.0%) |
| reconstruct | 2500 | 0.9 ms (0.9–1.0) | 12.9% (12.5–13.2%) |
| outbox_commit | 2500 | 4.7 ms (4.5–4.8) | 59.2% (58.0–60.7%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 6.6% (6.0–8.5%) |
| publish | 2500 | 0.4 ms (0.4–0.4) | 5.2% (4.9–5.2%) |
| store | 2500 | 0.3 ms (0.3–0.3) | 4.2% (4.1–4.4%) |
| **pipeline** | 2500 | 7.7 ms (7.5–7.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 7.7 ms of end-to-end p50 14.9 ms — the decomposition accounts for about 52% of the measured latency; the remaining 7.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.8 ms (0.8–0.9) | 12.2% (11.9–12.3%) |
| reconstruct | 2500 | 0.9 ms (0.9–0.9) | 13.3% (12.9–13.3%) |
| outbox_commit | 2500 | 4.5 ms (4.4–4.6) | 59.2% (58.7–60.3%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 5.7% (5.4–5.9%) |
| publish | 2500 | 0.4 ms (0.4–0.4) | 5.1% (5.0–5.4%) |
| store | 2500 | 0.3 ms (0.3–0.3) | 4.3% (4.2–4.6%) |
| **pipeline** | 2500 | 7.3 ms (7.2–7.3) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 7.3 ms of end-to-end p50 14.0 ms — the decomposition accounts for about 52% of the measured latency; the remaining 6.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 30; duplicate commit keys 0.

## postgres-kafka-nested-200k (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 16.2 ms (15.6–17.5) | 51.0 ms (42.8–98.4) | 106.9 ms (103.6–126.1) | 0 | 0 | 1.8 ms (1.7–1.9) |
| 10 | adapter | 5 | 2500 | 28.7 ms (28.1–36.3) | 100.2 ms (41.7–109.6) | 129.6 ms (45.4–134.0) | 0 | 0 | 1.6 ms (1.6–1.7) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.9 ms (0.9–0.9) | 10.7% (10.6–11.8%) |
| reconstruct | 2500 | 1.9 ms (1.8–1.9) | 23.0% (22.5–25.4%) |
| outbox_commit | 2500 | 4.5 ms (4.3–4.6) | 49.5% (46.8–50.2%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 5.9% (4.0–6.4%) |
| publish | 2500 | 0.5 ms (0.5–0.5) | 5.7% (5.7–6.6%) |
| store | 2500 | 0.4 ms (0.4–0.4) | 4.9% (4.8–5.4%) |
| **pipeline** | 2500 | 8.6 ms (8.3–8.8) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 8.6 ms of end-to-end p50 16.2 ms — the decomposition accounts for about 53% of the measured latency; the remaining 7.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.9 ms (0.9–0.9) | 7.4% (6.5–7.8%) |
| reconstruct | 2500 | 1.8 ms (1.8–1.9) | 15.7% (13.7–16.5%) |
| outbox_commit | 2500 | 7.3 ms (6.9–9.1) | 55.8% (55.1–58.1%) |
| drain | 2500 | 1.4 ms (1.4–1.8) | 14.0% (13.6–16.0%) |
| publish | 2500 | 0.4 ms (0.4–0.4) | 3.6% (3.1–3.8%) |
| store | 2500 | 0.4 ms (0.3–0.4) | 3.1% (2.6–3.2%) |
| **pipeline** | 2500 | 12.5 ms (11.8–14.5) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 12.5 ms of end-to-end p50 28.7 ms — the decomposition accounts for about 43% of the measured latency; the remaining 16.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-50k (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 12.8 ms (12.2–13.2) | 20.4 ms (16.9–33.6) | 103.6 ms (20.1–115.9) | 0 | 0 | 1.9 ms (1.7–1.9) |
| 10 | adapter | 5 | 2500 | 15.8 ms (15.7–16.6) | 20.3 ms (19.5–44.7) | 22.5 ms (21.8–111.6) | 0 | 0 | 1.7 ms (1.7–1.8) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.9 ms (0.9–0.9) | 12.5% (12.2–13.2%) |
| reconstruct | 2500 | 1.1 ms (1.1–1.1) | 15.9% (15.5–16.7%) |
| outbox_commit | 2500 | 4.0 ms (3.8–4.1) | 55.5% (52.9–56.2%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 4.0% (4.0–4.3%) |
| publish | 2500 | 0.5 ms (0.5–0.5) | 6.6% (6.4–7.3%) |
| store | 2500 | 0.4 ms (0.4–0.4) | 5.5% (5.3–5.8%) |
| **pipeline** | 2500 | 7.1 ms (6.9–7.2) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 7.1 ms of end-to-end p50 12.8 ms — the decomposition accounts for about 55% of the measured latency; the remaining 5.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.9 ms (0.9–0.9) | 11.3% (10.9–11.5%) |
| reconstruct | 2500 | 1.1 ms (1.1–1.1) | 14.3% (13.6–14.4%) |
| outbox_commit | 2500 | 4.7 ms (4.5–5.1) | 56.5% (55.8–58.5%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 7.3% (7.0–7.6%) |
| publish | 2500 | 0.4 ms (0.4–0.5) | 5.7% (5.4–5.8%) |
| store | 2500 | 0.4 ms (0.4–0.4) | 4.8% (4.6–4.9%) |
| **pipeline** | 2500 | 8.0 ms (7.8–8.3) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 8.0 ms of end-to-end p50 15.8 ms — the decomposition accounts for about 51% of the measured latency; the remaining 7.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-8.8k (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 12.0 ms (11.7–12.4) | 18.4 ms (16.2–30.5) | 85.9 ms (21.6–101.4) | 0 | 0 | 2.0 ms (1.6–2.2) |
| 10 | adapter | 5 | 2500 | 15.6 ms (15.1–16.2) | 42.2 ms (19.4–104.3) | 110.8 ms (21.1–120.9) | 0 | 0 | 1.7 ms (1.3–1.8) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.9 ms (0.8–0.9) | 13.0% (12.9–13.3%) |
| reconstruct | 2500 | 1.0 ms (1.0–1.0) | 14.7% (14.6–15.0%) |
| outbox_commit | 2500 | 3.9 ms (3.8–4.0) | 55.1% (53.2–55.5%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 4.2% (4.1–4.4%) |
| publish | 2500 | 0.5 ms (0.4–0.6) | 7.2% (6.9–7.9%) |
| store | 2500 | 0.4 ms (0.4–0.4) | 5.8% (5.7–6.1%) |
| **pipeline** | 2500 | 7.0 ms (6.8–7.1) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 7.0 ms of end-to-end p50 12.0 ms — the decomposition accounts for about 58% of the measured latency; the remaining 5.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.9 ms (0.9–0.9) | 11.4% (11.2–11.6%) |
| reconstruct | 2500 | 1.0 ms (0.9–1.0) | 12.5% (12.5–12.8%) |
| outbox_commit | 2500 | 4.7 ms (4.6–4.8) | 58.4% (57.6–58.8%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 7.1% (6.6–7.3%) |
| publish | 2500 | 0.4 ms (0.4–0.5) | 5.8% (5.6–5.9%) |
| store | 2500 | 0.4 ms (0.3–0.4) | 4.8% (4.6–4.9%) |
| **pipeline** | 2500 | 7.8 ms (7.7–8.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 7.8 ms of end-to-end p50 15.6 ms — the decomposition accounts for about 50% of the measured latency; the remaining 7.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-outbox-pcn-r30-100 (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

Fixed write rate per concurrency level: 30, 100 writes/s.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 6.0 ms (5.8–6.3) | 14.2 ms (13.1–14.4) | 15.8 ms (15.3–16.2) | 0 | 0 | 2.2 ms (2.2–2.8) |
| 1 | basyx-outbox | 5 | 2500 | 127.7 ms (125.4–130.2) | 251.0 ms (247.5–254.1) | 260.8 ms (258.4–265.0) | 0 | 0 | 2.2 ms (2.2–2.8) |
| 10 | adapter | 5 | 2500 | 6.1 ms (5.8–6.3) | 10.6 ms (9.5–13.3) | 31.0 ms (10.5–49.6) | 0 | 0 | 2.0 ms (1.9–2.2) |
| 10 | basyx-outbox | 5 | 2500 | 121.7 ms (119.5–126.0) | 248.4 ms (244.4–258.0) | 267.4 ms (264.9–337.4) | 0 | 0 | 2.0 ms (1.9–2.2) |

### Client write time

Time from sending a write to the server's answer, measured by the load generator. It is what a writer pays for the configuration under test, independent of any broker.

Late writes started more than 1ms after their scheduled time because the writer's previous write had not returned. Every write is timed from its send, so a late write's wait is not in these percentiles.

| N | k | Writes | Target rate | Achieved rate | Late | p50 | p95 | p99 |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 5 | 2500 | 30/s | 30.0/s (30.0–30.0) | 11 | 9.7 ms (9.6–10.0) | 11.6 ms (11.6–12.1) | 13.0 ms (12.3–16.2) |
| 10 | 5 | 2500 | 100/s | 100.0/s (100.0–100.1) | 3 | 9.5 ms (9.4–9.8) | 13.0 ms (12.4–14.4) | 16.4 ms (13.7–79.8) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 1.4 ms (1.3–1.5) | 24.7% (22.7–25.6%) |
| reconstruct | 2500 | 1.0 ms (1.0–1.0) | 17.0% (16.2–17.5%) |
| outbox_commit | 2500 | 2.0 ms (1.9–2.6) | 37.0% (35.8–40.2%) |
| drain | 2500 | 0.2 ms (0.2–0.2) | 4.0% (3.7–4.2%) |
| publish | 2500 | 0.6 ms (0.6–0.6) | 10.0% (9.2–10.4%) |
| store | 2500 | 0.4 ms (0.4–0.4) | 7.2% (6.6–7.5%) |
| **pipeline** | 2500 | 5.7 ms (5.6–6.2) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 5.7 ms of end-to-end p50 6.0 ms — the decomposition accounts for about 95% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 1.4 ms (1.3–1.4) | 24.5% (23.7–24.9%) |
| reconstruct | 2500 | 1.0 ms (1.0–1.0) | 18.7% (18.4–19.1%) |
| outbox_commit | 2500 | 1.8 ms (1.8–1.9) | 38.1% (35.5–40.0%) |
| drain | 2500 | 0.2 ms (0.2–0.2) | 4.2% (4.1–6.7%) |
| publish | 2500 | 0.4 ms (0.4–0.4) | 8.2% (7.9–8.5%) |
| store | 2500 | 0.3 ms (0.3–0.3) | 6.2% (5.9–6.3%) |
| **pipeline** | 2500 | 5.5 ms (5.4–5.6) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 5.5 ms of end-to-end p50 6.1 ms — the decomposition accounts for about 89% of the measured latency; the remaining 0.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-pcn-r30-100 (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

Fixed write rate per concurrency level: 30, 100 writes/s.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 6.0 ms (6.0–7.2) | 10.8 ms (10.7–12.9) | 12.0 ms (11.5–15.7) | 0 | 0 | 2.3 ms (2.1–3.1) |
| 10 | adapter | 5 | 2500 | 5.3 ms (5.1–6.5) | 8.9 ms (8.6–10.6) | 10.6 ms (9.9–12.8) | 0 | 0 | 2.0 ms (1.9–3.8) |

### Client write time

Time from sending a write to the server's answer, measured by the load generator. It is what a writer pays for the configuration under test, independent of any broker.

Late writes started more than 1ms after their scheduled time because the writer's previous write had not returned. Every write is timed from its send, so a late write's wait is not in these percentiles.

| N | k | Writes | Target rate | Achieved rate | Late | p50 | p95 | p99 |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 5 | 2500 | 30/s | 30.0/s (30.0–30.0) | 0 | 5.1 ms (4.9–5.9) | 6.4 ms (6.3–7.6) | 7.3 ms (6.7–9.2) |
| 10 | 5 | 2500 | 100/s | 100.0/s (99.9–100.0) | 0 | 4.1 ms (4.1–5.9) | 5.5 ms (5.3–8.1) | 6.3 ms (6.0–8.9) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 1.4 ms (1.2–1.5) | 23.9% (21.8–25.2%) |
| reconstruct | 2500 | 1.0 ms (0.9–1.0) | 16.7% (14.8–16.8%) |
| outbox_commit | 2500 | 2.0 ms (1.9–2.9) | 36.7% (34.1–42.3%) |
| drain | 2500 | 0.2 ms (0.2–0.2) | 3.9% (3.5–4.0%) |
| publish | 2500 | 0.7 ms (0.7–0.7) | 11.4% (10.1–12.1%) |
| store | 2500 | 0.5 ms (0.5–0.5) | 8.1% (7.1–8.3%) |
| **pipeline** | 2500 | 5.8 ms (5.7–6.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 5.8 ms of end-to-end p50 6.0 ms — the decomposition accounts for about 96% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 1.2 ms (1.2–1.2) | 22.9% (19.2–23.7%) |
| reconstruct | 2500 | 0.9 ms (0.9–0.9) | 17.7% (14.7–17.9%) |
| outbox_commit | 2500 | 1.8 ms (1.8–3.0) | 37.8% (37.3–49.0%) |
| drain | 2500 | 0.2 ms (0.2–0.2) | 4.2% (3.4–4.3%) |
| publish | 2500 | 0.5 ms (0.5–0.5) | 9.7% (7.8–9.8%) |
| store | 2500 | 0.4 ms (0.4–0.4) | 7.4% (5.9–7.5%) |
| **pipeline** | 2500 | 5.3 ms (5.1–6.3) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 5.3 ms of end-to-end p50 5.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-rename (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 12.5 ms (11.7–20.2) | 29.7 ms (15.8–70.6) | 33.1 ms (16.6–114.3) | 0 | 0 | 2.0 ms (1.9–3.4) |
| 2 | adapter | 5 | 2500 | 16.2 ms (16.1–20.5) | 52.3 ms (31.0–101.8) | 116.4 ms (33.3–124.6) | 0 | 0 | 1.7 ms (1.6–3.8) |
| 5 | adapter | 5 | 2500 | 15.7 ms (15.4–23.0) | 36.4 ms (19.5–76.4) | 105.4 ms (21.8–120.4) | 0 | 0 | 1.7 ms (1.6–4.5) |
| 10 | adapter | 5 | 2500 | 15.5 ms (15.4–19.3) | 29.6 ms (21.4–89.7) | 48.2 ms (30.9–126.5) | 0 | 0 | 1.7 ms (1.6–3.7) |
| 20 | adapter | 5 | 2500 | 15.5 ms (14.6–19.1) | 29.4 ms (18.9–49.0) | 34.5 ms (20.7–111.3) | 0 | 0 | 1.8 ms (1.6–3.5) |
| 50 | adapter | 5 | 2500 | 14.2 ms (14.0–19.4) | 19.3 ms (19.2–30.1) | 24.6 ms (21.1–32.9) | 0 | 0 | 1.8 ms (1.8–3.6) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2505 | 0.9 ms (0.9–0.9) | 12.9% (7.8–13.2%) |
| reconstruct | 2505 | 1.0 ms (1.0–1.0) | 14.9% (8.6–15.3%) |
| outbox_commit | 2505 | 4.0 ms (3.8–8.5) | 55.3% (54.1–72.7%) |
| drain | 2505 | 0.3 ms (0.3–0.3) | 4.0% (2.9–4.0%) |
| publish | 2505 | 0.5 ms (0.5–0.5) | 7.1% (4.2–7.3%) |
| store | 2505 | 0.4 ms (0.4–0.4) | 5.7% (3.3–6.1%) |
| **pipeline** | 2505 | 7.1 ms (7.0–11.7) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 7.1 ms of end-to-end p50 12.5 ms — the decomposition accounts for about 57% of the measured latency; the remaining 5.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2505; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.9 ms (0.9–0.9) | 11.0% (7.6–11.2%) |
| reconstruct | 2500 | 1.0 ms (1.0–1.0) | 12.6% (8.5–12.8%) |
| outbox_commit | 2500 | 5.0 ms (4.7–8.6) | 58.2% (58.0–73.4%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 7.5% (3.1–7.8%) |
| publish | 2500 | 0.4 ms (0.4–0.4) | 5.6% (3.8–5.8%) |
| store | 2500 | 0.4 ms (0.3–0.4) | 4.7% (3.1–4.8%) |
| **pipeline** | 2500 | 8.3 ms (7.9–11.7) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 8.3 ms of end-to-end p50 16.2 ms — the decomposition accounts for about 51% of the measured latency; the remaining 8.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.9 ms (0.9–0.9) | 11.5% (7.1–11.6%) |
| reconstruct | 2500 | 1.0 ms (1.0–1.0) | 13.2% (7.9–13.2%) |
| outbox_commit | 2500 | 4.7 ms (4.6–9.8) | 58.2% (57.6–75.8%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 6.9% (3.0–7.2%) |
| publish | 2500 | 0.4 ms (0.4–0.4) | 5.5% (3.4–5.8%) |
| store | 2500 | 0.3 ms (0.3–0.3) | 4.6% (2.8–4.9%) |
| **pipeline** | 2500 | 8.0 ms (7.7–12.8) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 8.0 ms of end-to-end p50 15.7 ms — the decomposition accounts for about 51% of the measured latency; the remaining 7.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.9 ms (0.9–0.9) | 11.4% (8.3–11.7%) |
| reconstruct | 2500 | 1.0 ms (1.0–1.0) | 13.3% (9.3–13.5%) |
| outbox_commit | 2500 | 4.7 ms (4.6–7.9) | 57.9% (55.9–71.8%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 7.1% (3.4–9.3%) |
| publish | 2500 | 0.4 ms (0.4–0.4) | 5.3% (3.7–5.5%) |
| store | 2500 | 0.3 ms (0.3–0.3) | 4.5% (3.1–4.6%) |
| **pipeline** | 2500 | 8.0 ms (7.8–11.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 8.0 ms of end-to-end p50 15.5 ms — the decomposition accounts for about 52% of the measured latency; the remaining 7.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.9 ms (0.9–0.9) | 11.7% (8.4–12.0%) |
| reconstruct | 2500 | 1.0 ms (1.0–1.0) | 13.5% (9.6–13.8%) |
| outbox_commit | 2500 | 4.6 ms (4.5–7.8) | 59.2% (58.7–72.2%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 5.7% (3.5–6.8%) |
| publish | 2500 | 0.4 ms (0.4–0.4) | 4.9% (3.5–5.2%) |
| store | 2500 | 0.3 ms (0.3–0.3) | 4.0% (2.8–4.4%) |
| **pipeline** | 2500 | 7.7 ms (7.4–10.8) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 7.7 ms of end-to-end p50 15.5 ms — the decomposition accounts for about 50% of the measured latency; the remaining 7.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.9 ms (0.9–0.9) | 12.0% (7.9–12.6%) |
| reconstruct | 2500 | 1.0 ms (1.0–1.0) | 13.7% (9.0–14.5%) |
| outbox_commit | 2500 | 4.6 ms (4.2–8.2) | 59.2% (57.0–73.4%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 5.5% (3.5–6.0%) |
| publish | 2500 | 0.4 ms (0.3–0.4) | 5.2% (3.2–5.4%) |
| store | 2500 | 0.3 ms (0.3–0.3) | 4.3% (2.7–4.4%) |
| **pipeline** | 2500 | 7.5 ms (7.3–11.4) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 7.5 ms of end-to-end p50 14.2 ms — the decomposition accounts for about 53% of the measured latency; the remaining 6.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## Submodel-size axis

The commit-to-broker p50 of the adapter arm at the measured dataset sizes, one snapshot and stack rebuild per size. Only the adapter arm is shown: at N=10 the in-request arm's distribution is over survivors (see above) and its figure is not interpretable. `vs. smallest` is the row's p50 over the smallest size of its group — the Stage-1 ~8.8 kB baseline when it is present, whose ratio is 1.0 by definition. Groups are kept apart by transport as well as backend and placement: a Kafka figure and an MQTT figure are not the same quantity, so mixing them into one ratio base would be the same defect the main table warns about.

The two placements are the ticket's trap table. A **top-level** probe's root is one row, so on PostgreSQL the document size never reaches the publish path; a probe **nested inside the dataset's Payload container** has the whole submodel as its root, so on PostgreSQL the cost scales with the submodel like it already does on MongoDB — where every PATCH rewrites and re-emits the whole document regardless of placement. A flat PostgreSQL/nested column would therefore be an artefact of the probe's position, and measuring only one placement could not tell that apart from a backend property.

| Backend | Transport | Placement | Submodel | N=1 p50 | N=10 p50 | N=1 vs. smallest | N=10 vs. smallest |
|---|---|---|---:|---:|---:|---:|---:|
| mongodb | kafka | nested | 8800 B | 1.5 ms (1.4–1.8) | 9.0 ms (6.8–17.9) | 1.00× | 1.00× |
| mongodb | kafka | nested | 50000 B | 5.7 ms (5.7–5.9) | 878.7 ms (868.2–901.6) | 3.82× | 97.40× |
| mongodb | kafka | nested | 200000 B | 105.5 ms (21.8–179.8) | 2727.1 ms (2674.7–3157.6) | 70.12× | 302.27× |
| mongodb | kafka | top-level | 8800 B | 1.5 ms (1.4–1.7) | 19.5 ms (10.7–23.2) | 1.00× | 1.00× |
| mongodb | kafka | top-level | 50000 B | 5.8 ms (5.7–6.0) | 848.5 ms (823.9–851.2) | 3.99× | 43.40× |
| mongodb | kafka | top-level | 200000 B | 1994.7 ms (1667.0–2010.8) | 3108.5 ms (3025.8–3148.8) | 1364.27× | 159.01× |
| postgresql | kafka | nested | 8800 B | 12.0 ms (11.7–12.4) | 15.6 ms (15.1–16.2) | 1.00× | 1.00× |
| postgresql | kafka | nested | 50000 B | 12.8 ms (12.2–13.2) | 15.8 ms (15.7–16.6) | 1.07× | 1.01× |
| postgresql | kafka | nested | 200000 B | 16.2 ms (15.6–17.5) | 28.7 ms (28.1–36.3) | 1.35× | 1.84× |
| postgresql | kafka | top-level | 8800 B | 11.8 ms (11.6–12.1) | 15.8 ms (15.1–16.3) | 1.00× | 1.00× |
| postgresql | kafka | top-level | 50000 B | 12.2 ms (12.1–12.5) | 15.9 ms (15.7–16.3) | 1.04× | 1.00× |
| postgresql | kafka | top-level | 200000 B | 16.3 ms (15.6–17.3) | 31.8 ms (30.3–39.3) | 1.39× | 2.01× |

## Notes

All runs come from campaign `eval-2026-12-16` at adapter commit `02144bf` (2026-12-16/17), MongoDB on BaSyx Java 2.0.0-milestone-17 and PostgreSQL on BaSyx Go 1.1.6. The adapter reports a change at the element that changed (a list or an annotated relationship element as a whole); for the top-level probe of the value sweeps that is the same element as before. Each cell has 500 ops after a 1000-op sanity gate at N=1, 5 repeats via `evaluation/compose/run-ordering.sh`, and the Docker VM held only the idle buildkit container before every block. MongoDB repeats share one stack per invocation. Every PostgreSQL repeat is its own stack start (`STACK_PER_REPEAT=1`), with `wal-<i>.txt` per start in the run directories under `evaluation/ordering/results/`. The probe is a single element of a single submodel, so the value sweeps pass every event through one serial pipeline, and their N=10 figures include the queue in front of it.

**PostgreSQL runs through the adapter's replica.** The adapter applies each commit to its own replica database and reconstructs from there. `outbox_commit` (the replica transaction that also writes the adapter's own outbox) is the largest phase: p50 4.1 ms of a 7.2 ms pipeline at N=1 in `postgres-kafka`. The end-to-end p50 is 12.4 ms at N=1 and 15.8 ms at N=10. Stack start 1 of that cell ran with an elevated `sync_ms_per_sync` (4.98 against 2.17-3.50 in starts 2-5) and sets the upper end of the N=1 p50 (20.2 ms) and of the N=10 p50 (19.8 ms). The N=1 p99 of starts 2-4 is about 102-104 ms against 18-32 ms in starts 1 and 5, a split the fsync level does not explain: start 2 has the lowest `sync_ms_per_sync` (2.17) and a p99 of 103 ms. As on the write path, the replica shares the host's disk with BaSyx' database here, and the p50 level differs between stack starts. `outbox_commit` covers writing the adapter's outbox and committing the replica transaction, fsync included. The same holds in two other cells: in `postgres-kafka-rename` starts 1 and 3 (`sync_ms_per_sync` 4.97 and 5.27) set the upper p50 end at every level (N=1 19.5 and 20.2 ms against 11.7-12.5 ms), and in the PCN L-off cell start 1 (3.19) sets it at N=1 (7.2 ms) and N=10 (6.5 ms).

**Fixed rate against closed loop.** The PCN cells write at a fixed rate (30 writes/s at N=1, 100 at N=10). There the adapter's p50 is 6.0 / 5.3 ms (L-off, adapter alone) and 6.0 / 6.1 ms (L-on, with BaSyx Go's outbox on the same commits), and the pipeline accounts for 89-101 % of it (L-off 96 / 101 %, L-on 95 / 89 %, separate medians, so a share can exceed 100 %). The value sweep writes in closed loop as fast as the writers go, and it also differs from PCN in submodel, element and operation (PATCH of a value against POST of a record), so its 12.4 ms and the PCN cells' 6.0 ms are not comparable. A record POST is reported as the creation of that record, so each PCN event carries one record.

**PCN delivery, adapter against BaSyx Go's outbox.** On the same commits (L-on), the outbox's events reach the broker at p50 127.7 ms (N=1) and 121.7 ms (N=10), against 6.0 and 6.1 ms for the adapter. Its four workers per sink poll and wait 250 ms after an empty poll (BaSyx Go 1.1.6 source, see the runbook; not from these data). The outbox keeps commit order within each submodel and exchanges events of different submodels: 1.1-2.3 inverted pairs per event, median 1.2 at N=1 and 1.9 at N=10 (gate 1179-1237 of 1000 events, N=1 552-653 of 500, N=10 916-1153 of 500), 0 within a submodel, no loss. The pair rate divides by n(n-1)/2, so quote it per event, not as a percentage. The client write time at the same rate is 5.1 / 4.1 ms p50 in the L-off cell and 9.7 / 9.5 ms in the L-on cell. The two cells ran back to back on the same evening, but each start is its own stack, so the difference is not isolated to the outbox. A write is timed from its actual send, so a late write's wait is not in these percentiles. L-on start 1 missed the late limit (26 of 500 at N=1) and was rerun once, whole, under the rule fixed before the campaign. The missed result is in `latency-results/superseded/`, and the rerun takes its place.

**BaSyx' Kafka arm on milestone-17.** In the MongoDB Kafka sets the in-request arm (basyx) has a p50 of 5.9-6.5 ms per repeat at N=1 (`mongo-kafka-c2b`, `mongo-kafka-c2a`, `mongo-kafka-c2b-bridge`), above the adapter's 1.4-1.8 ms per repeat in the same runs. An explanatory control outside the campaign relates this to the BaSyx producer's `linger.ms` of 5 ms (`basyx-java-linger-control-results.md`, not campaign data, run on an earlier adapter build).

**Bridge.** `mongo-kafka-c2b-bridge` adds `cmd/bridge` as a third arm on the same load. At N=1 the bridge's p50 is 1.68 ms against the adapter's 1.61 ms. Paired by repeat, the bridge is above the adapter in 4 of 5 repeats (+0.05 to +0.32 ms) and 0.02 ms below it in one. At N=10 the medians are 8.1 ms (bridge) and 8.6 ms (adapter). Paired by repeat, the bridge is faster in 4 of 5 (-0.4 to -9.2 ms) and slower in one (+6.7 ms). The upper ends of both arms' N=10 ranges come from one repeat at 27-34 ms. The bridge arm was clean in all 5 repeats, with no duplicate.

**Rename and delete.** `*-rename` and `*-delete` run the protocol at levels 1, 2, 5, 10, 20, 50 with 500 ops. The adapter arm is clean at every level in `mongo-kafka-c2b` and `postgres-kafka`. `mongo-kafka-c2a` (pre-images off) is a degraded diagnostic: from N=2 on many of its events cannot be matched (rename: 1452 of 2500 samples at N=2, 523 at N=10, 51 at N=50), so its latency rows there describe survivors. On MongoDB the in-request arm (basyx) loses 48-50 % of the committed values at N=2 and 70-82 % from N=5 on, per repeat, on both workloads and in both the c2a and the c2b cells: it emits an event per write, but those events carry stale values (`Lost` = `Stale`). On rename it loses 1 of 501 at N=1 in every repeat. On rename at N=1 the truth counts 2505 commits against 2500 adapter samples with nothing lost, on both backends: in every repeat the adapter delivers 501 events, one of which repeats a value already delivered, and the latency counts only the first arrival of a value.

**Size axis.** The size-axis cells run on their own snapshots (`axis-8.8k`, `axis-50k`, `axis-200k`, 200 shells each), not on the 40,000-shell dataset. The MongoDB snapshots are the ones seeded on BaSyx Java 2.0.0-milestone-17 (`eval-snapshots-m17`). The six MongoDB cells first ran on the milestone-10 snapshots by mistake and were rerun on 2026-12-17; only the rerun is curated. On PostgreSQL the nested probe stays with the top-level one: N=1 p50 12.0 / 12.8 / 16.2 ms (nested) and 11.8 / 12.2 / 16.3 ms (top-level) at 8.8 / 50 / 200 kB, 1.39x at 200 kB for the top-level probe (2.01x at N=10), from the unrounded medians. On MongoDB, where each write replaces the whole document and the adapter compares the two states, the 200 kB cells reach 2.0 s (top-level) and 105 ms (nested) at N=1. The nested cell's repeats share one stack and rise steadily (21.8, 98.5, 105.5, 144.1, 179.8 ms): a backlog builds slowly there. At 200 kB the reconstruct phase is 94 / 93 % of the MongoDB pipeline at N=1 (top-level / nested phase p50 17.6 / 19.3 ms of a pipeline p50 of 18.7 / 20.7 ms).

**Processing rates at 200 kB (derived).** The writer rate is `ops / duration_sec` of the result JSONs (median over repeats). On MongoDB top-level (`mongo-kafka-c2b-200k_*`) 500 writes take 6.40 s, 78 writes/s. The adapter's rate follows from the backlog the last write meets, `500 / r_adapter - 500 / r_writer` = p99: 51 commits/s gives the measured p99 of 3.45 s. So 51 is back-computed from p99, not measured directly. The same derivation reproduces 80 / 57 (MongoDB) and 291 / 44 (PostgreSQL nested) on the previous campaign's sets. It only applies where a backlog has built by the last write. On PostgreSQL (241 / 246 writes/s nested / top-level) the latency stays low. On MongoDB nested the writer's 46 writes/s sit just below a pipeline capacity of about 48 commits/s (pipeline p50 20.7 ms), so the backlog grows only slowly and the formula does not give a rate.

**The L-on run directory's `README.md`** is the block's harness README and still tabulates the superseded start 1. The rerun's README is beside it as `README-rerun1.md`, its `wal-1.txt` takes the place of the superseded start's, which is in `superseded/`.
