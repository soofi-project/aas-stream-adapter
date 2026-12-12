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
| Dataset | synthetic, 40000 shells / 240000 submodels (seed-snapshot 'synthetic'; size-axis cells on the axis-8.8k/50k/200k snapshots, 200 shells each). Value sweeps probe OrderingProbe on urn:synthetic:writepath:submodel:000009:00; rename, nested, delete and PCN workloads probe elements of their own, recorded per result file |
| Submodel size | ~8.8 kB p50 (generator default; the per-run sizes of a sweep are recorded in each result file and rendered by the size-axis table) |
| Container limits | BaSyx 4 CPU / 4 GiB, database 4 CPU / 8 GiB, Kafka 2 CPU / 2 GiB, adapter 2 CPU / 1 GiB |
| BaSyx Java | 2.0.0-milestone-17 (MongoDB arms, campaign eval-2026-12-m17) |
| BaSyx Go | 1.1.6 (PostgreSQL arms, campaign eval-2026-12-15) |
| Adapter commit | MongoDB 8b77ce4 (tag eval-2026-12-m17), PostgreSQL 401bae7 (tag eval-2026-12-15), adapter and bridge code identical between the two |

## mongo-kafka-c2a (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1.4 ms (1.4–1.7) | 3.1 ms (2.7–4.7) | 6.5 ms (5.9–7.8) | 0 | 0 | 3.8 ms (3.7–3.8) |
| 1 | basyx | 5 | 2500 | 6.0 ms (5.9–6.5) | 6.7 ms (6.5–7.9) | 10.6 ms (10.2–11.7) | 0 | 0 | 3.8 ms (3.7–3.8) |
| 10 | adapter | 5 | 597 | 2.6 ms (1.6–2.9) | 5.8 ms (5.3–83.9) | 7.4 ms (6.2–109.3) | 13 | 1903 | 7.0 ms (6.6–7.2) |
| 10 | basyx | 5 | 631 | 0.0 ms (0.0–1.0) | 3.9 ms (3.3–7.9) | 5.7 ms (4.7–14.7) | 279 | 1869 | 7.0 ms (6.6–7.2) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.9% (1.8–2.0%) |
| reconstruct | 2500 | 0.8 ms (0.8–0.8) | 52.3% (44.7–53.0%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.1% (0.1–0.1%) |
| publish | 2500 | 0.4 ms (0.4–0.6) | 26.5% (26.1–32.3%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 19.0% (18.8–21.1%) |
| **pipeline** | 2500 | 1.5 ms (1.5–1.8) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.3% (1.3–1.5%) |
| reconstruct | 2500 | 0.8 ms (0.7–1.0) | 51.3% (40.7–52.5%) |
| handoff | 2500 | 0.0 ms (0.0–0.1) | 4.5% (3.7–9.9%) |
| publish | 2500 | 0.4 ms (0.3–0.6) | 22.9% (22.8–25.5%) |
| store | 2500 | 0.3 ms (0.3–0.6) | 19.9% (19.6–22.6%) |
| **pipeline** | 2500 | 1.7 ms (1.6–2.7) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.7 ms of end-to-end p50 2.6 ms — the decomposition accounts for about 65% of the measured latency; the remaining 0.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a-delete (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 0.5 ms (0.5–1.0) | 5.2 ms (4.6–5.7) | 7.4 ms (6.2–7.9) | 0 | 0 | 3.8 ms (3.6–3.9) |
| 1 | basyx | 5 | 2500 | 6.1 ms (5.8–6.6) | 10.1 ms (9.9–11.2) | 11.9 ms (11.5–12.8) | 0 | 0 | 3.8 ms (3.6–3.9) |
| 2 | adapter | 5 | 1350 | 0.5 ms (0.5–1.0) | 1.2 ms (1.1–1.6) | 5.3 ms (4.0–6.7) | 0 | 1150 | 4.3 ms (4.2–4.4) |
| 2 | basyx | 5 | 1256 | 5.9 ms (5.8–6.5) | 6.5 ms (6.2–8.0) | 11.1 ms (9.9–12.0) | 0 | 1244 | 4.3 ms (4.2–4.4) |
| 5 | adapter | 5 | 1058 | 0.5 ms (0.5–1.1) | 1.6 ms (1.2–48.3) | 2.3 ms (1.8–98.7) | 0 | 1442 | 5.3 ms (5.3–5.5) |
| 5 | basyx | 5 | 546 | 3.9 ms (3.6–4.4) | 4.9 ms (4.8–5.7) | 6.1 ms (4.9–30.7) | 6 | 1954 | 5.3 ms (5.3–5.5) |
| 10 | adapter | 5 | 825 | 0.9 ms (0.9–1.6) | 2.9 ms (2.5–32.6) | 4.2 ms (3.6–65.6) | 0 | 1675 | 5.8 ms (5.7–6.2) |
| 10 | basyx | 5 | 611 | 0.6 ms (0.5–2.5) | 4.8 ms (4.4–31.3) | 5.9 ms (5.8–68.9) | 129 | 1889 | 5.8 ms (5.7–6.2) |
| 20 | adapter | 5 | 193 | 2.9 ms (2.1–3.8) | 10.2 ms (4.3–77.5) | 12.1 ms (4.7–110.8) | 1 | 2307 | 7.2 ms (6.9–8.1) |
| 20 | basyx | 5 | 584 | -2.1 ms (-2.4–-2.1) | 3.8 ms (2.8–17.9) | 4.7 ms (4.4–31.7) | 384 | 1916 | 7.2 ms (6.9–8.1) |
| 50 | adapter | 5 | 35 | 5.3 ms (0.9–11.1) | 81.7 ms (6.0–122.1) | 81.7 ms (6.0–122.1) | 0 | 2465 | 9.2 ms (8.6–9.5) |
| 50 | basyx | 5 | 570 | -4.2 ms (-4.6–-3.9) | 1.8 ms (1.0–24.9) | 5.5 ms (2.1–46.2) | 482 | 1930 | 9.2 ms (8.6–9.5) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 2.6% (2.2–2.7%) |
| reconstruct | 2500 | 0.1 ms (0.1–0.1) | 9.5% (7.3–9.7%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.2% (0.2–0.2%) |
| publish | 2500 | 0.4 ms (0.4–0.6) | 51.4% (50.0–54.7%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 36.4% (35.5–37.5%) |
| **pipeline** | 2500 | 0.9 ms (0.8–1.2) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 0.9 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.7% (1.3–1.8%) |
| reconstruct | 2500 | 0.1 ms (0.1–0.1) | 6.7% (5.0–7.0%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 26.8% (26.3–28.5%) |
| publish | 2500 | 0.3 ms (0.3–0.6) | 37.2% (36.3–38.7%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 27.9% (26.4–28.3%) |
| **pipeline** | 2500 | 1.0 ms (0.9–1.4) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.0 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.7% (1.4–1.7%) |
| reconstruct | 2500 | 0.1 ms (0.1–0.1) | 6.8% (5.7–6.8%) |
| handoff | 2500 | 0.4 ms (0.4–0.5) | 29.7% (29.4–30.9%) |
| publish | 2500 | 0.3 ms (0.3–0.4) | 33.8% (33.5–34.3%) |
| store | 2500 | 0.3 ms (0.2–0.3) | 28.2% (27.7–28.3%) |
| **pipeline** | 2500 | 1.0 ms (0.9–1.3) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.0 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.5% (1.5–1.5%) |
| reconstruct | 2500 | 0.1 ms (0.1–0.1) | 6.2% (5.6–6.5%) |
| handoff | 2500 | 0.5 ms (0.4–0.7) | 32.3% (32.0–33.5%) |
| publish | 2500 | 0.3 ms (0.3–0.5) | 32.1% (31.3–32.3%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 27.8% (27.2–28.0%) |
| **pipeline** | 2500 | 1.1 ms (1.1–1.6) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.1 ms of end-to-end p50 0.9 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.2% (1.2–1.3%) |
| reconstruct | 2500 | 0.1 ms (0.1–0.1) | 5.3% (4.9–5.6%) |
| handoff | 2500 | 0.5 ms (0.5–0.7) | 41.3% (38.7–42.1%) |
| publish | 2500 | 0.3 ms (0.3–0.5) | 26.8% (26.6–27.7%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 25.4% (25.0–26.6%) |
| **pipeline** | 2500 | 1.3 ms (1.2–1.7) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.3 ms of end-to-end p50 2.9 ms — the decomposition accounts for about 43% of the measured latency; the remaining 1.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 18.1% (1.2–47.8%) |
| reconstruct | 1941 | 0.1 ms (0.1–0.1) | 5.0% (2.8–5.6%) |
| handoff | 1941 | 0.5 ms (0.4–0.6) | 34.9% (22.6–42.5%) |
| publish | 1941 | 0.3 ms (0.3–0.3) | 21.7% (13.9–26.2%) |
| store | 1941 | 0.3 ms (0.2–0.3) | 20.4% (12.9–24.5%) |
| **pipeline** | 2500 | 0.9 ms (0.9–1.1) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 0.9 ms of end-to-end p50 5.3 ms — the decomposition accounts for about 18% of the measured latency; the remaining 4.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 25; duplicate commit keys 0.

## mongo-kafka-c2a-rename (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1.4 ms (1.4–1.7) | 5.2 ms (3.5–6.1) | 6.8 ms (6.0–7.6) | 0 | 0 | 3.8 ms (3.7–3.8) |
| 1 | basyx | 5 | 2500 | 6.0 ms (6.0–6.5) | 9.3 ms (8.5–10.1) | 11.0 ms (10.7–11.6) | 0 | 0 | 3.8 ms (3.7–3.8) |
| 2 | adapter | 5 | 1358 | 1.5 ms (1.5–1.8) | 2.6 ms (2.3–6.0) | 5.5 ms (3.3–76.4) | 0 | 1142 | 4.5 ms (4.5–4.7) |
| 2 | basyx | 5 | 1260 | 5.8 ms (5.7–6.3) | 6.2 ms (6.0–7.1) | 9.4 ms (6.4–12.6) | 2 | 1240 | 4.5 ms (4.5–4.7) |
| 5 | adapter | 5 | 1089 | 1.6 ms (1.5–1.8) | 3.6 ms (3.3–4.3) | 4.7 ms (4.1–7.1) | 35 | 1411 | 5.8 ms (5.5–6.1) |
| 5 | basyx | 5 | 570 | 3.2 ms (3.0–3.6) | 4.4 ms (4.0–5.5) | 5.9 ms (4.1–7.3) | 37 | 1930 | 5.8 ms (5.5–6.1) |
| 10 | adapter | 5 | 611 | 2.1 ms (1.9–2.8) | 5.8 ms (5.2–6.3) | 7.1 ms (5.9–8.5) | 14 | 1889 | 7.0 ms (6.6–7.3) |
| 10 | basyx | 5 | 592 | 0.0 ms (0.0–0.5) | 4.0 ms (3.5–4.9) | 4.8 ms (4.4–11.6) | 265 | 1908 | 7.0 ms (6.6–7.3) |
| 20 | adapter | 5 | 66 | 6.6 ms (5.8–47.0) | 146.7 ms (65.9–202.4) | 146.7 ms (65.9–202.4) | 5 | 2434 | 9.2 ms (9.1–10.7) |
| 20 | basyx | 5 | 490 | -3.8 ms (-4.8–-3.5) | 1.9 ms (1.0–2.9) | 4.2 ms (2.3–7.4) | 406 | 2010 | 9.2 ms (9.1–10.7) |
| 50 | adapter | 5 | 39 | 5.8 ms (-12.4–22.7) | 162.1 ms (35.6–260.5) | 162.1 ms (35.6–260.5) | 11 | 2461 | 39.5 ms (23.1–48.2) |
| 50 | basyx | 5 | 633 | -34.5 ms (-43.1–-17.9) | -13.4 ms (-19.4–31.6) | -7.5 ms (-10.1–36.0) | 618 | 1867 | 39.5 ms (23.1–48.2) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2505 | 0.0 ms (0.0–0.0) | 1.8% (1.7–1.9%) |
| reconstruct | 2505 | 0.8 ms (0.8–0.8) | 52.5% (44.2–53.6%) |
| handoff | 2505 | 0.0 ms (0.0–0.0) | 0.2% (0.2–0.2%) |
| publish | 2505 | 0.4 ms (0.4–0.6) | 26.6% (25.7–32.8%) |
| store | 2505 | 0.3 ms (0.3–0.4) | 18.8% (18.6–21.1%) |
| **pipeline** | 2505 | 1.5 ms (1.5–1.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2505; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.5% (1.3–1.5%) |
| reconstruct | 2500 | 0.8 ms (0.8–0.8) | 51.8% (43.2–53.3%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 4.6% (3.3–9.5%) |
| publish | 2500 | 0.4 ms (0.4–0.6) | 24.1% (23.6–26.9%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 18.4% (18.0–19.0%) |
| **pipeline** | 2500 | 1.6 ms (1.5–2.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.4% (1.3–1.5%) |
| reconstruct | 2500 | 0.8 ms (0.8–0.8) | 52.7% (46.5–53.3%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 3.8% (3.3–7.0%) |
| publish | 2500 | 0.3 ms (0.3–0.4) | 23.0% (22.4–24.5%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 19.2% (19.0–20.8%) |
| **pipeline** | 2500 | 1.6 ms (1.5–1.8) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.6 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 95% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.4% (1.3–1.4%) |
| reconstruct | 2500 | 0.8 ms (0.8–0.8) | 50.9% (47.9–53.2%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 4.9% (3.4–6.2%) |
| publish | 2500 | 0.4 ms (0.4–0.5) | 23.2% (22.7–24.1%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 19.9% (18.5–20.4%) |
| **pipeline** | 2500 | 1.8 ms (1.7–2.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.8 ms of end-to-end p50 2.1 ms — the decomposition accounts for about 84% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.3% (1.2–1.3%) |
| reconstruct | 2500 | 0.8 ms (0.8–0.9) | 53.9% (50.5–55.5%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 3.6% (3.1–4.9%) |
| publish | 2500 | 0.3 ms (0.3–0.4) | 22.0% (21.7–23.2%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 18.8% (18.6–20.1%) |
| **pipeline** | 2500 | 1.6 ms (1.5–2.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.6 ms of end-to-end p50 6.6 ms — the decomposition accounts for about 24% of the measured latency; the remaining 5.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.1% (1.1–1.2%) |
| reconstruct | 2500 | 0.7 ms (0.7–0.7) | 56.6% (55.6–57.5%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 2.9% (2.3–3.2%) |
| publish | 2500 | 0.3 ms (0.3–0.3) | 21.4% (21.2–21.5%) |
| store | 2500 | 0.2 ms (0.2–0.2) | 18.3% (17.7–18.7%) |
| **pipeline** | 2500 | 1.3 ms (1.2–1.3) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.3 ms of end-to-end p50 5.8 ms — the decomposition accounts for about 22% of the measured latency; the remaining 4.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1.4 ms (1.4–1.6) | 2.8 ms (2.7–5.8) | 6.5 ms (5.1–7.9) | 0 | 0 | 3.7 ms (3.5–3.9) |
| 1 | basyx | 5 | 2500 | 5.9 ms (5.8–6.5) | 7.0 ms (6.5–9.3) | 10.7 ms (9.9–12.8) | 0 | 0 | 3.7 ms (3.5–3.9) |
| 10 | adapter | 5 | 2500 | 6.1 ms (4.4–16.0) | 10.6 ms (8.6–85.2) | 11.5 ms (10.0–116.1) | 10 | 0 | 6.7 ms (6.6–7.2) |
| 10 | basyx | 5 | 600 | 0.0 ms (0.0–2.4) | 4.0 ms (2.8–6.8) | 6.1 ms (4.9–24.2) | 252 | 1900 | 6.7 ms (6.6–7.2) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 2.0% (1.8–2.1%) |
| reconstruct | 2500 | 0.8 ms (0.8–0.8) | 52.5% (44.6–53.1%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.1% (0.1–0.1%) |
| publish | 2500 | 0.4 ms (0.4–0.6) | 26.2% (25.9–32.4%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 19.3% (18.9–21.1%) |
| **pipeline** | 2500 | 1.5 ms (1.5–1.8) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.4% (1.4–1.5%) |
| reconstruct | 2500 | 0.8 ms (0.8–0.9) | 50.1% (40.9–51.7%) |
| handoff | 2500 | 0.0 ms (0.0–0.1) | 5.0% (4.6–9.8%) |
| publish | 2500 | 0.4 ms (0.4–0.6) | 23.1% (22.4–25.0%) |
| store | 2500 | 0.3 ms (0.3–0.6) | 20.2% (19.7–22.9%) |
| **pipeline** | 2500 | 1.8 ms (1.7–2.6) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.8 ms of end-to-end p50 6.1 ms — the decomposition accounts for about 29% of the measured latency; the remaining 4.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-200k (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1426.7 ms (1116.1–1522.9) | 2434.4 ms (1922.8–2562.9) | 2494.3 ms (1968.2–2638.5) | 0 | 0 | 5.1 ms (5.0–5.2) |
| 1 | basyx | 5 | 2500 | 5.4 ms (5.3–6.0) | 6.2 ms (6.0–6.9) | 9.1 ms (7.5–9.6) | 0 | 0 | 5.1 ms (5.0–5.2) |
| 10 | adapter | 5 | 2500 | 2595.7 ms (2552.1–2636.7) | 4645.5 ms (4628.3–4705.9) | 4844.8 ms (4800.5–4916.9) | 0 | 0 | 1523.7 ms (1509.0–1560.8) |
| 10 | basyx | 5 | 701 | -1476.4 ms (-1605.1–-1445.2) | -194.5 ms (-300.0–-177.3) | -56.6 ms (-101.2–7.4) | 696 | 1799 | 1523.7 ms (1509.0–1560.8) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.1 ms (0.1–0.1) | 1.1% (1.1–1.2%) |
| reconstruct | 2500 | 15.5 ms (15.3–15.7) | 92.9% (91.5–93.0%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| publish | 2500 | 0.6 ms (0.5–0.7) | 3.7% (3.7–4.6%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 2.2% (2.2–2.8%) |
| **pipeline** | 2500 | 16.7 ms (16.5–17.1) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 16.7 ms of end-to-end p50 1426.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 1410.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.1 ms (0.1–0.1) | 1.1% (1.1–1.1%) |
| reconstruct | 2500 | 14.8 ms (14.8–15.1) | 92.3% (90.8–92.5%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| publish | 2500 | 0.6 ms (0.6–0.8) | 4.0% (4.0–5.0%) |
| store | 2500 | 0.4 ms (0.4–0.5) | 2.5% (2.4–3.1%) |
| **pipeline** | 2500 | 16.1 ms (16.0–16.6) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 16.1 ms of end-to-end p50 2595.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2579.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-50k (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 5.4 ms (5.3–5.5) | 6.1 ms (6.0–7.1) | 9.2 ms (8.1–10.0) | 0 | 0 | 4.0 ms (3.9–4.1) |
| 1 | basyx | 5 | 2500 | 5.6 ms (5.6–6.1) | 6.1 ms (6.0–7.1) | 9.2 ms (8.2–10.7) | 0 | 0 | 4.0 ms (3.9–4.1) |
| 10 | adapter | 5 | 2500 | 701.7 ms (664.5–756.4) | 1247.5 ms (1194.0–1291.4) | 1301.3 ms (1240.6–1343.5) | 0 | 0 | 201.8 ms (130.3–241.4) |
| 10 | basyx | 5 | 693 | -207.9 ms (-234.4–-177.7) | -30.6 ms (-34.0–-3.7) | -17.4 ms (-19.6–9.7) | 687 | 1807 | 201.8 ms (130.3–241.4) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.1 ms (0.1–0.1) | 1.4% (1.3–1.4%) |
| reconstruct | 2500 | 4.3 ms (4.3–4.4) | 82.4% (78.4–82.7%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.1%) |
| publish | 2500 | 0.5 ms (0.5–0.7) | 9.9% (9.5–12.4%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 6.4% (6.2–7.8%) |
| **pipeline** | 2500 | 5.3 ms (5.3–5.5) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 5.3 ms of end-to-end p50 5.4 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.1% (1.0–1.1%) |
| reconstruct | 2500 | 3.7 ms (3.6–4.0) | 84.0% (80.1–84.7%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.1%) |
| publish | 2500 | 0.3 ms (0.3–0.5) | 8.3% (8.0–10.5%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 6.6% (6.3–8.4%) |
| **pipeline** | 2500 | 4.5 ms (4.3–5.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 4.5 ms of end-to-end p50 701.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 697.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-8.8k (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1.4 ms (1.4–1.6) | 2.8 ms (2.8–4.0) | 6.2 ms (5.5–7.2) | 0 | 0 | 3.8 ms (3.7–4.0) |
| 1 | basyx | 5 | 2500 | 6.1 ms (6.0–6.5) | 6.7 ms (6.6–9.4) | 10.6 ms (10.1–12.4) | 0 | 0 | 3.8 ms (3.7–4.0) |
| 10 | adapter | 5 | 2500 | 5.4 ms (5.1–13.3) | 9.7 ms (8.1–167.2) | 11.4 ms (9.0–186.3) | 1 | 0 | 7.0 ms (6.4–7.5) |
| 10 | basyx | 5 | 588 | -0.5 ms (-0.5–0.0) | 4.0 ms (3.7–28.0) | 6.1 ms (4.5–41.4) | 295 | 1912 | 7.0 ms (6.4–7.5) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 2.0% (1.8–2.1%) |
| reconstruct | 2500 | 0.8 ms (0.8–0.8) | 53.0% (45.0–53.7%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.2% (0.1–0.2%) |
| publish | 2500 | 0.4 ms (0.4–0.6) | 26.0% (25.6–32.0%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 18.6% (18.6–21.1%) |
| **pipeline** | 2500 | 1.5 ms (1.5–1.8) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.5% (1.2–1.6%) |
| reconstruct | 2500 | 0.8 ms (0.8–1.0) | 52.4% (40.7–52.8%) |
| handoff | 2500 | 0.0 ms (0.0–0.1) | 4.1% (3.9–10.6%) |
| publish | 2500 | 0.4 ms (0.3–0.6) | 22.9% (22.4–25.1%) |
| store | 2500 | 0.3 ms (0.3–0.6) | 19.4% (19.2–22.4%) |
| **pipeline** | 2500 | 1.7 ms (1.6–2.6) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.7 ms of end-to-end p50 5.4 ms — the decomposition accounts for about 31% of the measured latency; the remaining 3.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-bridge (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1.6 ms (1.5–1.7) | 3.4 ms (2.8–3.9) | 7.1 ms (5.9–7.7) | 0 | 0 | 3.8 ms (3.7–3.9) |
| 1 | basyx | 5 | 2500 | 6.0 ms (4.9–6.4) | 7.7 ms (6.9–8.1) | 10.6 ms (10.1–11.9) | 0 | 0 | 3.8 ms (3.7–3.9) |
| 1 | bridge | 5 | 2500 | 1.6 ms (1.6–1.8) | 3.5 ms (3.0–4.0) | 6.8 ms (6.4–7.7) | 0 | 0 | 3.8 ms (3.7–3.9) |
| 10 | adapter | 5 | 2500 | 7.2 ms (6.5–20.4) | 12.9 ms (12.3–39.1) | 14.9 ms (14.7–42.8) | 15 | 0 | 9.4 ms (8.9–9.6) |
| 10 | basyx | 5 | 709 | -3.3 ms (-3.5–-1.9) | 3.5 ms (2.7–9.2) | 6.1 ms (4.0–13.5) | 466 | 1791 | 9.4 ms (8.9–9.6) |
| 10 | bridge | 5 | 2500 | 8.4 ms (6.2–9.0) | 18.2 ms (12.4–27.8) | 21.2 ms (14.4–30.0) | 15 | 0 | 9.4 ms (8.9–9.6) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 2.0% (1.9–2.0%) |
| reconstruct | 2500 | 0.8 ms (0.8–0.9) | 51.2% (50.4–52.2%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.2% (0.2–0.2%) |
| publish | 2500 | 0.5 ms (0.5–0.5) | 28.4% (27.2–29.3%) |
| store | 2500 | 0.3 ms (0.3–0.3) | 18.2% (18.1–18.7%) |
| **pipeline** | 2500 | 1.7 ms (1.6–1.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.7 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Bridge pipeline decomposition for N=1: **not recorded** — the bridge's span stream was not readable (container log or EVENT_METRICS).

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.5% (1.4–1.6%) |
| reconstruct | 2500 | 1.1 ms (1.0–1.2) | 51.1% (46.8–52.8%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 4.8% (3.6–7.6%) |
| publish | 2500 | 0.5 ms (0.4–0.6) | 23.0% (22.3–23.6%) |
| store | 2500 | 0.4 ms (0.4–0.5) | 19.7% (19.4–20.6%) |
| **pipeline** | 2500 | 2.2 ms (2.0–2.5) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 2.2 ms of end-to-end p50 7.2 ms — the decomposition accounts for about 31% of the measured latency; the remaining 5.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Bridge pipeline decomposition for N=10: **not recorded** — the bridge's span stream was not readable (container log or EVENT_METRICS).

## mongo-kafka-c2b-delete (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 0.5 ms (0.5–1.0) | 5.5 ms (4.3–5.7) | 6.9 ms (6.7–7.6) | 0 | 0 | 3.8 ms (3.6–3.9) |
| 1 | basyx | 5 | 2500 | 6.0 ms (5.9–6.6) | 10.4 ms (9.9–11.0) | 12.5 ms (11.9–12.9) | 0 | 0 | 3.8 ms (3.6–3.9) |
| 2 | adapter | 5 | 2500 | 0.5 ms (0.5–1.3) | 2.2 ms (1.4–5.2) | 6.5 ms (3.9–7.9) | 0 | 0 | 4.1 ms (3.7–4.3) |
| 2 | basyx | 5 | 1261 | 5.9 ms (5.5–6.4) | 6.9 ms (6.2–9.4) | 10.8 ms (6.4–13.1) | 0 | 1239 | 4.1 ms (3.7–4.3) |
| 5 | adapter | 5 | 2500 | 1.0 ms (1.0–1.7) | 2.0 ms (1.8–45.7) | 4.2 ms (3.7–117.0) | 0 | 0 | 5.3 ms (5.3–5.9) |
| 5 | basyx | 5 | 532 | 4.2 ms (4.0–4.5) | 5.0 ms (4.9–5.6) | 5.8 ms (5.5–15.3) | 9 | 1968 | 5.3 ms (5.3–5.9) |
| 10 | adapter | 5 | 2500 | 1.7 ms (1.5–2.6) | 3.9 ms (3.2–83.2) | 5.1 ms (4.2–108.9) | 0 | 0 | 6.0 ms (5.6–6.2) |
| 10 | basyx | 5 | 631 | 0.6 ms (0.0–1.7) | 4.8 ms (4.8–19.2) | 6.7 ms (5.7–40.6) | 166 | 1869 | 6.0 ms (5.6–6.2) |
| 20 | adapter | 5 | 2500 | 8.1 ms (5.7–79.2) | 16.2 ms (9.6–122.8) | 20.3 ms (11.1–126.3) | 0 | 0 | 7.0 ms (6.8–7.8) |
| 20 | basyx | 5 | 598 | -1.1 ms (-2.4–-0.6) | 3.5 ms (2.9–8.9) | 4.8 ms (4.1–22.4) | 361 | 1902 | 7.0 ms (6.8–7.8) |
| 50 | adapter | 5 | 2500 | 118.5 ms (47.8–142.3) | 140.9 ms (137.5–164.6) | 144.4 ms (141.5–167.4) | 0 | 0 | 9.4 ms (8.9–9.7) |
| 50 | basyx | 5 | 584 | -4.8 ms (-5.2–-4.2) | 1.5 ms (0.5–42.6) | 3.6 ms (2.5–46.7) | 513 | 1916 | 9.4 ms (8.9–9.7) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 2.6% (2.1–2.7%) |
| reconstruct | 2500 | 0.1 ms (0.1–0.1) | 9.3% (7.2–9.4%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.2% (0.2–0.2%) |
| publish | 2500 | 0.4 ms (0.4–0.6) | 51.0% (50.6–54.3%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 36.8% (35.7–37.3%) |
| **pipeline** | 2500 | 0.9 ms (0.8–1.2) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 0.9 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.6% (1.4–1.8%) |
| reconstruct | 2500 | 0.1 ms (0.1–0.1) | 6.6% (5.0–6.8%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 27.0% (26.5–28.3%) |
| publish | 2500 | 0.4 ms (0.3–0.5) | 37.0% (36.6–38.6%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 27.7% (26.7–28.3%) |
| **pipeline** | 2500 | 1.0 ms (0.9–1.5) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.0 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.6% (1.4–1.7%) |
| reconstruct | 2500 | 0.1 ms (0.1–0.1) | 6.7% (5.4–6.8%) |
| handoff | 2500 | 0.4 ms (0.4–0.5) | 30.4% (29.7–32.9%) |
| publish | 2500 | 0.3 ms (0.3–0.4) | 33.3% (33.0–33.6%) |
| store | 2500 | 0.3 ms (0.3–0.3) | 27.9% (27.1–28.6%) |
| **pipeline** | 2500 | 1.0 ms (1.0–1.3) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.0 ms of end-to-end p50 1.0 ms — the decomposition accounts for about 95% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.5% (1.4–1.6%) |
| reconstruct | 2500 | 0.1 ms (0.1–0.1) | 6.1% (5.6–6.4%) |
| handoff | 2500 | 0.5 ms (0.5–0.6) | 33.0% (31.6–34.9%) |
| publish | 2500 | 0.3 ms (0.3–0.4) | 31.9% (31.4–32.2%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 27.5% (26.5–28.2%) |
| **pipeline** | 2500 | 1.1 ms (1.1–1.5) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.1 ms of end-to-end p50 1.7 ms — the decomposition accounts for about 68% of the measured latency; the remaining 0.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.3% (1.2–1.3%) |
| reconstruct | 2500 | 0.1 ms (0.1–0.1) | 5.4% (5.1–5.6%) |
| handoff | 2500 | 0.5 ms (0.5–0.7) | 39.7% (38.6–42.3%) |
| publish | 2500 | 0.3 ms (0.3–0.4) | 27.7% (27.0–28.3%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 25.9% (24.2–26.3%) |
| **pipeline** | 2500 | 1.3 ms (1.2–1.6) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.3 ms of end-to-end p50 8.1 ms — the decomposition accounts for about 16% of the measured latency; the remaining 6.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.2% (1.2–1.3%) |
| reconstruct | 2500 | 0.1 ms (0.1–0.1) | 5.8% (5.6–5.8%) |
| handoff | 2500 | 0.4 ms (0.4–0.5) | 42.2% (41.7–42.7%) |
| publish | 2500 | 0.3 ms (0.2–0.3) | 26.2% (25.7–26.8%) |
| store | 2500 | 0.2 ms (0.2–0.3) | 24.5% (24.5–24.8%) |
| **pipeline** | 2500 | 1.0 ms (1.0–1.1) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.0 ms of end-to-end p50 118.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 117.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 25; duplicate commit keys 0.

## mongo-kafka-c2b-nested-200k (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 20.0 ms (19.7–20.3) | 23.6 ms (22.1–24.5) | 26.1 ms (24.0–27.5) | 21 | 0 | 5.7 ms (5.6–5.9) |
| 1 | basyx | 5 | 2500 | 7.1 ms (6.8–7.6) | 7.9 ms (7.7–8.6) | 9.8 ms (9.6–10.7) | 22 | 0 | 5.7 ms (5.6–5.9) |
| 10 | adapter | 5 | 2500 | 2650.2 ms (2648.2–2790.4) | 4817.0 ms (4788.4–5000.0) | 4995.8 ms (4972.3–5189.3) | 0 | 0 | 1372.9 ms (1081.4–1471.3) |
| 10 | basyx | 5 | 919 | -1379.9 ms (-1518.4–-1096.6) | -172.0 ms (-217.1–-30.6) | -16.0 ms (-53.5–5.2) | 912 | 1581 | 1372.9 ms (1081.4–1471.3) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.4 ms (0.4–0.4) | 2.1% (2.1–2.2%) |
| reconstruct | 2500 | 16.5 ms (16.3–16.9) | 85.9% (85.0–86.0%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| publish | 2500 | 1.8 ms (1.7–1.9) | 9.4% (9.2–10.0%) |
| store | 2500 | 0.5 ms (0.4–0.5) | 2.6% (2.5–2.9%) |
| **pipeline** | 2500 | 19.2 ms (19.1–19.7) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 19.2 ms of end-to-end p50 20.0 ms — the decomposition accounts for about 96% of the measured latency; the remaining 0.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.1 ms (0.1–0.1) | 1.0% (1.0–1.0%) |
| reconstruct | 2500 | 15.3 ms (15.2–15.7) | 85.3% (84.3–85.6%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| publish | 2500 | 1.8 ms (1.7–1.9) | 11.2% (10.8–11.8%) |
| store | 2500 | 0.4 ms (0.4–0.5) | 2.6% (2.4–3.0%) |
| **pipeline** | 2500 | 18.0 ms (17.6–18.3) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 18.0 ms of end-to-end p50 2650.2 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2632.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-50k (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 5.6 ms (5.6–5.8) | 6.4 ms (6.3–6.8) | 10.5 ms (7.5–12.4) | 0 | 0 | 4.1 ms (4.0–4.2) |
| 1 | basyx | 5 | 2500 | 6.0 ms (5.9–6.4) | 6.7 ms (6.5–7.1) | 11.2 ms (8.4–12.7) | 0 | 0 | 4.1 ms (4.0–4.2) |
| 10 | adapter | 5 | 2500 | 768.1 ms (740.3–841.7) | 1256.7 ms (1235.9–1342.1) | 1314.4 ms (1277.7–1377.6) | 0 | 0 | 105.7 ms (28.7–115.6) |
| 10 | basyx | 5 | 566 | -104.8 ms (-135.9–-22.4) | -15.5 ms (-21.2–-4.4) | -4.0 ms (-15.0–5.5) | 558 | 1934 | 105.7 ms (28.7–115.6) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.1 ms (0.1–0.1) | 1.3% (1.3–1.4%) |
| reconstruct | 2500 | 4.2 ms (4.2–4.3) | 76.0% (72.5–76.8%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.1% (0.0–0.1%) |
| publish | 2500 | 0.8 ms (0.8–1.0) | 15.8% (15.6–18.1%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 6.6% (6.2–8.0%) |
| **pipeline** | 2500 | 5.5 ms (5.5–5.8) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 5.5 ms of end-to-end p50 5.6 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 0.9% (0.9–0.9%) |
| reconstruct | 2500 | 3.8 ms (3.8–4.0) | 78.4% (73.8–78.8%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| publish | 2500 | 0.6 ms (0.6–0.9) | 14.4% (14.1–17.2%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 6.3% (6.2–8.0%) |
| **pipeline** | 2500 | 5.0 ms (4.9–5.6) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 5.0 ms of end-to-end p50 768.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 763.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-8.8k (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1.5 ms (1.5–1.7) | 5.7 ms (2.7–7.0) | 7.7 ms (6.0–9.0) | 0 | 0 | 3.8 ms (3.3–3.8) |
| 1 | basyx | 5 | 2500 | 6.1 ms (5.6–6.6) | 9.5 ms (6.5–11.1) | 12.2 ms (9.7–13.3) | 0 | 0 | 3.8 ms (3.3–3.8) |
| 10 | adapter | 5 | 2500 | 5.7 ms (4.2–40.6) | 10.4 ms (8.4–102.1) | 12.5 ms (9.5–116.8) | 13 | 0 | 7.4 ms (6.8–7.9) |
| 10 | basyx | 5 | 551 | 0.5 ms (0.0–1.1) | 5.2 ms (3.9–7.3) | 6.1 ms (5.2–11.8) | 215 | 1949 | 7.4 ms (6.8–7.9) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.8% (1.7–1.9%) |
| reconstruct | 2500 | 0.8 ms (0.8–0.8) | 49.4% (42.4–50.5%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.1% (0.1–0.1%) |
| publish | 2500 | 0.5 ms (0.5–0.7) | 30.0% (29.1–35.4%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 18.6% (18.2–20.4%) |
| **pipeline** | 2500 | 1.6 ms (1.5–1.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.3% (1.3–1.3%) |
| reconstruct | 2500 | 0.8 ms (0.8–0.9) | 46.5% (37.3–48.2%) |
| handoff | 2500 | 0.0 ms (0.0–0.2) | 7.1% (6.7–12.3%) |
| publish | 2500 | 0.5 ms (0.4–0.7) | 26.5% (25.8–27.4%) |
| store | 2500 | 0.4 ms (0.3–0.6) | 18.5% (18.0–21.7%) |
| **pipeline** | 2500 | 2.0 ms (1.8–2.7) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 2.0 ms of end-to-end p50 5.7 ms — the decomposition accounts for about 34% of the measured latency; the remaining 3.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-rename (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1.4 ms (1.4–1.7) | 5.4 ms (4.1–6.2) | 6.7 ms (6.5–7.6) | 0 | 0 | 3.8 ms (3.7–3.8) |
| 1 | basyx | 5 | 2500 | 6.0 ms (6.0–6.5) | 9.7 ms (8.8–10.3) | 10.8 ms (10.8–11.9) | 0 | 0 | 3.8 ms (3.7–3.8) |
| 2 | adapter | 5 | 2500 | 1.7 ms (1.6–2.1) | 3.4 ms (3.3–3.6) | 6.2 ms (3.8–7.2) | 0 | 0 | 4.4 ms (4.3–4.5) |
| 2 | basyx | 5 | 1259 | 5.8 ms (5.7–6.3) | 6.2 ms (6.0–7.0) | 8.9 ms (6.5–10.3) | 0 | 1241 | 4.4 ms (4.3–4.5) |
| 5 | adapter | 5 | 2500 | 2.3 ms (2.3–2.8) | 4.5 ms (4.2–12.9) | 5.4 ms (4.4–42.3) | 79 | 0 | 5.8 ms (5.6–6.2) |
| 5 | basyx | 5 | 584 | 3.0 ms (2.9–3.7) | 4.2 ms (3.9–12.3) | 6.0 ms (3.9–28.6) | 49 | 1916 | 5.8 ms (5.6–6.2) |
| 10 | adapter | 5 | 2500 | 5.1 ms (4.5–9.3) | 9.0 ms (7.7–32.9) | 10.1 ms (8.9–48.4) | 9 | 0 | 6.8 ms (6.5–7.6) |
| 10 | basyx | 5 | 575 | 0.0 ms (0.0–0.7) | 4.3 ms (4.0–6.4) | 5.4 ms (4.6–30.0) | 253 | 1925 | 6.8 ms (6.5–7.6) |
| 20 | adapter | 5 | 2500 | 154.1 ms (137.8–193.7) | 193.6 ms (176.1–227.1) | 196.7 ms (177.2–229.5) | 0 | 0 | 9.7 ms (8.8–10.2) |
| 20 | basyx | 5 | 519 | -4.3 ms (-5.3–-3.6) | 1.7 ms (1.1–2.2) | 5.9 ms (3.1–6.1) | 422 | 1981 | 9.7 ms (8.8–10.2) |
| 50 | adapter | 5 | 2500 | 198.8 ms (118.9–201.9) | 282.4 ms (167.5–298.5) | 292.3 ms (177.6–308.1) | 0 | 0 | 31.7 ms (16.7–62.9) |
| 50 | basyx | 5 | 626 | -24.3 ms (-58.5–-11.7) | -10.9 ms (-16.6–29.9) | -4.1 ms (-13.3–31.8) | 600 | 1874 | 31.7 ms (16.7–62.9) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2505 | 0.0 ms (0.0–0.0) | 1.8% (1.7–1.9%) |
| reconstruct | 2505 | 0.8 ms (0.8–0.8) | 52.3% (44.3–53.9%) |
| handoff | 2505 | 0.0 ms (0.0–0.0) | 0.2% (0.2–0.2%) |
| publish | 2505 | 0.4 ms (0.4–0.6) | 26.5% (25.6–32.7%) |
| store | 2505 | 0.3 ms (0.3–0.4) | 19.1% (18.5–21.2%) |
| **pipeline** | 2505 | 1.5 ms (1.5–1.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2505; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.5% (1.4–1.7%) |
| reconstruct | 2500 | 0.8 ms (0.8–0.8) | 52.5% (43.2–53.1%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 4.0% (3.4–9.6%) |
| publish | 2500 | 0.4 ms (0.4–0.6) | 24.1% (23.8–26.6%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 18.1% (17.9–19.2%) |
| **pipeline** | 2500 | 1.5 ms (1.5–2.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.5 ms of end-to-end p50 1.7 ms — the decomposition accounts for about 92% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.4% (1.4–1.5%) |
| reconstruct | 2500 | 0.8 ms (0.7–0.8) | 53.3% (45.5–53.9%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 3.6% (3.3–7.6%) |
| publish | 2500 | 0.3 ms (0.3–0.4) | 22.8% (22.6–24.7%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 18.9% (18.6–20.8%) |
| **pipeline** | 2500 | 1.5 ms (1.5–1.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.5 ms of end-to-end p50 2.3 ms — the decomposition accounts for about 66% of the measured latency; the remaining 0.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.4% (1.3–1.4%) |
| reconstruct | 2500 | 0.8 ms (0.8–0.9) | 52.3% (47.8–52.6%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 4.0% (3.7–6.5%) |
| publish | 2500 | 0.4 ms (0.4–0.5) | 22.8% (22.6–23.6%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 19.6% (19.6–20.7%) |
| **pipeline** | 2500 | 1.7 ms (1.7–2.1) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.7 ms of end-to-end p50 5.1 ms — the decomposition accounts for about 34% of the measured latency; the remaining 3.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.2% (1.2–1.2%) |
| reconstruct | 2500 | 0.8 ms (0.8–0.8) | 54.1% (50.4–54.6%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 3.6% (3.2–5.5%) |
| publish | 2500 | 0.3 ms (0.3–0.4) | 22.2% (21.9–22.7%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 19.2% (18.6–20.2%) |
| **pipeline** | 2500 | 1.6 ms (1.5–1.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.6 ms of end-to-end p50 154.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 152.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.1% (1.1–1.2%) |
| reconstruct | 2500 | 0.7 ms (0.7–0.8) | 56.6% (54.3–57.5%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 2.5% (2.3–3.7%) |
| publish | 2500 | 0.3 ms (0.2–0.3) | 21.7% (21.0–21.9%) |
| store | 2500 | 0.2 ms (0.2–0.3) | 18.1% (17.9–18.8%) |
| **pipeline** | 2500 | 1.2 ms (1.2–1.4) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.2 ms of end-to-end p50 198.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 197.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 12.0 ms (12.0–24.7) | 24.7 ms (15.7–85.4) | 35.1 ms (18.3–113.8) | 0 | 0 | 2.0 ms (1.7–4.9) |
| 10 | adapter | 5 | 2500 | 14.5 ms (13.9–20.6) | 76.1 ms (36.8–80.3) | 114.0 ms (103.4–120.0) | 0 | 0 | 1.8 ms (1.4–3.9) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.7 ms (0.7–0.7) | 10.8% (5.2–11.0%) |
| reconstruct | 2500 | 1.0 ms (1.0–1.0) | 15.3% (7.1–15.6%) |
| outbox_commit | 2500 | 3.9 ms (3.9–11.0) | 56.4% (55.4–79.3%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 4.1% (2.2–4.3%) |
| publish | 2500 | 0.5 ms (0.4–0.5) | 7.4% (3.4–7.7%) |
| store | 2500 | 0.4 ms (0.4–0.4) | 6.0% (2.8–6.1%) |
| **pipeline** | 2500 | 6.9 ms (6.8–13.5) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 6.9 ms of end-to-end p50 12.0 ms — the decomposition accounts for about 57% of the measured latency; the remaining 5.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.7 ms (0.7–0.7) | 9.8% (7.0–9.9%) |
| reconstruct | 2500 | 1.0 ms (1.0–1.0) | 13.2% (9.0–13.4%) |
| outbox_commit | 2500 | 4.6 ms (4.5–8.2) | 60.3% (59.6–73.6%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 5.7% (3.1–6.0%) |
| publish | 2500 | 0.4 ms (0.4–0.4) | 5.9% (4.1–6.0%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 5.0% (3.2–5.1%) |
| **pipeline** | 2500 | 7.6 ms (7.4–11.4) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 7.6 ms of end-to-end p50 14.5 ms — the decomposition accounts for about 52% of the measured latency; the remaining 6.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-200k (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 16.0 ms (15.5–16.4) | 41.7 ms (22.8–90.8) | 104.7 ms (38.2–138.3) | 0 | 0 | 1.7 ms (1.6–1.8) |
| 10 | adapter | 5 | 2500 | 25.4 ms (23.7–27.3) | 84.3 ms (31.9–109.5) | 119.1 ms (40.2–132.3) | 0 | 0 | 1.7 ms (1.5–1.7) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.7 ms (0.7–0.7) | 9.2% (8.9–9.4%) |
| reconstruct | 2500 | 1.8 ms (1.8–1.8) | 23.5% (22.4–23.8%) |
| outbox_commit | 2500 | 4.5 ms (4.4–4.7) | 51.4% (51.2–53.1%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 5.2% (5.1–5.6%) |
| publish | 2500 | 0.4 ms (0.4–0.5) | 5.6% (5.6–5.7%) |
| store | 2500 | 0.4 ms (0.4–0.4) | 4.7% (4.6–4.9%) |
| **pipeline** | 2500 | 8.5 ms (8.3–8.6) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 8.5 ms of end-to-end p50 16.0 ms — the decomposition accounts for about 53% of the measured latency; the remaining 7.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.7 ms (0.7–0.8) | 6.8% (6.7–7.2%) |
| reconstruct | 2500 | 1.8 ms (1.8–1.9) | 17.2% (16.5–18.4%) |
| outbox_commit | 2500 | 6.9 ms (5.6–7.1) | 55.7% (54.8–55.8%) |
| drain | 2500 | 1.3 ms (0.3–1.3) | 13.2% (11.4–13.8%) |
| publish | 2500 | 0.4 ms (0.4–0.4) | 3.8% (3.7–4.2%) |
| store | 2500 | 0.4 ms (0.3–0.4) | 3.4% (3.3–3.7%) |
| **pipeline** | 2500 | 11.4 ms (10.1–11.7) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 11.4 ms of end-to-end p50 25.4 ms — the decomposition accounts for about 45% of the measured latency; the remaining 14.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-50k (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 11.8 ms (11.3–12.2) | 16.0 ms (14.6–71.9) | 18.0 ms (16.4–110.5) | 0 | 0 | 2.1 ms (1.6–2.2) |
| 10 | adapter | 5 | 2500 | 15.1 ms (14.8–15.6) | 36.3 ms (18.9–85.1) | 107.4 ms (20.7–120.4) | 0 | 0 | 1.7 ms (1.3–1.8) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.7 ms (0.7–0.7) | 11.1% (10.6–11.3%) |
| reconstruct | 2500 | 1.1 ms (1.1–1.1) | 16.6% (16.1–16.7%) |
| outbox_commit | 2500 | 3.9 ms (3.8–4.0) | 55.5% (54.6–56.5%) |
| drain | 2500 | 0.3 ms (0.2–0.3) | 4.1% (4.0–4.6%) |
| publish | 2500 | 0.4 ms (0.4–0.5) | 7.1% (7.0–7.3%) |
| store | 2500 | 0.4 ms (0.4–0.4) | 5.8% (5.6–5.9%) |
| **pipeline** | 2500 | 6.8 ms (6.8–6.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 6.8 ms of end-to-end p50 11.8 ms — the decomposition accounts for about 58% of the measured latency; the remaining 4.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.7 ms (0.7–0.7) | 9.9% (9.5–10.1%) |
| reconstruct | 2500 | 1.0 ms (1.0–1.1) | 14.4% (13.5–14.5%) |
| outbox_commit | 2500 | 4.7 ms (4.4–5.0) | 58.7% (58.4–60.0%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 6.7% (6.3–6.8%) |
| publish | 2500 | 0.4 ms (0.4–0.4) | 5.7% (5.6–5.8%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 4.8% (4.6–4.9%) |
| **pipeline** | 2500 | 7.7 ms (7.5–8.1) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 7.7 ms of end-to-end p50 15.1 ms — the decomposition accounts for about 51% of the measured latency; the remaining 7.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-8.8k (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 11.8 ms (11.5–12.1) | 15.0 ms (14.3–20.9) | 43.7 ms (17.8–107.6) | 0 | 0 | 1.9 ms (1.6–2.2) |
| 10 | adapter | 5 | 2500 | 15.5 ms (14.9–15.8) | 41.6 ms (38.6–98.4) | 110.4 ms (104.5–121.2) | 0 | 0 | 1.7 ms (1.3–1.8) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.7 ms (0.7–0.7) | 10.4% (10.3–10.6%) |
| reconstruct | 2500 | 0.9 ms (0.9–1.0) | 14.4% (14.3–14.8%) |
| outbox_commit | 2500 | 4.0 ms (4.0–4.0) | 58.2% (57.3–58.4%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 4.2% (4.0–4.2%) |
| publish | 2500 | 0.4 ms (0.4–0.5) | 7.1% (7.0–7.2%) |
| store | 2500 | 0.4 ms (0.4–0.4) | 5.8% (5.8–5.9%) |
| **pipeline** | 2500 | 6.8 ms (6.8–6.8) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 6.8 ms of end-to-end p50 11.8 ms — the decomposition accounts for about 58% of the measured latency; the remaining 5.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.7 ms (0.7–0.8) | 9.7% (9.2–10.5%) |
| reconstruct | 2500 | 0.9 ms (0.9–1.0) | 12.7% (12.0–13.7%) |
| outbox_commit | 2500 | 4.8 ms (4.7–5.1) | 60.5% (56.9–62.1%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 6.8% (6.7–7.1%) |
| publish | 2500 | 0.4 ms (0.4–0.5) | 5.7% (5.4–6.5%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 4.8% (4.6–5.3%) |
| **pipeline** | 2500 | 7.9 ms (7.7–8.1) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 7.9 ms of end-to-end p50 15.5 ms — the decomposition accounts for about 51% of the measured latency; the remaining 7.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-delete (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 12.0 ms (11.0–19.6) | 16.7 ms (13.9–66.6) | 43.1 ms (15.8–113.3) | 0 | 0 | 2.1 ms (1.7–2.8) |
| 2 | adapter | 5 | 2500 | 15.7 ms (15.5–19.5) | 45.4 ms (22.5–84.9) | 108.1 ms (25.8–117.5) | 0 | 0 | 1.8 ms (1.4–3.8) |
| 5 | adapter | 5 | 2500 | 15.2 ms (15.0–19.2) | 80.3 ms (64.2–83.5) | 118.5 ms (115.5–119.0) | 0 | 0 | 1.7 ms (1.7–3.7) |
| 10 | adapter | 5 | 2500 | 14.6 ms (14.0–16.4) | 19.7 ms (18.7–25.6) | 37.7 ms (22.3–41.6) | 0 | 0 | 1.9 ms (1.5–2.6) |
| 20 | adapter | 5 | 2500 | 14.0 ms (13.5–19.3) | 18.5 ms (17.6–61.9) | 20.8 ms (20.3–115.1) | 0 | 0 | 1.8 ms (1.7–3.3) |
| 50 | adapter | 5 | 2500 | 13.7 ms (13.3–17.7) | 23.1 ms (18.0–81.2) | 27.7 ms (19.0–116.1) | 0 | 0 | 1.8 ms (1.5–3.4) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.7 ms (0.7–0.7) | 10.7% (7.2–10.8%) |
| reconstruct | 2500 | 0.9 ms (0.9–1.0) | 14.5% (9.1–14.9%) |
| outbox_commit | 2500 | 4.0 ms (3.9–7.9) | 57.3% (56.4–72.9%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 4.0% (2.8–4.2%) |
| publish | 2500 | 0.5 ms (0.4–0.5) | 7.3% (4.4–7.5%) |
| store | 2500 | 0.4 ms (0.4–0.4) | 6.1% (3.6–6.2%) |
| **pipeline** | 2500 | 6.8 ms (6.7–10.8) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 6.8 ms of end-to-end p50 12.0 ms — the decomposition accounts for about 57% of the measured latency; the remaining 5.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.7 ms (0.7–0.7) | 9.4% (6.8–9.5%) |
| reconstruct | 2500 | 0.9 ms (0.9–0.9) | 11.9% (8.8–12.3%) |
| outbox_commit | 2500 | 5.1 ms (4.9–8.1) | 61.8% (61.6–74.3%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 6.6% (2.8–6.8%) |
| publish | 2500 | 0.4 ms (0.4–0.4) | 5.5% (4.0–5.8%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 4.6% (3.3–4.9%) |
| **pipeline** | 2500 | 8.0 ms (7.8–11.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 8.0 ms of end-to-end p50 15.7 ms — the decomposition accounts for about 51% of the measured latency; the remaining 7.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.7 ms (0.7–0.8) | 9.7% (7.0–9.8%) |
| reconstruct | 2500 | 0.9 ms (0.9–1.0) | 12.4% (9.0–12.5%) |
| outbox_commit | 2500 | 5.0 ms (4.8–7.9) | 61.4% (60.9–73.8%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 6.5% (3.2–6.6%) |
| publish | 2500 | 0.4 ms (0.4–0.4) | 5.5% (3.9–5.7%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 4.6% (3.2–4.8%) |
| **pipeline** | 2500 | 8.0 ms (7.7–10.7) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 8.0 ms of end-to-end p50 15.2 ms — the decomposition accounts for about 53% of the measured latency; the remaining 7.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.7 ms (0.7–0.7) | 9.9% (8.1–10.3%) |
| reconstruct | 2500 | 0.9 ms (0.9–1.0) | 13.0% (10.5–13.1%) |
| outbox_commit | 2500 | 4.7 ms (4.6–6.4) | 59.4% (58.7–66.4%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 6.8% (6.5–8.7%) |
| publish | 2500 | 0.4 ms (0.4–0.4) | 5.5% (4.6–5.7%) |
| store | 2500 | 0.3 ms (0.3–0.3) | 4.8% (3.8–4.9%) |
| **pipeline** | 2500 | 7.7 ms (7.6–9.5) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 7.7 ms of end-to-end p50 14.6 ms — the decomposition accounts for about 52% of the measured latency; the remaining 6.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.7 ms (0.7–0.7) | 10.1% (7.1–10.5%) |
| reconstruct | 2500 | 0.9 ms (0.9–0.9) | 12.9% (8.9–13.4%) |
| outbox_commit | 2500 | 4.6 ms (4.4–7.9) | 61.9% (61.0–74.2%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 5.6% (3.5–6.0%) |
| publish | 2500 | 0.4 ms (0.4–0.4) | 5.1% (3.5–5.3%) |
| store | 2500 | 0.3 ms (0.3–0.3) | 4.3% (2.8–4.5%) |
| **pipeline** | 2500 | 7.4 ms (7.1–10.7) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 7.4 ms of end-to-end p50 14.0 ms — the decomposition accounts for about 53% of the measured latency; the remaining 6.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.7 ms (0.7–0.7) | 10.5% (7.3–10.7%) |
| reconstruct | 2500 | 0.9 ms (0.9–0.9) | 13.5% (9.2–13.8%) |
| outbox_commit | 2500 | 4.5 ms (4.3–7.2) | 61.0% (60.1–73.6%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 5.5% (3.2–5.7%) |
| publish | 2500 | 0.4 ms (0.4–0.4) | 5.2% (3.7–5.3%) |
| store | 2500 | 0.3 ms (0.3–0.3) | 4.4% (3.0–4.6%) |
| **pipeline** | 2500 | 7.1 ms (7.0–10.1) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 7.1 ms of end-to-end p50 13.7 ms — the decomposition accounts for about 52% of the measured latency; the remaining 6.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 30; duplicate commit keys 0.

## postgres-kafka-nested-200k (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 5390.0 ms (5330.2–6091.5) | 9529.4 ms (9500.0–9705.9) | 9542.6 ms (9504.2–9713.0) | 0 | 0 | 0.1 ms (-0.4–1.6) |
| 10 | adapter | 5 | 2500 | 5954.0 ms (5865.8–6017.2) | 9645.7 ms (9549.4–9695.9) | 9713.5 ms (9668.4–9777.8) | 0 | 0 | 1.2 ms (-0.2–1.3) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.8 ms (0.8–0.8) | 0.1% (0.1–0.1%) |
| reconstruct | 2500 | 18.4 ms (18.1–18.7) | 2.7% (2.7–2.9%) |
| outbox_commit | 2500 | 708.8 ms (702.8–722.1) | 79.5% (79.0–79.8%) |
| drain | 2500 | 107.9 ms (106.8–110.3) | 17.3% (17.0–17.6%) |
| publish | 2500 | 1.4 ms (1.4–1.5) | 0.3% (0.3–0.3%) |
| store | 2500 | 0.4 ms (0.4–0.4) | 0.1% (0.1–0.1%) |
| **pipeline** | 2500 | 849.9 ms (840.3–852.8) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 849.9 ms of end-to-end p50 5390.0 ms — the decomposition accounts for about 16% of the measured latency; the remaining 4540.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.8 ms (0.8–0.8) | 0.1% (0.1–0.2%) |
| reconstruct | 2500 | 18.3 ms (18.1–18.6) | 3.0% (3.0–3.0%) |
| outbox_commit | 2500 | 695.6 ms (687.2–703.1) | 79.1% (78.9–79.3%) |
| drain | 2500 | 107.6 ms (107.2–109.5) | 17.3% (17.3–17.5%) |
| publish | 2500 | 1.4 ms (1.4–1.5) | 0.3% (0.3–0.3%) |
| store | 2500 | 0.4 ms (0.4–0.4) | 0.1% (0.1–0.1%) |
| **pipeline** | 2500 | 832.7 ms (827.0–836.4) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 832.7 ms of end-to-end p50 5954.0 ms — the decomposition accounts for about 14% of the measured latency; the remaining 5121.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-50k (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1107.1 ms (1006.3–1155.6) | 1730.8 ms (1554.1–1789.5) | 1769.2 ms (1608.4–1834.4) | 0 | 0 | 0.6 ms (0.2–1.5) |
| 10 | adapter | 5 | 2500 | 1302.9 ms (1223.9–1324.4) | 2039.9 ms (1953.4–2084.0) | 2086.7 ms (1984.2–2115.2) | 0 | 0 | 1.2 ms (0.2–1.4) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.7 ms (0.7–0.8) | 0.4% (0.4–0.4%) |
| reconstruct | 2500 | 5.0 ms (5.0–5.1) | 2.8% (2.7–3.0%) |
| outbox_commit | 2500 | 191.9 ms (189.7–196.0) | 75.0% (74.6–75.6%) |
| drain | 2500 | 39.7 ms (38.2–39.9) | 21.1% (20.6–21.4%) |
| publish | 2500 | 0.7 ms (0.6–0.7) | 0.5% (0.4–0.5%) |
| store | 2500 | 0.4 ms (0.4–0.4) | 0.2% (0.2–0.2%) |
| **pipeline** | 2500 | 248.4 ms (242.5–250.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 248.4 ms of end-to-end p50 1107.1 ms — the decomposition accounts for about 22% of the measured latency; the remaining 858.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.7 ms (0.7–0.8) | 0.4% (0.4–0.5%) |
| reconstruct | 2500 | 5.0 ms (5.0–5.0) | 2.8% (2.5–3.0%) |
| outbox_commit | 2500 | 202.2 ms (192.3–202.8) | 75.3% (75.0–75.5%) |
| drain | 2500 | 40.9 ms (38.8–42.1) | 20.8% (20.7–21.2%) |
| publish | 2500 | 0.7 ms (0.6–0.7) | 0.4% (0.4–0.5%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 0.2% (0.2–0.2%) |
| **pipeline** | 2500 | 256.4 ms (245.1–259.3) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 256.4 ms of end-to-end p50 1302.9 ms — the decomposition accounts for about 20% of the measured latency; the remaining 1046.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-8.8k (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 18.2 ms (17.6–18.7) | 28.8 ms (26.4–31.7) | 53.5 ms (46.2–56.7) | 0 | 0 | 1.6 ms (1.0–1.7) |
| 10 | adapter | 5 | 2500 | 22.6 ms (21.6–23.4) | 31.4 ms (28.9–92.3) | 117.3 ms (31.0–127.7) | 0 | 0 | 1.5 ms (1.3–1.7) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.7 ms (0.7–0.7) | 7.8% (7.6–7.9%) |
| reconstruct | 2500 | 1.6 ms (1.6–1.6) | 18.2% (18.0–18.4%) |
| outbox_commit | 2500 | 5.2 ms (5.2–5.3) | 53.9% (53.6–54.3%) |
| drain | 2500 | 0.5 ms (0.5–0.5) | 10.2% (9.7–10.3%) |
| publish | 2500 | 0.5 ms (0.5–0.5) | 5.8% (5.6–5.9%) |
| store | 2500 | 0.4 ms (0.4–0.4) | 4.2% (4.1–4.3%) |
| **pipeline** | 2500 | 9.2 ms (9.1–9.3) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 9.2 ms of end-to-end p50 18.2 ms — the decomposition accounts for about 51% of the measured latency; the remaining 8.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.7 ms (0.7–0.7) | 6.9% (6.6–7.2%) |
| reconstruct | 2500 | 1.6 ms (1.6–1.6) | 16.1% (15.5–16.7%) |
| outbox_commit | 2500 | 5.9 ms (5.7–6.0) | 54.8% (54.1–55.8%) |
| drain | 2500 | 0.6 ms (0.6–0.7) | 13.7% (13.4–14.2%) |
| publish | 2500 | 0.5 ms (0.5–0.5) | 4.9% (4.5–5.0%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 3.6% (3.3–3.6%) |
| **pipeline** | 2500 | 10.7 ms (10.4–10.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 10.7 ms of end-to-end p50 22.6 ms — the decomposition accounts for about 47% of the measured latency; the remaining 11.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-outbox-pcn-r30-100 (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

Fixed write rate per concurrency level: 30, 100 writes/s.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 6.7 ms (6.4–7.9) | 12.6 ms (11.0–16.5) | 16.0 ms (15.4–19.7) | 0 | 0 | 2.2 ms (2.1–3.7) |
| 1 | basyx-outbox | 5 | 2500 | 126.4 ms (124.1–126.8) | 250.9 ms (247.5–253.9) | 260.8 ms (258.8–266.5) | 0 | 0 | 2.2 ms (2.1–3.7) |
| 10 | adapter | 5 | 2500 | 6.7 ms (6.5–16.7) | 11.4 ms (9.9–22.5) | 15.8 ms (12.2–39.1) | 0 | 0 | 2.5 ms (2.2–6.9) |
| 10 | basyx-outbox | 5 | 2500 | 109.0 ms (48.2–117.3) | 240.4 ms (136.0–250.5) | 261.7 ms (153.5–275.7) | 0 | 0 | 2.5 ms (2.2–6.9) |

### Client write time

Time from sending a write to the server's answer, measured by the load generator. It is what a writer pays for the configuration under test, independent of any broker.

Late writes started more than 1ms after their scheduled time because the writer's previous write had not returned. Every write is timed from its send, so a late write's wait is not in these percentiles.

| N | k | Writes | Target rate | Achieved rate | Late | p50 | p95 | p99 |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 5 | 2500 | 30/s | 30.0/s (30.0–30.0) | 3 | 9.8 ms (9.5–11.6) | 11.8 ms (11.7–14.2) | 13.9 ms (13.1–16.3) |
| 10 | 5 | 2500 | 100/s | 100.0/s (100.0–100.1) | 0 | 10.1 ms (9.9–14.8) | 14.6 ms (12.9–18.6) | 16.2 ms (14.8–27.5) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 1.1 ms (1.1–1.2) | 18.8% (16.2–19.5%) |
| reconstruct | 2500 | 1.5 ms (1.5–1.6) | 23.8% (19.4–25.2%) |
| outbox_commit | 2500 | 2.0 ms (2.0–3.3) | 34.8% (34.0–46.3%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 5.1% (4.3–5.3%) |
| publish | 2500 | 0.6 ms (0.6–0.7) | 10.1% (8.4–10.8%) |
| store | 2500 | 0.4 ms (0.4–0.4) | 6.6% (5.4–7.0%) |
| **pipeline** | 2500 | 6.4 ms (6.2–7.5) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 6.4 ms of end-to-end p50 6.7 ms — the decomposition accounts for about 95% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 1.1 ms (1.0–1.1) | 17.4% (10.7–18.1%) |
| reconstruct | 2500 | 1.6 ms (1.6–1.6) | 24.8% (14.8–26.0%) |
| outbox_commit | 2500 | 2.1 ms (2.0–7.1) | 37.5% (36.4–63.3%) |
| drain | 2500 | 0.3 ms (0.3–0.4) | 5.4% (3.7–5.5%) |
| publish | 2500 | 0.5 ms (0.5–0.5) | 8.5% (4.4–8.8%) |
| store | 2500 | 0.3 ms (0.3–0.3) | 5.9% (3.0–6.0%) |
| **pipeline** | 2500 | 6.2 ms (6.0–11.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 6.2 ms of end-to-end p50 6.7 ms — the decomposition accounts for about 92% of the measured latency; the remaining 0.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-pcn-r30-100 (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

Fixed write rate per concurrency level: 30, 100 writes/s.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 6.4 ms (6.2–6.8) | 10.7 ms (9.1–11.2) | 12.5 ms (11.9–12.7) | 0 | 0 | 2.2 ms (2.2–2.3) |
| 10 | adapter | 5 | 2500 | 5.7 ms (5.5–5.9) | 8.8 ms (8.2–9.0) | 10.2 ms (9.9–10.9) | 0 | 0 | 2.0 ms (1.9–2.2) |

### Client write time

Time from sending a write to the server's answer, measured by the load generator. It is what a writer pays for the configuration under test, independent of any broker.

Late writes started more than 1ms after their scheduled time because the writer's previous write had not returned. Every write is timed from its send, so a late write's wait is not in these percentiles.

| N | k | Writes | Target rate | Achieved rate | Late | p50 | p95 | p99 |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 5 | 2500 | 30/s | 30.0/s (30.0–30.0) | 12 | 4.9 ms (4.8–5.0) | 6.3 ms (5.9–6.7) | 7.3 ms (6.8–8.0) |
| 10 | 5 | 2500 | 100/s | 100.0/s (100.0–100.0) | 0 | 4.2 ms (4.1–4.5) | 5.5 ms (5.5–6.4) | 6.1 ms (6.1–7.7) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 1.1 ms (0.9–1.2) | 17.7% (15.7–18.6%) |
| reconstruct | 2500 | 1.5 ms (1.4–1.5) | 23.4% (22.8–23.7%) |
| outbox_commit | 2500 | 2.0 ms (2.0–2.1) | 35.1% (32.8–36.1%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 5.2% (5.1–5.3%) |
| publish | 2500 | 0.7 ms (0.7–0.8) | 11.7% (11.6–12.3%) |
| store | 2500 | 0.5 ms (0.5–0.5) | 7.6% (7.4–7.7%) |
| **pipeline** | 2500 | 6.2 ms (6.0–6.6) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 6.2 ms of end-to-end p50 6.4 ms — the decomposition accounts for about 96% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.9 ms (0.9–0.9) | 16.1% (16.0–16.3%) |
| reconstruct | 2500 | 1.4 ms (1.4–1.5) | 25.3% (25.1–25.4%) |
| outbox_commit | 2500 | 1.9 ms (1.8–1.9) | 35.7% (34.7–36.1%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 5.6% (5.5–5.6%) |
| publish | 2500 | 0.6 ms (0.6–0.7) | 10.4% (10.1–11.1%) |
| store | 2500 | 0.4 ms (0.4–0.4) | 7.0% (6.9–7.1%) |
| **pipeline** | 2500 | 5.6 ms (5.6–5.8) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 5.6 ms of end-to-end p50 5.7 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-rename (postgresql, kafka)

5 repeat(s) on 5 stack start(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 11.8 ms (11.0–19.4) | 22.7 ms (15.3–89.5) | 103.9 ms (17.2–125.8) | 0 | 0 | 2.1 ms (1.8–3.2) |
| 2 | adapter | 5 | 2500 | 15.5 ms (15.0–18.7) | 29.2 ms (19.4–100.7) | 106.5 ms (22.8–121.6) | 0 | 0 | 1.8 ms (1.3–3.6) |
| 5 | adapter | 5 | 2500 | 15.0 ms (14.3–20.6) | 52.3 ms (18.4–84.4) | 113.6 ms (20.8–116.8) | 1 | 0 | 1.8 ms (1.4–3.8) |
| 10 | adapter | 5 | 2500 | 14.7 ms (14.2–15.1) | 19.9 ms (18.7–26.8) | 24.0 ms (21.4–40.5) | 0 | 0 | 2.0 ms (1.8–2.1) |
| 20 | adapter | 5 | 2500 | 14.3 ms (14.1–15.0) | 19.3 ms (18.6–39.6) | 23.3 ms (20.1–108.5) | 0 | 0 | 1.8 ms (1.3–2.0) |
| 50 | adapter | 5 | 2500 | 14.1 ms (13.2–14.4) | 20.0 ms (18.8–45.9) | 36.4 ms (21.3–110.4) | 0 | 0 | 1.8 ms (1.5–2.1) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2505 | 0.7 ms (0.7–0.7) | 10.6% (7.2–10.7%) |
| reconstruct | 2505 | 1.0 ms (1.0–1.0) | 15.4% (9.8–15.7%) |
| outbox_commit | 2505 | 4.1 ms (3.9–7.8) | 56.5% (55.6–71.6%) |
| drain | 2505 | 0.3 ms (0.3–0.3) | 4.2% (3.2–4.4%) |
| publish | 2505 | 0.5 ms (0.5–0.5) | 7.4% (4.6–7.6%) |
| store | 2505 | 0.4 ms (0.4–0.4) | 6.0% (3.7–6.2%) |
| **pipeline** | 2505 | 6.9 ms (6.8–10.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 6.9 ms of end-to-end p50 11.8 ms — the decomposition accounts for about 59% of the measured latency; the remaining 4.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2505; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.7 ms (0.7–0.7) | 9.4% (7.0–9.6%) |
| reconstruct | 2500 | 1.0 ms (1.0–1.0) | 13.1% (9.6–13.3%) |
| outbox_commit | 2500 | 4.9 ms (4.6–7.7) | 60.0% (57.7–72.3%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 7.0% (3.5–8.4%) |
| publish | 2500 | 0.4 ms (0.4–0.4) | 5.7% (4.1–5.9%) |
| store | 2500 | 0.4 ms (0.3–0.4) | 4.8% (3.4–5.2%) |
| **pipeline** | 2500 | 7.9 ms (7.8–10.7) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 7.9 ms of end-to-end p50 15.5 ms — the decomposition accounts for about 51% of the measured latency; the remaining 7.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.7 ms (0.7–0.7) | 9.6% (6.4–10.1%) |
| reconstruct | 2500 | 1.0 ms (1.0–1.0) | 13.2% (8.8–13.9%) |
| outbox_commit | 2500 | 4.8 ms (4.5–8.7) | 60.4% (58.6–75.4%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 6.4% (2.7–6.8%) |
| publish | 2500 | 0.4 ms (0.4–0.4) | 5.6% (3.6–5.9%) |
| store | 2500 | 0.3 ms (0.3–0.3) | 4.7% (3.0–5.1%) |
| **pipeline** | 2500 | 7.7 ms (7.5–11.6) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 7.7 ms of end-to-end p50 15.0 ms — the decomposition accounts for about 51% of the measured latency; the remaining 7.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.7 ms (0.7–0.8) | 9.9% (9.2–10.2%) |
| reconstruct | 2500 | 1.0 ms (1.0–1.0) | 13.8% (12.5–14.0%) |
| outbox_commit | 2500 | 4.8 ms (4.5–5.1) | 59.4% (58.6–62.2%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 6.9% (6.4–7.3%) |
| publish | 2500 | 0.4 ms (0.4–0.4) | 5.5% (5.0–5.8%) |
| store | 2500 | 0.3 ms (0.3–0.3) | 4.6% (4.3–4.9%) |
| **pipeline** | 2500 | 7.7 ms (7.5–8.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 7.7 ms of end-to-end p50 14.7 ms — the decomposition accounts for about 53% of the measured latency; the remaining 6.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.7 ms (0.7–0.7) | 9.9% (9.7–10.0%) |
| reconstruct | 2500 | 1.0 ms (1.0–1.0) | 13.6% (13.2–13.9%) |
| outbox_commit | 2500 | 4.7 ms (4.6–4.8) | 61.3% (60.0–61.8%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 6.0% (5.7–6.3%) |
| publish | 2500 | 0.4 ms (0.4–0.4) | 5.0% (4.9–5.5%) |
| store | 2500 | 0.3 ms (0.3–0.3) | 4.2% (4.1–4.6%) |
| **pipeline** | 2500 | 7.5 ms (7.3–7.6) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 7.5 ms of end-to-end p50 14.3 ms — the decomposition accounts for about 52% of the measured latency; the remaining 6.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| apply | 2500 | 0.7 ms (0.7–0.7) | 10.1% (9.8–10.4%) |
| reconstruct | 2500 | 1.0 ms (1.0–1.0) | 14.0% (13.4–14.4%) |
| outbox_commit | 2500 | 4.5 ms (4.3–4.7) | 60.9% (60.3–61.4%) |
| drain | 2500 | 0.3 ms (0.3–0.3) | 5.5% (5.3–6.2%) |
| publish | 2500 | 0.4 ms (0.4–0.4) | 5.2% (5.0–5.3%) |
| store | 2500 | 0.3 ms (0.3–0.3) | 4.3% (4.2–4.4%) |
| **pipeline** | 2500 | 7.3 ms (7.1–7.4) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 7.3 ms of end-to-end p50 14.1 ms — the decomposition accounts for about 52% of the measured latency; the remaining 6.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## Submodel-size axis

The commit-to-broker p50 of the adapter arm at the measured dataset sizes, one snapshot and stack rebuild per size. Only the adapter arm is shown: at N=10 the in-request arm's distribution is over survivors (see above) and its figure is not interpretable. `vs. smallest` is the row's p50 over the smallest size of its group — the Stage-1 ~8.8 kB baseline when it is present, whose ratio is 1.0 by definition. Groups are kept apart by transport as well as backend and placement: a Kafka figure and an MQTT figure are not the same quantity, so mixing them into one ratio base would be the same defect the main table warns about.

The two placements are the ticket's trap table. A **top-level** probe's root is one row, so on PostgreSQL the document size never reaches the publish path; a probe **nested inside the dataset's Payload container** has the whole submodel as its root, so on PostgreSQL the cost scales with the submodel like it already does on MongoDB — where every PATCH rewrites and re-emits the whole document regardless of placement. A flat PostgreSQL/nested column would therefore be an artefact of the probe's position, and measuring only one placement could not tell that apart from a backend property.

| Backend | Transport | Placement | Submodel | N=1 p50 | N=10 p50 | N=1 vs. smallest | N=10 vs. smallest |
|---|---|---|---:|---:|---:|---:|---:|
| mongodb | kafka | nested | 8800 B | 1.5 ms (1.5–1.7) | 5.7 ms (4.2–40.6) | 1.00× | 1.00× |
| mongodb | kafka | nested | 50000 B | 5.6 ms (5.6–5.8) | 768.1 ms (740.3–841.7) | 3.79× | 134.71× |
| mongodb | kafka | nested | 200000 B | 20.0 ms (19.7–20.3) | 2650.2 ms (2648.2–2790.4) | 13.48× | 464.79× |
| mongodb | kafka | top-level | 8800 B | 1.4 ms (1.4–1.6) | 5.4 ms (5.1–13.3) | 1.00× | 1.00× |
| mongodb | kafka | top-level | 50000 B | 5.4 ms (5.3–5.5) | 701.7 ms (664.5–756.4) | 3.78× | 129.86× |
| mongodb | kafka | top-level | 200000 B | 1426.7 ms (1116.1–1522.9) | 2595.7 ms (2552.1–2636.7) | 1005.81× | 480.33× |
| postgresql | kafka | nested | 8800 B | 18.2 ms (17.6–18.7) | 22.6 ms (21.6–23.4) | 1.00× | 1.00× |
| postgresql | kafka | nested | 50000 B | 1107.1 ms (1006.3–1155.6) | 1302.9 ms (1223.9–1324.4) | 61.00× | 57.76× |
| postgresql | kafka | nested | 200000 B | 5390.0 ms (5330.2–6091.5) | 5954.0 ms (5865.8–6017.2) | 296.96× | 263.93× |
| postgresql | kafka | top-level | 8800 B | 11.8 ms (11.5–12.1) | 15.5 ms (14.9–15.8) | 1.00× | 1.00× |
| postgresql | kafka | top-level | 50000 B | 11.8 ms (11.3–12.2) | 15.1 ms (14.8–15.6) | 1.00× | 0.98× |
| postgresql | kafka | top-level | 200000 B | 16.0 ms (15.5–16.4) | 25.4 ms (23.7–27.3) | 1.35× | 1.64× |

## Notes

The runs come from two campaigns with the same adapter and bridge code. The MongoDB runs come from campaign `eval-2026-12-m17` at adapter commit `8b77ce4` on BaSyx Java 2.0.0-milestone-17 (2026-12-12). The PostgreSQL runs come from campaign `eval-2026-12-15` at adapter commit `401bae7` on BaSyx Go 1.1.6 (2026-12-07/08). Between the two commits only the harness and its configuration changed. Each cell has 500 ops after a 1000-op sanity gate at N=1, 5 repeats via `evaluation/compose/run-ordering.sh`, and the Docker VM held only the idle buildkit container before every block. MongoDB repeats share one stack per invocation. Every PostgreSQL repeat is its own stack start (`STACK_PER_REPEAT=1`), with `wal-<i>.txt` per start in the run directories under `evaluation/ordering/results/`. The probe is a single element of a single submodel, so the value sweeps pass every event through one serial pipeline, and their N=10 figures include the queue in front of it.

**PostgreSQL now runs through the adapter's replica.** The adapter applies each commit to its own replica database and reconstructs from there. `outbox_commit` (the replica transaction that also writes the adapter's own outbox) is the largest phase: p50 3.9 ms of a 6.9 ms pipeline at N=1 in `postgres-kafka`. The end-to-end p50 is 12.0 ms at N=1 and 14.5 ms at N=10. Stack start 2 of that cell ran with an elevated `sync_ms_per_sync` (5.21 against 2.19-2.22) and sets the upper end of the N=1 p50 and of every N=10 range. The N=1 p95 and p99 upper ends come from starts 5 and 1. As on the write path, the replica shares the host's disk with BaSyx' database here, and start 2 shows that the latency follows the host's fsync level per stack start. `outbox_commit` covers writing the adapter's outbox and committing the replica transaction, fsync included.

**Fixed rate against closed loop.** The PCN cells write at a fixed rate (30 writes/s at N=1, 100 at N=10, #304). There the adapter's p50 is 6.4 / 5.7 ms (L-off, adapter alone) and 6.7 / 6.7 ms (L-on, with BaSyx Go's outbox on the same commits), and the pipeline accounts for 92-99 % of it (L-off 96 / 99 %, L-on 95 / 92 %). The value sweep writes in closed loop as fast as the writers go, and it also differs from PCN in submodel, element and operation (PATCH of a value against POST of a record), so its 12.0 ms and the PCN cells' 6.4 ms are not comparable.

**PCN delivery, adapter against BaSyx Go's outbox.** On the same commits (L-on), the outbox's events reach the broker at p50 126.4 ms (N=1) and 109.0 ms (N=10), against 6.7 ms for the adapter. Its four workers per sink poll and wait 250 ms after an empty poll (BaSyx Go 1.1.6 source, see the runbook; not from these data). The outbox keeps commit order within each submodel and exchanges events of different submodels: 0.6-1.9 inverted pairs per event (gate 1137-1247 of 1000 events, N=1 575-650 of 500, N=10 317-950 of 500), 0 within a submodel, no loss. The pair rate divides by n(n-1)/2, so quote it per event, not as a percentage. The client write time at the same rate is 4.9 / 4.2 ms p50 in the L-off cell and 9.8 / 10.1 ms in the L-on cell. The two cells ran in different blocks (2026-12-07 evening, 2026-12-08 morning), so the difference is not isolated to the outbox. A write is timed from its actual send, so a late write's wait is not in these percentiles. L-off start 4 missed the late limit (11 of 500 at N=1) and was rerun once, whole, under the rule fixed before the campaign. The missed result is in `latency-results/superseded/`, and the rerun takes its place.

**BaSyx' Kafka arm on milestone-17.** In the MongoDB Kafka sets the in-request arm (basyx) has a p50 of 5.9-6.0 ms at N=1 (`mongo-kafka-c2b`, `mongo-kafka-c2a`, `mongo-kafka-c2b-bridge`), above the adapter's 1.4-1.6 ms in the same runs. An explanatory control outside the campaign relates this to the BaSyx producer's `linger.ms` of 5 ms (`basyx-java-linger-control-results.md`, not campaign data).

**Bridge.** `mongo-kafka-c2b-bridge` adds `cmd/bridge` as a third arm on the same load. At N=1 the bridge's p50 is 1.64 ms against the adapter's 1.60 ms (both 1.6 ms rounded). Paired by repeat, the bridge is above the adapter in 4 of 5 repeats (+0.02 to +0.10 ms) and 0.01 ms below it in one. At N=10 the medians are 8.4 ms (bridge) and 7.2 ms (adapter). Paired by repeat, the bridge is slower in 2 of 5 (+1.2, +1.5 ms) and faster in 3 (-0.3, -3.2, -11.4 ms). The adapter's N=10 range of 6.5-20.4 ms comes from one repeat at 20.4 ms. The bridge arm was clean in all 5 repeats, with no duplicate.

**#199 rename and delete.** `*-rename` and `*-delete` run the protocol at levels 1, 2, 5, 10, 20, 50 with 500 ops. The adapter arm is clean at every level in `mongo-kafka-c2b` and `postgres-kafka`. `mongo-kafka-c2a` (pre-images off) is a degraded diagnostic: from N=2 on many of its events cannot be matched (rename: 1358 of 2500 samples at N=2, 611 at N=10, 39 at N=50), so its latency rows there describe survivors. On MongoDB the in-request arm (basyx) loses 49-50 % of events at N=2 and 71-84 % from N=5 on, per repeat, on both workloads and in both arms, and on rename it loses 1 of 501 at N=1 in every repeat. On rename at N=1 the truth counts 2505 commits against 2500 adapter samples with nothing lost: one commit per repeat, presumably the rename itself, has no latency sample.

**Size axis.** The size-axis cells run on their own snapshots (`axis-8.8k`, `axis-50k`, `axis-200k`, 200 shells each), not on the 40,000-shell dataset. The MongoDB snapshots were reseeded on BaSyx Java 2.0.0-milestone-17 for campaign `eval-2026-12-m17`. With the replica, PostgreSQL nested 200 kB takes p50 5.4 s at N=1. The top-level probe's N=1 p50 is 11.8 / 11.8 / 16.0 ms at 8.8 / 50 / 200 kB (1.35x at 200 kB, 1.64x at N=10).

**The L-off run directory's `README.md`** is the block's harness README and still tabulates the superseded start 4. The rerun's README is beside it as `README-rerun1.md`.
