# Dual-write loss and ordering: summary table

**Generated — do not hand-edit.** Rendered by `ordering.RenderOrderingTable` via `TestRenderOrderingReport`. The per-run defect tables are in each curated directory's JSONs; `ordering.RenderReport` prints them.

## mongo-kafka-c2b

Run label `mongo-kafka-c2b`, 5 repeats. Median over repeats, range in parentheses when the repeats differ.

| N | Commits | Baseline loss | Baseline inversions; rate | Pipeline arm: worst defect count |
|---:|---:|---:|---:|---:|
| 1 | 500 | 0 | 0; 0.000% | 0 |
| 2 | 500 | 247 (246–249) | 0; 0.000% | 0 |
| 5 | 500 | 386 (371–395) | 0; 0.000% | 0 |
| 10 | 500 | 368 (359–377) | 0; 0.000% | 0 |
| 20 | 500 | 385 (382–398) | 0 (0–1); 0.000% (0.000–0.015%) | 0 |
| 50 | 500 | 387 (362–396) | 6 (2–15); 0.097% (0.037–0.233%) | 0 |

## mongo-mqtt-c2b

Run label `mongo-mqtt-c2b`, 5 repeats. Median over repeats, range in parentheses when the repeats differ.

| N | Commits | Baseline loss | Baseline rejected | Baseline inversions; rate | Pipeline arm: worst defect count |
|---:|---:|---:|---:|---:|---:|
| 1 | 500 | 0 | 0 | 0; 0.000% | 0 |
| 2 | 500 | 203 (197–216) | 0 | 0; 0.000% | 0 |
| 5 | 500 | 329 (316–332) | 0 | 0; 0.000% | 0 |
| 10 | 500 | 357 (350–365) | 0 | 4 (0–5); 0.036% (0.000–0.045%) | 0 |
| 20 | 500 | 402 (395–410) | 8 (5–22) | 3 (1–7); 0.075% (0.021–0.128%) | 0 |
| 50 | 500 | 414 (367–425) | 134 (37–147) | 9 (7–24); 0.252% (0.216–0.366%) | 0 |

## mongo-kafka-c2a

Run label `mongo-kafka-c2a`, 5 repeats. Median over repeats, range in parentheses when the repeats differ.

| N | Commits | Baseline loss | Baseline inversions; rate | Pipeline arm: worst defect count |
|---:|---:|---:|---:|---:|
| 1 | 500 | 0 | 0; 0.000% | 0 |
| 2 | 500 | 248 (241–249) | 0; 0.000% | 458 |
| 5 | 500 | 380 (366–394) | 0; 0.000% | 582 |
| 10 | 500 | 374 (359–399) | 0; 0.000% | 868 |
| 20 | 500 | 386 (378–396) | 0 (0–2); 0.000% (0.000–0.027%) | 980 |
| 50 | 500 | 379 (343–391) | 5 (0–18); 0.078% (0.000–0.147%) | 984 |

