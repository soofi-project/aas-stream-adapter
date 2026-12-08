# Dual-write loss and ordering: paper table

**Generated — do not hand-edit.** Rendered by `ordering.RenderOrderingTable` via `TestRenderOrderingReport`. The per-run defect tables are in each curated directory's JSONs; `ordering.RenderReport` prints them.

## mongo-kafka-c2b

Run label `mongo-kafka-c2b`, 5 repeats. Median over repeats, range in parentheses when the repeats differ.

| N | Commits | Baseline loss | Baseline inversions; rate | Pipeline arm: worst defect count |
|---:|---:|---:|---:|---:|
| 1 | 500 | 0 | 0; 0.000% | 0 |
| 2 | 500 | 221 (192–233) | 0; 0.000% | 0 |
| 5 | 500 | 375 (360–389) | 0; 0.000% | 0 |
| 10 | 500 | 362 (345–372) | 0 (0–3); 0.000% (0.000–0.030%) | 0 |
| 20 | 500 | 409 (379–409) | 4 (1–5); 0.061% (0.024–0.098%) | 0 |
| 50 | 500 | 380 (333–388) | 17 (4–35); 0.197% (0.058–0.253%) | 0 |

## mongo-mqtt-c2b

Run label `mongo-mqtt-c2b`, 5 repeats. Median over repeats, range in parentheses when the repeats differ.

| N | Commits | Baseline loss | Baseline rejected | Baseline inversions; rate | Pipeline arm: worst defect count |
|---:|---:|---:|---:|---:|---:|
| 1 | 500 | 0 | 0 | 0; 0.000% | 0 |
| 2 | 500 | 205 (201–229) | 0 | 0; 0.000% | 0 |
| 5 | 500 | 310 (298–319) | 0 | 0; 0.000% | 0 |
| 10 | 500 | 361 (359–367) | 0 | 4 (1–5); 0.041% (0.010–0.051%) | 0 |
| 20 | 500 | 410 (384–416) | 19 (15–26) | 3 (1–6); 0.075% (0.029–0.104%) | 0 |
| 50 | 500 | 401 (336–418) | 71 (50–107) | 7 (4–54); 0.147% (0.082–0.404%) | 0 |

## mongo-kafka-c2a

Run label `mongo-kafka-c2a`, 5 repeats. Median over repeats, range in parentheses when the repeats differ.

| N | Commits | Baseline loss | Baseline inversions; rate | Pipeline arm: worst defect count |
|---:|---:|---:|---:|---:|
| 1 | 500 | 0 | 0; 0.000% | 0 |
| 2 | 500 | 211 (208–224) | 0; 0.000% | 260 |
| 5 | 500 | 365 (326–386) | 0; 0.000% | 594 |
| 10 | 500 | 369 (345–371) | 1 (0–3); 0.012% (0.000–0.028%) | 966 |
| 20 | 500 | 399 (395–414) | 2 (0–4); 0.055% (0.000–0.076%) | 978 |
| 50 | 500 | 383 (350–392) | 8 (1–21); 0.118% (0.016–0.188%) | 988 |

