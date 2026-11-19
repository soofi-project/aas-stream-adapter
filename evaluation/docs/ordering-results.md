# Dual-write loss and ordering: paper table

**Generated — do not hand-edit.** Rendered by `ordering.RenderOrderingTable` via `TestRenderOrderingReport`. The per-run defect tables are in each curated directory's JSONs; `ordering.RenderReport` prints them.

## mongo-kafka-c2b

Run label `mongo-kafka-c2b`, 5 repeats. Median over repeats, range in parentheses when the repeats differ.

| N | Commits | Baseline loss | Baseline inversions; rate | Pipeline arm: worst defect count |
|---:|---:|---:|---:|---:|
| 1 | 500 | 0 | 0; 0.000% | 0 |
| 2 | 500 | 225 (199–232) | 0; 0.000% | 0 |
| 5 | 500 | 380 (365–384) | 0 (0–1); 0.000% (0.000–0.014%) | 0 |
| 10 | 500 | 356 (340–364) | 1 (0–3); 0.011% (0.000–0.024%) | 0 |
| 20 | 500 | 374 (367–393) | 2 (1–5); 0.028% (0.013–0.057%) | 0 |
| 50 | 500 | 349 (307–362) | 12 (6–44); 0.106% (0.049–0.296%) | 0 |

## mongo-mqtt-c2b

Run label `mongo-mqtt-c2b`, 5 repeats. Median over repeats, range in parentheses when the repeats differ.

| N | Commits | Baseline loss | Baseline inversions; rate | Pipeline arm: worst defect count |
|---:|---:|---:|---:|---:|
| 1 | 500 | 0 | 0; 0.000% | 0 |
| 2 | 500 | 223 (218–226) | 0; 0.000% | 0 |
| 5 | 500 | 320 (310–326) | 0 (0–2); 0.000% (0.000–0.011%) | 0 |
| 10 | 500 | 354 (341–361) | 2 (2–3); 0.020% (0.016–0.031%) | 0 |
| 20 | 500 | 373 (366–389) | 7 (5–15); 0.115% (0.062–0.168%) | 0 |
| 50 | 500 | 348 (341–361) | 30 (18–66); 0.239% (0.188–0.575%) | 0 |

## mongo-kafka-c2a

Run label `mongo-kafka-c2a`, 5 repeats. Median over repeats, range in parentheses when the repeats differ.

| N | Commits | Baseline loss | Baseline inversions; rate | Pipeline arm: worst defect count |
|---:|---:|---:|---:|---:|
| 1 | 500 | 0 | 0; 0.000% | 0 |
| 2 | 500 | 218 (214–222) | 0; 0.000% | 252 |
| 5 | 500 | 376 (369–391) | 0; 0.000% | 714 |
| 10 | 500 | 364 (345–370) | 1 (0–3); 0.012% (0.000–0.029%) | 962 |
| 20 | 500 | 381 (377–395) | 3 (2–4); 0.040% (0.028–0.057%) | 982 |
| 50 | 500 | 356 (341–362) | 17 (9–42); 0.180% (0.090–0.334%) | 984 |

