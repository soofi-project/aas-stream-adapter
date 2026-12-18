# Dual-write loss and ordering: summary table

**Generated — do not hand-edit.** Rendered by `ordering.RenderOrderingTable` via `TestRenderOrderingReport`. The per-run defect tables are in each curated directory's JSONs; `ordering.RenderReport` prints them.

## mongo-kafka-c2b

Run label `mongo-kafka-c2b`, 5 repeats. Median over repeats, range in parentheses when the repeats differ.

| N | Commits | Baseline loss | Baseline inversions; rate | Pipeline arm: worst defect count |
|---:|---:|---:|---:|---:|
| 1 | 500 | 0 | 0; 0.000% | 0 |
| 2 | 500 | 231 (220–246) | 0; 0.000% | 0 |
| 5 | 500 | 290 (278–309) | 0 (0–1); 0.000% (0.000–0.006%) | 0 |
| 10 | 500 | 278 (261–291) | 0 (0–2); 0.000% (0.000–0.008%) | 0 |
| 20 | 500 | 294 (291–304) | 1 (0–2); 0.005% (0.000–0.010%) | 0 |
| 50 | 500 | 288 (255–302) | 4 (0–11); 0.021% (0.000–0.037%) | 0 |

## mongo-mqtt-c2b

Run label `mongo-mqtt-c2b`, 5 repeats. Median over repeats, range in parentheses when the repeats differ.

| N | Commits | Baseline loss | Baseline rejected | Baseline inversions; rate | Pipeline arm: worst defect count |
|---:|---:|---:|---:|---:|---:|
| 1 | 500 | 0 | 0 | 0; 0.000% | 0 |
| 2 | 500 | 170 (167–200) | 0 | 0; 0.000% | 0 |
| 5 | 500 | 263 (252–271) | 0 | 1 (0–1); 0.003% (0.000–0.004%) | 0 |
| 10 | 500 | 313 (263–329) | 0 | 2 (0–4); 0.011% (0.000–0.025%) | 0 |
| 20 | 500 | 311 (291–324) | 0 (0–50) | 4 (1–11); 0.025% (0.006–0.053%) | 0 |
| 50 | 500 | 275 (264–283) | 17 (3–55) | 13 (11–125); 0.055% (0.043–0.451%) | 0 |

## mongo-kafka-c2a

Run label `mongo-kafka-c2a`, 5 repeats. Median over repeats, range in parentheses when the repeats differ.

| N | Commits | Baseline loss | Baseline inversions; rate | Pipeline arm: worst defect count |
|---:|---:|---:|---:|---:|
| 1 | 500 | 0 | 0; 0.000% | 0 |
| 2 | 500 | 232 (226–244) | 0; 0.000% | 426 |
| 5 | 500 | 280 (275–285) | 0; 0.000% | 574 |
| 10 | 500 | 277 (265–281) | 0 (0–1); 0.000% (0.000–0.004%) | 956 |
| 20 | 500 | 285 (284–287) | 1 (0–2); 0.004% (0.000–0.009%) | 980 |
| 50 | 500 | 293 (279–305) | 2 (0–12); 0.010% (0.000–0.049%) | 936 |

