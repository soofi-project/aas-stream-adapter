# Dual-write loss and ordering: summary table

**Generated — do not hand-edit.** Rendered by `ordering.RenderOrderingTable` via `TestRenderOrderingReport`. The per-run defect tables are in each curated directory's JSONs; `ordering.RenderReport` prints them.

## mongo-kafka-c2b

Run label `mongo-kafka-c2b`, 5 repeats. Median over repeats, range in parentheses when the repeats differ.

| N | Commits | Baseline loss | Baseline inversions; rate | Pipeline arm: worst defect count |
|---:|---:|---:|---:|---:|
| 1 | 500 | 0 | 0; 0.000% | 0 |
| 2 | 500 | 248 (246–250) | 0; 0.000% | 0 |
| 5 | 500 | 391 (370–396) | 0; 0.000% | 0 |
| 10 | 500 | 383 (358–395) | 1 (0–2); 0.010% (0.000–0.029%) | 0 |
| 20 | 500 | 399 (388–421) | 1 (0–2); 0.016% (0.000–0.040%) | 0 |
| 50 | 500 | 389 (350–401) | 5 (3–24); 0.082% (0.062–0.254%) | 0 |

## mongo-mqtt-c2b

Run label `mongo-mqtt-c2b`, 5 repeats. Median over repeats, range in parentheses when the repeats differ.

| N | Commits | Baseline loss | Baseline rejected | Baseline inversions; rate | Pipeline arm: worst defect count |
|---:|---:|---:|---:|---:|---:|
| 1 | 500 | 0 | 0 | 0; 0.000% | 0 |
| 2 | 500 | 189 (176–233) | 0 | 0; 0.000% | 0 |
| 5 | 500 | 322 (312–330) | 0 | 0 (0–3); 0.000% (0.000–0.017%) | 0 |
| 10 | 500 | 360 (354–371) | 0 | 2 (0–3); 0.019% (0.000–0.028%) | 0 |
| 20 | 500 | 399 (394–413) | 10 (7–45) | 5 (4–7); 0.107% (0.078–0.171%) | 0 |
| 50 | 500 | 391 (352–416) | 94 (67–172) | 14 (8–51); 0.269% (0.170–0.469%) | 0 |

## mongo-kafka-c2a

Run label `mongo-kafka-c2a`, 5 repeats. Median over repeats, range in parentheses when the repeats differ.

| N | Commits | Baseline loss | Baseline inversions; rate | Pipeline arm: worst defect count |
|---:|---:|---:|---:|---:|
| 1 | 500 | 0 | 0; 0.000% | 0 |
| 2 | 500 | 249 (248–250) | 0; 0.000% | 456 |
| 5 | 500 | 391 (369–395) | 0; 0.000% | 582 |
| 10 | 500 | 379 (368–406) | 0 (0–2); 0.000% (0.000–0.024%) | 912 |
| 20 | 500 | 388 (378–397) | 2 (1–4); 0.031% (0.019–0.064%) | 978 |
| 50 | 500 | 386 (358–402) | 6 (2–14); 0.093% (0.042–0.242%) | 984 |

