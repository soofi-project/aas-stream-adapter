## How to read this

Five runs of the in-process encode/decode micro-benchmark and ten runs of the
publish-latency benchmark on 2026-12-07 (campaign `eval-2026-12-15`, blocks
B1-encoding and B1-publish), covering all four payload encodings (`json`,
`json+string`, `json+base64`, `json+blob`). Wire sizes are exact and identical
across all fifteen runs, and identical to the 2026-11-16 set: the three
fixtures' wire bytes did not change. The #237 change of `subjectId` to an object
does not reach them because no fixture sets it.

**Wire size.** Over `json` on the small, medium and large fixture:
`json+string` adds +5.2 / +12.8 / +14.3 %, `json+base64` +11.1 / +29.1 / +32.7 %,
`json+blob` +17.7 / +30.4 / +32.9 %, approaching base64's 33 % asymptote as the
message grows. The object wrapper adds a constant 43 B over `json+base64` on
every fixture.

**Encode/decode cost.** Medians of per-run ratios against `json` (k = 5, small /
medium / large): `+string` 1.15 / 1.28 / 1.21 to encode and 1.32 / 1.53 / 1.59 to
decode, `+base64` 1.20 / 1.33 / 1.27 and 1.34 / 1.60 / 1.60, `+blob` 1.21 / 1.36 /
1.29 and 1.40 / 1.61 / 1.61. The decode ratio exceeds the encode ratio in all 5 runs
of every cell and mode, so decoding is where the wrapped encodings cost most, and
every subscriber pays it while the producer encodes once.

**Publish latency.** `json+blob` over `json`, median of per-run ratios, k = 10:
p50 1.005 / 1.002 / 1.000 (small / medium / large). The small fixture shows no
difference (range 0.983-1.033, straddling 1.0). The medium fixture shows a
consistent but negligible +0.2 % (9 of 10 runs above 1.0, max +0.45 %, about 1 µs
on 515 µs). The large fixture sits at a mode-independent ~44 ms floor of the setup
(44.1-44.5 ms in every mode and run), so its ratio of 1.000 says nothing about the
encoder. The +2.5 % on the medium fixture in the 2026-11-16 set
(range 1.002-1.074) does not recur here.

**Order balance of the publish rows.** The publishes alternate their mode order on
odd iterations, so `json` and `json+blob`, which sit first and last, are
position-balanced, and the quoted ratio is. `json+string` and `json+base64` always
sit in the middle slots, so their publish rows are not order-balanced.

## Validity

The runs used the run tree at `cfa5edd`, identical to tag `eval-2026-12-15`
(adapter commit `401bae7`) outside `evaluation/docs`, via the campaign runner with
`-count=1` (no cached results in the logs). `go test` ran natively on the Windows
host, so the encode/decode micro-benchmark ran outside the Docker VM. Before each
block the Docker VM held only the idle buildkit container (docker stats in the
campaign folder's `head.txt`). Load on the Windows side is not recorded. The
benchmark encodes the wire payload of *pre-built* events, so the adapter's
change-stream reconstruction is never on its path.
