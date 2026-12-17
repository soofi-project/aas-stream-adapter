## How to read this

Five runs of the in-process encode/decode micro-benchmark and ten runs of the
publish-latency benchmark on 2026-12-17 (campaign `eval-2026-12-16`, blocks
B1-encoding-rerun1 and B1-publish), covering all four payload encodings (`json`,
`json+string`, `json+base64`, `json+blob`). Wire sizes are exact and identical
across all fifteen runs. They are 16 B smaller than in campaign `eval-2026-12-15`
on every fixture and mode, because the default `changeType` vocabulary changed to
the IDTA Discussion Paper's IRIs between the two builds. The change of reporting
granularity does not reach them: the benchmark encodes pre-built events.

**Wire size.** Over `json` on the small, medium and large fixture:
`json+string` adds +5.4 / +12.8 / +14.3 %, `json+base64` +11.4 / +29.3 / +32.7 %,
`json+blob` +18.1 / +30.6 / +32.9 %, approaching base64's 33 % asymptote as the
message grows. The object wrapper adds a constant 43 B over `json+base64` on
every fixture.

**Encode/decode cost.** Medians of per-run ratios against `json` (k = 5, small /
medium / large): `+string` 1.17 / 1.25 / 1.25 to encode and 1.33 / 1.59 / 1.58 to
decode, `+base64` 1.21 / 1.35 / 1.33 and 1.37 / 1.61 / 1.67, `+blob` 1.24 / 1.36 /
1.33 and 1.44 / 1.62 / 1.58. The decode ratio exceeds the encode ratio in all 5 runs
of every cell and mode, so decoding is where the wrapped encodings cost most, and
every subscriber pays it while the producer encodes once.

**Publish latency.** `json+blob` over `json`, median of per-run ratios, k = 10:
p50 1.004 / 1.006 / 1.008 (small / medium / large). The small fixture shows no
difference (range 0.979-1.030, straddling 1.0, 6 of 10 runs above it). The medium
fixture shows a consistent but small +0.6 % (range 1.000-1.021, about 3 µs on
517 µs). The large fixture sits at a ~46 ms floor of the setup (45.2-46.5 ms in
every mode and run), and `json+blob` is above `json` there in all 10 runs by
+0.2 to +1.3 % (73-599 µs, median 0.36 ms on the floor).

**Order balance of the publish rows.** The publishes alternate their mode order on
odd iterations, so `json` and `json+blob`, which sit first and last, are
position-balanced, and the quoted ratio is. `json+string` and `json+base64` always
sit in the middle slots, so their publish rows are not order-balanced.

**The first encode/decode block is not curated.** Block B1-encoding of the
campaign (2026-12-17, 04:04-04:07) gave ratios far above the previous campaign's
on the small fixture (decode up to 2.04x as a median) and single outlier runs on
the others, and in one run the encode ratio exceeded the decode ratio. An interleaved A/B of the previous and the evaluated build on the same host
(three runs each) gave equal ratios for both, with decoding the costlier stage in
every run, so the deviation is not an effect of the code. The block was rerun
once, whole, as B1-encoding-rerun1, and only the rerun is curated. Its sizes
equal those of the first block to the byte.

## Validity

The runs used the run tree at tag `eval-2026-12-16` (adapter commit `02144bf`),
via the campaign runner with `-count=1` (no cached results in the logs). `go test`
ran natively on the Windows host, so the encode/decode micro-benchmark ran outside
the Docker VM. Before each block the Docker VM held only the idle buildkit
container (docker stats in the campaign folder's `head.txt`). Load on the Windows
side is not recorded. The benchmark encodes the wire payload of *pre-built*
events, so the adapter's change-stream reconstruction is never on its path.
