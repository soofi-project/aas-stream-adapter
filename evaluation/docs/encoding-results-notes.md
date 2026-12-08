## How to read this

Five runs of the in-process encode/decode micro-benchmark and ten runs of the
publish-latency benchmark on 2026-12-07 (campaign `eval-2026-12-15`, blocks
B1-encoding and B1-publish), covering all four payload encodings (`json`,
`json+string`, `json+base64`, `json+blob`). Wire sizes are exact and identical
across all fifteen runs, and identical to the 2026-11-16 set, so the encoder
revision did not change in between.

**Wire size.** Over `json` on the small, medium and large fixture:
`json+string` adds +5.2 / +12.8 / +14.3 %, `json+base64` +11.1 / +29.1 / +32.7 %,
`json+blob` +17.7 / +30.4 / +32.9 %, approaching base64's 33 % asymptote as the
message grows. The object wrapper is nearly the whole gap between `json+base64`
and `json+blob` on the large fixture.

**Encode/decode cost.** Medians of per-run ratios against `json` (k = 5, small /
medium / large): `+string` 1.15 / 1.28 / 1.21 to encode and 1.32 / 1.53 / 1.59 to
decode, `+base64` 1.20 / 1.33 / 1.27 and 1.34 / 1.60 / 1.60, `+blob` 1.21 / 1.36 /
1.29 and 1.40 / 1.61 / 1.61. The decode ratio exceeds the encode ratio in all 5 runs
of every cell and mode, so decoding is where the wrapped encodings cost most, and
every subscriber pays it while the producer encodes once.

**Publish latency.** `json+blob` over `json`, median of per-run ratios, k = 10:
p50 1.005 / 1.002 / 1.000 (small / medium / large). No fixture shows a detectable
difference: the small fixture's range straddles 1.0 (0.983-1.033), and the medium
fixture's sits within 0.998-1.004. The large fixture sits at ~44 ms for every mode, a
saturation floor of the single-broker setup, so its ratio of 1.000 says nothing
about the encoder. The +2.5 % on the medium fixture in the 2026-11-16 set
(range 1.002-1.074) does not recur here.

## Validity

The runs used the tree of tag `eval-2026-12-15` (adapter commit `401bae7`) via
the campaign runner, with `-count=1`. The host was isolated: docker stats before
each block (`head.txt` in the campaign folder) list only the idle buildkit
container. The benchmark encodes the wire payload of *pre-built* events, so the
adapter's change-stream reconstruction is never on its path.
