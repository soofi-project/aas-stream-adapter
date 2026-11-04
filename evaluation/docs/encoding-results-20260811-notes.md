## How to read this

The ten publish-latency runs were collected in two independent sets of five.
Set A came first; its `medium-submodel` rows suggested a small effect, which on
five runs alone is a hypothesis, not a result. Set B was then run separately to
test it. Both sets are folded into the tables above, so the k = 10 cells are not
ten runs of a single sitting — and the confirmation is stated per fixture below
rather than inferred from the merged ratio.

**`medium-submodel`: a small producer-side cost, confirmed.** `json+blob` is
slower in **10 of 10** runs on both p50 and the mean — 5/5 in each set
separately. Median +2.4 % on p50, +7.3 % on the mean. This is not the run-to-run
noise the other two fixtures show, and it survived the one test that matters: it
was predicted from set A and reproduced in set B.

The magnitude is what the micro-benchmark predicts. The measured encode
difference at this fixture is +7.8 µs (22.9 µs → 30.7 µs), against a ~584 µs
round trip — about +1.3 %. The observed +2.4 % is the same order, with the extra
1000 wire bytes plausibly making up the rest. So the producer-side cost is the
encode cost becoming visible, not a separate broker effect.

**`small-property`: no detectable difference.** 7 of 10 runs above 1.0 on p50,
6 of 10 on the mean, with the range straddling 1.0 in both sets. Consistent with
the prediction: the encode difference here is 0.7 µs against a ~615 µs round
trip, i.e. 0.1 % — far below what this setup can resolve.

**`large-submodel`: not measurable, and that is the awkward part.** Its p50 sits
at ~44 ms against ~0.6 ms for `medium` — a factor of 70 for 7× the message size,
stable to ±0.1 % across all ten runs. A distribution that tight around a round
number is the profile of a timer, not of a bandwidth limit; the leading
**unverified** hypothesis is Nagle against the 40 ms delayed ACK, the large
message being the only one that spans several TCP segments.

This matters more than a stray artifact would. `large` is precisely where the
producer-side effect should be **largest** — its encode difference is +54 µs,
which against a plausible unstalled round trip of a few hundred µs would be a
double-digit percentage. The 40 ms constant buries it, and both arms equally, so
the ratio is forced to 1.000 by construction. Read `1.000 [0.999–1.003]` as
saturation, not as agreement, and do not quote the absolute latency of this row
at all.

## What this supports

The producer-side cost of `json+blob` is **real but small at realistic message
sizes, and it grows with payload size** — it is the encode cost, and a broker
round trip is large enough to hide it below a few kB. It is not zero, and the
earlier reading of "the modes are indistinguishable on the publish path" was an
artifact of five runs and one saturated fixture.

The dominant cost remains the consumer's: decode is a consistent **1.52–1.64×**
across all three fixtures, with every range entirely above 1.0. Together with
the +24.8 / +32.1 / +33.2 % wire-size overhead, that is where the Blob mapping
is actually paid for.

## Validity

The run constant names `cadaa63` (committed 2026-08-11 15:40 local). The five
throughput runs (15:00) and the first set of five latency runs (15:15-15:20) ran
on the working tree that led to that commit, before it; the second latency set
(17:07-17:12) ran after it. The figures
still hold: the benchmark encodes the wire payload of *pre-built* events and
measures producer-to-broker publish latency, so the adapter's change-stream
reconstruction — the code the event-content and identity changes touched — is
never on its path.
