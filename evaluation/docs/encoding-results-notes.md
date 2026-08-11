## How to read this

**`large-submodel` is not quotable as an absolute.** Its p50 sits at ~44 ms
against ~0.6 ms for `medium` — a factor of 70 for 7x the message size, and
stable to ±0.1 % across runs. A distribution that tight around a round number
is the profile of a timer, not of a bandwidth limit; the leading (unverified)
hypothesis is Nagle against the 40 ms delayed ACK, the large message being the
only one that spans several TCP segments. That is a property of the
client/loopback stack, not a broker or encoding cost. Its ratio row is
correspondingly the *least* informative in the table, not the most: a constant
floor common to both arms forces the ratio to 1.0 by construction, so
`1.000 [0.999–1.000]` is saturation, not agreement.

**`medium-submodel` is a candidate, not a result.** Its p50 and mean ratios lie
entirely above 1.0 (+0.9 to +2.9 % and +2.6 to +13.1 %), which by the rule
stated above is an effect. But it holds on one of three fixtures: `small` shows
no effect, and `large` could not show one if it existed. Do not quote it before
a second set of runs reproduces it.

**What the table does support** is the null on the producer path, and it is the
point: the ~0.7 µs encode difference is invisible behind a ~600 µs broker round
trip. The base64 cost is real but sits at the consumer, where the decode ratio
above is a consistent 1.52–1.64x.
