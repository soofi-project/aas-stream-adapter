package matrix

import (
	"slices"
	"time"
)

// percentilesUs returns the exact nearest-rank p50/p95/p99 and the mean of
// the recorded latencies, in microseconds. Reimplemented locally rather than
// importing writepath.Percentiles, matching this module's existing
// per-package-duplication convention (evaluation/benchmark already
// duplicates rather than shares with evaluation/writepath) — the two
// benchmarks report at different resolutions (ms vs. us) besides, since this
// one targets barrier-wait costs that can be sub-millisecond.
func percentilesUs(latencies []time.Duration) (p50, p95, p99, mean float64) {
	if len(latencies) == 0 {
		return 0, 0, 0, 0
	}
	sorted := slices.Clone(latencies)
	slices.Sort(sorted)
	var sum time.Duration
	for _, d := range sorted {
		sum += d
	}
	mean = usFloat(sum) / float64(len(sorted))
	return usFloat(sorted[nearestRankIdx(len(sorted), 50)]),
		usFloat(sorted[nearestRankIdx(len(sorted), 95)]),
		usFloat(sorted[nearestRankIdx(len(sorted), 99)]),
		mean
}

// nearestRankIdx picks the p-th percentile's index into an already-sorted
// slice of length n using the nearest-rank method: ceil(p/100*n) - 1.
func nearestRankIdx(n, p int) int {
	rank := (p*n + 99) / 100
	return rank - 1
}

func usFloat(d time.Duration) float64 {
	return float64(d) / float64(time.Microsecond)
}

// pairDeltas correlates exact-arm and ancestor-arm latencies by their shared
// sequence token (both maps are keyed by the token embedded in the write
// that produced each sample; see observedCacheProbe), returning one
// DeltaPoint per token present in both. A token present in only one arm — a
// dropped or still-in-flight message on the other subject — is skipped
// rather than padded with a zero, which would otherwise masquerade as a real
// (and wrong) delta. Sorted by token so the output is deterministic.
func pairDeltas(backend, cacheState string, exact, ancestor map[int64]time.Duration) []DeltaPoint {
	tokens := make([]int64, 0, len(exact))
	for tok := range exact {
		if _, ok := ancestor[tok]; ok {
			tokens = append(tokens, tok)
		}
	}
	slices.Sort(tokens)
	out := make([]DeltaPoint, 0, len(tokens))
	for _, tok := range tokens {
		e, a := exact[tok], ancestor[tok]
		out = append(out, DeltaPoint{
			Backend:    backend,
			CacheState: cacheState,
			Token:      tok,
			ExactUs:    usFloat(e),
			AncestorUs: usFloat(a),
			DeltaUs:    usFloat(a) - usFloat(e),
		})
	}
	return out
}

// summarizeArm reduces a token->latency map to one ArmLatency row.
func summarizeArm(backend, cacheState, arm string, samples map[int64]time.Duration) ArmLatency {
	latencies := make([]time.Duration, 0, len(samples))
	for _, d := range samples {
		latencies = append(latencies, d)
	}
	slices.SortFunc(latencies, func(a, b time.Duration) int { return int(a - b) })
	p50, p95, p99, mean := percentilesUs(latencies)
	return ArmLatency{
		Backend:    backend,
		CacheState: cacheState,
		Arm:        arm,
		N:          len(latencies),
		P50Us:      p50,
		P95Us:      p95,
		P99Us:      p99,
		MeanUs:     mean,
	}
}
