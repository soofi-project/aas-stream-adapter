package writepath

import (
	"slices"
	"time"
)

// Percentiles returns the exact nearest-rank p50/p95/p99 of the recorded
// latencies. Sort-based on a copy — the input is not mutated. All three are
// zero for empty input.
func Percentiles(latencies []time.Duration) (p50, p95, p99 time.Duration) {
	if len(latencies) == 0 {
		return 0, 0, 0
	}
	sorted := slices.Clone(latencies)
	slices.Sort(sorted)
	return nearestRank(sorted, 50), nearestRank(sorted, 95), nearestRank(sorted, 99)
}

// nearestRank picks the p-th percentile from an already-sorted slice using
// the nearest-rank method: the value at index ceil(p/100*n) - 1.
func nearestRank(sorted []time.Duration, p int) time.Duration {
	rank := (p*len(sorted) + 99) / 100
	return sorted[rank-1]
}
