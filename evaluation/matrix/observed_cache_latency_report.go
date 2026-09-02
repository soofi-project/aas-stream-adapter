package matrix

import (
	"fmt"
	"strings"
)

// RenderObservedCacheLatencyReport renders one result as a Markdown report:
// an arms table (absolute per-arm latency, the primary reading — this is
// what the story's acceptance criterion asks for) and a paired-delta summary
// (ancestor-minus-exact, per cache state — supporting evidence isolating the
// cache+barrier cost specifically, since both arms observe the same write).
func RenderObservedCacheLatencyReport(r ObservedCacheLatencyResult) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Observed-state cache latency — %s\n\n", r.Config)
	fmt.Fprintf(&b, "Measured %s. %d ops per arm (%d warmup, discarded).\n\n",
		r.Timestamp.UTC().Format("2006-01-02T15:04:05Z"), r.Ops, r.WarmupOps)

	b.WriteString("## Arms\n\n")
	b.WriteString("| Backend | Cache | Arm | N | p50 (us) | p95 (us) | p99 (us) | mean (us) |\n")
	b.WriteString("|---|---|---|---|---|---|---|---|\n")
	for _, a := range r.Arms {
		fmt.Fprintf(&b, "| %s | %s | %s | %d | %.1f | %.1f | %.1f | %.1f |\n",
			a.Backend, a.CacheState, a.Arm, a.N, a.P50Us, a.P95Us, a.P99Us, a.MeanUs)
	}

	b.WriteString("\n## Paired delta (ancestor − exact, same write)\n\n")
	if len(r.PairedDelta) == 0 {
		b.WriteString("(no paired samples)\n")
		return b.String()
	}
	b.WriteString("| Backend | Cache | N | mean delta (us) |\n")
	b.WriteString("|---|---|---|---|\n")
	for _, row := range summarizePairedDelta(r.PairedDelta) {
		fmt.Fprintf(&b, "| %s | %s | %d | %.1f |\n", row.backend, row.cacheState, row.n, row.meanDeltaUs)
	}
	return b.String()
}

type pairedDeltaSummary struct {
	backend, cacheState string
	n                   int
	meanDeltaUs         float64
}

// summarizePairedDelta groups deltas by (backend, cacheState) and reduces
// each group to its mean, in first-seen order — deterministic given
// pairDeltas' already-sorted-by-token input.
func summarizePairedDelta(deltas []DeltaPoint) []pairedDeltaSummary {
	type key struct{ backend, cacheState string }
	order := []key{}
	sums := map[key]float64{}
	counts := map[key]int{}
	for _, d := range deltas {
		k := key{d.Backend, d.CacheState}
		if counts[k] == 0 {
			order = append(order, k)
		}
		sums[k] += d.DeltaUs
		counts[k]++
	}
	out := make([]pairedDeltaSummary, 0, len(order))
	for _, k := range order {
		out = append(out, pairedDeltaSummary{
			backend:     k.backend,
			cacheState:  k.cacheState,
			n:           counts[k],
			meanDeltaUs: sums[k] / float64(counts[k]),
		})
	}
	return out
}
