package writepath

import (
	"maps"
	"math"
	"slices"
	"time"
)

// DurationSpread is one latency statistic of one cell aggregated over the k
// repeats of its arm. Median is the reported central value; Min and Max bound
// the run-to-run dispersion. For k = 1 all three are the single measurement,
// and the renderer omits the range rather than printing a zero-width one.
type DurationSpread struct {
	Median time.Duration
	Min    time.Duration
	Max    time.Duration
}

// FloatSpread is DurationSpread's counterpart for throughput (ops/s).
type FloatSpread struct {
	Median float64
	Min    float64
	Max    float64
}

// CellAggregate is one (arm, concurrency) cell over all repeats of that arm.
type CellAggregate struct {
	Concurrency int
	// Repeats is how many result files contributed to this cell. It is the k
	// the report prints per row. It is per cell rather than per arm so that a
	// hand-assembled result directory covering different concurrency sets
	// cannot report a k that its rows do not support.
	Repeats int
	// Errors is the sum across repeats, not a median: a failed write in any
	// single repeat has to stay visible. In practice the harness aborts a
	// sweep on the first error and writes no file at all, so a non-zero value
	// here means a hand-edited or externally produced result.
	Errors     int
	P50        DurationSpread
	P95        DurationSpread
	P99        DurationSpread
	Throughput FloatSpread
}

// ArmAggregate is every repeat of one arm label, folded into one set of cells.
type ArmAggregate struct {
	Config  string
	Repeats int
	Cells   []CellAggregate
	// Amplification is carried over from one repeat rather than aggregated
	// across them: the DB-side counters are a whole-run delta, and combining
	// deltas from separate sweeps would state a total no single run measured.
	// Which repeat is unspecified — it is the first in load order that
	// collected a block. The report says the counters come from one repeat.
	Amplification map[string]any
}

// Aggregate groups results by arm label and folds each label's repeats into one
// ArmAggregate, sorted by label with cells sorted by concurrency.
//
// This is what stops a second result file for an arm from being silently
// ignored: the reporting path used to take the first match per label and drop
// the rest.
func Aggregate(results []Result) []ArmAggregate {
	byLabel := map[string][]Result{}
	for _, r := range results {
		byLabel[r.Config] = append(byLabel[r.Config], r)
	}
	labels := slices.Sorted(maps.Keys(byLabel))

	aggs := make([]ArmAggregate, 0, len(labels))
	for _, label := range labels {
		aggs = append(aggs, aggregateArm(label, byLabel[label]))
	}
	return aggs
}

func aggregateArm(label string, runs []Result) ArmAggregate {
	agg := ArmAggregate{Config: label, Repeats: len(runs)}

	// Collect every repeat's cells per concurrency level, preserving the levels
	// in ascending order regardless of the order they appear in the files.
	levels := []int{}
	byLevel := map[int][]CellResult{}
	for _, r := range runs {
		if agg.Amplification == nil && len(r.Amplification) > 0 {
			agg.Amplification = r.Amplification
		}
		for _, c := range r.Cells {
			if _, seen := byLevel[c.Concurrency]; !seen {
				levels = append(levels, c.Concurrency)
			}
			byLevel[c.Concurrency] = append(byLevel[c.Concurrency], c)
		}
	}
	slices.Sort(levels)

	for _, n := range levels {
		agg.Cells = append(agg.Cells, aggregateCell(n, byLevel[n]))
	}
	return agg
}

func aggregateCell(concurrency int, cells []CellResult) CellAggregate {
	out := CellAggregate{Concurrency: concurrency, Repeats: len(cells)}
	p50s := make([]time.Duration, 0, len(cells))
	p95s := make([]time.Duration, 0, len(cells))
	p99s := make([]time.Duration, 0, len(cells))
	tputs := make([]float64, 0, len(cells))
	for _, c := range cells {
		out.Errors += c.Errors
		p50s = append(p50s, c.P50)
		p95s = append(p95s, c.P95)
		p99s = append(p99s, c.P99)
		tputs = append(tputs, c.Throughput)
	}
	out.P50 = durationSpread(p50s)
	out.P95 = durationSpread(p95s)
	out.P99 = durationSpread(p99s)
	out.Throughput = floatSpread(tputs)
	return out
}

func durationSpread(values []time.Duration) DurationSpread {
	if len(values) == 0 {
		return DurationSpread{}
	}
	sorted := slices.Clone(values)
	slices.Sort(sorted)
	return DurationSpread{
		Median: medianDuration(sorted),
		Min:    sorted[0],
		Max:    sorted[len(sorted)-1],
	}
}

func floatSpread(values []float64) FloatSpread {
	// A NaN throughput (a cell whose wall clock rounded to zero) sorts to the
	// front and would become Min, and NaN propagates through the median, so one
	// degenerate repeat would erase the whole cell. Drop them instead.
	sorted := make([]float64, 0, len(values))
	for _, v := range values {
		if !math.IsNaN(v) {
			sorted = append(sorted, v)
		}
	}
	if len(sorted) == 0 {
		return FloatSpread{}
	}
	slices.Sort(sorted)
	return FloatSpread{
		Median: medianFloat(sorted),
		Min:    sorted[0],
		Max:    sorted[len(sorted)-1],
	}
}

// medianDuration and medianFloat take the mean of the middle pair for an even
// count. Repeats are meant to be odd (k = 3 or 5), so this only applies when a
// repeat was lost.
func medianDuration(sorted []time.Duration) time.Duration {
	mid := len(sorted) / 2
	if len(sorted)%2 == 1 {
		return sorted[mid]
	}
	return (sorted[mid-1] + sorted[mid]) / 2
}

func medianFloat(sorted []float64) float64 {
	mid := len(sorted) / 2
	if len(sorted)%2 == 1 {
		return sorted[mid]
	}
	return (sorted[mid-1] + sorted[mid]) / 2
}

// findAggregate returns the aggregate for armLabel, or nil. Exact match on the
// recorded label — a smoke run labelled "mongo-c0-smoke" is deliberately not
// treated as "mongo-c0".
func findAggregate(aggs []ArmAggregate, armLabel string) *ArmAggregate {
	for i := range aggs {
		if aggs[i].Config == armLabel {
			return &aggs[i]
		}
	}
	return nil
}

func findAggregateCell(cells []CellAggregate, concurrency int) *CellAggregate {
	for i := range cells {
		if cells[i].Concurrency == concurrency {
			return &cells[i]
		}
	}
	return nil
}
