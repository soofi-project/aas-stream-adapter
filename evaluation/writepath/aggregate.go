package writepath

import (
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
//
// Errors is the sum across repeats, not a median: a failed write in any single
// repeat has to stay visible in the report. Ops is likewise the total, so
// Errors can be read against the work that produced it.
type CellAggregate struct {
	Concurrency int
	// Repeats is how many repeats reached this concurrency level, which can be
	// below the arm's repeat count if a sweep aborted part way.
	Repeats    int
	Ops        int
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
	// Amplification is taken from the first repeat that collected it rather
	// than aggregated: the DB-side counters are a whole-run delta over a
	// generic map, and a median over heterogeneous keys would invent numbers.
	// The report says which it is.
	Amplification map[string]any
	ShellCount    int
}

// Aggregate groups results by arm label and folds each label's repeats into one
// ArmAggregate, sorted by label with cells sorted by concurrency.
//
// This is what stops a second result file for an arm from being silently
// ignored: the reporting path used to take the first match per label and drop
// the rest.
func Aggregate(results []Result) []ArmAggregate {
	order := make([]string, 0, len(results))
	byLabel := map[string][]Result{}
	for _, r := range results {
		if _, seen := byLabel[r.Config]; !seen {
			order = append(order, r.Config)
		}
		byLabel[r.Config] = append(byLabel[r.Config], r)
	}
	slices.Sort(order)

	aggs := make([]ArmAggregate, 0, len(order))
	for _, label := range order {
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
		if agg.ShellCount == 0 {
			agg.ShellCount = r.ShellCount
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
		out.Ops += c.Ops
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
	if len(values) == 0 {
		return FloatSpread{}
	}
	sorted := slices.Clone(values)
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
