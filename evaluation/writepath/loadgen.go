package writepath

import (
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// patcher is the slice of matrix.BasyxAPI the load generator needs.
type patcher interface {
	PatchElementValue(submodelID string, value any, path ...string) error
}

// CellResult is one measured sweep cell: a fixed number of PATCH ops driven
// closed-loop at one concurrency level.
type CellResult struct {
	Concurrency int
	Ops         int
	Errors      int
	P50         time.Duration
	P95         time.Duration
	P99         time.Duration
	// Throughput is sustained ops/s: measured ops divided by the wall-clock
	// duration of the measured phase (warmup excluded).
	Throughput float64
	Duration   time.Duration
}

// valueCounter renders monotonically increasing, type-correct values so that
// every write changes the stored value — no-op writes are unrealistic and
// would trip the amplification counters (#127/#129).
var valueCounter atomic.Uint64

// renderValue renders counter as a Property $value body for valueType. All
// numeric and string renderings are globally unique per counter; xs:boolean
// can only alternate, which still changes the value on every write.
func renderValue(valueType string, counter uint64) string {
	switch valueType {
	case "xs:int", "xs:integer", "xs:long", "xs:short", "xs:byte",
		"xs:unsignedInt", "xs:unsignedLong", "xs:unsignedShort", "xs:unsignedByte",
		"xs:nonNegativeInteger", "xs:positiveInteger":
		return strconv.FormatUint(counter, 10)
	case "xs:double", "xs:float", "xs:decimal":
		return strconv.FormatUint(counter, 10) + ".0"
	case "xs:boolean":
		if counter%2 == 1 {
			return "true"
		}
		return "false"
	default:
		return "v-" + strconv.FormatUint(counter, 10)
	}
}

// runPhase drives ops PATCHes closed-loop with concurrency workers, picking
// targets round-robin by op index. It returns the per-op latencies. The first
// error aborts the phase — a failing arm must not silently produce numbers.
func runPhase(api patcher, targets []Target, concurrency, ops int) ([]time.Duration, error) {
	var (
		opIdx     atomic.Int64
		stop      atomic.Bool
		wg        sync.WaitGroup
		mu        sync.Mutex
		latencies = make([]time.Duration, 0, ops)
		firstErr  error
	)
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			local := make([]time.Duration, 0, ops/concurrency+1)
			for !stop.Load() {
				i := opIdx.Add(1) - 1
				if i >= int64(ops) {
					break
				}
				t := targets[i%int64(len(targets))]
				value := renderValue(t.ValueType, valueCounter.Add(1))
				start := time.Now()
				err := api.PatchElementValue(t.SubmodelID, value, t.ElementPath)
				local = append(local, time.Since(start))
				if err != nil {
					mu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					mu.Unlock()
					stop.Store(true)
					break
				}
			}
			mu.Lock()
			latencies = append(latencies, local...)
			mu.Unlock()
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	return latencies, nil
}

// RunCell measures one sweep cell: warmupOps discarded PATCHes (JVM warmup)
// followed by ops measured PATCHes, both closed-loop at the given
// concurrency. Any PATCH error aborts the cell.
func RunCell(api patcher, targets []Target, concurrency, warmupOps, ops int) (CellResult, error) {
	if len(targets) == 0 {
		return CellResult{}, fmt.Errorf("writepath: run cell: empty working set")
	}
	if _, err := runPhase(api, targets, concurrency, warmupOps); err != nil {
		return CellResult{}, fmt.Errorf("writepath: cell N=%d warmup: %w", concurrency, err)
	}
	start := time.Now()
	latencies, err := runPhase(api, targets, concurrency, ops)
	elapsed := time.Since(start)
	if err != nil {
		return CellResult{}, fmt.Errorf("writepath: cell N=%d: %w", concurrency, err)
	}
	p50, p95, p99 := Percentiles(latencies)
	return CellResult{
		Concurrency: concurrency,
		Ops:         len(latencies),
		P50:         p50,
		P95:         p95,
		P99:         p99,
		Throughput:  float64(len(latencies)) / elapsed.Seconds(),
		Duration:    elapsed,
	}, nil
}

// RunSweep runs one cell per concurrency level, logging each cell as it
// completes via logf (e.g. testing.T.Logf).
func RunSweep(api patcher, targets []Target, concurrency []int, warmupOps, ops int, logf func(format string, args ...any)) ([]CellResult, error) {
	cells := make([]CellResult, 0, len(concurrency))
	for _, n := range concurrency {
		cell, err := RunCell(api, targets, n, warmupOps, ops)
		if err != nil {
			return nil, err
		}
		logf("N=%-3d p50=%-12v p95=%-12v p99=%-12v throughput=%.1f ops/s (%d ops in %v)",
			cell.Concurrency, cell.P50, cell.P95, cell.P99, cell.Throughput, cell.Ops, cell.Duration.Round(time.Millisecond))
		cells = append(cells, cell)
	}
	return cells, nil
}
