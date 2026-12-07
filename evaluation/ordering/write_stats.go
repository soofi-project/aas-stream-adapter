package ordering

import (
	"encoding/json"
	"time"

	"github.com/soofi-project/aas-stream-adapter/evaluation/writepath"
)

// Rate limits a fixed-rate cell must hold to count. A cell whose writers fell
// behind their schedule ran at a different rate than the one it is labelled
// with, so the arms would again be compared at different arrival rates, which
// is the confound the fixed rate exists to remove. The limit on late writes
// also keeps the request percentiles honest: a write sent late is timed from
// when it was sent, not from its slot, so its wait is missing from them.
const (
	// MaxLateShare is the largest share of writes that may start after their
	// slot.
	MaxLateShare = 0.01
	// MinAchievedShare is the smallest achieved rate, as a share of the
	// target, a cell may run at.
	MinAchievedShare = 0.95
)

// WriteStats is the client side of one cell: how long each write took until
// the server answered, and whether the cell ran at its target rate.
//
// It belongs to the cell, not to an arm, like ReaderLag: every arm sees the
// same writes. Only workloads that time their writes (pcn) fill it; for the
// others CellResult.Write stays nil and their result files keep their shape.
type WriteStats struct {
	// Samples is the number of timed writes.
	Samples int           `json:"samples"`
	P50     time.Duration `json:"-"`
	P95     time.Duration `json:"-"`
	P99     time.Duration `json:"-"`
	P50Ms   float64       `json:"p50_ms"`
	P95Ms   float64       `json:"p95_ms"`
	P99Ms   float64       `json:"p99_ms"`
	// TargetRate is the cell's fixed write rate in writes per second. Zero
	// means closed loop: every writer sends its next write as soon as the
	// previous one returned.
	TargetRate float64 `json:"target_rate"`
	// AchievedRate is the writes per second the cell actually ran at,
	// measured between the send starts: (writes - 1) over the time from the
	// first to the last send start. Measured between send starts, it holds no
	// server answer, so a slow last write does not lower it. Zero when there
	// is no interval to measure (a single write), and the rate is then judged
	// by Late alone. The same definition applies in closed loop.
	AchievedRate float64 `json:"achieved_rate"`
	// Late counts writes that started more than lateTolerance (1 ms) after
	// their slot because the writer's previous write had not returned in
	// time. Always zero in closed loop.
	Late int `json:"late"`
	// RateHeld reports whether the cell kept MaxLateShare and
	// MinAchievedShare. Always true in closed loop, which has no target.
	RateHeld bool `json:"rate_held"`
}

// NewWriteStats summarises a phase's timed writes. It returns nil for a phase
// that timed none, so a workload that does not time its writes leaves no
// trace in the result file.
func NewWriteStats(phase PhaseResult) *WriteStats {
	if len(phase.Requests) == 0 {
		return nil
	}
	ws := &WriteStats{
		Samples:    len(phase.Requests),
		TargetRate: phase.TargetRate,
		Late:       phase.Late,
	}
	ws.P50, ws.P95, ws.P99 = writepath.Percentiles(phase.Requests)
	if len(phase.Requests) > 1 && phase.SendSpan > 0 {
		ws.AchievedRate = float64(len(phase.Requests)-1) / phase.SendSpan.Seconds()
	}
	ws.RateHeld = rateHeld(ws.TargetRate, ws.AchievedRate, ws.Late, ws.Samples)
	ws.fillMillis()
	return ws
}

// rateHeld applies MaxLateShare and MinAchievedShare. A closed-loop cell
// (target zero) has no rate to hold. An achieved rate of zero means there was
// no interval to measure it over (see WriteStats.AchievedRate), so only the
// late writes decide.
func rateHeld(target, achieved float64, late, samples int) bool {
	if target <= 0 {
		return true
	}
	if samples == 0 || float64(late) > MaxLateShare*float64(samples) {
		return false
	}
	return achieved <= 0 || achieved >= MinAchievedShare*target
}

func (w *WriteStats) fillMillis() {
	w.P50Ms = msFloat(w.P50)
	w.P95Ms = msFloat(w.P95)
	w.P99Ms = msFloat(w.P99)
}

// MarshalJSON writes the percentiles in milliseconds, like Latency.
func (w WriteStats) MarshalJSON() ([]byte, error) {
	type alias WriteStats
	w.fillMillis()
	return json.Marshal(alias(w))
}

// UnmarshalJSON restores the durations from the milliseconds on the wire.
func (w *WriteStats) UnmarshalJSON(data []byte) error {
	type alias WriteStats
	var a alias
	if err := json.Unmarshal(data, &a); err != nil {
		return err
	}
	*w = WriteStats(a)
	w.P50 = fromMs(w.P50Ms)
	w.P95 = fromMs(w.P95Ms)
	w.P99 = fromMs(w.P99Ms)
	return nil
}

func msFloat(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

func fromMs(v float64) time.Duration { return time.Duration(v * float64(time.Millisecond)) }
