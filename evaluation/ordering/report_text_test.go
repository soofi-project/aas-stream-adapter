package ordering

import (
	"strings"
	"testing"
)

// The note on late writes belongs to fixed-rate cells only: a closed-loop
// cell has no scheduled time to be late against.
func TestRenderWrites_ExplainsLateWritesOnlyAtAFixedRate(t *testing.T) {
	const note = "Late writes started more than 1ms after their scheduled time"
	const wait = "a late write's wait is not in these percentiles"

	paced := renderWrites([]WriteCell{{Concurrency: 1, Repeats: 1, Samples: 500, TargetRate: 30, AchievedRate: []float64{30}}})
	for _, want := range []string{note, wait} {
		if !strings.Contains(paced, want) {
			t.Errorf("fixed-rate table misses %q:\n%s", want, paced)
		}
	}

	closed := renderWrites([]WriteCell{{Concurrency: 1, Repeats: 1, Samples: 500, AchievedRate: []float64{80}}})
	if strings.Contains(closed, "Late writes") {
		t.Errorf("closed-loop table explains late writes it cannot have:\n%s", closed)
	}
}

// The Events column counts only events carrying a value of the run; the
// legend must say so, or the outbox's value-less updates look lost.
func TestRenderAttribution_LegendSaysWhatEventsCounts(t *testing.T) {
	cell := CellResult{Concurrency: 1, Arms: []ArmResult{{
		Arm:         ArmBasyxOutbox,
		Attribution: &Attribution{Mode: AttributeIdentity, Carriers: 3},
	}}}
	out := renderAttribution([]CellResult{cell})
	if !strings.Contains(out, "`Events` counts the events that carry a value of the run") {
		t.Errorf("attribution legend does not define Events:\n%s", out)
	}
}
