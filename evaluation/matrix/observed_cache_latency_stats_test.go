package matrix

import (
	"testing"
	"time"
)

func TestPercentilesUs_HandComputedFixture(t *testing.T) {
	latencies := []time.Duration{
		1 * time.Millisecond, 2 * time.Millisecond, 3 * time.Millisecond,
		4 * time.Millisecond, 5 * time.Millisecond, 6 * time.Millisecond,
		7 * time.Millisecond, 8 * time.Millisecond, 9 * time.Millisecond,
		10 * time.Millisecond,
	}
	p50, p95, p99, mean := percentilesUs(latencies)
	// Nearest-rank over n=10: rank(50)=5 -> index 4 -> 5ms; rank(95)=10 -> index 9 -> 10ms; rank(99)=10 -> index 9 -> 10ms.
	if got, want := p50, 5000.0; got != want {
		t.Errorf("p50 = %v, want %v", got, want)
	}
	if got, want := p95, 10000.0; got != want {
		t.Errorf("p95 = %v, want %v", got, want)
	}
	if got, want := p99, 10000.0; got != want {
		t.Errorf("p99 = %v, want %v", got, want)
	}
	if got, want := mean, 5500.0; got != want {
		t.Errorf("mean = %v, want %v", got, want)
	}
}

func TestPercentilesUs_EmptyIsAllZero(t *testing.T) {
	p50, p95, p99, mean := percentilesUs(nil)
	if p50 != 0 || p95 != 0 || p99 != 0 || mean != 0 {
		t.Errorf("empty input: got (%v, %v, %v, %v), want all zero", p50, p95, p99, mean)
	}
}

func TestPairDeltas_OnlyTokensPresentInBothArmsAreEmitted(t *testing.T) {
	exact := map[int64]time.Duration{
		1: 100 * time.Microsecond,
		2: 200 * time.Microsecond,
		3: 300 * time.Microsecond, // no ancestor counterpart: dropped, not padded
	}
	ancestor := map[int64]time.Duration{
		1: 150 * time.Microsecond,
		2: 260 * time.Microsecond,
		4: 400 * time.Microsecond, // no exact counterpart: dropped, not padded
	}
	deltas := pairDeltas("mongo", "on", exact, ancestor)
	if len(deltas) != 2 {
		t.Fatalf("len(deltas) = %d, want 2 (got %+v)", len(deltas), deltas)
	}
	if deltas[0].Token != 1 || deltas[1].Token != 2 {
		t.Fatalf("tokens = [%d %d], want [1 2] (sorted)", deltas[0].Token, deltas[1].Token)
	}
	if got, want := deltas[0].DeltaUs, 50.0; got != want {
		t.Errorf("token 1: delta = %v, want %v", got, want)
	}
	if got, want := deltas[1].DeltaUs, 60.0; got != want {
		t.Errorf("token 2: delta = %v, want %v", got, want)
	}
	for _, d := range deltas {
		if d.Backend != "mongo" || d.CacheState != "on" {
			t.Errorf("token %d: (backend, cacheState) = (%s, %s), want (mongo, on)", d.Token, d.Backend, d.CacheState)
		}
	}
}

func TestPairDeltas_NoOverlapIsEmpty(t *testing.T) {
	deltas := pairDeltas("postgres", "off",
		map[int64]time.Duration{1: time.Millisecond},
		map[int64]time.Duration{2: time.Millisecond})
	if len(deltas) != 0 {
		t.Errorf("len(deltas) = %d, want 0", len(deltas))
	}
}

func TestSummarizeArm_ReducesToPercentilesAndCount(t *testing.T) {
	samples := map[int64]time.Duration{
		1: 1 * time.Millisecond,
		2: 2 * time.Millisecond,
		3: 3 * time.Millisecond,
		4: 4 * time.Millisecond,
	}
	arm := summarizeArm("mongo", "on", "exact", samples)
	if arm.N != 4 {
		t.Errorf("N = %d, want 4", arm.N)
	}
	if arm.Backend != "mongo" || arm.CacheState != "on" || arm.Arm != "exact" {
		t.Errorf("labels = (%s, %s, %s), want (mongo, on, exact)", arm.Backend, arm.CacheState, arm.Arm)
	}
	// rank(50)=2 -> index 1 -> 2ms
	if got, want := arm.P50Us, 2000.0; got != want {
		t.Errorf("P50Us = %v, want %v", got, want)
	}
}
