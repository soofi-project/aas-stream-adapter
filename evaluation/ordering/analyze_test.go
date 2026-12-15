package ordering

import (
	"math/rand"
	"testing"
)

func TestAnalyze_IdenticalSequencesHaveNoDefects(t *testing.T) {
	got := Analyze([]int64{1, 2, 3, 4}, []int64{1, 2, 3, 4})

	if got.InvertedPairs != 0 || got.Lost != 0 || got.Stale != 0 || got.Unexpected != 0 {
		t.Fatalf("clean run reported defects: %+v", got)
	}
	if got.InversionRate != 0 {
		t.Errorf("InversionRate = %v, want 0", got.InversionRate)
	}
	if got.ComparablePairs != 6 {
		t.Errorf("ComparablePairs = %d, want 6", got.ComparablePairs)
	}
}

func TestAnalyze_SwappedNeighboursAreOneInversion(t *testing.T) {
	// Truth 1,2,3 vs broker 2,1,3: only the (1,2) pair is out of order.
	got := Analyze([]int64{1, 2, 3}, []int64{2, 1, 3})

	if got.InvertedPairs != 1 {
		t.Errorf("InvertedPairs = %d, want 1", got.InvertedPairs)
	}
	if got.ComparablePairs != 3 {
		t.Errorf("ComparablePairs = %d, want 3", got.ComparablePairs)
	}
	if got.InversionRate != 1.0/3.0 {
		t.Errorf("InversionRate = %v, want 1/3", got.InversionRate)
	}
}

func TestAnalyze_FullyReversedSequenceInvertsEveryPair(t *testing.T) {
	got := Analyze([]int64{1, 2, 3, 4}, []int64{4, 3, 2, 1})

	if got.InvertedPairs != 6 || got.ComparablePairs != 6 {
		t.Fatalf("InvertedPairs/ComparablePairs = %d/%d, want 6/6", got.InvertedPairs, got.ComparablePairs)
	}
	if got.InversionRate != 1 {
		t.Errorf("InversionRate = %v, want 1", got.InversionRate)
	}
}

func TestAnalyze_CommittedValueWithNoEventIsLost(t *testing.T) {
	got := Analyze([]int64{1, 2, 3}, []int64{1, 3})

	if got.Lost != 1 {
		t.Errorf("Lost = %d, want 1", got.Lost)
	}
	if got.Stale != 0 || got.Unexpected != 0 {
		t.Errorf("Stale/Unexpected = %d/%d, want 0/0", got.Stale, got.Unexpected)
	}
}

func TestAnalyze_LostValuesDoNotEnterThePairComparison(t *testing.T) {
	// 2 never reaches the broker, so only the pair (1,3) is comparable —
	// counting the missing value's pairs would dilute the inversion rate.
	got := Analyze([]int64{1, 2, 3}, []int64{1, 3})

	if got.ComparablePairs != 1 {
		t.Errorf("ComparablePairs = %d, want 1", got.ComparablePairs)
	}
}

func TestAnalyze_ValuePublishedTwiceIsOneStale(t *testing.T) {
	// The BaSyx re-read publishes whatever the row holds at read time, so a
	// value committed once can be published by two sessions.
	got := Analyze([]int64{1, 2}, []int64{2, 2})

	if got.Stale != 1 {
		t.Errorf("Stale = %d, want 1", got.Stale)
	}
	if got.Lost != 1 {
		t.Errorf("Lost = %d, want 1 (value 1 was committed but never published)", got.Lost)
	}
}

func TestAnalyze_ValuePublishedThreeTimesIsTwoStale(t *testing.T) {
	got := Analyze([]int64{7}, []int64{7, 7, 7})

	if got.Stale != 2 {
		t.Errorf("Stale = %d, want 2", got.Stale)
	}
}

func TestAnalyze_EventForAnUncommittedValueIsUnexpected(t *testing.T) {
	// Not a stale re-read: nothing in the oplog ever held this value. Kept
	// apart from Stale because it points at a leaking measurement (foreign
	// writer, stale topic) rather than at the dual-write race.
	got := Analyze([]int64{1, 2}, []int64{1, 2, 99})

	if got.Unexpected != 1 {
		t.Errorf("Unexpected = %d, want 1", got.Unexpected)
	}
	if got.Stale != 0 {
		t.Errorf("Stale = %d, want 0", got.Stale)
	}
}

func TestAnalyze_DuplicatesUseTheFirstArrivalForOrdering(t *testing.T) {
	// 1 arrives first, so the broker order is 1 before 2 and nothing is
	// inverted — a later duplicate of 1 must not retroactively reorder it.
	got := Analyze([]int64{1, 2}, []int64{1, 2, 1})

	if got.InvertedPairs != 0 {
		t.Errorf("InvertedPairs = %d, want 0", got.InvertedPairs)
	}
	if got.Stale != 1 {
		t.Errorf("Stale = %d, want 1", got.Stale)
	}
}

func TestAnalyze_CountsAreReported(t *testing.T) {
	got := Analyze([]int64{1, 2, 3}, []int64{3, 1})

	if got.TruthEvents != 3 {
		t.Errorf("TruthEvents = %d, want 3", got.TruthEvents)
	}
	if got.ObservedEvents != 2 {
		t.Errorf("ObservedEvents = %d, want 2", got.ObservedEvents)
	}
	if got.Matched != 2 {
		t.Errorf("Matched = %d, want 2", got.Matched)
	}
}

func TestAnalyze_EmptyBrokerSequenceLosesEverything(t *testing.T) {
	got := Analyze([]int64{1, 2, 3}, nil)

	if got.Lost != 3 {
		t.Errorf("Lost = %d, want 3", got.Lost)
	}
	if got.ComparablePairs != 0 || got.InversionRate != 0 {
		t.Errorf("ComparablePairs/InversionRate = %d/%v, want 0/0", got.ComparablePairs, got.InversionRate)
	}
}

func TestAnalyze_EmptyTruthReportsNoDefectsButCountsUnexpected(t *testing.T) {
	got := Analyze(nil, []int64{1})

	if got.Lost != 0 || got.Stale != 0 || got.InvertedPairs != 0 {
		t.Errorf("defects on empty truth: %+v", got)
	}
	if got.Unexpected != 1 {
		t.Errorf("Unexpected = %d, want 1", got.Unexpected)
	}
}

func TestAnalyze_SingleMatchedValueHasNoComparablePairs(t *testing.T) {
	got := Analyze([]int64{1}, []int64{1})

	if got.ComparablePairs != 0 {
		t.Errorf("ComparablePairs = %d, want 0", got.ComparablePairs)
	}
	if got.InversionRate != 0 {
		t.Errorf("InversionRate = %v, want 0 (no pair to compare)", got.InversionRate)
	}
}

func TestNewDomain_HoldsEveryIssuedValue(t *testing.T) {
	domain := NewDomain([]int64{5, 9})

	if !domain[5] || !domain[9] {
		t.Error("issued values missing from the domain")
	}
	if domain[7] {
		t.Error("domain contains a value that was never issued")
	}
}

func TestSplitTruth_SeparatesForeignCommits(t *testing.T) {
	// A commit outside the phase's value domain means something other than
	// this harness wrote to the probe element. Counting it as truth would
	// manufacture loss in both arms, so it is separated out and reported.
	own, foreign := SplitTruth([]int64{1, 42, 2}, NewDomain([]int64{1, 2}))

	if foreign != 1 {
		t.Errorf("foreign = %d, want 1", foreign)
	}
	if len(own) != 2 || own[0] != 1 || own[1] != 2 {
		t.Errorf("own = %v, want [1 2]", own)
	}
}

func TestSplitTruth_PreservesCommitOrder(t *testing.T) {
	own, _ := SplitTruth([]int64{3, 1, 2}, NewDomain([]int64{1, 2, 3}))

	want := []int64{3, 1, 2}
	for i := range want {
		if own[i] != want[i] {
			t.Fatalf("own = %v, want %v", own, want)
		}
	}
}

// TestAnalyze_InversionCountMatchesBruteForce guards the fast inversion count
// against the obvious O(n^2) definition on random permutations. The fast path
// is what runs at evaluation scale; this pins it to the definition the evaluation
// states.
func TestAnalyze_InversionCountMatchesBruteForce(t *testing.T) {
	rng := rand.New(rand.NewSource(20260810))
	for trial := 0; trial < 50; trial++ {
		n := 2 + rng.Intn(40)
		truth := make([]int64, n)
		for i := range truth {
			truth[i] = int64(i + 1)
		}
		observed := make([]int64, n)
		copy(observed, truth)
		rng.Shuffle(n, func(i, j int) { observed[i], observed[j] = observed[j], observed[i] })

		got := Analyze(truth, observed)
		want := bruteForceInversions(truth, observed)
		if got.InvertedPairs != want {
			t.Fatalf("trial %d: InvertedPairs = %d, want %d (observed %v)", trial, got.InvertedPairs, want, observed)
		}
	}
}

// bruteForceInversions is the definition itself: over every pair of values
// present in both sequences, count those the broker ordered the other way round.
func bruteForceInversions(truth, observed []int64) int {
	pos := map[int64]int{}
	for i, v := range observed {
		if _, seen := pos[v]; !seen {
			pos[v] = i
		}
	}
	inversions := 0
	for i := 0; i < len(truth); i++ {
		pi, ok := pos[truth[i]]
		if !ok {
			continue
		}
		for j := i + 1; j < len(truth); j++ {
			pj, ok := pos[truth[j]]
			if !ok {
				continue
			}
			if pi > pj {
				inversions++
			}
		}
	}
	return inversions
}
