package matrix

import (
	"reflect"
	"testing"
)

// outageScore is TestAdapterMongoBrokerOutageAndCrash's scoring, kept out of
// the integration build tag so its unit test runs everywhere.
type outageScore struct {
	delivered  int
	distinct   int
	duplicates int
	lost       []int64
	inversions int
}

func scoreOutage(values []int64, from, to int) outageScore {
	s := outageScore{delivered: len(values)}
	seen := map[int64]int{}
	var firsts []int64
	for _, v := range values {
		if seen[v] == 0 {
			firsts = append(firsts, v)
		}
		seen[v]++
	}
	s.distinct = len(seen)
	for _, n := range seen {
		if n > 1 {
			s.duplicates += n - 1
		}
	}
	for v := from; v <= to; v++ {
		if seen[int64(v)] == 0 {
			s.lost = append(s.lost, int64(v))
		}
	}
	for i := 1; i < len(firsts); i++ {
		if firsts[i] < firsts[i-1] {
			s.inversions++
		}
	}
	return s
}

func TestScoreOutage(t *testing.T) {
	// 1..6 committed. 4 is lost and 2 arrives twice (a replay). The duplicate
	// does not count as an inversion.
	s := scoreOutage([]int64{1, 2, 3, 2, 5, 6}, 1, 6)
	if s.delivered != 6 || s.distinct != 5 || s.duplicates != 1 {
		t.Errorf("delivered, distinct, duplicates = %d, %d, %d, want 6, 5, 1", s.delivered, s.distinct, s.duplicates)
	}
	if !reflect.DeepEqual(s.lost, []int64{4}) {
		t.Errorf("lost = %v, want [4]", s.lost)
	}
	if s.inversions != 0 {
		t.Errorf("inversions = %d, want 0: a duplicate of an earlier value is not a reordering", s.inversions)
	}

	// A first arrival out of commit order counts once per inverted adjacent pair.
	if s := scoreOutage([]int64{1, 3, 2, 4}, 1, 4); s.inversions != 1 || len(s.lost) != 0 {
		t.Errorf("inversions, lost = %d, %v, want 1, []", s.inversions, s.lost)
	}
}
