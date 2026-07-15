package writepath

import (
	"testing"
	"time"
)

func ms(n int) time.Duration { return time.Duration(n) * time.Millisecond }

func TestPercentiles_HundredValues(t *testing.T) {
	// 1..100 ms shuffled — nearest-rank percentiles are exact here.
	lat := make([]time.Duration, 0, 100)
	for i := 100; i >= 1; i-- {
		lat = append(lat, ms(i))
	}
	p50, p95, p99 := Percentiles(lat)
	if p50 != ms(50) {
		t.Errorf("p50 = %v, want %v", p50, ms(50))
	}
	if p95 != ms(95) {
		t.Errorf("p95 = %v, want %v", p95, ms(95))
	}
	if p99 != ms(99) {
		t.Errorf("p99 = %v, want %v", p99, ms(99))
	}
}

func TestPercentiles_SingleValue(t *testing.T) {
	p50, p95, p99 := Percentiles([]time.Duration{ms(7)})
	if p50 != ms(7) || p95 != ms(7) || p99 != ms(7) {
		t.Errorf("percentiles = %v/%v/%v, want all %v", p50, p95, p99, ms(7))
	}
}

func TestPercentiles_TwoValues(t *testing.T) {
	// nearest-rank: p50 of {10,20} is the 1st value, p95/p99 the 2nd.
	p50, p95, p99 := Percentiles([]time.Duration{ms(20), ms(10)})
	if p50 != ms(10) {
		t.Errorf("p50 = %v, want %v", p50, ms(10))
	}
	if p95 != ms(20) || p99 != ms(20) {
		t.Errorf("p95/p99 = %v/%v, want both %v", p95, p99, ms(20))
	}
}

func TestPercentiles_Empty(t *testing.T) {
	p50, p95, p99 := Percentiles(nil)
	if p50 != 0 || p95 != 0 || p99 != 0 {
		t.Errorf("percentiles of empty input = %v/%v/%v, want all 0", p50, p95, p99)
	}
}

func TestPercentiles_DoesNotMutateInput(t *testing.T) {
	lat := []time.Duration{ms(3), ms(1), ms(2)}
	Percentiles(lat)
	if lat[0] != ms(3) || lat[1] != ms(1) || lat[2] != ms(2) {
		t.Errorf("input mutated: %v", lat)
	}
}
