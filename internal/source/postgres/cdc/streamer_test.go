package cdc

import (
	"testing"

	"github.com/jackc/pglogrepl"
)

// The standby flush LSN reported to Postgres must only ever be an LSN that has
// been explicitly confirmed as durably stored downstream. Before any
// confirmation it must be zero (nothing safe to release yet) — never the
// in-flight transaction's BeginLSN, which was the data-loss bug.
func TestFlushLSNStartsAtZero(t *testing.T) {
	s := &WalStreamer{}
	if got := s.flushLSN(); got != 0 {
		t.Errorf("flushLSN() = %s, want 0 before any confirmation", got)
	}
}

func TestConfirmLSNAdvancesFlushLSN(t *testing.T) {
	s := &WalStreamer{}
	s.ConfirmLSN(pglogrepl.LSN(100))
	if got := s.flushLSN(); got != pglogrepl.LSN(100) {
		t.Errorf("flushLSN() = %s, want 100 after ConfirmLSN(100)", got)
	}
}

// A reused publication from an older adapter version can cover fewer tables;
// the table-set comparison decides whether ALTER PUBLICATION ... SET TABLE
// must run. It must be order-insensitive and catch both missing and extra
// tables.
func TestSameTableSet(t *testing.T) {
	cases := []struct {
		name string
		a, b []string
		want bool
	}{
		{"identical", []string{"x", "y"}, []string{"x", "y"}, true},
		{"reordered", []string{"y", "x"}, []string{"x", "y"}, true},
		{"missing in a", []string{"x"}, []string{"x", "y"}, false},
		{"extra in a", []string{"x", "y", "z"}, []string{"x", "y"}, false},
		{"disjoint", []string{"x"}, []string{"y"}, false},
		{"both empty", nil, nil, true},
		{"one empty", []string{"x"}, nil, false},
	}
	for _, c := range cases {
		if got := sameTableSet(c.a, c.b); got != c.want {
			t.Errorf("%s: sameTableSet(%v, %v) = %v, want %v", c.name, c.a, c.b, got, c.want)
		}
	}
}

// Confirmations must be monotonic: a lower LSN can never move the flush
// position backwards (that would re-release already-retained WAL or, worse,
// under-report and stall).
func TestConfirmLSNIsMonotonic(t *testing.T) {
	s := &WalStreamer{}
	s.ConfirmLSN(pglogrepl.LSN(200))
	s.ConfirmLSN(pglogrepl.LSN(50))
	if got := s.flushLSN(); got != pglogrepl.LSN(200) {
		t.Errorf("flushLSN() = %s, want 200 (monotonic, lower confirm ignored)", got)
	}
	s.ConfirmLSN(pglogrepl.LSN(300))
	if got := s.flushLSN(); got != pglogrepl.LSN(300) {
		t.Errorf("flushLSN() = %s, want 300 after higher confirm", got)
	}
}
