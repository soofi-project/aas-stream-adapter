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
