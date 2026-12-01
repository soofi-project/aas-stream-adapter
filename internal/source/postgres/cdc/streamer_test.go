package cdc

import (
	"context"
	"io"
	"log/slog"
	"strings"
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

// A WAL message the streamer cannot read must stop the stream instead of
// being skipped: a skipped Insert, Update or Delete would vanish from its
// commit, and the replica would apply the commit without it.
func TestHandleCopyDataStopsOnUnreadableMessage(t *testing.T) {
	header := make([]byte, 24) // XLogData: walStart, serverWALEnd, serverTime
	xlog := func(payload ...byte) []byte {
		return append(append([]byte{pglogrepl.XLogDataByteID}, header...), payload...)
	}
	cases := []struct {
		name string
		data []byte
	}{
		{"unknown message type", xlog('?', 0, 0, 0, 0)},
		{"truncated insert", xlog('I', 0, 0)},
		{"header only", xlog()},
		{"short header", []byte{pglogrepl.XLogDataByteID, 0, 0, 0}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			log := slog.New(slog.NewTextHandler(io.Discard, nil))
			s := &WalStreamer{processor: NewMessageProcessor(log), log: log}
			called := false
			err := s.handleCopyData(context.Background(), c.data, func(TxGroup) error {
				called = true
				return nil
			})
			if err == nil {
				t.Fatal("an unreadable WAL message was skipped; it must stop the stream")
			}
			if !strings.Contains(err.Error(), "cdc:") {
				t.Errorf("error = %v, want a cdc error", err)
			}
			if called {
				t.Error("the handler ran for an unreadable message")
			}
		})
	}
}

