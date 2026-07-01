package cdc

import (
	"testing"

	"github.com/jackc/pglogrepl"
)

func TestLSNRoundtrip(t *testing.T) {
	original := pglogrepl.LSN(0x1234567890ABCDEF)
	cp := LSNToCheckpoint(original)
	got := LSNFromCheckpoint(cp)
	if got != original {
		t.Errorf("LSN roundtrip: got %x, want %x", got, original)
	}
}

func TestLSNFromEmptyCheckpoint(t *testing.T) {
	if got := LSNFromCheckpoint(nil); got != 0 {
		t.Errorf("expected 0 for nil, got %x", got)
	}
	if got := LSNFromCheckpoint([]byte{}); got != 0 {
		t.Errorf("expected 0 for empty, got %x", got)
	}
	if got := LSNFromCheckpoint([]byte{0, 1, 2}); got != 0 {
		t.Errorf("expected 0 for short, got %x", got)
	}
}

func TestLSNToCheckpointLength(t *testing.T) {
	cp := LSNToCheckpoint(42)
	if len(cp) != 8 {
		t.Errorf("expected 8 bytes, got %d", len(cp))
	}
}
