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

func TestCommitIDFromLSN(t *testing.T) {
	cases := []struct {
		name string
		lsn  pglogrepl.LSN
		want string
	}{
		{name: "zero", lsn: 0, want: "0"},
		{name: "small", lsn: 1, want: "1"},
		{name: "typical", lsn: 0x16B374D848, want: "16B374D848"},
		{name: "full width", lsn: 0x1234567890ABCDEF, want: "1234567890ABCDEF"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := CommitIDFromLSN(c.lsn); got != c.want {
				t.Errorf("CommitIDFromLSN(%x) = %q, want %q", uint64(c.lsn), got, c.want)
			}
		})
	}
}
