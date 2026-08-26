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

func TestCompareCommitID(t *testing.T) {
	cases := []struct {
		name string
		a, b string
		want int
	}{
		{name: "equal", a: "16B374D848", b: "16B374D848", want: 0},
		{name: "increasing", a: "16B374D848", b: "16B374D849", want: -1},
		{name: "decreasing", a: "16B374D849", b: "16B374D848", want: 1},
		{
			// The precise case CompareCommitID exists for: unpadded hex
			// string comparison would put "9" ("9") before "A" is fine, but
			// "F" before "10" is not — "F" < "10" numerically but ">" lexically.
			name: "not lexically sortable", a: "F", b: "10", want: -1,
		},
		{name: "malformed a compares before well-formed b", a: "not-hex", b: "10", want: -1},
		{name: "well-formed a compares after malformed b", a: "10", b: "not-hex", want: 1},
		{name: "both malformed compare equal", a: "not-hex", b: "also-not-hex", want: 0},
		{name: "empty a compares before well-formed b", a: "", b: "10", want: -1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := CompareCommitID(c.a, c.b)
			if lsnSign(got) != lsnSign(c.want) {
				t.Errorf("CompareCommitID(%q, %q) = %d, want sign %d", c.a, c.b, got, c.want)
			}
		})
	}
}

func lsnSign(n int) int {
	switch {
	case n < 0:
		return -1
	case n > 0:
		return 1
	default:
		return 0
	}
}
