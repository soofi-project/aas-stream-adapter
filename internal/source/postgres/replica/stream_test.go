package replica

import (
	"math"
	"testing"

	"github.com/jackc/pglogrepl"
)

func TestCheckpointRoundTrip(t *testing.T) {
	cp := EncodeCheckpoint(pglogrepl.LSN(0x2_6395F9C8), 7)
	pos, err := decodeCheckpoint(cp)
	if err != nil || pos.lsn != 0x2_6395F9C8 || pos.seq != 7 {
		t.Fatalf("decode = %+v, %v", pos, err)
	}
	if p, err := decodeCheckpoint(nil); err != nil || p != first {
		t.Fatalf("nil checkpoint = %+v, %v; want the position before every row", p, err)
	}
	// A bare 8-byte commit LSN (scan position, pre-replica checkpoint) is
	// the position after that commit's last row.
	legacy := EncodeCheckpoint(0x10, 0)[:8]
	if p, err := decodeCheckpoint(legacy); err != nil || p.lsn != 0x10 || p.seq != math.MaxInt32 {
		t.Fatalf("legacy checkpoint = %+v, %v", p, err)
	}
	if _, err := decodeCheckpoint(make([]byte, 5)); err == nil {
		t.Fatal("a checkpoint of unknown length must be refused")
	}
}

// Confirms coalesce into one pending delete up to the highest position, so a
// burst of per-event confirms costs one DELETE, not one each.
func TestConfirmCoalesces(t *testing.T) {
	s := NewStreamSource(nil, nil, "submodel", nil, nil)
	s.ConfirmCheckpoint(EncodeCheckpoint(0x20, 1))
	s.ConfirmCheckpoint(EncodeCheckpoint(0x20, 3))
	s.ConfirmCheckpoint(EncodeCheckpoint(0x10, 9)) // behind: must not move it back
	if s.confirmed == nil || *s.confirmed != (position{lsn: 0x20, seq: 3}) {
		t.Fatalf("pending delete = %+v, want (0x20, 3)", s.confirmed)
	}
	if len(s.toDelete) != 1 {
		t.Fatalf("%d wake-ups queued, want 1", len(s.toDelete))
	}
}
