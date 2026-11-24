package replica

import (
	"math"
	"testing"

	"github.com/jackc/pglogrepl"
)

func TestCheckpointRoundTrip(t *testing.T) {
	cp := EncodeCheckpoint(pglogrepl.LSN(0x2_6395F9C8), 7, 0)
	pos, err := decodeCheckpoint(cp)
	if err != nil || pos.lsn != 0x2_6395F9C8 || pos.seq != 7 {
		t.Fatalf("decode = %+v, %v", pos, err)
	}
	if p, err := decodeCheckpoint(nil); err != nil || p != first {
		t.Fatalf("nil checkpoint = %+v, %v; want the position before every row", p, err)
	}
	// A bare 8-byte commit LSN (scan position, pre-replica checkpoint) is
	// the position after that commit's last row.
	legacy := EncodeCheckpoint(0x10, 0, 0)[:8]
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
	s.ConfirmCheckpoint(EncodeCheckpoint(0x20, 1, 0))
	s.ConfirmCheckpoint(EncodeCheckpoint(0x20, 3, 0))
	s.ConfirmCheckpoint(EncodeCheckpoint(0x10, 9, 0)) // behind: must not move it back
	if s.confirmed == nil || *s.confirmed != (position{lsn: 0x20, seq: 3}) {
		t.Fatalf("pending delete = %+v, want (0x20, 3)", s.confirmed)
	}
	if len(s.toDelete) != 1 {
		t.Fatalf("%d wake-ups queued, want 1", len(s.toDelete))
	}
}

// A checkpoint carries the seed generation of the replica it was drained
// from, so one stored before a re-seed is recognised as such.
func TestCheckpointGeneration(t *testing.T) {
	cp := EncodeCheckpoint(0x30, 2, 0x2_0000_0028)
	if len(cp) != 20 {
		t.Fatalf("checkpoint of %d bytes, want 20", len(cp))
	}
	pos, err := decodeCheckpoint(cp)
	if err != nil || pos != (position{lsn: 0x30, seq: 2}) {
		t.Fatalf("decode = %+v, %v", pos, err)
	}
	if g, ok := checkpointGeneration(cp); !ok || g != 0x2_0000_0028 {
		t.Fatalf("generation = %s, %v", g, ok)
	}
	if _, ok := checkpointGeneration(EncodeCheckpoint(0x30, 2, 0)); ok {
		t.Fatal("a checkpoint without generation reported one")
	}
}
