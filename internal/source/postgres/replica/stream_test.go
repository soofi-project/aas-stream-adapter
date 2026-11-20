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
