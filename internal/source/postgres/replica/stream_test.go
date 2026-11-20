package replica

import (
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
	// An 8-byte LSN checkpoint from the pre-replica adapter is refused, not
	// misread as a position.
	if _, err := decodeCheckpoint(make([]byte, 8)); err == nil {
		t.Fatal("a legacy LSN checkpoint must be refused")
	}
}
