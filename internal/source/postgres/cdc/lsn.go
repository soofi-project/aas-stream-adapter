package cdc

import (
	"encoding/binary"
	"github.com/jackc/pglogrepl"
)

func LSNFromCheckpoint(cp []byte) pglogrepl.LSN {
	if len(cp) < 8 {
		return 0
	}
	return pglogrepl.LSN(binary.BigEndian.Uint64(cp))
}

func LSNToCheckpoint(lsn pglogrepl.LSN) []byte {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, uint64(lsn))
	return buf
}
