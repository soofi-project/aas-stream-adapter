package cdc

import (
	"encoding/binary"
	"fmt"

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

// CommitIDFromLSN returns the commit correlation identifier for a transaction,
// the canonical uppercase hex form of its commit LSN. It is derived from the
// log position rather than generated at publication time, so re-processing the
// same WAL record yields the same identifier (stable across a replay).
//
// The form is compact uppercase hex without the standard "XX/YYYYYYYY" segment
// separator — it identifies a commit, it does not aim to be parseable back into
// a WAL position. Consumers that need the LSN again should carry it separately.
func CommitIDFromLSN(lsn pglogrepl.LSN) string {
	return fmt.Sprintf("%X", uint64(lsn))
}
