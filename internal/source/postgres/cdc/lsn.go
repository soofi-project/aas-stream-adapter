package cdc

import (
	"encoding/binary"
	"fmt"
	"strconv"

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

// CompareCommitID orders two commit IDs produced by CommitIDFromLSN,
// returning a negative number if a is earlier than b, zero if equal, and a
// positive number if a is later than b.
//
// The commit ID format (unpadded uppercase hex) is not lexically sortable,
// so callers that need to order commits (e.g. a watermark barrier) must use
// this instead of comparing the strings directly. A malformed ID (one that
// doesn't parse as hex) compares as always-earlier than a well-formed one,
// so a watermark wait against it degrades to its timeout instead of
// panicking; two malformed IDs compare equal.
func CompareCommitID(a, b string) int {
	aVal, aOK := parseCommitID(a)
	bVal, bOK := parseCommitID(b)
	if !aOK && !bOK {
		return 0
	}
	if !aOK {
		return -1
	}
	if !bOK {
		return 1
	}
	if aVal != bVal {
		if aVal < bVal {
			return -1
		}
		return 1
	}
	return 0
}

func parseCommitID(id string) (uint64, bool) {
	v, err := strconv.ParseUint(id, 16, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}
