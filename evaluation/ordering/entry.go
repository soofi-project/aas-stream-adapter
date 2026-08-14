package ordering

import "time"

// TruthEntry is one commit the ground truth recorded: the probe value that
// commit wrote, when the harness saw it, and what the database said the commit
// time was.
//
// Two timestamps because they are not interchangeable, and picking one silently
// would hide which. At is taken with time.Now() in this process, on the host
// clock, at the moment the log record was decoded — the same clock the broker
// recorders stamp their arrivals with, so the difference between the two is
// skew-free by construction and is what the latency figures are built from.
// DBTime is the database's own instant for that commit (the oplog wall time on
// MongoDB, the pgoutput transaction commit time on PostgreSQL); it comes off a
// foreign clock and must never be subtracted from a broker-side timestamp.
//
// DBTime is carried anyway because it bounds the error in At. At lags the true
// commit by the ground-truth reader's own delay, so every latency derived from
// it under-reports. At − DBTime is that delay plus the clock offset between host
// and database, and reporting it beside the figures is what keeps the
// under-report visible rather than assumed away.
type TruthEntry struct {
	// Value is the probe value the commit wrote.
	Value int64
	// At is host-clock receipt in this process.
	At time.Time
	// DBTime is the database's own commit instant. Zero when the log record
	// carried none.
	DBTime time.Time
	// CommitID is the change's unique identifier in the database log, when the
	// backend has one (MongoDB's oplog clusterTime). It makes the span join
	// exact where the clock resolution would merge two commits in one instant
	// (MongoDB wall time is millisecond-grained; concurrent writers land in
	// one millisecond routinely). Empty on backends without one (PostgreSQL),
	// which the join falls back to DBTime for.
	CommitID string
	// Path is the idShort path the probe element carried *at this commit*.
	//
	// It is a separate fact from the path the element carries now, and keeping
	// the two apart is the entire reason the field exists. A workload that
	// renames the element mid-run gives every commit before the rename one path
	// and every commit after it another; a source that resolves an element's
	// address by asking the database at pickup time answers with the path of
	// the moment it asked, which for any backlogged commit is the wrong one.
	// Without the path recorded per commit that mistake is invisible — the
	// value is right, and the value was all the harness used to compare.
	//
	// Read out of the log like Value is, never queried back: a re-read would
	// reintroduce exactly the as-of-now error being measured.
	Path string
}

// RecordedMessage is one broker message with the instant it arrived.
//
// At is taken on the host, in this process, for the same reason as
// TruthEntry.At: both readers run here, so their timestamps share one clock and
// their difference needs no reconciliation. The broker's own timestamp is not
// used — Kafka's message time is the producer's or the broker's, MQTT carries
// none at all, and neither is comparable with a MongoDB oplog time.
type RecordedMessage struct {
	Data []byte
	At   time.Time
}

// TruthReader is the ground truth as the run consumes it. Two implementations,
// one per backend (Truth on MongoDB, PostgresTruth on PostgreSQL); the run is
// written against this so the sweep, the sanity gate and the latency join do
// not have to know which database is underneath.
type TruthReader interface {
	// Entries returns the commit sequence recorded so far, in log order.
	Entries() []TruthEntry
	// Err reports the first reader failure. A run whose yardstick failed has no
	// yardstick and must not be scored.
	Err() error
}

// truthValues projects entries onto the bare commit sequence the ordering
// analysis works in.
func truthValues(entries []TruthEntry) []int64 {
	out := make([]int64, len(entries))
	for i, e := range entries {
		out[i] = e.Value
	}
	return out
}

// messageData projects recorded messages onto the raw bodies the extractors
// work in.
func messageData(messages []RecordedMessage) [][]byte {
	out := make([][]byte, len(messages))
	for i, m := range messages {
		out[i] = m.Data
	}
	return out
}
