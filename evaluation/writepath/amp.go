package writepath

import (
	"context"
	"strings"
	"time"
)

// Amplification is the per-run DB-side amplification report that explains the
// primary latency numbers: how many extra bytes the database wrote on top of
// the application's own write, as a consequence of the change-capture mechanism
// the arm uses. It is populated by sampling the database once before and once
// after the sweep; the design calls these the "secondary metrics".
//
// Only the block matching the arm's backend is filled; the other stays nil and
// is omitted from the result JSON. WriteOps and SweepSec carry the denominators
// so the per-write amplification is reported directly rather than reconstructed
// by hand from the cell table.
type Amplification struct {
	Backend  string       `json:"backend"` // "mongodb" | "postgresql"`
	Arm      string       `json:"arm"`     // arm label the counters belong to
	WriteOps int          `json:"write_ops"`
	SweepSec float64      `json:"sweep_sec"`
	Mongo    *MongoAmp    `json:"mongo,omitempty"`
	Postgres *PostgresAmp `json:"postgres,omitempty"`
	Note     string       `json:"note,omitempty"`
}

// MongoAmp is the pre-image amplification for a MongoDB arm. count is always
// available (collStats on a missing ns reads as zero — the legitimate C0/C1
// state, where no adapter ran collMod); size is available only when the
// pre-image collection exists, so BytesPerWrite stays zero for arms that write
// none.
type MongoAmp struct {
	PreimageCountBefore int64 `json:"preimage_count_before"`
	PreimageCountAfter  int64 `json:"preimage_count_after"`
	PreimageCountDelta  int64 `json:"preimage_count_delta"`
	// SizeBytesDelta is the uncompressed BSON byte cost of the before-images
	// written during the sweep (collStats "size").
	SizeBytesBefore int64 `json:"size_bytes_before"`
	SizeBytesAfter  int64 `json:"size_bytes_after"`
	SizeBytesDelta  int64 `json:"size_bytes_delta"`
	// InsertsPerSec divides the warmup-inclusive insert count by the measured
	// phase's wall clock, because the warmup phase's duration is not recorded
	// per cell. It therefore overstates the rate and is indicative only —
	// BytesPerWrite is the figure to quote, its denominator does include the
	// warmup ops.
	InsertsPerSec float64 `json:"inserts_per_sec"`
	BytesPerWrite float64 `json:"bytes_per_write"`
	// SizeKnown reports whether collStats could be read at all. Observed true
	// on every arm of the six-arm run, including C0/C1/C2a: the pre-image
	// namespace exists and is simply empty there, so the counters read as a
	// genuine zero rather than as "unmeasured". It goes false only when
	// collStats itself fails, so a zero must still be read together with this
	// flag rather than assumed to mean "no pre-images written".
	SizeKnown        bool  `json:"size_known"`
	RetentionSeconds int64 `json:"retention_seconds"`
}

// PostgresAmp is the WAL amplification for a PostgreSQL arm. WALBytesDelta is
// the bytes of WAL generated over the sweep window (absolute LSN diff); the slot
// lag is a point-in-time gauge sampled before and after, present only when the
// adapter's logical slot exists (C2).
type PostgresAmp struct {
	WALBytesBefore   int64   `json:"wal_bytes_before"`
	WALBytesAfter    int64   `json:"wal_bytes_after"`
	WALBytesDelta    int64   `json:"wal_bytes_delta"`
	WALBytesPerWrite float64 `json:"wal_bytes_per_write"`
	// Slot fields are zero/empty when no logical slot exists (C0).
	SlotName           string `json:"slot_name,omitempty"`
	SlotPresent        bool   `json:"slot_present"`
	SlotLagBytesBefore int64  `json:"slot_lag_bytes_before,omitempty"`
	SlotLagBytesAfter  int64  `json:"slot_lag_bytes_after,omitempty"`
}

// amplificationProbe samples DB-side counters before and after the sweep and
// builds the Amplification report. The mongo and postgres implementations carry
// the before/after samples internally.
type amplificationProbe interface {
	Before(ctx context.Context) error
	After(ctx context.Context, writeOps int, sweep time.Duration) (*Amplification, error)
	Close(ctx context.Context) error
}

// newAmplificationProbe returns the backend-specific probe for the arm, or nil
// if the arm label carries no known backend prefix (no amplification collected).
func newAmplificationProbe(cfg Config) amplificationProbe {
	switch backendOf(cfg.ConfigLabel) {
	case "mongodb":
		if cfg.MongoDBURI == "" {
			return nil
		}
		return &mongoProbe{uri: cfg.MongoDBURI, retentionSec: cfg.PreImageRetentionSec, arm: cfg.ConfigLabel}
	case "postgresql":
		if cfg.PostgresDSN == "" {
			return nil
		}
		return &postgresProbe{dsn: cfg.PostgresDSN, arm: cfg.ConfigLabel}
	default:
		return nil
	}
}

// backendOf maps an arm label to its backend family. Arm labels are of the form
// "<backend>-<id>[-<qualifier>]" (e.g. mongo-c2b, mongo-c2b-smoke,
// postgres-c2); the prefix decides which probe runs.
func backendOf(armLabel string) string {
	switch {
	case strings.HasPrefix(armLabel, "mongo"):
		return "mongodb"
	case strings.HasPrefix(armLabel, "postgres"):
		return "postgresql"
	default:
		return ""
	}
}

// mongoReport is pure: it turns two pre-image samples into the MongoAmp block.
// It has no DB dependency, so the math is unit-testable.
func mongoReport(before, after mongoSample, writeOps int, sweep time.Duration, retentionSec int64) MongoAmp {
	r := MongoAmp{
		PreimageCountBefore: before.count,
		PreimageCountAfter:  after.count,
		PreimageCountDelta:  after.count - before.count,
		SizeBytesBefore:     before.sizeBytes,
		SizeBytesAfter:      after.sizeBytes,
		SizeBytesDelta:      after.sizeBytes - before.sizeBytes,
		SizeKnown:           before.sizeKnown && after.sizeKnown,
		RetentionSeconds:    retentionSec,
	}
	if sec := sweep.Seconds(); sec > 0 {
		r.InsertsPerSec = float64(r.PreimageCountDelta) / sec
	}
	if writeOps > 0 && r.SizeKnown {
		r.BytesPerWrite = float64(r.SizeBytesDelta) / float64(writeOps)
	}
	return r
}

// postgresReport is pure: it turns two WAL samples into the PostgresAmp block.
func postgresReport(before, after pgSample, writeOps int) PostgresAmp {
	r := PostgresAmp{
		WALBytesBefore:     before.walBytes,
		WALBytesAfter:      after.walBytes,
		WALBytesDelta:      after.walBytes - before.walBytes,
		SlotName:           after.slotName,
		SlotPresent:        after.slotPresent,
		SlotLagBytesBefore: before.slotLagBytes,
		SlotLagBytesAfter:  after.slotLagBytes,
	}
	if writeOps > 0 {
		r.WALBytesPerWrite = float64(r.WALBytesDelta) / float64(writeOps)
	}
	return r
}
