package writepath

import (
	"strings"
	"testing"
)

func TestMongoReport_C2b_ComputesRates(t *testing.T) {
	before := mongoSample{count: 10, sizeBytes: 1000, sizeKnown: true}
	after := mongoSample{count: 30, sizeBytes: 5000, sizeKnown: true}
	r := mongoReport(before, after, 200, ms(2000), 3600)

	if r.PreimageCountDelta != 20 {
		t.Errorf("PreimageCountDelta = %d, want 20", r.PreimageCountDelta)
	}
	if r.SizeBytesDelta != 4000 {
		t.Errorf("SizeBytesDelta = %d, want 4000", r.SizeBytesDelta)
	}
	if !r.SizeKnown {
		t.Error("SizeKnown = false, want true (both samples measurable)")
	}
	if want := 10.0; r.InsertsPerSec != want {
		t.Errorf("InsertsPerSec = %v, want %v", r.InsertsPerSec, want)
	}
	if want := 20.0; r.BytesPerWrite != want {
		t.Errorf("BytesPerWrite = %v, want %v", r.BytesPerWrite, want)
	}
	if r.RetentionSeconds != 3600 {
		t.Errorf("RetentionSeconds = %d, want 3600", r.RetentionSeconds)
	}
}

func TestMongoReport_C0C1_MissingCollectionStaysZero(t *testing.T) {
	// Neither sample saw the pre-image collection: structurally zero, not an error.
	r := mongoReport(mongoSample{}, mongoSample{}, 200, ms(2000), 0)

	if r.SizeKnown {
		t.Error("SizeKnown = true, want false when collection never existed")
	}
	if r.BytesPerWrite != 0 {
		t.Errorf("BytesPerWrite = %v, want 0 when size unknown", r.BytesPerWrite)
	}
	if r.InsertsPerSec != 0 {
		t.Errorf("InsertsPerSec = %v, want 0 when count delta is 0", r.InsertsPerSec)
	}
}

func TestMongoReport_ZeroWriteOpsAvoidsDivision(t *testing.T) {
	before := mongoSample{count: 5, sizeBytes: 500, sizeKnown: true}
	after := mongoSample{count: 5, sizeBytes: 500, sizeKnown: true}
	r := mongoReport(before, after, 0, ms(1000), 0)

	if r.BytesPerWrite != 0 {
		t.Errorf("BytesPerWrite = %v, want 0 when writeOps is 0", r.BytesPerWrite)
	}
}

func TestMongoReport_ZeroSweepAvoidsDivision(t *testing.T) {
	before := mongoSample{count: 5, sizeBytes: 500, sizeKnown: true}
	after := mongoSample{count: 10, sizeBytes: 900, sizeKnown: true}
	r := mongoReport(before, after, 100, 0, 0)

	if r.InsertsPerSec != 0 {
		t.Errorf("InsertsPerSec = %v, want 0 when sweep duration is 0", r.InsertsPerSec)
	}
}

func TestPostgresReport_C2_ComputesRateAndSlotLag(t *testing.T) {
	before := pgSample{walBytes: 1000, slotName: "aas_slot", slotPresent: true, slotLagBytes: 200}
	after := pgSample{walBytes: 3000, slotName: "aas_slot", slotPresent: true, slotLagBytes: 50}
	r := postgresReport(before, after, 100)

	if r.WALBytesDelta != 2000 {
		t.Errorf("WALBytesDelta = %d, want 2000", r.WALBytesDelta)
	}
	if want := 20.0; r.WALBytesPerWrite != want {
		t.Errorf("WALBytesPerWrite = %v, want %v", r.WALBytesPerWrite, want)
	}
	if !r.SlotPresent {
		t.Error("SlotPresent = false, want true")
	}
	if r.SlotLagBytesBefore != 200 || r.SlotLagBytesAfter != 50 {
		t.Errorf("slot lag = %d/%d, want 200/50", r.SlotLagBytesBefore, r.SlotLagBytesAfter)
	}
}

func TestPostgresReport_C0_NoSlotStaysZero(t *testing.T) {
	before := pgSample{walBytes: 1000}
	after := pgSample{walBytes: 1500}
	r := postgresReport(before, after, 100)

	if r.SlotPresent {
		t.Error("SlotPresent = true, want false when no logical slot exists")
	}
	if r.SlotName != "" {
		t.Errorf("SlotName = %q, want empty", r.SlotName)
	}
}

func TestPostgresReport_ZeroWriteOpsAvoidsDivision(t *testing.T) {
	before := pgSample{walBytes: 1000}
	after := pgSample{walBytes: 1500}
	r := postgresReport(before, after, 0)

	if r.WALBytesPerWrite != 0 {
		t.Errorf("WALBytesPerWrite = %v, want 0 when writeOps is 0", r.WALBytesPerWrite)
	}
}

func TestRedactDSN_URLStyleHidesPassword(t *testing.T) {
	got := redactDSN("postgres://user:s3cr3t@localhost:5432/aas")
	if strings.Contains(got, "s3cr3t") {
		t.Errorf("redactDSN(%q) = %q, still contains the password", "postgres://user:...@...", got)
	}
	if !strings.Contains(got, "localhost:5432") || !strings.Contains(got, "/aas") {
		t.Errorf("redactDSN(...) = %q, want host and path preserved", got)
	}
}

func TestRedactDSN_MongoURIHidesPassword(t *testing.T) {
	got := redactDSN("mongodb://user:s3cr3t@localhost:27017")
	if strings.Contains(got, "s3cr3t") {
		t.Errorf("redactDSN(mongo uri) = %q, still contains the password", got)
	}
	if !strings.Contains(got, "localhost:27017") {
		t.Errorf("redactDSN(mongo uri) = %q, want host preserved", got)
	}
}

func TestRedactDSN_KeywordStyleHidesPassword(t *testing.T) {
	got := redactDSN("host=localhost port=5432 user=aas password=s3cr3t dbname=aas")
	if strings.Contains(got, "s3cr3t") {
		t.Errorf("redactDSN(keyword dsn) = %q, still contains the password", got)
	}
	if !strings.Contains(got, "host=localhost") || !strings.Contains(got, "dbname=aas") {
		t.Errorf("redactDSN(keyword dsn) = %q, want other fields preserved", got)
	}
}

// TestNewAmplificationProbeHonoursEmptyConnectionString pins the documented
// contract on Config.MongoDBURI / Config.PostgresDSN ("Empty = no
// amplification collected"). The probe used to be built regardless, so an arm
// run without a DSN did not skip the probe — it connected with an empty
// connection string, fell back to libpq's defaults and failed the whole sweep
// with "password authentication failed for user <local OS user>".
func TestNewAmplificationProbeHonoursEmptyConnectionString(t *testing.T) {
	for name, cfg := range map[string]Config{
		"mongo arm, no URI":    {ConfigLabel: "mongo-c0"},
		"postgres arm, no DSN": {ConfigLabel: "postgres-c0"},
	} {
		if got := newAmplificationProbe(cfg); got != nil {
			t.Errorf("%s: probe = %T, want nil", name, got)
		}
	}
}

func TestNewAmplificationProbeBuiltWhenConnectionStringGiven(t *testing.T) {
	if got := newAmplificationProbe(Config{ConfigLabel: "mongo-c0", MongoDBURI: "mongodb://x"}); got == nil {
		t.Error("mongo probe not built although a URI was given")
	}
	if got := newAmplificationProbe(Config{ConfigLabel: "postgres-c0", PostgresDSN: "postgres://x"}); got == nil {
		t.Error("postgres probe not built although a DSN was given")
	}
	if got := newAmplificationProbe(Config{ConfigLabel: "unknown-arm", MongoDBURI: "mongodb://x"}); got != nil {
		t.Errorf("probe = %T for an unrecognised backend, want nil", got)
	}
}
