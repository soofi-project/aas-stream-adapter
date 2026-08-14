package ordering

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"
)

// base is an arbitrary fixed instant. The tests only ever look at differences,
// so its absolute value carries no meaning — a fixed one just keeps failures
// readable.
var base = time.Date(2026, 8, 13, 12, 0, 0, 0, time.UTC)

// idtaEvent renders the adapter's payload shape carrying one probe value, which
// is what the join has to read a value out of.
func idtaEvent(elementPath string, value int64) []byte {
	return []byte(fmt.Sprintf(
		`{"payload":{"idShort":%q,"modelType":"Property","value":"%d"}}`, elementPath, value))
}

func truthAt(value int64, offset time.Duration) TruthEntry {
	return TruthEntry{Value: value, At: base.Add(offset)}
}

func msgAt(elementPath string, value int64, offset time.Duration) RecordedMessage {
	return RecordedMessage{Data: idtaEvent(elementPath, value), At: base.Add(offset)}
}

// TestMeasureLatencyJoinsByValue is the core property: the delta reported for a
// value is that value's own, whatever order the events arrived in. Joining by
// position would pair the second commit with the second arrival and report two
// deltas that belong to neither.
func TestMeasureLatencyJoinsByValue(t *testing.T) {
	const path = "OrderingProbe"
	truth := []TruthEntry{
		truthAt(1, 0),
		truthAt(2, 10*time.Millisecond),
	}
	// Reordered on the broker: value 2 arrives first.
	messages := []RecordedMessage{
		msgAt(path, 2, 30*time.Millisecond),
		msgAt(path, 1, 40*time.Millisecond),
	}

	lat, _, err := MeasureLatency(truth, SchemaIDTA, path, messages)
	if err != nil {
		t.Fatalf("MeasureLatency: %v", err)
	}
	if lat.Samples != 2 {
		t.Fatalf("samples = %d, want 2", lat.Samples)
	}
	// Value 1: 40-0 = 40ms. Value 2: 30-10 = 20ms. Positional pairing would
	// have produced 30ms and 30ms instead — a median that is right by accident
	// and a spread that is wrong.
	if lat.Min != 20*time.Millisecond {
		t.Errorf("min = %v, want 20ms", lat.Min)
	}
	if lat.Max != 40*time.Millisecond {
		t.Errorf("max = %v, want 40ms", lat.Max)
	}
	if lat.Unmatched != 0 || lat.Duplicates != 0 || lat.Foreign != 0 {
		t.Errorf("unmatched=%d duplicates=%d foreign=%d, want all zero",
			lat.Unmatched, lat.Duplicates, lat.Foreign)
	}
}

// TestMeasureLatencyDropsRatherThanMispairs covers the three ways the two
// sequences can fail to correspond. Each must be counted and excluded; a join
// that instead reached for the nearest neighbour would turn a lost event into a
// plausible-looking sample.
func TestMeasureLatencyDropsRatherThanMispairs(t *testing.T) {
	const path = "OrderingProbe"
	truth := []TruthEntry{
		truthAt(1, 0),
		truthAt(2, 10*time.Millisecond), // lost: no event carries it
		truthAt(3, 20*time.Millisecond),
	}
	messages := []RecordedMessage{
		msgAt(path, 1, 100*time.Millisecond),
		msgAt(path, 3, 120*time.Millisecond),
		msgAt(path, 3, 130*time.Millisecond),  // duplicate
		msgAt(path, 99, 140*time.Millisecond), // foreign: never committed here
	}

	lat, _, err := MeasureLatency(truth, SchemaIDTA, path, messages)
	if err != nil {
		t.Fatalf("MeasureLatency: %v", err)
	}
	if lat.Samples != 2 {
		t.Errorf("samples = %d, want 2 (the lost value yields none)", lat.Samples)
	}
	if lat.Unmatched != 1 {
		t.Errorf("unmatched = %d, want 1", lat.Unmatched)
	}
	if lat.Duplicates != 1 {
		t.Errorf("duplicates = %d, want 1", lat.Duplicates)
	}
	if lat.Foreign != 1 {
		t.Errorf("foreign = %d, want 1", lat.Foreign)
	}
	// The first arrival fixes the sample for value 3: 120-20 = 100ms. Had the
	// duplicate at 130ms been taken instead, the arm would be charged 110ms for
	// a delivery it made at 120.
	if lat.Max != 100*time.Millisecond {
		t.Errorf("max = %v, want 100ms — the first arrival must fix the sample", lat.Max)
	}
}

// TestMeasureLatencyKeepsNegativeSamples pins the in-request case. BaSyx
// publishes inside the request, so its event can reach the broker before the
// commit is readable from the log; clamping that at zero would erase the
// comparison's whole point.
func TestMeasureLatencyKeepsNegativeSamples(t *testing.T) {
	const path = "OrderingProbe"
	truth := []TruthEntry{truthAt(1, 50*time.Millisecond)}
	messages := []RecordedMessage{msgAt(path, 1, 30*time.Millisecond)}

	lat, _, err := MeasureLatency(truth, SchemaIDTA, path, messages)
	if err != nil {
		t.Fatalf("MeasureLatency: %v", err)
	}
	if lat.Negative != 1 {
		t.Errorf("negative = %d, want 1", lat.Negative)
	}
	if lat.P50 != -20*time.Millisecond {
		t.Errorf("p50 = %v, want -20ms", lat.P50)
	}
}

// TestMeasureLatencySkipsEventsAboutOtherElements separates "not about the
// probe" from "about the probe and wrong". A seeding event on another element
// is neither a sample nor a leak, and counting it as foreign would make a clean
// run look like a leaking one.
func TestMeasureLatencySkipsEventsAboutOtherElements(t *testing.T) {
	const path = "OrderingProbe"
	truth := []TruthEntry{truthAt(1, 0)}
	messages := []RecordedMessage{
		{Data: idtaEvent("SomethingElse", 7), At: base.Add(10 * time.Millisecond)},
		msgAt(path, 1, 20*time.Millisecond),
	}

	lat, _, err := MeasureLatency(truth, SchemaIDTA, path, messages)
	if err != nil {
		t.Fatalf("MeasureLatency: %v", err)
	}
	if lat.Samples != 1 {
		t.Errorf("samples = %d, want 1", lat.Samples)
	}
	if lat.Foreign != 0 {
		t.Errorf("foreign = %d, want 0 — an event about another element is a skip, not a leak", lat.Foreign)
	}
}

// TestMeasureLatencyRejectsUnreadableEvents: a body the schema cannot parse
// points at a misconfigured arm. Dropping it would report a distribution over
// whatever happened to decode.
func TestMeasureLatencyRejectsUnreadableEvents(t *testing.T) {
	const path = "OrderingProbe"
	truth := []TruthEntry{truthAt(1, 0)}
	messages := []RecordedMessage{{Data: []byte("not json"), At: base}}

	if _, _, err := MeasureLatency(truth, SchemaIDTA, path, messages); err == nil {
		t.Fatal("MeasureLatency accepted an unparseable event; want an error")
	}
}

// TestMeasureReaderLag checks the bound on the under-report: the gap between
// host receipt and the database's own commit instant, over commits that carry
// one. Commits without a database instant must not enter the sample as
// zero-lag — that would report a tighter bound than the data supports.
func TestMeasureReaderLag(t *testing.T) {
	truth := []TruthEntry{
		{Value: 1, At: base.Add(5 * time.Millisecond), DBTime: base},
		{Value: 2, At: base.Add(20 * time.Millisecond)}, // no DB instant
	}

	lag := MeasureReaderLag(truth)
	if lag.Samples != 1 {
		t.Fatalf("samples = %d, want 1 — a commit without a database instant is not zero-lag", lag.Samples)
	}
	if lag.P50 != 5*time.Millisecond {
		t.Errorf("p50 = %v, want 5ms", lag.P50)
	}
}

// TestReaderLagRoundTripsThroughJSON: same contract as Latency's — the file
// carries milliseconds, the report reads durations.
func TestReaderLagRoundTripsThroughJSON(t *testing.T) {
	in := ReaderLag{Samples: 2, P50: 3 * time.Millisecond, P95: 9 * time.Millisecond}
	data, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var out ReaderLag
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if out.P50 != in.P50 || out.P95 != in.P95 {
		t.Errorf("round trip gave p50=%v p95=%v, want %v/%v", out.P50, out.P95, in.P50, in.P95)
	}
}

// TestLatencyRoundTripsThroughJSON: the result files carry milliseconds, and
// the report reads durations. A round trip that lost them would render zeros
// with no error anywhere.
func TestLatencyRoundTripsThroughJSON(t *testing.T) {
	in := Latency{
		Samples: 3,
		P50:     12 * time.Millisecond,
		P95:     34 * time.Millisecond,
		P99:     56 * time.Millisecond,
		Min:     -2 * time.Millisecond,
		Max:     78 * time.Millisecond,
	}
	data, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var out Latency
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	for _, c := range []struct {
		name      string
		got, want time.Duration
	}{
		{"p50", out.P50, in.P50},
		{"p95", out.P95, in.P95},
		{"p99", out.P99, in.P99},
		{"min", out.Min, in.Min},
		{"max", out.Max, in.Max},
	} {
		if c.got != c.want {
			t.Errorf("%s = %v, want %v", c.name, c.got, c.want)
		}
	}
}
