package ordering

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// adapterRecordsEvent builds an event that carries a container's state: an
// Updated on the top-level Records collection with every record so far, the
// shape of testdata/pcn/adapter-*.json. With element-granular events the adapter
// sends the created record instead (see elementGranularRecord); this shape pins
// that snapshot attribution still scores a whole-collection event correctly.
func adapterRecordsEvent(submodel string, values ...int64) []byte {
	records := make([]string, len(values))
	for i, v := range values {
		records[i] = fmt.Sprintf(`{"idShort": "R%d", "modelType": "SubmodelElementCollection", "value": [
		  {"idShort": "ManufacturerChangeID", "modelType": "Property", "value": "%d", "valueType": "xs:string"}]}`, v, v)
	}
	return []byte(fmt.Sprintf(`{"changeType": "https://www.AAS.io/Event/update",
	  "observableReference": {"type": "ModelReference", "keys": [
	    {"type": "Submodel", "value": %q}, {"type": "SubmodelElementCollection", "value": "Records"}]},
	  "payload": {"idShort": "Records", "modelType": "SubmodelElementCollection", "value": [%s]}}`,
		submodel, strings.Join(records, ",")))
}

// outboxPCN and outboxUpdated build BaSyx Go outbox CloudEvents, the shape of
// testdata/pcn/outbox-*.json.
func outboxPCN(submodel string, value string) []byte {
	return []byte(fmt.Sprintf(`{"specversion": "1.0", "type": %q, "subject": %q,
	  "data": {"record": {"ManufacturerChangeID": %q}, "submodelId": %q}}`, CloudEventTypePCN, submodel, value, submodel))
}

func outboxUpdated(submodel string) []byte {
	return []byte(fmt.Sprintf(`{"specversion": "1.0", "type": %q, "subject": %q,
	  "data": {"submodelId": %q, "globalAssetIds": []}}`, CloudEventTypeSubmodelUpdated, submodel, submodel))
}

var t0 = time.Date(2026, 12, 6, 17, 51, 35, 0, time.UTC)

func at(ms int) time.Time { return t0.Add(time.Duration(ms) * time.Millisecond) }

func msgs(bodies ...[]byte) []RecordedMessage {
	out := make([]RecordedMessage, len(bodies))
	for i, b := range bodies {
		out[i] = RecordedMessage{Data: b, At: at(10 * (i + 1))}
	}
	return out
}

func recordTruth(submodel string, values ...int64) []TruthEntry {
	out := make([]TruthEntry, len(values))
	for i, v := range values {
		out[i] = TruthEntry{Value: v, At: at(i), Path: fmt.Sprintf("Records.R%d.ManufacturerChangeID", v)}
	}
	return out
}

func mustAttributor(t *testing.T, schema Schema, mode AttributionMode, submodels ...string) *Attributor {
	t.Helper()
	a, err := NewAttributor(schema, PCNElementPath, mode, submodels)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func deliveredValues(ds []Delivery) []int64 {
	out := make([]int64, len(ds))
	for i, d := range ds {
		out[i] = d.Value
	}
	return out
}

func equalValues(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestAttributionModeFor(t *testing.T) {
	cases := []struct {
		arm      Arm
		workload WorkloadKind
		want     AttributionMode
	}{
		{ArmBasyxOutbox, WorkloadPCN, AttributeIdentity},
		{ArmAdapter, WorkloadPCN, AttributeSnapshot},
		{ArmBridge, WorkloadPCN, AttributeSnapshot},
		{ArmAdapter, WorkloadValueSweep, ""},
		{ArmBridge, WorkloadNested, ""},
		{ArmBasyx, WorkloadValueSweep, ""},
		{ArmBasyx, WorkloadPCN, ""},
	}
	for _, c := range cases {
		if got := AttributionModeFor(c.arm, c.workload); got != c.want {
			t.Errorf("AttributionModeFor(%s, %s) = %q, want %q", c.arm, c.workload, got, c.want)
		}
	}
}

func TestNewAttributor_RejectsAnUnknownMode(t *testing.T) {
	if _, err := NewAttributor(SchemaIDTA, PCNElementPath, "", nil); err == nil {
		t.Error("empty mode accepted")
	}
}

func TestAttributeSnapshot_AdapterGoldensDeliverEachRecordOnce(t *testing.T) {
	a := mustAttributor(t, SchemaIDTA, AttributeSnapshot, goldenSubmodel)
	delta, err := a.Attribute(msgs(pcnGolden(t, "adapter-1.json"), pcnGolden(t, "adapter-2.json")))
	if err != nil {
		t.Fatal(err)
	}
	if got := deliveredValues(delta.Deliveries); !equalValues(got, []int64{1001, 1002}) {
		t.Fatalf("deliveries = %v, want [1001 1002]", got)
	}
	// 1002 is timed at the second event, not the first — and 1001 at the
	// first, although the second carries it too.
	if !delta.Deliveries[0].At.Equal(at(10)) || !delta.Deliveries[1].At.Equal(at(20)) {
		t.Errorf("delivery times = %v, %v", delta.Deliveries[0].At, delta.Deliveries[1].At)
	}
	s := delta.Stats
	if s.Carriers != 2 || s.Redundant != 0 || s.Coalesced != 0 || delta.Skipped != 0 {
		t.Errorf("stats = %+v skipped=%d", s, delta.Skipped)
	}
}

func TestAttributeSnapshot_RedundantAndCoalesced(t *testing.T) {
	a := mustAttributor(t, SchemaIDTA, AttributeSnapshot, "sm")
	delta, err := a.Attribute(msgs(
		adapterRecordsEvent("sm", 1),
		adapterRecordsEvent("sm", 1),          // nothing new: redundant
		adapterRecordsEvent("sm", 1, 2, 3),    // two new values: coalesced
		adapterRecordsEvent("sm", 1, 2, 3, 4), // one new value
		adapterRecordsEvent("sm"),             // empty Records: skipped
	))
	if err != nil {
		t.Fatal(err)
	}
	if got := deliveredValues(delta.Deliveries); !equalValues(got, []int64{1, 2, 3, 4}) {
		t.Fatalf("deliveries = %v", got)
	}
	// Both coalesced values are timed at the coalescing event.
	if !delta.Deliveries[1].At.Equal(at(30)) || !delta.Deliveries[2].At.Equal(at(30)) {
		t.Errorf("coalesced delivery times = %v, %v, want both at the third event",
			delta.Deliveries[1].At, delta.Deliveries[2].At)
	}
	s := delta.Stats
	if s.Carriers != 4 || s.Redundant != 1 || s.Coalesced != 1 || delta.Skipped != 1 {
		t.Errorf("stats = %+v skipped=%d, want carriers 4, redundant 1, coalesced 1, skipped 1", s, delta.Skipped)
	}
}

func TestAttributeSnapshot_FirstCarrierHoldsAcrossDeltas(t *testing.T) {
	a := mustAttributor(t, SchemaIDTA, AttributeSnapshot, goldenSubmodel)
	if _, err := a.Attribute(msgs(pcnGolden(t, "adapter-1.json"))); err != nil {
		t.Fatal(err)
	}
	delta, err := a.Attribute(msgs(pcnGolden(t, "adapter-2.json")))
	if err != nil {
		t.Fatal(err)
	}
	if got := deliveredValues(delta.Deliveries); !equalValues(got, []int64{1002}) {
		t.Errorf("second delta delivered %v, want only [1002]", got)
	}
}

func TestAttributeSnapshot_ForeignSubmodelIsIgnored(t *testing.T) {
	a := mustAttributor(t, SchemaIDTA, AttributeSnapshot, "sm")
	delta, err := a.Attribute(msgs(adapterRecordsEvent("urn:seed:mir100", 77), adapterRecordsEvent("sm", 1)))
	if err != nil {
		t.Fatal(err)
	}
	if got := deliveredValues(delta.Deliveries); !equalValues(got, []int64{1}) {
		t.Errorf("deliveries = %v, want [1]", got)
	}
	if delta.Stats.ForeignSubmodel != 1 || delta.Skipped != 0 {
		t.Errorf("foreign=%d skipped=%d, want 1 and 0", delta.Stats.ForeignSubmodel, delta.Skipped)
	}
}

func TestAttributeSnapshot_SeedTrafficIsForeignEvenWhenUnreadableOrEmpty(t *testing.T) {
	a := mustAttributor(t, SchemaIDTA, AttributeSnapshot, "sm")
	unreadable := strings.Replace(string(adapterRecordsEvent("urn:seed:mir100", 77)), `"value": "77"`, `"value": "PCN-A"`, 1)
	delta, err := a.Attribute(msgs([]byte(unreadable), adapterRecordsEvent("urn:seed:mir100"), adapterRecordsEvent("sm")))
	if err != nil {
		t.Fatalf("seed traffic aborted the attribution: %v", err)
	}
	if delta.Stats.ForeignSubmodel != 2 || delta.Skipped != 1 || len(delta.Deliveries) != 0 {
		t.Errorf("foreign=%d skipped=%d deliveries=%d, want 2/1/0",
			delta.Stats.ForeignSubmodel, delta.Skipped, len(delta.Deliveries))
	}
}

func TestScoreSnapshot_GrowingRecordsIsCleanAndTimedAtTheFirstCarrier(t *testing.T) {
	a := mustAttributor(t, SchemaIDTA, AttributeSnapshot, "sm")
	issued := []int64{1, 2, 3}
	a.Issue(issued)
	delta, err := a.Attribute(msgs(
		adapterRecordsEvent("sm", 1),
		adapterRecordsEvent("sm", 1, 2),
		adapterRecordsEvent("sm", 1, 2, 3),
	))
	if err != nil {
		t.Fatal(err)
	}
	truth := recordTruth("sm", issued...)
	d, lat, stats := a.Score(truth, NewDomain(issued), delta)
	if !d.Clean() || d.ObservedEvents != 3 || d.Matched != 3 {
		t.Errorf("defects = %+v, want clean over 3 deliveries", d)
	}
	// Without snapshot attribution the same three events carry 6 values and
	// read as 3 stale ones.
	if d.Stale != 0 || lat.Duplicates != 0 {
		t.Errorf("stale=%d duplicates=%d, want none", d.Stale, lat.Duplicates)
	}
	if lat.Samples != 3 || lat.Min != 10*time.Millisecond || lat.Max != 28*time.Millisecond {
		t.Errorf("latency = %+v, want 3 samples from 10 ms to 28 ms", lat)
	}
	if d.AddressChecked != 3 || d.Misaddressed != 0 {
		t.Errorf("addressing checked=%d misaddressed=%d, want 3/0", d.AddressChecked, d.Misaddressed)
	}
	if stats.Submodels != 1 || stats.SubmodelInvertedPairs != 0 || stats.SubmodelComparablePairs != 3 {
		t.Errorf("per-submodel = %+v", stats)
	}
}

// TestScoreSnapshot_ReaderStartBurstIsKeptAsNegative pins how the scoring
// treats the ground-truth reader's start-up burst: the first commits of a fresh
// replication stream reach the reader together and late, so an event can
// arrive before its commit's receipt. Those samples stay in the distribution
// and are counted as negative, neither clamped nor dropped, and the cell is
// still clean: the burst is a property of the yardstick, not a defect of the
// arm.
func TestScoreSnapshot_ReaderStartBurstIsKeptAsNegative(t *testing.T) {
	a := mustAttributor(t, SchemaIDTA, AttributeSnapshot, "sm")
	issued := []int64{1, 2, 3}
	a.Issue(issued)
	delta, err := a.Attribute(msgs( // arrivals at 10, 20 and 30 ms
		adapterRecordsEvent("sm", 1),
		adapterRecordsEvent("sm", 1, 2),
		adapterRecordsEvent("sm", 1, 2, 3),
	))
	if err != nil {
		t.Fatal(err)
	}
	truth := recordTruth("sm", issued...)
	for i := range truth {
		// The database committed them 1 ms apart, the reader received all
		// three in one burst at 25 ms.
		truth[i].DBTime = at(i)
		truth[i].At = at(25)
	}
	d, lat, _ := a.Score(truth, NewDomain(issued), delta)
	if !d.Clean() || d.Matched != 3 {
		t.Errorf("defects = %+v, want clean over 3 deliveries", d)
	}
	if lat.Samples != 3 || lat.Negative != 2 {
		t.Errorf("samples=%d negative=%d, want 3 samples with 2 negative", lat.Samples, lat.Negative)
	}
	if lat.Min != -15*time.Millisecond || lat.Max != 5*time.Millisecond {
		t.Errorf("min=%v max=%v, want -15ms and 5ms (not clamped)", lat.Min, lat.Max)
	}
}

func TestScoreSnapshot_NeverIssuedValueStaysUnexpected(t *testing.T) {
	a := mustAttributor(t, SchemaIDTA, AttributeSnapshot, "sm")
	a.Issue([]int64{1})
	delta, err := a.Attribute(msgs(adapterRecordsEvent("sm", 1, 9999)))
	if err != nil {
		t.Fatal(err)
	}
	d, lat, stats := a.Score(recordTruth("sm", 1), NewDomain([]int64{1}), delta)
	if d.Unexpected != 1 || lat.Foreign != 1 || stats.CarriedOver != 0 {
		t.Errorf("unexpected=%d foreign=%d carried=%d, want 1/1/0", d.Unexpected, lat.Foreign, stats.CarriedOver)
	}
}

func TestScore_ValueOfAnEarlierCellIsCarriedOverNotUnexpected(t *testing.T) {
	a := mustAttributor(t, SchemaIDTA, AttributeSnapshot, "sm", "sm2")
	a.Issue([]int64{500}) // the gate's value
	a.Issue([]int64{1})   // this cell's
	delta, err := a.Attribute(msgs(adapterRecordsEvent("sm", 500), adapterRecordsEvent("sm2", 1)))
	if err != nil {
		t.Fatal(err)
	}
	d, _, stats := a.Score(recordTruth("sm2", 1), NewDomain([]int64{1}), delta)
	if stats.CarriedOver != 1 || d.Unexpected != 0 || d.ObservedEvents != 1 || !d.Clean() {
		t.Errorf("carried=%d defects=%+v, want one carried-over value and a clean cell", stats.CarriedOver, d)
	}
}

func TestAttributeIdentity_OutboxGoldens(t *testing.T) {
	a := mustAttributor(t, SchemaGoCloudEvents, AttributeIdentity, goldenSubmodel)
	delta, err := a.Attribute(msgs(
		pcnGolden(t, "outbox-1-updated.json"), pcnGolden(t, "outbox-2-pcn.json"),
		pcnGolden(t, "outbox-3-updated.json"), pcnGolden(t, "outbox-4-pcn.json"),
	))
	if err != nil {
		t.Fatal(err)
	}
	if got := deliveredValues(delta.Deliveries); !equalValues(got, []int64{1001, 1002}) {
		t.Fatalf("deliveries = %v", got)
	}
	if delta.Skipped != 2 || delta.Stats.Carriers != 2 || delta.Stats.ForeignSubmodel != 0 {
		t.Errorf("skipped=%d stats=%+v, want the two submodel updates skipped", delta.Skipped, delta.Stats)
	}
	if delta.Deliveries[0].Submodel != goldenSubmodel || delta.Deliveries[0].PathKnown {
		t.Errorf("delivery = %+v", delta.Deliveries[0])
	}
}

func TestAttributeIdentity_DuplicatePCNIsKeptAsAFinding(t *testing.T) {
	a := mustAttributor(t, SchemaGoCloudEvents, AttributeIdentity, "sm")
	a.Issue([]int64{1, 2})
	delta, err := a.Attribute(msgs(outboxPCN("sm", "1"), outboxPCN("sm", "1"), outboxPCN("sm", "2")))
	if err != nil {
		t.Fatal(err)
	}
	if got := deliveredValues(delta.Deliveries); !equalValues(got, []int64{1, 1, 2}) {
		t.Fatalf("deliveries = %v, want the duplicate kept", got)
	}
	d, lat, _ := a.Score(recordTruth("sm", 1, 2), NewDomain([]int64{1, 2}), delta)
	if d.Stale != 1 || lat.Duplicates != 1 || lat.Samples != 2 {
		t.Errorf("stale=%d duplicates=%d samples=%d, want 1/1/2", d.Stale, lat.Duplicates, lat.Samples)
	}
	// Outbox events carry no address: unverifiable, never checked.
	if d.AddressUnverifiable != 2 || d.AddressChecked != 0 {
		t.Errorf("addressing = %d checked, %d unverifiable", d.AddressChecked, d.AddressUnverifiable)
	}
}

func TestAttributeIdentity_SeedTrafficIsIgnoredEvenWhenUnreadable(t *testing.T) {
	a := mustAttributor(t, SchemaGoCloudEvents, AttributeIdentity, "sm")
	delta, err := a.Attribute(msgs(
		outboxUpdated("urn:seed:mir100"),
		outboxPCN("urn:seed:mir100", "PCN-A"),
		outboxUpdated("sm"),
		outboxPCN("sm", "1"),
	))
	if err != nil {
		t.Fatalf("seed traffic aborted the attribution: %v", err)
	}
	if delta.Stats.ForeignSubmodel != 2 || delta.Skipped != 1 || len(delta.Deliveries) != 1 {
		t.Errorf("foreign=%d skipped=%d deliveries=%d, want 2/1/1",
			delta.Stats.ForeignSubmodel, delta.Skipped, len(delta.Deliveries))
	}
}

func TestAttributeIdentity_UnreadablePCNOfTheRunIsAnError(t *testing.T) {
	a := mustAttributor(t, SchemaGoCloudEvents, AttributeIdentity, "sm")
	if _, err := a.Attribute(msgs(outboxPCN("sm", "PCN-A"))); err == nil {
		t.Error("non-integer PCN of the run accepted")
	}
	if _, err := a.Attribute(msgs([]byte(`{"type":`))); err == nil {
		t.Error("malformed JSON accepted")
	}
}

// TestAttributeIdentity_MatchesTheClassicPath: an identity attributor over a
// single-value format, without a submodel scope, scores exactly what the
// classic ExtractSequence + Analyze + MeasureLatency path scores. It pins the
// split of MeasureLatency: the two halves recombined must be the old whole.
func TestAttributeIdentity_MatchesTheClassicPath(t *testing.T) {
	idta := func(v int64) []byte {
		return []byte(fmt.Sprintf(`{"payload": {"modelType": "Property", "idShort": "OrderingProbe", "value": "%d"},
		  "observableReference": {"keys": [{"type": "Submodel", "value": "sm"}, {"type": "Property", "value": "OrderingProbe"}]}}`, v))
	}
	messages := msgs(idta(2), idta(1), idta(1), idta(7), []byte(`{"payload": {"idShort": "Other", "value": "3"}}`))
	truth := []TruthEntry{
		{Value: 1, At: at(0), Path: "OrderingProbe"},
		{Value: 2, At: at(1), Path: "OrderingProbe"},
		{Value: 3, At: at(2), Path: "OrderingProbe"},
	}

	values, skipped, err := ExtractSequence(SchemaIDTA, "OrderingProbe", messageData(messages))
	if err != nil {
		t.Fatal(err)
	}
	wantLat, wantAddr, err := MeasureLatency(truth, SchemaIDTA, "OrderingProbe", messages)
	if err != nil {
		t.Fatal(err)
	}
	wantDefects := Analyze(truthValues(truth), values).withAddressing(wantAddr)

	a, err := NewAttributor(SchemaIDTA, "OrderingProbe", AttributeIdentity, nil)
	if err != nil {
		t.Fatal(err)
	}
	delta, err := a.Attribute(messages)
	if err != nil {
		t.Fatal(err)
	}
	gotDefects, gotLat, _ := a.Score(truth, NewDomain([]int64{1, 2, 3}), delta)
	if gotDefects != wantDefects {
		t.Errorf("defects = %+v, want %+v", gotDefects, wantDefects)
	}
	if gotLat != wantLat {
		t.Errorf("latency = %+v, want %+v", gotLat, wantLat)
	}
	if delta.Skipped != skipped {
		t.Errorf("skipped = %d, want %d", delta.Skipped, skipped)
	}
}

// outboxTwoSubmodels: commits a1, b1, a2, b2 (a = sm-a, b = sm-b); the outbox
// delivers in the given order.
func outboxTwoSubmodels(t *testing.T, order ...string) ArmResult {
	t.Helper()
	ids := map[string]struct {
		sm string
		v  string
	}{"a1": {"sm-a", "1"}, "b1": {"sm-b", "2"}, "a2": {"sm-a", "3"}, "b2": {"sm-b", "4"}}
	bodies := make([][]byte, len(order))
	for i, o := range order {
		bodies[i] = outboxPCN(ids[o].sm, ids[o].v)
	}
	a := mustAttributor(t, SchemaGoCloudEvents, AttributeIdentity, "sm-a", "sm-b")
	issued := []int64{1, 2, 3, 4}
	a.Issue(issued)
	delta, err := a.Attribute(msgs(bodies...))
	if err != nil {
		t.Fatal(err)
	}
	truth := []TruthEntry{{Value: 1, At: at(0)}, {Value: 2, At: at(1)}, {Value: 3, At: at(2)}, {Value: 4, At: at(3)}}
	d, lat, stats := a.Score(truth, NewDomain(issued), delta)
	return ArmResult{Arm: ArmBasyxOutbox, Schema: SchemaGoCloudEvents, Defects: d, Latency: lat, Attribution: &stats}
}

func TestGateClean_OutboxGlobalInversionsAreInformationOnly(t *testing.T) {
	arm := outboxTwoSubmodels(t, "b1", "a1", "b2", "a2")
	if arm.Defects.InvertedPairs == 0 {
		t.Fatal("fixture has no global inversion")
	}
	if arm.Attribution.Submodels != 2 || arm.Attribution.SubmodelInvertedPairs != 0 || arm.Attribution.SubmodelComparablePairs != 2 {
		t.Errorf("per-submodel = %+v, want 0/2 over 2 submodels", arm.Attribution)
	}
	if !arm.GateClean() {
		t.Error("outbox gate failed on global inversions alone")
	}
	// The same defects on any other arm fail the gate.
	other := arm
	other.Arm = ArmAdapter
	if other.GateClean() {
		t.Error("adapter gate passed despite global inversions")
	}
}

func TestGateClean_OutboxFailsOnAnInversionWithinASubmodel(t *testing.T) {
	arm := outboxTwoSubmodels(t, "a2", "b1", "a1", "b2")
	if arm.Attribution.SubmodelInvertedPairs != 1 {
		t.Fatalf("per-submodel inversions = %d, want 1", arm.Attribution.SubmodelInvertedPairs)
	}
	if arm.GateClean() {
		t.Error("outbox gate passed despite an inversion within one submodel")
	}
}

func TestGateClean_OutboxPolicy(t *testing.T) {
	clean := &Attribution{Mode: AttributeIdentity}
	cases := map[string]struct {
		r    ArmResult
		want bool
	}{
		"clean":             {ArmResult{Arm: ArmBasyxOutbox, Attribution: clean}, true},
		"global inversions": {ArmResult{Arm: ArmBasyxOutbox, Defects: Defects{InvertedPairs: 5, ComparablePairs: 10}, Attribution: clean}, true},
		"no tally":          {ArmResult{Arm: ArmBasyxOutbox}, false},
		"lost":              {ArmResult{Arm: ArmBasyxOutbox, Defects: Defects{Lost: 1}, Attribution: clean}, false},
		"stale":             {ArmResult{Arm: ArmBasyxOutbox, Defects: Defects{Stale: 1}, Attribution: clean}, false},
		"unexpected":        {ArmResult{Arm: ArmBasyxOutbox, Defects: Defects{Unexpected: 1}, Attribution: clean}, false},
		"misaddressed":      {ArmResult{Arm: ArmBasyxOutbox, Defects: Defects{Misaddressed: 1}, Attribution: clean}, false},
		"per-submodel":      {ArmResult{Arm: ArmBasyxOutbox, Attribution: &Attribution{SubmodelInvertedPairs: 1}}, false},
		"adapter clean":     {ArmResult{Arm: ArmAdapter}, true},
		"adapter inversion": {ArmResult{Arm: ArmAdapter, Defects: Defects{InvertedPairs: 1}}, false},
		"basyx stale":       {ArmResult{Arm: ArmBasyx, Defects: Defects{Stale: 1}}, false},
	}
	for name, c := range cases {
		if got := c.r.GateClean(); got != c.want {
			t.Errorf("%s: GateClean() = %v, want %v", name, got, c.want)
		}
	}
}

func outboxResult(gateArms ...ArmResult) Result {
	return Result{
		Config: "postgres-kafka-outbox", Transport: TransportKafka, Backend: BackendPostgres, Workload: "pcn",
		Gate: CellResult{Concurrency: 1, Ops: 4, TruthEvents: 4, Arms: gateArms},
	}
}

func TestRenderReport_OutboxGateAndAttribution(t *testing.T) {
	arm := outboxTwoSubmodels(t, "b1", "a1", "b2", "a2")
	out := RenderReport([]Result{outboxResult(arm)})
	if strings.Contains(out, "**FAILED**") {
		t.Error("report failed the gate on the outbox arm's global inversions")
	}
	for _, want := range []string{"### Attribution", "basyx-outbox", "information only", "| 1 | basyx-outbox | identity | 4 | 4 | 0 | 0 | 0 | 0 | 2 | 0/2 |"} {
		if !strings.Contains(out, want) {
			t.Errorf("report lacks %q", want)
		}
	}
}

func TestRenderReport_ClassicRunHasNoAttributionSection(t *testing.T) {
	r := Result{Config: "mongo-kafka", Transport: TransportKafka,
		Gate: CellResult{Concurrency: 1, Arms: []ArmResult{{Arm: ArmBasyx}, {Arm: ArmAdapter}}}}
	out := RenderReport([]Result{r})
	if strings.Contains(out, "### Attribution") || strings.Contains(out, "information only") {
		t.Error("a classic run's report gained outbox-only sections")
	}
}

func TestAggregateLatency_OutboxGlobalInversionsKeepTheGateClean(t *testing.T) {
	arm := outboxTwoSubmodels(t, "b1", "a1", "b2", "a2")
	agg := aggregateLatencyLabel("postgres-kafka-outbox", []Result{outboxResult(arm)})
	if !agg.GateClean {
		t.Error("aggregate marked the gate unclean on the outbox arm's global inversions")
	}
}
