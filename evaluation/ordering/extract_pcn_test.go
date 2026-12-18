package ordering

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// The golden messages under testdata/pcn were captured live on 2026-12-06 from
// BaSyx Go 1.1.6 with its outbox on Kafka and from the adapter on the same
// stack, for two record POSTs (R1001, R1002) into one PCN submodel. Each file
// wraps the Kafka record as {key, headers, value}; the recorder hands the
// extractors the bare value, so pcnGolden unwraps it.
const goldenSubmodel = "urn:smoke:pcn:001"

func pcnGolden(t *testing.T, name string) []byte {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "pcn", name))
	if err != nil {
		t.Fatalf("read golden %s: %v", name, err)
	}
	var wrapped struct {
		Key   string          `json:"key"`
		Value json.RawMessage `json:"value"`
	}
	if err := json.Unmarshal(raw, &wrapped); err != nil {
		t.Fatalf("parse golden %s: %v", name, err)
	}
	if len(wrapped.Value) == 0 {
		t.Fatalf("golden %s has no value", name)
	}
	return wrapped.Value
}

func TestParseSchema_GoCloudEvents(t *testing.T) {
	for _, in := range []string{"go-cloudevents", " Go-CloudEvents "} {
		got, err := ParseSchema(in)
		if err != nil {
			t.Fatalf("ParseSchema(%q): %v", in, err)
		}
		if got != SchemaGoCloudEvents {
			t.Errorf("ParseSchema(%q) = %q, want %q", in, got, SchemaGoCloudEvents)
		}
	}
	if _, err := ParseSchema("cloudevents"); err == nil || !strings.Contains(err.Error(), "go-cloudevents") {
		t.Errorf("unknown schema error = %v, want it to name go-cloudevents", err)
	}
}

func TestExtractProbe_GoCloudEventsPCNGoldens(t *testing.T) {
	for name, want := range map[string]int64{"outbox-2-pcn.json": 1001, "outbox-4-pcn.json": 1002} {
		p, ok, err := ExtractProbe(SchemaGoCloudEvents, PCNElementPath, pcnGolden(t, name))
		if err != nil || !ok {
			t.Fatalf("%s: ok=%v err=%v", name, ok, err)
		}
		if p.Value != want || p.Submodel != goldenSubmodel {
			t.Errorf("%s: probe = %+v, want value %d on %s", name, p, want, goldenSubmodel)
		}
		// The PCN payload names no record idShort, so the address is not
		// stated and must not be scored as checked.
		if p.PathKnown || p.Path != "" {
			t.Errorf("%s: PathKnown=%v Path=%q, want an unaddressed probe", name, p.PathKnown, p.Path)
		}
	}
}

func TestExtractProbe_GoCloudEventsSkipsTheSubmodelUpdate(t *testing.T) {
	for _, name := range []string{"outbox-1-updated.json", "outbox-3-updated.json"} {
		_, ok, err := ExtractProbe(SchemaGoCloudEvents, PCNElementPath, pcnGolden(t, name))
		if err != nil || ok {
			t.Errorf("%s: ok=%v err=%v, want a skip", name, ok, err)
		}
	}
}

func TestExtractGoCloudEvents_ForeignSubjectIsIgnoredBeforeTheValueIsRead(t *testing.T) {
	// A seed PCN of a submodel outside the run, with a value that is not an
	// integer: out of scope, it must be ignored, not abort the run.
	raw := strings.ReplaceAll(string(pcnGolden(t, "outbox-2-pcn.json")), goldenSubmodel, "urn:seed:mir100")
	raw = strings.Replace(raw, `"1001"`, `"PCN-A"`, 1)
	msg, err := decodeEvent([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	inRun := func(s string) bool { return s == goldenSubmodel }
	_, verdict, err := extractGoCloudEvents(msg, inRun)
	if err != nil || verdict != cloudEventForeign {
		t.Errorf("verdict=%v err=%v, want foreign without error", verdict, err)
	}
	// The same event in scope is an error: it is about the run and unreadable.
	if _, _, err := extractGoCloudEvents(msg, nil); err == nil {
		t.Error("non-integer ManufacturerChangeID in scope was accepted")
	}
}

func TestExtractGoCloudEvents_SubjectStandsInForAMissingSubmodelID(t *testing.T) {
	raw := strings.Replace(string(pcnGolden(t, "outbox-2-pcn.json")),
		`"submodelId": "urn:smoke:pcn:001"`, `"other": 1`, 1)
	p, ok, err := ExtractProbe(SchemaGoCloudEvents, PCNElementPath, []byte(raw))
	if err != nil || !ok || p.Submodel != goldenSubmodel {
		t.Errorf("probe=%+v ok=%v err=%v, want the subject as submodel", p, ok, err)
	}
}

func TestExtractProbe_GoCloudEventsOtherTypesAreSkipped(t *testing.T) {
	raw := strings.Replace(string(pcnGolden(t, "outbox-2-pcn.json")),
		CloudEventTypePCN, "io.admin-shell.shell.created.v1", 1)
	if _, ok, err := ExtractProbe(SchemaGoCloudEvents, PCNElementPath, []byte(raw)); ok || err != nil {
		t.Errorf("ok=%v err=%v, want a skip", ok, err)
	}
}

func TestExtractProbe_GoCloudEventsMalformed(t *testing.T) {
	golden := string(pcnGolden(t, "outbox-2-pcn.json"))
	cases := map[string]string{
		"not JSON":        `{"type": "io.admin-shell.pcn.v1", `,
		"non-integer":     strings.Replace(golden, `"1001"`, `"10.5"`, 1),
		"no record field": strings.Replace(golden, `"ManufacturerChangeID"`, `"SomethingElse"`, 1),
		"no record":       strings.Replace(golden, `"record"`, `"recordX"`, 1),
	}
	for name, raw := range cases {
		if _, _, err := ExtractProbe(SchemaGoCloudEvents, PCNElementPath, []byte(raw)); err == nil {
			t.Errorf("%s: accepted, want an error", name)
		}
	}
}

func TestExtractProbe_GoCloudEventsAcceptsANumericValue(t *testing.T) {
	raw := strings.Replace(string(pcnGolden(t, "outbox-2-pcn.json")), `"1001"`, `1001`, 1)
	p, ok, err := ExtractProbe(SchemaGoCloudEvents, PCNElementPath, []byte(raw))
	if err != nil || !ok || p.Value != 1001 {
		t.Errorf("probe=%+v ok=%v err=%v", p, ok, err)
	}
}

func TestExtractProbes_AdapterGoldensYieldEveryRecordInOrder(t *testing.T) {
	cases := map[string][]int64{
		"adapter-1.json": {1001},
		"adapter-2.json": {1001, 1002},
	}
	for name, want := range cases {
		probes, err := ExtractProbes(SchemaIDTA, PCNElementPath, pcnGolden(t, name))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if len(probes) != len(want) {
			t.Fatalf("%s: %d probes, want %d", name, len(probes), len(want))
		}
		for i, p := range probes {
			wantPath := "Records.R" + strconv.FormatInt(want[i], 10) + ".ManufacturerChangeID"
			if p.Value != want[i] || p.Path != wantPath || !p.PathKnown || p.Submodel != goldenSubmodel {
				t.Errorf("%s[%d] = %+v, want value %d at %s on %s", name, i, p, want[i], wantPath, goldenSubmodel)
			}
		}
	}
}

func TestExtractProbes_SingleProbeOnTheAdapterGoldenStaysTheOldest(t *testing.T) {
	// ExtractProbe keeps its first-match contract, which is why the snapshot
	// attribution needs ExtractProbes at all.
	p, ok, err := ExtractProbe(SchemaIDTA, PCNElementPath, pcnGolden(t, "adapter-2.json"))
	if err != nil || !ok || p.Value != 1001 || p.Submodel != "" {
		t.Errorf("probe=%+v ok=%v err=%v, want the oldest record and no submodel", p, ok, err)
	}
}

func TestExtractProbes_WholeSubmodelPayload(t *testing.T) {
	raw := `{"observableReference": {"keys": [{"type": "Submodel", "value": "sm"}]},
	  "payload": {"id": "sm", "submodelElements": [
	    {"idShort": "Other", "modelType": "Property", "value": "7"},
	    {"idShort": "Records", "modelType": "SubmodelElementCollection", "value": [
	      {"idShort": "R11", "value": [{"idShort": "ManufacturerChangeID", "value": "11"}]},
	      {"idShort": "R12", "value": [{"idShort": "ManufacturerChangeID", "value": "12"}]}]}]}}`
	probes, err := ExtractProbes(SchemaIDTA, PCNElementPath, []byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	if len(probes) != 2 || probes[0].Value != 11 || probes[1].Value != 12 || probes[1].Submodel != "sm" {
		t.Errorf("probes = %+v, want 11 then 12 on sm", probes)
	}
}

func TestExtractProbes_EmptyRecordsIsASkip(t *testing.T) {
	raw := `{"observableReference": {"keys": [{"type": "Submodel", "value": "sm"}]},
	  "payload": {"idShort": "Records", "modelType": "SubmodelElementCollection", "value": []}}`
	probes, err := ExtractProbes(SchemaIDTA, PCNElementPath, []byte(raw))
	if err != nil || len(probes) != 0 {
		t.Errorf("probes=%+v err=%v, want none", probes, err)
	}
}

func TestExtractProbes_NonIntegerRecordValueIsAnError(t *testing.T) {
	raw := strings.Replace(string(pcnGolden(t, "adapter-2.json")), `"value": "1002"`, `"value": "x"`, 1)
	if _, err := ExtractProbes(SchemaIDTA, PCNElementPath, []byte(raw)); err == nil {
		t.Error("non-integer record value accepted")
	}
}

func TestExtractProbes_SingleValueSchemasDelegate(t *testing.T) {
	probes, err := ExtractProbes(SchemaGoCloudEvents, PCNElementPath, pcnGolden(t, "outbox-4-pcn.json"))
	if err != nil || len(probes) != 1 || probes[0].Value != 1002 {
		t.Errorf("probes=%+v err=%v", probes, err)
	}
	probes, err = ExtractProbes(SchemaGoCloudEvents, PCNElementPath, pcnGolden(t, "outbox-3-updated.json"))
	if err != nil || len(probes) != 0 {
		t.Errorf("updated event: probes=%+v err=%v, want none", probes, err)
	}
}

// elementGranularRecord is the adapter's event for one record POST with
// element-granular events: a create of the record Records.R<v> with the record
// itself as payload, addressed by one key per level.
func elementGranularRecord(v string) string {
	return `{"changeType": "https://www.AAS.io/Event/create",
	  "observableReference": {"type": "ModelReference", "keys": [
	    {"type": "Submodel", "value": "sm"},
	    {"type": "SubmodelElementCollection", "value": "Records"},
	    {"type": "SubmodelElementCollection", "value": "R` + v + `"}]},
	  "payload": {"idShort": "R` + v + `", "modelType": "SubmodelElementCollection", "value": [
	    {"idShort": "ManufacturerChangeID", "modelType": "Property", "valueType": "xs:string", "value": "` + v + `"}]}}`
}

// With element-granular events the adapter reports a record POST at the record.
// The record's path is composed from the event's address, not from the payload's
// idShort alone, so the probe keeps the depth of PCNElementPath and is found.
func TestExtractProbes_ElementGranularRecord(t *testing.T) {
	probes, err := ExtractProbes(SchemaIDTA, PCNElementPath, []byte(elementGranularRecord("1003")))
	if err != nil {
		t.Fatal(err)
	}
	want := Probe{Value: 1003, Path: "Records.R1003.ManufacturerChangeID", PathKnown: true, Submodel: "sm"}
	if len(probes) != 1 || probes[0] != want {
		t.Fatalf("probes = %+v, want [%+v]", probes, want)
	}
	p, ok, err := ExtractProbe(SchemaIDTA, PCNElementPath, []byte(elementGranularRecord("1003")))
	if err != nil || !ok || p.Value != 1003 || p.Path != want.Path {
		t.Errorf("ExtractProbe = %+v ok=%v err=%v, want %s", p, ok, err, want.Path)
	}
}
