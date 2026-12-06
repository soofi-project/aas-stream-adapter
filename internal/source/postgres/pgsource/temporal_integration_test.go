//go:build integration

package pgsource

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/FriedJannik/aas-go-sdk/jsonization"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// xs:date, xs:time and xs:dateTime Properties and Ranges go through the replica
// and arrive with the value BaSyx Go's REST API returns for the same element.
// Before the fix the first such element stopped the engine (a DATE scanned
// into a string). The REST value is the reference.
//
// From BaSyx Go 1.1.6 (schema v1.2.4) the values sit verbatim in the text
// columns, and BaSyx keeps the written lexical value, offsets and fractional
// seconds included, so the event must also equal the input. The typed
// columns of 1.1.5 are not covered: a build embeds one release's read path
// and its guard refuses every other schema (cdc.SupportedSchemaVersions).
func TestTemporalValuesMatchREST(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	st := itest.StartBasyxGoStack(ctx, t)

	p, err := Open(ctx, Config{
		PrimaryURI: st.Primary.QueryURI, ReplicaURI: st.ReplicaURI, Slot: "temporal_replica",
		Streams: gateStreams(gateLogger()), Logger: gateLogger(),
	})
	must(t, err)
	t.Cleanup(p.Close)

	const smID = "urn:temporal:sm"
	prop := func(idShort, valueType, value string) map[string]any {
		return map[string]any{"modelType": "Property", "idShort": idShort, "valueType": valueType, "value": value}
	}
	rng := func(idShort, valueType, min, max string) map[string]any {
		return map[string]any{"modelType": "Range", "idShort": idShort, "valueType": valueType, "min": min, "max": max}
	}
	must(t, st.API.CreateSubmodel(map[string]any{
		"modelType": "Submodel", "id": smID, "idShort": "Temporal",
		"submodelElements": []any{
			prop("Date", "xs:date", "2024-09-08"),
			prop("Time", "xs:time", "10:00:00.5"),
			prop("TimeOffset", "xs:time", "10:00:00+02:00"),
			prop("DateTime", "xs:dateTime", "2024-01-01T10:00:00.123+02:00"),
			prop("DateTimeNoZone", "xs:dateTime", "2024-01-01T10:00:00"),
			rng("DateRange", "xs:date", "2024-01-01", "2024-12-31"),
			rng("TimeRange", "xs:time", "08:00:00", "17:30:00"),
			rng("DateTimeRange", "xs:dateTime", "2024-01-01T10:00:00+02:00", "2024-01-02T10:00:00Z"),
		},
	}))

	// values maps idShort to value, or to "min..max" for a Range.
	values := func(elements []any) map[string]string {
		out := map[string]string{}
		for _, e := range elements {
			m := e.(map[string]any)
			id, _ := m["idShort"].(string)
			if m["modelType"] == "Range" {
				out[id] = toString(m["min"]) + ".." + toString(m["max"])
			} else {
				out[id] = toString(m["value"])
			}
		}
		return out
	}

	evs := collect(ctx, t, p, "submodel", 1)
	if err := p.Err(); err != nil {
		t.Fatalf("engine failed: %v", err)
	}
	if len(evs) != 1 {
		t.Fatalf("got %d submodel events, want 1", len(evs))
	}
	ev, ok := evs[0].(*event.SubmodelEvent)
	if !ok || ev.Submodel == nil {
		t.Fatalf("got %T, want a submodel event with a submodel", evs[0])
	}
	evJSON, err := jsonization.ToJsonable(ev.Submodel)
	must(t, err)
	gotEvent := values(evJSON["submodelElements"].([]any))

	raw, err := st.API.GetSubmodel(smID)
	must(t, err)
	var rest map[string]any
	must(t, json.Unmarshal(raw, &rest))
	wantREST := values(rest["submodelElements"].([]any))

	if len(wantREST) != 8 {
		t.Fatalf("REST returned %d elements, want 8: %v", len(wantREST), wantREST)
	}
	for id, want := range wantREST {
		if got := gotEvent[id]; got != want {
			t.Errorf("%s: event %q, REST %q", id, got, want)
		}
	}
	t.Logf("REST values: %v", wantREST)

	// Text storage: no normalisation on write, so offsets and fractions
	// survive unchanged.
	for id, want := range map[string]string{
		"TimeOffset":    "10:00:00+02:00",
		"DateTime":      "2024-01-01T10:00:00.123+02:00",
		"DateTimeRange": "2024-01-01T10:00:00+02:00..2024-01-02T10:00:00Z",
	} {
		if got := gotEvent[id]; got != want {
			t.Errorf("%s: event %q, want the written value %q", id, got, want)
		}
	}

	// An element-level change goes through the same reconstruction.
	must(t, st.API.PatchValue(smID, "Date", "2025-02-03"))
	evs = collect(ctx, t, p, "submodel", 1)
	if err := p.Err(); err != nil {
		t.Fatalf("engine failed after the patch: %v", err)
	}
	if len(evs) != 1 {
		t.Fatalf("got %d events after the patch, want 1", len(evs))
	}
	sme, ok := evs[0].(*event.SubmodelEvent)
	if !ok || sme.Element == nil {
		t.Fatalf("got %T, want an element event", evs[0])
	}
	if got := value(t, sme.Element); got != "2025-02-03" {
		t.Errorf("patched Date: event %q, want 2025-02-03", got)
	}
}

func toString(v any) string {
	s, _ := v.(string)
	return s
}
