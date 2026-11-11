package event

import (
	"encoding/json"
	"testing"
	"time"
)

func TestIngestedEvent(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	payload := IDTAEventPayload{
		Source:              ModelReference("Submodel", "urn:sm:1", "BasicEventElement", "Evt"),
		ChangeType:          IRIChangeTypeCreated,
		ObservableReference: map[string]any{"type": "ModelReference", "keys": []any{map[string]any{"type": "Submodel", "value": "urn:sm:1"}}},
		Topic:               "aas-events",
		Timestamp:           now,
		Payload:             map[string]any{"id": "urn:sm:1"},
	}

	e := &IngestedEvent{Payload: payload}

	if got := e.ChangeType(); got != IRIChangeTypeCreated {
		t.Errorf("ChangeType() = %q, want %q", got, IRIChangeTypeCreated)
	}
	if got := e.OccurredAt(); !got.Equal(now) {
		t.Errorf("OccurredAt() = %v, want %v", got, now)
	}
}

// A record from before the change type moved into its own field carries it as
// a string sourceSemanticId; it must still decode, with the IRI as ChangeType.
func TestIDTAEventPayload_DecodesLegacyStringSourceSemanticID(t *testing.T) {
	var p IDTAEventPayload
	raw := `{"sourceSemanticId":"` + IRIChangeTypeUpdated + `","observableReference":{"type":"ModelReference","keys":[]},"timestamp":"2026-01-01T00:00:00Z"}`
	if err := json.Unmarshal([]byte(raw), &p); err != nil {
		t.Fatalf("legacy record failed to decode: %v", err)
	}
	if p.ChangeType != IRIChangeTypeUpdated || p.SourceSemanticID != nil {
		t.Errorf("got ChangeType=%q SourceSemanticID=%v, want the legacy IRI as ChangeType and no sourceSemanticId", p.ChangeType, p.SourceSemanticID)
	}

	var cur IDTAEventPayload
	raw = `{"sourceSemanticId":{"type":"ExternalReference","keys":[{"type":"GlobalReference","value":"urn:sem:bee"}]},"changeType":"` + IRIChangeTypeDeleted + `","observableReference":{"type":"ModelReference","keys":[]},"timestamp":"2026-01-01T00:00:00Z"}`
	if err := json.Unmarshal([]byte(raw), &cur); err != nil {
		t.Fatalf("current record failed to decode: %v", err)
	}
	if cur.ChangeType != IRIChangeTypeDeleted || cur.SourceSemanticID["type"] != "ExternalReference" {
		t.Errorf("got ChangeType=%q SourceSemanticID=%v, want both fields as sent", cur.ChangeType, cur.SourceSemanticID)
	}
}
