package event

import (
	"testing"
	"time"
)

func TestIngestedEvent(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	payload := IDTAEventPayload{
		Source:              "http://example.com/aas/123",
		SourceSemanticID:    IRIChangeTypeCreated,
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
