package event

import "time"

// IngestedEvent wraps an IDTAEventPayload received from a broker as an
// event.Event for the IN mirror pipeline.
//
// The ChangeType returns the SourceSemanticID (the change-type IRI) from the
// wire payload, since the received event was already mapped to the IDTA format
// by the OUT publisher. The downstream consumer (e.g. HTTP apply client) can
// inspect ObservableReference and SourceSemanticID to determine the entity type
// and operation.
type IngestedEvent struct {
	Payload IDTAEventPayload
}

func (e *IngestedEvent) ChangeType() string { return e.Payload.SourceSemanticID }

func (e *IngestedEvent) OccurredAt() time.Time { return e.Payload.Timestamp }
