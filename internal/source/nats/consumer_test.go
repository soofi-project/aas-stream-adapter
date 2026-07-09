package nats

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

func TestDefaultStreamName(t *testing.T) {
	tests := []struct {
		subject string
		want    string
	}{
		{"aas-events", "AAS-EVENTS"},
		{"aas.repository.events", "AAS-REPOSITORY-EVENTS"},
	}
	for _, tt := range tests {
		got := DefaultStreamName(tt.subject)
		if got != tt.want {
			t.Errorf("DefaultStreamName(%q) = %q, want %q", tt.subject, got, tt.want)
		}
	}
}

func TestConsumerName(t *testing.T) {
	tests := []struct {
		subject string
		want    string
	}{
		{"aas-events", "aas-in-aas-events"},
		{"aas.repository.events", "aas-in-aas-repository-events"},
	}
	for _, tt := range tests {
		got := consumerName(tt.subject)
		if got != tt.want {
			t.Errorf("consumerName(%q) = %q, want %q", tt.subject, got, tt.want)
		}
	}
}

func TestDecodeIDTAPayload(t *testing.T) {
	ts := time.Date(2025, 6, 1, 12, 0, 0, 0, time.UTC)
	payload := event.IDTAEventPayload{
		SourceSemanticID:    event.IRIChangeTypeCreated,
		ObservableReference: map[string]any{"type": "ModelReference", "keys": []any{}},
		Timestamp:           ts,
	}
	data, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}

	got, err := decodeIDTAPayload(data)
	if err != nil {
		t.Fatalf("decodeIDTAPayload() error: %v", err)
	}
	if got.SourceSemanticID != event.IRIChangeTypeCreated {
		t.Errorf("SourceSemanticID = %q, want %q", got.SourceSemanticID, event.IRIChangeTypeCreated)
	}
}

func TestNewConsumerValidation(t *testing.T) {
	tests := []struct {
		name    string
		cfg     Config
		wantErr bool
	}{
		{"missing URL", Config{Subject: "events"}, true},
		{"missing subject", Config{URL: "nats://localhost:4222"}, true},
		{"valid", Config{URL: "nats://localhost:4222", Subject: "events"}, false},
	}
	for _, tt := range tests {
		_, err := New(tt.cfg)
		// Note: New connects eagerly to NATS, so a valid config will fail
		// to connect in unit tests (no NATS server running).
		if tt.wantErr && err == nil {
			t.Errorf("%s: New() expected error but got nil", tt.name)
		}
		if !tt.wantErr && err != nil {
			// Connection error is expected without a running server
			t.Logf("%s: New() connection error (expected in unit test): %v", tt.name, err)
		}
	}
}
