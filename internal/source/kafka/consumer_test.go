package kafka

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

func TestSplitBrokers(t *testing.T) {
	tests := []struct {
		input string
		want  []string
	}{
		{"localhost:9092", []string{"localhost:9092"}},
		{"host1:9092,host2:9092", []string{"host1:9092", "host2:9092"}},
		{" host1:9092 , host2:9092 ", []string{"host1:9092", "host2:9092"}},
		{"", nil},
	}
	for _, tt := range tests {
		got := splitBrokers(tt.input)
		if len(got) != len(tt.want) {
			t.Errorf("splitBrokers(%q) = %v, want %v", tt.input, got, tt.want)
			continue
		}
		for i := range got {
			if got[i] != tt.want[i] {
				t.Errorf("splitBrokers(%q)[%d] = %q, want %q", tt.input, i, got[i], tt.want[i])
			}
		}
	}
}

func TestDecodeIDTAPayload(t *testing.T) {
	ts := time.Date(2025, 6, 1, 12, 0, 0, 0, time.UTC)
	payload := event.IDTAEventPayload{
		SourceSemanticID:    event.IRIChangeTypeUpdated,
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
	if got.SourceSemanticID != event.IRIChangeTypeUpdated {
		t.Errorf("SourceSemanticID = %q, want %q", got.SourceSemanticID, event.IRIChangeTypeUpdated)
	}
}

func TestNewConsumerValidation(t *testing.T) {
	tests := []struct {
		name    string
		cfg     Config
		wantErr bool
	}{
		{"missing URL", Config{Topic: "events"}, true},
		{"missing topic", Config{URL: "localhost:9092"}, true},
		{"valid", Config{URL: "localhost:9092", Topic: "events"}, false},
	}
	for _, tt := range tests {
		_, err := New(tt.cfg)
		if (err != nil) != tt.wantErr {
			t.Errorf("%s: New() error = %v, wantErr = %v", tt.name, err, tt.wantErr)
		}
	}
}
