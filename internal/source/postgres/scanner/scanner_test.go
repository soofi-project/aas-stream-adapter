package scanner

import (
	"testing"

	scanners "github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

func TestNew_RequiresURI(t *testing.T) {
	_, err := New(nil, Config{URI: ""})
	if err == nil {
		t.Fatal("expected error for empty URI, got nil")
	}
}

func TestExtractObservedPath(t *testing.T) {
	cases := []struct {
		name string
		ref  map[string]any
		want string
	}{
		{
			name: "simple property reference",
			ref: map[string]any{
				"keys": []any{
					map[string]any{"type": "Submodel", "value": "http://example.com/sm/1"},
					map[string]any{"type": "Property", "value": "P"},
				},
			},
			want: "P",
		},
		{
			name: "nested SMC path",
			ref: map[string]any{
				"keys": []any{
					map[string]any{"type": "Submodel", "value": "http://example.com/sm/1"},
					map[string]any{"type": "SubmodelElementCollection", "value": "SMC_1"},
					map[string]any{"type": "Property", "value": "P"},
				},
			},
			want: "SMC_1.P",
		},
		{
			name: "empty keys",
			ref: map[string]any{
				"keys": []any{},
			},
			want: "",
		},
		{
			name: "missing keys field",
			ref:  map[string]any{},
			want: "",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := extractObservedPath(c.ref)
			if got != c.want {
				t.Errorf("extractObservedPath() = %q, want %q", got, c.want)
			}
		})
	}
}

func TestExtractReferenceID(t *testing.T) {
	cases := []struct {
		name string
		ref  map[string]any
		want string
	}{
		{
			name: "global reference",
			ref: map[string]any{
				"keys": []any{
					map[string]any{"type": "GlobalReference", "value": "http://broker.example.com"},
				},
			},
			want: "http://broker.example.com",
		},
		{
			name: "model reference fallback",
			ref: map[string]any{
				"keys": []any{
					map[string]any{"type": "Submodel", "value": "http://example.com/sm/1"},
				},
			},
			want: "http://example.com/sm/1",
		},
		{
			name: "empty keys",
			ref:  map[string]any{"keys": []any{}},
			want: "",
		},
		{
			name: "missing keys",
			ref:  map[string]any{},
			want: "",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := extractReferenceID(c.ref)
			if got != c.want {
				t.Errorf("extractReferenceID() = %q, want %q", got, c.want)
			}
		})
	}
}

func TestExtractReferenceSemanticID(t *testing.T) {
	ref := map[string]any{
		"referredSemanticId": map[string]any{
			"keys": []any{
				map[string]any{"type": "GlobalReference", "value": "https://admin-shell.io/IDTA/12345"},
			},
		},
	}
	got := extractReferenceSemanticID(ref)
	want := "https://admin-shell.io/IDTA/12345"
	if got != want {
		t.Errorf("extractReferenceSemanticID() = %q, want %q", got, want)
	}
}

func TestRowToDiscovered(t *testing.T) {
	brokerJSON := `{"keys":[{"type":"GlobalReference","value":"http://broker.example.com"}]}`
	observedJSON := `{"keys":[{"type":"Submodel","value":"http://example.com/sm/1"},{"type":"Property","value":"P"}]}`
	semID := "https://admin-shell.io/IDTA/12345"
	observedWithSemID := `{"keys":[{"type":"Submodel","value":"http://example.com/sm/1"},{"type":"Property","value":"P"}],"referredSemanticId":{"keys":[{"type":"GlobalReference","value":"` + semID + `"}]}}`

	cases := []struct {
		name string
		row  scanRow
		want scanners.DiscoveredEventElement
	}{
		{
			name: "full element",
			row: scanRow{
				SubmodelID:    "http://example.com/sm/1",
				MessageTopic:  strPtr("aas/events"),
				MessageBroker: &brokerJSON,
				Observed:      &observedJSON,
			},
			want: scanners.DiscoveredEventElement{
				SubmodelID:          "http://example.com/sm/1",
				MessageTopic:        "aas/events",
				MessageBroker:       "http://broker.example.com",
				ObservedIDShortPath: "P",
			},
		},
		{
			name: "with observed semantic ID",
			row: scanRow{
				SubmodelID:    "http://example.com/sm/2",
				MessageTopic:  strPtr("aas/events"),
				MessageBroker: &brokerJSON,
				Observed:      &observedWithSemID,
			},
			want: scanners.DiscoveredEventElement{
				SubmodelID:          "http://example.com/sm/2",
				MessageTopic:        "aas/events",
				MessageBroker:       "http://broker.example.com",
				ObservedIDShortPath: "P",
				ObservedSemanticID:  &semID,
			},
		},
		{
			name: "minimal element",
			row: scanRow{
				SubmodelID: "http://example.com/sm/3",
			},
			want: scanners.DiscoveredEventElement{
				SubmodelID: "http://example.com/sm/3",
			},
		},
		{
			name: "message broker as plain string",
			row: scanRow{
				SubmodelID:    "sm4",
				MessageTopic:  strPtr("topic"),
				MessageBroker: strPtr("http://broker.example.com"),
				Observed:      &observedJSON,
			},
			want: scanners.DiscoveredEventElement{
				SubmodelID:          "sm4",
				MessageTopic:        "topic",
				MessageBroker:       "http://broker.example.com",
				ObservedIDShortPath: "P",
			},
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := rowToDiscovered(c.row)
			if got.SubmodelID != c.want.SubmodelID {
				t.Errorf("SubmodelID = %q, want %q", got.SubmodelID, c.want.SubmodelID)
			}
			if got.MessageTopic != c.want.MessageTopic {
				t.Errorf("MessageTopic = %q, want %q", got.MessageTopic, c.want.MessageTopic)
			}
			if got.MessageBroker != c.want.MessageBroker {
				t.Errorf("MessageBroker = %q, want %q", got.MessageBroker, c.want.MessageBroker)
			}
			if got.ObservedIDShortPath != c.want.ObservedIDShortPath {
				t.Errorf("ObservedIDShortPath = %q, want %q", got.ObservedIDShortPath, c.want.ObservedIDShortPath)
			}
			if c.want.ObservedSemanticID != nil {
				if got.ObservedSemanticID == nil {
					t.Fatalf("expected ObservedSemanticID, got nil")
				}
				if *got.ObservedSemanticID != *c.want.ObservedSemanticID {
					t.Errorf("ObservedSemanticID = %q, want %q", *got.ObservedSemanticID, *c.want.ObservedSemanticID)
				}
			} else if got.ObservedSemanticID != nil {
				t.Errorf("unexpected ObservedSemanticID = %q", *got.ObservedSemanticID)
			}
		})
	}
}

func strPtr(s string) *string {
	return &s
}
