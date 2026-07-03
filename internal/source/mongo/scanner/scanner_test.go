package scanner

import (
	"context"
	"testing"
)

func TestNew_RequiresURI(t *testing.T) {
	_, err := New(context.Background(), Config{URI: ""})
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

func TestExtractSemanticID(t *testing.T) {
	cases := []struct {
		name string
		elem map[string]any
		want string
	}{
		{
			name: "semanticId present",
			elem: map[string]any{
				"semanticId": map[string]any{
					"keys": []any{
						map[string]any{"type": "GlobalReference", "value": "https://admin-shell.io/IDTA/12345"},
					},
				},
			},
			want: "https://admin-shell.io/IDTA/12345",
		},
		{
			name: "no semanticId",
			elem: map[string]any{},
			want: "",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := extractSemanticID(c.elem)
			if got != c.want {
				t.Errorf("extractSemanticID() = %q, want %q", got, c.want)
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

func TestElementToDiscovered(t *testing.T) {
	semID := "https://admin-shell.io/IDTA/12345"
	elem := map[string]any{
		"idShort":      "BEE_1",
		"messageTopic": "aas/events",
		"messageBroker": map[string]any{
			"keys": []any{
				map[string]any{"type": "GlobalReference", "value": "http://broker.example.com"},
			},
		},
		"semanticId": map[string]any{
			"keys": []any{
				map[string]any{"type": "GlobalReference", "value": semID},
			},
		},
		"observed": map[string]any{
			"keys": []any{
				map[string]any{"type": "Submodel", "value": "http://example.com/sm/1"},
				map[string]any{"type": "Property", "value": "P"},
			},
		},
	}

	d := elementToDiscovered("http://example.com/sm/1", elem)

	if d.SubmodelID != "http://example.com/sm/1" {
		t.Errorf("SubmodelID = %q, want %q", d.SubmodelID, "http://example.com/sm/1")
	}
	if d.MessageTopic != "aas/events" {
		t.Errorf("MessageTopic = %q, want %q", d.MessageTopic, "aas/events")
	}
	if d.MessageBroker != "http://broker.example.com" {
		t.Errorf("MessageBroker = %q, want %q", d.MessageBroker, "http://broker.example.com")
	}
	if d.ObservedIDShortPath != "P" {
		t.Errorf("ObservedIDShortPath = %q, want %q", d.ObservedIDShortPath, "P")
	}
	if d.ObservableSemanticID == nil || *d.ObservableSemanticID != semID {
		t.Errorf("ObservableSemanticID = %v, want %q", d.ObservableSemanticID, semID)
	}
	if d.ObservedSemanticID != nil {
		t.Errorf("ObservedSemanticID = %v, want nil", d.ObservedSemanticID)
	}
}

func TestElementToDiscovered_WithObservedSemanticID(t *testing.T) {
	obsSemID := "https://admin-shell.io/IDTA/observed"
	elem := map[string]any{
		"idShort": "BEE_2",
		"observed": map[string]any{
			"keys": []any{
				map[string]any{"type": "Submodel", "value": "http://example.com/sm/1"},
				map[string]any{"type": "Property", "value": "P"},
			},
			"referredSemanticId": map[string]any{
				"keys": []any{
					map[string]any{"type": "GlobalReference", "value": obsSemID},
				},
			},
		},
	}

	d := elementToDiscovered("http://example.com/sm/2", elem)

	if d.ObservedSemanticID == nil {
		t.Fatal("expected ObservedSemanticID, got nil")
	}
	if *d.ObservedSemanticID != obsSemID {
		t.Errorf("ObservedSemanticID = %q, want %q", *d.ObservedSemanticID, obsSemID)
	}
}

func TestElementToDiscovered_MessageBrokerString(t *testing.T) {
	elem := map[string]any{
		"idShort":      "BEE_3",
		"messageTopic": "aas/events",
		"messageBroker": "http://broker.example.com",
	}
	d := elementToDiscovered("sm1", elem)
	if d.MessageBroker != "http://broker.example.com" {
		t.Errorf("MessageBroker = %q, want %q", d.MessageBroker, "http://broker.example.com")
	}
}

func TestElementToDiscovered_Minimal(t *testing.T) {
	elem := map[string]any{"idShort": "minimal"}
	d := elementToDiscovered("sm1", elem)
	if d.SubmodelID != "sm1" {
		t.Errorf("SubmodelID = %q", d.SubmodelID)
	}
	if d.ObservedIDShortPath != "" {
		t.Errorf("unexpected ObservedIDShortPath: %q", d.ObservedIDShortPath)
	}
	if d.ObservableSemanticID != nil {
		t.Errorf("unexpected ObservableSemanticID: %v", d.ObservableSemanticID)
	}
}
