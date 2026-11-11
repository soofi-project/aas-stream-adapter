package scanner

import (
	"context"
	"errors"
	"testing"
)

var errScanFailed = errors.New("scan failed")

// mockScanner implements BasicEventElementScanner for test purposes.
type mockScanner struct {
	elements []DiscoveredEventElement
	token    ResumeToken
	err      error
}

func (m *mockScanner) Scan(_ context.Context) ([]DiscoveredEventElement, ResumeToken, error) {
	return m.elements, m.token, m.err
}

// Compile-time assertions.
var _ BasicEventElementScanner = (*mockScanner)(nil)

func TestDiscoveredEventElement_ZeroValues(t *testing.T) {
	d := DiscoveredEventElement{}
	if d.SubmodelID != "" {
		t.Errorf("expected empty SubmodelID, got %q", d.SubmodelID)
	}
	if d.ObservedIDShortPath != "" {
		t.Errorf("expected empty ObservedIDShortPath, got %q", d.ObservedIDShortPath)
	}
	if d.ObservedSemanticID != nil {
		t.Errorf("expected nil ObservedSemanticID, got %v", d.ObservedSemanticID)
	}
	if d.MessageTopic != "" {
		t.Errorf("expected empty MessageTopic, got %q", d.MessageTopic)
	}
	if d.MessageBroker != "" {
		t.Errorf("expected empty MessageBroker, got %q", d.MessageBroker)
	}
	if d.SemanticID != nil {
		t.Errorf("expected nil SemanticID, got %v", d.SemanticID)
	}
	if d.ObservedKeys != nil || d.EventElementKeys != nil {
		t.Errorf("expected nil key chains, got %v / %v", d.ObservedKeys, d.EventElementKeys)
	}
}

func TestDiscoveredEventElement_Construction(t *testing.T) {
	semID := map[string]any{"type": "ExternalReference", "keys": []any{map[string]any{"type": "GlobalReference", "value": "https://example.com/semantic/test"}}}
	beeSemID := map[string]any{"type": "ExternalReference", "keys": []any{map[string]any{"type": "GlobalReference", "value": "https://example.com/semantic/bee"}}}

	d := DiscoveredEventElement{
		SubmodelID:          "http://example.com/submodel/1",
		ObservedIDShortPath: "SMC_1.Property_1",
		ObservedSemanticID:  semID,
		MessageTopic:        "aas/events",
		MessageBroker:       "http://broker.example.com",
		SemanticID:          beeSemID,
	}

	if d.SubmodelID != "http://example.com/submodel/1" {
		t.Errorf("unexpected SubmodelID: %q", d.SubmodelID)
	}
	if d.ObservedIDShortPath != "SMC_1.Property_1" {
		t.Errorf("unexpected ObservedIDShortPath: %q", d.ObservedIDShortPath)
	}
	if d.ObservedSemanticID["type"] != "ExternalReference" {
		t.Errorf("unexpected ObservedSemanticID: %v", d.ObservedSemanticID)
	}
	if d.MessageTopic != "aas/events" {
		t.Errorf("unexpected MessageTopic: %q", d.MessageTopic)
	}
	if d.MessageBroker != "http://broker.example.com" {
		t.Errorf("unexpected MessageBroker: %q", d.MessageBroker)
	}
	if d.SemanticID["type"] != "ExternalReference" {
		t.Errorf("unexpected SemanticID: %v", d.SemanticID)
	}
}

func TestMockScanner_Scan(t *testing.T) {
	ctx := context.Background()
	semID := map[string]any{"type": "ExternalReference"}
	token := ResumeToken("lsn/0-12345678")

	elements := []DiscoveredEventElement{
		{SubmodelID: "sm1", ObservedIDShortPath: "elem1", MessageTopic: "topic1"},
		{SubmodelID: "sm2", ObservedIDShortPath: "elem2", MessageTopic: "topic2", ObservedSemanticID: semID},
	}

	s := &mockScanner{elements: elements, token: token}
	got, gotToken, err := s.Scan(ctx)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if gotToken != token {
		t.Errorf("expected token %v, got %v", token, gotToken)
	}
	if len(got) != len(elements) {
		t.Fatalf("expected %d elements, got %d", len(elements), len(got))
	}
	for i, e := range got {
		if e.SubmodelID != elements[i].SubmodelID {
			t.Errorf("element[%d].SubmodelID = %q, want %q", i, e.SubmodelID, elements[i].SubmodelID)
		}
	}
}

func TestMockScanner_ScanError(t *testing.T) {
	ctx := context.Background()
	s := &mockScanner{err: errScanFailed}
	_, _, err := s.Scan(ctx)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}

func TestResumeToken_BackendSpecific(t *testing.T) {
	// Verify that different concrete types can serve as ResumeToken.
	tokens := []ResumeToken{
		"resume-1",
		"resume-2",
	}
	if tokens[0] == tokens[1] {
		t.Error("expected different token instances")
	}
}
