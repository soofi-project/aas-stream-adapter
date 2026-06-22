package event

import (
	"testing"
	"time"
)

func TestAasEventType_String(t *testing.T) {
	cases := []struct {
		v    AasEventType
		want string
	}{
		{AasCreated, "AAS_CREATED"},
		{AasUpdated, "AAS_UPDATED"},
		{AasDeleted, "AAS_DELETED"},
		{SmRefAdded, "SM_REF_ADDED"},
		{SmRefDeleted, "SM_REF_DELETED"},
		{AssetInformationSet, "ASSET_INFORMATION_SET"},
		{AasEventType(999), "AAS_UNKNOWN"},
	}
	for _, c := range cases {
		if got := c.v.String(); got != c.want {
			t.Errorf("AasEventType(%d).String() = %q, want %q", c.v, got, c.want)
		}
	}
}

func TestSubmodelEventType_String(t *testing.T) {
	cases := []struct {
		v    SubmodelEventType
		want string
	}{
		{SmCreated, "SM_CREATED"},
		{SmUpdated, "SM_UPDATED"},
		{SmDeleted, "SM_DELETED"},
		{SmeCreated, "SME_CREATED"},
		{SmeUpdated, "SME_UPDATED"},
		{SmeDeleted, "SME_DELETED"},
		{SubmodelEventType(999), "SM_UNKNOWN"},
	}
	for _, c := range cases {
		if got := c.v.String(); got != c.want {
			t.Errorf("SubmodelEventType(%d).String() = %q, want %q", c.v, got, c.want)
		}
	}
}

func TestConceptDescriptionEventType_String(t *testing.T) {
	cases := []struct {
		v    ConceptDescriptionEventType
		want string
	}{
		{CdCreated, "CD_CREATED"},
		{CdUpdated, "CD_UPDATED"},
		{CdDeleted, "CD_DELETED"},
		{ConceptDescriptionEventType(999), "CD_UNKNOWN"},
	}
	for _, c := range cases {
		if got := c.v.String(); got != c.want {
			t.Errorf("ConceptDescriptionEventType(%d).String() = %q, want %q", c.v, got, c.want)
		}
	}
}

func TestEventInterfaceMethods(t *testing.T) {
	ts := time.Date(2026, 6, 16, 12, 30, 0, 0, time.UTC)

	// Use a table of Event values to verify the common interface methods.
	events := []struct {
		name        string
		ev          Event
		wantType    string
		wantOccTime time.Time
	}{
		{"AasEvent", &AasEvent{Type: AasCreated, Timestamp: ts}, "AAS_CREATED", ts},
		{"SubmodelEvent", &SubmodelEvent{Type: SmeUpdated, Timestamp: ts}, "SME_UPDATED", ts},
		{"ConceptDescriptionEvent", &ConceptDescriptionEvent{Type: CdDeleted, Timestamp: ts}, "CD_DELETED", ts},
	}

	for _, c := range events {
		t.Run(c.name, func(t *testing.T) {
			if got := c.ev.ChangeType(); got != c.wantType {
				t.Errorf("%s.ChangeType() = %q, want %q", c.name, got, c.wantType)
			}
			if got := c.ev.OccurredAt(); !got.Equal(c.wantOccTime) {
				t.Errorf("%s.OccurredAt() = %v, want %v", c.name, got, c.wantOccTime)
			}
		})
	}
}
