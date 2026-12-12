//go:build integration

package matrix

import (
	"fmt"
	"testing"
)

// These pin the helpers that let the keyless transports reuse the Kafka
// cells' assertions. They need no containers.

func eventBody(changeType string, keys ...[2]string) []byte {
	ks := ""
	for i, k := range keys {
		if i > 0 {
			ks += ","
		}
		ks += fmt.Sprintf(`{"type":%q,"value":%q}`, k[0], k[1])
	}
	return []byte(fmt.Sprintf(`{"changeType":"x/%s","observableReference":{"type":"ModelReference","keys":[%s]}}`, changeType, ks))
}

func TestEventKeyFromPayload(t *testing.T) {
	sm := "https://example.com/sm/a"
	tests := []struct {
		name    string
		body    []byte
		want    string
		wantErr bool
	}{
		{"whole submodel", eventBody("Updated", [2]string{"Submodel", sm}), sm, false},
		{"element", eventBody("Updated", [2]string{"Submodel", sm}, [2]string{"Property", "Prop1"}), sm + "/Prop1", false},
		{"no keys", eventBody("Updated"), "", true},
		{"not json", []byte("checkpoint"), "", true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := eventKeyFromPayload(tc.body)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tc.wantErr)
			}
			if got != tc.want {
				t.Errorf("key = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestCountSubmodelEvents(t *testing.T) {
	sm := "https://example.com/sm/a"
	evs := []adapterEvent{
		{key: sm},
		{key: sm + "/Prop1"},
		{key: sm + "-barrier-1"},
		{key: sm + "-barrier-1/BP"},
		{key: "https://example.com/sm/b"},
	}
	if got := countSubmodelEvents(evs, sm); got != 2 {
		t.Errorf("countSubmodelEvents = %d, want 2 (the barrier sibling must not count)", got)
	}
	if got := countEventKey(evs, sm); got != 1 {
		t.Errorf("countEventKey = %d, want 1", got)
	}
}

func TestMutateEventPicksByContent(t *testing.T) {
	sm := [2]string{"Submodel", "https://example.com/sm/a"}
	created := adapterEvent{key: sm[1], body: eventBody("Created", sm)}
	updated := adapterEvent{key: sm[1], body: eventBody("Updated", sm)}

	// The pick is by content, so the order of the two must not matter.
	for _, order := range [][]adapterEvent{{created, updated}, {updated, created}} {
		if got := mutateEvent(order, 2); string(got.body) != string(updated.body) {
			t.Errorf("mutateEvent(%d events) picked %s, want the updated event", len(order), got.body)
		}
	}
	// Two created events: the second comes back, and the changeType
	// assertion then reports the wrong lifecycle.
	if got := mutateEvent([]adapterEvent{created, created}, 2); string(got.body) != string(created.body) {
		t.Errorf("mutateEvent(created, created) = %s", got.body)
	}
	if got := mutateEvent([]adapterEvent{updated}, 1); string(got.body) != string(updated.body) {
		t.Errorf("mutateEvent single = %s", got.body)
	}
}
