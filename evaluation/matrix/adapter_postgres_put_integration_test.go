//go:build integration

package matrix

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

// TestAdapterPostgresAASPut proves that a PUT on an existing shell, which
// BaSyx Go implements as a delete plus an insert of a new row in one
// transaction, is reported as exactly one Updated event with a payload — not
// as a delete (the shell still exists).
func TestAdapterPostgresAASPut(t *testing.T) {
	ctx := context.Background()
	in := startPostgresInfra(ctx, t)

	const (
		topic   = "matrix-adapter-postgres-aas-put"
		cpTopic = "matrix-adapter-postgres-aas-put-cp"
	)
	createKafkaTopic(t, in.brokers, topic)
	createKafkaTopic(t, in.brokers, cpTopic)

	bin := buildAdapter(ctx, t)
	p := startPostgresAdapter(ctx, t, bin, in, "aas", topic, cpTopic)
	api := NewBasyxAPI(in.basyxURL)

	shellID := fmt.Sprintf("https://example.com/shell/matrix-aas-put-%d", time.Now().UnixNano())
	shell := func(idShort string) map[string]any {
		return map[string]any{
			"modelType":        "AssetAdministrationShell",
			"id":               shellID,
			"idShort":          idShort,
			"assetInformation": map[string]any{"assetKind": "Instance"},
		}
	}
	eventually(t, 60*time.Second, func() error {
		if p.hasExited() {
			t.Fatalf("adapter exited before the test completed\nstderr: %s", p.stderrForDiagnostics())
		}
		return api.CreateShell(shell("Before"))
	})
	pickNthEventByKey(ctx, t, in.brokers, topic, shellID, 1, 30*time.Second)

	// Second create of the same id falls back to PUT.
	if err := api.CreateShell(shell("After")); err != nil {
		t.Fatalf("PUT shell: %v", err)
	}
	msg := pickNthEventByKey(ctx, t, in.brokers, topic, shellID, 2, 30*time.Second)

	payload := decodePayload(t, msg)
	if !strings.HasSuffix(payload.ChangeType, "/Updated") {
		t.Errorf("changeType = %q, want suffix /Updated\nstderr: %s", payload.ChangeType, p.stderrForDiagnostics())
	}
	if payload.Payload == nil {
		t.Errorf("payload is nil, want the shell read back after the PUT")
	}
	if n := countKey(drainKafkaMessages(ctx, in.brokers, topic, 1*time.Second), shellID); n != 2 {
		t.Errorf("events with key %s = %d, want exactly 2 (create, PUT)", shellID, n)
	}
}

// TestAdapterPostgresConceptDescriptionPut is the concept description
// counterpart: the primary key is the business id, so the PUT deletes and
// re-inserts the same id.
func TestAdapterPostgresConceptDescriptionPut(t *testing.T) {
	ctx := context.Background()
	in := startPostgresInfra(ctx, t)

	const (
		topic   = "matrix-adapter-postgres-cd-put"
		cpTopic = "matrix-adapter-postgres-cd-put-cp"
	)
	createKafkaTopic(t, in.brokers, topic)
	createKafkaTopic(t, in.brokers, cpTopic)

	bin := buildAdapter(ctx, t)
	p := startPostgresAdapter(ctx, t, bin, in, "conceptdescription", topic, cpTopic)
	api := NewBasyxAPI(in.basyxURL)

	cdID := fmt.Sprintf("https://example.com/cd/matrix-cd-put-%d", time.Now().UnixNano())
	cd := func(idShort string) map[string]any {
		return map[string]any{"modelType": "ConceptDescription", "id": cdID, "idShort": idShort}
	}
	eventually(t, 60*time.Second, func() error {
		if p.hasExited() {
			t.Fatalf("adapter exited before the test completed\nstderr: %s", p.stderrForDiagnostics())
		}
		return api.CreateConceptDescription(cd("Before"))
	})
	pickNthEventByKey(ctx, t, in.brokers, topic, cdID, 1, 30*time.Second)

	if err := api.CreateConceptDescription(cd("After")); err != nil {
		t.Fatalf("PUT concept description: %v", err)
	}
	msg := pickNthEventByKey(ctx, t, in.brokers, topic, cdID, 2, 30*time.Second)

	payload := decodePayload(t, msg)
	if !strings.HasSuffix(payload.ChangeType, "/Updated") {
		t.Errorf("changeType = %q, want suffix /Updated\nstderr: %s", payload.ChangeType, p.stderrForDiagnostics())
	}
	if payload.Payload == nil {
		t.Errorf("payload is nil, want the concept description read back after the PUT")
	}
	if n := countKey(drainKafkaMessages(ctx, in.brokers, topic, 1*time.Second), cdID); n != 2 {
		t.Errorf("events with key %s = %d, want exactly 2 (create, PUT)", cdID, n)
	}
}
