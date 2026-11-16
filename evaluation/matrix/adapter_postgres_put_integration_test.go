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

	// A real delete afterwards is still reported as a delete.
	if err := api.DeleteShell(shellID); err != nil {
		t.Fatalf("DELETE shell: %v", err)
	}
	del := decodePayload(t, pickNthEventByKey(ctx, t, in.brokers, topic, shellID, 3, 30*time.Second))
	if !strings.HasSuffix(del.ChangeType, "/Deleted") {
		t.Errorf("changeType after DELETE = %q, want suffix /Deleted", del.ChangeType)
	}
	if n := countKey(drainKafkaMessages(ctx, in.brokers, topic, 1*time.Second), shellID); n != 3 {
		t.Errorf("events with key %s = %d, want exactly 3 (create, PUT, DELETE)", shellID, n)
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

	// A real delete afterwards is still reported as a delete.
	if err := api.DeleteConceptDescription(cdID); err != nil {
		t.Fatalf("DELETE concept description: %v", err)
	}
	del := decodePayload(t, pickNthEventByKey(ctx, t, in.brokers, topic, cdID, 3, 30*time.Second))
	if !strings.HasSuffix(del.ChangeType, "/Deleted") {
		t.Errorf("changeType after DELETE = %q, want suffix /Deleted", del.ChangeType)
	}
	if n := countKey(drainKafkaMessages(ctx, in.brokers, topic, 1*time.Second), cdID); n != 3 {
		t.Errorf("events with key %s = %d, want exactly 3 (create, PUT, DELETE)", cdID, n)
	}
}

// TestAdapterPostgresSubmodelLifecycle runs create, PUT, PUT again and delete on
// one submodel: Created, Updated, Updated, Deleted, each exactly once under the
// bare submodel key.
func TestAdapterPostgresSubmodelLifecycle(t *testing.T) {
	ctx := context.Background()
	in := startPostgresInfra(ctx, t)

	const (
		topic   = "matrix-adapter-postgres-sm-life"
		cpTopic = "matrix-adapter-postgres-sm-life-cp"
	)
	createKafkaTopic(t, in.brokers, topic)
	createKafkaTopic(t, in.brokers, cpTopic)

	bin := buildAdapter(ctx, t)
	p := startPostgresAdapter(ctx, t, bin, in, "submodel", topic, cpTopic)
	api := NewBasyxAPI(in.basyxURL)

	smID := fmt.Sprintf("https://example.com/sm/matrix-sm-life-%d", time.Now().UnixNano())
	submodel := func(idShort string) map[string]any {
		return map[string]any{
			"modelType": "Submodel",
			"id":        smID,
			"idShort":   idShort,
			"submodelElements": []map[string]any{
				{"modelType": "Property", "idShort": "Prop", "valueType": "xs:string", "value": idShort},
			},
		}
	}
	eventually(t, 60*time.Second, func() error {
		if p.hasExited() {
			t.Fatalf("adapter exited before the test completed\nstderr: %s", p.stderrForDiagnostics())
		}
		return api.CreateSubmodel(submodel("One"))
	})
	wantSuffix := []string{"/Created", "/Updated", "/Updated", "/Deleted"}
	step := []func() error{
		nil,
		func() error { return api.CreateSubmodel(submodel("Two")) },
		func() error { return api.CreateSubmodel(submodel("Three")) },
		func() error { return api.DeleteSubmodel(smID) },
	}
	for i, suffix := range wantSuffix {
		if step[i] != nil {
			if err := step[i](); err != nil {
				t.Fatalf("step %d: %v", i, err)
			}
		}
		got := decodePayload(t, pickNthEventByKey(ctx, t, in.brokers, topic, smID, i+1, 30*time.Second))
		if !strings.HasSuffix(got.ChangeType, suffix) {
			t.Errorf("event %d: changeType = %q, want suffix %s\nstderr: %s", i+1, got.ChangeType, suffix, p.stderrForDiagnostics())
		}
	}
	if n := countKey(drainKafkaMessages(ctx, in.brokers, topic, 1*time.Second), smID); n != len(wantSuffix) {
		t.Errorf("events with key %s = %d, want exactly %d", smID, n, len(wantSuffix))
	}
}

// TestAdapterPostgresPutWhileAdapterIsDown proves the backlog path: a PUT
// committed while the adapter is stopped is read from the retained WAL after
// the restart and reported as one Updated, not as a delete. This is what a
// BaSyx Go restart does to every preconfigured entity.
func TestAdapterPostgresPutWhileAdapterIsDown(t *testing.T) {
	ctx := context.Background()
	in := startPostgresInfra(ctx, t)

	const (
		topic   = "matrix-adapter-postgres-aas-down"
		cpTopic = "matrix-adapter-postgres-aas-down-cp"
	)
	createKafkaTopic(t, in.brokers, topic)
	createKafkaTopic(t, in.brokers, cpTopic)

	bin := buildAdapter(ctx, t)
	first := startPostgresAdapter(ctx, t, bin, in, "aas", topic, cpTopic)
	api := NewBasyxAPI(in.basyxURL)

	shellID := fmt.Sprintf("https://example.com/shell/matrix-aas-down-%d", time.Now().UnixNano())
	shell := func(idShort string) map[string]any {
		return map[string]any{
			"modelType":        "AssetAdministrationShell",
			"id":               shellID,
			"idShort":          idShort,
			"assetInformation": map[string]any{"assetKind": "Instance"},
		}
	}
	eventually(t, 60*time.Second, func() error {
		if first.hasExited() {
			t.Fatalf("adapter exited before the test completed\nstderr: %s", first.stderrForDiagnostics())
		}
		return api.CreateShell(shell("Before"))
	})
	pickNthEventByKey(ctx, t, in.brokers, topic, shellID, 1, 30*time.Second)

	// Stop the first adapter, PUT while nothing is listening, start a second one.
	first.cancel()
	eventually(t, 30*time.Second, func() error {
		if !first.hasExited() {
			return fmt.Errorf("adapter still running")
		}
		return nil
	})
	if err := api.CreateShell(shell("While down")); err != nil {
		t.Fatalf("PUT shell while down: %v", err)
	}
	second := startPostgresAdapter(ctx, t, bin, in, "aas", topic, cpTopic)

	// The resume point is inclusive, so the first create may be replayed
	// (at-least-once); what matters is that an Updated with a payload arrives.
	var updated *idtaPayload
	eventually(t, 60*time.Second, func() error {
		for _, m := range drainKafkaMessages(ctx, in.brokers, topic, 1*time.Second) {
			if string(m.Key) != shellID {
				continue
			}
			if got := decodePayload(t, m); strings.HasSuffix(got.ChangeType, "/Updated") {
				updated = &got
				return nil
			}
		}
		return fmt.Errorf("no Updated event for %s yet", shellID)
	})
	if updated.Payload == nil {
		t.Errorf("payload is nil, want the shell as it is after the PUT\nstderr: %s", second.stderrForDiagnostics())
	}
	for _, m := range drainKafkaMessages(ctx, in.brokers, topic, 1*time.Second) {
		if string(m.Key) == shellID && strings.HasSuffix(decodePayload(t, m).ChangeType, "/Deleted") {
			t.Errorf("a Deleted event was emitted for a shell that still exists")
		}
	}
}
