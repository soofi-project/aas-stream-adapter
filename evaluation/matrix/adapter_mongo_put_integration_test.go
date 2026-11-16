//go:build integration

package matrix

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// mongoPutCase drives create, PUT, DELETE on one entity type through the MongoDB
// adapter and returns the change types seen for the entity key, in order.
func mongoPutChangeTypes(t *testing.T, entity, collection, topic string,
	create func(api *BasyxAPI) error, put func(api *BasyxAPI) error, del func(api *BasyxAPI) error, key string) []string {
	t.Helper()
	ctx := context.Background()
	in := startInfra(ctx, t)
	cpTopic := topic + "-cp"
	createKafkaTopic(t, in.brokers, topic)
	createKafkaTopic(t, in.brokers, cpTopic)

	bin := buildAdapter(ctx, t)
	marker := filepath.Join(t.TempDir(), "ready")
	p := startAdapterSink(ctx, t, bin, in, map[string]string{
		"SOURCE_ENTITY":     entity,
		"SOURCE_COLLECTION": collection,
		"SINK_TYPE":         "kafka",
		"SINK_URL":          in.brokers,
		"SINK_TOPIC":        topic,
		"CHECKPOINT_TYPE":   "kafka",
		"CHECKPOINT_TOPIC":  cpTopic,
		"READY_FILE":        marker,
	})
	api := NewBasyxAPI(in.basyxURL)

	// The adapter writes the marker once its change stream is open: no warm-up
	// writes needed.
	eventually(t, 120*time.Second, func() error {
		if p.hasExited() {
			t.Fatalf("adapter exited before it became ready\nstderr: %s", p.stderrForDiagnostics())
		}
		if _, err := os.Stat(marker); err != nil {
			return err
		}
		return nil
	})

	if err := create(api); err != nil {
		t.Fatalf("create: %v", err)
	}
	pickNthEventByKey(ctx, t, in.brokers, topic, key, 1, 30*time.Second)
	if err := put(api); err != nil {
		t.Fatalf("PUT: %v", err)
	}
	time.Sleep(3 * time.Second)
	if err := del(api); err != nil {
		t.Fatalf("DELETE: %v", err)
	}
	time.Sleep(3 * time.Second)

	var types []string
	for _, m := range drainKafkaMessages(ctx, in.brokers, topic, 2*time.Second) {
		if string(m.Key) == key {
			ct := decodePayload(t, m).ChangeType
			types = append(types, ct[strings.LastIndex(ct, "/")+1:])
		}
	}
	t.Logf("%s events for %s: %v", entity, key, types)
	return types
}

func TestAdapterMongoShellPut(t *testing.T) {
	id := fmt.Sprintf("https://example.com/shell/mongo-put-%d", time.Now().UnixNano())
	shell := func(idShort string) map[string]any {
		return map[string]any{"modelType": "AssetAdministrationShell", "id": id, "idShort": idShort,
			"assetInformation": map[string]any{"assetKind": "Instance"}}
	}
	types := mongoPutChangeTypes(t, "aas", "aas-repo", "matrix-mongo-shell-put",
		func(a *BasyxAPI) error { return a.CreateShell(shell("Before")) },
		func(a *BasyxAPI) error { return a.CreateShell(shell("After")) },
		func(a *BasyxAPI) error { return a.DeleteShell(id) }, id)
	assertPutLifecycle(t, types)
}

func TestAdapterMongoConceptDescriptionPut(t *testing.T) {
	id := fmt.Sprintf("https://example.com/cd/mongo-put-%d", time.Now().UnixNano())
	cd := func(idShort string) map[string]any {
		return map[string]any{"modelType": "ConceptDescription", "id": id, "idShort": idShort}
	}
	types := mongoPutChangeTypes(t, "conceptdescription", "cd-repo", "matrix-mongo-cd-put",
		func(a *BasyxAPI) error { return a.CreateConceptDescription(cd("Before")) },
		func(a *BasyxAPI) error { return a.CreateConceptDescription(cd("After")) },
		func(a *BasyxAPI) error { return a.DeleteConceptDescription(id) }, id)
	assertPutLifecycle(t, types)
}

// assertPutLifecycle wants Created, then Updated for the PUT, then Deleted for the
// real delete: a PUT must never surface as a delete.
func assertPutLifecycle(t *testing.T, types []string) {
	t.Helper()
	want := []string{"Created", "Updated", "Deleted"}
	if len(types) != len(want) {
		t.Fatalf("change types = %v, want %v", types, want)
	}
	for i := range want {
		if types[i] != want[i] {
			t.Errorf("event %d = %s, want %s (all: %v)", i+1, types[i], want[i], types)
		}
	}
}
