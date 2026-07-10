//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/submodel"
)

// TestBasyxSubmodelElementUpdate proves the #103 pre-image scenario end to
// end against a real BaSyx server: the adapter starts BEFORE the submodel
// collection exists (BaSyx creates it lazily), so pre-image activation must
// create the collection itself. A subsequent single-property update through
// the BaSyx REST API must then arrive at the sink as a differential
// SmeUpdated event — the payload carries only the changed element and the
// ObservableReference points at the element, not the whole submodel (#86).
func TestBasyxSubmodelElementUpdate(t *testing.T) {
	ctx := context.Background()
	nw := itest.StartNetwork(ctx, t)
	mongoURI := itest.StartMongoNetworked(ctx, t, nw)
	brokers := itest.StartKafka(ctx, t)
	basyxURL := itest.StartBasyxEnvironment(ctx, t, nw)

	const (
		eventTopic = "basyx-sme-update"
		cpTopic    = "basyx-sme-update-cp"
		smID       = "https://example.com/sm/basyx-sme-update"
	)
	itest.CreateTopic(t, brokers, eventTopic, 1)

	// The source is built while the submodel-repo collection does not exist
	// yet (BaSyx has not written anything): EnablePreImages must take the
	// create-collection path and still activate pre-images (#103).
	source, err := submodel.New(ctx, submodel.Config{
		URI:            mongoURI,
		DatabaseName:   itest.BasyxDatabase,
		CollectionName: itest.BasyxSubmodelCollection,
	})
	if err != nil {
		t.Fatalf("build submodel source: %v", err)
	}
	p := startPipelineWithSource(ctx, t, source, brokers, eventTopic, cpTopic)

	// Warm up the live tail (see TestBasyxContract for the rationale).
	itest.Eventually(t, 120*time.Second, func() error {
		select {
		case err := <-p.errCh:
			return fmt.Errorf("pipeline exited before warmup completed: %v", err)
		default:
		}
		warmupID := fmt.Sprintf("%s-warmup-%d", smID, time.Now().UnixNano())
		if err := itest.CreateViaBasyx(basyxURL, "/submodels", warmupID, []byte(smeUpdateSubmodelBody(warmupID))); err != nil {
			return fmt.Errorf("warmup create via basyx: %w", err)
		}
		_, err := itest.TryReadOneKafkaMessage(brokers, eventTopic, time.Second)
		return err
	})

	// Create the target submodel and wait for its Created event, then drain
	// so the next message on the topic is the update's.
	if err := itest.CreateViaBasyx(basyxURL, "/submodels", smID, []byte(smeUpdateSubmodelBody(smID))); err != nil {
		t.Fatalf("create submodel via basyx: %v", err)
	}
	itest.FindKafkaMessageByKey(t, brokers, eventTopic, smID, 30*time.Second)
	itest.DrainKafkaMessages(t, brokers, eventTopic, 3*time.Second)

	// Change a single property value through the BaSyx value-only API.
	encID := base64.URLEncoding.EncodeToString([]byte(smID))
	patchURL := basyxURL + "/submodels/" + encID + "/submodel-elements/BatteryLevel/$value"
	req, err := http.NewRequestWithContext(ctx, http.MethodPatch, patchURL, bytes.NewReader([]byte(`"77"`)))
	if err != nil {
		t.Fatalf("build PATCH request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("PATCH %s: %v", patchURL, err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK {
		t.Fatalf("PATCH %s: status %d", patchURL, resp.StatusCode)
	}

	// The update must arrive as exactly one differential SmeUpdated: element
	// payload only, element-level ObservableReference — not a whole-entity
	// SmUpdated (#103). The drain reads the topic from the beginning, so the
	// assertions count by key: the element-path key must appear exactly once
	// (the differential update) and the bare submodel-id key exactly once
	// (the create) — a second bare-id message would be a whole-entity
	// fallback SmUpdated.
	const updateKey = smID + "/BatteryLevel"
	var msgs []kafkago.Message
	itest.Eventually(t, 60*time.Second, func() error {
		msgs = itest.DrainKafkaMessages(t, brokers, eventTopic, 2*time.Second)
		if countKey(msgs, updateKey) == 0 {
			return fmt.Errorf("no differential event for property update yet (keys: %v)", keysOf(msgs))
		}
		return nil
	})
	if n := countKey(msgs, updateKey); n != 1 {
		t.Fatalf("differential update delivered %d times, want exactly 1 (keys: %v)", n, keysOf(msgs))
	}
	if n := countKey(msgs, smID); n != 1 {
		t.Fatalf("bare submodel-id key delivered %d times, want exactly 1 (create only, no whole-entity fallback; keys: %v)", n, keysOf(msgs))
	}

	var updateMsg kafkago.Message
	for _, m := range msgs {
		if string(m.Key) == updateKey {
			updateMsg = m
		}
	}
	var payload event.IDTAEventPayload
	if err := json.Unmarshal(updateMsg.Value, &payload); err != nil {
		t.Fatalf("decode IDTA payload: %v", err)
	}
	if !strings.HasSuffix(payload.SourceSemanticID, "/Updated") {
		t.Errorf("SourceSemanticID = %q, want the Updated change-type IRI", payload.SourceSemanticID)
	}
	keys, _ := payload.ObservableReference["keys"].([]any)
	wantKeys := []struct{ typ, val string }{
		{"Submodel", smID},
		{"SubmodelElement", "BatteryLevel"},
	}
	if len(keys) != len(wantKeys) {
		t.Fatalf("ObservableReference keys = %+v, want [Submodel:%s, SubmodelElement:BatteryLevel]", keys, smID)
	}
	for i, want := range wantKeys {
		key, _ := keys[i].(map[string]any)
		if key["type"] != want.typ || key["value"] != want.val {
			t.Errorf("ObservableReference key[%d] = %v, want %s:%s", i, key, want.typ, want.val)
		}
	}
	element, ok := payload.Payload.(map[string]any)
	if !ok {
		t.Fatalf("payload is %T, want map[string]any", payload.Payload)
	}
	if element["idShort"] != "BatteryLevel" {
		t.Errorf("payload idShort = %v, want BatteryLevel", element["idShort"])
	}
	if element["value"] != "77" {
		t.Errorf("payload value = %v, want 77", element["value"])
	}
	if _, hasElements := element["submodelElements"]; hasElements {
		t.Error("payload carries submodelElements — whole submodel published instead of the single element")
	}
}

// smeUpdateSubmodelBody builds a submodel with two properties so the test can
// prove that changing one of them publishes only that one.
func smeUpdateSubmodelBody(id string) string {
	return fmt.Sprintf(`{
  "modelType": "Submodel",
  "id": %q,
  "idShort": "SmeUpdateSubmodel",
  "submodelElements": [
    {"modelType":"Property","idShort":"BatteryLevel","valueType":"xs:double","value":"98"},
    {"modelType":"Property","idShort":"Speed","valueType":"xs:double","value":"1.2"}
  ]
}`, id)
}

func keysOf(msgs []kafkago.Message) []string {
	out := make([]string, len(msgs))
	for i, m := range msgs {
		out[i] = string(m.Key)
	}
	return out
}
