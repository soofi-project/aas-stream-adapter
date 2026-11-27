//go:build integration

package main

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// modeBEE is a BasicEventElement observing PropA of smID on topic.
func modeBEE(smID, idShort, direction, state, topic string) map[string]any {
	return map[string]any{
		"modelType": "BasicEventElement",
		"idShort":   idShort,
		"observed": map[string]any{"type": "ModelReference", "keys": []any{
			map[string]any{"type": "Submodel", "value": smID},
			map[string]any{"type": "Property", "value": "PropA"},
		}},
		"direction":    direction,
		"state":        state,
		"messageTopic": topic,
	}
}

// sourcesOf decodes the messages and returns the idShort path of each
// event's source BasicEventElement, in stream order.
func sourcesOf(t *testing.T, msgs [][]byte) []string {
	t.Helper()
	out := make([]string, 0, len(msgs))
	for i, raw := range msgs {
		var p event.IDTAEventPayload
		if err := json.Unmarshal(raw, &p); err != nil {
			t.Fatalf("decode message %d: %v", i, err)
		}
		if p.Source == nil {
			t.Fatalf("message %d has no source", i)
		}
		out = append(out, event.ObservableReferenceID(p.Source))
	}
	return out
}

// A BasicEventElement with state=off or direction=input emits nothing, end to
// end against BaSyx Go: three BEEs observe one property on one topic, only the
// output/on one produces events. Switching the off BEE on (while the bridge
// is down) takes effect after the restart's startup scan, and the input BEE
// stays silent throughout.
func TestBridgePostgresSkipsInactiveBEEs(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()

	st := itest.StartBasyxGoStack(ctx, t)
	const smID, topic = "urn:sm:bridge-mode", "bee.itest.mode"
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(st.API.CreateSubmodel(map[string]any{
		"modelType": "Submodel", "id": smID, "idShort": "ModeTest",
		"submodelElements": []any{
			itest.GoProperty("PropA", "v0"),
			modeBEE(smID, "EventOn", "output", "on", topic),
			modeBEE(smID, "EventOff", "output", "off", topic),
			modeBEE(smID, "EventIn", "input", "on", topic),
		},
	}))
	pool, err := pgxpool.New(ctx, st.Primary.QueryURI)
	must(err)
	defer pool.Close()
	natsURL := itest.StartNATS(ctx, t)

	t.Setenv("INDEX_CHECKPOINT_PATH", filepath.Join(t.TempDir(), "index-checkpoint"))
	cfg := bridgePostgresConfig(st, st.ReplicaURI, natsURL, "bridge-mode-itest")
	stop, errCh := startBridge(ctx, t, cfg)
	awaitSlotExists(ctx, t, pool, bridgeSlot, 120*time.Second)

	// Two commits in a row. Each commit's routed events are published before
	// the next commit's, so if an inactive BEE emitted for the first patch,
	// its event would be among the first two messages.
	must(st.API.PatchValue(smID, "PropA", "v1"))
	must(st.API.PatchValue(smID, "PropA", "v2"))
	got := sourcesOf(t, collectNATSMessages(t, natsURL, topic, 2, 90*time.Second))
	for _, s := range got {
		if s != smID+"/EventOn" {
			t.Fatalf("sources = %v, want only EventOn", got)
		}
	}
	awaitBridgeStop(t, stop, errCh)

	// Switch EventOff on while the bridge is down, then restart. BaSyx Go
	// 1.1.5 rejects a PUT of a BasicEventElement with state "on" ("Missing
	// Field 'State'", observed, see the knowledge note), so the element is
	// deleted and re-created. Neither write touches PropA, so neither emits.
	must(st.API.DeleteElement(smID, "EventOff"))
	must(st.API.CreateElement(smID, "", modeBEE(smID, "EventOff", "output", "on", topic)))
	stop, errCh = startBridge(ctx, t, cfg)

	must(st.API.PatchValue(smID, "PropA", "v3"))
	msgs := collectNATSMessages(t, natsURL, topic, 4, 120*time.Second)
	got = sourcesOf(t, msgs)
	seen := map[string]int{}
	for _, s := range got[2:] {
		seen[s]++
	}
	if seen[smID+"/EventOn"] != 1 || seen[smID+"/EventOff"] != 1 || len(got) != 4 {
		t.Errorf("after switching EventOff on: sources %v, want EventOn and EventOff once each for the third patch", got)
	}
	for _, s := range got {
		if s == smID+"/EventIn" {
			t.Errorf("the direction=input BEE emitted: %v", got)
		}
	}
	if n, err := streamMessageCount(natsURL, topic); err != nil || n != 4 {
		t.Errorf("topic carries %d messages (err %v), want 4", n, err)
	}
	awaitBridgeStop(t, stop, errCh)
}
