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

	// Switch EventOff on while the bridge is down, then restart. The element
	// is deleted and re-created rather than PUT: BaSyx Go 1.1.5 rejected a PUT
	// of a BasicEventElement with state "on" ("Missing Field 'State'"), which
	// 1.1.6 accepts (upstream issue https://github.com/eclipse-basyx/basyx-go-components/issues/932). Delete and create work on both. Neither
	// write touches PropA, so neither emits.
	must(st.API.DeleteElement(smID, "EventOff"))
	must(st.API.CreateElement(smID, "", modeBEE(smID, "EventOff", "output", "on", topic)))
	stop, errCh = startBridge(ctx, t, cfg)

	must(st.API.PatchValue(smID, "PropA", "v3"))

	// Identify the third patch's events by value, not by stream position: if
	// the first run stopped between publishing v2 and storing its checkpoint,
	// the restart replays v2 against the current index (EventOff now on),
	// which at-least-once permits. Wait for the v3 pair, then for the stream
	// to go quiet, and judge the whole stream.
	v3Pair := func(ms []modeMsg) bool {
		on, off := 0, 0
		for _, m := range ms {
			if m.value == "v3" && m.source == smID+"/EventOn" {
				on++
			}
			if m.value == "v3" && m.source == smID+"/EventOff" {
				off++
			}
		}
		return on >= 1 && off >= 1
	}
	all := awaitModeMsgs(t, natsURL, topic, v3Pair, 120*time.Second)
	time.Sleep(3 * time.Second) // let any further (wrong) event arrive
	all = awaitModeMsgs(t, natsURL, topic, v3Pair, 30*time.Second)

	count := map[string]int{}
	for _, m := range all {
		if m.source == smID+"/EventIn" {
			t.Errorf("the direction=input BEE emitted: %+v", all)
		}
		if m.value == "v3" {
			count[m.source]++
		}
		if m.source == smID+"/EventOff" && m.value == "v1" {
			t.Errorf("EventOff emitted for v1, a commit routed while it was off: %+v", all)
		}
	}
	if count[smID+"/EventOn"] != 1 || count[smID+"/EventOff"] != 1 || len(count) != 2 {
		t.Errorf("v3 events per source = %v, want EventOn and EventOff once each", count)
	}
	awaitBridgeStop(t, stop, errCh)
}

// modeMsg is one decoded event: its source BEE and the observed value.
type modeMsg struct{ source, value string }

// awaitModeMsgs reads the whole topic until done holds or timeout passes.
func awaitModeMsgs(t *testing.T, url, subject string, done func([]modeMsg) bool, timeout time.Duration) []modeMsg {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		raws, _ := tryCollectNATSMessages(url, subject, 1000, time.Second)
		var ms []modeMsg
		for _, raw := range raws {
			ms = append(ms, decodeModeMsg(t, raw))
		}
		if done(ms) {
			return ms
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out on %q, have %+v", subject, ms)
		}
		time.Sleep(300 * time.Millisecond)
	}
}

func decodeModeMsg(t *testing.T, raw []byte) modeMsg {
	t.Helper()
	var p struct {
		Source  map[string]any `json:"source"`
		Payload map[string]any `json:"payload"`
	}
	if err := json.Unmarshal(raw, &p); err != nil {
		t.Fatalf("decode %s: %v", raw, err)
	}
	if p.Source == nil {
		t.Fatalf("message without source: %s", raw)
	}
	v, _ := p.Payload["value"].(string)
	return modeMsg{source: event.ObservableReferenceID(p.Source), value: v}
}
