package route

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/FriedJannik/aas-go-sdk/jsonization"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// TestSeedEventSubscriptionsIsDiscoverableAndRoutable guards the shipped
// compose seed: the BasicEventElement in
// deploy/compose/aasx/event-subscriptions.json must survive the real
// discovery path (jsonization → DiscoverFromSubmodel → Index) and cause the
// BasicEventElementRouter to route a change of the observed submodel to the
// declared messageTopic. If this test fails, the demo deployment silently
// stops routing.
func TestSeedEventSubscriptionsIsDiscoverableAndRoutable(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "deploy", "compose", "aasx", "event-subscriptions.json"))
	if err != nil {
		t.Fatalf("read seed file: %v", err)
	}
	var env struct {
		Submodels []map[string]any `json:"submodels"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		t.Fatalf("seed file is not valid JSON: %v", err)
	}
	if len(env.Submodels) != 1 {
		t.Fatalf("seed file has %d submodels, want 1", len(env.Submodels))
	}

	sm, err := jsonization.SubmodelFromJsonable(env.Submodels[0])
	if err != nil {
		t.Fatalf("seed submodel does not deserialize via jsonization: %v", err)
	}

	ix := NewIndex()
	ix.SetSubmodel(sm.ID(), DiscoverFromSubmodel(sm))
	if ix.Size() == 0 {
		t.Fatal("no BasicEventElement discovered in the seed submodel")
	}

	r := &BasicEventElementRouter{Index: ix}
	out := routeDests(t, r, &event.SubmodelEvent{
		Type:      event.SmUpdated,
		Submodel:  sm,
		Timestamp: time.Now(),
	})
	if len(out) != 1 {
		t.Fatalf("Route = %v, want 1 routed event", out)
	}
	if out[0].Topic != "events/mir100/batterylevel" {
		t.Errorf("Topic = %q, want events/mir100/batterylevel (the seed's messageTopic)", out[0].Topic)
	}
}
