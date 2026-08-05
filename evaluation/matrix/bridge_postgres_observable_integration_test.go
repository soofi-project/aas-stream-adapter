//go:build integration

package matrix

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

// TestBridgePostgresObservable exercises EVENT_PERSPECTIVE=observable
// end-to-end: bridge (cmd/bridge) + PostgreSQL (BaSyx Go) + NATS, with the
// translation stage (internal/route/perspective.go, #115) live inside the real
// process over a real WAL source.
//
// Story #114 (#115–#117, #119) is unit-tested down to all twelve cases of the
// SPEC matrix, but until #111 no matrix cell ever ran the observable
// perspective against real infrastructure — #110 left it out. This test closes
// that gap. It is deliberately a SUBSET, not a second full catalogue: the
// case matrix is pinned on the unit level, so what is worth paying container
// time for is the evidence that the stage is reached at all, with the paths
// and post-images a live WAL source actually produces.
//
//	S1 — exact match. Both perspectives must look identical; the control.
//	S2 — child inside a container. The case where the perspectives diverge,
//	     and the core assertion of this test (see below).
//	S6 — delete. Exercises the case-10 edge case from
//	     SPEC-observable-perspective-eventing.md.
//
// The core assertion is S2/R2. PostgreSQL collapses the change onto the
// container (root_sme_id, see bridgePostgresExpectations), so the event
// arrives at path "Container" while BEE_R2 observes "Container.Prop1". In
// CHANGE mode observableReference would therefore be
// [Submodel, SubmodelElement:Container] — the actually changed element. In
// OBSERVABLE mode the translation stage must rewrite it to
// [Submodel, SubmodelElement:Container.Prop1] — the registered observable —
// and put the observable extracted from the post-image in the payload
// (case 9). Asserting that difference is the whole point of the cell.
//
// It runs on its OWN stack rather than sharing TestBridgePostgresMatrix's:
// the bridge's two replication slot names are hardcoded (`..._bridge` in
// cmd/bridge/wiring.go, `..._maintainer` in internal/wiring/wiring.go), so two
// bridge processes against one database collide on them.
func TestBridgePostgresObservable(t *testing.T) {
	ctx := context.Background()

	stack := startPostgresStack(ctx, t)
	natsURL := startNATS(ctx, t)

	bin := buildBridge(ctx, t)
	p := startPostgresBridge(ctx, t, bin, stack, natsURL,
		"bridge-pgobs-events", "bridge-pgobs-cp",
		map[string]string{"EVENT_PERSPECTIVE": "observable"})

	api := NewBasyxAPI(stack.basyxURL)

	cell := bridgeCell{name: "bridge-pgobs", expectations: bridgePostgresExpectations}
	bridgeWarmup(t, api, p, natsURL, cell.name)

	for _, id := range []string{"S1", "S2", "S6"} {
		sc := scenarioByID(t, id)
		t.Run(sc.ID+"_"+sc.Name, func(t *testing.T) {
			runBridgeObservableScenario(t, api, p, natsURL, sc, cell)
		})
	}

	t.Run("DedupPerObservableAndDestination", func(t *testing.T) {
		assertObservableDedup(t, api, p, natsURL, cell)
	})
}

// observableExpectation describes one registration level's expected translated
// event in the observable perspective.
type observableExpectation struct {
	// changeType is the lifecycle the SPEC matrix derives for the registered
	// observable, as the trailing segment of sourceSemanticId.
	changeType string
	// observedPath is the registered observable's idShort path; "" means the
	// whole submodel, i.e. a one-key observableReference.
	observedPath string
	// beeIDShort is the registered BasicEventElement, expected in `source`.
	beeIDShort string
	// payloadIDShort is the expected idShort of the payload body. Empty means
	// no payload is expected (deleted lifecycles carry none).
	payloadIDShort string
	// marker, when non-empty, must appear in the raw message. It is what picks
	// the mutation's event out of the seed and trigger traffic sharing the
	// subject; when empty, changeType alone identifies it.
	marker string
}

// bridgeObservableExpectations is the per-scenario, per-level expectation
// table for the observable perspective. R4 is asserted separately (see
// assertWholeSubmodelObservable) because trigger writes also route to it, so
// no cheap predicate isolates the mutation's own event there.
var bridgeObservableExpectations = map[string]map[RegistrationLevel]observableExpectation{
	// Control: exact match, identical in both perspectives.
	"S1": {
		R1ExactElement: {
			changeType: "Updated", observedPath: "Prop1", beeIDShort: "BEE_R1",
			payloadIDShort: "Prop1", marker: `"after"`,
		},
	},
	// The divergence. R2 observes below the (collapsed) change path, so the
	// change is ABOVE the observable — SPEC case 9: the observable is present
	// in the post-image, so it is reported as updated with the observable
	// itself as payload, NOT the container the change arrived on.
	"S2": {
		R2DeepPath: {
			changeType: "Updated", observedPath: "Container.Prop1", beeIDShort: "BEE_R2",
			payloadIDShort: "Prop1", marker: `"after"`,
		},
		R3ParentContainer: {
			changeType: "Updated", observedPath: "Container", beeIDShort: "BEE_R3",
			payloadIDShort: "Container", marker: `"after"`,
		},
	},
	// Delete. The leaf is gone, but PostgreSQL collapses onto the surviving
	// container, so the event arrives as an UPDATE at "Container". For R2 the
	// observable is absent from the post-image — SPEC case 10, the
	// spurious/real-delete edge case: emit deleted, without payload. R3
	// observes the container itself, which was updated.
	"S6": {
		R2DeepPath: {
			changeType: "Deleted", observedPath: "Container.Prop1", beeIDShort: "BEE_R2",
		},
		R3ParentContainer: {
			changeType: "Updated", observedPath: "Container", beeIDShort: "BEE_R3",
			payloadIDShort: "Container",
		},
	},
}

// runBridgeObservableScenario seeds one scenario, mutates it, and asserts the
// translated payloads per registration level.
func runBridgeObservableScenario(t *testing.T, api *BasyxAPI, p *bridgeProc, natsURL string, sc MatrixScenario, cell bridgeCell) {
	t.Helper()

	exp, ok := bridgeObservableExpectations[sc.ID]
	if !ok {
		t.Fatalf("%s: no observable expectation", sc.ID)
	}

	ids := ScenarioIDs{
		SubmodelID: fmt.Sprintf("https://example.com/sm/matrix-%s-%s-%d", cell.name, sc.ID, time.Now().UnixNano()),
	}
	scoped := func(level RegistrationLevel) string { return cell.scopedSubject(sc, level) }

	elements, bees := bridgeScenarioFixture(sc, scoped, fmt.Sprintf("neg-%s-%s", cell.name, sc.ID))
	sm := bridgeSubmodel(ids.SubmodelID, "BridgeObservable_"+sc.ID, elements, bees)
	if err := api.CreateSubmodel(sm); err != nil {
		t.Fatalf("%s: create submodel: %v", sc.ID, err)
	}

	// Same registration barrier as the change-mode cell: trigger until an
	// event routes, proving the maintainer has indexed this submodel's BEEs.
	waitForRoutedTrigger(t, api, natsURL, ids.SubmodelID, "Trigger", scoped(R4WholeSubmodel),
		fmt.Sprintf("%s: seed", sc.ID), p)

	if err := sc.Mutate(api, ids); err != nil {
		t.Fatalf("%s: mutate: %v", sc.ID, err)
	}

	for _, level := range RegistrationLevelOrder {
		e, want := exp[level]
		if !want {
			continue
		}
		subject := scoped(level)
		raw, err := findNATSMessageMatching(natsURL, subject,
			observableMatcher(e), 45*time.Second)
		if err != nil {
			// Errorf, not Fatalf: each level is an independent observation, and
			// one missing event should not hide what the other levels did.
			t.Errorf("%s/%s: no %s event on %q: %v\nmessages seen on the subject:\n%s\nstderr: %s",
				sc.ID, level, e.changeType, subject, err,
				dumpNATSMessages(natsURL, subject), p.stderrForDiagnostics())
			continue
		}
		assertObservablePayload(t, decodePayloadBytes(t, raw), ids.SubmodelID, e,
			fmt.Sprintf("%s/%s", sc.ID, level))
	}

	assertWholeSubmodelObservable(t, p, natsURL, ids.SubmodelID, scoped(R4WholeSubmodel), sc.ID)
}

// observableMatcher builds the predicate that picks e's event out of the seed
// and trigger traffic on the same subject.
func observableMatcher(e observableExpectation) func([]byte) bool {
	return func(raw []byte) bool {
		s := string(raw)
		if !strings.Contains(s, `/`+e.changeType+`"`) {
			return false
		}
		return e.marker == "" || strings.Contains(s, e.marker)
	}
}

// assertObservablePayload checks the three things the observable perspective
// promises per SPEC-observable-perspective-eventing.md: observableReference
// names the REGISTERED observable (not the changed element), source names the
// registered BasicEventElement, and the payload carries the observable's state
// — or nothing at all for a deleted lifecycle.
func assertObservablePayload(t *testing.T, pl idtaPayload, submodelID string, e observableExpectation, what string) {
	t.Helper()

	if !strings.HasSuffix(pl.SourceSemanticID, "/"+e.changeType) {
		t.Errorf("%s: sourceSemanticId = %q, want suffix /%s", what, pl.SourceSemanticID, e.changeType)
	}

	wantObservable := []refKey{{Type: "Submodel", Value: submodelID}}
	if e.observedPath != "" {
		wantObservable = append(wantObservable, refKey{Type: "SubmodelElement", Value: e.observedPath})
	}
	assertRefKeys(t, observableKeys(pl.Observable), wantObservable, what+": observableReference")

	assertRefKeys(t, observableKeys(pl.Source), []refKey{
		{Type: "Submodel", Value: submodelID},
		{Type: "BasicEventElement", Value: e.beeIDShort},
	}, what+": source")

	if e.payloadIDShort == "" {
		if pl.Payload != nil {
			t.Errorf("%s: payload = %v, want none for a %s lifecycle", what, pl.Payload, e.changeType)
		}
		return
	}
	body, ok := pl.Payload.(map[string]any)
	if !ok {
		t.Fatalf("%s: payload is %T, want map[string]any", what, pl.Payload)
	}
	if got, _ := body["idShort"].(string); got != e.payloadIDShort {
		t.Errorf("%s: payload idShort = %q, want %q", what, got, e.payloadIDShort)
	}
}

// assertWholeSubmodelObservable checks the R4 registration, which observes the
// whole submodel. Its own trigger writes route here too, so instead of picking
// out one specific event the assertion holds for EVERY event on the subject:
// in the observable perspective a whole-submodel observer must always see a
// bare one-key observableReference and its own BEE as source, whatever element
// underneath actually changed.
func assertWholeSubmodelObservable(t *testing.T, p *bridgeProc, natsURL, submodelID, subject, scID string) {
	t.Helper()
	raw, err := findNATSMessageMatching(natsURL, subject, func([]byte) bool { return true }, 30*time.Second)
	if err != nil {
		t.Fatalf("%s/R4: no event on %q: %v\nstderr: %s", scID, subject, err, p.stderrForDiagnostics())
	}
	pl := decodePayloadBytes(t, raw)
	assertRefKeys(t, observableKeys(pl.Observable),
		[]refKey{{Type: "Submodel", Value: submodelID}}, scID+"/R4: observableReference")
	assertRefKeys(t, observableKeys(pl.Source), []refKey{
		{Type: "Submodel", Value: submodelID},
		{Type: "BasicEventElement", Value: "BEE_R4"},
	}, scID+"/R4: source")
}

// assertObservableDedup pins the observable perspective's deduplication rule:
// per (observable, destination), not merely per destination. Two distinct
// BasicEventElements observing the SAME path and publishing to the SAME
// subject must together produce ONE event, not two — in the change perspective
// they would produce two, distinguished by their `source`.
func assertObservableDedup(t *testing.T, api *BasyxAPI, p *bridgeProc, natsURL string, cell bridgeCell) {
	t.Helper()

	smID := fmt.Sprintf("https://example.com/sm/matrix-%s-dedup-%d", cell.name, time.Now().UnixNano())
	subject := "dedup-" + cell.name
	triggerSubject := "dedup-trigger-" + cell.name

	sm := bridgeSubmodel(smID, "ObservableDedup", []map[string]any{
		{modelType: "SubmodelElementCollection", idShort: "Container", value: []any{
			map[string]any{modelType: "Property", idShort: "Prop1", valueType: "xs:string", value: "before"},
		}},
		{modelType: "Property", idShort: "Trigger", valueType: "xs:string", value: "pending"},
	}, []beeDef{
		{idShort: "BEE_DedupA", observedPath: "Container", subject: subject},
		{idShort: "BEE_DedupB", observedPath: "Container", subject: subject},
		{idShort: "BEE_DedupTrigger", observedPath: "", subject: triggerSubject},
	})
	if err := api.CreateSubmodel(sm); err != nil {
		t.Fatalf("dedup: create submodel: %v", err)
	}
	waitForRoutedTrigger(t, api, natsURL, smID, "Trigger", triggerSubject, "dedup: seed", p)

	before, err := countNATSMessages(natsURL, subject)
	if err != nil {
		t.Fatalf("dedup: pre-mutate count: %v", err)
	}

	if err := api.PatchElementValue(smID, "after", "Container", "Prop1"); err != nil {
		t.Fatalf("dedup: mutate: %v", err)
	}

	// Wait for the event, then settle so a second (wrongly undeduplicated)
	// event would have arrived before the count is taken.
	if _, err := findNATSMessageMatching(natsURL, subject,
		func(raw []byte) bool { return strings.Contains(string(raw), `"after"`) },
		45*time.Second); err != nil {
		t.Fatalf("dedup: no event on %q: %v\nstderr: %s", subject, err, p.stderrForDiagnostics())
	}
	time.Sleep(5 * time.Second)

	after, err := countNATSMessages(natsURL, subject)
	if err != nil {
		t.Fatalf("dedup: post-mutate count: %v", err)
	}
	if got := after - before; got != 1 {
		t.Errorf("dedup: %d events on %q for one change, want exactly 1 "+
			"(two BEEs observe the same observable towards the same destination)", got, subject)
	}
}

// assertRefKeys compares an AAS Reference's key sequence against the expected
// one, reporting the whole sequence on mismatch (a wrong single key is almost
// always easier to read in context).
func assertRefKeys(t *testing.T, got, want []refKey, what string) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("%s = %v, want %v", what, got, want)
		return
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("%s = %v, want %v", what, got, want)
			return
		}
	}
}

// scenarioByID looks one scenario up in the shared catalogue.
func scenarioByID(t *testing.T, id string) MatrixScenario {
	t.Helper()
	for _, sc := range Scenarios {
		if sc.ID == id {
			return sc
		}
	}
	t.Fatalf("matrix: no scenario %q", id)
	return MatrixScenario{}
}
