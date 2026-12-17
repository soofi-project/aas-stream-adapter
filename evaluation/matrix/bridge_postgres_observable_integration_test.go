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
// translation stage (internal/route/perspective.go) live inside the real
// process over a real WAL source.
//
// The observable perspective is unit-tested down to all twelve cases of its
// case matrix (internal/route translateObservable), but until this cell no matrix cell ever ran the observable
// perspective against real infrastructure. This test closes
// that gap. It is deliberately a SUBSET, not a second full catalogue: the
// case matrix is pinned on the unit level, so what is worth paying container
// time for is the evidence that the stage is reached at all, with the paths
// and post-images a live WAL source actually produces.
//
//	S1 — exact match. Both perspectives must look identical; the control.
//	S2 — child inside a container. The case where the perspectives diverge,
//	     and the core assertion of this test (see below).
//	S6 — delete of the child.
//
// The core assertion is S2/R3. The source reports the change at the changed
// property, so the event arrives at path "Container.Prop1" while BEE_R3 observes
// "Container". In CHANGE mode observableReference would therefore be [Submodel,
// SubmodelElementCollection:Container, Property:Prop1] — the actually changed
// element. In OBSERVABLE mode the translation stage must rewrite it to
// [Submodel, SubmodelElementCollection:Container] — the registered observable —
// and put the container extracted from the submodel post-image in the payload
// (cases 4–6). Asserting that difference is the whole point of the cell. Before
// element granularity both sources reported at "Container" and the divergence
// sat at R2 instead (case 9, the observable extracted below the change).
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

	runBridgeObservableCell(t, NewBasyxAPI(stack.basyxURL), p, natsURL, "bridge-pgobs")
}

// TestBridgeMongoObservable is the MongoDB (BaSyx Java) twin of
// TestBridgePostgresObservable, with the same subset and the same
// expectations. Both sources report a change inside the container at the
// changed element, the MongoDB one by diffing the pre- and post-image, the
// PostgreSQL one from the WAL rows, so the S2/R3 divergence and the S6
// delete arise on both backends alike.
func TestBridgeMongoObservable(t *testing.T) {
	ctx := context.Background()

	in := startInfra(ctx, t)
	natsURL := startNATS(ctx, t)

	p := startBridge(ctx, t, buildBridge(ctx, t), in.mongoHostURI, natsURL,
		"bridge-mongoobs-events", "bridge-mongoobs-cp",
		map[string]string{"EVENT_PERSPECTIVE": "observable"})

	runBridgeObservableCell(t, NewBasyxAPI(in.basyxURL), p, natsURL, "bridge-mongoobs")
}

// runBridgeObservableCell runs the observable subset against a live bridge in
// observable perspective, publishing to NATS.
//
// No expectations table on the cell: it asserts payload content per level
// (bridgeObservableExpectations), not the fire/no-fire counts that
// bridgeCell.expectations drives for the change-mode cells. The struct is
// reused only for its subject-scoping.
func runBridgeObservableCell(t *testing.T, api *BasyxAPI, p *bridgeProc, natsURL, cellName string) {
	t.Helper()
	cell := bridgeCell{name: cellName}
	bridgeWarmup(t, api, p, natsFeed(natsURL), cell.name)

	for _, id := range []string{"S1", "S2", "S6"} {
		sc := scenarioByID(t, id)
		t.Run(sc.ID+"_"+sc.Name, func(t *testing.T) {
			runBridgeObservableScenario(t, api, p, natsURL, sc, cell)
		})
	}

	t.Run("OneEventPerBEEAndDestination", func(t *testing.T) {
		assertObservableOneEventPerBEE(t, api, p, natsURL, cell)
	})
}

// observableExpectation describes one registration level's expected translated
// event in the observable perspective.
type observableExpectation struct {
	// changeType is the lifecycle the case matrix derives for the registered
	// observable, as the trailing segment of changeType.
	changeType string
	// observedPath is the registered observable's idShort path; "" means the
	// whole submodel, i.e. a one-key observableReference.
	observedPath string
	// beeIDShort is the registered BasicEventElement, expected in `source`.
	beeIDShort string
	// payloadIDShort is the expected idShort of the payload body. Empty means
	// no payload is expected (deleted lifecycles carry none).
	payloadIDShort string
}

// bridgeObservableExpectations is the per-scenario, per-level expectation
// table for the observable perspective. R4 is asserted separately (see
// assertWholeSubmodelObservable): it receives every write to the submodel, so
// what holds there is an invariant over all its events rather than one
// expected payload.
var bridgeObservableExpectations = map[string]map[RegistrationLevel]observableExpectation{
	// Control: exact match, identical in both perspectives.
	"S1": {
		R1ExactElement: {
			changeType: "update", observedPath: "Prop1", beeIDShort: "BEE_R1",
			payloadIDShort: "Prop1",
		},
	},
	// The divergence. The change arrives at Container.Prop1, the element R2
	// observes (exact, cases 1–3). For R3 it is BELOW the observable (cases
	// 4–6): the container is reported as updated with the container itself
	// as payload, extracted from the submodel post-image, NOT the property
	// the change arrived on.
	"S2": {
		R2DeepPath: {
			changeType: "update", observedPath: "Container.Prop1", beeIDShort: "BEE_R2",
			payloadIDShort: "Prop1",
		},
		R3ParentContainer: {
			changeType: "update", observedPath: "Container", beeIDShort: "BEE_R3",
			payloadIDShort: "Container",
		},
	},
	// Delete. Both backends report the delete at the leaf itself, so R2 sees its
	// observable deleted (exact), without payload. R3 observes the surviving
	// container, which a child delete updated (cases 4–6). Before element
	// granularity the delete arrived as an update of "Container", and R2's
	// delete was case 10 (observable absent from the atomic parent's
	// post-image).
	"S6": {
		R2DeepPath: {
			changeType: "delete", observedPath: "Container.Prop1", beeIDShort: "BEE_R2",
		},
		R3ParentContainer: {
			changeType: "update", observedPath: "Container", beeIDShort: "BEE_R3",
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
	waitForRoutedTrigger(t, api, natsFeed(natsURL), ids.SubmodelID, "Trigger", scoped(R4WholeSubmodel),
		fmt.Sprintf("%s: seed", sc.ID), p)

	// Baseline every subject BEFORE mutating. Position in the stream is what
	// anchors the assertions to this mutation: the seed creation and the
	// trigger writes have already published to these subjects, and several of
	// them are indistinguishable from the mutation's event by content alone
	// (S6/R3's post-delete container update looks like the seed's container
	// event). Matching "the first message of the right change type" would
	// silently assert against that older traffic — the same class of false
	// pass that let the ElementIDShortPath bug through.
	baseline := map[string]int{}
	negSubject := fmt.Sprintf("neg-%s-%s", cell.name, sc.ID)
	for _, subject := range append(subjectsOf(exp, scoped), negSubject) {
		msgs, err := drainNATSSubject(natsURL, subject)
		if err != nil {
			t.Fatalf("%s: baseline drain %q: %v", sc.ID, subject, err)
		}
		baseline[subject] = len(msgs)
	}

	if err := sc.Mutate(api, ids); err != nil {
		t.Fatalf("%s: mutate: %v", sc.ID, err)
	}

	for _, level := range RegistrationLevelOrder {
		e, want := exp[level]
		if !want {
			continue
		}
		subject := scoped(level)
		fresh := waitForNewNATSMessages(t, natsURL, subject, baseline[subject], 45*time.Second)
		if len(fresh) == 0 {
			// Errorf, not Fatalf: each level is an independent observation, and
			// one missing event should not hide what the other levels did.
			t.Errorf("%s/%s: no %s event on %q after the mutation\nmessages seen on the subject:\n%s\nstderr: %s",
				sc.ID, level, e.changeType, subject,
				dumpNATSMessages(natsURL, subject), p.stderrForDiagnostics())
			continue
		}
		// The fixture puts exactly one BEE on each subject, and each BEE gets
		// one event per change, so the first message past the baseline is the
		// mutation's.
		assertObservablePayload(t, decodePayloadBytes(t, fresh[0]), ids.SubmodelID, e,
			fmt.Sprintf("%s/%s", sc.ID, level))
	}

	assertWholeSubmodelObservable(t, p, natsURL, ids.SubmodelID,
		scoped(R4WholeSubmodel), baseline[scoped(R4WholeSubmodel)], sc.ID)

	// Selectivity control, as in the change-mode cell — and it matters more
	// here: a fan-out regression reaches BEE_NEG as a case-10 spurious delete
	// on an observable that nothing touched.
	if extra, err := drainNATSSubject(natsURL, negSubject); err != nil {
		t.Errorf("%s: BEE_NEG drain: %v", sc.ID, err)
	} else if got := len(extra) - baseline[negSubject]; got > 0 {
		t.Errorf("%s: BEE_NEG: expected NO event on %q (it observes an element no scenario touches), got %d",
			sc.ID, negSubject, got)
	}
}

// subjectsOf lists the NATS subjects an expectation table covers.
func subjectsOf(exp map[RegistrationLevel]observableExpectation, scoped func(RegistrationLevel) string) []string {
	var out []string
	for _, level := range RegistrationLevelOrder {
		if _, want := exp[level]; want {
			out = append(out, scoped(level))
		}
	}
	return append(out, scoped(R4WholeSubmodel))
}

// waitForNewNATSMessages polls subject until more than baseline messages are
// present and returns the ones past the baseline, or nil on timeout.
func waitForNewNATSMessages(t *testing.T, url, subject string, baseline int, timeout time.Duration) [][]byte {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		msgs, err := drainNATSSubject(url, subject)
		if err != nil {
			t.Fatalf("matrix: drain %q: %v", subject, err)
		}
		if len(msgs) > baseline {
			return msgs[baseline:]
		}
		if time.Now().After(deadline) {
			return nil
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// assertObservablePayload checks the three things the observable perspective
// promises (docs/bridge.md, "Event perspectives"): observableReference
// names the REGISTERED observable (not the changed element), source names the
// registered BasicEventElement, and the payload carries the observable's state
// — or nothing at all for a deleted lifecycle.
func assertObservablePayload(t *testing.T, pl idtaPayload, submodelID string, e observableExpectation, what string) {
	t.Helper()

	if !strings.HasSuffix(pl.ChangeType, "/"+e.changeType) {
		t.Errorf("%s: changeType = %q, want suffix /%s", what, pl.ChangeType, e.changeType)
	}

	// The observable perspective emits the BEE's observed keys as authored:
	// one key per level, each with the type beeToJSON gave it.
	wantObservable := []refKey{{Type: "Submodel", Value: submodelID}}
	if e.observedPath != "" {
		for _, seg := range strings.Split(e.observedPath, ".") {
			wantObservable = append(wantObservable, refKey{Type: segmentType(seg), Value: seg})
		}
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
// whole submodel. The invariant holds for EVERY event on the subject — in the
// observable perspective a whole-submodel observer always sees a bare one-key
// observableReference and its own BEE as source, whatever element underneath
// actually changed — so every message past the baseline is checked, not just
// the first.
//
// Checking only the first message on the subject would be near-worthless here:
// R4 also receives the seed creation and every trigger write, so the first
// message predates the mutation and a regression confined to element events
// would pass unnoticed.
func assertWholeSubmodelObservable(t *testing.T, p *bridgeProc, natsURL, submodelID, subject string, baseline int, scID string) {
	t.Helper()
	fresh := waitForNewNATSMessages(t, natsURL, subject, baseline, 30*time.Second)
	if len(fresh) == 0 {
		t.Errorf("%s/R4: no event on %q after the mutation\nstderr: %s", scID, subject, p.stderrForDiagnostics())
		return
	}
	for i, raw := range fresh {
		pl := decodePayloadBytes(t, raw)
		what := fmt.Sprintf("%s/R4[%d]", scID, i)
		assertRefKeys(t, observableKeys(pl.Observable),
			[]refKey{{Type: "Submodel", Value: submodelID}}, what+": observableReference")
		assertRefKeys(t, observableKeys(pl.Source), []refKey{
			{Type: "Submodel", Value: submodelID},
			{Type: "BasicEventElement", Value: "BEE_R4"},
		}, what+": source")
	}
	// The mutation is the only write past the baseline, so the first fresh
	// message is its event. A change below the whole-submodel observable
	// carries the observable itself: the whole submodel as the mutation's
	// commit left it, extracted from the event's post-image.
	assertWholeSubmodelPayload(t, decodePayloadBytes(t, fresh[0]), submodelID, scID)
}

// r4PayloadState is, per scenario, what the whole submodel must show after
// the mutation: the leaf's value, or "" for a leaf that must be gone.
var r4PayloadState = map[string]struct {
	path  []string
	value string
}{
	"S1": {path: []string{"Prop1"}, value: "after"},
	"S2": {path: []string{"Container", "Prop1"}, value: "after"},
	"S6": {path: []string{"Container", "Prop1"}, value: ""},
}

// assertWholeSubmodelPayload checks that pl's payload is the submodel
// submodelID in the state the scenario's mutation left it.
func assertWholeSubmodelPayload(t *testing.T, pl idtaPayload, submodelID, scID string) {
	t.Helper()
	what := scID + "/R4 payload"
	sm, ok := pl.Payload.(map[string]any)
	if !ok || sm["id"] != submodelID || sm["modelType"] != "Submodel" {
		t.Errorf("%s: got %v, want the whole submodel %s", what, pl.Payload, submodelID)
		return
	}
	want, ok := r4PayloadState[scID]
	if !ok {
		t.Fatalf("%s: no expected payload state", what)
	}
	el := payloadElementAt(sm["submodelElements"], want.path)
	switch {
	case want.value == "" && el != nil:
		t.Errorf("%s: %v still present after the delete: %v", what, want.path, el)
	case want.value != "" && (el == nil || el["value"] != want.value):
		t.Errorf("%s: %v = %v, want value %q (the mutation's commit)", what, want.path, el, want.value)
	}
}

// payloadElementAt walks an AAS-JSON element list down an idShort path.
func payloadElementAt(elems any, path []string) map[string]any {
	list, _ := elems.([]any)
	for _, e := range list {
		m, _ := e.(map[string]any)
		if m == nil || m["idShort"] != path[0] {
			continue
		}
		if len(path) == 1 {
			return m
		}
		return payloadElementAt(m["value"], path[1:])
	}
	return nil
}

// assertObservableOneEventPerBEE pins the observable perspective's
// deduplication rule: per (BasicEventElement, destination), as in the change
// perspective. Two distinct BasicEventElements observing the SAME path and
// publishing to the SAME subject produce two events for one change, each with
// its own BEE as `source`.
func assertObservableOneEventPerBEE(t *testing.T, api *BasyxAPI, p *bridgeProc, natsURL string, cell bridgeCell) {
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
	waitForRoutedTrigger(t, api, natsFeed(natsURL), smID, "Trigger", triggerSubject, "dedup: seed", p)

	before, err := drainNATSSubject(natsURL, subject)
	if err != nil {
		t.Fatalf("dedup: pre-mutate drain: %v", err)
	}

	if err := api.PatchElementValue(smID, "after", "Container", "Prop1"); err != nil {
		t.Fatalf("dedup: mutate: %v", err)
	}

	// Wait for the first event, then settle so that both events, and a
	// wrongly duplicated third, would have arrived before the count is taken.
	if _, err := findNATSMessageMatching(natsURL, subject,
		func(raw []byte) bool { return strings.Contains(string(raw), `"after"`) },
		45*time.Second); err != nil {
		t.Fatalf("dedup: no event on %q: %v\nstderr: %s", subject, err, p.stderrForDiagnostics())
	}
	time.Sleep(5 * time.Second)

	after, err := drainNATSSubject(natsURL, subject)
	if err != nil {
		t.Fatalf("dedup: post-mutate drain: %v", err)
	}
	fresh := after[len(before):]
	sources := map[string]int{}
	for _, raw := range fresh {
		keys := observableKeys(decodePayloadBytes(t, raw).Source)
		if len(keys) == 0 {
			t.Fatalf("dedup: event without source: %s", raw)
		}
		sources[keys[len(keys)-1].Value]++
	}
	if len(fresh) != 2 || sources["BEE_DedupA"] != 1 || sources["BEE_DedupB"] != 1 {
		t.Errorf("dedup: %d events on %q for one change with sources %v, want one from "+
			"each of BEE_DedupA and BEE_DedupB (two BEEs observe the same observable "+
			"towards the same destination)\n%s", len(fresh), subject, sources, dumpNATSMessages(natsURL, subject))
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
