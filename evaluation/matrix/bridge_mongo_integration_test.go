//go:build integration

package matrix

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

// TestBridgeMongoMatrix drives the S1-S9 catalogue end-to-end against the
// BasicEventElement-driven bridge (cmd/bridge) wired to MongoDB (BaSyx Java)
// → NATS, asserting per-scenario which registration levels (R1-R5) receive
// routed events.
//
// Each scenario creates a fresh submodel with the scenario's elements and
// BasicEventElements at the registration levels that the scenario exercises.
// R4 (whole-submodel observer) is always present as a positive control for
// pipeline liveness.
//
// Registration-level subject mapping:
//
//	R1 → "r1"  (exact element match)
//	R2 → "r2"  (deep-path descendant match)
//	R3 → "r3"  (parent container match)
//	R4 → "r4"  (whole-submodel match)
//	R5 → n/a   (unregistered — no BEE, never fires)
//
// The bridge runs in change mode (EVENT_PERSPECTIVE default).  Assertions
// check event PRESENCE per level, not match kind — the match-kind assertions
// belong to the observable-perspective translation tests (#115–#117).
func TestBridgeMongoMatrix(t *testing.T) {
	ctx := context.Background()

	in := startInfra(ctx, t)
	natsURL := startNATS(ctx, t)

	bin := buildBridge(ctx, t)
	p := startBridge(ctx, t, bin, in.mongoHostURI, natsURL, "bridge-matrix-events", "bridge-matrix-cp")

	api := NewBasyxAPI(in.basyxURL)

	// ---- Warmup ----
	// Create throwaway submodels and wait for a routed event to confirm the
	// bridge pipeline is live.  Per-attempt timeout is long (15s) so that at
	// most ~8 warmup submodels are created in the worst case, keeping the
	// bridge's change-stream backlog shallow enough for scenarios to not
	// time out behind it.
	eventually(t, 120*time.Second, func() error {
		if p.hasExited() {
			return fmt.Errorf("bridge exited before warmup\nstderr: %s", p.stderrForDiagnostics())
		}
		smID := fmt.Sprintf("https://example.com/sm/matrix-bridge-warmup-%d", time.Now().UnixNano())
		sm := bridgeSubmodel(smID, "WarmupSubmodel", []map[string]any{
			{modelType: "Property", idShort: "W", valueType: "xs:string", value: "warmup"},
		}, []beeDef{
			{idShort: "BEE_R4", observedPath: "", subject: "warmup"},
		})
		if err := api.CreateSubmodel(sm); err != nil {
			return fmt.Errorf("warmup create: %w", err)
		}
		_, err := tryFindNATSMessage(natsURL, "warmup", 15*time.Second)
		return err
	})

	// ---- Run scenarios ----
	for _, sc := range Scenarios {
		sc := sc
		t.Run(sc.ID+"_"+sc.Name, func(t *testing.T) {
			runBridgeMongoScenario(ctx, t, api, p, natsURL, sc)
		})
	}
}

// beeDef describes one BasicEventElement to embed in a bridge matrix submodel.
type beeDef struct {
	idShort      string
	observedPath string // dot-separated path; empty = whole submodel
	subject      string // NATS messageTopic
}

// beeToJSON builds the AAS-JSON map for a BasicEventElement.
// The observedPath is a dot-separated idShort path (e.g. "Container.Prop1").
// Each segment becomes a separate Reference key so the bridge scanner
// reconstructs the full path via observedPath in internal/route/extract.go.
func beeToJSON(submodelID string, b beeDef) map[string]any {
	keys := []map[string]any{
		{typeKey: "Submodel", valueKey: submodelID},
	}
	if b.observedPath != "" {
		for _, seg := range strings.Split(b.observedPath, ".") {
			keys = append(keys, map[string]any{
				typeKey:  segmentType(seg),
				valueKey: seg,
			})
		}
	}
	return map[string]any{
		"modelType":    "BasicEventElement",
		"idShort":      b.idShort,
		"direction":    "OUTPUT",
		"state":        "ON",
		"messageTopic": b.subject,
		"observed": map[string]any{
			typeKey: "ModelReference",
			"keys":  keys,
		},
	}
}

// bridgeSubmodel builds a submodel JSON with the given base elements and BEEs.
func bridgeSubmodel(submodelID, idShort string, elements []map[string]any, bees []beeDef) map[string]any {
	all := make([]map[string]any, 0, len(elements)+len(bees))
	all = append(all, elements...)
	for _, b := range bees {
		all = append(all, beeToJSON(submodelID, b))
	}
	return map[string]any{
		"modelType":        "Submodel",
		"id":               submodelID,
		"idShort":          idShort,
		"submodelElements": all,
	}
}

const typeKey = "type"
const valueKey = "value"

func segmentType(idShort string) string {
	if strings.HasPrefix(idShort, "Container") || strings.HasPrefix(idShort, "SMC") {
		return "SubmodelElementCollection"
	}
	return "Property"
}

// bridgeMongoExpectations defines per-scenario which registration levels
// should receive an event, derived from the expected-outcome matrix in
// docs/superpowers/specs/2026-07-14-matrix-integration-tests-design.md §5
// and adjusted for the MongoDB top-level-idShort diff granularity.
var bridgeMongoExpectations = map[string]map[RegistrationLevel]bool{
	"S1": {R1ExactElement: true, R4WholeSubmodel: true},
	"S2": {R2DeepPath: true, R3ParentContainer: true, R4WholeSubmodel: true},
	"S3": {R2DeepPath: true, R3ParentContainer: true, R4WholeSubmodel: true},
	"S4": {R2DeepPath: true, R3ParentContainer: true, R4WholeSubmodel: true},
	"S5": {},
	"S6": {R2DeepPath: true, R3ParentContainer: true, R4WholeSubmodel: true},
	"S7": {},
	"S8": {},
	"S9": {},
}

// levelSubjects maps each registration level to its NATS subject.
func levelSubjects() map[RegistrationLevel]string {
	return map[RegistrationLevel]string{
		R1ExactElement:    "r1",
		R2DeepPath:        "r2",
		R3ParentContainer: "r3",
		R4WholeSubmodel:   "r4",
	}
}

// countSubjects returns the message count on every given NATS subject.
func countSubjects(natsURL string, subjects map[string]bool) (map[string]int, error) {
	counts := map[string]int{}
	for subj := range subjects {
		n, err := countNATSMessages(natsURL, subj)
		if err != nil {
			return nil, fmt.Errorf("count %q: %w", subj, err)
		}
		counts[subj] = int(n)
	}
	return counts, nil
}

// subjectsSet builds a set of active NATS subjects from beeDefs.
func subjectsSet(bees []beeDef) map[string]bool {
	s := map[string]bool{}
	for _, b := range bees {
		s[b.subject] = true
	}
	return s
}

// runBridgeMongoScenario runs one matrix scenario against the bridge.
func runBridgeMongoScenario(ctx context.Context, t *testing.T, api *BasyxAPI, p *bridgeProc, natsURL string, sc MatrixScenario) {
	t.Helper()

	exp := bridgeMongoExpectations[sc.ID]

	ids := ScenarioIDs{
		SubmodelID: fmt.Sprintf("https://example.com/sm/matrix-bridge-%s-%d", sc.ID, time.Now().UnixNano()),
	}

	// Per-scenario subjects so each scenario's events land on clean NATS
	// subjects — no cross-scenario contamination from unconsumed messages.
	scoped := func(level RegistrationLevel) string {
		return string(level) + "-" + sc.ID
	}

	// Build scenario-specific elements and BEEs.
	var elements []map[string]any
	var bees []beeDef

	switch sc.ID {
	case "S1":
		elements = []map[string]any{
			{modelType: "Property", idShort: "Prop1", valueType: "xs:string", value: "before"},
			{modelType: "Property", idShort: "Trigger", valueType: "xs:string", value: "pending"},
		}
		bees = []beeDef{
			{idShort: "BEE_R1", observedPath: "Prop1", subject: scoped(R1ExactElement)},
			{idShort: "BEE_R4", observedPath: "", subject: scoped(R4WholeSubmodel)},
		}
	case "S2":
		elements = []map[string]any{
			{modelType: "SubmodelElementCollection", idShort: "Container", value: []any{
				map[string]any{modelType: "Property", idShort: "Prop1", valueType: "xs:string", value: "before"},
			}},
			{modelType: "Property", idShort: "Trigger", valueType: "xs:string", value: "pending"},
		}
		bees = []beeDef{
			{idShort: "BEE_R2", observedPath: "Container.Prop1", subject: scoped(R2DeepPath)},
			{idShort: "BEE_R3", observedPath: "Container", subject: scoped(R3ParentContainer)},
			{idShort: "BEE_R4", observedPath: "", subject: scoped(R4WholeSubmodel)},
		}
	case "S3":
		elements = []map[string]any{
			{modelType: "SubmodelElementCollection", idShort: "Container", value: []any{
				map[string]any{modelType: "Property", idShort: "Prop1", valueType: "xs:string", value: "before"},
			}},
			{modelType: "Property", idShort: "Trigger", valueType: "xs:string", value: "pending"},
		}
		bees = []beeDef{
			{idShort: "BEE_R2", observedPath: "Container.Prop1", subject: scoped(R2DeepPath)},
			{idShort: "BEE_R3", observedPath: "Container", subject: scoped(R3ParentContainer)},
			{idShort: "BEE_R4", observedPath: "", subject: scoped(R4WholeSubmodel)},
		}
	case "S4":
		elements = []map[string]any{
			{modelType: "SubmodelElementCollection", idShort: "Container", value: []any{}},
			{modelType: "Property", idShort: "Trigger", valueType: "xs:string", value: "pending"},
		}
		bees = []beeDef{
			{idShort: "BEE_R2", observedPath: "Container.Prop1", subject: scoped(R2DeepPath)},
			{idShort: "BEE_R3", observedPath: "Container", subject: scoped(R3ParentContainer)},
			{idShort: "BEE_R4", observedPath: "", subject: scoped(R4WholeSubmodel)},
		}
	case "S5":
		elements = []map[string]any{
			{modelType: "Property", idShort: "Prop1", valueType: "xs:string", value: "seeded"},
			{modelType: "Property", idShort: "Trigger", valueType: "xs:string", value: "pending"},
		}
		bees = nil
	case "S6":
		elements = []map[string]any{
			{modelType: "SubmodelElementCollection", idShort: "Container", value: []any{
				map[string]any{modelType: "Property", idShort: "Prop1", valueType: "xs:string", value: "to-delete"},
			}},
			{modelType: "Property", idShort: "Trigger", valueType: "xs:string", value: "pending"},
		}
		bees = []beeDef{
			{idShort: "BEE_R2", observedPath: "Container.Prop1", subject: scoped(R2DeepPath)},
			{idShort: "BEE_R3", observedPath: "Container", subject: scoped(R3ParentContainer)},
			{idShort: "BEE_R4", observedPath: "", subject: scoped(R4WholeSubmodel)},
		}
	case "S7":
		elements = []map[string]any{
			{modelType: "Property", idShort: "Prop1", valueType: "xs:string", value: "same"},
			{modelType: "Property", idShort: "Trigger", valueType: "xs:string", value: "pending"},
		}
		bees = []beeDef{
			{idShort: "BEE_R1", observedPath: "Prop1", subject: scoped(R1ExactElement)},
			{idShort: "BEE_R4", observedPath: "", subject: scoped(R4WholeSubmodel)},
		}
	case "S8":
		elements = []map[string]any{
			{modelType: "Property", idShort: "Prop1", valueType: "xs:string", value: "unchanged"},
			{modelType: "Property", idShort: "Trigger", valueType: "xs:string", value: "pending"},
		}
		bees = nil
	case "S9":
		elements = []map[string]any{
			{modelType: "Property", idShort: "UnwatchedProp", valueType: "xs:string", value: "before"},
			{modelType: "Property", idShort: "Trigger", valueType: "xs:string", value: "pending"},
		}
		bees = nil
	}

	activeSubjects := subjectsSet(bees)

	// ---- Seed ----
	sm := bridgeSubmodel(ids.SubmodelID, "BridgeMatrix_"+sc.ID, elements, bees)
	if err := api.CreateSubmodel(sm); err != nil {
		t.Fatalf("%s: create submodel: %v", sc.ID, err)
	}

	// Confirm the pipeline routed an event for this scenario by triggering a
	// synthetic change and waiting for the routed message.  We deliberately
	// do NOT wait for the submodel creation event itself — the pipeline may
	// process the creation before the maintainer's index entry exists, and
	// an event lost to that race cannot be recovered with a forward-only
	// change-stream cursor.
	//
	// The Trigger element is present in every scenario's submodel; patching
	// it produces a MongoDB change-stream event that the pipeline WILL route
	// once the BEE registrations are in place.  If the message hasn't arrived
	// within ~6s we retry with a new value, covering the case where the
	// maintainer hadn't finished registering during the first attempt.
	if len(bees) > 0 {
		r4Subj := scoped(R4WholeSubmodel)
		deadline := time.Now().Add(30 * time.Second)
		var lastErr error
		for i := 0; time.Now().Before(deadline); i++ {
			if err := api.PatchElementValue(ids.SubmodelID, fmt.Sprintf("triggered-%d", i), "Trigger"); err != nil {
				lastErr = fmt.Errorf("trigger write: %w", err)
				time.Sleep(500 * time.Millisecond)
				continue
			}
			remaining := time.Until(deadline)
			if remaining < 100*time.Millisecond {
				break
			}
			_, lastErr = tryFindNATSMessage(natsURL, r4Subj, min(remaining, 6*time.Second))
			if lastErr == nil {
				break
			}
			time.Sleep(1 * time.Second)
		}
		if lastErr != nil {
			t.Fatalf("%s: seed not routed on %s: %v\nstderr: %s",
				sc.ID, r4Subj, lastErr, p.stderrForDiagnostics())
		}
	}

	if p.hasExited() {
		t.Fatalf("%s: bridge exited during seed\nstderr: %s", sc.ID, p.stderrForDiagnostics())
	}

	// ---- Pre-mutate baseline ----
	before, err := countSubjects(natsURL, activeSubjects)
	if err != nil {
		t.Fatalf("%s: pre-mutate count: %v", sc.ID, err)
	}

	// ---- Mutate ----
	if err := sc.Mutate(api, ids); err != nil {
		t.Fatalf("%s: mutate: %v", sc.ID, err)
	}

	// ---- Barrier for no-event scenarios ----
	// Scenarios whose expected outcome is "no events on any level" cannot
	// rely on routing a mutate-triggered event to confirm pipeline liveness.
	// Instead, we create a dedicated "barrier" submodel with a fresh BEE and
	// trigger a synthetic change (same retry pattern as the seed wait).
	expectsNoEvents := true
	for _, fires := range exp {
		if fires {
			expectsNoEvents = false
			break
		}
	}
	if expectsNoEvents {
		barrierSMID := ids.SubmodelID + "-barrier-" + fmt.Sprintf("%d", time.Now().UnixNano())
		barrier := bridgeSubmodel(barrierSMID, "Barrier", []map[string]any{
			{modelType: "Property", idShort: "BP", valueType: "xs:string", value: "ok"},
		}, []beeDef{
			{idShort: "BEE_R4_Barrier", observedPath: "", subject: "barrier-" + sc.ID},
		})
		if err := api.CreateSubmodel(barrier); err != nil {
			t.Fatalf("%s: barrier create: %v", sc.ID, err)
		}

		barrierSubj := "barrier-" + sc.ID
		deadline := time.Now().Add(30 * time.Second)
		var lastErr error
		for i := 0; time.Now().Before(deadline); i++ {
			if err := api.PatchElementValue(barrierSMID, fmt.Sprintf("ok-triggered-%d", i), "BP"); err != nil {
				lastErr = fmt.Errorf("barrier trigger: %w", err)
				time.Sleep(500 * time.Millisecond)
				continue
			}
			remaining := time.Until(deadline)
			if remaining < 100*time.Millisecond {
				break
			}
			_, lastErr = tryFindNATSMessage(natsURL, barrierSubj, min(remaining, 6*time.Second))
			if lastErr == nil {
				break
			}
			time.Sleep(1 * time.Second)
		}
		if lastErr != nil {
			t.Fatalf("%s: barrier not routed: %v\nstderr: %s", sc.ID, lastErr, p.stderrForDiagnostics())
		}
	}

	// ---- Settle & post-mutate count ----
	time.Sleep(5 * time.Second)
	after, err := countSubjects(natsURL, activeSubjects)
	if err != nil {
		t.Fatalf("%s: post-mutate count: %v", sc.ID, err)
	}

	// ---- Assert ----
	for _, level := range RegistrationLevelOrder {
		shouldFire := exp[level]
		subject := scoped(level)
		got := after[subject] - before[subject]
		switch {
		case shouldFire && got == 0:
			t.Errorf("%s: %s: expected event on %q, got none (before=%d after=%d)",
				sc.ID, level, subject, before[subject], after[subject])
		case !shouldFire && got > 0:
			t.Errorf("%s: %s: expected NO event on %q, got %d (before=%d after=%d)",
				sc.ID, level, subject, got, before[subject], after[subject])
		}
	}
}

const (
	modelType = "modelType"
	idShort   = "idShort"
	valueType = "valueType"
	value     = "value"
)
