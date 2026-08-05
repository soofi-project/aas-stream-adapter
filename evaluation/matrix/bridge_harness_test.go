//go:build integration

package matrix

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// Shared fixtures for the BasicEventElement-driven bridge matrix cells
// (#110 bridge x MongoDB, #111 bridge x PostgreSQL). The registration
// topology of a scenario — which elements exist and which BasicEventElements
// observe them at which registration level — is a property of the scenario,
// not of the backend, so it is encoded exactly once here (AC of #105:
// "expected semantics encoded once"). What differs per backend is only the
// expectation table (which levels actually fire), which lives with its cell.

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
	// direction/state carry the SPEC-conformant lowercase enum values
	// ("output"/"on", AAS Part 1 V3). BaSyx Java tolerates the uppercase Java
	// constant names the #110 fixture originally used; BaSyx Go does not —
	// it rejects the POST with
	// "Expected a string representation of Direction, but got OUTPUT",
	// matching aas-go-sdk's stringification tables. Lowercase is accepted by
	// both, so both cells share one fixture.
	return map[string]any{
		"modelType":    "BasicEventElement",
		"idShort":      b.idShort,
		"direction":    "output",
		"state":        "on",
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

const (
	modelType = "modelType"
	idShort   = "idShort"
	valueType = "valueType"
	value     = "value"
)

// bridgeScenarioFixture returns the submodel elements and BasicEventElements
// for one matrix scenario, with each BEE's messageTopic scoped by the caller
// (scoped maps a registration level to a per-scenario subject).
//
// Every scenario carries a "Trigger" Property that no scenario mutates. It
// exists purely so the cell can force a routable change on demand — see the
// trigger-retry loop in the cells, which is how they establish that the
// maintainer has registered this submodel's BEEs before the scenario's real
// mutation happens.
//
// A scenario with no BEEs (S5, S8, S9) is one whose expected outcome is "no
// registration anywhere fires"; those cells prove pipeline liveness with a
// separate barrier submodel instead.
func bridgeScenarioFixture(sc MatrixScenario, scoped func(RegistrationLevel) string, negSubject string) ([]map[string]any, []beeDef) {
	trigger := map[string]any{modelType: "Property", idShort: "Trigger", valueType: "xs:string", value: "pending"}
	// Untouched + BEE_NEG are the selectivity control: no scenario ever writes
	// Untouched, and it is in a branch unrelated to both the mutation and the
	// Trigger, so a correctly routing bridge must deliver NOTHING here.
	//
	// Without it the cell cannot tell correct routing from indiscriminate
	// fan-out: a submodel-LEVEL event reaches every registration of the
	// submodel, so R1+R4 (S1's expectation) fire either way. That is not
	// hypothetical — a source bug that emptied ElementIDShortPath degraded
	// exactly this way and the cell stayed green through it (#111, see
	// docs/knowledge/findings/postgresql/element-idshortpath-fehlte.md).
	untouched := map[string]any{modelType: "Property", idShort: "Untouched", valueType: "xs:string", value: "quiet"}
	negBEE := beeDef{idShort: "BEE_NEG", observedPath: "Untouched", subject: negSubject}

	// containerFixture is the shared shape of the scenarios that exercise a
	// leaf inside an SMC (S2, S3, S4, S6): R2 observes the deep path, R3 the
	// container, R4 the whole submodel.
	containerFixture := func(children []any) ([]map[string]any, []beeDef) {
		return []map[string]any{
				{modelType: "SubmodelElementCollection", idShort: "Container", value: children},
				trigger, untouched,
			}, []beeDef{
				{idShort: "BEE_R2", observedPath: "Container.Prop1", subject: scoped(R2DeepPath)},
				{idShort: "BEE_R3", observedPath: "Container", subject: scoped(R3ParentContainer)},
				{idShort: "BEE_R4", observedPath: "", subject: scoped(R4WholeSubmodel)},
				negBEE,
			}
	}
	child := func(val string) []any {
		return []any{map[string]any{modelType: "Property", idShort: "Prop1", valueType: "xs:string", value: val}}
	}
	// leafFixture is the shape of the scenarios that patch a top-level leaf
	// (S1, S7): R1 observes the leaf exactly, R4 the whole submodel.
	leafFixture := func(val string) ([]map[string]any, []beeDef) {
		return []map[string]any{
				{modelType: "Property", idShort: "Prop1", valueType: "xs:string", value: val},
				trigger, untouched,
			}, []beeDef{
				{idShort: "BEE_R1", observedPath: "Prop1", subject: scoped(R1ExactElement)},
				{idShort: "BEE_R4", observedPath: "", subject: scoped(R4WholeSubmodel)},
				negBEE,
			}
	}

	switch sc.ID {
	case "S1":
		return leafFixture("before")
	case "S2", "S3":
		return containerFixture(child("before"))
	case "S4":
		return containerFixture([]any{})
	case "S5":
		return []map[string]any{
			{modelType: "Property", idShort: "Prop1", valueType: "xs:string", value: "seeded"},
			trigger,
		}, nil
	case "S6":
		return containerFixture(child("to-delete"))
	case "S7":
		return leafFixture("same")
	case "S8":
		return []map[string]any{
			{modelType: "Property", idShort: "Prop1", valueType: "xs:string", value: "unchanged"},
			trigger,
		}, nil
	case "S9":
		return []map[string]any{
			{modelType: "Property", idShort: "UnwatchedProp", valueType: "xs:string", value: "before"},
			trigger,
		}, nil
	default:
		panic(fmt.Sprintf("matrix: no bridge fixture for scenario %q", sc.ID))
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

// bridgeCell identifies one bridge matrix cell: a name that namespaces its
// submodel IDs and NATS subjects, plus the per-scenario table of which
// registration levels are expected to receive an event. The name matters even
// though each cell owns its NATS container — it keeps failure messages
// unambiguous when two cells' logs end up side by side.
type bridgeCell struct {
	name         string
	expectations map[string]map[RegistrationLevel]bool
}

// scopedSubject returns the per-cell, per-scenario NATS subject for a
// registration level. Scoping by scenario is what keeps an unconsumed message
// from one scenario out of another's counts.
func (c bridgeCell) scopedSubject(sc MatrixScenario, level RegistrationLevel) string {
	return fmt.Sprintf("%s-%s-%s", level, c.name, sc.ID)
}

// runBridgeScenario runs one matrix scenario against a live bridge in change
// perspective and asserts, per registration level, whether an event arrived.
// Shared by the MongoDB (#110) and PostgreSQL (#111) cells — the flow is
// backend-independent; only cell.expectations differ.
//
// It asserts event PRESENCE per level via before/after subject counts, not
// match kind: match-kind and payload-shape assertions belong to the
// observable-perspective test.
func runBridgeScenario(t *testing.T, api *BasyxAPI, p *bridgeProc, natsURL string, sc MatrixScenario, cell bridgeCell) {
	t.Helper()

	exp, ok := cell.expectations[sc.ID]
	if !ok {
		t.Fatalf("%s: no %s expectation", sc.ID, cell.name)
	}

	ids := ScenarioIDs{
		SubmodelID: fmt.Sprintf("https://example.com/sm/matrix-%s-%s-%d", cell.name, sc.ID, time.Now().UnixNano()),
	}
	scoped := func(level RegistrationLevel) string { return cell.scopedSubject(sc, level) }
	negSubject := fmt.Sprintf("neg-%s-%s", cell.name, sc.ID)

	elements, bees := bridgeScenarioFixture(sc, scoped, negSubject)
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
	// change-stream cursor (see
	// docs/knowledge/findings/idta/bridge-maintainer-pipeline-race.md).
	//
	// The Trigger element is present in every scenario's submodel; patching
	// it produces a change event that the pipeline WILL route once the BEE
	// registrations are in place.  If the message hasn't arrived within ~6s we
	// retry with a new value, covering the case where the maintainer hadn't
	// finished registering during the first attempt.
	if len(bees) > 0 {
		waitForRoutedTrigger(t, api, natsURL, ids.SubmodelID, "Trigger", scoped(R4WholeSubmodel),
			fmt.Sprintf("%s: seed", sc.ID), p)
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
		barrierSMID := fmt.Sprintf("%s-barrier-%d", ids.SubmodelID, time.Now().UnixNano())
		barrierSubj := fmt.Sprintf("barrier-%s-%s", cell.name, sc.ID)
		barrier := bridgeSubmodel(barrierSMID, "Barrier", []map[string]any{
			{modelType: "Property", idShort: "BP", valueType: "xs:string", value: "ok"},
		}, []beeDef{
			{idShort: "BEE_R4_Barrier", observedPath: "", subject: barrierSubj},
		})
		if err := api.CreateSubmodel(barrier); err != nil {
			t.Fatalf("%s: barrier create: %v", sc.ID, err)
		}
		waitForRoutedTrigger(t, api, natsURL, barrierSMID, "BP", barrierSubj,
			fmt.Sprintf("%s: barrier", sc.ID), p)
	}

	// ---- Wait for the expected events, then settle ----
	// Poll the subjects that should fire until they do, instead of assuming a
	// fixed delay covers the pipeline's latency. On the Rancher/WSL Docker
	// this suite runs against (the development notes, "Known environment quirks") the
	// PostgreSQL bridge drives two replication slots plus the index maintainer
	// in one process; an event landing at 5.2s would otherwise read as
	// "expected event, got none".
	//
	// The settle afterwards is still needed, but only for the opposite
	// question: it gives a wrongly-delivered event time to show up on a
	// subject that should have stayed silent. It no longer has to absorb
	// delivery latency as well.
	waitForExpectedSubjects(t, natsURL, exp, scoped, before, 45*time.Second)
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

	// Selectivity control: BEE_NEG observes an element no scenario writes, so
	// any delivery here means the event was routed indiscriminately rather
	// than matched against the change path (see bridgeScenarioFixture).
	if len(bees) > 0 {
		if got := after[negSubject] - before[negSubject]; got > 0 {
			t.Errorf("%s: BEE_NEG: expected NO event on %q (it observes an element no scenario touches), got %d — "+
				"the event was fanned out to every registration instead of matched on the change path",
				sc.ID, negSubject, got)
		}
	}
}

// waitForExpectedSubjects blocks until every registration level that exp says
// should fire has at least one message beyond its baseline count, or timeout
// elapses. Returning on timeout is deliberate: the per-level assertion that
// follows produces a far better failure message (which level, which subject,
// what the counts were) than anything this helper could.
func waitForExpectedSubjects(t *testing.T, natsURL string, exp map[RegistrationLevel]bool, scoped func(RegistrationLevel) string, before map[string]int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		pending := false
		for _, level := range RegistrationLevelOrder {
			if !exp[level] {
				continue
			}
			subject := scoped(level)
			n, err := countNATSMessages(natsURL, subject)
			if err != nil {
				t.Fatalf("matrix: count %q: %v", subject, err)
			}
			if int(n) <= before[subject] {
				pending = true
				break
			}
		}
		if !pending || time.Now().After(deadline) {
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// waitForRoutedTrigger patches propIDShort on submodelID until a routed
// message lands on subject, proving that the maintainer has registered this
// submodel's BasicEventElements and the pipeline is delivering. Fails the test
// (with the bridge's stderr) if nothing arrives within 30s.
func waitForRoutedTrigger(t *testing.T, api *BasyxAPI, natsURL, submodelID, propIDShort, subject, what string, p *bridgeProc) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	var lastErr error
	for i := 0; time.Now().Before(deadline); i++ {
		if err := api.PatchElementValue(submodelID, fmt.Sprintf("triggered-%d", i), propIDShort); err != nil {
			lastErr = fmt.Errorf("trigger write: %w", err)
			time.Sleep(500 * time.Millisecond)
			continue
		}
		remaining := time.Until(deadline)
		if remaining < 100*time.Millisecond {
			break
		}
		_, lastErr = tryFindNATSMessage(natsURL, subject, min(remaining, 6*time.Second))
		if lastErr == nil {
			return
		}
		time.Sleep(1 * time.Second)
	}
	t.Fatalf("%s: not routed on %s: %v\nstderr: %s", what, subject, lastErr, p.stderrForDiagnostics())
}

// bridgeWarmup creates throwaway submodels with a whole-submodel BEE until one
// routes an event, confirming the bridge pipeline is live before the scenarios
// start. The per-attempt timeout is deliberately long (15s) so that at most
// ~8 warmup submodels are created in the worst case, keeping the bridge's
// backlog shallow enough for scenarios to not time out behind it.
func bridgeWarmup(t *testing.T, api *BasyxAPI, p *bridgeProc, natsURL, cellName string) {
	t.Helper()
	subject := "warmup-" + cellName
	eventually(t, 120*time.Second, func() error {
		if p.hasExited() {
			return fmt.Errorf("bridge exited before warmup\nstderr: %s", p.stderrForDiagnostics())
		}
		smID := fmt.Sprintf("https://example.com/sm/matrix-%s-warmup-%d", cellName, time.Now().UnixNano())
		sm := bridgeSubmodel(smID, "WarmupSubmodel", []map[string]any{
			{modelType: "Property", idShort: "W", valueType: "xs:string", value: "warmup"},
		}, []beeDef{
			{idShort: "BEE_R4", observedPath: "", subject: subject},
		})
		if err := api.CreateSubmodel(sm); err != nil {
			return fmt.Errorf("warmup create: %w", err)
		}
		_, err := tryFindNATSMessage(natsURL, subject, 15*time.Second)
		return err
	})
}
