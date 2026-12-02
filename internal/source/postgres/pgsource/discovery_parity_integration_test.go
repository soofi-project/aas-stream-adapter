//go:build integration

package pgsource

import (
	"context"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/route"
	scn "github.com/soofi-project/aas-stream-adapter/internal/scanner"
	pgscanner "github.com/soofi-project/aas-stream-adapter/internal/source/postgres/scanner"
)

// parityBEE builds a BasicEventElement map. idShort "" omits the idShort (SML
// children must not carry one, AASd-120); nil optional parts are left out.
func parityBEE(idShort string, observed, semanticID, broker map[string]any, topic, direction, state string) map[string]any {
	bee := map[string]any{
		"modelType": "BasicEventElement",
		"observed":  observed,
		"direction": direction,
		"state":     state,
	}
	if idShort != "" {
		bee["idShort"] = idShort
	}
	if semanticID != nil {
		bee["semanticId"] = semanticID
	}
	if broker != nil {
		bee["messageBroker"] = broker
	}
	if topic != "" {
		bee["messageTopic"] = topic
	}
	return bee
}

// withListAttr sets one more attribute on a list map and returns it.
func withListAttr(l map[string]any, key string, value any) map[string]any {
	l[key] = value
	return l
}

// paritySubmodel places BasicEventElements at every position the startup scan
// and the live stream must agree on: top level, in a collection, as list
// items, in a list nested in a list, in Entity statements, plus one inside an
// Operation variable that neither path discovers. The observed references
// cover every target kind (whole submodel, element, element via a list index,
// AAS, ConceptDescription) with and without referredSemanticId. semanticIds
// are ExternalReferences and ModelReferences with several key types, so the
// scan's integer enum decoding is compared for more than GlobalReference.
//
// Two inputs are deliberately invalid per Part 1, as robustness cases that
// BaSyx Go accepts and both paths must still treat alike: ExtBEE observes an
// ExternalReference (observed is ModelReference<Referable>), and CollBEE's
// messageBroker is an ExternalReference (it must refer to a Submodel, SML,
// SMC or Entity).
func paritySubmodel(smID string) map[string]any {
	sm := func(keys ...map[string]any) map[string]any {
		return akModelRef(append([]map[string]any{akKey("Submodel", smID)}, keys...)...)
	}
	withRSID := func(ref map[string]any, iri string) map[string]any {
		ref["referredSemanticId"] = akExt(iri)
		return ref
	}
	// URL-valued keys: joining them with "/" would be ambiguous, the canonical
	// broker key is not.
	modelBroker := akModelRef(akKey("Submodel", "https://parity.example/sm/infra"), akKey("SubmodelElementCollection", "Kafka"))
	globalBroker := akExt("urn:parity:broker:global")
	list := func(idShort, typeValue string, items ...any) map[string]any {
		l := map[string]any{
			"modelType":            "SubmodelElementList",
			"typeValueListElement": typeValue, "orderRelevant": true, "value": items,
		}
		if idShort != "" { // list items carry no idShort (AASd-120)
			l["idShort"] = idShort
		}
		return l
	}

	return map[string]any{
		"modelType": "Submodel", "id": smID, "idShort": "Parity",
		"submodelElements": []any{
			akProp("Temp", "xs:int", "1"),
			akColl("Coll",
				akProp("Inner", "xs:int", "2"),
				parityBEE("CollBEE", sm(akKey("SubmodelElementCollection", "Coll"), akKey("Property", "Inner")),
					nil, globalBroker, "", "output", "on"),
			),
			withListAttr(list("Values", "Property",
				map[string]any{"modelType": "Property", "valueType": "xs:int", "value": "10"},
				map[string]any{"modelType": "Property", "valueType": "xs:int", "value": "11"},
			), "valueTypeListElement", "xs:int"), // AASd-109
			parityBEE("TopBEE", withRSID(sm(akKey("Property", "Temp")), "urn:parity:sem:temp"),
				// referredSemanticId lives only in BaSyx' JSONB payload of the
				// reference, not in its key tables.
				withRSID(akExt("urn:parity:sem:alarm"), "urn:parity:sem:alarm:referred"), modelBroker, "t-top", "output", "on"),
			parityBEE("IndexBEE", withRSID(sm(akKey("SubmodelElementList", "Values"), akKey("Property", "1")), "urn:parity:sem:value"),
				akModelRef(akKey("ConceptDescription", "urn:parity:cd:index")), nil, "t-index", "output", "on"),
			// AASd-107: an item's semanticId equals semanticIdListElement.
			withListAttr(list("Events", "BasicEventElement",
				parityBEE("", sm(), akExt("urn:parity:sem:whole"), nil, "t-list", "output", "on"),
				parityBEE("", sm(akKey("Property", "Temp")), nil, nil, "", "input", "off"),
			), "semanticIdListElement", akExt("urn:parity:sem:whole")),
			// AASd-115: Events[1] has no semanticId and takes the list's.
			// Outer's semanticIdListElement applies to the inner list, not to
			// its item, so Outer[0][0] has none.
			withListAttr(list("Outer", "SubmodelElementList",
				list("", "BasicEventElement",
					parityBEE("", sm(akKey("SubmodelElementCollection", "Coll")), nil, modelBroker, "t-nested", "output", "on"),
				),
			), "semanticIdListElement", akExt("urn:parity:sem:outer")),
			map[string]any{
				"modelType": "Entity", "idShort": "Ent", "entityType": "SelfManagedEntity",
				"globalAssetId": "urn:parity:asset",
				"statements": []any{
					parityBEE("AasBEE", akModelRef(akKey("AssetAdministrationShell", "urn:parity:aas")),
						akExt("urn:parity:sem:aas"), nil, "t-aas", "output", "on"),
				},
			},
			parityBEE("CdBEE", akModelRef(akKey("ConceptDescription", "urn:parity:cd")),
				akModelRef(akKey("Submodel", "urn:parity:sem:sm"), akKey("SubmodelElementCollection", "Group"), akKey("Property", "P")),
				nil, "t-cd", "output", "on"),
			parityBEE("ExtBEE", akExt("urn:parity:external"), nil, nil, "t-ext", "output", "on"),
			map[string]any{
				"modelType": "Operation", "idShort": "Op",
				"inputVariables": []any{
					map[string]any{"value": parityBEE("OpBEE", sm(akKey("Property", "Temp")), nil, nil, "t-op", "output", "on")},
				},
			},
		},
	}
}

// The startup scan (SQL over the BaSyx Go tables) and the live stream
// (route.DiscoverFromSubmodel over the submodel pgsource rebuilds from the
// replica) must describe every BasicEventElement identically. Otherwise an
// event's `source`, `sourceSemanticId` or `observableReference` changes after
// the first stream update of the submodel. The MongoDB counterpart is
// TestScanAndStreamDiscoveryAgree.
func TestScanAndStreamDiscoveryAgreePostgres(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	st := itest.StartBasyxGoStack(ctx, t)

	p, err := Open(ctx, Config{
		PrimaryURI: st.Primary.QueryURI, ReplicaURI: st.ReplicaURI, Slot: "discovery_parity",
		Streams: gateStreams(gateLogger()), Logger: gateLogger(),
	})
	must(t, err)
	t.Cleanup(p.Close)

	const smID = "urn:parity:sm"
	must(t, st.API.CreateSubmodel(paritySubmodel(smID)))

	// BaSyx Go keeps the BEE inside the Operation variable. The stream-side
	// check on the rebuilt submodel follows below.
	raw, err := st.API.GetSubmodel(smID)
	must(t, err)
	if !strings.Contains(string(raw), `"OpBEE"`) {
		t.Fatalf("BaSyx Go did not store the Operation-variable BEE: %s", raw)
	}

	evs := collect(ctx, t, p, "submodel", 1)
	if err := p.Err(); err != nil {
		t.Fatalf("engine failed: %v", err)
	}
	if len(evs) != 1 {
		t.Fatalf("got %d submodel events, want 1", len(evs))
	}
	ev, ok := evs[0].(*event.SubmodelEvent)
	if !ok || ev.Submodel == nil {
		t.Fatalf("got %T, want a submodel event with a submodel", evs[0])
	}
	// The submodel pgsource rebuilt still carries the Operation-variable BEE,
	// so its absence from the stream below is the walk's doing, not the
	// rebuild's.
	if !rebuiltHasOperationBEE(ev.Submodel, "Op", "OpBEE") {
		t.Fatal("the rebuilt submodel lost the BEE in Op's input variables")
	}
	stream := route.DiscoverFromSubmodel(ev.Submodel)

	// The bridge hands the scanner the source URI, i.e. the primary.
	s, err := pgscanner.New(ctx, pgscanner.Config{URI: st.Primary.QueryURI, Logger: gateLogger()})
	must(t, err)
	t.Cleanup(func() { _ = s.Close() })
	all, _, err := s.Scan(ctx)
	must(t, err)
	var scan []scn.DiscoveredEventElement
	for _, d := range all {
		if d.SubmodelID == smID {
			scan = append(scan, d)
		}
	}

	byPath := func(ds []scn.DiscoveredEventElement) map[string]scn.DiscoveredEventElement {
		out := make(map[string]scn.DiscoveredEventElement, len(ds))
		for _, d := range ds {
			if _, dup := out[d.EventElementIDShortPath]; dup {
				t.Errorf("two registrations at %q", d.EventElementIDShortPath)
			}
			out[d.EventElementIDShortPath] = d
		}
		return out
	}
	gotStream, gotScan := byPath(stream), byPath(scan)

	// Pin the discovered set itself, so two paths that both miss an element
	// cannot agree by accident. Op.OpBEE sits in an Operation variable and is
	// discovered by neither path.
	wantPaths := []string{
		"CdBEE", "Coll.CollBEE", "Ent.AasBEE", "Events[0]", "Events[1]",
		"ExtBEE", "IndexBEE", "Outer[0][0]", "TopBEE",
	}
	for name, got := range map[string]map[string]scn.DiscoveredEventElement{"stream": gotStream, "scan": gotScan} {
		var paths []string
		for p := range got {
			paths = append(paths, p)
		}
		sort.Strings(paths)
		if !reflect.DeepEqual(paths, wantPaths) {
			t.Errorf("%s discovered %v, want %v", name, paths, wantPaths)
		}
	}

	for path, want := range gotStream {
		got, ok := gotScan[path]
		if !ok {
			continue // reported above
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: scan and stream disagree\nscan:   %+v\nstream: %+v", path, got, want)
		}
	}

	// Spot-check the resolved fields, so agreement on empty values fails.
	top := gotScan["TopBEE"]
	if top.ObservedKind != "SubmodelElement" || top.ObservedIDShortPath != "Temp" || top.ObservedTargetID != smID {
		t.Errorf("TopBEE observed = %q %q %q", top.ObservedKind, top.ObservedTargetID, top.ObservedIDShortPath)
	}
	if top.SemanticID == nil || top.SemanticID["referredSemanticId"] == nil || top.ObservedSemanticID == nil || len(top.EventElementKeys) != 1 {
		t.Errorf("TopBEE semanticId %v, observed semanticId %v, keys %v", top.SemanticID, top.ObservedSemanticID, top.EventElementKeys)
	}
	wantBroker := aasref.ReferenceKey(akModelRef(akKey("Submodel", "https://parity.example/sm/infra"), akKey("SubmodelElementCollection", "Kafka")))
	if wantBroker == "" || top.MessageBroker != wantBroker || top.MessageTopic != "t-top" {
		t.Errorf("TopBEE broker %q topic %q, want broker %q", top.MessageBroker, top.MessageTopic, wantBroker)
	}
	if got := gotScan["Events[1]"]; got.Direction != "input" || got.State != "off" || got.Active() {
		t.Errorf("Events[1] = %q/%q active=%v, want input/off inactive", got.Direction, got.State, got.Active())
	}
	if got := gotScan["TopBEE"]; got.Direction != "output" || got.State != "on" {
		t.Errorf("TopBEE = %q/%q, want output/on", got.Direction, got.State)
	}
	for _, path := range []string{"CdBEE", "IndexBEE"} {
		if sem := gotScan[path].SemanticID; sem == nil || sem["type"] != "ModelReference" {
			t.Errorf("%s semanticId %v, want the ModelReference", path, sem)
		}
	}
	if got, want := gotScan["Coll.CollBEE"].MessageBroker, aasref.ReferenceKey("urn:parity:broker:global"); got != want {
		t.Errorf("CollBEE broker %q, want the GlobalReference key %q", got, want)
	}
	if got := gotScan["IndexBEE"].ObservedIDShortPath; got != "Values[1]" {
		t.Errorf("IndexBEE observed path %q, want Values[1]", got)
	}
	// AASd-115, so agreement on a missing semanticId fails.
	if got, want := gotScan["Events[1]"].SemanticID, aasref.CanonicalReference(akExt("urn:parity:sem:whole")); want == nil || !reflect.DeepEqual(got, want) {
		t.Errorf("Events[1] semanticId %v, want the list's semanticIdListElement %v", got, want)
	}
	if got := gotScan["Outer[0][0]"].SemanticID; got != nil {
		t.Errorf("Outer[0][0] semanticId %v, want none (not a first-level child of Outer)", got)
	}
	if got := gotScan["Outer[0][0]"].EventElementKeys; len(got) != 3 {
		t.Errorf("Outer[0][0] keys %v, want three levels", got)
	}
	for path, kind := range map[string]string{"Ent.AasBEE": "AssetAdministrationShell", "CdBEE": "ConceptDescription", "ExtBEE": "", "Events[0]": "Submodel"} {
		if got := gotScan[path].ObservedKind; got != kind {
			t.Errorf("%s observed kind %q, want %q", path, got, kind)
		}
	}
}

// rebuiltHasOperationBEE reports whether sm has an Operation opID whose input
// variables hold a BasicEventElement beeID.
func rebuiltHasOperationBEE(sm aastypes.ISubmodel, opID, beeID string) bool {
	for _, el := range sm.SubmodelElements() {
		op, ok := el.(aastypes.IOperation)
		if !ok || op.IDShort() == nil || *op.IDShort() != opID {
			continue
		}
		for _, v := range op.InputVariables() {
			if bee, ok := v.Value().(aastypes.IBasicEventElement); ok && bee.IDShort() != nil && *bee.IDShort() == beeID {
				return true
			}
		}
	}
	return false
}
