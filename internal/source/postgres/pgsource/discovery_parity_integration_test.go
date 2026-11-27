//go:build integration

package pgsource

import (
	"context"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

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

// paritySubmodel places BasicEventElements at every position the startup scan
// and the live stream must agree on: top level, in a collection, as list
// items, in a list nested in a list, in Entity statements, plus one inside an
// Operation variable that neither path discovers. The observed references
// cover every target kind (whole submodel, element, element via a list index,
// AAS, ConceptDescription, ExternalReference) with and without
// referredSemanticId, the brokers both reference types.
func paritySubmodel(smID string) map[string]any {
	sm := func(keys ...map[string]any) map[string]any {
		return akModelRef(append([]map[string]any{akKey("Submodel", smID)}, keys...)...)
	}
	withRSID := func(ref map[string]any, iri string) map[string]any {
		ref["referredSemanticId"] = akExt(iri)
		return ref
	}
	modelBroker := akModelRef(akKey("Submodel", "urn:parity:infra"), akKey("SubmodelElementCollection", "Kafka"))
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
			list("Values", "Property",
				map[string]any{"modelType": "Property", "valueType": "xs:int", "value": "10"},
				map[string]any{"modelType": "Property", "valueType": "xs:int", "value": "11"},
			),
			parityBEE("TopBEE", withRSID(sm(akKey("Property", "Temp")), "urn:parity:sem:temp"),
				akExt("urn:parity:sem:alarm"), modelBroker, "t-top", "output", "on"),
			parityBEE("IndexBEE", withRSID(sm(akKey("SubmodelElementList", "Values"), akKey("Property", "1")), "urn:parity:sem:value"),
				akExt("urn:parity:sem:index"), nil, "t-index", "output", "on"),
			list("Events", "BasicEventElement",
				parityBEE("", sm(), akExt("urn:parity:sem:whole"), nil, "t-list", "output", "on"),
				parityBEE("", sm(akKey("Property", "Temp")), nil, nil, "", "input", "off"),
			),
			list("Outer", "SubmodelElementList",
				list("", "BasicEventElement",
					parityBEE("", sm(akKey("SubmodelElementCollection", "Coll")), nil, modelBroker, "t-nested", "output", "on"),
				),
			),
			map[string]any{
				"modelType": "Entity", "idShort": "Ent", "entityType": "SelfManagedEntity",
				"globalAssetId": "urn:parity:asset",
				"statements": []any{
					parityBEE("AasBEE", akModelRef(akKey("AssetAdministrationShell", "urn:parity:aas")),
						akExt("urn:parity:sem:aas"), nil, "t-aas", "output", "on"),
				},
			},
			parityBEE("CdBEE", akModelRef(akKey("ConceptDescription", "urn:parity:cd")), nil, nil, "t-cd", "output", "on"),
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

	// BaSyx Go keeps the BEE inside the Operation variable, so its absence
	// below is the discovery paths' doing, not a write that dropped it.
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
	if top.SemanticID == nil || top.ObservedSemanticID == nil || len(top.EventElementKeys) != 1 {
		t.Errorf("TopBEE semanticId %v, observed semanticId %v, keys %v", top.SemanticID, top.ObservedSemanticID, top.EventElementKeys)
	}
	if top.MessageBroker != "urn:parity:infra/Kafka" || top.MessageTopic != "t-top" {
		t.Errorf("TopBEE broker %q topic %q", top.MessageBroker, top.MessageTopic)
	}
	if got := gotScan["Coll.CollBEE"].MessageBroker; got != "urn:parity:broker:global" {
		t.Errorf("CollBEE broker %q, want the GlobalReference value", got)
	}
	if got := gotScan["IndexBEE"].ObservedIDShortPath; got != "Values[1]" {
		t.Errorf("IndexBEE observed path %q, want Values[1]", got)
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
