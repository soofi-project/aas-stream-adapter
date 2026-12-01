package scanner

import (
	"context"
	"reflect"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/cdc"
)

func TestNew_RequiresURI(t *testing.T) {
	_, err := New(context.Background(), Config{URI: ""})
	if err == nil {
		t.Fatal("expected error for empty URI, got nil")
	}
}

func TestMongoScanner_LastScanCommitID_EmptyBeforeScan(t *testing.T) {
	s := &mongoScanner{}
	if got := s.LastScanCommitID(); got != "" {
		t.Errorf("LastScanCommitID before any Scan = %q, want empty (see scanner.CommitIDCapturer)", got)
	}
}

func TestMongoScanner_LastScanCommitID_ReflectsCapturedClusterTime(t *testing.T) {
	s := &mongoScanner{}
	s.lastScanCommitID = cdc.CommitIDFromClusterTime(bson.Timestamp{T: 1700000000, I: 1})
	if got, want := s.LastScanCommitID(), "1700000000_1"; got != want {
		t.Errorf("LastScanCommitID = %q, want %q", got, want)
	}
}

func TestElementToDiscovered(t *testing.T) {
	semID := "https://admin-shell.io/IDTA/12345"
	elem := map[string]any{
		"idShort":      "BEE_1",
		"messageTopic": "aas/events",
		"messageBroker": map[string]any{
			"keys": []any{
				map[string]any{"type": "GlobalReference", "value": "http://broker.example.com"},
			},
		},
		"semanticId": map[string]any{
			"keys": []any{
				map[string]any{"type": "GlobalReference", "value": semID},
			},
		},
		"observed": map[string]any{
			"keys": []any{
				map[string]any{"type": "Submodel", "value": "http://example.com/sm/1"},
				map[string]any{"type": "Property", "value": "P"},
			},
		},
	}

	d := elementToDiscovered("http://example.com/sm/1", elem, nil)

	if d.SubmodelID != "http://example.com/sm/1" {
		t.Errorf("SubmodelID = %q, want %q", d.SubmodelID, "http://example.com/sm/1")
	}
	if d.MessageTopic != "aas/events" {
		t.Errorf("MessageTopic = %q, want %q", d.MessageTopic, "aas/events")
	}
	// The stored reference has no type; it is completed as an
	// ExternalReference, so it gets the key of the bare GlobalReference.
	if want := aasref.ReferenceKey("http://broker.example.com"); d.MessageBroker != want {
		t.Errorf("MessageBroker = %q, want %q", d.MessageBroker, want)
	}
	if d.ObservedIDShortPath != "P" {
		t.Errorf("ObservedIDShortPath = %q, want %q", d.ObservedIDShortPath, "P")
	}
	if d.ObservedKind != "SubmodelElement" {
		t.Errorf("ObservedKind = %q, want %q", d.ObservedKind, "SubmodelElement")
	}
	if d.ObservedTargetID != "http://example.com/sm/1" {
		t.Errorf("ObservedTargetID = %q, want %q", d.ObservedTargetID, "http://example.com/sm/1")
	}
	if got := aasref.ExtractReferenceID(d.SemanticID); got != semID {
		t.Errorf("SemanticID = %v, want %q", d.SemanticID, semID)
	}
	if d.SemanticID["type"] != "ExternalReference" {
		t.Errorf("SemanticID type = %v, want ExternalReference (inferred from the GlobalReference key)", d.SemanticID["type"])
	}
	if d.ObservedSemanticID != nil {
		t.Errorf("ObservedSemanticID = %v, want nil", d.ObservedSemanticID)
	}
	wantKeys := []aasref.Key{{Type: "Submodel", Value: "http://example.com/sm/1"}, {Type: "Property", Value: "P"}}
	if !reflect.DeepEqual(d.ObservedKeys, wantKeys) {
		t.Errorf("ObservedKeys = %v, want %v", d.ObservedKeys, wantKeys)
	}
}

func TestElementToDiscovered_WithObservedSemanticID(t *testing.T) {
	obsSemID := "https://admin-shell.io/IDTA/observed"
	elem := map[string]any{
		"idShort": "BEE_2",
		"observed": map[string]any{
			"keys": []any{
				map[string]any{"type": "Submodel", "value": "http://example.com/sm/1"},
				map[string]any{"type": "Property", "value": "P"},
			},
			"referredSemanticId": map[string]any{
				"keys": []any{
					map[string]any{"type": "GlobalReference", "value": obsSemID},
				},
			},
		},
	}

	d := elementToDiscovered("http://example.com/sm/2", elem, nil)

	if d.ObservedSemanticID == nil {
		t.Fatal("expected ObservedSemanticID, got nil")
	}
	if got := aasref.ExtractReferenceID(d.ObservedSemanticID); got != obsSemID {
		t.Errorf("ObservedSemanticID = %v, want %q", d.ObservedSemanticID, obsSemID)
	}
	if d.ObservedKind != "SubmodelElement" {
		t.Errorf("ObservedKind = %q, want %q", d.ObservedKind, "SubmodelElement")
	}
	if d.ObservedTargetID != "http://example.com/sm/1" {
		t.Errorf("ObservedTargetID = %q, want %q", d.ObservedTargetID, "http://example.com/sm/1")
	}
}

// TestElementToDiscovered_ObservedTargetsDifferentSubmodel proves the bug fix
// end-to-end through the scanner: the observed reference names a different
// Submodel than the one the BEE lives in and is being scanned, so
// ObservedTargetID must come from the reference itself, not from the
// scanning submodel's own id (the submodelID argument, which still feeds
// SubmodelID unchanged).
func TestElementToDiscovered_ObservedTargetsDifferentSubmodel(t *testing.T) {
	elem := map[string]any{
		"idShort": "BEE_cross",
		"observed": map[string]any{
			"keys": []any{
				map[string]any{"type": "Submodel", "value": "http://example.com/sm/OTHER"},
				map[string]any{"type": "Property", "value": "P"},
			},
		},
	}

	d := elementToDiscovered("http://example.com/sm/HOME", elem, nil)

	if d.SubmodelID != "http://example.com/sm/HOME" {
		t.Errorf("SubmodelID = %q, want %q (must stay the scanning submodel's id)", d.SubmodelID, "http://example.com/sm/HOME")
	}
	if d.ObservedKind != "SubmodelElement" {
		t.Errorf("ObservedKind = %q, want %q", d.ObservedKind, "SubmodelElement")
	}
	if d.ObservedTargetID != "http://example.com/sm/OTHER" {
		t.Errorf("ObservedTargetID = %q, want %q (read from the reference itself)", d.ObservedTargetID, "http://example.com/sm/OTHER")
	}
	if d.ObservedIDShortPath != "P" {
		t.Errorf("ObservedIDShortPath = %q, want %q", d.ObservedIDShortPath, "P")
	}
}

// TestElementToDiscovered_ObservedAASLevel covers an observed reference whose
// first key is AssetAdministrationShell rather than Submodel.
func TestElementToDiscovered_ObservedAASLevel(t *testing.T) {
	elem := map[string]any{
		"idShort": "BEE_aas",
		"observed": map[string]any{
			"keys": []any{
				map[string]any{"type": "AssetAdministrationShell", "value": "http://example.com/aas/1"},
			},
		},
	}

	d := elementToDiscovered("http://example.com/sm/HOME", elem, nil)

	if d.ObservedKind != "AssetAdministrationShell" {
		t.Errorf("ObservedKind = %q, want %q", d.ObservedKind, "AssetAdministrationShell")
	}
	if d.ObservedTargetID != "http://example.com/aas/1" {
		t.Errorf("ObservedTargetID = %q, want %q", d.ObservedTargetID, "http://example.com/aas/1")
	}
	if d.ObservedIDShortPath != "" {
		t.Errorf("ObservedIDShortPath = %q, want empty for AAS-level observed", d.ObservedIDShortPath)
	}
}

// TestElementToDiscovered_ObservedMalformedLeadingKey covers an observed
// reference whose leading key is neither Submodel nor
// AssetAdministrationShell (e.g. GlobalReference) -- unsupported/malformed,
// per aasref.ExtractObservedTarget. ObservedKind and ObservedIDShortPath must
// both come out empty; empty ObservedIDShortPath here does NOT mean "observes
// the whole submodel" (that meaning is reserved for ObservedKind ==
// "Submodel") -- route.unroutableObservedKind (internal/route/perspective.go)
// is what keeps the observable perspective from misreading it that way.
func TestElementToDiscovered_ObservedMalformedLeadingKey(t *testing.T) {
	elem := map[string]any{
		"idShort": "BEE_malformed",
		"observed": map[string]any{
			"keys": []any{
				map[string]any{"type": "GlobalReference", "value": "http://example.com/not-a-submodel-or-aas"},
			},
		},
	}

	d := elementToDiscovered("http://example.com/sm/HOME", elem, nil)

	if d.ObservedKind != "" {
		t.Errorf("ObservedKind = %q, want empty (malformed/unsupported leading key)", d.ObservedKind)
	}
	if d.ObservedTargetID != "" {
		t.Errorf("ObservedTargetID = %q, want empty (malformed/unsupported leading key)", d.ObservedTargetID)
	}
	if d.ObservedIDShortPath != "" {
		t.Errorf("ObservedIDShortPath = %q, want empty -- but this empty does NOT mean whole-submodel; ObservedKind is also empty, which route.unroutableObservedKind must treat as unroutable rather than whole-submodel", d.ObservedIDShortPath)
	}
}

func TestElementToDiscovered_MessageBrokerString(t *testing.T) {
	elem := map[string]any{
		"idShort":       "BEE_3",
		"messageTopic":  "aas/events",
		"messageBroker": "http://broker.example.com",
	}
	d := elementToDiscovered("sm1", elem, nil)
	if want := aasref.ReferenceKey("http://broker.example.com"); d.MessageBroker != want {
		t.Errorf("MessageBroker = %q, want %q", d.MessageBroker, want)
	}
}

// A ModelReference broker with URL-valued keys keeps its key boundaries, so
// the two "/"-splits of the same string stay distinct brokers.
func TestElementToDiscovered_ModelReferenceBroker(t *testing.T) {
	broker := func(sm, coll string) map[string]any {
		return map[string]any{
			"type": "ModelReference",
			"keys": []any{
				map[string]any{"type": "Submodel", "value": sm},
				map[string]any{"type": "SubmodelElementCollection", "value": coll},
			},
		}
	}
	a := elementToDiscovered("sm1", map[string]any{"messageBroker": broker("https://x/sm/infra", "Kafka")}, nil)
	b := elementToDiscovered("sm1", map[string]any{"messageBroker": broker("https://x/sm", "infra/Kafka")}, nil)
	if want := aasref.ReferenceKey(broker("https://x/sm/infra", "Kafka")); a.MessageBroker != want {
		t.Errorf("MessageBroker = %q, want %q", a.MessageBroker, want)
	}
	if a.MessageBroker == "" || a.MessageBroker == b.MessageBroker {
		t.Errorf("brokers %q and %q, want distinct non-empty keys", a.MessageBroker, b.MessageBroker)
	}
}

func TestElementToDiscovered_Minimal(t *testing.T) {
	elem := map[string]any{"idShort": "minimal"}
	d := elementToDiscovered("sm1", elem, nil)
	if d.SubmodelID != "sm1" {
		t.Errorf("SubmodelID = %q", d.SubmodelID)
	}
	if d.ObservedIDShortPath != "" {
		t.Errorf("unexpected ObservedIDShortPath: %q", d.ObservedIDShortPath)
	}
	if d.SemanticID != nil {
		t.Errorf("unexpected SemanticID: %v", d.SemanticID)
	}
}

// idShorts collects the idShort of every element the walker visits. Since the
// walker should only visit BasicEventElements, any non-BEE idShort in the
// result signals a walker bug (e.g. descending into a leaf it should skip).
func idShorts(elems []any) []string {
	var got []string
	walkBasicEventElements(elems, "", nil, func(_ string, _ []aasref.Key, m map[string]any, _ any) {
		s, _ := m["idShort"].(string)
		got = append(got, s)
	})
	return got
}

// TestWalkBasicEventElements_KeyChain pins the typed key chain the walker
// hands to visit: one key per level with each container's concrete type, and
// a list item keyed by its position (AASd-128) with the item's own type.
func TestWalkBasicEventElements_KeyChain(t *testing.T) {
	elems := []any{
		map[string]any{"idShort": "Events", "modelType": "SubmodelElementCollection", "value": []any{
			map[string]any{"idShort": "OnTop", "modelType": "BasicEventElement"},
			map[string]any{"idShort": "Hooks", "modelType": "SubmodelElementList", "value": []any{
				map[string]any{"modelType": "BasicEventElement"},
			}},
		}},
	}
	got := map[string][]aasref.Key{}
	walkBasicEventElements(elems, "", nil, func(path string, keys []aasref.Key, _ map[string]any, _ any) {
		got[path] = keys
	})
	want := map[string][]aasref.Key{
		"Events.OnTop": {{Type: "SubmodelElementCollection", Value: "Events"}, {Type: "BasicEventElement", Value: "OnTop"}},
		"Events.Hooks[0]": {
			{Type: "SubmodelElementCollection", Value: "Events"},
			{Type: "SubmodelElementList", Value: "Hooks"},
			{Type: "BasicEventElement", Value: "0"},
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("key chains = %v, want %v", got, want)
	}
}

// beePaths collects the idShort path of every BEE the walker visits.
func beePaths(elems []any) []string {
	var got []string
	walkBasicEventElements(elems, "", nil, func(path string, _ []aasref.Key, _ map[string]any, _ any) {
		got = append(got, path)
	})
	return got
}

func TestWalkBasicEventElements_PathTopLevel(t *testing.T) {
	elems := []any{
		map[string]any{"modelType": "BasicEventElement", "idShort": "E"},
	}
	if got := beePaths(elems); len(got) != 1 || got[0] != "E" {
		t.Fatalf("got %v, want [E]", got)
	}
}

func TestWalkBasicEventElements_PathNestedInCollection(t *testing.T) {
	elems := []any{
		map[string]any{
			"modelType": "SubmodelElementCollection",
			"idShort":   "SMC_1",
			"value": []any{
				map[string]any{"modelType": "BasicEventElement", "idShort": "Nested"},
			},
		},
	}
	if got := beePaths(elems); len(got) != 1 || got[0] != "SMC_1.Nested" {
		t.Fatalf("got %v, want [SMC_1.Nested]", got)
	}
}

func TestWalkBasicEventElements_PathInListUsesBrackets(t *testing.T) {
	// SML children carry no own idShort on the path — AASd-128 index brackets.
	elems := []any{
		map[string]any{
			"modelType": "SubmodelElementList",
			"idShort":   "SML_1",
			"value": []any{
				map[string]any{"modelType": "Property", "idShort": "P"},
				map[string]any{"modelType": "BasicEventElement", "idShort": "InList"},
			},
		},
	}
	if got := beePaths(elems); len(got) != 1 || got[0] != "SML_1[1]" {
		t.Fatalf("got %v, want [SML_1[1]]", got)
	}
}

func TestWalkBasicEventElements_PathInEntityStatements(t *testing.T) {
	elems := []any{
		map[string]any{
			"modelType": "Entity",
			"idShort":   "Entity_1",
			"statements": []any{
				map[string]any{"modelType": "BasicEventElement", "idShort": "InEntity"},
			},
		},
	}
	if got := beePaths(elems); len(got) != 1 || got[0] != "Entity_1.InEntity" {
		t.Fatalf("got %v, want [Entity_1.InEntity]", got)
	}
}

func TestWalkBasicEventElements_TopLevelBEE(t *testing.T) {
	elems := []any{
		map[string]any{"modelType": "Property", "idShort": "P"},
		map[string]any{"modelType": "BasicEventElement", "idShort": "E"},
	}
	if got := idShorts(elems); len(got) != 1 || got[0] != "E" {
		t.Fatalf("got %v, want [E]", got)
	}
}

func TestWalkBasicEventElements_NestedInCollection(t *testing.T) {
	elems := []any{
		map[string]any{
			"modelType": "SubmodelElementCollection",
			"idShort":   "SMC_1",
			"value": []any{
				map[string]any{"modelType": "Property", "idShort": "P"},
				map[string]any{"modelType": "BasicEventElement", "idShort": "Nested"},
			},
		},
	}
	if got := idShorts(elems); len(got) != 1 || got[0] != "Nested" {
		t.Fatalf("got %v, want [Nested]", got)
	}
}

func TestWalkBasicEventElements_NestedInList(t *testing.T) {
	elems := []any{
		map[string]any{
			"modelType": "SubmodelElementList",
			"idShort":   "SML_1",
			"value": []any{
				map[string]any{"modelType": "BasicEventElement", "idShort": "InList"},
			},
		},
	}
	if got := idShorts(elems); len(got) != 1 || got[0] != "InList" {
		t.Fatalf("got %v, want [InList]", got)
	}
}

func TestWalkBasicEventElements_TwoLevelsDeep(t *testing.T) {
	// SMC inside an SMC, BEE at the bottom — exercises arbitrary depth.
	elems := []any{
		map[string]any{
			"modelType": "SubmodelElementCollection",
			"idShort":   "Outer",
			"value": []any{
				map[string]any{
					"modelType": "SubmodelElementCollection",
					"idShort":   "Inner",
					"value": []any{
						map[string]any{"modelType": "BasicEventElement", "idShort": "Deep"},
					},
				},
			},
		},
	}
	if got := idShorts(elems); len(got) != 1 || got[0] != "Deep" {
		t.Fatalf("got %v, want [Deep]", got)
	}
}

func TestWalkBasicEventElements_MixedTopLevelAndNested(t *testing.T) {
	// Both a top-level and a nested BEE in the same tree must be found, in
	// document order.
	elems := []any{
		map[string]any{"modelType": "BasicEventElement", "idShort": "Top"},
		map[string]any{
			"modelType": "SubmodelElementCollection",
			"idShort":   "SMC_1",
			"value": []any{
				map[string]any{"modelType": "BasicEventElement", "idShort": "Nested"},
			},
		},
	}
	got := idShorts(elems)
	if len(got) != 2 || got[0] != "Top" || got[1] != "Nested" {
		t.Fatalf("got %v, want [Top Nested]", got)
	}
}

func TestWalkBasicEventElements_NoBEE(t *testing.T) {
	elems := []any{
		map[string]any{"modelType": "Property", "idShort": "P"},
		map[string]any{
			"modelType": "SubmodelElementCollection",
			"idShort":   "SMC_1",
			"value": []any{
				map[string]any{"modelType": "Range", "idShort": "R"},
			},
		},
	}
	if got := idShorts(elems); len(got) != 0 {
		t.Fatalf("got %v, want no visits", got)
	}
}

func TestWalkBasicEventElements_NestedInEntity(t *testing.T) {
	elems := []any{
		map[string]any{
			"modelType": "Entity",
			"idShort":   "Entity_1",
			"statements": []any{
				map[string]any{"modelType": "Property", "idShort": "P"},
				map[string]any{"modelType": "BasicEventElement", "idShort": "InEntity"},
			},
		},
	}
	if got := idShorts(elems); len(got) != 1 || got[0] != "InEntity" {
		t.Fatalf("got %v, want [InEntity]", got)
	}
}

func TestWalkBasicEventElements_EmptyAndNonArray(t *testing.T) {
	// Nil, an empty array, and non-array values must not panic and must
	// yield no visits — a submodel with no submodelElements hits the nil
	// branch (the field is absent from the normalised map).
	for _, v := range []any{nil, []any{}, "not an array", 42} {
		var got []string
		walkBasicEventElements(v, "", nil, func(_ string, _ []aasref.Key, m map[string]any, _ any) {
			s, _ := m["idShort"].(string)
			got = append(got, s)
		})
		if len(got) != 0 {
			t.Fatalf("got %v for %v, want no visits", got, v)
		}
	}
}
