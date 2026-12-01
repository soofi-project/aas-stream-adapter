package scanner

import (
	"context"
	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
	"reflect"
	"testing"

	scanners "github.com/soofi-project/aas-stream-adapter/internal/scanner"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
)

func TestNew_NilContext(t *testing.T) {
	_, err := New(nil, Config{URI: "postgres://localhost:5432/test"})
	if err == nil {
		t.Fatal("expected error for nil context, got nil")
	}
}

func TestNew_RequiresURI(t *testing.T) {
	_, err := New(context.Background(), Config{URI: ""})
	if err == nil {
		t.Fatal("expected error for empty URI, got nil")
	}
}

// The JSONB messageBroker column of a ModelReference broker with URL-valued
// keys becomes the same canonical key the live stream derives, and the two
// "/"-splits of one string stay distinct brokers.
func TestRowToDiscovered_ModelReferenceBroker(t *testing.T) {
	brokerJSON := func(sm, coll string) *string {
		s := `{"type":"ModelReference","keys":[{"type":"Submodel","value":"` + sm +
			`"},{"type":"SubmodelElementCollection","value":"` + coll + `"}]}`
		return &s
	}
	a := rowToDiscovered(scanRow{SubmodelID: "sm", MessageBroker: brokerJSON("https://x/sm/infra", "Kafka")})
	b := rowToDiscovered(scanRow{SubmodelID: "sm", MessageBroker: brokerJSON("https://x/sm", "infra/Kafka")})
	want := aasref.ReferenceKey(aasref.ModelReference([]aasref.Key{
		{Type: "Submodel", Value: "https://x/sm/infra"},
		{Type: "SubmodelElementCollection", Value: "Kafka"},
	}))
	if want == "" || a.MessageBroker != want {
		t.Errorf("MessageBroker = %q, want %q", a.MessageBroker, want)
	}
	if a.MessageBroker == b.MessageBroker {
		t.Errorf("both splits give broker key %q, want distinct keys", a.MessageBroker)
	}
}

// A JSONB column holding a JSON string (not a Reference object) is read as
// that bare identifier, i.e. one GlobalReference, like the MongoDB string
// spelling.
func TestRowToDiscovered_JSONStringBroker(t *testing.T) {
	col := `"urn:broker:x"`
	d := rowToDiscovered(scanRow{SubmodelID: "sm", MessageBroker: &col})
	want := `{"type":"ExternalReference","keys":[["GlobalReference","urn:broker:x"]]}`
	if d.MessageBroker != want {
		t.Errorf("MessageBroker = %s, want %s", d.MessageBroker, want)
	}
}

func TestRowToDiscovered(t *testing.T) {
	brokerJSON := `{"keys":[{"type":"GlobalReference","value":"http://broker.example.com"}]}`
	observedJSON := `{"keys":[{"type":"Submodel","value":"http://example.com/sm/1"},{"type":"Property","value":"P"}]}`
	semID := "https://admin-shell.io/IDTA/12345"
	observedWithSemID := `{"keys":[{"type":"Submodel","value":"http://example.com/sm/1"},{"type":"Property","value":"P"}],"referredSemanticId":{"keys":[{"type":"GlobalReference","value":"` + semID + `"}]}}`

	cases := []struct {
		name string
		row  scanRow
		want scanners.DiscoveredEventElement
	}{
		{
			name: "full element",
			row: scanRow{
				SubmodelID:    "http://example.com/sm/1",
				MessageTopic:  strPtr("aas/events"),
				MessageBroker: &brokerJSON,
				Observed:      &observedJSON,
				IDShortPath:   strPtr("EventList[0]"),
			},
			want: scanners.DiscoveredEventElement{
				SubmodelID:              "http://example.com/sm/1",
				MessageTopic:            "aas/events",
				MessageBroker:           aasref.ReferenceKey("http://broker.example.com"),
				ObservedIDShortPath:     "P",
				ObservedKind:            "SubmodelElement",
				ObservedTargetID:        "http://example.com/sm/1",
				EventElementIDShortPath: "EventList[0]",
			},
		},
		{
			name: "with observed semantic ID",
			row: scanRow{
				SubmodelID:    "http://example.com/sm/2",
				MessageTopic:  strPtr("aas/events"),
				MessageBroker: &brokerJSON,
				Observed:      &observedWithSemID,
				IDShortPath:   strPtr("SMC_1.Events[0]"),
			},
			want: scanners.DiscoveredEventElement{
				SubmodelID:              "http://example.com/sm/2",
				MessageTopic:            "aas/events",
				MessageBroker:           aasref.ReferenceKey("http://broker.example.com"),
				ObservedIDShortPath:     "P",
				ObservedKind:            "SubmodelElement",
				ObservedTargetID:        "http://example.com/sm/1",
				ObservedSemanticID:      map[string]any{"type": "ExternalReference", "keys": []any{map[string]any{"type": "GlobalReference", "value": semID}}},
				EventElementIDShortPath: "SMC_1.Events[0]",
			},
		},
		{
			name: "minimal element",
			row: scanRow{
				SubmodelID: "http://example.com/sm/3",
			},
			want: scanners.DiscoveredEventElement{
				SubmodelID: "http://example.com/sm/3",
			},
		},
		{
			name: "message broker as plain string",
			row: scanRow{
				SubmodelID:    "sm4",
				MessageTopic:  strPtr("topic"),
				MessageBroker: strPtr("http://broker.example.com"),
				Observed:      &observedJSON,
				IDShortPath:   strPtr("BEE_1"),
			},
			want: scanners.DiscoveredEventElement{
				SubmodelID:              "sm4",
				MessageTopic:            "topic",
				MessageBroker:           aasref.ReferenceKey("http://broker.example.com"),
				ObservedIDShortPath:     "P",
				ObservedKind:            "SubmodelElement",
				ObservedTargetID:        "http://example.com/sm/1",
				EventElementIDShortPath: "BEE_1",
			},
		},
		{
			name: "nil IDShortPath",
			row: scanRow{
				SubmodelID:    "http://example.com/sm/5",
				MessageTopic:  strPtr("aas/events"),
				MessageBroker: &brokerJSON,
				Observed:      &observedJSON,
				IDShortPath:   nil,
			},
			want: scanners.DiscoveredEventElement{
				SubmodelID:              "http://example.com/sm/5",
				MessageTopic:            "aas/events",
				MessageBroker:           aasref.ReferenceKey("http://broker.example.com"),
				ObservedIDShortPath:     "P",
				ObservedKind:            "SubmodelElement",
				ObservedTargetID:        "http://example.com/sm/1",
				EventElementIDShortPath: "",
			},
		},
		{
			// The observed reference names a different Submodel than the row's
			// own SubmodelID (the submodel the BEE physically lives in) — proves
			// the bug fix end-to-end through the postgres scanner: ObservedTargetID
			// must come from the reference itself, never substituted with the
			// scanning row's SubmodelID.
			name: "observed targets a different submodel than the row's own",
			row: scanRow{
				SubmodelID:   "http://example.com/sm/HOME",
				MessageTopic: strPtr("aas/events"),
				Observed:     strPtr(`{"keys":[{"type":"Submodel","value":"http://example.com/sm/OTHER"},{"type":"Property","value":"P"}]}`),
				IDShortPath:  strPtr("BEE_cross"),
			},
			want: scanners.DiscoveredEventElement{
				SubmodelID:              "http://example.com/sm/HOME",
				MessageTopic:            "aas/events",
				ObservedIDShortPath:     "P",
				ObservedKind:            "SubmodelElement",
				ObservedTargetID:        "http://example.com/sm/OTHER",
				EventElementIDShortPath: "BEE_cross",
			},
		},
		{
			// AAS-level observed reference (first key AssetAdministrationShell
			// rather than Submodel).
			name: "observed is AAS-level",
			row: scanRow{
				SubmodelID:   "http://example.com/sm/HOME",
				MessageTopic: strPtr("aas/events"),
				Observed:     strPtr(`{"keys":[{"type":"AssetAdministrationShell","value":"http://example.com/aas/1"}]}`),
				IDShortPath:  strPtr("BEE_aas"),
			},
			want: scanners.DiscoveredEventElement{
				SubmodelID:              "http://example.com/sm/HOME",
				MessageTopic:            "aas/events",
				ObservedIDShortPath:     "",
				ObservedKind:            "AssetAdministrationShell",
				ObservedTargetID:        "http://example.com/aas/1",
				EventElementIDShortPath: "BEE_aas",
			},
		},
		{
			// Malformed/unsupported observed reference: leading key is neither
			// Submodel nor AssetAdministrationShell. ObservedKind and
			// ObservedIDShortPath must both come out empty; that empty
			// ObservedIDShortPath does NOT mean "observes the whole submodel"
			// (that meaning is reserved for ObservedKind == "Submodel") --
			// route.unroutableObservedKind (internal/route/perspective.go) is
			// what keeps the observable perspective from misreading it that
			// way.
			name: "observed leading key is malformed/unsupported",
			row: scanRow{
				SubmodelID:   "http://example.com/sm/HOME",
				MessageTopic: strPtr("aas/events"),
				Observed:     strPtr(`{"keys":[{"type":"GlobalReference","value":"http://example.com/not-a-submodel-or-aas"}]}`),
				IDShortPath:  strPtr("BEE_malformed"),
			},
			want: scanners.DiscoveredEventElement{
				SubmodelID:              "http://example.com/sm/HOME",
				MessageTopic:            "aas/events",
				ObservedIDShortPath:     "",
				ObservedKind:            "",
				ObservedTargetID:        "",
				EventElementIDShortPath: "BEE_malformed",
			},
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := rowToDiscovered(c.row)
			if got.SubmodelID != c.want.SubmodelID {
				t.Errorf("SubmodelID = %q, want %q", got.SubmodelID, c.want.SubmodelID)
			}
			if got.MessageTopic != c.want.MessageTopic {
				t.Errorf("MessageTopic = %q, want %q", got.MessageTopic, c.want.MessageTopic)
			}
			if got.MessageBroker != c.want.MessageBroker {
				t.Errorf("MessageBroker = %q, want %q", got.MessageBroker, c.want.MessageBroker)
			}
			if got.ObservedIDShortPath != c.want.ObservedIDShortPath {
				t.Errorf("ObservedIDShortPath = %q, want %q", got.ObservedIDShortPath, c.want.ObservedIDShortPath)
			}
			if got.ObservedKind != c.want.ObservedKind {
				t.Errorf("ObservedKind = %q, want %q", got.ObservedKind, c.want.ObservedKind)
			}
			if got.ObservedTargetID != c.want.ObservedTargetID {
				t.Errorf("ObservedTargetID = %q, want %q", got.ObservedTargetID, c.want.ObservedTargetID)
			}
			if got.EventElementIDShortPath != c.want.EventElementIDShortPath {
				t.Errorf("EventElementIDShortPath = %q, want %q", got.EventElementIDShortPath, c.want.EventElementIDShortPath)
			}
			if !reflect.DeepEqual(got.ObservedSemanticID, c.want.ObservedSemanticID) {
				t.Errorf("ObservedSemanticID = %v, want %v", got.ObservedSemanticID, c.want.ObservedSemanticID)
			}
		})
	}
}

func strPtr(s string) *string {
	return &s
}

func TestPostgresScanner_LastScanCommitID_EmptyBeforeScan(t *testing.T) {
	s := &postgresScanner{}
	if got := s.LastScanCommitID(); got != "" {
		t.Errorf("LastScanCommitID before any Scan = %q, want empty (see scanner.CommitIDCapturer)", got)
	}
}

func TestPostgresScanner_LastScanCommitID_ReflectsCapturedLSN(t *testing.T) {
	s := &postgresScanner{}
	s.lastScanCommitID = cdc.CommitIDFromLSN(0x16B374D848)
	if got, want := s.LastScanCommitID(), "16B374D848"; got != want {
		t.Errorf("LastScanCommitID = %q, want %q", got, want)
	}
}

func TestKeysFromPathAndTypes(t *testing.T) {
	cases := []struct {
		name  string
		path  string
		types []string
		want  []aasref.Key
	}{
		{"top-level", "OnUpdate", []string{"BasicEventElement"},
			[]aasref.Key{{Type: "BasicEventElement", Value: "OnUpdate"}}},
		{"nested in list", "Events.Hooks[2]", []string{"SubmodelElementCollection", "SubmodelElementList", "BasicEventElement"},
			[]aasref.Key{{Type: "SubmodelElementCollection", Value: "Events"}, {Type: "SubmodelElementList", Value: "Hooks"}, {Type: "BasicEventElement", Value: "2"}}},
		{"chain shorter than path", "Events.OnUpdate", []string{"BasicEventElement"}, nil},
		{"empty path", "", nil, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := keysFromPathAndTypes(c.path, c.types); !reflect.DeepEqual(got, c.want) {
				t.Errorf("keysFromPathAndTypes(%q, %v) = %v, want %v", c.path, c.types, got, c.want)
			}
		})
	}
}

// AASd-115 on the scan side: the list's semanticIdListElement fills in only a
// missing own semanticId, and every form BaSyx Go stores an absent value in
// (NULL, JSON null, {}, []) leaves the BEE without one, as the stream side's
// reconstruction drops them.
func TestSemanticIDOrListElement(t *testing.T) {
	str := func(s string) *string { return &s }
	listRef := `{"type":"ExternalReference","keys":[{"type":"GlobalReference","value":"urn:sem:list"}]}`
	own := aasref.CanonicalReference(map[string]any{
		"type": "ExternalReference",
		"keys": []any{map[string]any{"type": "GlobalReference", "value": "urn:sem:own"}},
	})
	inherited := aasref.CanonicalReference(map[string]any{
		"type": "ExternalReference",
		"keys": []any{map[string]any{"type": "GlobalReference", "value": "urn:sem:list"}},
	})

	cases := []struct {
		name string
		own  map[string]any
		list *string
		want map[string]any
	}{
		{"own wins", own, str(listRef), own},
		{"own without list", own, nil, own},
		{"inherits", nil, str(listRef), inherited},
		{"no parent list", nil, nil, nil},
		{"empty column", nil, str(""), nil},
		{"json null", nil, str("null"), nil},
		{"empty object", nil, str("{}"), nil},
		{"empty array", nil, str("[]"), nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := semanticIDOrListElement(c.own, c.list); !reflect.DeepEqual(got, c.want) {
				t.Errorf("got %v, want %v", got, c.want)
			}
		})
	}
	if inherited == nil {
		t.Fatal("the inherited reference did not canonicalise; the cases above prove nothing")
	}
}
