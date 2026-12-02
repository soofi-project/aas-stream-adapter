package submodel

import (
	"context"
	"errors"
	"testing"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/pgq/pgqtest"
)

// A read error during reconstruction stops the engine rather than publishing
// an incomplete entity. These tests pin the line between the two outcomes: a
// row that does not exist (pgx.ErrNoRows, or no key rows) is an absent
// optional attribute, every other error reaches the caller. Before, several
// paths returned an entity without its description, semanticId or language
// values on any error.

var errBoom = errors.New("boom")

const (
	smCore        = "FROM submodel s LEFT JOIN"
	smSemRef      = "FROM submodel_semantic_id_reference WHERE"
	smSemKeys     = "FROM submodel_semantic_id_reference_key WHERE"
	smTopElems    = "parent_sme_id IS NULL"
	elemPayload   = "FROM submodel_element_payload WHERE"
	elemSemRef    = "FROM submodel_element_semantic_id_reference WHERE"
	elemSemKeys   = "FROM submodel_element_semantic_id_reference_key WHERE"
	mlpValues     = "FROM multilanguage_property_value"
	mlpValueID    = "FROM multilanguage_property_payload"
	description   = `[{"language":"en","text":"d"}]`
	keyTypeGlobal = 11 // aastypes.KeyTypesGlobalReference
)

func withRules(t *testing.T, base []pgqtest.Rule, override ...pgqtest.Rule) *pgqtest.Querier {
	t.Helper()
	rules := make([]pgqtest.Rule, 0, len(base))
	for _, r := range base {
		for _, o := range override {
			if o.Match == r.Match {
				r = o
			}
		}
		rules = append(rules, r)
	}
	return &pgqtest.Querier{T: t, Rules: rules}
}

// elementRules is a Capability element (no detail table) with a description
// and a one-key semanticId.
func elementRules() []pgqtest.Rule {
	return []pgqtest.Rule{
		{Match: elemPayload, Rows: [][]any{{description, nil, nil, nil, nil, nil}}},
		{Match: elemSemRef, Rows: [][]any{{nil, 0}}},
		{Match: elemSemKeys, Rows: [][]any{{keyTypeGlobal, "urn:x"}}},
	}
}

func buildCapability(q *pgqtest.Querier) (map[string]any, error) {
	return buildElementMap(context.Background(), q, 7, aastypes.ModelTypeCapability, "c", "")
}

func TestElementPayloadAndSemanticIDPresent(t *testing.T) {
	elem, err := buildCapability(withRules(t, elementRules()))
	if err != nil {
		t.Fatalf("buildElementMap: %v", err)
	}
	if _, ok := elem["description"]; !ok {
		t.Errorf("description missing: %v", elem)
	}
	if _, ok := elem["semanticId"]; !ok {
		t.Errorf("semanticId missing: %v", elem)
	}
}

func TestElementAbsentRowsAreNotErrors(t *testing.T) {
	cases := []struct {
		name      string
		override  pgqtest.Rule
		wantDesc  bool
		wantSemID bool
	}{
		// The payload and the semanticId live in separate tables; a missing
		// payload row must not hide the semanticId.
		{"no payload row", pgqtest.Rule{Match: elemPayload}, false, true},
		{"no semanticId row", pgqtest.Rule{Match: elemSemRef}, true, false},
		{"semanticId without keys", pgqtest.Rule{Match: elemSemKeys}, true, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			elem, err := buildCapability(withRules(t, elementRules(), c.override))
			if err != nil {
				t.Fatalf("buildElementMap: %v", err)
			}
			if _, ok := elem["description"]; ok != c.wantDesc {
				t.Errorf("description present = %v, want %v", ok, c.wantDesc)
			}
			if _, ok := elem["semanticId"]; ok != c.wantSemID {
				t.Errorf("semanticId present = %v, want %v", ok, c.wantSemID)
			}
		})
	}
}

func TestElementReadErrorsPropagate(t *testing.T) {
	cases := []struct {
		name     string
		override pgqtest.Rule
	}{
		{"payload scan", pgqtest.Rule{Match: elemPayload, Err: errBoom}},
		{"semanticId scan", pgqtest.Rule{Match: elemSemRef, Err: errBoom}},
		{"semanticId keys query", pgqtest.Rule{Match: elemSemKeys, Err: errBoom}},
		{"semanticId keys scan", pgqtest.Rule{Match: elemSemKeys,
			Rows: [][]any{{keyTypeGlobal, "urn:x"}}, ScanErr: map[int]error{0: errBoom}}},
		{"semanticId keys iteration", pgqtest.Rule{Match: elemSemKeys,
			Rows: [][]any{{keyTypeGlobal, "urn:x"}}, IterErr: errBoom}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := buildCapability(withRules(t, elementRules(), c.override))
			if !errors.Is(err, errBoom) {
				t.Fatalf("buildElementMap error = %v, want %v", err, errBoom)
			}
		})
	}
}

// mlpRules is a MultiLanguageProperty with the given language rows and no
// valueId payload row.
func mlpRules(values pgqtest.Rule) []pgqtest.Rule {
	return append(elementRules(), values, pgqtest.Rule{Match: mlpValueID})
}

func buildMLP(q *pgqtest.Querier) (map[string]any, error) {
	return buildElementMap(context.Background(), q, 7, aastypes.ModelTypeMultiLanguageProperty, "m", "")
}

func TestMultiLanguagePropertyValues(t *testing.T) {
	two := [][]any{{"en", "a"}, {"de", "b"}}

	elem, err := buildMLP(withRules(t, mlpRules(pgqtest.Rule{Match: mlpValues, Rows: two})))
	if err != nil {
		t.Fatalf("buildElementMap: %v", err)
	}
	if got := len(elem["value"].([]any)); got != 2 {
		t.Errorf("got %d language values, want 2", got)
	}

	// A failing second row used to be skipped, publishing one value fewer.
	for name, rule := range map[string]pgqtest.Rule{
		"scan of second row": {Match: mlpValues, Rows: two, ScanErr: map[int]error{1: errBoom}},
		"iteration":          {Match: mlpValues, Rows: two, IterErr: errBoom},
		"query":              {Match: mlpValues, Err: errBoom},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := buildMLP(withRules(t, mlpRules(rule)))
			if !errors.Is(err, errBoom) {
				t.Fatalf("buildElementMap error = %v, want %v", err, errBoom)
			}
		})
	}

	// A failing valueId read must not publish the property without it.
	_, err = buildMLP(withRules(t, mlpRules(pgqtest.Rule{Match: mlpValues, Rows: two}),
		pgqtest.Rule{Match: mlpValueID, Err: errBoom}))
	if !errors.Is(err, errBoom) {
		t.Fatalf("valueId query: buildElementMap error = %v, want %v", err, errBoom)
	}
}

// valueId is stored as a one-element JSON array (BaSyx' default '[]'), or in
// older rows as the Reference object itself.
func TestMultiLanguagePropertyValueID(t *testing.T) {
	ref := `{"type":"ExternalReference","keys":[{"type":"GlobalReference","value":"urn:v"}]}`
	for name, c := range map[string]struct {
		payload any
		want    bool
	}{
		"array":       {"[" + ref + "]", true},
		"object":      {ref, true},
		"empty array": {"[]", false},
		"null":        {nil, false},
	} {
		t.Run(name, func(t *testing.T) {
			elem, err := buildMLP(withRules(t, mlpRules(pgqtest.Rule{Match: mlpValues}),
				pgqtest.Rule{Match: mlpValueID, Rows: [][]any{{c.payload}}}))
			if err != nil {
				t.Fatalf("buildElementMap: %v", err)
			}
			got, ok := elem["valueId"].(map[string]any)
			if ok != c.want {
				t.Fatalf("valueId = %v, want present=%v", elem["valueId"], c.want)
			}
			if ok && got["type"] != "ExternalReference" {
				t.Errorf("valueId = %v, want the stored Reference", got)
			}
		})
	}
}

// submodelRules is a submodel without elements and with a one-key semanticId.
func submodelRules() []pgqtest.Rule {
	return []pgqtest.Rule{
		{Match: smCore, Rows: [][]any{{int64(1), "sm", nil, nil, nil, nil, nil, nil, nil, nil, nil}}},
		{Match: smSemRef, Rows: [][]any{{nil, 0}}},
		{Match: smSemKeys, Rows: [][]any{{keyTypeGlobal, "urn:x"}}},
		{Match: smTopElems},
	}
}

func assembleSM(q *pgqtest.Querier) (map[string]any, error) {
	return assembleSubmodelMap(context.Background(), q, "urn:sm")
}

func TestSubmodelSemanticID(t *testing.T) {
	sm, err := assembleSM(withRules(t, submodelRules()))
	if err != nil {
		t.Fatalf("assembleSubmodelMap: %v", err)
	}
	if _, ok := sm["semanticId"]; !ok {
		t.Errorf("semanticId missing: %v", sm)
	}

	sm, err = assembleSM(withRules(t, submodelRules(), pgqtest.Rule{Match: smSemRef}))
	if err != nil {
		t.Fatalf("no semanticId row: assembleSubmodelMap: %v", err)
	}
	if _, ok := sm["semanticId"]; ok {
		t.Errorf("no semanticId row: semanticId present: %v", sm)
	}

	sm, err = assembleSM(withRules(t, submodelRules(), pgqtest.Rule{Match: smSemKeys}))
	if err != nil {
		t.Fatalf("semanticId without keys: assembleSubmodelMap: %v", err)
	}
	if _, ok := sm["semanticId"]; ok {
		t.Errorf("semanticId without keys: semanticId present: %v", sm)
	}

	key := [][]any{{keyTypeGlobal, "urn:x"}}
	for name, rule := range map[string]pgqtest.Rule{
		"semanticId scan":           {Match: smSemRef, Err: errBoom},
		"semanticId keys query":     {Match: smSemKeys, Err: errBoom},
		"semanticId keys scan":      {Match: smSemKeys, Rows: key, ScanErr: map[int]error{0: errBoom}},
		"semanticId keys iteration": {Match: smSemKeys, Rows: key, IterErr: errBoom},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := assembleSM(withRules(t, submodelRules(), rule))
			if !errors.Is(err, errBoom) {
				t.Fatalf("assembleSubmodelMap error = %v, want %v", err, errBoom)
			}
		})
	}
}

// childRow is one submodel_element row as the element queries select it: a
// Capability, which reads no detail table.
var childRow = [][]any{{int64(8), "child", nil, int(aastypes.ModelTypeCapability)}}

func TestTopLevelElementReadErrorsPropagate(t *testing.T) {
	for name, rule := range map[string]pgqtest.Rule{
		"query":     {Match: smTopElems, Err: errBoom},
		"scan":      {Match: smTopElems, Rows: childRow, ScanErr: map[int]error{0: errBoom}},
		"iteration": {Match: smTopElems, Rows: childRow, IterErr: errBoom},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := assembleSM(withRules(t, append(submodelRules(), elementRules()...), rule))
			if !errors.Is(err, errBoom) {
				t.Fatalf("assembleSubmodelMap error = %v, want %v", err, errBoom)
			}
		})
	}
}

const childElems = "WHERE se.parent_sme_id = $1"

func TestChildElementReadErrorsPropagate(t *testing.T) {
	collection := func(q *pgqtest.Querier) (map[string]any, error) {
		return buildElementMap(context.Background(), q, 7, aastypes.ModelTypeSubmodelElementCollection, "coll", "")
	}
	base := append(elementRules(), pgqtest.Rule{Match: childElems, Rows: childRow})

	elem, err := collection(withRules(t, base))
	if err != nil {
		t.Fatalf("buildElementMap: %v", err)
	}
	if got, _ := elem["value"].([]any); len(got) != 1 {
		t.Errorf("collection value = %v, want one child", elem["value"])
	}

	for name, rule := range map[string]pgqtest.Rule{
		"query":     {Match: childElems, Err: errBoom},
		"scan":      {Match: childElems, Rows: childRow, ScanErr: map[int]error{0: errBoom}},
		"iteration": {Match: childElems, Rows: childRow, IterErr: errBoom},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := collection(withRules(t, base, rule))
			if !errors.Is(err, errBoom) {
				t.Fatalf("buildElementMap error = %v, want %v", err, errBoom)
			}
		})
	}
}

// BaSyx Go keeps a semanticId as JSON beside its key tables, and only the
// JSON holds referredSemanticId. As in BaSyx' read path, the JSON wins and
// the key tables are the fallback.
func TestSemanticIDPayload(t *testing.T) {
	const withReferred = `{"type":"ModelReference","keys":[{"type":"ConceptDescription","value":"urn:cd"}],` +
		`"referredSemanticId":{"type":"ExternalReference","keys":[{"type":"GlobalReference","value":"urn:referred"}]}}`
	cases := []struct {
		name      string
		row       []any
		keys      pgqtest.Rule
		wantKey   string
		wantRSID  bool
		wantSemID bool
	}{
		// The keys rule errors: the payload must be enough on its own.
		{"payload wins", []any{withReferred, 0}, pgqtest.Rule{Match: elemSemKeys, Err: errBoom}, "urn:cd", true, true},
		{"payload without reference row", []any{withReferred, nil}, pgqtest.Rule{Match: elemSemKeys, Err: errBoom}, "urn:cd", true, true},
		{"no payload", []any{nil, 0}, pgqtest.Rule{Match: elemSemKeys, Rows: [][]any{{keyTypeGlobal, "urn:x"}}}, "urn:x", false, true},
		{"empty payload", []any{"{}", 0}, pgqtest.Rule{Match: elemSemKeys, Rows: [][]any{{keyTypeGlobal, "urn:x"}}}, "urn:x", false, true},
		{"JSON null payload", []any{"null", 0}, pgqtest.Rule{Match: elemSemKeys, Rows: [][]any{{keyTypeGlobal, "urn:x"}}}, "urn:x", false, true},
		{"neither", []any{nil, nil}, pgqtest.Rule{Match: elemSemKeys, Err: errBoom}, "", false, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			elem, err := buildCapability(withRules(t, elementRules(),
				pgqtest.Rule{Match: elemSemRef, Rows: [][]any{c.row}}, c.keys))
			if err != nil {
				t.Fatalf("buildElementMap: %v", err)
			}
			sem, ok := elem["semanticId"].(map[string]any)
			if ok != c.wantSemID {
				t.Fatalf("semanticId present = %v, want %v: %v", ok, c.wantSemID, elem)
			}
			if !ok {
				return
			}
			keys, _ := sem["keys"].([]any)
			if len(keys) != 1 || keys[0].(map[string]any)["value"] != c.wantKey {
				t.Errorf("semanticId keys = %v, want %s", keys, c.wantKey)
			}
			if _, has := sem["referredSemanticId"]; has != c.wantRSID {
				t.Errorf("referredSemanticId present = %v, want %v: %v", has, c.wantRSID, sem)
			}
		})
	}

	_, err := buildCapability(withRules(t, elementRules(),
		pgqtest.Rule{Match: elemSemRef, Rows: [][]any{{"{not json", 0}}}))
	if err == nil {
		t.Errorf("undecodable payload: no error")
	}
}

// The submodel's own semanticId takes the same path.
func TestSubmodelSemanticIDPayload(t *testing.T) {
	const withReferred = `{"type":"ModelReference","keys":[{"type":"ConceptDescription","value":"urn:cd"}],` +
		`"referredSemanticId":{"type":"ExternalReference","keys":[{"type":"GlobalReference","value":"urn:referred"}]}}`
	sm, err := assembleSM(withRules(t, submodelRules(),
		pgqtest.Rule{Match: smSemRef, Rows: [][]any{{withReferred, 0}}},
		pgqtest.Rule{Match: smSemKeys, Err: errBoom}))
	if err != nil {
		t.Fatalf("assembleSubmodelMap: %v", err)
	}
	sem, _ := sm["semanticId"].(map[string]any)
	if sem == nil || sem["referredSemanticId"] == nil {
		t.Errorf("semanticId = %v, want the payload with its referredSemanticId", sm["semanticId"])
	}
}
