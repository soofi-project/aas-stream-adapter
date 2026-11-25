//go:build integration

package pgsource

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	"github.com/FriedJannik/aas-go-sdk/verification"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// TestAllKindsMatchREST sends every submodel element kind and every xsd value
// type through the real path (BaSyx Go -> WAL -> replica -> reconstruction ->
// event) and compares each event field by field with BaSyx' REST answer for
// the same state. The gate fixtures only carry xs:string Properties and
// collections, which is why defects in JSON keys, temporal types and enum
// values surfaced late; this test is meant to catch the next one before a
// campaign tag. Every difference is collected and reported, not only the
// first.

const (
	allKindsSM      = "urn:test:allkinds"
	allKindsSpecial = "urn:test:allkinds:special"
	allKindsProbe   = "urn:test:allkinds:probe"
	allKindsSlot    = "allkinds_replica"
)

// xsdValue is one xsd type with the value the submodel is created with and
// the value a PATCH $value changes it to. The values are valid but not
// trivial: numbers above 1e6 and with more digits than a float64 carries,
// negative numbers, temporal values with offsets and fractions.
type xsdValue struct {
	typ, create, patch string
}

var allXSDValues = []xsdValue{
	{"xs:anyURI", "https://example.com/a?b=c#d", "urn:example:changed"},
	{"xs:base64Binary", "SGVsbG8gV29ybGQ=", "AAECAwQF"},
	{"xs:boolean", "true", "false"},
	{"xs:byte", "-128", "127"},
	{"xs:date", "2024-02-29", "1999-12-31"},
	{"xs:dateTime", "2024-01-01T10:00:00.123456+02:00", "2025-06-30T23:59:59Z"},
	{"xs:decimal", "12345678901234567890.123456789012345", "-0.000000000000000001"},
	{"xs:double", "-12345678.125", "3.141592653589793238462643"},
	{"xs:duration", "P1Y2M3DT4H5M6.7S", "-PT1S"},
	{"xs:float", "1234567.5", "-0.25"},
	{"xs:gDay", "---05", "---31"},
	{"xs:gMonth", "--02", "--12"},
	{"xs:gMonthDay", "--02-29", "--12-25"},
	{"xs:gYear", "2024", "1999"},
	{"xs:gYearMonth", "2024-09", "1999-12"},
	{"xs:hexBinary", "0FB7", "DEADBEEF"},
	{"xs:int", "-2147483648", "2147483647"},
	{"xs:integer", "123456789012345678901234567890", "-1000001"},
	{"xs:long", "9223372036854775807", "-9223372036854775808"},
	{"xs:negativeInteger", "-1000001", "-1"},
	{"xs:nonNegativeInteger", "0", "1000001"},
	{"xs:nonPositiveInteger", "0", "-1000001"},
	{"xs:positiveInteger", "1000001", "1"},
	{"xs:short", "-32768", "32767"},
	{"xs:string", "Grüße, \"quoted\"\nsecond line", "changed"},
	{"xs:time", "10:00:00.5+02:00", "23:59:59"},
	{"xs:unsignedByte", "255", "0"},
	{"xs:unsignedInt", "4294967295", "1"},
	{"xs:unsignedLong", "18446744073709551615", "1000001"},
	{"xs:unsignedShort", "65535", "0"},
}

// propIDShort is the idShort of the Property of an xsd type: P_dateTime.
func propIDShort(typ string) string { return "P_" + strings.TrimPrefix(typ, "xs:") }

// ---- fixture builders ------------------------------------------------------

func akKey(typ, value string) map[string]any { return map[string]any{"type": typ, "value": value} }

func akRef(typ string, keys ...map[string]any) map[string]any {
	ks := make([]any, len(keys))
	for i, k := range keys {
		ks[i] = k
	}
	return map[string]any{"type": typ, "keys": ks}
}

func akExt(value string) map[string]any {
	return akRef("ExternalReference", akKey("GlobalReference", value))
}

func akLangs(pairs ...string) []any {
	var out []any
	for i := 0; i+1 < len(pairs); i += 2 {
		out = append(out, map[string]any{"language": pairs[i], "text": pairs[i+1]})
	}
	return out
}

func akProp(idShort, valueType, value string) map[string]any {
	return map[string]any{"modelType": "Property", "idShort": idShort, "valueType": valueType, "value": value}
}

func akRange(idShort, valueType, min, max string) map[string]any {
	m := map[string]any{"modelType": "Range", "idShort": idShort, "valueType": valueType}
	if min != "" {
		m["min"] = min
	}
	if max != "" {
		m["max"] = max
	}
	return m
}

func akColl(idShort string, children ...any) map[string]any {
	return map[string]any{"modelType": "SubmodelElementCollection", "idShort": idShort, "value": children}
}

// akEDS is an IEC 61360 embedded data specification.
func akEDS(name string) []any {
	return []any{map[string]any{
		"dataSpecification": akExt("https://admin-shell.io/DataSpecificationTemplates/DataSpecificationIEC61360/3/0"),
		"dataSpecificationContent": map[string]any{
			"modelType":     "DataSpecificationIec61360",
			"preferredName": akLangs("en", name, "de", name+" (de)"),
		},
	}}
}

// withAllMetadata fills every payload column of an element: semanticId,
// supplementalSemanticIds, qualifiers, description, displayName, extensions,
// embeddedDataSpecifications and category.
func withAllMetadata(m map[string]any, tag string) map[string]any {
	m["category"] = "PARAMETER"
	m["semanticId"] = akExt("urn:sem:" + tag)
	m["supplementalSemanticIds"] = []any{akExt("urn:supp:" + tag + ":1"), akExt("urn:supp:" + tag + ":2")}
	m["qualifiers"] = []any{
		map[string]any{"type": "q:" + tag, "valueType": "xs:int", "value": "5", "kind": "ConceptQualifier"},
		map[string]any{"type": "q2:" + tag, "valueType": "xs:string", "value": "x", "valueId": akExt("urn:qv:" + tag)},
	}
	m["description"] = akLangs("en", "desc "+tag, "de", "Beschreibung "+tag)
	m["displayName"] = akLangs("en", "Name "+tag)
	m["extensions"] = []any{map[string]any{"name": "ext:" + tag, "valueType": "xs:string", "value": "e"}}
	m["embeddedDataSpecifications"] = akEDS(tag)
	return m
}

func akModelRef(keys ...map[string]any) map[string]any { return akRef("ModelReference", keys...) }

// smRef is a ModelReference to an element of the all-kinds submodel.
func smRef(idShort string) map[string]any {
	return akModelRef(akKey("Submodel", allKindsSM), akKey("Property", idShort))
}

// allKindsElements is every element kind, the NULL and empty variants, and
// one Property per xsd type.
func allKindsElements() []any {
	var els []any
	for _, v := range allXSDValues {
		p := akProp(propIDShort(v.typ), v.typ, v.create)
		if v.typ == "xs:string" {
			// Every payload column once, here on a top-level element and
			// on StmtInner on a nested one.
			p = withAllMetadata(p, "string")
		}
		els = append(els, p)
	}

	els = append(els,
		// NULL and empty variants.
		map[string]any{"modelType": "Property", "idShort": "PropNoValue", "valueType": "xs:int"},
		akRange("RangeMinOnly", "xs:int", "5", ""),
		map[string]any{"modelType": "Range", "idShort": "RangeEmptyString", "valueType": "xs:string", "min": "", "max": "z"},
		map[string]any{"modelType": "File", "idShort": "FileNoValue", "contentType": "text/plain"},
		map[string]any{"modelType": "Blob", "idShort": "BlobNoValue", "contentType": "application/octet-stream"},
		map[string]any{"modelType": "MultiLanguageProperty", "idShort": "MLPNoValue"},
		map[string]any{"modelType": "Entity", "idShort": "EntityNoGlobalAssetId", "entityType": "CoManagedEntity"},
		map[string]any{"modelType": "ReferenceElement", "idShort": "RefNoValue"},
		map[string]any{"modelType": "BasicEventElement", "idShort": "BEENoTopic",
			"observed": smRef("P_int"), "direction": "input", "state": "off"},

		// MultiLanguageProperty with three languages and a valueId.
		map[string]any{"modelType": "MultiLanguageProperty", "idShort": "MLP",
			"value": akLangs("en", "Hello", "de", "Hallo", "fr", "Bonjour"), "valueId": akExt("urn:mlp:value")},

		// Ranges, numeric and temporal.
		akRange("RangeNum", "xs:double", "-1.5", "1000000.25"),
		akRange("RangeTemporal", "xs:dateTime", "2024-01-01T10:00:00+02:00", "2024-01-02T10:00:00.5Z"),

		// File and Blob with content.
		map[string]any{"modelType": "File", "idShort": "File", "contentType": "application/pdf", "value": "https://example.com/doc.pdf"},
		map[string]any{"modelType": "Blob", "idShort": "Blob", "contentType": "application/octet-stream", "value": "AAECAwQFBgc="},

		// ReferenceElements, model and external.
		map[string]any{"modelType": "ReferenceElement", "idShort": "RefModel", "value": smRef("P_string")},
		map[string]any{"modelType": "ReferenceElement", "idShort": "RefExternal",
			"value": akRef("ExternalReference", akKey("GlobalReference", "urn:ext:1"), akKey("FragmentReference", "frag"))},

		// Relationships.
		map[string]any{"modelType": "RelationshipElement", "idShort": "Rel",
			"first": smRef("P_int"), "second": smRef("P_long")},
		map[string]any{"modelType": "AnnotatedRelationshipElement", "idShort": "ARE",
			"first": smRef("P_int"), "second": akExt("urn:ext:second"),
			"annotations": []any{
				akProp("AnnInt", "xs:int", "42"),
				map[string]any{"modelType": "MultiLanguageProperty", "idShort": "AnnMLP", "value": akLangs("en", "note")},
			}},

		// Entities with statements and specificAssetIds.
		map[string]any{"modelType": "Entity", "idShort": "EntitySelf", "entityType": "SelfManagedEntity",
			"globalAssetId":           "urn:asset:self",
			"description":             akLangs("en", "entity"),
			"semanticId":              akExt("urn:sem:entity"),
			"supplementalSemanticIds": []any{akExt("urn:supp:entity")},
			"statements": []any{
				akProp("StmtProp", "xs:double", "1000001.5"),
				akColl("StmtColl", withAllMetadata(akProp("StmtInner", "xs:string", "inner"), "stmt")),
			}},
		// The SDK checks AASd-014 as "exactly one of globalAssetId and
		// specificAssetIds" for a self-managed entity, hence two entities.
		map[string]any{"modelType": "Entity", "idShort": "EntitySpecific", "entityType": "SelfManagedEntity",
			"specificAssetIds": []any{
				map[string]any{"name": "serial", "value": "SN-1000001", "externalSubjectId": akExt("urn:subject:1")},
				map[string]any{"name": "batch", "value": "B-7", "semanticId": akExt("urn:sem:batch")},
			}},
		map[string]any{"modelType": "Entity", "idShort": "EntityCo", "entityType": "CoManagedEntity",
			"statements": []any{akProp("CoStmt", "xs:boolean", "false")}},

		// SubmodelElementLists.
		map[string]any{"modelType": "SubmodelElementList", "idShort": "ListTyped",
			"orderRelevant": false, "typeValueListElement": "Property", "valueTypeListElement": "xs:int",
			"semanticIdListElement":   akExt("urn:list:item"),
			"semanticId":              akExt("urn:sem:list"),
			"supplementalSemanticIds": []any{akExt("urn:supp:list")},
			"value": []any{
				map[string]any{"modelType": "Property", "valueType": "xs:int", "value": "3"},
				map[string]any{"modelType": "Property", "valueType": "xs:int", "value": "1", "semanticId": akExt("urn:list:item")},
				map[string]any{"modelType": "Property", "valueType": "xs:int", "value": "2"},
			}},
		map[string]any{"modelType": "SubmodelElementList", "idShort": "ListOfColl",
			"typeValueListElement": "SubmodelElementCollection",
			"value": []any{
				map[string]any{"modelType": "SubmodelElementCollection", "value": []any{akProp("ItemA", "xs:string", "a")}},
				map[string]any{"modelType": "SubmodelElementCollection", "value": []any{akProp("ItemB", "xs:string", "b")}},
			}},

		// A collection three levels deep.
		akColl("Nested",
			akProp("N1a", "xs:string", "1a"),
			akProp("N1b", "xs:string", "1b"),
			map[string]any{"modelType": "SubmodelElementCollection", "idShort": "L2",
				"qualifiers": []any{map[string]any{"type": "q:l2", "valueType": "xs:string", "value": "l2"}},
				"value": []any{
					akProp("N2", "xs:int", "2"),
					akColl("L3", akProp("N3", "xs:dateTime", "2024-05-05T05:05:05.5+05:00")),
				}},
		),

		// Operation with in, out and inout variables.
		map[string]any{"modelType": "Operation", "idShort": "Op",
			"inputVariables":    []any{map[string]any{"value": akProp("OpIn", "xs:int", "1")}},
			"outputVariables":   []any{map[string]any{"value": akProp("OpOut", "xs:string", "out")}},
			"inoutputVariables": []any{map[string]any{"value": akColl("OpInOut", akProp("OpInOutP", "xs:double", "2.5"))}},
		},

		map[string]any{"modelType": "Capability", "idShort": "Cap", "semanticId": akExt("urn:cap")},

		// A BasicEventElement with every attribute.
		map[string]any{"modelType": "BasicEventElement", "idShort": "BEE",
			"observed": smRef("P_string"), "direction": "output", "state": "on",
			"messageTopic": "topic/allkinds", "messageBroker": akModelRef(akKey("Submodel", allKindsSM)),
			"lastUpdate": "2024-01-01T10:00:00.5Z", "minInterval": "PT1S", "maxInterval": "P1DT2H"},
	)
	return els
}

// allKindsSubmodel is the main fixture: a submodel with every
// submodel-level attribute and every element kind.
func allKindsSubmodel() map[string]any {
	return map[string]any{
		"modelType": "Submodel", "id": allKindsSM, "idShort": "AllKinds", "kind": "Instance",
		"category": "CONSTANT",
		"administration": map[string]any{
			"version": "1", "revision": "2", "creator": akExt("urn:creator"), "templateId": "urn:template:allkinds",
		},
		"semanticId":              akExt("urn:sem:submodel"),
		"supplementalSemanticIds": []any{akExt("urn:supp:submodel")},
		"description":             akLangs("en", "all kinds", "de", "alle Arten"),
		"displayName":             akLangs("en", "All Kinds"),
		"qualifiers": []any{map[string]any{
			"type": "q:sm", "valueType": "xs:dateTime", "value": "2024-01-01T00:00:00Z", "kind": "ValueQualifier",
		}},
		"extensions":                 []any{map[string]any{"name": "ext:sm", "valueType": "xs:int", "value": "7", "refersTo": []any{smRef("P_int")}}},
		"embeddedDataSpecifications": akEDS("submodel"),
		"submodelElements":           allKindsElements(),
	}
}

// allKindsPutSubmodel is the main fixture as the PUT step sends it: changed
// values, two collection children swapped, one element added, one removed.
func allKindsPutSubmodel() map[string]any {
	sm := allKindsSubmodel()
	els := sm["submodelElements"].([]any)
	kept := els[:0]
	for _, e := range els {
		m := e.(map[string]any)
		switch m["idShort"] {
		case "Cap":
			continue // removed
		case "P_string":
			m["value"] = "after put"
		case "MLP":
			m["value"] = akLangs("en", "Hello again", "es", "Hola")
		case "Nested":
			v := m["value"].([]any)
			v[0], v[1] = v[1], v[0] // N1a and N1b swap positions
		case "EntitySelf":
			m["statements"] = []any{akProp("StmtProp", "xs:double", "-2.5")}
		}
		kept = append(kept, e)
	}
	sm["submodelElements"] = append(kept, akProp("Added", "xs:integer", "-1000000000000000000000"))
	return sm
}

// specialSubmodel holds the floating-point specials. They are in a submodel
// of their own so a BaSyx that rejects one of them does not take the main
// fixture down with it.
func specialSubmodel() map[string]any {
	return map[string]any{
		"modelType": "Submodel", "id": allKindsSpecial, "idShort": "Special",
		"submodelElements": []any{
			akProp("DoubleINF", "xs:double", "INF"),
			akProp("DoubleNegINF", "xs:double", "-INF"),
			akProp("DoubleNaN", "xs:double", "NaN"),
			akProp("FloatINF", "xs:float", "INF"),
			akProp("FloatNaN", "xs:float", "NaN"),
			akProp("DoubleExp", "xs:double", "1.5E300"),
		},
	}
}

// jsonRoundTrip returns v as encoding/json decodes it, so both sides of a
// comparison carry the same Go types.
func jsonRoundTrip(t *testing.T, v any) any {
	t.Helper()
	b, err := json.Marshal(v)
	must(t, err)
	var out any
	must(t, json.Unmarshal(b, &out))
	return out
}

// TestAllKindsFixtureIsValid checks the fixtures against the AAS meta-model
// without Docker: the Docker run is scarce, and a fixture BaSyx rejects with
// a 400 would waste it.
func TestAllKindsFixtureIsValid(t *testing.T) {
	var patched []any
	for _, v := range allXSDValues {
		patched = append(patched, akProp(propIDShort(v.typ), v.typ, v.patch))
	}
	for name, sm := range map[string]map[string]any{
		"main": allKindsSubmodel(), "put": allKindsPutSubmodel(), "special": specialSubmodel(),
		"patch values": {"modelType": "Submodel", "id": "urn:test:patched", "submodelElements": patched},
	} {
		t.Run(name, func(t *testing.T) {
			parsed, err := jsonization.SubmodelFromJsonable(jsonRoundTrip(t, sm))
			if err != nil {
				t.Fatalf("fixture does not parse: %v", err)
			}
			verification.Verify(parsed, func(e *verification.VerificationError) bool {
				t.Errorf("%s: %s", e.PathString(), e.Message)
				return false
			})
		})
	}
}

// ---- event reading ---------------------------------------------------------

// eventReader reads one stream through a single drain channel for the whole
// test. Starting the source again per step, as collect does, would leave the
// earlier drains feeding channels nobody reads.
type eventReader struct {
	t     *testing.T
	src   mirror.SourceAdapter
	items <-chan mirror.StreamItem
}

func newEventReader(ctx context.Context, t *testing.T, p *Process, stream string) *eventReader {
	t.Helper()
	src, err := p.Source(stream)
	must(t, err)
	items, err := src.Start(ctx, nil)
	must(t, err)
	return &eventReader{t: t, src: src, items: items}
}

// untilQuiet reads at least min events, then keeps reading until no event
// arrived for quiet; it gives up after max. Every item is confirmed, so the
// slot can move on.
func (r *eventReader) untilQuiet(min int, quiet, max time.Duration) []event.Event {
	r.t.Helper()
	var out []event.Event
	deadline := time.After(max)
	for {
		var idle <-chan time.Time
		if len(out) >= min {
			idle = time.After(quiet)
		}
		select {
		case it, ok := <-r.items:
			if !ok {
				return out
			}
			out = append(out, it.Event)
			r.src.(mirror.CheckpointConfirmer).ConfirmCheckpoint(it.Checkpoint)
		case <-idle:
			return out
		case <-deadline:
			return out
		}
	}
}

// ---- engine health ---------------------------------------------------------

type allKindsHealth struct {
	t       *testing.T
	p       *Process
	primary *pgx.Conn
	ctx     context.Context
}

// walPosition is the primary's current WAL position. It is read before a
// write: every commit of that write ends after it, while a position read
// after the write may never be reached when nothing commits afterwards.
func (h allKindsHealth) walPosition() pglogrepl.LSN {
	h.t.Helper()
	var s string
	must(h.t, h.primary.QueryRow(h.ctx, `SELECT pg_current_wal_lsn()::text`).Scan(&s))
	lsn, err := pglogrepl.ParseLSN(s)
	must(h.t, err)
	return lsn
}

// check asserts that the engine runs, applied the step's write, and that the
// slot confirmed past it.
func (h allKindsHealth) check(step string, before pglogrepl.LSN) {
	h.t.Helper()
	itest.Eventually(h.t, 60*time.Second, func() error {
		if err := h.p.Err(); err != nil {
			return fmt.Errorf("%s: engine stopped: %w", step, err)
		}
		if a := h.p.engine.Applied(); a <= before {
			return fmt.Errorf("%s: engine applied %s, not past %s", step, a, before)
		}
		var s *string
		if err := h.primary.QueryRow(h.ctx,
			`SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1`, allKindsSlot).Scan(&s); err != nil {
			return fmt.Errorf("%s: read slot: %w", step, err)
		}
		if s == nil {
			return fmt.Errorf("%s: slot has no confirmed_flush_lsn", step)
		}
		c, err := pglogrepl.ParseLSN(*s)
		if err != nil {
			return err
		}
		if c <= before {
			return fmt.Errorf("%s: slot confirmed %s, not past %s", step, c, before)
		}
		return nil
	})
}

// ---- comparison ------------------------------------------------------------

// unorderedKey reports whether the array under key in parent is a set of
// referable elements: submodel elements, a collection's value, entity
// statements, relationship annotations. REST sorts them by idShort, the event
// follows BaSyx' position order. A list's value and every other array keep
// their order.
func unorderedKey(parent map[string]any, key string) bool {
	switch key {
	case "submodelElements", "statements", "annotations":
		return true
	case "value":
		return parent["modelType"] == "SubmodelElementCollection"
	}
	return false
}

// byIDShort indexes a set of elements by idShort; ok is false if one has none.
func byIDShort(v []any) (map[string]any, bool) {
	out := map[string]any{}
	for _, e := range v {
		m, ok := e.(map[string]any)
		if !ok {
			return nil, false
		}
		id, ok := m["idShort"].(string)
		if !ok {
			return nil, false
		}
		out[id] = m
	}
	return out, true
}

func render(v any) string {
	if v == nil {
		return "<absent>"
	}
	b, _ := json.Marshal(v)
	s := string(b)
	if len(s) > 300 {
		s = s[:300] + "…"
	}
	return s
}

// diffJSON appends one line per difference between got (event) and want
// (REST): JSON path, event value, REST value.
func diffJSON(path string, got, want any, parent map[string]any, key string, out *[]string) {
	if reflect.DeepEqual(got, want) {
		return
	}
	switch w := want.(type) {
	case map[string]any:
		g, ok := got.(map[string]any)
		if !ok {
			break
		}
		keys := map[string]bool{}
		for k := range g {
			keys[k] = true
		}
		for k := range w {
			keys[k] = true
		}
		sorted := make([]string, 0, len(keys))
		for k := range keys {
			sorted = append(sorted, k)
		}
		sort.Strings(sorted)
		for _, k := range sorted {
			diffJSON(path+"."+k, g[k], w[k], w, k, out)
		}
		return
	case []any:
		g, ok := got.([]any)
		if !ok {
			break
		}
		if parent != nil && unorderedKey(parent, key) {
			gm, gok := byIDShort(g)
			wm, wok := byIDShort(w)
			if gok && wok {
				ids := map[string]bool{}
				for k := range gm {
					ids[k] = true
				}
				for k := range wm {
					ids[k] = true
				}
				sorted := make([]string, 0, len(ids))
				for k := range ids {
					sorted = append(sorted, k)
				}
				sort.Strings(sorted)
				for _, id := range sorted {
					diffJSON(fmt.Sprintf("%s[%s]", path, id), gm[id], wm[id], nil, "", out)
				}
				return
			}
		}
		if len(g) != len(w) {
			*out = append(*out, fmt.Sprintf("%s: length event %d, REST %d", path, len(g), len(w)))
		}
		for i := 0; i < len(g) && i < len(w); i++ {
			diffJSON(fmt.Sprintf("%s[%d]", path, i), g[i], w[i], nil, "", out)
		}
		return
	}
	*out = append(*out, fmt.Sprintf("%s: event %s, REST %s", path, render(got), render(want)))
}

// comparer compares events with REST and collects every difference.
type comparer struct {
	t     *testing.T
	api   *itest.BasyxGoAPI
	diffs []string
}

func (c *comparer) rest(raw json.RawMessage, err error) any {
	c.t.Helper()
	must(c.t, err)
	var v any
	must(c.t, json.Unmarshal(raw, &v))
	return v
}

// submodel compares an event's submodel with GET /submodels/{id}.
func (c *comparer) submodel(step string, ev *event.SubmodelEvent) {
	c.t.Helper()
	got, err := jsonization.ToJsonable(ev.Submodel)
	if err != nil {
		c.diffs = append(c.diffs, fmt.Sprintf("%s: event submodel does not serialize: %v", step, err))
		return
	}
	want := c.rest(c.api.GetSubmodelWithBlobValues(ev.Submodel.ID()))
	diffJSON(step+" "+ev.Submodel.ID(), jsonRoundTrip(c.t, got), want, nil, "", &c.diffs)
}

// element compares an element (from an event or a submodel event's
// submodel) with GET …/submodel-elements/{path}.
func (c *comparer) element(step, smID, path string, got any) {
	c.t.Helper()
	want := c.rest(c.api.GetElementWithBlobValues(smID, path))
	diffJSON(step+" "+smID+"/"+path, jsonRoundTrip(c.t, got), want, nil, "", &c.diffs)
}

// event compares whatever an event carries with REST.
func (c *comparer) event(step string, e event.Event) {
	c.t.Helper()
	ev, ok := e.(*event.SubmodelEvent)
	if !ok {
		c.diffs = append(c.diffs, fmt.Sprintf("%s: unexpected event %T", step, e))
		return
	}
	switch {
	case ev.Type == event.SmeDeleted || ev.Type == event.SmDeleted:
		// Nothing to compare: the element is gone on both sides.
	case ev.Submodel != nil:
		c.submodel(step, ev)
	case ev.Element != nil:
		got, err := jsonization.ToJsonable(ev.Element)
		if err != nil {
			c.diffs = append(c.diffs, fmt.Sprintf("%s: event element does not serialize: %v", step, err))
			return
		}
		c.element(step, ev.SubmodelID, ev.ElementIDShortPath, got)
	default:
		c.diffs = append(c.diffs, fmt.Sprintf("%s: %s event without content", step, ev.ChangeType()))
	}
}

func (c *comparer) report() {
	c.t.Helper()
	if len(c.diffs) > 0 {
		c.t.Errorf("%d differences between events and REST:\n  %s", len(c.diffs), strings.Join(c.diffs, "\n  "))
	}
}

// ---- the test --------------------------------------------------------------

func TestAllKindsMatchREST(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	st := itest.StartBasyxGoStack(ctx, t)

	p, err := Open(ctx, Config{
		PrimaryURI: st.Primary.QueryURI, ReplicaURI: st.ReplicaURI, Slot: allKindsSlot,
		Streams: gateStreams(gateLogger()), Logger: gateLogger(),
	})
	must(t, err)
	t.Cleanup(p.Close)

	primary, err := pgx.Connect(ctx, st.Primary.QueryURI)
	must(t, err)
	t.Cleanup(func() { primary.Close(context.Background()) })
	health := allKindsHealth{t: t, p: p, primary: primary, ctx: ctx}
	cmp := &comparer{t: t, api: st.API}
	defer cmp.report()
	rd := newEventReader(ctx, t, p, "submodel")

	const quiet, max = 2 * time.Second, 60 * time.Second

	// 1. Create. If BaSyx rejects the fixture, find the rejected elements
	// one by one, so the run names every culprit at once.
	before := health.walPosition()
	if err := st.API.CreateSubmodel(allKindsSubmodel()); err != nil {
		probeRejectedElements(t, st.API)
		t.Fatalf("create %s: %v", allKindsSM, err)
	}
	evs := rd.untilQuiet(1, quiet, max)
	health.check("create", before)
	if len(evs) != 1 || evs[0].ChangeType() != "SM_CREATED" {
		t.Fatalf("create: got %v, want one SM_CREATED", describeAll(t, evs))
	}
	cmp.event("create", evs[0])
	// The element read path of BaSyx (GET …/submodel-elements/{path}) is a
	// different query than the submodel read; compare each element with it.
	if sm := evs[0].(*event.SubmodelEvent).Submodel; sm != nil {
		for _, e := range sm.SubmodelElements() {
			got, err := jsonization.ToJsonable(e)
			must(t, err)
			cmp.element("create/element", allKindsSM, deref(e.IDShort()), got)
		}
	}

	// The floating-point specials, on their own.
	before = health.walPosition()
	if err := st.API.CreateSubmodel(specialSubmodel()); err != nil {
		t.Errorf("create %s (INF, NaN): %v", allKindsSpecial, err)
	} else {
		evs := rd.untilQuiet(1, quiet, max)
		health.check("create special", before)
		for _, e := range evs {
			cmp.event("create special", e)
		}
	}

	// 2. PATCH $value on every Property and both Ranges: the update path of
	// the detail tables, one type at a time.
	patch := func(step, path string, value any) {
		t.Helper()
		before := health.walPosition()
		if err := st.API.PatchValue(allKindsSM, path, value); err != nil {
			t.Errorf("%s: %v", step, err)
			return
		}
		evs := rd.untilQuiet(1, quiet, max)
		health.check(step, before)
		if len(evs) == 0 {
			t.Errorf("%s: no event", step)
		}
		for _, e := range evs {
			cmp.event(step, e)
		}
	}
	for _, v := range allXSDValues {
		patch("patch "+propIDShort(v.typ), propIDShort(v.typ), v.patch)
	}
	patch("patch RangeNum", "RangeNum", map[string]any{"min": "-1000001.75", "max": "123456789012345678.5"})
	patch("patch RangeTemporal", "RangeTemporal", map[string]any{"min": "2023-03-03T03:03:03.3-03:00", "max": "2023-04-04T04:04:04Z"})

	// 3. PUT the submodel with changed values, two collection children
	// swapped, one element added and one removed: BaSyx 1.1.5 reconciles in
	// place, which runs the deferred-constraint path of the replica apply.
	sm := allKindsPutSubmodel()
	before = health.walPosition()
	must(t, st.API.PutSubmodel(allKindsSM, sm))
	evs = rd.untilQuiet(1, quiet, max)
	health.check("put", before)
	t.Logf("put: %s", strings.Join(describeAll(t, evs), "; "))
	if len(evs) == 0 {
		t.Errorf("put: no event")
	}
	for _, e := range evs {
		cmp.event("put", e)
	}
}

// probeRejectedElements posts each element of the main fixture into an empty
// scratch submodel and reports the ones BaSyx rejects.
func probeRejectedElements(t *testing.T, api *itest.BasyxGoAPI) {
	t.Helper()
	if err := api.CreateSubmodel(map[string]any{"modelType": "Submodel", "id": allKindsProbe, "idShort": "Probe"}); err != nil {
		t.Logf("probe: create scratch submodel: %v", err)
		return
	}
	for _, e := range allKindsElements() {
		m := e.(map[string]any)
		if err := api.CreateElement(allKindsProbe, "", m); err != nil {
			t.Errorf("BaSyx rejects element %v: %v", m["idShort"], err)
		}
	}
}
