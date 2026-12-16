package ordering

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

// Schema names the payload format carried on a topic. The two arms of the
// comparison publish different formats onto different topics of the same
// broker, so the recorder cannot assume one shape.
type Schema string

const (
	// SchemaBasyx is BaSyx Java's own repository event format (SM_*/SME_*),
	// emitted in-band by the Kafka repository feature.
	SchemaBasyx Schema = "basyx"
	// SchemaBasyxMQTT is what the MQTT repository feature emits instead: the
	// bare serialised SubmodelElement, with the element's identity carried by
	// the topic rather than by an envelope around the body. The two features
	// do not share a format — observed live.
	SchemaBasyxMQTT Schema = "basyx-mqtt"
	// SchemaIDTA is the adapter's IDTAEventPayload, emitted out-of-band from
	// the change stream.
	SchemaIDTA Schema = "idta"
	// SchemaGoCloudEvents is what BaSyx Go's event outbox publishes: one
	// structured CloudEvent (JSON, content-type application/cloudevents+json)
	// per outbox row, with a JSON object in `data`. Observed live on BaSyx Go
	// 1.1.6: a record POST into a PCN submodel yields a
	// submodel.updated.v1 event followed by a pcn.v1 event on the same key.
	SchemaGoCloudEvents Schema = "go-cloudevents"
)

// CloudEvent types BaSyx Go's outbox publishes that the extractor tells apart.
// Only the PCN carries a probe value; the submodel-level update that precedes
// it on every record POST says nothing about which record was added.
const (
	CloudEventTypePCN             = "io.admin-shell.pcn.v1"
	CloudEventTypeSubmodelUpdated = "io.admin-shell.submodel.updated.v1"
)

// ParseSchema maps a configuration string onto a Schema, case-insensitively.
func ParseSchema(s string) (Schema, error) {
	switch Schema(strings.ToLower(strings.TrimSpace(s))) {
	case SchemaBasyx:
		return SchemaBasyx, nil
	case SchemaBasyxMQTT:
		return SchemaBasyxMQTT, nil
	case SchemaIDTA:
		return SchemaIDTA, nil
	case SchemaGoCloudEvents:
		return SchemaGoCloudEvents, nil
	default:
		return "", fmt.Errorf("ordering: unknown payload schema %q (want %q, %q, %q or %q)",
			s, SchemaBasyx, SchemaBasyxMQTT, SchemaIDTA, SchemaGoCloudEvents)
	}
}

// BasyxSchema is the payload format BaSyx' own repository feature publishes on
// the given transport. It is a property of the runtime, not a choice: the
// Kafka feature wraps the element in an SME_* envelope, the MQTT feature
// publishes the element itself. Deriving it from the transport keeps the two
// from being paired up wrongly in the recorder wiring.
func BasyxSchema(transport Transport) Schema {
	if transport == TransportMQTT {
		return SchemaBasyxMQTT
	}
	return SchemaBasyx
}

// Probe is what an event said about the probe element: the value it carried and
// the address it carried it under.
//
// PathKnown separates "the event addressed this element as X" from "this format
// does not say". They must not be conflated: a comparison that was never made
// has to look different in the result from one that was made and passed, or the
// arm that cannot be checked would be reported as clean. The BaSyx MQTT feature
// is the case in point — its message body is the bare element, and the address
// lives in the topic the message arrived on.
type Probe struct {
	// Value is the probe value the event carried.
	Value int64
	// Path is the idShort path the event addressed the element by. Empty when
	// PathKnown is false.
	Path string
	// PathKnown reports whether the format carried an address at all.
	PathKnown bool
	// Submodel is the submodel the event says the value belongs to. Set only
	// where it is needed to keep a multi-submodel workload apart (the
	// go-cloudevents schema and ExtractProbes); empty means "not stated", and
	// every single-submodel extraction path leaves it empty.
	Submodel string
}

// ExtractValue recovers the probe value an event carries for the element at
// elementPath. The second result is false when the event is simply not about
// that element — foreign elements, submodel-level creates, deletes without a
// body — which is a skip, not a failure. An error means the message could not
// be understood at all, which points at a misconfigured arm rather than at a
// defect and must stop the run instead of shrinking the sample.
func ExtractValue(schema Schema, elementPath string, data []byte) (int64, bool, error) {
	p, ok, err := ExtractProbe(schema, elementPath, data)
	return p.Value, ok, err
}

// ExtractProbe is ExtractValue plus the address the event delivered the value
// under. Same skip and error contract.
//
// The element is recognised by its trailing idShort rather than by the whole
// path (see matchesProbe): a workload that renames an ancestor moves the
// element's path without the element ceasing to be the probe, and an extractor
// that insisted on the configured path would score every post-rename event as
// "not about this element" — turning a misaddressing defect into a silently
// shorter sample.
func ExtractProbe(schema Schema, elementPath string, data []byte) (Probe, bool, error) {
	msg, err := decodeEvent(data)
	if err != nil {
		return Probe{}, false, err
	}
	switch schema {
	case SchemaBasyx:
		return extractBasyx(msg, elementPath)
	case SchemaBasyxMQTT:
		return extractBasyxMQTT(msg, elementPath)
	case SchemaIDTA:
		return extractIDTA(msg, elementPath)
	case SchemaGoCloudEvents:
		p, verdict, err := extractGoCloudEvents(msg, nil)
		return p, verdict == cloudEventProbe, err
	default:
		return Probe{}, false, fmt.Errorf("ordering: unknown payload schema %q", schema)
	}
}

// cloudEventVerdict is what the go-cloudevents extractor made of one event.
// Three outcomes rather than ok/not-ok, because the attribution reports a PCN
// of a submodel outside the run apart from an event of the run that carries no
// value: the first is the stack's own seed traffic, the second is the
// submodel.updated.v1 every record POST also produces.
type cloudEventVerdict int

const (
	cloudEventSkip cloudEventVerdict = iota
	cloudEventProbe
	cloudEventForeign
)

// extractGoCloudEvents reads a BaSyx Go outbox CloudEvent.
//
// The submodel comes from data.submodelId, falling back to the CloudEvent
// subject. When inScope is non-nil and names a submodel outside the run, the
// event is foreign and is judged before its value is parsed: the stack's demo
// seed also goes through the outbox, and a seed PCN whose record carries no
// integer ManufacturerChangeID must not abort the run through the error
// contract. An event whose submodel is not stated at all stays in scope.
//
// Inside the scope only pcn.v1 carries a value, read from
// data.record.ManufacturerChangeID with the same integer rules as a Property
// value; submodel.updated.v1 and any other type are skips. A pcn.v1 without
// that field, or with a non-integer one, is an error: the event is about the
// run and could not be understood. The format carries no element address —
// the record's idShort is not in the payload — so PathKnown stays false.
func extractGoCloudEvents(msg map[string]any, inScope func(string) bool) (Probe, cloudEventVerdict, error) {
	data, _ := msg["data"].(map[string]any)
	submodel, _ := data["submodelId"].(string)
	if submodel == "" {
		submodel, _ = msg["subject"].(string)
	}
	if inScope != nil && submodel != "" && !inScope(submodel) {
		return Probe{}, cloudEventForeign, nil
	}
	if t, _ := msg["type"].(string); t != CloudEventTypePCN {
		return Probe{}, cloudEventSkip, nil
	}
	record, _ := data["record"].(map[string]any)
	raw, present := record[PCNProbeIDShort]
	if !present || raw == nil {
		return Probe{}, cloudEventSkip, fmt.Errorf("ordering: pcn event for %q carries no record.%s", submodel, PCNProbeIDShort)
	}
	value, ok, err := propertyValue(map[string]any{"value": raw})
	if err != nil {
		return Probe{}, cloudEventSkip, fmt.Errorf("ordering: pcn event for %q: %w", submodel, err)
	}
	if !ok {
		return Probe{}, cloudEventSkip, fmt.Errorf("ordering: pcn event for %q carries no record.%s", submodel, PCNProbeIDShort)
	}
	return Probe{Value: value, Submodel: submodel}, cloudEventProbe, nil
}

// ExtractProbes is ExtractProbe for events that carry several probe values at
// once: every value the event holds, in document order, rather than the first.
//
// It exists for events that carry a container's state, such as a Records
// collection with every record added so far, where the first match would be
// the oldest record, not the new one. With element-granular events (#333) the
// adapter's event for a record POST is the created record alone and yields one
// probe. Which of the values the
// event actually delivered is the attribution's question (see Attributor),
// not this function's. For the IDTA schema each probe also carries the
// submodel from the event's observableReference; the other schemas hold at
// most one value and are answered by ExtractProbe. An empty result is a skip.
func ExtractProbes(schema Schema, elementPath string, data []byte) ([]Probe, error) {
	if schema != SchemaIDTA {
		p, ok, err := ExtractProbe(schema, elementPath, data)
		if err != nil || !ok {
			return nil, err
		}
		return []Probe{p}, nil
	}
	msg, err := decodeEvent(data)
	if err != nil {
		return nil, err
	}
	return idtaProbesWithSubmodel(msg, elementPath)
}

// idtaProbesWithSubmodel is ExtractProbes on an already decoded IDTA event.
func idtaProbesWithSubmodel(msg map[string]any, elementPath string) ([]Probe, error) {
	probes, err := extractIDTAAll(msg, elementPath)
	if err != nil {
		return nil, err
	}
	submodel := idtaSubmodel(msg)
	for i := range probes {
		probes[i].Submodel = submodel
	}
	return probes, nil
}

// extractIDTAAll is extractIDTA collecting every match. The differential case
// holds one element by definition and is answered by extractIDTA itself; the
// collection-rooted and whole-entity cases are searched in the same order and
// with the same fall-through as there.
func extractIDTAAll(msg map[string]any, elementPath string) ([]Probe, error) {
	payload, _ := msg["payload"].(map[string]any)
	if payload == nil {
		return nil, nil
	}
	idShort, _ := payload["idShort"].(string)
	if idShort == lastPathSegment(elementPath) {
		if _, hasValue := payload["value"]; hasValue {
			p, ok, err := extractIDTA(msg, elementPath)
			if err != nil || !ok {
				return nil, err
			}
			return []Probe{p}, nil
		}
	}
	var probes []Probe
	if idShort != "" {
		if children, ok := payload["value"].([]any); ok {
			if err := collectProbesInElements(children, containerPrefix(msg, idShort), elementPath, &probes); err != nil {
				return nil, err
			}
			if len(probes) > 0 {
				return probes, nil
			}
		}
	}
	elements, _ := payload["submodelElements"].([]any)
	if err := collectProbesInElements(elements, "", elementPath, &probes); err != nil {
		return nil, err
	}
	return probes, nil
}

// collectProbesInElements is findProbeInElements appending every match to out
// instead of returning the first.
func collectProbesInElements(elements []any, prefix, elementPath string, out *[]Probe) error {
	for i, raw := range elements {
		element, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		idShort, _ := element["idShort"].(string)
		path := joinElementPath(prefix, idShort, i)

		if children, isContainer := element["value"].([]any); isContainer {
			if err := collectProbesInElements(children, path, elementPath, out); err != nil {
				return err
			}
			continue
		}
		if !matchesProbe(path, elementPath) {
			continue
		}
		value, ok, err := propertyValue(element)
		if err != nil {
			return err
		}
		if ok {
			*out = append(*out, Probe{Value: value, Path: path, PathKnown: true})
		}
	}
	return nil
}

// idtaSubmodel reads the submodel id off an IDTA event's observableReference:
// the value of its Submodel key. Empty when the reference names none.
func idtaSubmodel(msg map[string]any) string {
	ref, _ := msg["observableReference"].(map[string]any)
	keys, _ := ref["keys"].([]any)
	for _, k := range keys {
		key, _ := k.(map[string]any)
		if t, _ := key["type"].(string); t == "Submodel" {
			v, _ := key["value"].(string)
			return v
		}
	}
	return ""
}

// decodeEvent parses one message body as a JSON object. A body that is not one
// means the arm is misconfigured, which is an error for every schema.
func decodeEvent(data []byte) (map[string]any, error) {
	var msg map[string]any
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, fmt.Errorf("ordering: decode event: %w", err)
	}
	return msg, nil
}

// matchesProbe reports whether candidate addresses the probe element that was
// configured as elementPath.
//
// Exact match, or same trailing idShort *at the same path depth*. The second
// case is what survives a rename of an ancestor: "Nest.Value" and
// "Renamed.Value" are the same element under two addresses, and telling them
// apart is the measurement, not a reason to discard one of them. The depth
// guard is what keeps that same-leaf match from becoming a latent
// false positive: without it, a candidate "Deep.Nest.Value" would match an
// elementPath of "Value" on nothing but the leaf, and events from a deeper
// nesting that this harness never produced would be scored as the probe. The
// leaf itself never changes in the workloads that use this — they rename the
// containing collection, never the probe.
func matchesProbe(candidate, elementPath string) bool {
	if candidate == elementPath {
		return true
	}
	if candidate == "" || !strings.Contains(candidate, ".") {
		return false
	}
	return strings.Count(candidate, ".") == strings.Count(elementPath, ".") &&
		lastPathSegment(candidate) == lastPathSegment(elementPath)
}

// extractBasyx reads the value out of a BaSyx SME_* event. The element is
// identified by smElementPath, the value sits in smElement.value. Events
// without an smElement (SM_CREATED and friends, produced by seeding) carry no
// element value and are skipped.
func extractBasyx(msg map[string]any, elementPath string) (Probe, bool, error) {
	path, _ := msg["smElementPath"].(string)
	element, _ := msg["smElement"].(map[string]any)
	if element == nil {
		return Probe{}, false, nil
	}
	// smElementPath is the address; the element's own idShort is only the leaf
	// and stands in when the envelope omitted the path. PathKnown follows that
	// distinction rather than the substitution: a leaf is not an address, and
	// scoring it as one would pass every rename unnoticed.
	pathKnown := path != ""
	if path == "" {
		path, _ = element["idShort"].(string)
	}
	if !matchesProbe(path, elementPath) {
		return Probe{}, false, nil
	}
	value, ok, err := propertyValue(element)
	if !ok || err != nil {
		return Probe{}, ok, err
	}
	return Probe{Value: value, Path: path, PathKnown: pathKnown}, true, nil
}

// extractBasyxMQTT reads the value out of a bare SubmodelElement, the shape
// BaSyx Java's MQTT repository feature publishes. There is no envelope: the
// message body *is* the element, and the element's identity lives in the topic
// (.../submodels/<id>/submodelElements/<idShortPath>/value/updated), which is why the
// harness subscribes to one concrete element topic rather than to a wildcard.
//
// The body still carries an idShort, and it is checked — but only against the
// last segment of the path, because that is what BaSyx serialises there: a
// PATCH on "Nest.Inner" publishes idShort "Inner". It is a guard against a
// mis-pinned topic, not the identification itself.
//
// Submodel-level events (.../submodels/created carries a whole Submodel) have
// no value and a different idShort, so they skip rather than fail — the
// concrete subscription means they should never arrive in the first place.
//
// This arm therefore never reports an address: PathKnown stays false, and the
// harness records the address comparison as not performed rather than as
// passed. Recovering it would mean carrying the topic each message arrived on
// down from the recorder, and a bare leaf idShort dressed up as a path would be
// worse than no answer — it would mark the one arm that cannot see rename
// defects as the arm that found none.
func extractBasyxMQTT(msg map[string]any, elementPath string) (Probe, bool, error) {
	idShort, _ := msg["idShort"].(string)
	if idShort != "" && idShort != lastPathSegment(elementPath) {
		return Probe{}, false, nil
	}
	value, ok, err := propertyValue(msg)
	if !ok || err != nil {
		return Probe{}, ok, err
	}
	return Probe{Value: value}, true, nil
}

// lastPathSegment returns the trailing idShort of a dotted idShort path.
func lastPathSegment(elementPath string) string {
	if i := strings.LastIndex(elementPath, "."); i >= 0 {
		return elementPath[i+1:]
	}
	return elementPath
}

// extractIDTA reads the value out of an IDTAEventPayload. The payload is
// either the changed SubmodelElement itself (the differential case) or the
// whole submodel (the adapter's fallback when it cannot diff) — both carry the
// value, so both are read rather than only the first.
//
// The two cases yield their address differently, and that is not an
// implementation detail but the thing being measured:
//
//   - Differential: the address is the event's own claim, carried in
//     observableReference's trailing SubmodelElement key. It is what the source
//     resolved the element to, so it is what can be wrong.
//   - Whole-entity: there is no per-element claim, so the address is composed
//     from where the element sits in the submodel document the event carried.
//
// The whole-entity search is recursive because the workloads that exercise
// addressing put the probe *inside* a collection — the level a top-level-only
// scan cannot reach. Without recursion the whole-entity arm (MongoDB with
// pre-images off, which is precisely the degraded configuration to be measured)
// would find nothing at all and report an empty sample instead of a defect.
func extractIDTA(msg map[string]any, elementPath string) (Probe, bool, error) {
	payload, _ := msg["payload"].(map[string]any)
	if payload == nil {
		return Probe{}, false, nil
	}

	// Differential: the payload is the element itself.
	if idShort, _ := payload["idShort"].(string); idShort == lastPathSegment(elementPath) {
		if _, hasValue := payload["value"]; hasValue {
			value, ok, err := propertyValue(payload)
			if !ok || err != nil {
				return Probe{}, ok, err
			}
			path, pathKnown := idtaElementAddress(msg)
			if !pathKnown {
				// No address on the event at all: still the probe's value, but
				// nothing to compare, so it must not be scored as correct.
				return Probe{Value: value}, true, nil
			}
			if !matchesProbe(path, elementPath) {
				return Probe{}, false, nil
			}
			return Probe{Value: value, Path: path, PathKnown: true}, true, nil
		}
	}

	// Collection-rooted: the payload is a collection, with the probe
	// somewhere in its value array, and the payload's idShort is the
	// collection's name — not the probe's leaf, which is why the differential
	// branch above fell through. The adapter emits this shape when a created
	// collection carries the probe, such as a PCN record POST (#333): the
	// event is a create of Records.R<v> with the record as payload. The
	// address that gets compared is composed from the collection's address on
	// the event (containerPrefix) and the element's position inside it, which
	// carries the collection's path *as delivered* — exactly what a rename
	// changes.
	if idShort, _ := payload["idShort"].(string); idShort != "" {
		if children, ok := payload["value"].([]any); ok {
			if found, foundOK, err := findProbeInElements(children, containerPrefix(msg, idShort), elementPath); foundOK || err != nil {
				return found, foundOK, err
			}
		}
	}

	// Whole-entity: walk the submodel and compose the path on the way down.
	elements, _ := payload["submodelElements"].([]any)
	if found, ok, err := findProbeInElements(elements, "", elementPath); ok || err != nil {
		return found, ok, err
	}
	return Probe{}, false, nil
}

// findProbeInElements searches a submodelElements array for the probe,
// composing the idShort path from prefix as it descends.
//
// Collections and lists are both `value` arrays in AAS JSON, and they address
// their children differently: a collection's child is named by its idShort, a
// list's by its position, since list items have none. Getting the second case
// wrong would only mis-render a path the workloads do not produce — but a path
// silently built out of empty segments would compare unequal to every truth
// entry and read as a wall of defects, so it is handled rather than assumed
// away.
func findProbeInElements(elements []any, prefix, elementPath string) (Probe, bool, error) {
	for i, raw := range elements {
		element, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		idShort, _ := element["idShort"].(string)
		path := joinElementPath(prefix, idShort, i)

		if children, isContainer := element["value"].([]any); isContainer {
			if found, ok, err := findProbeInElements(children, path, elementPath); ok || err != nil {
				return found, ok, err
			}
			continue
		}
		if !matchesProbe(path, elementPath) {
			continue
		}
		value, ok, err := propertyValue(element)
		if !ok || err != nil {
			return Probe{}, ok, err
		}
		return Probe{Value: value, Path: path, PathKnown: true}, true, nil
	}
	return Probe{}, false, nil
}

// joinElementPath appends one segment to an idShort path. Nameless children —
// SubmodelElementList items — are addressed by index, as the AAS path syntax
// does.
func joinElementPath(prefix, idShort string, index int) string {
	segment := idShort
	if segment == "" {
		segment = fmt.Sprintf("[%d]", index)
		if prefix == "" {
			return segment
		}
		return prefix + segment
	}
	if prefix == "" {
		return segment
	}
	return prefix + "." + segment
}

// idtaElementAddress reads the element address off an IDTA event's
// observableReference: the idShort path its element keys spell out, one key
// per level below the Submodel key, with a key following a
// SubmodelElementList key rendered as a [position] (AASd-128). An older wire
// format that put the whole dotted path into a single key reads the same way.
// That reference is the adapter's own statement of what changed, which is why
// it and not the payload is what gets compared against the commit's recorded
// path.
func idtaElementAddress(msg map[string]any) (string, bool) {
	ref, _ := msg["observableReference"].(map[string]any)
	if ref == nil {
		return "", false
	}
	keys, _ := ref["keys"].([]any)
	var b strings.Builder
	listItemNext := false
	found := false
	for _, k := range keys {
		key, ok := k.(map[string]any)
		if !ok {
			continue
		}
		t, _ := key["type"].(string)
		v, _ := key["value"].(string)
		if v == "" {
			continue
		}
		switch t {
		case "", "Submodel", "AssetAdministrationShell", "ConceptDescription", "GlobalReference":
			continue
		}
		if listItemNext {
			b.WriteString("[" + v + "]")
		} else {
			if found {
				b.WriteByte('.')
			}
			b.WriteString(v)
		}
		found = true
		listItemNext = t == "SubmodelElementList"
	}
	return b.String(), found
}

// containerPrefix is the path a collection payload's children are composed
// under: the event's own address of the collection when it names it (its
// last segment is the payload's idShort), so a collection nested below the
// top level keeps its full path, as a #333 create of Records.R<v> does;
// otherwise the payload's idShort alone, which is the whole path of a
// top-level collection.
func containerPrefix(msg map[string]any, idShort string) string {
	if addr, ok := idtaElementAddress(msg); ok && lastPathSegment(addr) == idShort {
		return addr
	}
	return idShort
}

// propertyValue parses a Property's value as the integer probe value. AAS JSON
// renders it as a string; a bare JSON number is accepted too, since it encodes
// the same commit. Anything that is not an integer means the run is pointed at
// the wrong element and is an error.
func propertyValue(element map[string]any) (int64, bool, error) {
	switch v := element["value"].(type) {
	case string:
		n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
		if err != nil {
			return 0, false, fmt.Errorf("ordering: element value %q is not an integer probe value: %w", v, err)
		}
		return n, true, nil
	case float64:
		if v != float64(int64(v)) {
			return 0, false, fmt.Errorf("ordering: element value %v is not an integer probe value", v)
		}
		return int64(v), true, nil
	case nil:
		return 0, false, nil
	default:
		return 0, false, fmt.Errorf("ordering: element value has unexpected type %T", v)
	}
}

// ExtractSequence maps a batch of raw broker messages, in broker order, onto
// the probe values they carry, and reports how many were skipped as not being
// about the target element.
func ExtractSequence(schema Schema, elementPath string, messages [][]byte) ([]int64, int, error) {
	probes, skipped, err := ExtractProbeSequence(schema, elementPath, messages)
	if err != nil {
		return nil, 0, err
	}
	values := make([]int64, len(probes))
	for i, p := range probes {
		values[i] = p.Value
	}
	return values, skipped, nil
}

// ExtractProbeSequence is ExtractSequence keeping each event's address beside
// its value, for the callers that compare addresses as well as order.
func ExtractProbeSequence(schema Schema, elementPath string, messages [][]byte) ([]Probe, int, error) {
	probes := make([]Probe, 0, len(messages))
	skipped := 0
	for i, raw := range messages {
		p, ok, err := ExtractProbe(schema, elementPath, raw)
		if err != nil {
			return nil, 0, fmt.Errorf("ordering: message %d of %d: %w", i, len(messages), err)
		}
		if !ok {
			skipped++
			continue
		}
		probes = append(probes, p)
	}
	return probes, skipped, nil
}
