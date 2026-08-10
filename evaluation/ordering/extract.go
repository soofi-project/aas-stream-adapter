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
	// emitted in-band by the Kafka and MQTT repository features.
	SchemaBasyx Schema = "basyx"
	// SchemaIDTA is the adapter's IDTAEventPayload, emitted out-of-band from
	// the change stream.
	SchemaIDTA Schema = "idta"
)

// ParseSchema maps a configuration string onto a Schema, case-insensitively.
func ParseSchema(s string) (Schema, error) {
	switch Schema(strings.ToLower(strings.TrimSpace(s))) {
	case SchemaBasyx:
		return SchemaBasyx, nil
	case SchemaIDTA:
		return SchemaIDTA, nil
	default:
		return "", fmt.Errorf("ordering: unknown payload schema %q (want %q or %q)", s, SchemaBasyx, SchemaIDTA)
	}
}

// ExtractValue recovers the probe value an event carries for the element at
// elementPath. The second result is false when the event is simply not about
// that element — foreign elements, submodel-level creates, deletes without a
// body — which is a skip, not a failure. An error means the message could not
// be understood at all, which points at a misconfigured arm rather than at a
// defect and must stop the run instead of shrinking the sample.
func ExtractValue(schema Schema, elementPath string, data []byte) (int64, bool, error) {
	var msg map[string]any
	if err := json.Unmarshal(data, &msg); err != nil {
		return 0, false, fmt.Errorf("ordering: decode event: %w", err)
	}
	switch schema {
	case SchemaBasyx:
		return extractBasyx(msg, elementPath)
	case SchemaIDTA:
		return extractIDTA(msg, elementPath)
	default:
		return 0, false, fmt.Errorf("ordering: unknown payload schema %q", schema)
	}
}

// extractBasyx reads the value out of a BaSyx SME_* event. The element is
// identified by smElementPath, the value sits in smElement.value. Events
// without an smElement (SM_CREATED and friends, produced by seeding) carry no
// element value and are skipped.
func extractBasyx(msg map[string]any, elementPath string) (int64, bool, error) {
	path, _ := msg["smElementPath"].(string)
	element, _ := msg["smElement"].(map[string]any)
	if element == nil {
		return 0, false, nil
	}
	if path == "" {
		path, _ = element["idShort"].(string)
	}
	if path != elementPath {
		return 0, false, nil
	}
	return propertyValue(element)
}

// extractIDTA reads the value out of an IDTAEventPayload. The payload is
// either the changed SubmodelElement itself (the differential case) or the
// whole submodel (the adapter's fallback when it cannot diff) — both carry the
// value, so both are read rather than only the first.
func extractIDTA(msg map[string]any, elementPath string) (int64, bool, error) {
	payload, _ := msg["payload"].(map[string]any)
	if payload == nil {
		return 0, false, nil
	}
	if idShort, _ := payload["idShort"].(string); idShort == elementPath {
		if _, hasValue := payload["value"]; hasValue {
			return propertyValue(payload)
		}
	}
	elements, _ := payload["submodelElements"].([]any)
	for _, raw := range elements {
		element, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if idShort, _ := element["idShort"].(string); idShort == elementPath {
			return propertyValue(element)
		}
	}
	return 0, false, nil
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
	values := make([]int64, 0, len(messages))
	skipped := 0
	for i, raw := range messages {
		v, ok, err := ExtractValue(schema, elementPath, raw)
		if err != nil {
			return nil, 0, fmt.Errorf("ordering: message %d of %d: %w", i, len(messages), err)
		}
		if !ok {
			skipped++
			continue
		}
		values = append(values, v)
	}
	return values, skipped, nil
}
