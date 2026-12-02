// Wire-format encoders for the payload-encoding benchmark.
//
// These are a self-contained re-implementation of the four encoders in
// internal/sink/wire (json, json+string, json+base64, json+blob) plus the
// IDTAEventPayload shape from internal/event. The evaluation module is
// black-box-only (never imports internal/*), so the encoders are duplicated
// here against an equivalent local type. The wire bytes produced are byte-for-byte
// identical to what the real adapter publishes, which is what makes the size
// and throughput numbers paper-relevant.
//
// Keep this file in sync with internal/sink/wire/wire.go and
// internal/event/idta_payload.go if the wire format ever changes. That is no
// longer only a request: testdata/wire-golden.json records the bytes produced
// here, and internal/sink/kafka/wire_golden_test.go re-encodes the same inputs
// through the real encoders and compares digests. Editing one copy and not the
// other fails a test. See golden_record_test.go for how the two modules meet
// without an import.

package benchmark

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"time"
)

// Mode selects the payload wire encoding, mirroring the adapter's
// PAYLOAD_ENCODING env var values.
type Mode string

const (
	// ModeJSON serialises the IDTA payload as JSON with Payload embedded as a
	// native JSON object. The adapter's default.
	ModeJSON Mode = "json"
	// ModeJSONString serialises Payload as a JSON-escaped string holding the
	// marshalled JSON text (double-encoded, no base64). This satisfies Part 1's
	// OpenAPI-declared `payload: type: string` for EventPayload, but not the
	// metamodel-level BlobType primitive, which specifically mandates base64.
	ModeJSONString Mode = "json+string"
	// ModeJSONBase64 serialises Payload as a bare base64 string of the
	// marshalled JSON bytes, with no object wrapper. This is the literal
	// wire form Part 1's metamodel specifies: EventPayload.payload is typed
	// BlobType, and BlobType (a byte array) is always base64 in JSON.
	ModeJSONBase64 Mode = "json+base64"
	// ModeJSONBlob serialises the outer envelope as JSON but wraps Payload as
	// a Blob object (contentType=application/json, base64-encoded JSON bytes
	// as value), following the IDTA Discussion Paper (05/2025) Blob mapping
	// rule. Note this models the `Blob` SubmodelElement *class* shape, which
	// is not what EventPayload.payload is actually typed as (BlobType, the
	// primitive) — kept for comparison since it is the reading an
	// implementer following the Discussion Paper's prose is likely to reach.
	ModeJSONBlob Mode = "json+blob"
)

// Modes is the comparison set iterated by the benchmarks, in order of
// increasing wire overhead relative to ModeJSON.
var Modes = []Mode{ModeJSON, ModeJSONString, ModeJSONBase64, ModeJSONBlob}

// Payload is the IDTA wire-format payload, shape-equivalent to
// internal/event.IDTAEventPayload. Field tags match the adapter so the wire
// bytes match exactly.
type Payload struct {
	Source               map[string]any `json:"source,omitempty"`
	SourceSemanticID     map[string]any `json:"sourceSemanticId,omitempty"`
	ChangeType           string         `json:"changeType,omitempty"`
	ObservableReference  map[string]any `json:"observableReference"`
	ObservableSemanticID map[string]any `json:"observableSemanticId,omitempty"`
	Topic                string         `json:"topic,omitempty"`
	SubjectID            map[string]any `json:"subjectId,omitempty"`
	CommitID             string         `json:"commitId,omitempty"`
	Timestamp            time.Time      `json:"timestamp"`
	// Payload is the JSON-able representation of the affected AAS object.
	// Kept untyped (rather than pre-marshaled []byte) so the json encoder
	// embeds it natively in a single pass in ModeJSON; the json+blob encoder
	// marshals and base64-encodes it separately. Nil for deletes.
	Payload any `json:"payload,omitempty"`
}

// stringEnvelope is the json+string and json+base64 wire form: identical to
// Payload but with the Payload field replaced by a plain string (JSON text
// for ModeJSONString, base64 for ModeJSONBase64). Kept local so Payload stays
// transport-neutral.
type stringEnvelope struct {
	Source               map[string]any `json:"source,omitempty"`
	SourceSemanticID     map[string]any `json:"sourceSemanticId,omitempty"`
	ChangeType           string         `json:"changeType,omitempty"`
	ObservableReference  map[string]any `json:"observableReference"`
	ObservableSemanticID map[string]any `json:"observableSemanticId,omitempty"`
	Topic                string         `json:"topic,omitempty"`
	SubjectID            map[string]any `json:"subjectId,omitempty"`
	CommitID             string         `json:"commitId,omitempty"`
	Timestamp            time.Time      `json:"timestamp"`
	Payload              *string        `json:"payload,omitempty"`
}

// blobEnvelope is the json+blob wire form: identical to Payload but with the
// Payload field replaced by a Blob (contentType + base64 value). Kept local
// so Payload stays transport-neutral — mirrors the adapter exactly.
type blobEnvelope struct {
	Source               map[string]any `json:"source,omitempty"`
	SourceSemanticID     map[string]any `json:"sourceSemanticId,omitempty"`
	ChangeType           string         `json:"changeType,omitempty"`
	ObservableReference  map[string]any `json:"observableReference"`
	ObservableSemanticID map[string]any `json:"observableSemanticId,omitempty"`
	Topic                string         `json:"topic,omitempty"`
	SubjectID            map[string]any `json:"subjectId,omitempty"`
	CommitID             string         `json:"commitId,omitempty"`
	Timestamp            time.Time      `json:"timestamp"`
	Payload              *blobField     `json:"payload,omitempty"`
}

type blobField struct {
	ContentType string `json:"contentType"`
	Value       string `json:"value"`
}

// Encode serialises p to the message value bytes per mode.
func Encode(mode Mode, p Payload) ([]byte, error) {
	switch mode {
	case ModeJSON:
		return json.Marshal(p)
	case ModeJSONString, ModeJSONBase64:
		env := stringEnvelope{
			Source:               p.Source,
			SourceSemanticID:     p.SourceSemanticID,
			ChangeType:           p.ChangeType,
			ObservableReference:  p.ObservableReference,
			ObservableSemanticID: p.ObservableSemanticID,
			Topic:                p.Topic,
			SubjectID:            p.SubjectID,
			CommitID:             p.CommitID,
			Timestamp:            p.Timestamp,
		}
		if p.Payload != nil {
			inner, err := json.Marshal(p.Payload)
			if err != nil {
				return nil, fmt.Errorf("benchmark: marshal payload for %s: %w", mode, err)
			}
			var s string
			if mode == ModeJSONBase64 {
				s = base64.StdEncoding.EncodeToString(inner)
			} else {
				s = string(inner)
			}
			env.Payload = &s
		}
		return json.Marshal(env)
	case ModeJSONBlob:
		env := blobEnvelope{
			Source:               p.Source,
			SourceSemanticID:     p.SourceSemanticID,
			ChangeType:           p.ChangeType,
			ObservableReference:  p.ObservableReference,
			ObservableSemanticID: p.ObservableSemanticID,
			Topic:                p.Topic,
			SubjectID:            p.SubjectID,
			CommitID:             p.CommitID,
			Timestamp:            p.Timestamp,
		}
		if p.Payload != nil {
			inner, err := json.Marshal(p.Payload)
			if err != nil {
				return nil, fmt.Errorf("benchmark: marshal payload for blob: %w", err)
			}
			env.Payload = &blobField{
				ContentType: "application/json",
				Value:       base64.StdEncoding.EncodeToString(inner),
			}
		}
		return json.Marshal(env)
	default:
		return nil, fmt.Errorf("benchmark: unknown encoding mode %q", mode)
	}
}

// Decoded is the parsed result of a message value. For ModeJSON the Payload
// is populated by the outer json.Unmarshal in one pass. For ModeJSONBlob the
// consumer must additionally base64-decode and json-parse the Blob value —
// Decode performs those steps so the benchmark measures the realistic
// end-to-end consumer decode cost, not just the outer parse.
type Decoded struct {
	ChangeType          string
	ObservableReference map[string]any
	Payload             map[string]any
}

// Decode parses message value bytes per mode back to a usable Decoded value.
// For ModeJSONBlob this includes the base64 decode and inner JSON parse that
// a real consumer must perform.
func Decode(mode Mode, wire []byte) (Decoded, error) {
	switch mode {
	case ModeJSON:
		var env Payload
		if err := json.Unmarshal(wire, &env); err != nil {
			return Decoded{}, fmt.Errorf("benchmark: decode json: %w", err)
		}
		return Decoded{
			ChangeType:          env.ChangeType,
			ObservableReference: env.ObservableReference,
			Payload:             asMap(env.Payload),
		}, nil
	case ModeJSONString, ModeJSONBase64:
		var env stringEnvelope
		if err := json.Unmarshal(wire, &env); err != nil {
			return Decoded{}, fmt.Errorf("benchmark: decode %s envelope: %w", mode, err)
		}
		out := Decoded{
			ChangeType:          env.ChangeType,
			ObservableReference: env.ObservableReference,
		}
		if env.Payload != nil {
			raw := []byte(*env.Payload)
			if mode == ModeJSONBase64 {
				decoded, err := base64.StdEncoding.DecodeString(*env.Payload)
				if err != nil {
					return Decoded{}, fmt.Errorf("benchmark: decode %s base64: %w", mode, err)
				}
				raw = decoded
			}
			var inner map[string]any
			if err := json.Unmarshal(raw, &inner); err != nil {
				return Decoded{}, fmt.Errorf("benchmark: decode %s inner json: %w", mode, err)
			}
			out.Payload = inner
		}
		return out, nil
	case ModeJSONBlob:
		var env blobEnvelope
		if err := json.Unmarshal(wire, &env); err != nil {
			return Decoded{}, fmt.Errorf("benchmark: decode json+blob envelope: %w", err)
		}
		out := Decoded{
			ChangeType:          env.ChangeType,
			ObservableReference: env.ObservableReference,
		}
		if env.Payload != nil {
			raw, err := base64.StdEncoding.DecodeString(env.Payload.Value)
			if err != nil {
				return Decoded{}, fmt.Errorf("benchmark: decode blob base64: %w", err)
			}
			var inner map[string]any
			if err := json.Unmarshal(raw, &inner); err != nil {
				return Decoded{}, fmt.Errorf("benchmark: decode blob inner json: %w", err)
			}
			out.Payload = inner
		}
		return out, nil
	default:
		return Decoded{}, fmt.Errorf("benchmark: unknown encoding mode %q", mode)
	}
}

// asMap normalises the post-JSON shape of Payload (map[string]any for an AAS
// object) without panicking on nil or non-map shapes.
func asMap(v any) map[string]any {
	if v == nil {
		return nil
	}
	if m, ok := v.(map[string]any); ok {
		return m
	}
	return nil
}
