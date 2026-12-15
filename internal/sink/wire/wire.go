// Package wire holds the IDTA payload wire-encoding logic shared by every
// broker/transport sink (Kafka, NATS, MQTT, HTTP). Each sink package needs
// the identical set of encoders — one canonical implementation here keeps
// them from drifting out of sync with each other and with
// event.IDTAEventPayload's field list, which every sink-local copy used to
// have to be updated in lockstep by hand.
package wire

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"time"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// Encoding selects the wire encoding of the published IDTA payload.
type Encoding string

const (
	// EncodingJSON serialises the IDTA payload as JSON. Default.
	// The Payload field is embedded as a native JSON object.
	EncodingJSON Encoding = "json"
	// EncodingJSONString serialises the Payload field as a JSON-escaped
	// string holding the marshalled JSON text (double-encoded, no base64).
	// Satisfies Part 1's OpenAPI-declared `payload: type: string`, but not
	// the metamodel-level BlobType primitive, which specifically mandates
	// base64.
	EncodingJSONString Encoding = "json+string"
	// EncodingJSONBase64 serialises the Payload field as a bare base64
	// string of the marshalled JSON bytes, with no object wrapper — the
	// literal wire form Part 1's metamodel specifies for EventPayload.payload
	// (typed BlobType, always base64 in JSON).
	EncodingJSONBase64 Encoding = "json+base64"
	// EncodingJSONBlob serialises the outer envelope as JSON but wraps the
	// Payload field as a Blob object (contentType=application/json,
	// base64-encoded JSON bytes as value), following the Blob mapping rule
	// of the IDTA Discussion Paper (05/2025). Note this models the `Blob`
	// SubmodelElement *class* shape, which is not what EventPayload.payload
	// is actually typed as (BlobType, the primitive) — kept as the reading
	// an implementer following the Discussion Paper's prose is likely to
	// reach.
	EncodingJSONBlob Encoding = "json+blob"
)

// Encoder serialises an IDTA payload to the wire bytes for one Encoding.
type Encoder func(event.IDTAEventPayload) ([]byte, error)

// EncoderFor selects the payload encoder for enc. "" selects EncodingJSON.
func EncoderFor(enc Encoding) (Encoder, error) {
	switch enc {
	case EncodingJSON, "":
		return JSONEncoder, nil
	case EncodingJSONString:
		return JSONStringEncoder, nil
	case EncodingJSONBase64:
		return JSONBase64Encoder, nil
	case EncodingJSONBlob:
		return JSONBlobEncoder, nil
	default:
		return nil, fmt.Errorf("wire: unknown encoding %q", enc)
	}
}

// JSONEncoder serialises the IDTA payload as JSON with the Payload field
// embedded as a native JSON object.
func JSONEncoder(p event.IDTAEventPayload) ([]byte, error) {
	return json.Marshal(p)
}

// stringEnvelope is the json+string and json+base64 wire format: identical to
// IDTAEventPayload but with the Payload field replaced by a plain string
// (JSON text for JSONStringEncoder, base64 for JSONBase64Encoder). Kept local
// so IDTAEventPayload stays transport-neutral.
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

func stringEnvelopeFrom(p event.IDTAEventPayload) stringEnvelope {
	return stringEnvelope{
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
}

// JSONStringEncoder serialises the outer envelope as JSON but wraps the
// Payload field as a JSON-escaped string (double-encoded JSON text, no
// base64). Satisfies EventPayload.payload's OpenAPI `type: string`, but not
// Part 1's BlobType primitive.
func JSONStringEncoder(p event.IDTAEventPayload) ([]byte, error) {
	env := stringEnvelopeFrom(p)
	if p.Payload != nil {
		inner, err := json.Marshal(p.Payload)
		if err != nil {
			return nil, fmt.Errorf("marshal payload for json+string: %w", err)
		}
		s := string(inner)
		env.Payload = &s
	}
	return json.Marshal(env)
}

// JSONBase64Encoder serialises the outer envelope as JSON but wraps the
// Payload field as a bare base64 string of the marshalled JSON bytes, with no
// object wrapper — the literal wire form Part 1's metamodel specifies for
// EventPayload.payload (BlobType).
func JSONBase64Encoder(p event.IDTAEventPayload) ([]byte, error) {
	env := stringEnvelopeFrom(p)
	if p.Payload != nil {
		inner, err := json.Marshal(p.Payload)
		if err != nil {
			return nil, fmt.Errorf("marshal payload for json+base64: %w", err)
		}
		s := base64.StdEncoding.EncodeToString(inner)
		env.Payload = &s
	}
	return json.Marshal(env)
}

// blobEnvelope is the json+blob wire format: identical to IDTAEventPayload but
// with the Payload field replaced by a Blob (contentType + base64 value).
// Kept local to the encoder so IDTAEventPayload stays transport-neutral.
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

// DecodeNativeJSON unmarshals JSON-encoded IDTAEventPayload bytes, accepting
// only the native EncodingJSON wire shape (Payload embedded as a JSON
// object, or absent/null for deletes).
//
// The other three encodings (json+string, json+base64, json+blob) all wrap
// Payload under the same "payload" JSON key, so json.Unmarshal into
// IDTAEventPayload never errors on them — Payload just ends up holding a
// plain string or a {contentType,value} wrapper map instead of the real
// element data. DecodeNativeJSON detects those shapes and fails loudly
// instead of silently handing corrupted data to the caller; a consumer that
// needs to accept a non-native encoding must decode it itself.
func DecodeNativeJSON(data []byte) (event.IDTAEventPayload, error) {
	var payload event.IDTAEventPayload
	if err := json.Unmarshal(data, &payload); err != nil {
		return payload, fmt.Errorf("decode idta payload: %w", err)
	}
	switch v := payload.Payload.(type) {
	case string:
		return payload, fmt.Errorf("decode idta payload: payload field is a JSON string, not an object — only the native json encoding is supported here (not json+string/json+base64)")
	case map[string]any:
		if len(v) == 2 {
			_, hasContentType := v["contentType"]
			_, hasValue := v["value"]
			if hasContentType && hasValue {
				return payload, fmt.Errorf("decode idta payload: payload field looks like a json+blob wrapper ({contentType,value}) — only the native json encoding is supported here")
			}
		}
	}
	return payload, nil
}

// JSONBlobEncoder serialises the outer envelope as JSON but wraps the Payload
// field as a Blob: contentType=application/json, value=base64(JSON(payload)).
func JSONBlobEncoder(p event.IDTAEventPayload) ([]byte, error) {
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
		payloadBytes, err := json.Marshal(p.Payload)
		if err != nil {
			return nil, fmt.Errorf("marshal payload for blob: %w", err)
		}
		env.Payload = &blobField{
			ContentType: "application/json",
			Value:       base64.StdEncoding.EncodeToString(payloadBytes),
		}
	}
	return json.Marshal(env)
}
