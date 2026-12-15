// The wire-format contract between this module and the real adapter.
//
// encoders.go is a hand-maintained copy of jsonEncoder/jsonBlobEncoder from
// internal/sink/kafka plus the IDTAEventPayload shape from internal/event. The
// duplication is deliberate — the evaluation module is black-box-only and must
// not import internal/* — but its whole point is the claim that the bytes come
// out identical to what the adapter publishes. The reported wire-size table
// rests on that claim, and a reordered struct field is enough to break it,
// since field order determines JSON key order.
//
// So the claim is written down as data: testdata/wire-golden.json records, per
// subject and mode, the exact bytes this module produces. The root module has a
// test that encodes the same payloads through the real encoders and checks them
// against this file, which is where the two copies are actually compared. This
// file only produces and reads the record; it cannot verify anything on its
// own, because it cannot see the adapter's encoders.
//
// A digest pins only what reaches the wire, which is why the subjects are not
// just the measurement fixtures — see goldenSubjects.
//
// It all lives in the test build rather than in the package proper: nothing
// outside the golden tests uses any of it, and the root module reaches the data
// by file path rather than by import, so nothing ever will.

package benchmark

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

// GoldenPath is the golden file's location relative to this package directory.
const GoldenPath = "testdata/wire-golden.json"

// GoldenCase is one (fixture, mode) wire-format record.
//
// Payload is the encoder input, stored as JSON so a consumer in another module
// can unmarshal it into its own payload type without sharing a Go type with
// this one. SHA256 and Bytes pin the output: the digest is the actual
// assertion, the length is there so a mismatch reports something more useful
// than "digests differ".
type GoldenCase struct {
	Fixture string          `json:"fixture"`
	Mode    string          `json:"mode"`
	Payload json.RawMessage `json:"payload"`
	Bytes   int             `json:"bytes"`
	SHA256  string          `json:"sha256"`
}

// Golden is the whole record.
type Golden struct {
	Note  string       `json:"note"`
	Cases []GoldenCase `json:"cases"`
}

// GoldenSubject is one named encoder input to be pinned. Most come from the
// measurement fixtures, but not all: see goldenSubjects.
type GoldenSubject struct {
	Name    string
	Payload Payload
}

// goldenSubjects is what the record covers. The three measurement fixtures are
// not enough on their own, and the reason is worth stating because it is easy
// to re-introduce.
//
// Eight of the envelope's ten fields are `omitempty`, and the fixtures leave
// three of them — Source, SourceSemanticID, SubjectID — empty. An empty
// omitempty field emits no key at all, so neither its JSON tag nor its position
// among the struct fields reaches the wire. Renaming or moving any of those
// three in one copy and not the other produces byte-identical output for every
// fixture case, and a record built only from fixtures would pass while the
// copies had genuinely diverged. The same holds for the delete path: no fixture
// has a nil Payload, so the `if p.Payload != nil` branch of the blob encoder is
// never taken.
//
// full-envelope and delete-no-payload exist to close exactly those two holes.
// They are deliberately *not* in AllFixtures: that slice drives the published
// measurements, and adding entries to it would silently change the reported
// wire-size table. TestGoldenPinsEveryEnvelopeField enforces the coverage this
// function is supposed to provide, so a field added later cannot slip through
// on the same trick.
func goldenSubjects() []GoldenSubject {
	subjects := make([]GoldenSubject, 0, len(AllFixtures())+2)
	for _, fix := range AllFixtures() {
		subjects = append(subjects, GoldenSubject{Name: fix.Name, Payload: fix.Envelope()})
	}

	full := AllFixtures()[0].Envelope()
	full.Source = map[string]any{
		"type": "ModelReference",
		"keys": []any{
			map[string]any{"type": "Submodel", "value": benchSubmodelID},
			map[string]any{"type": "BasicEventElement", "value": "OnChange"},
		},
	}
	full.SourceSemanticID = map[string]any{
		"type": "ExternalReference",
		"keys": []any{
			map[string]any{"type": "GlobalReference", "value": "https://example.com/events/bench"},
		},
	}
	full.ObservableSemanticID = map[string]any{
		"type": "ExternalReference",
		"keys": []any{
			map[string]any{"type": "GlobalReference", "value": "https://admin-shell.io/idta/nameplate/3/0/Nameplate"},
		},
	}
	// Part 1 types subjectId as a Reference; the adapter never sets it, but
	// the shape is pinned so a received payload carrying one decodes.
	full.SubjectID = map[string]any{
		"type": "ExternalReference",
		"keys": []any{
			map[string]any{"type": "GlobalReference", "value": "urn:subject:bench:1"},
		},
	}
	subjects = append(subjects, GoldenSubject{Name: "full-envelope", Payload: full})

	del := full
	del.Payload = nil
	subjects = append(subjects, GoldenSubject{Name: "delete-no-payload", Payload: del})

	return subjects
}

// BuildGolden encodes every subject in every mode and records the result.
func BuildGolden() (Golden, error) {
	g := Golden{
		Note: "Wire bytes produced by evaluation/benchmark/encoders.go. " +
			"internal/sink/kafka's TestWireFormatMatchesEvaluationCopy checks the real " +
			"adapter encoders against this file. Regenerate with: " +
			"cd evaluation && go test ./benchmark/ -run TestWriteWireGolden -regen-golden",
	}
	for _, subject := range goldenSubjects() {
		p := subject.Payload
		// The payload is recorded in its marshalled form so that what the other
		// module reads back is exactly what was encoded here — recording the Go
		// value and re-deriving it there would compare two constructions rather
		// than one.
		payloadJSON, err := json.Marshal(p)
		if err != nil {
			return Golden{}, fmt.Errorf("benchmark: marshal golden payload %s: %w", subject.Name, err)
		}
		for _, mode := range Modes {
			wire, err := Encode(mode, p)
			if err != nil {
				return Golden{}, fmt.Errorf("benchmark: encode golden %s/%s: %w", subject.Name, mode, err)
			}
			sum := sha256.Sum256(wire)
			g.Cases = append(g.Cases, GoldenCase{
				Fixture: subject.Name,
				Mode:    string(mode),
				Payload: payloadJSON,
				Bytes:   len(wire),
				SHA256:  hex.EncodeToString(sum[:]),
			})
		}
	}
	return g, nil
}

// WriteGolden writes g to path, creating the directory if needed.
func WriteGolden(path string, g Golden) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("benchmark: create golden dir: %w", err)
	}
	data, err := json.MarshalIndent(g, "", "  ")
	if err != nil {
		return fmt.Errorf("benchmark: marshal golden: %w", err)
	}
	return os.WriteFile(path, append(data, '\n'), 0o644)
}

// LoadGolden reads a golden file. A missing or unreadable file is an error, not
// an empty record: every caller of this treats the record as a contract, and a
// contract that silently evaporates when its file goes missing is worse than no
// contract at all.
func LoadGolden(path string) (Golden, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Golden{}, fmt.Errorf("benchmark: read golden %s: %w", path, err)
	}
	var g Golden
	if err := json.Unmarshal(data, &g); err != nil {
		return Golden{}, fmt.Errorf("benchmark: parse golden %s: %w", path, err)
	}
	if len(g.Cases) == 0 {
		return Golden{}, fmt.Errorf("benchmark: golden %s records no cases", path)
	}
	// Validate the shape here rather than at the comparison sites. A case with a
	// blank or truncated digest is a hand-edited file, and the failure that
	// deserves to be reported is that — not a slice-bounds panic in the middle
	// of a carefully worded mismatch message.
	for i, c := range g.Cases {
		switch {
		case c.Fixture == "" || c.Mode == "":
			return Golden{}, fmt.Errorf("benchmark: golden %s case %d has no fixture or mode", path, i)
		case len(c.SHA256) != sha256HexLen:
			return Golden{}, fmt.Errorf("benchmark: golden %s case %s/%s records a %d-character digest, want %d — the file has been hand-edited",
				path, c.Fixture, c.Mode, len(c.SHA256), sha256HexLen)
		}
	}
	return g, nil
}

// sha256HexLen is the length of a hex-encoded SHA-256 digest.
const sha256HexLen = 2 * sha256.Size
