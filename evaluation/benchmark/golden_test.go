package benchmark

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"reflect"
	"strings"
	"testing"
)

// TestWriteWireGolden regenerates testdata/wire-golden.json. It is the only
// way that file should ever change, and it runs on demand rather than in the
// normal suite — regenerating on every run would let a wire-format change
// rewrite its own contract and pass silently.
//
//	cd evaluation && go test ./benchmark/ -run TestWriteWireGolden -v
func TestWriteWireGolden(t *testing.T) {
	if !*regenGolden {
		t.Skip("pass -regen-golden to rewrite " + GoldenPath + " — but only after re-syncing " +
			"encoders.go with internal/sink/kafka. Regenerating first launders a real drift into " +
			"the contract, and the reported wire-size table quotes these byte counts.")
	}
	g, err := BuildGolden()
	if err != nil {
		t.Fatalf("BuildGolden: %v", err)
	}
	if err := WriteGolden(GoldenPath, g); err != nil {
		t.Fatalf("WriteGolden: %v", err)
	}
	t.Logf("wrote %s with %d cases", GoldenPath, len(g.Cases))
}

// TestWireGoldenMatchesThisModule checks the committed record against what this
// module encodes today. It does not compare the two modules — only the root
// module can do that — but it catches the half of the drift that happens here,
// and it is what makes the committed file trustworthy as the other side's
// input.
func TestWireGoldenMatchesThisModule(t *testing.T) {
	g, err := LoadGolden(GoldenPath)
	if err != nil {
		t.Fatalf("LoadGolden: %v", err)
	}
	fresh, err := BuildGolden()
	if err != nil {
		t.Fatalf("BuildGolden: %v", err)
	}
	if len(fresh.Cases) != len(g.Cases) {
		t.Fatalf("golden records %d cases, this module now produces %d — regenerate with -regen-golden",
			len(g.Cases), len(fresh.Cases))
	}
	for i, want := range g.Cases {
		got := fresh.Cases[i]
		if got.Fixture != want.Fixture || got.Mode != want.Mode {
			t.Errorf("case %d is %s/%s, golden has %s/%s", i, got.Fixture, got.Mode, want.Fixture, want.Mode)
			continue
		}
		if got.SHA256 != want.SHA256 || got.Bytes != want.Bytes {
			t.Errorf("%s/%s: this module now encodes %d bytes (%s), golden records %d bytes (%s).\n"+
				"If the wire format changed on purpose, regenerate the golden file AND re-sync "+
				"internal/sink/kafka — the reported size table quotes these byte counts.",
				got.Fixture, got.Mode, got.Bytes, got.SHA256[:12], want.Bytes, want.SHA256[:12])
		}
	}
}

// TestWireGoldenCasesCoverEveryFixtureAndMode guards the contract's coverage:
// a subject or mode added without regenerating the golden file would otherwise
// simply not be pinned, and nothing would say so.
func TestWireGoldenCasesCoverEveryFixtureAndMode(t *testing.T) {
	g, err := LoadGolden(GoldenPath)
	if err != nil {
		t.Fatalf("LoadGolden: %v", err)
	}
	seen := map[string]bool{}
	for _, c := range g.Cases {
		seen[c.Fixture+"/"+c.Mode] = true
	}
	for _, subject := range goldenSubjects() {
		for _, mode := range Modes {
			if !seen[subject.Name+"/"+string(mode)] {
				t.Errorf("no golden case for %s/%s — regenerate with -regen-golden", subject.Name, mode)
			}
		}
	}
}

// TestGoldenPinsEveryEnvelopeField is the test that makes the guard mean what
// it says.
//
// Comparing digests only pins what actually reaches the wire, and seven of the
// envelope's fields are `omitempty`: left empty, they emit no key, so their tag
// and their position among the struct fields are invisible to the comparison.
// A field that no recorded subject populates is therefore not guarded at all —
// the two copies could rename or reorder it and every digest would still match.
// That is not hypothetical: before goldenSubjects gained full-envelope, three
// fields and the whole delete branch were unpinned, and a mutation touching all
// three passed green.
//
// So walk the struct by reflection rather than by a hand-kept list. A field
// added to the envelope later starts out failing this test, which is the point:
// the alternative is that it starts out silently unguarded.
func TestGoldenPinsEveryEnvelopeField(t *testing.T) {
	g, err := LoadGolden(GoldenPath)
	if err != nil {
		t.Fatalf("LoadGolden: %v", err)
	}

	// Union of the JSON keys present across every recorded wire form.
	present := map[string]bool{}
	for _, c := range g.Cases {
		var p Payload
		if err := json.Unmarshal(c.Payload, &p); err != nil {
			t.Fatalf("%s/%s: recorded payload does not parse: %v", c.Fixture, c.Mode, err)
		}
		wire, err := Encode(Mode(c.Mode), p)
		if err != nil {
			t.Fatalf("%s/%s: re-encode: %v", c.Fixture, c.Mode, err)
		}
		var keys map[string]json.RawMessage
		if err := json.Unmarshal(wire, &keys); err != nil {
			t.Fatalf("%s/%s: wire form is not a JSON object: %v", c.Fixture, c.Mode, err)
		}
		for k := range keys {
			present[k] = true
		}
	}

	typ := reflect.TypeOf(Payload{})
	for i := 0; i < typ.NumField(); i++ {
		name := strings.Split(typ.Field(i).Tag.Get("json"), ",")[0]
		if name == "" || name == "-" {
			continue
		}
		if !present[name] {
			t.Errorf("no golden subject populates %s (json %q), so its tag and field position are "+
				"unpinned — the adapter copy could rename or move it and every digest would still "+
				"match. Add a subject that sets it in goldenSubjects, then regenerate with -regen-golden.",
				typ.Field(i).Name, name)
		}
	}
}

// TestGoldenPayloadRoundTripsToTheSameWire pins the assumption the root-module
// guard depends on: that re-encoding the *recorded* payload reproduces the
// recorded bytes. If a JSON round trip of the payload were lossy — a number
// type changing, say — the other module would compare against something this
// module never encoded, and the guard would report a drift that is really a
// recording artifact.
func TestGoldenPayloadRoundTripsToTheSameWire(t *testing.T) {
	g, err := LoadGolden(GoldenPath)
	if err != nil {
		t.Fatalf("LoadGolden: %v", err)
	}
	for _, c := range g.Cases {
		var p Payload
		if err := json.Unmarshal(c.Payload, &p); err != nil {
			t.Errorf("%s/%s: recorded payload does not parse: %v", c.Fixture, c.Mode, err)
			continue
		}
		wire, err := Encode(Mode(c.Mode), p)
		if err != nil {
			t.Errorf("%s/%s: re-encode: %v", c.Fixture, c.Mode, err)
			continue
		}
		sum := sha256.Sum256(wire)
		if hex.EncodeToString(sum[:]) != c.SHA256 {
			t.Errorf("%s/%s: re-encoding the recorded payload yields %d bytes, golden records %d — "+
				"the recorded payload is not a faithful encoder input",
				c.Fixture, c.Mode, len(wire), c.Bytes)
		}
	}
}

// regenGolden gates TestWriteWireGolden. A flag rather than an env var so the
// intent is visible in the command line that rewrote the contract.
var regenGolden = flag.Bool("regen-golden", false, "rewrite "+GoldenPath+" from the current encoders")
