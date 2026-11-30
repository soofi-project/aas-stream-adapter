package aasref

import (
	"testing"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"
)

func refMap(refType string, keys ...Key) map[string]any {
	m := ModelReference(keys)
	m["type"] = refType
	return m
}

// The two splits of one "/"-joined string are different references and must
// get different keys: AAS identifiers are usually URLs, so joining key values
// with "/" (the former messageBroker identity) is ambiguous.
func TestReferenceKey_URLSplitsDoNotCollide(t *testing.T) {
	a := ReferenceKey(refMap("ModelReference",
		Key{"Submodel", "https://x/sm/infra"}, Key{"SubmodelElementCollection", "Kafka"}))
	b := ReferenceKey(refMap("ModelReference",
		Key{"Submodel", "https://x/sm"}, Key{"SubmodelElementCollection", "infra/Kafka"}))
	if a == "" || b == "" {
		t.Fatalf("keys must not be empty: %q %q", a, b)
	}
	if a == b {
		t.Fatalf("both splits give the same key %q", a)
	}
}

// Pins the key format, so a regression that returns "" or drops a part fails
// even where tests compare against ReferenceKey itself.
func TestReferenceKey_Format(t *testing.T) {
	got := ReferenceKey(refMap("ModelReference",
		Key{"Submodel", "https://x/sm/infra"}, Key{"SubmodelElementCollection", "Kafka"}))
	want := `{"type":"ModelReference","keys":[["Submodel","https://x/sm/infra"],["SubmodelElementCollection","Kafka"]]}`
	if got != want {
		t.Errorf("ReferenceKey = %s, want %s", got, want)
	}
}

func TestReferenceKey_TypeAndOrderArePartOfTheKey(t *testing.T) {
	base := ReferenceKey(refMap("ModelReference",
		Key{"Submodel", "urn:sm"}, Key{"SubmodelElementCollection", "Kafka"}))
	cases := map[string]map[string]any{
		"reference type": refMap("ExternalReference",
			Key{"GlobalReference", "urn:sm"}, Key{"FragmentReference", "Kafka"}),
		"key type": refMap("ModelReference",
			Key{"Submodel", "urn:sm"}, Key{"Entity", "Kafka"}),
		"key order": refMap("ModelReference",
			Key{"SubmodelElementCollection", "Kafka"}, Key{"Submodel", "urn:sm"}),
	}
	for name, ref := range cases {
		if got := ReferenceKey(ref); got == base || got == "" {
			t.Errorf("%s: key %q, want non-empty and different from %q", name, got, base)
		}
	}
}

func TestReferenceKey_IgnoresReferredSemanticID(t *testing.T) {
	plain := refMap("ModelReference", Key{"Submodel", "urn:sm"})
	withSem := refMap("ModelReference", Key{"Submodel", "urn:sm"})
	withSem["referredSemanticId"] = refMap("ExternalReference", Key{"GlobalReference", "urn:sem"})
	if a, b := ReferenceKey(plain), ReferenceKey(withSem); a != b {
		t.Errorf("referredSemanticId changed the key: %q vs %q", a, b)
	}
}

func TestReferenceKey_Empty(t *testing.T) {
	for name, raw := range map[string]any{
		"nil":          nil,
		"empty string": "",
		"empty map":    map[string]any{},
		"no keys":      map[string]any{"type": "ModelReference", "keys": []any{}},
		"other type":   42,
	} {
		if got := ReferenceKey(raw); got != "" {
			t.Errorf("%s: ReferenceKey = %q, want empty", name, got)
		}
	}
	if got := ReferenceKeyFromSDK(nil); got != "" {
		t.Errorf("ReferenceKeyFromSDK(nil) = %q, want empty", got)
	}
}

// A bare string identifies the same broker as the ExternalReference with one
// GlobalReference key, so both backend spellings select the same sink.
func TestReferenceKey_StringIsGlobalReference(t *testing.T) {
	s := ReferenceKey("http://broker.example.com")
	ref := ReferenceKey(refMap("ExternalReference", Key{"GlobalReference", "http://broker.example.com"}))
	if s == "" || s != ref {
		t.Errorf("string key %q, reference key %q, want equal and non-empty", s, ref)
	}
}

// A map without a reference type is completed the way CanonicalReference
// does, so it matches the fully typed reference.
func TestReferenceKey_MissingTypeIsInferred(t *testing.T) {
	untyped := map[string]any{"keys": []any{map[string]any{"type": "Submodel", "value": "urn:sm"}}}
	typed := refMap("ModelReference", Key{"Submodel", "urn:sm"})
	if a, b := ReferenceKey(untyped), ReferenceKey(typed); a == "" || a != b {
		t.Errorf("untyped %q, typed %q, want equal and non-empty", a, b)
	}
}

// The live stream reads SDK references, the scanners decoded maps: both must
// give the same key.
func TestReferenceKeyFromSDK_MatchesMapPath(t *testing.T) {
	sdk := aastypes.NewReference(aastypes.ReferenceTypesModelReference, []aastypes.IKey{
		aastypes.NewKey(aastypes.KeyTypesSubmodel, "https://x/sm/infra"),
		aastypes.NewKey(aastypes.KeyTypesSubmodelElementCollection, "Kafka"),
	})
	m := refMap("ModelReference",
		Key{"Submodel", "https://x/sm/infra"}, Key{"SubmodelElementCollection", "Kafka"})
	if a, b := ReferenceKeyFromSDK(sdk), ReferenceKey(m); a == "" || a != b {
		t.Errorf("SDK key %q, map key %q, want equal and non-empty", a, b)
	}
}

func TestDescribeReferenceKey(t *testing.T) {
	key := ReferenceKey(refMap("ModelReference",
		Key{"Submodel", "https://x/sm/infra"}, Key{"SubmodelElementCollection", "Kafka"}))
	want := "ModelReference(Submodel=https://x/sm/infra, SubmodelElementCollection=Kafka)"
	if got := DescribeReferenceKey(key); got != want {
		t.Errorf("DescribeReferenceKey = %q, want %q", got, want)
	}
	if got := DescribeReferenceKey("not a key"); got != "not a key" {
		t.Errorf("DescribeReferenceKey(non-key) = %q, want it unchanged", got)
	}
}
