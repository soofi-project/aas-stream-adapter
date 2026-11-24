package submodel

import "testing"

// BaSyx Go stores absent optional attributes as JSON null, {} or [] as well as
// NULL; its REST API omits them, and so must the events.
func TestJSONBValueDropsEmptyPayloads(t *testing.T) {
	s := func(v string) *string { return &v }
	for _, c := range []struct {
		name    string
		payload *string
		want    bool
	}{
		{"NULL", nil, false},
		{"empty string", s(""), false},
		{"JSON null", s("null"), false},
		{"empty object", s("{}"), false},
		{"empty array", s("[]"), false},
		{"invalid JSON", s("{"), false},
		{"reference", s(`{"type":"ExternalReference","keys":[{"type":"GlobalReference","value":"x"}]}`), true},
		{"list", s(`[{"language":"en","text":"x"}]`), true},
		{"scalar", s(`"x"`), true},
	} {
		t.Run(c.name, func(t *testing.T) {
			m := map[string]any{}
			setJSONBIfSet(m, "k", c.payload)
			if _, got := m["k"]; got != c.want {
				t.Errorf("key set = %v, want %v", got, c.want)
			}
		})
	}
}
