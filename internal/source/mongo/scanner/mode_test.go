package scanner

import "testing"

// elementToDiscovered takes direction and state from the normalised document
// (cdc.DecodeDocument maps BaSyx Java's "INPUT"/"OFF" to the Part 1
// literals). Absent or non-literal values yield "", which counts as active.
func TestElementToDiscovered_DirectionAndState(t *testing.T) {
	cases := []struct {
		name               string
		elem               map[string]any
		wantDir, wantState string
		wantActive         bool
	}{
		{"output on", map[string]any{"direction": "output", "state": "on"}, "output", "on", true},
		{"input", map[string]any{"direction": "input", "state": "on"}, "input", "on", false},
		{"off", map[string]any{"direction": "output", "state": "off"}, "output", "off", false},
		{"absent", map[string]any{}, "", "", true},
		{"not normalised", map[string]any{"direction": "INPUT", "state": "OFF"}, "", "", true},
		{"wrong type", map[string]any{"direction": 1, "state": true}, "", "", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			d := elementToDiscovered("urn:sm:1", c.elem, nil)
			if d.Direction != c.wantDir || d.State != c.wantState || d.Active() != c.wantActive {
				t.Errorf("got %q/%q active=%v, want %q/%q active=%v",
					d.Direction, d.State, d.Active(), c.wantDir, c.wantState, c.wantActive)
			}
		})
	}
}
