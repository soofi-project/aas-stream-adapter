package scanner

import "testing"

func TestDiscoveredEventElementActive(t *testing.T) {
	cases := []struct {
		direction, state string
		want             bool
	}{
		{DirectionOutput, StateOn, true},
		{"", "", true}, // missing counts as active
		{DirectionOutput, "", true},
		{"", StateOn, true},
		{DirectionInput, StateOn, false},
		{DirectionOutput, StateOff, false},
		{DirectionInput, StateOff, false},
		{"", StateOff, false},
		{DirectionInput, "", false},
	}
	for _, c := range cases {
		d := DiscoveredEventElement{Direction: c.direction, State: c.state}
		if got := d.Active(); got != c.want {
			t.Errorf("Active(direction=%q, state=%q) = %v, want %v", c.direction, c.state, got, c.want)
		}
	}
}

// Only the Part 1 literals pass. Anything else (BaSyx Java constant names
// that escaped normalisation, other casing, garbage) becomes "", which Active
// treats as active.
func TestLiterals(t *testing.T) {
	for in, want := range map[string]string{
		"input": "input", "output": "output", "INPUT": "", "Output": "", "": "", "x": "",
	} {
		if got := DirectionLiteral(in); got != want {
			t.Errorf("DirectionLiteral(%q) = %q, want %q", in, got, want)
		}
	}
	for in, want := range map[string]string{
		"on": "on", "off": "off", "OFF": "", "On": "", "": "", "x": "",
	} {
		if got := StateLiteral(in); got != want {
			t.Errorf("StateLiteral(%q) = %q, want %q", in, got, want)
		}
	}
}
