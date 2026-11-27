package scanner

import (
	"testing"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"
)

// rowToDiscovered decodes BaSyx Go's integer direction and state columns to
// the Part 1 literals, using the SDK's ordinals. NULL and undefined values
// yield "", which counts as active.
func TestRowToDiscovered_DirectionAndState(t *testing.T) {
	intPtr := func(i int) *int { return &i }
	cases := []struct {
		name               string
		direction, state   *int
		wantDir, wantState string
		wantActive         bool
	}{
		{"output on", intPtr(int(aastypes.DirectionOutput)), intPtr(int(aastypes.StateOfEventOn)), "output", "on", true},
		{"input on", intPtr(int(aastypes.DirectionInput)), intPtr(int(aastypes.StateOfEventOn)), "input", "on", false},
		{"output off", intPtr(int(aastypes.DirectionOutput)), intPtr(int(aastypes.StateOfEventOff)), "output", "off", false},
		{"null columns", nil, nil, "", "", true},
		{"undefined values", intPtr(99), intPtr(-1), "", "", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			d := rowToDiscovered(scanRow{SubmodelID: "urn:sm:1", Direction: c.direction, State: c.state})
			if d.Direction != c.wantDir || d.State != c.wantState || d.Active() != c.wantActive {
				t.Errorf("got %q/%q active=%v, want %q/%q active=%v",
					d.Direction, d.State, d.Active(), c.wantDir, c.wantState, c.wantActive)
			}
		})
	}
}
