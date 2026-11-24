package replica

import (
	"errors"
	"testing"
)

func TestDecideStart(t *testing.T) {
	cases := []struct {
		name               string
		slot, state, flag  bool
		foreign, behind    bool
		pending            bool
		want               startAction
		wantReseedRequired bool
	}{
		{name: "first start", want: actionSeed},
		{name: "first start, flag set", flag: true, want: actionSeed},
		{name: "resume", slot: true, state: true, want: actionResume},
		{name: "resume ignores the flag", slot: true, state: true, flag: true, want: actionResume},
		{name: "replica lost", slot: true, wantReseedRequired: true},
		{name: "replica lost, flag", slot: true, flag: true, want: actionReseed},
		{name: "seed interrupted", slot: true, pending: true, want: actionRedoSeed},
		{name: "seed interrupted, flag", slot: true, pending: true, flag: true, want: actionRedoSeed},
		{name: "marker with a state is ignored", slot: true, state: true, pending: true, want: actionResume},
		{name: "slot lost", state: true, wantReseedRequired: true},
		{name: "slot lost, flag", state: true, flag: true, want: actionReseed},
		{name: "foreign origin", slot: true, state: true, foreign: true, wantReseedRequired: true},
		{name: "foreign origin, flag", slot: true, state: true, foreign: true, flag: true, want: actionReseed},
		{name: "replica behind slot", slot: true, state: true, behind: true, wantReseedRequired: true},
		{name: "replica behind slot, flag", slot: true, state: true, behind: true, flag: true, want: actionReseed},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := decideStart(startState{slotExists: c.slot, statePresent: c.state, reseed: c.flag, foreignOrigin: c.foreign, behindSlot: c.behind, seedPending: c.pending})
			if c.wantReseedRequired {
				if !errors.Is(err, ErrReseedRequired) {
					t.Fatalf("err = %v, want ErrReseedRequired", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != c.want {
				t.Fatalf("action = %v, want %v", got, c.want)
			}
		})
	}
}
