//go:build integration

package matrix

import (
	"testing"

	"github.com/segmentio/kafka-go"
)

// countSubmodelKeys is what makes the S7 (NoOpWrite) assertion able to fail:
// the no-op must not produce ANY event about the mutated submodel, and the
// events it could wrongly produce are keyed two different ways — the bare
// submodel id (whole-entity SmUpdated) or an element key (SmeUpdated). An
// exact-match count on the bare id only catches the first. These cases pin
// both, plus the sibling-submodel exclusion the "/" boundary buys us; they
// need no containers, only the integration build tag the helper lives behind.
func TestCountSubmodelKeys(t *testing.T) {
	const smID = "https://example.com/sm/matrix-mongo-S7-123"

	msgs := func(keys ...string) []kafka.Message {
		out := make([]kafka.Message, 0, len(keys))
		for _, k := range keys {
			out = append(out, kafka.Message{Key: []byte(k)})
		}
		return out
	}

	tests := []struct {
		name string
		keys []string
		want int
	}{
		{
			name: "bare submodel id counts (whole-entity SmUpdated)",
			keys: []string{smID},
			want: 1,
		},
		{
			name: "element key counts — the case an exact match would miss",
			keys: []string{smID + "/Prop1"},
			want: 1,
		},
		{
			name: "seed create plus a leaked element event",
			keys: []string{smID, smID + "/Prop1"},
			want: 2,
		},
		{
			name: "barrier submodel is excluded despite sharing the id prefix",
			keys: []string{smID, smID + "-barrier-456", smID + "-barrier-456/Prop1"},
			want: 1,
		},
		{
			name: "unrelated submodels are excluded",
			keys: []string{"https://example.com/sm/matrix-warmup-789", smID + "x"},
			want: 0,
		},
		{
			name: "no messages",
			keys: nil,
			want: 0,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := countSubmodelKeys(msgs(tc.keys...), smID); got != tc.want {
				t.Errorf("countSubmodelKeys(%v) = %d, want %d", tc.keys, got, tc.want)
			}
		})
	}
}
