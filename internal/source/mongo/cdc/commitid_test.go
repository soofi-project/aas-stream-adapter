package cdc

import (
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestCommitIDFromClusterTime(t *testing.T) {
	cases := []struct {
		name string
		ts   bson.Timestamp
		want string
	}{
		{name: "zero", ts: bson.Timestamp{}, want: "0_0"},
		{name: "simple", ts: bson.Timestamp{T: 1700000000, I: 1}, want: "1700000000_1"},
		{name: "large increment", ts: bson.Timestamp{T: 1719000000, I: 987654}, want: "1719000000_987654"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := CommitIDFromClusterTime(c.ts); got != c.want {
				t.Errorf("CommitIDFromClusterTime(%v) = %q, want %q", c.ts, got, c.want)
			}
		})
	}
}

func TestCommitIDFromRaw(t *testing.T) {
	withClusterTime := mustBSONMarshal(bson.D{
		{Key: "clusterTime", Value: bson.Timestamp{T: 1700000000, I: 1}},
	})
	if got := CommitIDFromRaw(withClusterTime); got != "1700000000_1" {
		t.Errorf("CommitIDFromRaw(with clusterTime) = %q, want 1700000000_1", got)
	}

	withoutClusterTime := mustBSONMarshal(bson.D{
		{Key: "operationType", Value: "insert"},
	})
	if got := CommitIDFromRaw(withoutClusterTime); got != "" {
		t.Errorf("CommitIDFromRaw(no clusterTime) = %q, want empty", got)
	}

	if got := CommitIDFromRaw(bson.Raw{}); got != "" {
		t.Errorf("CommitIDFromRaw(empty doc) = %q, want empty", got)
	}
}

func TestCompareCommitID(t *testing.T) {
	cases := []struct {
		name string
		a, b string
		want int
	}{
		{name: "equal", a: "1700000000_10", b: "1700000000_10", want: 0},
		{name: "same second, increment order", a: "1700000000_9", b: "1700000000_10", want: -1},
		{name: "same second, increment order reversed", a: "1700000000_10", b: "1700000000_9", want: 1},
		{
			// The precise case CompareCommitID exists for: unpadded string
			// comparison would put "_10" before "_9".
			name: "not lexically sortable",
			a:    "1700000000_9", b: "1700000000_10", want: -1,
		},
		{name: "later second wins regardless of increment", a: "1700000001_1", b: "1700000000_999", want: 1},
		{name: "earlier second loses regardless of increment", a: "1700000000_999", b: "1700000001_1", want: -1},
		{name: "malformed a compares before well-formed b", a: "garbage", b: "1700000000_1", want: -1},
		{name: "well-formed a compares after malformed b", a: "1700000000_1", b: "garbage", want: 1},
		{name: "both malformed compare equal", a: "garbage", b: "also-garbage", want: 0},
		{name: "empty a compares before well-formed b", a: "", b: "1700000000_1", want: -1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := CompareCommitID(c.a, c.b)
			if sign(got) != sign(c.want) {
				t.Errorf("CompareCommitID(%q, %q) = %d, want sign %d", c.a, c.b, got, c.want)
			}
		})
	}
}

func sign(n int) int {
	switch {
	case n < 0:
		return -1
	case n > 0:
		return 1
	default:
		return 0
	}
}
