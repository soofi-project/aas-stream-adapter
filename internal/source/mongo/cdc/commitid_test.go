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
