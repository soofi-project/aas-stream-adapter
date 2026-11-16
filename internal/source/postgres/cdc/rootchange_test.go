package cdc

import (
	"reflect"
	"testing"
)

func rc(typ ChangeType, table, id string) Change {
	return Change{Type: typ, Table: table, Columns: map[string][]byte{"biz": []byte(id)}}
}

func bizOf(c Change) string { return string(c.Columns["biz"]) }

func TestClassifyRootChanges(t *testing.T) {
	type res struct {
		id string
		o  RootOutcome
	}
	tests := []struct {
		name    string
		changes []Change
		want    []res
	}{
		{"insert only", []Change{rc(Insert, "t", "a")}, []res{{"a", RootCreated}}},
		{"update only", []Change{rc(Update, "t", "a")}, []res{{"a", RootUpdated}}},
		{"delete only", []Change{rc(Delete, "t", "a")}, []res{{"a", RootDeleted}}},
		{"delete then insert is a PUT", []Change{rc(Delete, "t", "a"), rc(Insert, "t", "a")}, []res{{"a", RootUpdated}}},
		{"insert then delete cancels out", []Change{rc(Insert, "t", "a"), rc(Delete, "t", "a")}, nil},
		{"insert delete insert", []Change{rc(Insert, "t", "a"), rc(Delete, "t", "a"), rc(Insert, "t", "a")}, []res{{"a", RootCreated}}},
		{"delete insert delete", []Change{rc(Delete, "t", "a"), rc(Insert, "t", "a"), rc(Delete, "t", "a")}, []res{{"a", RootDeleted}}},
		{"update then delete", []Change{rc(Update, "t", "a"), rc(Delete, "t", "a")}, []res{{"a", RootDeleted}}},
		{"insert then update stays created", []Change{rc(Insert, "t", "a"), rc(Update, "t", "a")}, []res{{"a", RootCreated}}},
		{"other tables are ignored", []Change{rc(Delete, "x", "a"), rc(Insert, "t", "a")}, []res{{"a", RootCreated}}},
		{
			"two entities keep first-seen order",
			[]Change{rc(Delete, "t", "b"), rc(Insert, "t", "a"), rc(Insert, "t", "b")},
			[]res{{"b", RootUpdated}, {"a", RootCreated}},
		},
		{
			"unresolvable ids are never merged",
			[]Change{rc(Delete, "t", ""), rc(Insert, "t", "")},
			[]res{{"", RootDeleted}, {"", RootCreated}},
		},
		{"no changes", nil, nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var got []res
			for _, r := range ClassifyRootChanges(tc.changes, "t", bizOf) {
				got = append(got, res{r.ID, r.Outcome})
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestClassifyRootChangesKeepsLastChange(t *testing.T) {
	del := rc(Delete, "t", "a")
	ins := rc(Insert, "t", "a")
	ins.Columns["id"] = []byte("new")
	got := ClassifyRootChanges([]Change{del, ins}, "t", bizOf)
	if len(got) != 1 || string(got[0].Last.Columns["id"]) != "new" {
		t.Fatalf("Last should be the insert, got %+v", got)
	}
}
