package replica

import (
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
)

func meta(pk []string, cols ...string) *tableMeta {
	m := &tableMeta{pk: pk, cols: map[string]bool{}}
	for _, c := range append(append([]string{}, pk...), cols...) {
		m.cols[c] = true
	}
	return m
}

func change(ct cdc.ChangeType, states map[string]cdc.ColumnState, vals map[string]string) cdc.Change {
	cols := map[string][]byte{}
	for k, v := range vals {
		cols[k] = []byte(v)
	}
	return cdc.Change{Type: ct, Table: "t", Columns: cols, States: states}
}

func TestBuildInsert(t *testing.T) {
	m := meta([]string{"id"}, "a", "b")
	ch := change(cdc.Insert,
		map[string]cdc.ColumnState{"id": cdc.ColumnValue, "a": cdc.ColumnNull, "b": cdc.ColumnValue},
		map[string]string{"id": "1", "b": "x"})
	sql, params, err := buildInsert("t", m, ch)
	if err != nil {
		t.Fatal(err)
	}
	want := `INSERT INTO "t" ("a", "b", "id") VALUES ($1, $2, $3) ON CONFLICT ("id") DO NOTHING`
	if sql != want {
		t.Errorf("sql\n got %s\nwant %s", sql, want)
	}
	if params[0] != nil || string(params[1]) != "x" || string(params[2]) != "1" {
		t.Errorf("params = %q; want NULL, x, 1", params)
	}
}

func TestBuildInsertRejects(t *testing.T) {
	m := meta([]string{"id"}, "a")
	for name, ch := range map[string]cdc.Change{
		"unknown column": change(cdc.Insert,
			map[string]cdc.ColumnState{"id": cdc.ColumnValue, "new_col": cdc.ColumnValue},
			map[string]string{"id": "1", "new_col": "x"}),
		"unchanged column": change(cdc.Insert,
			map[string]cdc.ColumnState{"id": cdc.ColumnValue, "a": cdc.ColumnUnchanged},
			map[string]string{"id": "1"}),
		"key missing": change(cdc.Insert,
			map[string]cdc.ColumnState{"a": cdc.ColumnValue},
			map[string]string{"a": "x"}),
	} {
		if _, _, err := buildInsert("t", m, ch); err == nil {
			t.Errorf("%s: want an error", name)
		}
	}
}

// Without an old tuple the key comes from the new one.
func TestBuildUpdate(t *testing.T) {
	m := meta([]string{"id"}, "a", "b")
	ch := change(cdc.Update,
		map[string]cdc.ColumnState{"id": cdc.ColumnValue, "a": cdc.ColumnNull, "b": cdc.ColumnValue},
		map[string]string{"id": "1", "b": "x"})
	sql, params, err := buildUpdate("t", m, ch)
	if err != nil {
		t.Fatal(err)
	}
	want := `UPDATE "t" SET "a" = $1, "b" = $2, "id" = $3 WHERE "id" = $4`
	if sql != want {
		t.Errorf("sql\n got %s\nwant %s", sql, want)
	}
	if params[0] != nil || string(params[1]) != "x" || string(params[2]) != "1" || string(params[3]) != "1" {
		t.Errorf("params = %q; want NULL, x, 1, 1", params)
	}
}

// An unchanged TOAST column is not set, so the replica keeps its value.
func TestBuildUpdateUnchangedToast(t *testing.T) {
	m := meta([]string{"id"}, "value_text", "n")
	ch := change(cdc.Update,
		map[string]cdc.ColumnState{"id": cdc.ColumnValue, "value_text": cdc.ColumnUnchanged, "n": cdc.ColumnValue},
		map[string]string{"id": "1", "n": "2"})
	sql, _, err := buildUpdate("t", m, ch)
	if err != nil {
		t.Fatal(err)
	}
	if want := `UPDATE "t" SET "id" = $1, "n" = $2 WHERE "id" = $3`; sql != want {
		t.Errorf("sql\n got %s\nwant %s", sql, want)
	}
}

// Every non-key column unchanged: the statement still has to find the row,
// so a missing one is caught (it used to be a silent INSERT … DO NOTHING).
func TestBuildUpdateKeyOnly(t *testing.T) {
	m := meta([]string{"id"}, "value_text")
	ch := change(cdc.Update,
		map[string]cdc.ColumnState{"id": cdc.ColumnValue, "value_text": cdc.ColumnUnchanged},
		map[string]string{"id": "1"})
	sql, _, err := buildUpdate("t", m, ch)
	if err != nil {
		t.Fatal(err)
	}
	if want := `UPDATE "t" SET "id" = $1 WHERE "id" = $2`; sql != want {
		t.Errorf("sql\n got %s\nwant %s", sql, want)
	}
}

// A key change moves the row in place, with or without TOAST columns left out:
// the WHERE takes the old key, the SET the new one.
func TestBuildUpdateKeyChange(t *testing.T) {
	m := meta([]string{"id"}, "value_text", "n")
	ch := change(cdc.Update,
		map[string]cdc.ColumnState{"id": cdc.ColumnValue, "value_text": cdc.ColumnUnchanged, "n": cdc.ColumnNull},
		map[string]string{"id": "2"})
	ch.OldColumns = map[string][]byte{"id": []byte("1")}
	sql, params, err := buildUpdate("t", m, ch)
	if err != nil {
		t.Fatal(err)
	}
	want := `UPDATE "t" SET "id" = $1, "n" = $2 WHERE "id" = $3`
	if sql != want {
		t.Errorf("sql\n got %s\nwant %s", sql, want)
	}
	if string(params[0]) != "2" || params[1] != nil || string(params[2]) != "1" {
		t.Errorf("params = %q; want 2, NULL, 1", params)
	}
}

// REPLICA IDENTITY FULL sends the whole old row; only its key is used.
func TestBuildUpdateFullOldTuple(t *testing.T) {
	m := meta([]string{"id"}, "a")
	ch := change(cdc.Update,
		map[string]cdc.ColumnState{"id": cdc.ColumnValue, "a": cdc.ColumnValue},
		map[string]string{"id": "1", "a": "new"})
	ch.OldColumns = map[string][]byte{"id": []byte("1"), "a": []byte("old")}
	sql, params, err := buildUpdate("t", m, ch)
	if err != nil {
		t.Fatal(err)
	}
	if want := `UPDATE "t" SET "a" = $1, "id" = $2 WHERE "id" = $3`; sql != want || string(params[2]) != "1" {
		t.Errorf("sql=%s params=%q", sql, params)
	}
}

func TestBuildUpdateRejectsUnknownColumn(t *testing.T) {
	m := meta([]string{"id"})
	ch := change(cdc.Update,
		map[string]cdc.ColumnState{"id": cdc.ColumnValue, "new_col": cdc.ColumnValue},
		map[string]string{"id": "1", "new_col": "x"})
	if _, _, err := buildUpdate("t", m, ch); err == nil {
		t.Fatal("a column the replica lacks must be an error")
	}
}

func TestBuildDelete(t *testing.T) {
	m := meta([]string{"a", "b"}, "c")
	sql, params, err := buildDelete("t", m, map[string][]byte{"a": []byte("1"), "b": []byte("2"), "c": []byte("3")})
	if err != nil {
		t.Fatal(err)
	}
	if sql != `DELETE FROM "t" WHERE "a" = $1 AND "b" = $2` || len(params) != 2 {
		t.Errorf("sql=%s params=%q", sql, params)
	}
	if _, _, err := buildDelete("t", m, map[string][]byte{"a": []byte("1")}); err == nil {
		t.Error("an old tuple without the whole key must be an error")
	}
}
