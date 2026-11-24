package replica

import (
	"strings"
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

func TestBuildUpsert(t *testing.T) {
	m := meta([]string{"id"}, "a", "b")
	ch := change(cdc.Update,
		map[string]cdc.ColumnState{"id": cdc.ColumnValue, "a": cdc.ColumnNull, "b": cdc.ColumnValue},
		map[string]string{"id": "1", "b": "x"})
	sql, params, guard, err := buildUpsert("t", m, ch)
	if err != nil {
		t.Fatal(err)
	}
	want := `INSERT INTO "t" ("a", "b", "id") VALUES ($1, $2, $3) ON CONFLICT ("id") DO UPDATE SET "a" = EXCLUDED."a", "b" = EXCLUDED."b"`
	if sql != want {
		t.Errorf("sql\n got %s\nwant %s", sql, want)
	}
	if guard {
		t.Error("no unchanged column, no guard")
	}
	if params[0] != nil || string(params[1]) != "x" || string(params[2]) != "1" {
		t.Errorf("params = %q; want NULL, x, 1", params)
	}
}

// An unchanged TOAST column is neither inserted nor overwritten, and the
// statement reports whether it inserted so a missing previous row is caught.
func TestBuildUpsertUnchangedToast(t *testing.T) {
	m := meta([]string{"id"}, "value_text", "n")
	ch := change(cdc.Update,
		map[string]cdc.ColumnState{"id": cdc.ColumnValue, "value_text": cdc.ColumnUnchanged, "n": cdc.ColumnValue},
		map[string]string{"id": "1", "n": "2"})
	sql, params, guard, err := buildUpsert("t", m, ch)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(sql, "value_text") {
		t.Errorf("unchanged column in statement: %s", sql)
	}
	if !guard || !strings.HasSuffix(sql, "RETURNING (xmax = 0)") {
		t.Errorf("guard=%v sql=%s; want the insert guard", guard, sql)
	}
	if len(params) != 2 {
		t.Errorf("params = %q", params)
	}
}

func TestBuildUpsertKeyOnly(t *testing.T) {
	m := meta([]string{"a", "b"})
	ch := change(cdc.Insert,
		map[string]cdc.ColumnState{"a": cdc.ColumnValue, "b": cdc.ColumnValue},
		map[string]string{"a": "1", "b": "2"})
	sql, _, _, err := buildUpsert("t", m, ch)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(sql, `ON CONFLICT ("a", "b") DO NOTHING`) {
		t.Errorf("sql = %s", sql)
	}
}

func TestBuildUpsertRejectsUnknownColumn(t *testing.T) {
	m := meta([]string{"id"})
	ch := change(cdc.Insert,
		map[string]cdc.ColumnState{"id": cdc.ColumnValue, "new_col": cdc.ColumnValue},
		map[string]string{"id": "1", "new_col": "x"})
	if _, _, _, err := buildUpsert("t", m, ch); err == nil {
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

func TestKeyChanged(t *testing.T) {
	pk := []string{"id"}
	if keyChanged(pk, map[string][]byte{"id": []byte("1"), "x": []byte("a")}, map[string][]byte{"id": []byte("1"), "x": []byte("b")}) {
		t.Error("same key reported as changed (REPLICA IDENTITY FULL old tuple)")
	}
	if !keyChanged(pk, map[string][]byte{"id": []byte("1")}, map[string][]byte{"id": []byte("2")}) {
		t.Error("changed key not detected")
	}
}

// A key change whose new tuple leaves TOAST columns out moves the old row in
// place: deleting it would lose the values only it holds.
func TestBuildKeyUpdate(t *testing.T) {
	m := meta([]string{"id"}, "value_text", "n")
	ch := change(cdc.Update,
		map[string]cdc.ColumnState{"id": cdc.ColumnValue, "value_text": cdc.ColumnUnchanged, "n": cdc.ColumnNull},
		map[string]string{"id": "2"})
	ch.OldColumns = map[string][]byte{"id": []byte("1")}
	if !hasUnchanged(ch) {
		t.Fatal("hasUnchanged = false")
	}
	sql, params, err := buildKeyUpdate("t", m, ch)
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
