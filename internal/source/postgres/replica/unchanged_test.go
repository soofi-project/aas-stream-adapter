package replica

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
)

func typedMeta(pk []string, types map[string]string) *tableMeta {
	m := &tableMeta{pk: pk, cols: map[string]bool{}, types: map[string]string{}}
	for c, ty := range types {
		m.cols[c] = true
		m.types[c] = ty
	}
	return m
}

func TestBuildCompareSkipsBookkeepingAndToast(t *testing.T) {
	m := typedMeta([]string{"id"}, map[string]string{
		"id": "bigint", "value_num": "numeric", "value_text": "text",
		"db_updated_at": "timestamp with time zone", "data": "jsonb",
	})
	ch := cdc.Change{Type: cdc.Update, Table: "property_element",
		Columns: map[string][]byte{"id": []byte("7"), "value_num": []byte("1.00"), "db_updated_at": []byte("2026-12-03 20:00:00+00")},
		States: map[string]cdc.ColumnState{"id": cdc.ColumnValue, "value_num": cdc.ColumnValue,
			"value_text": cdc.ColumnNull, "db_updated_at": cdc.ColumnValue, "data": cdc.ColumnUnchanged},
	}
	sql, params, any := buildCompare("property_element", m, ch)
	if !any {
		t.Fatal("any = false; the update writes content columns")
	}
	want := `SELECT "id"::text IS NOT DISTINCT FROM ($1::bigint)::text AND "value_num"::text IS NOT DISTINCT FROM ($2::numeric)::text AND "value_text"::text IS NOT DISTINCT FROM ($3::text)::text FROM "property_element" WHERE "id" = $4`
	if sql != want {
		t.Errorf("sql\n got %s\nwant %s", sql, want)
	}
	if len(params) != 4 || string(params[1]) != "1.00" || params[2] != nil || string(params[3]) != "7" {
		t.Errorf("params = %q", params)
	}
}

// A payload list column compares NULL, null, [] and {} as equal: BaSyx Go
// writes all four for "not set", and a container PUT switches between them.
func TestBuildComparePayloadListsTreatEmptyAsNull(t *testing.T) {
	m := typedMeta([]string{"submodel_element_id"}, map[string]string{
		"submodel_element_id": "bigint", "qualifiers_payload": "jsonb",
	})
	ch := cdc.Change{Type: cdc.Update, Table: "submodel_element_payload",
		Columns: map[string][]byte{"submodel_element_id": []byte("1"), "qualifiers_payload": []byte("[]")},
		States:  map[string]cdc.ColumnState{"submodel_element_id": cdc.ColumnValue, "qualifiers_payload": cdc.ColumnValue},
	}
	sql, _, _ := buildCompare("submodel_element_payload", m, ch)
	want := `NULLIF(NULLIF(NULLIF("qualifiers_payload"::text, 'null'), '[]'), '{}') IS NOT DISTINCT FROM NULLIF(NULLIF(NULLIF(($1::jsonb)::text, 'null'), '[]'), '{}')`
	if !strings.Contains(sql, want) {
		t.Errorf("sql\n got %s\nwant it to contain %s", sql, want)
	}
}

func TestBuildCompareBookkeepingOnly(t *testing.T) {
	m := typedMeta([]string{"id"}, map[string]string{"id": "bigint", "db_updated_at": "timestamp with time zone"})
	ch := cdc.Change{Type: cdc.Update, Table: "t",
		Columns: map[string][]byte{"id": []byte("7"), "db_updated_at": []byte("x")},
		States:  map[string]cdc.ColumnState{"db_updated_at": cdc.ColumnValue},
	}
	if _, _, any := buildCompare("t", m, ch); any {
		t.Error("an update of bookkeeping columns alone compares content")
	}
}

func TestKeyChanged(t *testing.T) {
	m := typedMeta([]string{"id"}, map[string]string{"id": "bigint"})
	same := cdc.Change{Columns: map[string][]byte{"id": []byte("1")}, OldColumns: map[string][]byte{"id": []byte("1")}}
	moved := cdc.Change{Columns: map[string][]byte{"id": []byte("2")}, OldColumns: map[string][]byte{"id": []byte("1")}}
	noOld := cdc.Change{Columns: map[string][]byte{"id": []byte("1")}}
	if keyChanged(same, m) || keyChanged(noOld, m) {
		t.Error("an update under the same key counts as a key change")
	}
	if !keyChanged(moved, m) {
		t.Error("an update to another key does not count as a key change")
	}
	if !keyChanged(same, nil) {
		t.Error("without the table's metadata the change must count as a key change")
	}
}

func tgOf(changes ...cdc.Change) cdc.TxGroup {
	tg := cdc.TxGroup{Changes: changes, Tables: map[string]bool{}}
	for _, c := range changes {
		tg.Tables[c.Table] = true
	}
	return tg
}

func TestWithoutUnchanged(t *testing.T) {
	sm := cdc.Change{Type: cdc.Update, Table: "submodel"}
	el := cdc.Change{Type: cdc.Update, Table: "property_element"}
	el2 := cdc.Change{Type: cdc.Update, Table: "submodel_element"}
	ins := cdc.Change{Type: cdc.Insert, Table: "property_element"}
	rev := cdc.Change{Type: cdc.Update, Table: "resource_revision"}

	t.Run("nothing unchanged", func(t *testing.T) {
		tg := tgOf(el, el2)
		got, ok := withoutUnchanged(tg, nil)
		if !ok || len(got.Changes) != 2 {
			t.Fatalf("got %d changes, ok=%v", len(got.Changes), ok)
		}
	})
	t.Run("all unchanged", func(t *testing.T) {
		if _, ok := withoutUnchanged(tgOf(sm, el), map[int]bool{0: true, 1: true}); ok {
			t.Fatal("a commit with no content change is left for the derivers")
		}
	})
	t.Run("only bookkeeping tables besides unchanged rows", func(t *testing.T) {
		// resource_revision and the history tables are outside the
		// publication; a commit that reaches the engine with only those plus
		// unchanged rows carries no content change.
		if _, ok := withoutUnchanged(tgOf(el, rev), map[int]bool{0: true}); ok {
			t.Fatal("a revision row counts as content")
		}
	})
	t.Run("unchanged element dropped, changed element kept", func(t *testing.T) {
		got, ok := withoutUnchanged(tgOf(el, el2), map[int]bool{0: true})
		if !ok || len(got.Changes) != 1 || got.Changes[0].Table != "submodel_element" {
			t.Fatalf("changes = %+v, ok=%v", got.Changes, ok)
		}
		if got.Tables["property_element"] || !got.Tables["submodel_element"] {
			t.Fatalf("tables = %v; must be rebuilt from the changes left", got.Tables)
		}
	})
	t.Run("unchanged root row stays when anything else changed", func(t *testing.T) {
		got, ok := withoutUnchanged(tgOf(sm, el, ins), map[int]bool{0: true, 1: true})
		if !ok || len(got.Changes) != 2 || got.Changes[0].Table != "submodel" || !got.Tables["submodel"] {
			t.Fatalf("changes = %+v, ok=%v; the submodel row must keep the commit submodel-level", got.Changes, ok)
		}
		if !got.Changes[0].Unchanged || got.Changes[1].Unchanged {
			t.Fatalf("marks = %v %v, want the kept unchanged root row marked", got.Changes[0].Unchanged, got.Changes[1].Unchanged)
		}
	})
	t.Run("an unchanged concept description is dropped beside a changed one", func(t *testing.T) {
		// One preconfiguration file per transaction: a re-import in which
		// one concept description changed rewrites the others unchanged.
		cdA := cdc.Change{Type: cdc.Update, Table: "concept_description", Columns: map[string][]byte{"id": []byte("a")}}
		cdB := cdc.Change{Type: cdc.Update, Table: "concept_description", Columns: map[string][]byte{"id": []byte("b")}}
		got, ok := withoutUnchanged(tgOf(cdA, cdB), map[int]bool{0: true})
		if !ok || len(got.Changes) != 1 || string(got.Changes[0].Columns["id"]) != "b" {
			t.Fatalf("changes = %+v, ok=%v; want the changed concept description only", got.Changes, ok)
		}
	})
	t.Run("a commit with a delete keeps every change", func(t *testing.T) {
		del := cdc.Change{Type: cdc.Delete, Table: "submodel_element_semantic_id_reference_key"}
		tg := tgOf(el2, del)
		got, ok := withoutUnchanged(tg, map[int]bool{0: true})
		if !ok || len(got.Changes) != 2 {
			t.Fatalf("changes = %+v, ok=%v; a delete may be placed through the unchanged row", got.Changes, ok)
		}
		// The unchanged row is marked, so an element-granular deriver does
		// not report it; the commit for the apply stays unmarked.
		if !got.Changes[0].Unchanged || got.Changes[1].Unchanged || tg.Changes[0].Unchanged {
			t.Fatalf("marks = %v %v (commit %v), want true false (false)", got.Changes[0].Unchanged, got.Changes[1].Unchanged, tg.Changes[0].Unchanged)
		}
	})
	t.Run("the commit itself is untouched", func(t *testing.T) {
		tg := tgOf(el, el2)
		withoutUnchanged(tg, map[int]bool{0: true})
		if len(tg.Changes) != 2 || !tg.Tables["property_element"] {
			t.Fatal("the apply still needs every change")
		}
	})
}

// The bookkeeping columns are left out of the comparison only because no
// event reads them. If the derivers' own SQL ever starts reading one, a
// write that changes only it would wrongly produce no event. This test
// covers the adapter's own sources only. Submodel, element and shell content
// comes from BaSyx Go's embedded read path, which
// pgsource.TestReadAPIIgnoresBookkeepingColumns checks against the schema.
func TestNoEventReadsBookkeepingColumns(t *testing.T) {
	for _, dir := range []string{"../submodel", "../aas", "../conceptdescription"} {
		files, err := filepath.Glob(filepath.Join(dir, "*.go"))
		if err != nil {
			t.Fatal(err)
		}
		if len(files) == 0 {
			t.Fatalf("no sources in %s", dir)
		}
		for _, f := range files {
			if strings.HasSuffix(f, "_test.go") {
				continue
			}
			src, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			for col := range bookkeepingColumns {
				if strings.Contains(string(src), col) {
					t.Errorf("%s reads %s, which the unchanged-content check ignores (unchanged.go)", f, col)
				}
			}
		}
	}
}
