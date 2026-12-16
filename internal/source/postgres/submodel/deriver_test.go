package submodel

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/eclipse-basyx/basyx-go-components/pkg/readapi"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/pgq"
)

// fakeState is one state of the replica: before or after the commit.
type fakeState struct {
	name   string
	owners map[string][2]string // sme id -> (submodel identifier, root id)
	idents map[string]string    // submodel surrogate -> identifier
	paths  map[string]string    // sme id -> idshort_path
	elems  map[string]aastypes.ISubmodelElement
	sms    map[string]aastypes.ISubmodel
	types  map[string]aastypes.ModelType // sme id -> model type
	// parents maps sme id -> parent sme id; without an entry an element's
	// parent is its root from owners (a two-level fixture).
	parents map[string]string
	// smSurrogates maps sme id -> submodel surrogate (submodel_element.submodel_id).
	smSurrogates map[string]string
	err          error
	reads        []string
}

func (f *fakeState) submodelSurrogates(_ context.Context, smeIDs []string) (map[string]string, error) {
	f.reads = append(f.reads, fmt.Sprintf("surrogates:%v", smeIDs))
	if f.err != nil {
		return nil, f.err
	}
	out := map[string]string{}
	for _, id := range smeIDs {
		if s, ok := f.smSurrogates[id]; ok {
			out[id] = s
		}
	}
	return out, nil
}

func (f *fakeState) modelType(_ context.Context, smeID string) (aastypes.ModelType, bool, error) {
	f.reads = append(f.reads, "type:"+smeID)
	if f.err != nil {
		return 0, false, f.err
	}
	mt, ok := f.types[smeID]
	return mt, ok, nil
}

// elementNodes returns the rows of ids and their ancestors. An element is
// a row when owners has it. Its model type comes from types, else it is a
// collection when another element names it as parent or root, else a
// property.
func (f *fakeState) elementNodes(_ context.Context, ids []string) (map[string]elementNode, error) {
	// An identity read, not content: not logged in reads.
	if f.err != nil {
		return nil, f.err
	}
	out := map[string]elementNode{}
	for _, id := range ids {
		for cur := id; cur != ""; {
			if _, done := out[cur]; done {
				break
			}
			o, ok := f.owners[cur]
			if !ok {
				break
			}
			n := elementNode{parent: f.parentOf(cur), modelType: f.typeOf(cur), path: f.paths[cur], smID: o[0]}
			out[cur] = n
			cur = n.parent
		}
	}
	return out, nil
}

func (f *fakeState) parentOf(id string) string {
	if p, ok := f.parents[id]; ok {
		return p
	}
	if root := f.owners[id][1]; root != id {
		return root
	}
	return ""
}

func (f *fakeState) typeOf(id string) aastypes.ModelType {
	if mt, ok := f.types[id]; ok {
		return mt
	}
	for other, o := range f.owners {
		if other != id && (o[1] == id || f.parents[other] == id) {
			return aastypes.ModelTypeSubmodelElementCollection
		}
	}
	return aastypes.ModelTypeProperty
}

func (f *fakeState) submodelIdentifier(_ context.Context, s string) (string, bool, error) {
	if f.err != nil {
		return "", false, f.err
	}
	id, ok := f.idents[s]
	return id, ok, nil
}

func (f *fakeState) readElement(_ context.Context, rootID string) (aastypes.ISubmodelElement, error) {
	f.reads = append(f.reads, "element:"+rootID)
	if f.err != nil {
		return nil, f.err
	}
	e, ok := f.elems[rootID]
	if !ok {
		return nil, fmt.Errorf("%s state has no element %s", f.name, rootID)
	}
	return e, nil
}

func (f *fakeState) readSubmodel(_ context.Context, smID string) (aastypes.ISubmodel, error) {
	f.reads = append(f.reads, "submodel:"+smID)
	if f.err != nil {
		return nil, f.err
	}
	sm, ok := f.sms[smID]
	if !ok {
		// BaSyx' read path reports a missing submodel as readapi.ErrNotFound.
		return nil, fmt.Errorf("%s state has no submodel %s: %w", f.name, smID, readapi.ErrNotFound)
	}
	return sm, nil
}

// stateQuerier tags a Querier so the reader seam can tell the two states
// apart; nothing queries through it.
type stateQuerier struct {
	pgq.Querier
	name string
}

var (
	preQ  = stateQuerier{name: "pre"}
	postQ = stateQuerier{name: "post"}
)

func newState(name string) *fakeState {
	return &fakeState{
		name: name, owners: map[string][2]string{}, idents: map[string]string{},
		paths: map[string]string{}, elems: map[string]aastypes.ISubmodelElement{}, sms: map[string]aastypes.ISubmodel{},
	}
}

// derive runs Resolve against pre and Derive against post, as the engine
// does around the apply.
func derive(t *testing.T, wholeEntity bool, pre, post *fakeState, changes ...cdc.Change) ([]event.Event, error) {
	t.Helper()
	d := NewDeriver(wholeEntity, slog.Default())
	d.reader = func(q pgq.Querier) stateReader {
		switch q.(stateQuerier).name {
		case "pre":
			return pre
		default:
			return post
		}
	}
	tg := cdc.TxGroup{Changes: changes, Tables: map[string]bool{}, CommitTime: time.Unix(1700000000, 0)}
	for _, c := range changes {
		tg.Tables[c.Table] = true
	}
	ctx := context.Background()
	dv, err := d.Resolve(ctx, preQ, tg)
	if err != nil {
		return nil, err
	}
	if dv == nil {
		return nil, nil
	}
	return dv.Derive(ctx, postQ)
}

func mustDerive(t *testing.T, wholeEntity bool, pre, post *fakeState, changes ...cdc.Change) []*event.SubmodelEvent {
	t.Helper()
	evs, err := derive(t, wholeEntity, pre, post, changes...)
	if err != nil {
		t.Fatalf("derive: %v", err)
	}
	out := make([]*event.SubmodelEvent, len(evs))
	for i, e := range evs {
		out[i] = e.(*event.SubmodelEvent)
	}
	return out
}

func change(table string, ct cdc.ChangeType, kv ...string) cdc.Change {
	cols := map[string][]byte{}
	for i := 0; i+1 < len(kv); i += 2 {
		cols[kv[i]] = []byte(kv[i+1])
	}
	return cdc.Change{Type: ct, Table: table, Columns: cols}
}

// smeTuple is a full submodel_element tuple (insert, update, or a delete under
// REPLICA IDENTITY FULL). root "" means a top-level element.
func smeTuple(ct cdc.ChangeType, id, smSurrogate, root, path string) cdc.Change {
	kv := []string{"id", id, "submodel_id", smSurrogate, "idshort_path", path, "model_type", fmt.Sprint(int(aastypes.ModelTypeProperty))}
	if root != "" {
		kv = append(kv, "root_sme_id", root)
	}
	return change("submodel_element", ct, kv...)
}

func prop(idShort string) aastypes.ISubmodelElement {
	p := aastypes.NewProperty(aastypes.DataTypeDefXSDString)
	p.SetIDShort(&idShort)
	return p
}

func one(t *testing.T, evs []*event.SubmodelEvent) *event.SubmodelEvent {
	t.Helper()
	if len(evs) != 1 {
		t.Fatalf("got %d events, want 1: %+v", len(evs), evs)
	}
	return evs[0]
}

// A value-only PATCH writes one detail row. Identity comes from the replica
// before the commit, content from after it.
func TestDeriveValueOnlyPatchOnRoot(t *testing.T) {
	pre, post := newState("pre"), newState("post")
	pre.owners["10"] = [2]string{"urn:sm", "10"}
	pre.paths["10"] = "Prop"
	post.elems["10"] = prop("Prop")

	ev := one(t, mustDerive(t, false, pre, post, change("property_element", cdc.Update, "id", "10", "value_text", "v")))
	if ev.Type != event.SmeUpdated || ev.SubmodelID != "urn:sm" || ev.ElementIDShortPath != "Prop" || ev.Element == nil {
		t.Fatalf("event = %+v", ev)
	}
	if len(pre.reads) != 0 {
		t.Fatalf("content read from the pre-commit state: %v", pre.reads)
	}
}

// A change to a child of a collection is an event of the child, with the
// child's path and payload, and the collection typed as its ancestor; only
// the child is read after the commit, not the collection around it (#333).
func TestDeriveChildPatchIsTheChildsEvent(t *testing.T) {
	pre, post := newState("pre"), newState("post")
	pre.owners["10"] = [2]string{"urn:sm", "10"}
	pre.owners["11"] = [2]string{"urn:sm", "10"}
	pre.paths["10"], pre.paths["11"] = "Coll", "Coll.a"
	post.elems["11"] = prop("a")

	ev := one(t, mustDerive(t, false, pre, post, change("property_element", cdc.Update, "id", "11")))
	if ev.Type != event.SmeUpdated || ev.ElementIDShortPath != "Coll.a" || len(post.reads) != 1 || post.reads[0] != "element:11" {
		t.Fatalf("event %s %q, reads %v; want an update of Coll.a reading element 11 only", ev.Type, ev.ElementIDShortPath, post.reads)
	}
	if !slices.Equal(ev.AncestorKeyTypes, []string{"SubmodelElementCollection"}) {
		t.Errorf("AncestorKeyTypes = %v, want [SubmodelElementCollection]", ev.AncestorKeyTypes)
	}
}

// A change inside a list is an update of the list, which is atomic: its
// items have no idShort of their own (#333).
func TestDeriveListItemPatchIsAListUpdate(t *testing.T) {
	pre, post := newState("pre"), newState("post")
	pre.owners["10"] = [2]string{"urn:sm", "10"}
	pre.owners["11"] = [2]string{"urn:sm", "10"}
	pre.owners["12"] = [2]string{"urn:sm", "10"}
	pre.parents = map[string]string{"11": "10", "12": "11"}
	pre.types = map[string]aastypes.ModelType{
		"10": aastypes.ModelTypeSubmodelElementCollection, "11": aastypes.ModelTypeSubmodelElementList,
	}
	pre.paths["10"], pre.paths["11"], pre.paths["12"] = "Coll", "Coll.List", "Coll.List[0]"
	post.elems["11"] = prop("List")

	ev := one(t, mustDerive(t, false, pre, post, change("property_element", cdc.Update, "id", "12")))
	if ev.Type != event.SmeUpdated || ev.ElementIDShortPath != "Coll.List" || post.reads[0] != "element:11" {
		t.Fatalf("event %s %q, reads %v; want an update of the list Coll.List", ev.Type, ev.ElementIDShortPath, post.reads)
	}
}

// The element is gone by the time the commit is processed — the case that
// used to crash-loop. Its delete needs nothing from after the commit: the
// root's own delete tuple supplies its concrete key type, not a child's, and
// observableReference keeps it through the outbox.
func TestDeriveElementDeleteNeedsNoRead(t *testing.T) {
	pre, post := newState("pre"), newState("post")
	pre.idents["1"] = "urn:sm"
	child := smeTuple(cdc.Delete, "11", "1", "10", "Coll.a")
	root := smeTuple(cdc.Delete, "10", "1", "", "Coll")
	root.Columns["model_type"] = []byte(fmt.Sprint(int(aastypes.ModelTypeSubmodelElementCollection)))
	evs := mustDerive(t, false, pre, post,
		child, root,
		change("property_element", cdc.Delete, "id", "11"),
	)
	ev := one(t, evs)
	if ev.Type != event.SmeDeleted || ev.ElementIDShortPath != "Coll" || ev.SubmodelID != "urn:sm" {
		t.Fatalf("event = %+v", ev)
	}
	const want = "SubmodelElementCollection"
	if ev.ElementKeyType != want {
		t.Errorf("ElementKeyType = %q, want %q from the root's tuple", ev.ElementKeyType, want)
	}
	if len(post.reads) != 0 {
		t.Fatalf("a delete read from the post-commit state: %v", post.reads)
	}

	b, err := event.Encode(ev)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	decoded, err := event.Decode(b)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	p, err := event.ToIDTAPayload(decoded, event.Envelope{}, event.LoadChangeTypeSemantics())
	if err != nil {
		t.Fatalf("ToIDTAPayload: %v", err)
	}
	keys := aasref.ReferenceKeys(p.ObservableReference)
	wantKeys := []aasref.Key{{Type: "Submodel", Value: "urn:sm"}, {Type: want, Value: "Coll"}}
	if !slices.Equal(keys, wantKeys) {
		t.Errorf("observableReference keys = %v, want %v", keys, wantKeys)
	}
}

// A delete tuple without owner columns (REPLICA IDENTITY DEFAULT) still
// resolves: the replica before the commit has the row, its path and its
// model type, which types the key.
func TestDeriveDeleteWithoutOwnerColumnsResolvesFromPreState(t *testing.T) {
	pre, post := newState("pre"), newState("post")
	pre.owners["10"] = [2]string{"urn:sm", "10"}
	pre.paths["10"] = "Coll"
	pre.types = map[string]aastypes.ModelType{"10": aastypes.ModelTypeSubmodelElementCollection}
	ev := one(t, mustDerive(t, false, pre, post, change("submodel_element", cdc.Delete, "id", "10")))
	if ev.Type != event.SmeDeleted || ev.ElementIDShortPath != "Coll" || ev.SubmodelID != "urn:sm" || ev.ElementKeyType != "SubmodelElementCollection" {
		t.Fatalf("event = %+v", ev)
	}
}

// A new root: its own tuple names its owner and path; one event for the
// collection and its children.
func TestDeriveCollectionCreateIsOneCreated(t *testing.T) {
	pre, post := newState("pre"), newState("post")
	pre.idents["1"] = "urn:sm"
	post.elems["20"] = prop("New")
	ev := one(t, mustDerive(t, false, pre, post,
		smeTuple(cdc.Insert, "20", "1", "", "New"),
		smeTuple(cdc.Insert, "21", "1", "20", "New.a"),
		change("property_element", cdc.Insert, "id", "21"),
		change("submodel_element_payload", cdc.Insert, "submodel_element_id", "20"),
	))
	if ev.Type != event.SmeCreated || ev.ElementIDShortPath != "New" {
		t.Fatalf("event = %+v", ev)
	}
}

// renamedTuple is an update of a collection row that renames it, with the
// old tuple REPLICA IDENTITY FULL sends.
func renamedTuple(id, smSurrogate, oldShort, newShort string) cdc.Change {
	c := smeTuple(cdc.Update, id, smSurrogate, "", newShort)
	c.Columns["id_short"] = []byte(newShort)
	c.Columns["model_type"] = []byte(fmt.Sprint(int(aastypes.ModelTypeSubmodelElementCollection)))
	c.OldColumns = map[string][]byte{}
	for k, v := range c.Columns {
		c.OldColumns[k] = v
	}
	c.OldColumns["id_short"], c.OldColumns["idshort_path"] = []byte(oldShort), []byte(oldShort)
	return c
}

// A rename of a collection, with its children re-created under new ids (PUT
// of the submodel) or kept (PUT of the element), is reported as MongoDB sees
// it: deleted at the old path, created at the new one, with the children
// part of both (#333).
func TestDeriveRenameIsDeleteAndCreate(t *testing.T) {
	pre, post := newState("pre"), newState("post")
	pre.idents["1"] = "urn:sm"
	pre.owners["11"] = [2]string{"urn:sm", "10"}
	post.elems["10"] = prop("Renamed")
	evs := mustDerive(t, false, pre, post,
		renamedTuple("10", "1", "Coll", "Renamed"),
		smeTuple(cdc.Delete, "11", "1", "10", "Coll.a"),
		smeTuple(cdc.Insert, "12", "1", "10", "Renamed.a2"),
		change("property_element", cdc.Delete, "id", "11"),
		change("property_element", cdc.Insert, "id", "12"),
	)
	if len(evs) != 2 || evs[0].Type != event.SmeDeleted || evs[0].ElementIDShortPath != "Coll" ||
		evs[1].Type != event.SmeCreated || evs[1].ElementIDShortPath != "Renamed" {
		t.Fatalf("events = %+v, want Coll deleted then Renamed created", evs)
	}
	if evs[0].ElementKeyType != "SubmodelElementCollection" {
		t.Errorf("delete key type = %q", evs[0].ElementKeyType)
	}

	// Renamed through the element endpoint: the ids stay, every
	// descendant's path is rewritten, and only the rename is reported.
	pre, post = newState("pre"), newState("post")
	pre.idents["1"] = "urn:sm"
	post.elems["10"] = prop("Renamed")
	child := smeTuple(cdc.Update, "11", "1", "10", "Renamed.a")
	child.Columns["parent_sme_id"] = []byte("10")
	child.OldColumns = map[string][]byte{}
	for k, v := range child.Columns {
		child.OldColumns[k] = v
	}
	child.OldColumns["idshort_path"] = []byte("Coll.a")
	evs = mustDerive(t, false, pre, post, renamedTuple("10", "1", "Coll", "Renamed"), child)
	if len(evs) != 2 || evs[0].ElementIDShortPath != "Coll" || evs[1].ElementIDShortPath != "Renamed" {
		t.Fatalf("element-endpoint rename = %+v, want Coll deleted then Renamed created", evs)
	}
}

// Two roots in one commit: two events, in path order (MongoDB's diff order).
func TestDeriveTwoRootsTwoEvents(t *testing.T) {
	pre, post := newState("pre"), newState("post")
	pre.owners["10"] = [2]string{"urn:sm", "10"}
	pre.owners["30"] = [2]string{"urn:sm", "30"}
	pre.paths["10"], pre.paths["30"] = "A", "B"
	post.elems["10"], post.elems["30"] = prop("A"), prop("B")
	evs := mustDerive(t, false, pre, post,
		change("property_element", cdc.Update, "id", "30"),
		change("property_element", cdc.Update, "id", "10"),
	)
	if len(evs) != 2 || evs[0].ElementIDShortPath != "A" || evs[1].ElementIDShortPath != "B" {
		t.Fatalf("events = %+v", evs)
	}
}

// A detail row whose element exists in neither the commit's tuples nor the
// replica before the commit is resolved after it.
func TestDeriveDeferredResolutionAfterTheCommit(t *testing.T) {
	pre, post := newState("pre"), newState("post")
	post.owners["40"] = [2]string{"urn:sm", "40"}
	post.paths["40"] = "Late"
	post.elems["40"] = prop("Late")
	ev := one(t, mustDerive(t, false, pre, post, change("property_element", cdc.Insert, "id", "40")))
	if ev.ElementIDShortPath != "Late" || ev.SubmodelID != "urn:sm" {
		t.Fatalf("event = %+v", ev)
	}
}

func TestDeriveIgnoresUnmonitoredAndOwnerless(t *testing.T) {
	pre, post := newState("pre"), newState("post")
	evs := mustDerive(t, false, pre, post,
		change("descriptor", cdc.Update, "id", "1"),
		change("multilanguage_property_value", cdc.Delete, "id", "7"), // no submodel_element_id
	)
	if len(evs) != 0 {
		t.Fatalf("events = %+v", evs)
	}
}

// A read failure after the commit fails the commit: the engine rolls it back
// and the slot redelivers it, rather than an event being lost.
func TestDeriveReadFailureIsAnError(t *testing.T) {
	pre, post := newState("pre"), newState("post")
	pre.owners["10"] = [2]string{"urn:sm", "10"}
	post.err = errors.New("boom")
	if _, err := derive(t, false, pre, post, change("property_element", cdc.Update, "id", "10")); err == nil {
		t.Fatal("want an error")
	}
}

// The path falls back to the element's idShort when neither tuple nor prior
// row has one; an element without either is warned about, not dropped.
func TestDerivePathFallsBackToIDShort(t *testing.T) {
	pre, post := newState("pre"), newState("post")
	pre.owners["10"] = [2]string{"urn:sm", "10"}
	post.elems["10"] = prop("FromElement")
	ev := one(t, mustDerive(t, false, pre, post, change("property_element", cdc.Update, "id", "10")))
	if ev.ElementIDShortPath != "FromElement" {
		t.Fatalf("path = %q", ev.ElementIDShortPath)
	}
}

func smRow(ct cdc.ChangeType, surrogate, identifier string) cdc.Change {
	kv := []string{"id", surrogate}
	if identifier != "" {
		kv = append(kv, "submodel_identifier", identifier)
	}
	return change("submodel", ct, kv...)
}

func TestDeriveSubmodelRowClassification(t *testing.T) {
	cases := []struct {
		name    string
		changes []cdc.Change
		want    []event.SubmodelEventType
	}{
		{"PUT is one updated", []cdc.Change{smRow(cdc.Delete, "1", "urn:sm"), smRow(cdc.Insert, "2", "urn:sm")}, []event.SubmodelEventType{event.SmUpdated}},
		{"insert is created", []cdc.Change{smRow(cdc.Insert, "2", "urn:sm")}, []event.SubmodelEventType{event.SmCreated}},
		{"delete is deleted", []cdc.Change{smRow(cdc.Delete, "1", "urn:sm")}, []event.SubmodelEventType{event.SmDeleted}},
		{"insert then delete is nothing", []cdc.Change{smRow(cdc.Insert, "2", "urn:sm"), smRow(cdc.Delete, "2", "urn:sm")}, nil},
		{"element rows ride along", []cdc.Change{smRow(cdc.Update, "1", "urn:sm"), change("property_element", cdc.Update, "id", "10")}, []event.SubmodelEventType{event.SmUpdated}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			pre, post := newState("pre"), newState("post")
			post.sms["urn:sm"] = aastypes.NewSubmodel("urn:sm")
			evs := mustDerive(t, false, pre, post, c.changes...)
			if len(evs) != len(c.want) {
				t.Fatalf("events = %+v, want %v", evs, c.want)
			}
			for i, w := range c.want {
				if evs[i].Type != w {
					t.Errorf("event %d type %v, want %v", i, evs[i].Type, w)
				}
			}
		})
	}
}

// A submodel delete whose tuple lacks the identifier: the replica before the
// commit still has the row.
func TestDeriveSubmodelDeleteResolvesIdentifierFromPreState(t *testing.T) {
	pre, post := newState("pre"), newState("post")
	pre.idents["1"] = "urn:sm"
	ev := one(t, mustDerive(t, false, pre, post, smRow(cdc.Delete, "1", ""),
		smeTuple(cdc.Delete, "10", "1", "", "Coll")))
	if ev.Type != event.SmDeleted || ev.Submodel.ID() != "urn:sm" {
		t.Fatalf("event = %+v", ev)
	}
}

// A submodel delete that nothing resolves means the replica has diverged:
// the deriver halts rather than emitting SM_DELETED with an empty id.
func TestDeriveSubmodelDeleteUnresolvableFails(t *testing.T) {
	pre, post := newState("pre"), newState("post")
	evs, err := derive(t, false, pre, post, smRow(cdc.Delete, "1", ""))
	if err == nil || !strings.Contains(err.Error(), "resolves to no identifier") || !strings.Contains(err.Error(), "adapter_replica_state") {
		t.Fatalf("derive = %+v, %v, want the divergence error naming the re-seed step", evs, err)
	}
}

func TestDeriveTwoSubmodelsInOneCommit(t *testing.T) {
	pre, post := newState("pre"), newState("post")
	post.sms["urn:a"], post.sms["urn:b"] = aastypes.NewSubmodel("urn:a"), aastypes.NewSubmodel("urn:b")
	evs := mustDerive(t, false, pre, post, smRow(cdc.Insert, "1", "urn:a"), smRow(cdc.Update, "2", "urn:b"))
	if len(evs) != 2 || evs[0].Submodel.ID() != "urn:a" || evs[1].Submodel.ID() != "urn:b" {
		t.Fatalf("events = %+v", evs)
	}
}

func TestDeriveWholeEntity(t *testing.T) {
	pre, post := newState("pre"), newState("post")
	pre.owners["10"] = [2]string{"urn:a", "10"}
	pre.owners["11"] = [2]string{"urn:a", "11"}
	pre.owners["20"] = [2]string{"urn:b", "20"}
	pre.idents["1"] = "urn:a"
	post.sms["urn:a"], post.sms["urn:b"] = aastypes.NewSubmodel("urn:a"), aastypes.NewSubmodel("urn:b")

	evs := mustDerive(t, true, pre, post,
		change("property_element", cdc.Update, "id", "10"),
		change("property_element", cdc.Update, "id", "11"),
		change("property_element", cdc.Update, "id", "20"),
		smeTuple(cdc.Delete, "12", "1", "", "Gone"),
	)
	if len(evs) != 2 || evs[0].Submodel.ID() != "urn:a" || evs[1].Submodel.ID() != "urn:b" {
		t.Fatalf("events = %+v, want one SmUpdated per submodel", evs)
	}
	for _, e := range evs {
		if e.Type != event.SmUpdated {
			t.Fatalf("type %v, want SmUpdated", e.Type)
		}
	}
	// Submodel-row commits are submodel-level in whole-entity mode too.
	evs = mustDerive(t, true, newState("pre"), post, smRow(cdc.Insert, "3", "urn:a"))
	if len(evs) != 1 || evs[0].Type != event.SmCreated {
		t.Fatalf("submodel-row commit in whole-entity mode: %+v", evs)
	}
}

// kinds renders events as "TYPE path" for compact assertions.
func kinds(evs []*event.SubmodelEvent) []string {
	out := make([]string, len(evs))
	for i, e := range evs {
		out[i] = e.Type.String() + " " + e.ElementIDShortPath
	}
	return out
}

// withOld gives an update tuple the old tuple REPLICA IDENTITY FULL sends:
// its own columns with the given ones replaced.
func withOld(c cdc.Change, kv ...string) cdc.Change {
	c.OldColumns = map[string][]byte{}
	for k, v := range c.Columns {
		c.OldColumns[k] = v
	}
	for i := 0; i+1 < len(kv); i += 2 {
		c.OldColumns[kv[i]] = []byte(kv[i+1])
	}
	return c
}

// collState is a pre-state with the collection Coll (10) holding a (11) and
// b (12), in submodel surrogate 1.
func collState() (*fakeState, *fakeState) {
	pre, post := newState("pre"), newState("post")
	pre.idents["1"] = "urn:sm"
	for id, path := range map[string]string{"10": "Coll", "11": "Coll.a", "12": "Coll.b"} {
		pre.owners[id] = [2]string{"urn:sm", "10"}
		pre.paths[id] = path
	}
	return pre, post
}

// A child prepended to a collection shifts its siblings' positions: only
// the new child is reported, not the shifted siblings (MongoDB keys children
// by idShort, so their order is no change there either).
func TestDerivePrependReportsOnlyTheNewChild(t *testing.T) {
	pre, post := collState()
	post.elems["13"] = prop("z")
	shifted := func(id, path, from, to string) cdc.Change {
		c := smeTuple(cdc.Update, id, "1", "10", path)
		c.Columns["parent_sme_id"], c.Columns["position"] = []byte("10"), []byte(to)
		return withOld(c, "position", from)
	}
	z := smeTuple(cdc.Insert, "13", "1", "10", "Coll.z")
	z.Columns["parent_sme_id"] = []byte("10")
	evs := mustDerive(t, false, pre, post,
		z, shifted("11", "Coll.a", "0", "1"), shifted("12", "Coll.b", "1", "2"),
		change("property_element", cdc.Insert, "id", "13"),
	)
	if got := kinds(evs); !slices.Equal(got, []string{"SME_CREATED Coll.z"}) {
		t.Fatalf("events = %v, want only Coll.z created", got)
	}
}

// A container PUT writes the container's payload row where none was, with
// every list empty: no change of the container. A changed child of the same
// PUT is still reported at the child.
func TestDeriveEmptyPayloadRowIsNoChange(t *testing.T) {
	pre, post := collState()
	post.elems["12"] = prop("b")
	empty := []string{"submodel_element_id", "10", "description_payload", "[]", "qualifiers_payload", "[]"}
	evs := mustDerive(t, false, pre, post,
		change("submodel_element_payload", cdc.Insert, empty...),
		change("submodel_element_payload", cdc.Update, empty...),
		change("property_element", cdc.Update, "id", "12", "value_text", "new"),
	)
	if got := kinds(evs); !slices.Equal(got, []string{"SME_UPDATED Coll.b"}) {
		t.Fatalf("events = %v, want only Coll.b updated", got)
	}

	// A payload row that says something is the container's own change.
	pre, post = collState()
	post.elems["10"] = prop("Coll")
	evs = mustDerive(t, false, pre, post,
		change("submodel_element_payload", cdc.Update, "submodel_element_id", "10", "description_payload", `[{"text": "d", "language": "en"}]`))
	if got := kinds(evs); !slices.Equal(got, []string{"SME_UPDATED Coll"}) {
		t.Fatalf("events = %v, want Coll updated", got)
	}
}

// A change the replica engine marked unchanged (kept because the commit also
// deletes) is not reported.
func TestDeriveSkipsChangesMarkedUnchanged(t *testing.T) {
	pre, post := collState()
	same := change("submodel_element_payload", cdc.Update, "submodel_element_id", "10", "description_payload", `[{"text": "d", "language": "en"}]`)
	same.Unchanged = true
	del := smeTuple(cdc.Delete, "12", "1", "10", "Coll.b")
	evs := mustDerive(t, false, pre, post, same, del, change("property_element", cdc.Delete, "id", "12"))
	if got := kinds(evs); !slices.Equal(got, []string{"SME_DELETED Coll.b"}) {
		t.Fatalf("events = %v, want only Coll.b deleted", got)
	}
}

// A type change under the same path is the old row deleted and a new one
// inserted: deleted, then created, at that path; the new element's children
// are part of the create.
func TestDeriveTypeChangeIsDeleteThenCreate(t *testing.T) {
	pre, post := collState()
	post.elems["20"] = prop("a")
	old := smeTuple(cdc.Delete, "11", "1", "10", "Coll.a")
	old.Columns["parent_sme_id"] = []byte("10")
	repl := smeTuple(cdc.Insert, "20", "1", "10", "Coll.a")
	repl.Columns["parent_sme_id"] = []byte("10")
	repl.Columns["model_type"] = []byte(fmt.Sprint(int(aastypes.ModelTypeSubmodelElementCollection)))
	kid := smeTuple(cdc.Insert, "21", "1", "10", "Coll.a.q")
	kid.Columns["parent_sme_id"] = []byte("20")
	evs := mustDerive(t, false, pre, post, old, repl, kid,
		change("property_element", cdc.Insert, "id", "21"), change("property_element", cdc.Delete, "id", "11"))
	if got := kinds(evs); !slices.Equal(got, []string{"SME_DELETED Coll.a", "SME_CREATED Coll.a"}) {
		t.Fatalf("events = %v, want Coll.a deleted then created", got)
	}
	if evs[0].ElementKeyType != "Property" || evs[1].Element == nil {
		t.Errorf("delete key type %q, create payload %v", evs[0].ElementKeyType, evs[1].Element)
	}
}

// nestedState is a pre-state with the rows given as id -> (path, parent,
// model type), all under the top-level element root, in submodel surrogate
// 1. A parent "" marks the root itself.
func nestedState(root string, rows map[string][3]string) (*fakeState, *fakeState) {
	pre, post := newState("pre"), newState("post")
	pre.idents["1"] = "urn:sm"
	pre.parents = map[string]string{}
	pre.types = map[string]aastypes.ModelType{}
	pre.smSurrogates = map[string]string{}
	for id, r := range rows {
		pre.owners[id] = [2]string{"urn:sm", root}
		pre.smSurrogates[id] = "1"
		pre.paths[id] = r[0]
		if r[1] != "" {
			pre.parents[id] = r[1]
		}
		mt, ok := map[string]aastypes.ModelType{
			"SMC": aastypes.ModelTypeSubmodelElementCollection, "SML": aastypes.ModelTypeSubmodelElementList,
			"Entity": aastypes.ModelTypeEntity, "Property": aastypes.ModelTypeProperty,
		}[r[2]]
		if !ok {
			panic("nestedState: unknown model type " + r[2])
		}
		pre.types[id] = mt
	}
	return pre, post
}

// childTuple is a submodel_element tuple of a nested row with its parent
// and model type.
func childTuple(ct cdc.ChangeType, id, root, parent, path string, mt aastypes.ModelType) cdc.Change {
	c := smeTuple(ct, id, "1", root, path)
	c.Columns["parent_sme_id"] = []byte(parent)
	c.Columns["model_type"] = []byte(fmt.Sprint(int(mt)))
	return c
}

// A leaf two collections deep is its own event, typed below both
// collections; neither collection is read or reported (#333).
func TestDeriveLeafTwoCollectionsDeep(t *testing.T) {
	pre, post := nestedState("10", map[string][3]string{
		"10": {"A", "", "SMC"}, "11": {"A.B", "10", "SMC"}, "12": {"A.B.p", "11", "Property"},
	})
	post.elems["12"] = prop("p")
	ev := one(t, mustDerive(t, false, pre, post, change("property_element", cdc.Update, "id", "12")))
	if ev.Type != event.SmeUpdated || ev.ElementIDShortPath != "A.B.p" || !slices.Equal(post.reads, []string{"element:12"}) {
		t.Fatalf("event %s %q, reads %v; want A.B.p updated reading element 12 only", ev.Type, ev.ElementIDShortPath, post.reads)
	}
	want := []string{"SubmodelElementCollection", "SubmodelElementCollection"}
	if !slices.Equal(ev.AncestorKeyTypes, want) {
		t.Errorf("AncestorKeyTypes = %v, want %v", ev.AncestorKeyTypes, want)
	}
}

// listOfCollections is L (10), a list of collections at L[0] (11) and L[1]
// (13), each holding p (12, 14).
func listOfCollections() (*fakeState, *fakeState) {
	pre, post := nestedState("10", map[string][3]string{
		"10": {"L", "", "SML"},
		"11": {"L[0]", "10", "SMC"}, "12": {"L[0].p", "11", "Property"},
		"13": {"L[1]", "10", "SMC"}, "14": {"L[1].p", "13", "Property"},
	})
	post.elems["10"] = prop("L")
	return pre, post
}

// A collection inside a list item is part of the atomic list: a change of
// its property, a deleted item and a prepended item each are one update of
// the list, read as a whole (#333).
func TestDeriveCollectionInsideListIsAListUpdate(t *testing.T) {
	cases := map[string]func() []cdc.Change{
		"item property": func() []cdc.Change {
			return []cdc.Change{change("property_element", cdc.Update, "id", "12")}
		},
		"item deleted": func() []cdc.Change {
			// The later item moves up: a path and position change only.
			shifted := withOld(childTuple(cdc.Update, "13", "10", "10", "L[0]", aastypes.ModelTypeSubmodelElementCollection),
				"idshort_path", "L[1]", "position", "1")
			shifted.Columns["position"] = []byte("0")
			kid := withOld(childTuple(cdc.Update, "14", "10", "13", "L[0].p", aastypes.ModelTypeProperty), "idshort_path", "L[1].p")
			return []cdc.Change{
				childTuple(cdc.Delete, "11", "10", "10", "L[0]", aastypes.ModelTypeSubmodelElementCollection),
				childTuple(cdc.Delete, "12", "10", "11", "L[0].p", aastypes.ModelTypeProperty),
				change("property_element", cdc.Delete, "id", "12"),
				shifted, kid,
			}
		},
		"item prepended": func() []cdc.Change {
			shift := func(id, path, oldPath, parent string, mt aastypes.ModelType) cdc.Change {
				return withOld(childTuple(cdc.Update, id, "10", parent, path, mt), "idshort_path", oldPath)
			}
			return []cdc.Change{
				childTuple(cdc.Insert, "20", "10", "10", "L[0]", aastypes.ModelTypeSubmodelElementCollection),
				childTuple(cdc.Insert, "21", "10", "20", "L[0].p", aastypes.ModelTypeProperty),
				change("property_element", cdc.Insert, "id", "21"),
				shift("11", "L[1]", "L[0]", "10", aastypes.ModelTypeSubmodelElementCollection),
				shift("12", "L[1].p", "L[0].p", "11", aastypes.ModelTypeProperty),
				shift("13", "L[2]", "L[1]", "10", aastypes.ModelTypeSubmodelElementCollection),
				shift("14", "L[2].p", "L[1].p", "13", aastypes.ModelTypeProperty),
			}
		},
	}
	for name, changes := range cases {
		t.Run(name, func(t *testing.T) {
			pre, post := listOfCollections()
			evs := mustDerive(t, false, pre, post, changes()...)
			if got := kinds(evs); !slices.Equal(got, []string{"SME_UPDATED L"}) {
				t.Fatalf("events = %v, want only L updated", got)
			}
			if !slices.Equal(post.reads, []string{"element:10"}) {
				t.Errorf("reads = %v, want the list read once", post.reads)
			}
		})
	}
}

// A list inside a collection is reported at the list: an appended item is an
// update of C.L, and the collection gets no event.
func TestDeriveListInsideCollectionAtTheList(t *testing.T) {
	pre, post := nestedState("10", map[string][3]string{
		"10": {"C", "", "SMC"}, "11": {"C.L", "10", "SML"}, "12": {"C.L[0]", "11", "Property"},
	})
	post.elems["11"] = prop("L")
	evs := mustDerive(t, false, pre, post,
		childTuple(cdc.Insert, "13", "10", "11", "C.L[1]", aastypes.ModelTypeProperty),
		change("property_element", cdc.Insert, "id", "13"))
	if got := kinds(evs); !slices.Equal(got, []string{"SME_UPDATED C.L"}) {
		t.Fatalf("events = %v, want only C.L updated", got)
	}
	if !slices.Equal(evs[0].AncestorKeyTypes, []string{"SubmodelElementCollection"}) {
		t.Errorf("AncestorKeyTypes = %v", evs[0].AncestorKeyTypes)
	}
}

// The first child of an empty collection is a create at the child; the
// collection gets no event.
func TestDeriveFirstChildOfEmptyCollection(t *testing.T) {
	pre, post := nestedState("10", map[string][3]string{"10": {"C", "", "SMC"}})
	post.elems["11"] = prop("x")
	evs := mustDerive(t, false, pre, post,
		childTuple(cdc.Insert, "11", "10", "10", "C.x", aastypes.ModelTypeProperty),
		change("property_element", cdc.Insert, "id", "11"))
	if got := kinds(evs); !slices.Equal(got, []string{"SME_CREATED C.x"}) {
		t.Fatalf("events = %v, want only C.x created", got)
	}
}

// The collection's own attributes and a child changed in one commit: an
// update of each, the collection first (path order).
func TestDeriveCollectionOwnAttributesAndChild(t *testing.T) {
	pre, post := collState()
	post.elems["10"], post.elems["11"] = prop("Coll"), prop("a")
	evs := mustDerive(t, false, pre, post,
		change("property_element", cdc.Update, "id", "11", "value_text", "new"),
		change("submodel_element_payload", cdc.Update, "submodel_element_id", "10", "description_payload", `[{"text": "d", "language": "en"}]`))
	if got := kinds(evs); !slices.Equal(got, []string{"SME_UPDATED Coll", "SME_UPDATED Coll.a"}) {
		t.Fatalf("events = %v, want Coll then Coll.a updated", got)
	}
}

// A collection replaced by a list of the same idShort is deleted and
// created; its old children are part of the delete, the list's items part
// of the create.
func TestDeriveCollectionReplacedByList(t *testing.T) {
	pre, post := nestedState("10", map[string][3]string{"10": {"C", "", "SMC"}, "11": {"C.p", "10", "Property"}})
	post.elems["20"] = prop("C")
	old := smeTuple(cdc.Delete, "10", "1", "", "C")
	old.Columns["model_type"] = []byte(fmt.Sprint(int(aastypes.ModelTypeSubmodelElementCollection)))
	list := smeTuple(cdc.Insert, "20", "1", "", "C")
	list.Columns["model_type"] = []byte(fmt.Sprint(int(aastypes.ModelTypeSubmodelElementList)))
	evs := mustDerive(t, false, pre, post, old,
		childTuple(cdc.Delete, "11", "10", "10", "C.p", aastypes.ModelTypeProperty),
		change("property_element", cdc.Delete, "id", "11"),
		list,
		childTuple(cdc.Insert, "21", "20", "20", "C[0]", aastypes.ModelTypeProperty),
		change("property_element", cdc.Insert, "id", "21"))
	if got := kinds(evs); !slices.Equal(got, []string{"SME_DELETED C", "SME_CREATED C"}) {
		t.Fatalf("events = %v, want C deleted then created", got)
	}
	if evs[0].ElementKeyType != "SubmodelElementCollection" {
		t.Errorf("delete key type = %q, want SubmodelElementCollection", evs[0].ElementKeyType)
	}
}

// An Entity's statement is descended like a collection's child.
func TestDeriveEntityStatementAtTheStatement(t *testing.T) {
	pre, post := nestedState("10", map[string][3]string{"10": {"E", "", "Entity"}, "11": {"E.s", "10", "Property"}})
	post.elems["11"] = prop("s")
	ev := one(t, mustDerive(t, false, pre, post, change("property_element", cdc.Update, "id", "11")))
	if ev.Type != event.SmeUpdated || ev.ElementIDShortPath != "E.s" {
		t.Fatalf("event %s %q, want E.s updated", ev.Type, ev.ElementIDShortPath)
	}
	if !slices.Equal(ev.AncestorKeyTypes, []string{"Entity"}) {
		t.Errorf("AncestorKeyTypes = %v, want [Entity]", ev.AncestorKeyTypes)
	}
}
