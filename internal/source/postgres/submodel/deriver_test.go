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

func (f *fakeState) smeOwner(_ context.Context, smeID string) (string, string, bool, error) {
	if f.err != nil {
		return "", "", false, f.err
	}
	o, ok := f.owners[smeID]
	return o[0], o[1], ok, nil
}

func (f *fakeState) submodelIdentifier(_ context.Context, s string) (string, bool, error) {
	if f.err != nil {
		return "", false, f.err
	}
	id, ok := f.idents[s]
	return id, ok, nil
}

func (f *fakeState) elementPath(_ context.Context, smeID string) (string, bool, error) {
	p, ok := f.paths[smeID]
	return p, ok, nil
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

// A change to a child is an event of its root, with the root's path.
func TestDeriveChildPatchResolvesToRoot(t *testing.T) {
	pre, post := newState("pre"), newState("post")
	pre.owners["11"] = [2]string{"urn:sm", "10"}
	pre.paths["10"] = "Coll"
	post.elems["10"] = prop("Coll")

	ev := one(t, mustDerive(t, false, pre, post, change("property_element", cdc.Update, "id", "11")))
	if ev.ElementIDShortPath != "Coll" || post.reads[0] != "element:10" {
		t.Fatalf("event path %q, reads %v; want the root Coll", ev.ElementIDShortPath, post.reads)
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
// resolves: the replica before the commit has the row. Without model_type
// the key type stays empty, and the payload falls back to the abstract one.
func TestDeriveDeleteWithoutOwnerColumnsResolvesFromPreState(t *testing.T) {
	pre, post := newState("pre"), newState("post")
	pre.owners["10"] = [2]string{"urn:sm", "10"}
	pre.paths["10"] = "Coll"
	ev := one(t, mustDerive(t, false, pre, post, change("submodel_element", cdc.Delete, "id", "10")))
	if ev.Type != event.SmeDeleted || ev.ElementIDShortPath != "Coll" || ev.SubmodelID != "urn:sm" || ev.ElementKeyType != "" {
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

// PUT rename of a collection: BaSyx keeps the collection row and re-creates
// the children under new ids. The root tuple's new path wins; the content is
// the state after the commit.
func TestDeriveRenameWithRecreatedChildren(t *testing.T) {
	pre, post := newState("pre"), newState("post")
	pre.idents["1"] = "urn:sm"
	pre.owners["11"] = [2]string{"urn:sm", "10"}
	post.elems["10"] = prop("Renamed")
	ev := one(t, mustDerive(t, false, pre, post,
		smeTuple(cdc.Update, "10", "1", "", "Renamed"),
		smeTuple(cdc.Delete, "11", "1", "10", "Coll.a"),
		smeTuple(cdc.Insert, "12", "1", "10", "Renamed.a2"),
		change("property_element", cdc.Delete, "id", "11"),
		change("property_element", cdc.Insert, "id", "12"),
	))
	if ev.Type != event.SmeUpdated || ev.ElementIDShortPath != "Renamed" {
		t.Fatalf("event = %+v", ev)
	}
}

// Two roots in one commit: two events, first-seen order.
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
	if len(evs) != 2 || evs[0].ElementIDShortPath != "B" || evs[1].ElementIDShortPath != "A" {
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
