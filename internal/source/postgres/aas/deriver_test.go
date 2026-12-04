package aas

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/eclipse-basyx/basyx-go-components/pkg/readapi"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/pgq"
)

type fakeState struct {
	bySurrogate map[string]string
	// parents maps table and primary key to the parent column; "" is NULL.
	parents map[string]map[string]string
	shells  map[string]bool
	reads   []string
}

func newState() *fakeState {
	return &fakeState{bySurrogate: map[string]string{}, parents: map[string]map[string]string{}, shells: map[string]bool{}}
}

func (f *fakeState) row(table, pk, parent string) *fakeState {
	if f.parents[table] == nil {
		f.parents[table] = map[string]string{}
	}
	f.parents[table][pk] = parent
	return f
}

func (f *fakeState) aasIDBySurrogate(_ context.Context, s string) (string, bool, error) {
	id, ok := f.bySurrogate[s]
	return id, ok, nil
}

func (f *fakeState) parentOf(_ context.Context, table, pk string) (string, bool, error) {
	p, ok := f.parents[table][pk]
	return p, ok, nil
}

func (f *fakeState) readShell(_ context.Context, id string) (aastypes.IAssetAdministrationShell, error) {
	f.reads = append(f.reads, id)
	if !f.shells[id] {
		// BaSyx' read path reports a missing shell as readapi.ErrNotFound.
		return nil, fmt.Errorf("no shell %s: %w", id, readapi.ErrNotFound)
	}
	return newMinimalAAS(id), nil
}

type tagged struct {
	pgq.Querier
	post bool
}

func derive(t *testing.T, pre, post *fakeState, changes ...cdc.Change) []*event.AasEvent {
	t.Helper()
	d := NewDeriver(slog.Default())
	d.reader = func(q pgq.Querier) stateReader {
		if q.(tagged).post {
			return post
		}
		return pre
	}
	tg := cdc.TxGroup{Changes: changes, Tables: map[string]bool{}, CommitTime: time.Unix(1, 0)}
	for _, c := range changes {
		tg.Tables[c.Table] = true
	}
	dv, err := d.Resolve(context.Background(), tagged{}, tg)
	if err != nil {
		t.Fatal(err)
	}
	evs, err := dv.Derive(context.Background(), tagged{post: true})
	if err != nil {
		t.Fatal(err)
	}
	out := make([]*event.AasEvent, len(evs))
	for i, e := range evs {
		out[i] = e.(*event.AasEvent)
	}
	return out
}

func ch(table string, ct cdc.ChangeType, kv ...string) cdc.Change {
	cols := map[string][]byte{}
	for i := 0; i+1 < len(kv); i += 2 {
		cols[kv[i]] = []byte(kv[i+1])
	}
	return cdc.Change{Type: ct, Table: table, Columns: cols}
}

func TestDeriveShellRowClassification(t *testing.T) {
	post := newState()
	post.shells["urn:a"] = true
	cases := []struct {
		name    string
		changes []cdc.Change
		want    []event.AasEventType
	}{
		{"PUT is one updated", []cdc.Change{ch("aas", cdc.Delete, "id", "1", "aas_id", "urn:a"), ch("aas", cdc.Insert, "id", "2", "aas_id", "urn:a")}, []event.AasEventType{event.AasUpdated}},
		{"insert", []cdc.Change{ch("aas", cdc.Insert, "id", "2", "aas_id", "urn:a")}, []event.AasEventType{event.AasCreated}},
		{"delete", []cdc.Change{ch("aas", cdc.Delete, "id", "1", "aas_id", "urn:a")}, []event.AasEventType{event.AasDeleted}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			evs := derive(t, newState(), post, c.changes...)
			if len(evs) != len(c.want) || evs[0].Type != c.want[0] {
				t.Fatalf("events %+v, want %v", evs, c.want)
			}
		})
	}
}

// A delete tuple without the identifier resolves from the replica before
// the commit; the shell no longer exists afterwards.
func TestDeriveShellDeleteResolvesFromPreState(t *testing.T) {
	pre := newState()
	pre.bySurrogate["1"] = "urn:a"
	evs := derive(t, pre, newState(), ch("aas", cdc.Delete, "id", "1"))
	if len(evs) != 1 || evs[0].Type != event.AasDeleted || evs[0].AAS.ID() != "urn:a" {
		t.Fatalf("events %+v", evs)
	}
}

// A shell delete that neither the tuple nor the replica's pre-commit row can
// resolve means the replica has diverged: the deriver halts rather than
// emitting AAS_DELETED with an empty id.
func TestDeriveShellDeleteUnresolvableFails(t *testing.T) {
	d := NewDeriver(slog.Default())
	pre, post := newState(), newState()
	d.reader = func(q pgq.Querier) stateReader {
		if q.(tagged).post {
			return post
		}
		return pre
	}
	tg := cdc.TxGroup{Changes: []cdc.Change{ch("aas", cdc.Delete, "id", "9")}, Tables: map[string]bool{"aas": true}, CommitTime: time.Unix(1, 0)}
	dv, err := d.Resolve(context.Background(), tagged{}, tg)
	if err != nil {
		t.Fatal(err)
	}
	evs, err := dv.Derive(context.Background(), tagged{post: true})
	if err == nil || !strings.Contains(err.Error(), "resolves to no identifier") || !strings.Contains(err.Error(), "adapter_replica_state") {
		t.Fatalf("Derive = %+v, %v, want the divergence error naming the re-seed step", evs, err)
	}
}

// Two shells' side tables in one commit: one AasUpdated each. The shipped
// pre-replica adapter emitted only the first.
func TestDeriveTwoShellsInOneCommit(t *testing.T) {
	pre, post := newState(), newState()
	pre.bySurrogate["1"], pre.bySurrogate["2"] = "urn:a", "urn:b"
	post.shells["urn:a"], post.shells["urn:b"] = true, true
	evs := derive(t, pre, post,
		ch("asset_information", cdc.Update, "asset_information_id", "1"),
		ch("asset_information", cdc.Update, "asset_information_id", "2"),
		ch("aas_submodel_reference", cdc.Insert, "id", "9", "aas_id", "1"),
	)
	if len(evs) != 2 || evs[0].AAS.ID() != "urn:a" || evs[1].AAS.ID() != "urn:b" {
		t.Fatalf("events %+v, want one AasUpdated per shell", evs)
	}
}

// A removed submodel reference: its row is gone after the commit, but the
// replica before it still knows the shell.
func TestDeriveRemovedReferenceResolvesFromPreState(t *testing.T) {
	pre, post := newState(), newState()
	pre.row("aas_submodel_reference", "9", "1").bySurrogate["1"] = "urn:a"
	post.shells["urn:a"] = true
	evs := derive(t, pre, post, ch("aas_submodel_reference_key", cdc.Delete, "id", "3", "reference_id", "9"))
	if len(evs) != 1 || evs[0].Type != event.AasUpdated || evs[0].AAS.ID() != "urn:a" {
		t.Fatalf("events %+v", evs)
	}
}

// Keys of a reference this commit created resolve after the commit.
func TestDeriveNewReferenceKeysResolveAfterTheCommit(t *testing.T) {
	post := newState()
	post.row("aas_submodel_reference", "9", "1").bySurrogate["1"] = "urn:a"
	post.shells["urn:a"] = true
	evs := derive(t, newState(), post, ch("aas_submodel_reference_key", cdc.Insert, "id", "3", "reference_id", "9"))
	if len(evs) != 1 || evs[0].AAS.ID() != "urn:a" {
		t.Fatalf("events %+v", evs)
	}
}
