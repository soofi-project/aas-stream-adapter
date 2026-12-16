//go:build integration

package pgsource

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	aastypes "github.com/FriedJannik/aas-go-sdk/types"
	"github.com/jackc/pgx/v5"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	pgAAS "github.com/soofi-project/aas-stream-adapter/internal/source/postgres/aas"
	pgCD "github.com/soofi-project/aas-stream-adapter/internal/source/postgres/conceptdescription"
	pgSubmodel "github.com/soofi-project/aas-stream-adapter/internal/source/postgres/submodel"
)

// The gate for the replica: "the database moved on". Every operation is
// committed on the primary before the engine processes the first of them, so
// a source that reads content or identity back from the primary sees the
// final state for all of them. The replica must give each event the state of
// its own commit; the live mode, which reads the primary, must not.

const (
	gateSM   = "urn:gate:sm"
	gateSM2  = "urn:gate:sm2"
	gateAAS  = "urn:gate:aas"
	gateCD   = "urn:gate:cd"
	gateSlot = "gate_replica"
)

func gateLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// gateStreams are the adapter's three entity streams in one process.
func gateStreams(log *slog.Logger) []Stream {
	return []Stream{
		{Name: "submodel", SourceName: pgSubmodel.SourceName, Deriver: pgSubmodel.NewDeriver(false, log), ReplicaIdentityFull: pgSubmodel.ReplicaIdentityFullTables},
		{Name: "aas", SourceName: pgAAS.SourceName, Deriver: pgAAS.NewDeriver(log), ReplicaIdentityFull: pgAAS.ReplicaIdentityFullTables},
		{Name: "cd", SourceName: pgCD.SourceName, Deriver: pgCD.NewDeriver(log)},
	}
}

// runBacklog creates the initial state, opens the process (seeding the
// replica and creating the slot), then commits the whole operation sequence
// before any drain starts.
func runBacklog(ctx context.Context, t *testing.T, live bool) (*Process, itest.BasyxGoStack) {
	t.Helper()
	streams := gateStreams(gateLogger())
	// As wired in production (wiring.pgStream): live mode reads the primary
	// as it is now, where a later delete may have removed a submodel.
	streams[0].Deriver.(*pgSubmodel.Deriver).ReadsLive = live
	return runBacklogWith(ctx, t, live, streams)
}

// runBacklogWith is runBacklog with the given streams.
func runBacklogWith(ctx context.Context, t *testing.T, live bool, streams []Stream) (*Process, itest.BasyxGoStack) {
	t.Helper()
	st := itest.StartBasyxGoStack(ctx, t)
	api := st.API
	must(t, api.CreateSubmodel(itest.GoSubmodelWithCollection(gateSM, "Coll", "a1", "b1")))
	must(t, api.CreateShell(itest.GoShell(gateAAS)))
	must(t, api.CreateConceptDescription(itest.GoConceptDescription(gateCD)))

	p, err := Open(ctx, Config{
		PrimaryURI: st.Primary.QueryURI, ReplicaURI: st.ReplicaURI, Slot: gateSlot,
		Live: live, Streams: streams, Logger: gateLogger(),
	})
	must(t, err)
	t.Cleanup(p.Close)

	shell := itest.GoShell(gateAAS)
	shell["idShort"] = "renamedShell"
	cd := itest.GoConceptDescription(gateCD)
	cd["idShort"] = "renamedCD"
	for _, op := range []struct {
		name string
		do   func() error
	}{
		{"1 patch Coll.a1", func() error { return api.PatchValue(gateSM, "Coll.a1", "p1") }},
		{"2 rename children", func() error { return api.PutElement(gateSM, "Coll", itest.GoCollection("Coll", "a2", "b2")) }},
		{"3 patch Coll.a2", func() error { return api.PatchValue(gateSM, "Coll.a2", "p2") }},
		{"4 patch top", func() error { return api.PatchValue(gateSM, "top", "t1") }},
		{"5 delete Coll.b2", func() error { return api.DeleteElement(gateSM, "Coll.b2") }},
		{"6 delete top", func() error { return api.DeleteElement(gateSM, "top") }},
		{"7 create sm2", func() error { return api.CreateSubmodel(itest.GoSubmodelWithCollection(gateSM2, "Coll2", "x2")) }},
		{"8 patch sm2", func() error { return api.PatchValue(gateSM2, "Coll2.x2", "x1") }},
		{"9 delete sm2", func() error { return api.DeleteSubmodel(gateSM2) }},
		{"10 put shell", func() error { return api.PutShell(gateAAS, shell) }},
		{"11 delete shell", func() error { return api.DeleteShell(gateAAS) }},
		{"12 put cd", func() error { return api.PutConceptDescription(gateCD, cd) }},
		{"13 delete cd", func() error { return api.DeleteConceptDescription(gateCD) }},
	} {
		if err := op.do(); err != nil {
			t.Fatalf("%s: %v", op.name, err)
		}
	}
	return p, st
}

// collect drains want events from stream, or stops early if the engine
// fails; it returns what arrived.
func collect(ctx context.Context, t *testing.T, p *Process, stream string, want int) []event.Event {
	t.Helper()
	src, err := p.Source(stream)
	must(t, err)
	items, err := src.Start(ctx, nil)
	must(t, err)
	var out []event.Event
	deadline := time.After(60 * time.Second)
	for len(out) < want {
		select {
		case it, ok := <-items:
			if !ok {
				return out
			}
			out = append(out, it.Event)
			src.(mirror.CheckpointConfirmer).ConfirmCheckpoint(it.Checkpoint)
		case <-deadline:
			return out
		}
	}
	return out
}

// children returns a collection's child idShort -> value, in order.
func children(t *testing.T, e aastypes.ISubmodelElement) string {
	t.Helper()
	m, err := jsonization.ToJsonable(e)
	must(t, err)
	vals, _ := m["value"].([]any)
	var parts []string
	for _, v := range vals {
		c := v.(map[string]any)
		parts = append(parts, fmt.Sprintf("%v=%v", c["idShort"], c["value"]))
	}
	return strings.Join(parts, ",")
}

func value(t *testing.T, e aastypes.ISubmodelElement) string {
	t.Helper()
	m, err := jsonization.ToJsonable(e)
	must(t, err)
	return fmt.Sprint(m["value"])
}

// describe renders an event as "TYPE path content" for comparison.
func describe(t *testing.T, e event.Event) string {
	t.Helper()
	switch ev := e.(type) {
	case *event.SubmodelEvent:
		switch {
		case ev.Element != nil && ev.Element.ModelType() == aastypes.ModelTypeSubmodelElementCollection:
			return fmt.Sprintf("%s %s/%s [%s]", ev.ChangeType(), ev.SubmodelID, ev.ElementIDShortPath, children(t, ev.Element))
		case ev.Element != nil:
			return fmt.Sprintf("%s %s/%s %s", ev.ChangeType(), ev.SubmodelID, ev.ElementIDShortPath, value(t, ev.Element))
		case ev.ElementIDShortPath != "":
			return fmt.Sprintf("%s %s/%s", ev.ChangeType(), ev.SubmodelID, ev.ElementIDShortPath)
		default:
			return fmt.Sprintf("%s %s", ev.ChangeType(), ev.Submodel.ID())
		}
	case *event.AasEvent:
		return fmt.Sprintf("%s %s %s", ev.ChangeType(), ev.AAS.ID(), deref(ev.AAS.IDShort()))
	case *event.ConceptDescriptionEvent:
		return fmt.Sprintf("%s %s %s", ev.ChangeType(), ev.ConceptDescription.ID(), deref(ev.ConceptDescription.IDShort()))
	}
	return fmt.Sprintf("%T", e)
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// The expected events, each with the state of its own commit. Each change is
// reported at the element that changed, so the renaming PUT of op 2 is four
// events of one commit: the old children deleted, the new ones created.
var (
	wantSubmodel = []string{
		"SME_UPDATED urn:gate:sm/Coll.a1 p1",
		"SME_DELETED urn:gate:sm/Coll.a1",
		"SME_DELETED urn:gate:sm/Coll.b1",
		"SME_CREATED urn:gate:sm/Coll.a2 v-a2",
		"SME_CREATED urn:gate:sm/Coll.b2 v-b2",
		"SME_UPDATED urn:gate:sm/Coll.a2 p2",
		"SME_UPDATED urn:gate:sm/top t1",
		"SME_DELETED urn:gate:sm/Coll.b2",
		"SME_DELETED urn:gate:sm/top",
		"SM_CREATED urn:gate:sm2",
		"SME_UPDATED urn:gate:sm2/Coll2.x2 x1",
		"SM_DELETED urn:gate:sm2",
	}
	wantAAS = []string{"AAS_UPDATED urn:gate:aas renamedShell", "AAS_DELETED urn:gate:aas "}
	wantCD  = []string{"CD_UPDATED urn:gate:cd renamedCD", "CD_DELETED urn:gate:cd "}
)

func describeAll(t *testing.T, evs []event.Event) []string {
	out := make([]string, len(evs))
	for i, e := range evs {
		out[i] = describe(t, e)
	}
	return out
}

func TestGateDatabaseMovedOn(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	p, st := runBacklog(ctx, t, false)

	for _, c := range []struct {
		stream string
		want   []string
	}{{"submodel", wantSubmodel}, {"aas", wantAAS}, {"cd", wantCD}} {
		got := describeAll(t, collect(ctx, t, p, c.stream, len(c.want)))
		if strings.Join(got, "\n") != strings.Join(c.want, "\n") {
			t.Errorf("stream %s:\n got\n  %s\nwant\n  %s", c.stream, strings.Join(got, "\n  "), strings.Join(c.want, "\n  "))
		}
	}
	if err := p.Err(); err != nil {
		t.Fatalf("engine failed: %v", err)
	}
	// The backlog was waiting when the engine started, so it went through in
	// batches: the per-commit states above held inside a shared transaction.
	if n := p.engine.LargestBatch(); n < 2 {
		t.Fatalf("largest batch %d: the backlog was not batched, so batching is untested", n)
	}
	t.Logf("largest batch: %d commits", p.engine.LargestBatch())

	// A TRUNCATE carries no rows to derive from: it empties the replica and
	// produces no events, and the engine keeps going instead of failing on
	// it at every redelivery.
	primary, err := pgx.Connect(ctx, st.Primary.QueryURI)
	must(t, err)
	defer primary.Close(context.Background())
	before := p.engine.Applied()
	_, err = primary.Exec(ctx, `TRUNCATE submodel, aas, concept_description CASCADE`)
	must(t, err)
	itest.Eventually(t, 30*time.Second, func() error {
		if err := p.Err(); err != nil {
			return fmt.Errorf("engine stopped on the TRUNCATE: %w", err)
		}
		if p.engine.Applied() <= before {
			return fmt.Errorf("TRUNCATE not applied yet")
		}
		return nil
	})
	if err := p.Err(); err != nil {
		t.Fatalf("engine stopped on the TRUNCATE: %v", err)
	}
}

// TestGateLiveModeShowsTheDefect is the contrast: the same backlog read live
// from the primary publishes the final state, or fails outright on the
// submodel that is gone — the crash loop the replica removes.
func TestGateLiveModeShowsTheDefect(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	p, _ := runBacklog(ctx, t, true)

	got := describeAll(t, collect(ctx, t, p, "submodel", len(wantSubmodel)))
	if strings.Join(got, "\n") == strings.Join(wantSubmodel, "\n") {
		t.Fatal("live mode produced the replica's correct events — the contrast arm would measure nothing")
	}
	t.Logf("live mode, as expected wrong:\n  %s\nengine error: %v", strings.Join(got, "\n  "), p.Err())
}
