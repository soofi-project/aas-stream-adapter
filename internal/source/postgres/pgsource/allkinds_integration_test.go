//go:build integration

package pgsource

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// TestAllKindsMatchREST sends every submodel element kind and every xsd value
// type through the real path (BaSyx Go -> WAL -> replica -> reconstruction ->
// event) and compares each event field by field with BaSyx' REST answer for
// the same state. The gate fixtures only carry xs:string Properties and
// collections, which is why defects in JSON keys, temporal types and enum
// values surfaced late; this test is meant to catch the next one before a
// campaign tag. Every difference is collected and reported, not only the
// first.

// ---- event reading ---------------------------------------------------------

// eventReader reads one stream through a single drain channel for the whole
// test. Starting the source again per step, as collect does, would leave the
// earlier drains feeding channels nobody reads.
type eventReader struct {
	t     *testing.T
	src   mirror.SourceAdapter
	items <-chan mirror.StreamItem
}

func newEventReader(ctx context.Context, t *testing.T, p *Process, stream string) *eventReader {
	t.Helper()
	src, err := p.Source(stream)
	must(t, err)
	items, err := src.Start(ctx, nil)
	must(t, err)
	return &eventReader{t: t, src: src, items: items}
}

// untilQuiet reads at least min events, then keeps reading until no event
// arrived for quiet; it gives up after max. Every item is confirmed, so the
// slot can move on.
func (r *eventReader) untilQuiet(min int, quiet, max time.Duration) []event.Event {
	r.t.Helper()
	var out []event.Event
	deadline := time.After(max)
	for {
		var idle <-chan time.Time
		if len(out) >= min {
			idle = time.After(quiet)
		}
		select {
		case it, ok := <-r.items:
			if !ok {
				return out
			}
			out = append(out, it.Event)
			r.src.(mirror.CheckpointConfirmer).ConfirmCheckpoint(it.Checkpoint)
		case <-idle:
			return out
		case <-deadline:
			return out
		}
	}
}

// ---- engine health ---------------------------------------------------------

type allKindsHealth struct {
	t       *testing.T
	p       *Process
	primary *pgx.Conn
	ctx     context.Context
}

// walPosition is the primary's current WAL position. It is read before a
// write: every commit of that write ends after it, while a position read
// after the write may never be reached when nothing commits afterwards.
func (h allKindsHealth) walPosition() pglogrepl.LSN {
	h.t.Helper()
	var s string
	must(h.t, h.primary.QueryRow(h.ctx, `SELECT pg_current_wal_lsn()::text`).Scan(&s))
	lsn, err := pglogrepl.ParseLSN(s)
	must(h.t, err)
	return lsn
}

// check asserts that the engine runs and applied the step's write.
func (h allKindsHealth) check(step string, before pglogrepl.LSN) {
	h.t.Helper()
	itest.Eventually(h.t, 60*time.Second, func() error {
		if err := h.p.Err(); err != nil {
			return fmt.Errorf("%s: engine stopped: %w", step, err)
		}
		if a := h.p.engine.Applied(); a <= before {
			return fmt.Errorf("%s: engine applied %s, not past %s", step, a, before)
		}
		return nil
	})
}

// slotConfirmed asserts that the slot confirmed past before. It is checked
// once at the end, not per step: the streamer reports the confirmed position
// only with a message more than 10 s after its last report or on a keepalive
// that asks for a reply, which an idle primary sends every
// wal_sender_timeout/2 (30 s by default). Per step that added ~30 s each.
func (h allKindsHealth) slotConfirmed(before pglogrepl.LSN) {
	h.t.Helper()
	itest.Eventually(h.t, 90*time.Second, func() error {
		step := "slot"
		var s *string
		if err := h.primary.QueryRow(h.ctx,
			`SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1`, allKindsSlot).Scan(&s); err != nil {
			return fmt.Errorf("%s: read slot: %w", step, err)
		}
		if s == nil {
			return fmt.Errorf("%s: slot has no confirmed_flush_lsn", step)
		}
		c, err := pglogrepl.ParseLSN(*s)
		if err != nil {
			return err
		}
		if c <= before {
			return fmt.Errorf("%s: slot confirmed %s, not past %s", step, c, before)
		}
		return nil
	})
}

// ---- comparison ------------------------------------------------------------

// unorderedKey reports whether the array under key is compared by idShort
// rather than by position. Only a submodel's top-level elements are: BaSyx
// pages them by idshort_path, the event follows position. Children
// (collection and list value, statements, annotations) BaSyx orders by
// position, as the event does, so they are compared in order — that is what
// makes the position swap of the PUT step visible.
func unorderedKey(_ map[string]any, key string) bool {
	return key == "submodelElements"
}

// byIDShort indexes a set of elements by idShort; ok is false if one has none.
func byIDShort(v []any) (map[string]any, bool) {
	out := map[string]any{}
	for _, e := range v {
		m, ok := e.(map[string]any)
		if !ok {
			return nil, false
		}
		id, ok := m["idShort"].(string)
		if !ok {
			return nil, false
		}
		out[id] = m
	}
	return out, true
}

func render(v any) string {
	if v == nil {
		return "<absent>"
	}
	b, _ := json.Marshal(v)
	s := string(b)
	if len(s) > 300 {
		s = s[:300] + "…"
	}
	return s
}

// basyxDropsMessageBroker exempts exactly one known BaSyx Go defect: its REST
// API never returns a BasicEventElement's messageBroker. The column holds the
// Reference that was written, but the read path decodes the JSON object into
// a sql.NullString (internal/common/model/transactionObjects.go, still in
// v1.1.6), which leaves it invalid, so buildBasicEventElement never sets it.
// The adapter embeds that read path with the defect patched
// (scripts/vendor-basyx/patches/0001-bee-message-broker-jsonb.patch), so the
// event carries the written Reference, which is the correct value. The
// exemption holds only when the event has the broker: an event that loses it
// as well is a difference, not the known defect.
func basyxDropsMessageBroker(restParent map[string]any, key string, got, want any) bool {
	return key == "messageBroker" && got != nil && want == nil && restParent != nil &&
		restParent["modelType"] == "BasicEventElement"
}

// diffJSON appends one line per difference between got (event) and want
// (REST): JSON path, event value, REST value.
func diffJSON(path string, got, want any, parent map[string]any, key string, out *[]string) {
	if reflect.DeepEqual(got, want) || basyxDropsMessageBroker(parent, key, got, want) {
		return
	}
	switch w := want.(type) {
	case map[string]any:
		g, ok := got.(map[string]any)
		if !ok {
			break
		}
		keys := map[string]bool{}
		for k := range g {
			keys[k] = true
		}
		for k := range w {
			keys[k] = true
		}
		sorted := make([]string, 0, len(keys))
		for k := range keys {
			sorted = append(sorted, k)
		}
		sort.Strings(sorted)
		for _, k := range sorted {
			diffJSON(path+"."+k, g[k], w[k], w, k, out)
		}
		return
	case []any:
		g, ok := got.([]any)
		if !ok {
			break
		}
		if parent != nil && unorderedKey(parent, key) {
			gm, gok := byIDShort(g)
			wm, wok := byIDShort(w)
			if gok && wok {
				ids := map[string]bool{}
				for k := range gm {
					ids[k] = true
				}
				for k := range wm {
					ids[k] = true
				}
				sorted := make([]string, 0, len(ids))
				for k := range ids {
					sorted = append(sorted, k)
				}
				sort.Strings(sorted)
				for _, id := range sorted {
					diffJSON(fmt.Sprintf("%s[%s]", path, id), gm[id], wm[id], nil, "", out)
				}
				return
			}
		}
		if len(g) != len(w) {
			*out = append(*out, fmt.Sprintf("%s: length event %d, REST %d", path, len(g), len(w)))
		}
		for i := 0; i < len(g) && i < len(w); i++ {
			diffJSON(fmt.Sprintf("%s[%d]", path, i), g[i], w[i], nil, "", out)
		}
		return
	}
	*out = append(*out, fmt.Sprintf("%s: event %s, REST %s", path, render(got), render(want)))
}

// comparer compares events with REST and collects every difference.
type comparer struct {
	t     *testing.T
	api   *itest.BasyxGoAPI
	diffs []string
}

func (c *comparer) rest(raw json.RawMessage, err error) any {
	c.t.Helper()
	must(c.t, err)
	var v any
	must(c.t, json.Unmarshal(raw, &v))
	return v
}

// submodel compares an event's submodel with GET /submodels/{id}.
func (c *comparer) submodel(step string, ev *event.SubmodelEvent) {
	c.t.Helper()
	got, err := jsonization.ToJsonable(ev.Submodel)
	if err != nil {
		c.diffs = append(c.diffs, fmt.Sprintf("%s: event submodel does not serialize: %v", step, err))
		return
	}
	want := c.rest(c.api.GetSubmodelWithBlobValues(ev.Submodel.ID()))
	diffJSON(step+" "+ev.Submodel.ID(), jsonRoundTrip(c.t, got), want, nil, "", &c.diffs)
}

// element compares an element (from an event or a submodel event's
// submodel) with GET …/submodel-elements/{path}.
func (c *comparer) element(step, smID, path string, got any) {
	c.t.Helper()
	want := c.rest(c.api.GetElementWithBlobValues(smID, path))
	diffJSON(step+" "+smID+"/"+path, jsonRoundTrip(c.t, got), want, nil, "", &c.diffs)
}

// event compares whatever an event carries with REST.
func (c *comparer) event(step string, e event.Event) {
	c.t.Helper()
	ev, ok := e.(*event.SubmodelEvent)
	if !ok {
		c.diffs = append(c.diffs, fmt.Sprintf("%s: unexpected event %T", step, e))
		return
	}
	switch {
	case ev.Type == event.SmeDeleted || ev.Type == event.SmDeleted:
		// Nothing to compare: the element is gone on both sides.
	case ev.Submodel != nil:
		c.submodel(step, ev)
	case ev.Element != nil:
		got, err := jsonization.ToJsonable(ev.Element)
		if err != nil {
			c.diffs = append(c.diffs, fmt.Sprintf("%s: event element does not serialize: %v", step, err))
			return
		}
		c.element(step, ev.SubmodelID, ev.ElementIDShortPath, got)
	default:
		c.diffs = append(c.diffs, fmt.Sprintf("%s: %s event without content", step, ev.ChangeType()))
	}
}

func (c *comparer) report() {
	c.t.Helper()
	if len(c.diffs) > 0 {
		c.t.Errorf("%d differences between events and REST:\n  %s", len(c.diffs), strings.Join(c.diffs, "\n  "))
	}
}

// ---- the test --------------------------------------------------------------

// Run it with a timeout above go test's default of 10 minutes:
//
//	go test -tags integration -timeout 30m -run TestAllKindsMatchREST ./internal/source/postgres/pgsource/ -v
func TestAllKindsMatchREST(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	st := itest.StartBasyxGoStack(ctx, t)

	p, err := Open(ctx, Config{
		PrimaryURI: st.Primary.QueryURI, ReplicaURI: st.ReplicaURI, Slot: allKindsSlot,
		Streams: gateStreams(gateLogger()), Logger: gateLogger(),
	})
	must(t, err)
	t.Cleanup(p.Close)

	primary, err := pgx.Connect(ctx, st.Primary.QueryURI)
	must(t, err)
	t.Cleanup(func() { primary.Close(context.Background()) })
	health := allKindsHealth{t: t, p: p, primary: primary, ctx: ctx}
	cmp := &comparer{t: t, api: st.API}
	defer cmp.report()
	rd := newEventReader(ctx, t, p, "submodel")

	const quiet, max = 2 * time.Second, 60 * time.Second
	start := health.walPosition()

	// 1. Create. If BaSyx rejects the fixture, find the rejected elements
	// one by one, so the run names every culprit at once.
	before := health.walPosition()
	if err := st.API.CreateSubmodel(allKindsSubmodel()); err != nil {
		probeRejectedElements(t, st.API)
		t.Fatalf("create %s: %v", allKindsSM, err)
	}
	evs := rd.untilQuiet(1, quiet, max)
	health.check("create", before)
	if len(evs) != 1 || evs[0].ChangeType() != "SM_CREATED" {
		t.Fatalf("create: got %v, want one SM_CREATED", describeAll(t, evs))
	}
	cmp.event("create", evs[0])
	// The element read path of BaSyx (GET …/submodel-elements/{path}) is a
	// different query than the submodel read; compare each element with it.
	if sm := evs[0].(*event.SubmodelEvent).Submodel; sm != nil {
		for _, e := range sm.SubmodelElements() {
			got, err := jsonization.ToJsonable(e)
			must(t, err)
			cmp.element("create/element", allKindsSM, deref(e.IDShort()), got)
		}
	}

	// The floating-point specials, on their own.
	before = health.walPosition()
	if err := st.API.CreateSubmodel(specialSubmodel()); err != nil {
		t.Errorf("create %s (INF, NaN): %v", allKindsSpecial, err)
	} else {
		evs := rd.untilQuiet(1, quiet, max)
		health.check("create special", before)
		for _, e := range evs {
			cmp.event("create special", e)
		}
	}

	// 2. PATCH $value on every Property and both Ranges: the update path of
	// the detail tables, one type at a time.
	patch := func(step, path string, value any) {
		t.Helper()
		before := health.walPosition()
		if err := st.API.PatchValue(allKindsSM, path, value); err != nil {
			t.Errorf("%s: %v", step, err)
			return
		}
		evs := rd.untilQuiet(1, quiet, max)
		health.check(step, before)
		if len(evs) == 0 {
			t.Errorf("%s: no event", step)
		}
		for _, e := range evs {
			cmp.event(step, e)
		}
	}
	for _, v := range allXSDValues {
		patch("patch "+propIDShort(v.typ), propIDShort(v.typ), v.patch)
	}
	patch("patch RangeNum", "RangeNum", map[string]any{"min": "-1000001.75", "max": "123456789012345678.5"})
	patch("patch RangeTemporal", "RangeTemporal", map[string]any{"min": "2023-03-03T03:03:03.3-03:00", "max": "2023-04-04T04:04:04Z"})
	// A child of a statement and of an annotation: the event is the root
	// element, rebuilt with its children.
	patch("patch EntitySelf.StmtProp", "EntitySelf.StmtProp", "-1000001.25")
	patch("patch ARE.AnnInt", "ARE.AnnInt", "-42")

	// 3. PUT the submodel with changed values, two collection children
	// swapped, one element added and one removed: BaSyx 1.1.5 reconciles in
	// place, which runs the deferred-constraint path of the replica apply.
	sm := allKindsPutSubmodel()
	before = health.walPosition()
	must(t, st.API.PutSubmodel(allKindsSM, sm))
	evs = rd.untilQuiet(1, quiet, max)
	health.check("put", before)
	t.Logf("put: %s", strings.Join(describeAll(t, evs), "; "))
	if len(evs) == 0 {
		t.Errorf("put: no event")
	}
	// Deletes carry nothing to compare; without a submodel event the
	// removed and the added element must each have their own event.
	seen := map[string]bool{}
	for _, e := range evs {
		cmp.event("put", e)
		if ev, ok := e.(*event.SubmodelEvent); ok {
			seen[ev.ChangeType()+" "+ev.ElementIDShortPath] = true
			if ev.Submodel != nil {
				seen["submodel"] = true
			}
		}
	}
	if !seen["submodel"] {
		for _, want := range []string{"SME_DELETED Cap", "SME_CREATED Added"} {
			if !seen[want] {
				t.Errorf("put: no %s event: %v", want, describeAll(t, evs))
			}
		}
	}
	health.slotConfirmed(start)
}

// probeRejectedElements posts each element of the main fixture into an empty
// scratch submodel and reports the ones BaSyx rejects.
func probeRejectedElements(t *testing.T, api *itest.BasyxGoAPI) {
	t.Helper()
	if err := api.CreateSubmodel(map[string]any{"modelType": "Submodel", "id": allKindsProbe, "idShort": "Probe"}); err != nil {
		t.Logf("probe: create scratch submodel: %v", err)
		return
	}
	for _, e := range allKindsElements() {
		m := e.(map[string]any)
		if err := api.CreateElement(allKindsProbe, "", m); err != nil {
			t.Errorf("BaSyx rejects element %v: %v", m["idShort"], err)
		}
	}
}
