package mirror

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// fakeSelector is a set of named sinks selected by BrokerRef. A key it does
// not map, and the empty key, select the default sink. It records the keys
// Run asked for. Its own Publish and PublishTo must never be called: Run
// publishes on the selected sink, so a call here means an event bypassed the
// selection.
type fakeSelector struct {
	t     *testing.T
	sinks map[string]Publisher // by sink name
	byKey map[string]string    // broker key -> sink name
	def   string
	asked []string
}

func (s *fakeSelector) Name() string { return "selector" }

func (s *fakeSelector) Select(brokerRef string) (string, Publisher) {
	s.asked = append(s.asked, brokerRef)
	name, ok := s.byKey[brokerRef]
	if !ok {
		name = s.def
	}
	return name, s.sinks[name]
}

func (s *fakeSelector) Publish(context.Context, event.Event, event.Envelope) error {
	s.t.Errorf("Run called the selector's own Publish instead of the selected sink")
	return nil
}

func (s *fakeSelector) PublishTo(context.Context, string, event.Event, event.Envelope) error {
	s.t.Errorf("Run called the selector's own PublishTo instead of the selected sink")
	return nil
}

func (s *fakeSelector) Close() error { return nil }

var (
	_ SinkSelector   = (*fakeSelector)(nil)
	_ TopicPublisher = (*fakeSelector)(nil)
)

// brokerRouter expands every event into the given outgoing events, each with
// its own BrokerRef and Topic.
type brokerRouter struct{ outs []RoutedEvent }

func (r brokerRouter) Route(_ context.Context, ev event.Event) ([]RoutedEvent, error) {
	res := make([]RoutedEvent, len(r.outs))
	for i, o := range r.outs {
		o.Event = ev
		res[i] = o
	}
	return res, nil
}

// Each event goes to the sink its BrokerRef selects, with PublishTo on that
// sink for its topic; the empty and an unmapped key go to the default. The
// publish spans name the sink, the store span does not.
func TestRunPublishesOnSelectedSink(t *testing.T) {
	a, def := &recordingTopicPublisher{}, &recordingTopicPublisher{}
	sel := &fakeSelector{t: t,
		sinks: map[string]Publisher{"a": a, "default": def},
		byKey: map[string]string{"key-a": "a"},
		def:   "default",
	}
	router := brokerRouter{outs: []RoutedEvent{
		{BrokerRef: "key-a", Topic: "t/a"},
		{BrokerRef: "", Topic: "t/none"},
		{BrokerRef: "key-unmapped", Topic: "t/unmapped"},
	}}
	src := &scriptedSource{items: []StreamItem{{Event: ev("SM_UPDATED"), Checkpoint: Checkpoint("cp-1"), CommitID: "7"}}}
	spans := &recordingSpans{}
	store := &memStore{}

	if err := Run(context.Background(), src, router, sel, store, spans); !errors.Is(err, ErrSourceTerminated) {
		t.Fatalf("Run = %v, want ErrSourceTerminated", err)
	}
	if !equalStrings(sel.asked, []string{"key-a", "", "key-unmapped"}) {
		t.Errorf("Select asked for %q, want [key-a \"\" key-unmapped]", sel.asked)
	}
	if !equalStrings(a.topics, []string{"t/a"}) {
		t.Errorf("sink a topics = %v, want [t/a]", a.topics)
	}
	if !equalStrings(def.topics, []string{"t/none", "t/unmapped"}) {
		t.Errorf("default sink topics = %v, want [t/none t/unmapped]", def.topics)
	}
	if !equalStrings(a.commitIDs, []string{"7"}) || !equalStrings(def.commitIDs, []string{"7", "7"}) {
		t.Errorf("commit ids a=%v default=%v, want the item's commit id on every event", a.commitIDs, def.commitIDs)
	}
	var sinks []string
	for _, s := range spans.spans {
		sinks = append(sinks, string(s.Name)+":"+s.Sink)
	}
	want := []string{"publish:a", "publish:default", "publish:default", "store:"}
	if !equalStrings(sinks, want) {
		t.Errorf("spans = %v, want %v", sinks, want)
	}
	if got := cpStrings(store.stored); !equalStrings(got, []string{"cp-1"}) {
		t.Errorf("stored = %v, want [cp-1]", got)
	}
}

// Whether a topic is honored depends on the selected sink, not on the
// selector: a sink without PublishTo gets the event via Publish.
func TestRunSelectedSinkWithoutTopicsUsesPublish(t *testing.T) {
	a := &recordingPublisher{}
	sel := &fakeSelector{t: t,
		sinks: map[string]Publisher{"a": a, "default": &recordingTopicPublisher{}},
		byKey: map[string]string{"key-a": "a"},
		def:   "default",
	}
	router := brokerRouter{outs: []RoutedEvent{{BrokerRef: "key-a", Topic: "t/a"}}}
	src := &scriptedSource{items: []StreamItem{{Event: ev("SM_UPDATED"), Checkpoint: Checkpoint("cp-1")}}}

	if err := Run(context.Background(), src, router, sel, &memStore{}, nil); !errors.Is(err, ErrSourceTerminated) {
		t.Fatalf("Run = %v, want ErrSourceTerminated", err)
	}
	if got := changeTypes(a.published); !equalStrings(got, []string{"SM_UPDATED"}) {
		t.Errorf("sink a published %v, want [SM_UPDATED]", got)
	}
}

// A plain publisher is the only sink: BrokerRef is not consulted, the topic
// still is, and the span carries no sink.
func TestRunPlainPublisherIgnoresBrokerRef(t *testing.T) {
	pub := &recordingTopicPublisher{}
	router := brokerRouter{outs: []RoutedEvent{{BrokerRef: "key-a", Topic: "t/a"}}}
	src := &scriptedSource{items: []StreamItem{{Event: ev("SM_UPDATED"), Checkpoint: Checkpoint("cp-1")}}}
	spans := &recordingSpans{}

	if err := Run(context.Background(), src, router, pub, &memStore{}, spans); !errors.Is(err, ErrSourceTerminated) {
		t.Fatalf("Run = %v, want ErrSourceTerminated", err)
	}
	if !equalStrings(pub.topics, []string{"t/a"}) {
		t.Errorf("topics = %v, want [t/a]", pub.topics)
	}
	for _, s := range spans.spans {
		if s.Sink != "" {
			t.Errorf("span %s has sink %q, want none with a single publisher", s.Name, s.Sink)
		}
	}
}

// A failed publish on a selected sink names the sink and keeps the cause.
func TestRunPublishErrorNamesSink(t *testing.T) {
	sel := &fakeSelector{t: t,
		sinks: map[string]Publisher{"a": &recordingPublisher{failAt: 1}, "default": &recordingPublisher{}},
		byKey: map[string]string{"key-a": "a"},
		def:   "default",
	}
	router := brokerRouter{outs: []RoutedEvent{{BrokerRef: "key-a"}}}
	src := &scriptedSource{items: []StreamItem{{Event: ev("SM_UPDATED"), Checkpoint: Checkpoint("cp-1")}}}
	store := &memStore{}

	err := Run(context.Background(), src, router, sel, store, nil)
	if !errors.Is(err, errPublish) {
		t.Fatalf("Run = %v, want errPublish", err)
	}
	if !strings.Contains(err.Error(), "sink a") {
		t.Errorf("error %q does not name sink a", err)
	}
	if len(store.stored) != 0 {
		t.Errorf("stored = %v after a failed publish, want nothing", cpStrings(store.stored))
	}
}

// An oversize event names the routed topic and the sink, once.
func TestRunOversizeNamesSelectedSink(t *testing.T) {
	sel := &fakeSelector{t: t,
		sinks: map[string]Publisher{"a": &oversizeTopicPublisher{}, "default": &recordingPublisher{}},
		byKey: map[string]string{"key-a": "a"},
		def:   "default",
	}
	router := brokerRouter{outs: []RoutedEvent{{BrokerRef: "key-a", Topic: "bee/topic"}}}
	src := &scriptedSource{items: []StreamItem{{Event: ev("SM_UPDATED"), Checkpoint: Checkpoint("cp-1"), CommitID: "7"}}}

	err := Run(context.Background(), src, router, sel, &memStore{}, nil)
	if !errors.Is(err, ErrEventTooLarge) {
		t.Fatalf("Run = %v, want ErrEventTooLarge", err)
	}
	if !strings.Contains(err.Error(), "to bee/topic on sink a ") {
		t.Errorf("error %q does not name topic and sink", err)
	}
	if strings.Count(err.Error(), "sink a") != 1 {
		t.Errorf("error %q names the sink more than once", err)
	}
}

// One commit, two sinks: A accepts its event, B fails. The checkpoint stays,
// and after the restart A sees the event again and B gets it once: the item
// is stored only when every sink it went to has confirmed.
func TestRunPartialSinkFailureRedeliversItem(t *testing.T) {
	log := makeLog("EV1")
	store := &crashStore{}
	a, b := &recordingPublisher{}, &recordingPublisher{failAt: 1}
	newSel := func() *fakeSelector {
		return &fakeSelector{t: t,
			sinks: map[string]Publisher{"a": a, "b": b},
			byKey: map[string]string{"key-a": "a", "key-b": "b"},
			def:   "a",
		}
	}
	router := brokerRouter{outs: []RoutedEvent{{BrokerRef: "key-a"}, {BrokerRef: "key-b"}}}

	err := Run(context.Background(), &resumableSource{log: log}, router, newSel(), store, nil)
	if !errors.Is(err, errPublish) {
		t.Fatalf("first run = %v, want errPublish", err)
	}
	if store.current != nil {
		t.Fatalf("checkpoint = %q after B failed, want none", string(store.current))
	}
	if len(a.published) != 1 || len(b.published) != 0 {
		t.Fatalf("first run: a got %d, b got %d events, want 1 and 0", len(a.published), len(b.published))
	}

	b.failAt = 0
	if err := Run(context.Background(), &resumableSource{log: log}, router, newSel(), store, nil); !errors.Is(err, ErrSourceTerminated) {
		t.Fatalf("second run = %v, want ErrSourceTerminated", err)
	}
	if got := changeTypes(a.published); !equalStrings(got, []string{"EV1", "EV1"}) {
		t.Errorf("a published %v across both runs, want [EV1 EV1] (one redelivery)", got)
	}
	if got := changeTypes(b.published); !equalStrings(got, []string{"EV1"}) {
		t.Errorf("b published %v, want [EV1]", got)
	}
	if string(store.current) != "cp-1" {
		t.Errorf("checkpoint = %q, want cp-1", string(store.current))
	}
}

// confirmingBrokerRouter is a brokerRouter that records ConfirmRouted calls.
type confirmingBrokerRouter struct {
	brokerRouter
	confirmed []string
}

func (r *confirmingBrokerRouter) ConfirmRouted(commitID string) {
	r.confirmed = append(r.confirmed, commitID)
}

// checkpointConfirmingSource is a resumableSource that records ConfirmCheckpoint calls.
type checkpointConfirmingSource struct {
	resumableSource
	confirmed []Checkpoint
}

func (s *checkpointConfirmingSource) ConfirmCheckpoint(cp Checkpoint) {
	s.confirmed = append(s.confirmed, cp)
}

// A partial sink failure confirms nothing: neither the routed commit nor the
// checkpoint, so no waiter is released for an item that will be redelivered.
func TestRunPartialSinkFailureConfirmsNothing(t *testing.T) {
	a, b := &recordingPublisher{}, &recordingPublisher{failAt: 1}
	sel := &fakeSelector{t: t,
		sinks: map[string]Publisher{"a": a, "b": b},
		byKey: map[string]string{"key-a": "a", "key-b": "b"},
		def:   "a",
	}
	log := makeLog("EV1")
	log[0].CommitID = "7"
	router := &confirmingBrokerRouter{brokerRouter: brokerRouter{outs: []RoutedEvent{{BrokerRef: "key-a"}, {BrokerRef: "key-b"}}}}
	src := &checkpointConfirmingSource{resumableSource: resumableSource{log: log}}

	if err := Run(context.Background(), src, router, sel, &crashStore{}, nil); !errors.Is(err, errPublish) {
		t.Fatalf("Run = %v, want errPublish", err)
	}
	if len(router.confirmed) != 0 || len(src.confirmed) != 0 {
		t.Errorf("confirmed routed %v, checkpoints %v after B failed, want none", router.confirmed, cpStrings(src.confirmed))
	}
}

// cancellingPublisher cancels the pipeline's context and fails, as a publish
// interrupted by SIGTERM does.
type cancellingPublisher struct {
	recordingPublisher
	cancel context.CancelFunc
}

func (p *cancellingPublisher) Publish(ctx context.Context, ev event.Event, env event.Envelope) error {
	p.cancel()
	return context.Canceled
}

// A shutdown during a publish on a selected sink is a clean stop, not an
// error, as with a single publisher.
func TestRunSelectedSinkShutdownIsClean(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sel := &fakeSelector{t: t,
		sinks: map[string]Publisher{"a": &cancellingPublisher{cancel: cancel}},
		def:   "a",
	}
	router := brokerRouter{outs: []RoutedEvent{{}}}
	src := &scriptedSource{items: []StreamItem{{Event: ev("SM_UPDATED"), Checkpoint: Checkpoint("cp-1")}}}
	store := &memStore{}

	if err := Run(ctx, src, router, sel, store, nil); err != nil {
		t.Errorf("Run = %v after shutdown, want nil", err)
	}
	if len(store.stored) != 0 {
		t.Errorf("stored = %v, want nothing", cpStrings(store.stored))
	}
}
