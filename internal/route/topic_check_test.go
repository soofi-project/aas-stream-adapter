package route

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// rejectTopic is a ValidTopic that rejects exactly one topic and records the
// broker keys it was asked about.
func rejectTopic(bad string, asked *[]string) func(brokerKey, topic string) error {
	return func(brokerKey, topic string) error {
		if asked != nil {
			*asked = append(*asked, brokerKey+"|"+topic)
		}
		if topic == bad {
			return errors.New("not a topic name")
		}
		return nil
	}
}

// A registration whose topic its sink rejects is skipped; its sibling still
// routes, and the rejection is reported once however often the BEE matches.
func TestDispatcher_ChangeSkipsRejectedTopicAndWarnsOnce(t *testing.T) {
	d := newTestDispatcher()
	d.validTopic = rejectTopic("plant/line1", nil)
	log, buf := bufLogger()
	bad := bee("urn:sm:1", "EvtBad", "Prop_A", "plant/line1")
	good := bee("urn:sm:1", "EvtGood", "Prop_A", "plant.line1")
	for i := 0; i < 3; i++ {
		out := d.change(context.Background(), updatedEvent, "urn:sm:1",
			[]scanner.DiscoveredEventElement{bad, good}, log, kindUpdated, kindUpdated, "Prop_A")
		if got := dispatchedTopics(out); len(got) != 1 || got[0] != "plant.line1" {
			t.Fatalf("call %d: topics = %v, want only plant.line1", i, got)
		}
	}
	if n := strings.Count(buf.String(), "messageTopic its sink cannot publish on"); n != 1 {
		t.Errorf("warned %d times, want once:\n%s", n, buf.String())
	}
	if !strings.Contains(buf.String(), "EvtBad") || !strings.Contains(buf.String(), "not a topic name") {
		t.Errorf("warning does not name the BEE and the reason:\n%s", buf.String())
	}
}

// The observable perspective skips a rejected topic the same way.
func TestDispatcher_ObservableSkipsRejectedTopic(t *testing.T) {
	d := newTestDispatcher()
	d.validTopic = rejectTopic("bad topic", nil)
	log, buf := bufLogger()
	good := regObserving("P")
	bad := regObserving("P")
	bad.EventElementIDShortPath = "Evt_bad"
	bad.MessageTopic = "bad topic"
	sme := smeChange(event.SmeUpdated, "P", buildProp("P"))
	out := d.observable(context.Background(), sme, "urn:sm:1", "P",
		[]scanner.DiscoveredEventElement{bad, good}, log)
	if got := dispatchedTopics(out); len(got) != 1 || got[0] != "t" {
		t.Fatalf("topics = %v, want only t", got)
	}
	if !strings.Contains(buf.String(), "Evt_bad") {
		t.Errorf("no warning for the rejected BEE:\n%s", buf.String())
	}
}

// An empty messageTopic is the sink's configured default and is never checked;
// the check gets the registration's broker key, which selects the sink.
func TestDispatcher_TopicCheckSkipsDefaultTopicAndGetsBroker(t *testing.T) {
	d := newTestDispatcher()
	var asked []string
	d.validTopic = rejectTopic("", &asked)
	log, _ := bufLogger()
	dflt := bee("urn:sm:1", "EvtDefault", "Prop_A", "")
	routed := bee("urn:sm:1", "EvtRouted", "Prop_A", "t")
	routed.MessageBroker = "broker-key"
	out := d.change(context.Background(), updatedEvent, "urn:sm:1",
		[]scanner.DiscoveredEventElement{dflt, routed}, log, kindUpdated, kindUpdated, "Prop_A")
	if len(out) != 2 {
		t.Fatalf("got %d events, want 2", len(out))
	}
	if len(asked) != 1 || asked[0] != "broker-key|t" {
		t.Errorf("ValidTopic asked %v, want only broker-key|t", asked)
	}
}

// All three routers hand ValidTopic to their dispatcher.
func TestRoutersPassValidTopicToDispatcher(t *testing.T) {
	const bad = "plant/line1"
	valid := rejectTopic(bad, nil)
	smReg := scanner.DiscoveredEventElement{
		SubmodelID: "urn:sm:1", ObservedTargetID: "urn:sm:1", ObservedKind: "Submodel", MessageTopic: bad,
	}
	aasReg := aasBeeElem("urn:sm:A", "urn:aas:1", "Events.Evt", bad)
	cdReg := cdBeeElem("urn:sm:A", "urn:cd:1", "Events.Evt", bad)
	cases := []struct {
		name string
		mk   func(log *slog.Logger) mirror.Router
		ev   event.Event
	}{
		{"submodel", func(log *slog.Logger) mirror.Router {
			return &BasicEventElementRouter{Index: indexWith(smReg), Log: log, ValidTopic: valid}
		}, smEvent("urn:sm:1")},
		{"aas", func(log *slog.Logger) mirror.Router {
			return &AasRouter{Index: indexWith(aasReg), Log: log, ValidTopic: valid}
		}, aasEv("urn:aas:1", event.AasUpdated)},
		{"conceptdescription", func(log *slog.Logger) mirror.Router {
			return &ConceptDescriptionRouter{Index: indexWith(cdReg), Log: log, ValidTopic: valid}
		}, cdEv("urn:cd:1", event.CdUpdated)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			log, buf := bufLogger()
			if out := routeDests(t, c.mk(log), c.ev); len(out) != 0 {
				t.Fatalf("Route = %v, want the rejected topic skipped", out)
			}
			if !strings.Contains(buf.String(), "messageTopic its sink cannot publish on") {
				t.Errorf("no warning:\n%s", buf.String())
			}
		})
	}
}

// The warning repeats only when the BEE's topic changes: another rejected
// topic, or the same one again after an accepted topic in between.
func TestDispatcher_RejectedTopicWarningRearmsOnChange(t *testing.T) {
	d := newTestDispatcher()
	d.validTopic = func(_, topic string) error {
		if strings.HasPrefix(topic, "bad") {
			return errors.New("not a topic name")
		}
		return nil
	}
	log, buf := bufLogger()
	for _, topic := range []string{"bad1", "bad1", "bad2", "good", "bad2", "", "bad2", "bad2"} {
		reg := bee("urn:sm:1", "Evt", "Prop_A", topic)
		d.change(context.Background(), updatedEvent, "urn:sm:1",
			[]scanner.DiscoveredEventElement{reg}, log, kindUpdated, kindUpdated, "Prop_A")
	}
	if n := strings.Count(buf.String(), "messageTopic its sink cannot publish on"); n != 4 {
		t.Errorf("warned %d times, want 4 (bad1, bad2, bad2 after good, bad2 after default):\n%s", n, buf.String())
	}
}
