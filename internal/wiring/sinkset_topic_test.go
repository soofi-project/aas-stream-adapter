package wiring

import (
	"context"
	"errors"
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
	"github.com/soofi-project/aas-stream-adapter/internal/config"
	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// topicSink is a per-message-topic sink that rejects one topic.
type topicSink struct {
	fakeSink
	reject string
}

func (s *topicSink) PublishTo(context.Context, string, event.Event, event.Envelope) error {
	return nil
}

func (s *topicSink) ValidateTopic(topic string) error {
	if topic == s.reject {
		return errors.New(s.name + " rejects " + topic)
	}
	return nil
}

// ValidTopic checks the sink Select would publish on, as built: a listed
// reference's sink, else the default, even when the pipeline sees the sinks
// through a decorator that hides ValidateTopic.
func TestSinkSetValidTopicChecksTheSelectedSink(t *testing.T) {
	build := func(e config.SinkEntry) (mirror.Publisher, error) {
		reject := "kafka-bad"
		if e.Name == "plant-nats" {
			reject = "nats-bad"
		}
		return &topicSink{fakeSink: fakeSink{name: e.Name}, reject: reject}, nil
	}
	wrap := func(p mirror.Publisher) mirror.Publisher { return wrapped{p} }
	s, err := newSinkSet(loadSinkSetFile(t), build, wrap)
	if err != nil {
		t.Fatalf("newSinkSet = %v", err)
	}
	unlisted := aasref.ReferenceKey("urn:broker:unlisted")
	cases := []struct {
		key, topic string
		ok         bool
	}{
		{kafkaKey(), "kafka-bad", false},
		{kafkaKey(), "nats-bad", true},
		{"", "nats-bad", false},
		{unlisted, "nats-bad", false},
		{unlisted, "kafka-bad", true},
	}
	for _, c := range cases {
		if err := s.ValidTopic(c.key, c.topic); (err == nil) != c.ok {
			t.Errorf("ValidTopic(%q, %q) = %v, want ok=%v", c.key, c.topic, err, c.ok)
		}
	}
}

// A sink without per-message topics ignores the topic, so any topic passes;
// a topic sink without a validator is not checked.
func TestValidTopicOn(t *testing.T) {
	if err := ValidTopicOn(&fakeSink{name: "http"}, "any thing/#"); err != nil {
		t.Errorf("sink without PublishTo: %v, want nil", err)
	}
	if err := ValidTopicOn(&topicSink{fakeSink: fakeSink{name: "k"}, reject: "bad"}, "bad"); err == nil {
		t.Error("validating topic sink: nil, want an error")
	}
	if err := ValidTopicOn(wrapped{&topicSink{fakeSink: fakeSink{name: "k"}, reject: "bad"}}, "bad"); err != nil {
		t.Errorf("decorated sink (no PublishTo visible): %v, want nil", err)
	}
}
