package wiring

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
	"github.com/soofi-project/aas-stream-adapter/internal/config"
	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// sinkSetFile is a sink map with a default NATS sink and a Kafka sink selected
// by one ModelReference.
const sinkSetFile = `version: 1
default: plant-nats
sinks:
  - name: plant-nats
    type: nats
    url: nats://nats:4222
    topic: aas.events
  - name: plant-kafka
    type: kafka
    url: kafka:9092
    topic: aas-events
    references:
      - type: ModelReference
        keys:
          - {type: Submodel, value: "https://x/sm/infra"}
          - {type: SubmodelElementCollection, value: "Kafka"}
`

// kafkaKey is the canonical key the read paths compute for the reference the
// Kafka sink lists.
func kafkaKey() string {
	return aasref.ReferenceKey(map[string]any{"type": "ModelReference", "keys": []any{
		map[string]any{"type": "Submodel", "value": "https://x/sm/infra"},
		map[string]any{"type": "SubmodelElementCollection", "value": "Kafka"},
	}})
}

func loadSinkSetFile(t *testing.T) *config.SinksConfig {
	t.Helper()
	p := filepath.Join(t.TempDir(), "sinks.yaml")
	if err := os.WriteFile(p, []byte(sinkSetFile), 0o600); err != nil {
		t.Fatal(err)
	}
	sc, err := config.LoadSinksFile(p)
	if err != nil {
		t.Fatalf("LoadSinksFile = %v", err)
	}
	return sc
}

// fakeSink is a publisher that records whether it was closed.
type fakeSink struct {
	name     string
	closed   bool
	closeErr error
}

func (f *fakeSink) Name() string                                               { return f.name }
func (f *fakeSink) Publish(context.Context, event.Event, event.Envelope) error { return nil }
func (f *fakeSink) Close() error {
	f.closed = true
	return f.closeErr
}

// wrapped marks a decorated sink, as cmd/bridge's provisioning wrapper does.
type wrapped struct{ mirror.Publisher }

// fakeBuilder builds a fakeSink per entry and keeps them by name.
func fakeBuilder(built map[string]*fakeSink) func(config.SinkEntry) (mirror.Publisher, error) {
	return func(e config.SinkEntry) (mirror.Publisher, error) {
		f := &fakeSink{name: e.Name}
		built[e.Name] = f
		return f, nil
	}
}

// The reference a sink lists selects it; the empty key and an unlisted key
// select the default. Known is true only for listed keys.
func TestSinkSetSelectAndKnown(t *testing.T) {
	built := map[string]*fakeSink{}
	s, err := newSinkSet(loadSinkSetFile(t), fakeBuilder(built), nil)
	if err != nil {
		t.Fatalf("newSinkSet = %v", err)
	}
	unlisted := aasref.ReferenceKey(map[string]any{"type": "ModelReference", "keys": []any{
		map[string]any{"type": "Submodel", "value": "https://x/sm/other"},
	}})
	cases := []struct {
		key, want string
		known     bool
	}{
		{kafkaKey(), "plant-kafka", true},
		{"", "plant-nats", false},
		{unlisted, "plant-nats", false},
	}
	for _, tc := range cases {
		name, pub := s.Select(tc.key)
		if name != tc.want || pub != mirror.Publisher(built[tc.want]) {
			t.Errorf("Select(%q) = %s/%v, want %s", tc.key, name, pub, tc.want)
		}
		if got := s.Known(tc.key); got != tc.known {
			t.Errorf("Known(%q) = %v, want %v", tc.key, got, tc.known)
		}
	}
	if got, want := s.Name(), "sinks:plant-nats*,plant-kafka"; got != want {
		t.Errorf("Name = %q, want %q", got, want)
	}
}

// wrap decorates every sink for the pipeline; EachRaw hands out the sinks as
// built, in file order, for provisioning.
func TestSinkSetWrapAndEachRaw(t *testing.T) {
	built := map[string]*fakeSink{}
	wrap := func(p mirror.Publisher) mirror.Publisher { return wrapped{p} }
	s, err := newSinkSet(loadSinkSetFile(t), fakeBuilder(built), wrap)
	if err != nil {
		t.Fatalf("newSinkSet = %v", err)
	}
	if _, pub := s.Select(kafkaKey()); pub != mirror.Publisher(wrapped{built["plant-kafka"]}) {
		t.Errorf("Select returned %v, want the wrapped kafka sink", pub)
	}
	var names []string
	s.EachRaw(func(name string, raw mirror.Publisher) {
		names = append(names, name)
		if raw != mirror.Publisher(built[name]) {
			t.Errorf("EachRaw(%s) = %v, want the unwrapped sink", name, raw)
		}
	})
	if strings.Join(names, ",") != "plant-nats,plant-kafka" {
		t.Errorf("EachRaw order = %v, want file order", names)
	}
}

// Close closes every sink and reports every failure.
func TestSinkSetCloseJoinsErrors(t *testing.T) {
	built := map[string]*fakeSink{}
	errNats, errKafka := errors.New("nats close"), errors.New("kafka close")
	build := func(e config.SinkEntry) (mirror.Publisher, error) {
		f := &fakeSink{name: e.Name, closeErr: errNats}
		if e.Name == "plant-kafka" {
			f.closeErr = errKafka
		}
		built[e.Name] = f
		return f, nil
	}
	s, err := newSinkSet(loadSinkSetFile(t), build, nil)
	if err != nil {
		t.Fatalf("newSinkSet = %v", err)
	}
	err = s.Close()
	if !errors.Is(err, errNats) || !errors.Is(err, errKafka) {
		t.Errorf("Close = %v, want both sinks' errors", err)
	}
	if !built["plant-nats"].closed || !built["plant-kafka"].closed {
		t.Errorf("not every sink was closed")
	}
}

// A sink that cannot be built fails the set, names the sink, and closes the
// sinks built before it.
func TestSinkSetBuildFailureClosesBuilt(t *testing.T) {
	built := map[string]*fakeSink{}
	errConnect := errors.New("connect refused")
	build := func(e config.SinkEntry) (mirror.Publisher, error) {
		if e.Name == "plant-kafka" {
			return nil, errConnect
		}
		return fakeBuilder(built)(e)
	}
	_, err := newSinkSet(loadSinkSetFile(t), build, nil)
	if !errors.Is(err, errConnect) || !strings.Contains(err.Error(), "plant-kafka") {
		t.Fatalf("newSinkSet = %v, want the connect error naming plant-kafka", err)
	}
	if !built["plant-nats"].closed {
		t.Errorf("plant-nats was not closed after plant-kafka failed")
	}
}

// A named sink's MQTT client id carries the name and stays unique per
// process; without a name the MQTT sink keeps its own default.
func TestMQTTClientID(t *testing.T) {
	now := time.Unix(0, 42)
	if got := mqttClientID("", now); got != "" {
		t.Errorf("mqttClientID(\"\") = %q, want empty (the sink's own default)", got)
	}
	if got, want := mqttClientID("plant-mqtt", now), "aas-stream-adapter-plant-mqtt-42"; got != want {
		t.Errorf("mqttClientID = %q, want %q", got, want)
	}
}

// A default that names no sink fails before any sink is built.
func TestSinkSetMissingDefaultBuildsNothing(t *testing.T) {
	sc := loadSinkSetFile(t)
	sc.Default = "absent"
	calls := 0
	build := func(config.SinkEntry) (mirror.Publisher, error) {
		calls++
		return &fakeSink{}, nil
	}
	if _, err := newSinkSet(sc, build, nil); err == nil || !strings.Contains(err.Error(), "absent") {
		t.Fatalf("newSinkSet = %v, want an error naming the default", err)
	}
	if calls != 0 {
		t.Errorf("built %d sinks before rejecting the default, want 0", calls)
	}
}
