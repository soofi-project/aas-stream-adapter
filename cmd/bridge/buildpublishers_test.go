package main

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
	"github.com/soofi-project/aas-stream-adapter/internal/config"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// twoKafkaSinks is a sink map of two Kafka sinks. The Kafka publisher
// connects lazily, so building them needs no broker. The host names stand in
// for URLs that must not reach the log.
const twoKafkaSinks = `version: 1
default: plant-a
sinks:
  - name: plant-a
    type: kafka
    url: secret-host-a:9092
    topic: events-a
  - name: plant-b
    type: kafka
    url: secret-host-b:9092
    topic: events-b
    references:
      - type: ModelReference
        keys:
          - {type: Submodel, value: "https://x/sm/infra"}
          - {type: SubmodelElementCollection, value: "Kafka"}
`

// With SINKS_FILE the pipelines publish through a sink selector, the routers
// know exactly the listed broker, and each sink is logged once without its
// URL, the default marked.
func TestBuildPublishersSinkMap(t *testing.T) {
	p := filepath.Join(t.TempDir(), "sinks.yaml")
	if err := os.WriteFile(p, []byte(twoKafkaSinks), 0o600); err != nil {
		t.Fatal(err)
	}
	sc, err := config.LoadSinksFile(p)
	if err != nil {
		t.Fatalf("LoadSinksFile = %v", err)
	}
	cfg := bridgeConfig()
	cfg.Sinks, cfg.Sink = sc, sc.DefaultEntry().Sink

	var buf bytes.Buffer
	pubs, err := buildPublishers(cfg, slog.New(slog.NewJSONHandler(&buf, nil)))
	if err != nil {
		t.Fatalf("buildPublishers = %v", err)
	}
	defer pubs.close()

	if _, ok := pubs.pipeline.(mirror.SinkSelector); !ok {
		t.Fatalf("pipeline publisher %T is not a SinkSelector", pubs.pipeline)
	}
	if pubs.knownBroker == nil {
		t.Fatal("knownBroker is nil with a sink map")
	}
	listed := aasref.ReferenceKey(map[string]any{"type": "ModelReference", "keys": []any{
		map[string]any{"type": "Submodel", "value": "https://x/sm/infra"},
		map[string]any{"type": "SubmodelElementCollection", "value": "Kafka"},
	}})
	if !pubs.knownBroker(listed) || pubs.knownBroker("") || pubs.knownBroker(`{"type":"ModelReference","keys":[["Submodel","other"]]}`) {
		t.Errorf("knownBroker must be true only for the listed reference")
	}

	if strings.Contains(buf.String(), "secret-host") {
		t.Errorf("a sink URL reached the log:\n%s", buf.String())
	}
	var configured, defaults int
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		var m map[string]any
		if json.Unmarshal([]byte(line), &m) != nil || m["msg"] != "sink configured" {
			continue
		}
		configured++
		if m["default"] == true {
			defaults++
			if m["name"] != "plant-a" {
				t.Errorf("default sink logged as %v, want plant-a", m["name"])
			}
		}
	}
	if configured != 2 || defaults != 1 {
		t.Errorf("%d sink lines with %d defaults, want 2 and 1:\n%s", configured, defaults, buf.String())
	}
}

// Without SINKS_FILE the pipelines publish through the one SINK_* publisher,
// and the routers get no KnownBroker: the single-sink mode as before.
func TestBuildPublishersSingleSink(t *testing.T) {
	var buf bytes.Buffer
	pubs, err := buildPublishers(bridgeConfig(), slog.New(slog.NewJSONHandler(&buf, nil)))
	if err != nil {
		t.Fatalf("buildPublishers = %v", err)
	}
	defer pubs.close()
	if _, ok := pubs.pipeline.(mirror.SinkSelector); ok {
		t.Errorf("pipeline publisher is a SinkSelector without a sink map")
	}
	if pubs.knownBroker != nil {
		t.Errorf("knownBroker is set without a sink map")
	}
	if strings.Contains(buf.String(), "sink configured") {
		t.Errorf("sink lines logged without a sink map:\n%s", buf.String())
	}
}
