package config_test

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
	"github.com/soofi-project/aas-stream-adapter/internal/config"
)

// writeSinks writes content to a sinks file in a temporary directory.
func writeSinks(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "sinks.yaml")
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

// validSinks is the documented example: a default NATS sink and a Kafka sink
// selected by one ModelReference.
const validSinks = `version: 1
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

func infraKafkaKey() string {
	return aasref.ReferenceKey(map[string]any{"type": "ModelReference", "keys": []any{
		map[string]any{"type": "Submodel", "value": "https://x/sm/infra"},
		map[string]any{"type": "SubmodelElementCollection", "value": "Kafka"},
	}})
}

func TestLoadSinksFile_Valid(t *testing.T) {
	c, err := config.LoadSinksFile(writeSinks(t, validSinks))
	if err != nil {
		t.Fatalf("LoadSinksFile = %v", err)
	}
	if c.Default != "plant-nats" || len(c.Sinks) != 2 {
		t.Fatalf("Default = %q, %d sinks; want plant-nats, 2", c.Default, len(c.Sinks))
	}
	wantDefault := config.SinkEntry{Name: "plant-nats", Sink: config.SinkConfig{Type: config.SinkNATS, URL: "nats://nats:4222", Topic: "aas.events"}}
	if got := c.DefaultEntry(); !reflect.DeepEqual(got, wantDefault) {
		t.Errorf("DefaultEntry = %+v, want %+v", got, wantDefault)
	}
	kafka := c.Sinks[1]
	if kafka.Sink != (config.SinkConfig{Type: config.SinkKafka, URL: "kafka:9092", Topic: "aas-events"}) {
		t.Errorf("kafka sink = %+v", kafka.Sink)
	}
	if want := []string{infraKafkaKey()}; !reflect.DeepEqual(kafka.References, want) {
		t.Errorf("References = %v, want the canonical key %v", kafka.References, want)
	}
	if got, ok := c.Lookup(infraKafkaKey()); !ok || got.Name != "plant-kafka" {
		t.Errorf("Lookup(infra/Kafka) = %q, %v; want plant-kafka", got.Name, ok)
	}
	if _, ok := c.Lookup(""); ok {
		t.Error("Lookup(\"\") found a sink, want the caller to use the default")
	}
	if _, ok := c.Lookup(aasref.ReferenceKey("nats://elsewhere")); ok {
		t.Error("Lookup of an unlisted reference found a sink")
	}
	if len(c.Warnings) != 0 {
		t.Errorf("Warnings = %v, want none", c.Warnings)
	}
}

// The map and the read paths compute the key with the same function: a
// BasicEventElement whose messageBroker is the configured reference, read as
// an SDK Reference (MongoDB and PostgreSQL scanners) or as a decoded map,
// finds its sink. A bare-string broker, which some backends store, is matched
// by its ExternalReference form.
func TestSinksLookup_MatchesReadPathKeys(t *testing.T) {
	c, err := config.LoadSinksFile(writeSinks(t, validSinks+`
      - type: ExternalReference
        keys:
          - {type: GlobalReference, value: "nats://plant"}
`))
	if err != nil {
		t.Fatalf("LoadSinksFile = %v", err)
	}
	sdk := aastypes.NewReference(aastypes.ReferenceTypesModelReference, []aastypes.IKey{
		aastypes.NewKey(aastypes.KeyTypesSubmodel, "https://x/sm/infra"),
		aastypes.NewKey(aastypes.KeyTypesSubmodelElementCollection, "Kafka"),
	})
	for name, key := range map[string]string{
		"SDK reference": aasref.ReferenceKeyFromSDK(sdk),
		"decoded map":   infraKafkaKey(),
		"bare string":   aasref.ReferenceKey("nats://plant"),
	} {
		if got, ok := c.Lookup(key); !ok || got.Name != "plant-kafka" {
			t.Errorf("%s: Lookup = %q, %v; want plant-kafka", name, got.Name, ok)
		}
	}
}

// Joining key values with "/" would make these two references one; the
// canonical key keeps the key boundaries, so they may select different sinks.
// A ModelReference and an ExternalReference with the same value differ too.
func TestLoadSinksFile_KeyBoundariesKeepReferencesApart(t *testing.T) {
	c, err := config.LoadSinksFile(writeSinks(t, `version: 1
default: a
sinks:
  - name: a
    type: nats
    url: nats://a:4222
    references:
      - type: ModelReference
        keys:
          - {type: Submodel, value: "https://x/sm/infra"}
          - {type: SubmodelElementCollection, value: "Kafka"}
      - type: ModelReference
        keys:
          - {type: Submodel, value: "urn:broker"}
  - name: b
    type: kafka
    url: kafka:9092
    references:
      - type: ModelReference
        keys:
          - {type: Submodel, value: "https://x/sm"}
          - {type: SubmodelElementCollection, value: "infra/Kafka"}
      - type: ExternalReference
        keys:
          - {type: GlobalReference, value: "urn:broker"}
`))
	if err != nil {
		t.Fatalf("LoadSinksFile = %v, want the two pairs accepted as distinct references", err)
	}
	twin := aasref.ReferenceKey(map[string]any{"type": "ModelReference", "keys": []any{
		map[string]any{"type": "Submodel", "value": "https://x/sm"},
		map[string]any{"type": "SubmodelElementCollection", "value": "infra/Kafka"},
	}})
	if got, _ := c.Lookup(infraKafkaKey()); got.Name != "a" {
		t.Errorf("infra + Kafka selects %q, want a", got.Name)
	}
	if got, _ := c.Lookup(twin); got.Name != "b" {
		t.Errorf("sm + infra/Kafka selects %q, want b", got.Name)
	}
	if got, _ := c.Lookup(aasref.ReferenceKey("urn:broker")); got.Name != "b" {
		t.Errorf("ExternalReference urn:broker selects %q, want b", got.Name)
	}
}

func TestLoadSinksFile_Errors(t *testing.T) {
	const head = "version: 1\ndefault: a\nsinks:\n"
	const sinkA = "  - name: a\n    type: nats\n    url: nats://a:4222\n"
	ref := func(refType string, keys ...string) string {
		s := "      - type: " + refType + "\n        keys:\n"
		for i := 0; i+1 < len(keys); i += 2 {
			s += "          - {type: " + keys[i] + ", value: \"" + keys[i+1] + "\"}\n"
		}
		return s
	}
	smRef := ref("ModelReference", "Submodel", "urn:sm:1")
	cases := []struct {
		name, content, want string
	}{
		{"empty file", "", "empty"},
		{"wrong version", "version: 2\ndefault: a\nsinks:\n" + sinkA, "version 2"},
		{"missing version", "default: a\nsinks:\n" + sinkA, "version 0"},
		{"unknown top-level field", head + sinkA + "extra: 1\n", "extra"},
		{"unknown sink field", head + sinkA + "    qos: 1\n", "qos"},
		{"encoding per sink", head + sinkA + "    encoding: json\n", "PAYLOAD_ENCODING"},
		{"misspelt reference field", head + sinkA + "    references:\n      - type: ModelReference\n        keys:\n          - {type: Submodel, vlaue: x}\n", "vlaue"},
		{"no sinks", "version: 1\ndefault: a\nsinks: []\n", "no sinks"},
		{"missing name", head + "  - type: nats\n    url: nats://a:4222\n", "no name"},
		{"invalid name", "version: 1\ndefault: A\nsinks:\n  - name: A\n    type: nats\n    url: nats://a:4222\n", "sink name \"A\" is invalid"},
		{"duplicate name", head + sinkA + "  - name: a\n    type: kafka\n    url: k:9092\n", "used twice"},
		{"http type", head + "  - name: a\n    type: http\n    url: http://x\n", "checkpoint"},
		{"missing type", head + "  - name: a\n    url: nats://a:4222\n", "no type"},
		{"unknown type", head + "  - name: a\n    type: amqp\n    url: amqp://x\n", "invalid type"},
		{"missing url", head + "  - name: a\n    type: nats\n", "no url"},
		{"missing default", "version: 1\nsinks:\n" + sinkA, "default is required"},
		{"unknown default", "version: 1\ndefault: b\nsinks:\n" + sinkA, "names no sink"},
		{"same endpoint twice", head + sinkA + "  - name: b\n    type: nats\n    url: nats://a:4222\n" + "    references:\n" + smRef, "same nats server and topic"},
		{"reference without type", head + sinkA + "    references:\n      - keys:\n          - {type: Submodel, value: x}\n", "type is required"},
		{"unknown reference type", head + sinkA + "    references:\n" + ref("LocalReference", "Submodel", "x"), "ReferenceTypes"},
		{"reference without keys", head + sinkA + "    references:\n      - type: ModelReference\n", "at least one key"},
		{"unknown key type", head + sinkA + "    references:\n" + ref("ModelReference", "Submodle", "x"), "KeyTypes"},
		{"key with empty value", head + sinkA + "    references:\n" + ref("ModelReference", "Submodel", "urn:sm:1", "SubmodelElementCollection", ""), "key 2"},
		{"reference Part 1 forbids", head + sinkA + "    references:\n" + ref("ModelReference", "Property", "x"), "not a valid Reference"},
		{"reference under two sinks", head + sinkA + "    references:\n" + smRef + "  - name: b\n    type: kafka\n    url: k:9092\n    references:\n" + smRef, "listed under sinks"},
		{"reference twice under one sink", head + sinkA + "    references:\n" + smRef + smRef, "lists reference"},
		{"second YAML document", head + sinkA + "---\nbogus: 1\n", "exactly one YAML document"},
		{"whitespace-only value", head + sinkA + "    references:\n" + ref("ModelReference", "Submodel", "   "), "key 1 needs a type and a value"},
		{"padded value", head + sinkA + "    references:\n" + ref("ExternalReference", "GlobalReference", " nats://x "), "whitespace"},
		{"encoding at top level", head + sinkA + "encoding: json\n", "field encoding not found in type config.sinksFile"},
		{"same server and topic in other spelling", head + sinkA + "  - name: b\n    type: nats\n    url: NATS://A:4222/\n", "same nats server and topic"},
		{"same nats server with default port", head + sinkA + "  - name: b\n    type: nats\n    url: nats://a\n", "same nats server and topic"},
		{"same kafka broker with default port", "version: 1\ndefault: a\nsinks:\n  - name: a\n    type: kafka\n    url: k\n  - name: b\n    type: kafka\n    url: k:9092\n", "same kafka server and topic"},
		{"same mqtt broker without scheme", "version: 1\ndefault: a\nsinks:\n  - name: a\n    type: mqtt\n    url: tcp://m:1883\n  - name: b\n    type: mqtt\n    url: m:1883\n", "same mqtt server and topic"},
		{"same kafka brokers in other order", "version: 1\ndefault: a\nsinks:\n  - name: a\n    type: kafka\n    url: k1:9092,k2:9092\n  - name: b\n    type: kafka\n    url: k2:9092, k1:9092\n", "same kafka server and topic"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := writeSinks(t, tc.content)
			_, err := config.LoadSinksFile(p)
			if err == nil {
				t.Fatalf("LoadSinksFile accepted the file, want an error containing %q", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "SINKS_FILE") {
				t.Errorf("error = %v, want SINKS_FILE and %q", err, tc.want)
			}
		})
	}
}

// Two NATS users on one server may sit in different accounts, which are
// separate subject namespaces, so they are two sinks, not one twice.
func TestLoadSinksFile_DifferentUsersOnOneServerAreTwoSinks(t *testing.T) {
	c, err := config.LoadSinksFile(writeSinks(t, `version: 1
default: a
sinks:
  - name: a
    type: nats
    url: nats://alice:pw@n:4222
  - name: b
    type: nats
    url: nats://bob:pw@n
    references:
      - type: ModelReference
        keys:
          - {type: Submodel, value: "urn:b"}
`))
	if err != nil {
		t.Fatalf("LoadSinksFile = %v, want two sinks", err)
	}
	if len(c.Warnings) != 0 {
		t.Errorf("Warnings = %q, want none", c.Warnings)
	}
}

func TestLoadSinksFile_MissingFile(t *testing.T) {
	_, err := config.LoadSinksFile(filepath.Join(t.TempDir(), "absent.yaml"))
	if err == nil || !strings.Contains(err.Error(), "SINKS_FILE") {
		t.Fatalf("LoadSinksFile = %v, want a SINKS_FILE error", err)
	}
}

// A per-sink encoding gets its own message, which keeps the line number and
// any other unknown field the decoder reported with it.
func TestLoadSinksFile_EncodingPerSinkKeepsOtherErrors(t *testing.T) {
	_, err := config.LoadSinksFile(writeSinks(t, "version: 1\ndefault: a\nsinks:\n  - name: a\n    type: nats\n    url: nats://a:4222\n    encoding: json\n    qos: 1\n"))
	if err == nil {
		t.Fatal("LoadSinksFile accepted a per-sink encoding")
	}
	for _, want := range []string{"line 7: encoding is not set per sink", "PAYLOAD_ENCODING", "field qos not found"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error = %v, want it to contain %q", err, want)
		}
	}
}

// A reference copied from the model may carry referredSemanticId. It loads,
// and is ignored like on the read paths: the key is the same as without it.
func TestLoadSinksFile_AcceptsReferredSemanticID(t *testing.T) {
	c, err := config.LoadSinksFile(writeSinks(t, `version: 1
default: a
sinks:
  - name: a
    type: nats
    url: nats://a:4222
    references:
      - type: ModelReference
        keys:
          - {type: Submodel, value: "https://x/sm/infra"}
          - {type: SubmodelElementCollection, value: "Kafka"}
        referredSemanticId:
          type: ExternalReference
          keys:
            - {type: GlobalReference, value: "https://example.com/Broker"}
`))
	if err != nil {
		t.Fatalf("LoadSinksFile = %v", err)
	}
	if got, ok := c.Lookup(infraKafkaKey()); !ok || got.Name != "a" {
		t.Errorf("Lookup = %q, %v; want a", got.Name, ok)
	}
}

// Accepted but suspicious: a non-default sink no reference selects, and two
// sinks on one server, which reach the same messageTopic destinations.
func TestLoadSinksFile_Warnings(t *testing.T) {
	c, err := config.LoadSinksFile(writeSinks(t, `version: 1
default: a
sinks:
  - name: a
    type: nats
    url: nats://n:4222
    topic: one
    references:
      - type: ModelReference
        keys:
          - {type: Submodel, value: "urn:default-explicitly"}
  - name: b
    type: nats
    url: NATS://n:4222/
    topic: two
  - name: c
    type: kafka
    url: k:9092
    references:
      - type: ModelReference
        keys:
          - {type: Submodel, value: "urn:c"}
`))
	if err != nil {
		t.Fatalf("LoadSinksFile = %v", err)
	}
	joined := strings.Join(c.Warnings, "\n")
	if len(c.Warnings) != 2 || !strings.Contains(joined, `"b" lists no references`) || !strings.Contains(joined, "use the same nats server") {
		t.Errorf("Warnings = %q, want the unreachable sink b and the shared NATS server", c.Warnings)
	}
	// References on the default sink are legal: they map a reference to the
	// default explicitly, so no warning names a.
	if strings.Contains(joined, `"a" lists`) {
		t.Errorf("Warnings = %q, want none for the default sink", c.Warnings)
	}
}

// setSource sets the source variables only, so a test chooses between
// SINK_* and SINKS_FILE.
func setSource(t *testing.T) {
	t.Helper()
	t.Setenv("SOURCE_TYPE", "mongodb")
	t.Setenv("SOURCE_ENTITY", "submodel")
	t.Setenv("SOURCE_URI", "mongodb://localhost:27017/aas")
}

// With SINKS_FILE the default sink becomes cfg.Sink, so the checkpoint store
// follows it, and the file's warnings reach cfg.Warnings. Global sink tuning
// may be set next to the file, and a blank SINK_URL counts as unset.
func TestLoad_SinksFile(t *testing.T) {
	setSource(t)
	t.Setenv("SINKS_FILE", writeSinks(t, validSinks+"  - name: spare\n    type: mqtt\n    url: tcp://m:1883\n"))
	t.Setenv("SINK_MQTT_QOS", "1")
	t.Setenv("SINK_URL", "  ")
	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load = %v", err)
	}
	if cfg.Sinks == nil || len(cfg.Sinks.Sinks) != 3 {
		t.Fatalf("Sinks = %+v, want the three sinks of the file", cfg.Sinks)
	}
	if want := (config.SinkConfig{Type: config.SinkNATS, URL: "nats://nats:4222", Topic: "aas.events"}); cfg.Sink != want {
		t.Errorf("Sink = %+v, want the default sink %+v", cfg.Sink, want)
	}
	if cfg.Checkpoint.Type != config.SinkNATS {
		t.Errorf("Checkpoint.Type = %q, want the default sink's nats", cfg.Checkpoint.Type)
	}
	if len(cfg.Warnings) != 1 || !strings.Contains(cfg.Warnings[0], `"spare"`) {
		t.Errorf("Warnings = %q, want the unreachable spare sink", cfg.Warnings)
	}
}

// A CHECKPOINT_TYPE that does not match the default sink names that sink,
// not SINK_TYPE, which the file replaces.
func TestLoad_SinksFileCheckpointMismatchNamesDefaultSink(t *testing.T) {
	setSource(t)
	t.Setenv("SINKS_FILE", writeSinks(t, validSinks))
	t.Setenv("CHECKPOINT_TYPE", "kafka")
	_, err := config.Load()
	if err == nil || !strings.Contains(err.Error(), `default sink "plant-nats"`) || strings.Contains(err.Error(), "SINK_TYPE") {
		t.Fatalf("Load = %v, want a mismatch naming the default sink plant-nats", err)
	}
}

// SINK_TYPE, SINK_URL and SINK_TOPIC next to SINKS_FILE would leave one of
// them silently ignored.
func TestLoad_SinksFileConflictsWithSinkVariables(t *testing.T) {
	for _, k := range []string{"SINK_TYPE", "SINK_URL", "SINK_TOPIC"} {
		t.Run(k, func(t *testing.T) {
			setSource(t)
			t.Setenv("SINKS_FILE", writeSinks(t, validSinks))
			t.Setenv(k, "nats")
			_, err := config.Load()
			if err == nil || !strings.Contains(err.Error(), k) || !strings.Contains(err.Error(), "SINKS_FILE") {
				t.Fatalf("Load = %v, want an error naming %s and SINKS_FILE", err, k)
			}
		})
	}
}

func TestLoad_SinksFileErrorStopsLoad(t *testing.T) {
	setSource(t)
	t.Setenv("SINKS_FILE", writeSinks(t, "version: 1\nsinks: []\n"))
	if _, err := config.Load(); err == nil || !strings.Contains(err.Error(), "no sinks") {
		t.Fatalf("Load = %v, want the sinks file error", err)
	}
}

// Without SINKS_FILE nothing changes: no sink map, the sink from SINK_*.
func TestLoad_WithoutSinksFileKeepsSingleSink(t *testing.T) {
	setRequired(t)
	t.Setenv("SINKS_FILE", "")
	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load = %v", err)
	}
	if cfg.Sinks != nil {
		t.Errorf("Sinks = %+v, want nil", cfg.Sinks)
	}
	if want := (config.SinkConfig{Type: config.SinkNATS, URL: "nats://localhost:4222"}); cfg.Sink != want {
		t.Errorf("Sink = %+v, want %+v", cfg.Sink, want)
	}
}

// The example docs/bridge.md points to loads as documented.
func TestLoadSinksFile_ShippedExample(t *testing.T) {
	c, err := config.LoadSinksFile(filepath.Join("..", "..", "deploy", "compose", "sinks.example.yaml"))
	if err != nil {
		t.Fatalf("LoadSinksFile(example) = %v", err)
	}
	if c.Default != "plant-nats" || len(c.Sinks) != 2 || len(c.Warnings) != 0 {
		t.Fatalf("Default %q, %d sinks, warnings %v; want plant-nats, 2, none", c.Default, len(c.Sinks), c.Warnings)
	}
	key := aasref.ReferenceKey(map[string]any{"type": "ModelReference", "keys": []any{
		map[string]any{"type": "Submodel", "value": "https://example.com/sm/infrastructure"},
		map[string]any{"type": "SubmodelElementCollection", "value": "Kafka"},
	}})
	if got, ok := c.Lookup(key); !ok || got.Name != "plant-kafka" {
		t.Errorf("Lookup(example reference) = %q, %v; want plant-kafka", got.Name, ok)
	}
}
