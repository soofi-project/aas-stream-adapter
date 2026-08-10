package ordering

import (
	"testing"
	"time"
)

// env builds a getenv function over a map, so config loading is testable
// without touching the process environment.
func env(kv map[string]string) func(string) string {
	return func(k string) string { return kv[k] }
}

func TestLoadConfig_DefaultsForEverythingButTheArmLabel(t *testing.T) {
	cfg, err := LoadConfig(env(map[string]string{"ORDERING_CONFIG": "mongo-kafka"}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}

	if cfg.ConfigLabel != "mongo-kafka" {
		t.Errorf("ConfigLabel = %q", cfg.ConfigLabel)
	}
	if cfg.Transport != TransportKafka {
		t.Errorf("Transport = %q, want kafka", cfg.Transport)
	}
	if cfg.BasyxURL != "http://localhost:8081" {
		t.Errorf("BasyxURL = %q", cfg.BasyxURL)
	}
	if cfg.MongoDatabase != "aas-env" || cfg.MongoCollection != "submodel-repo" {
		t.Errorf("mongo target = %s.%s, want aas-env.submodel-repo", cfg.MongoDatabase, cfg.MongoCollection)
	}
	if cfg.ElementPath != DefaultElementPath {
		t.Errorf("ElementPath = %q, want %q", cfg.ElementPath, DefaultElementPath)
	}
	if cfg.OutDir != "results" {
		t.Errorf("OutDir = %q", cfg.OutDir)
	}
	if len(cfg.Concurrency) == 0 {
		t.Error("Concurrency is empty")
	}
}

func TestLoadConfig_TransportSelectsTheDefaultTopicPair(t *testing.T) {
	// The two arms must never share a topic: they run at the same time against
	// the same load, and one topic would merge the sequences being compared.
	kafka, err := LoadConfig(env(map[string]string{"ORDERING_CONFIG": "a", "ORDERING_TRANSPORT": "kafka"}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if kafka.BasyxTopic == kafka.AdapterTopic {
		t.Fatalf("both arms default to topic %q", kafka.BasyxTopic)
	}

	mqtt, err := LoadConfig(env(map[string]string{"ORDERING_CONFIG": "a", "ORDERING_TRANSPORT": "mqtt"}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if mqtt.Transport != TransportMQTT {
		t.Errorf("Transport = %q, want mqtt", mqtt.Transport)
	}
	if mqtt.BasyxTopic == mqtt.AdapterTopic {
		t.Fatalf("both arms default to topic %q", mqtt.BasyxTopic)
	}
}

func TestLoadConfig_TransportIsInferredFromTheRunLabel(t *testing.T) {
	// The documented invocation is `ORDERING_CONFIG=mongo-mqtt go test ...`;
	// having to repeat the transport in a second variable invites a run
	// labelled mqtt that measured Kafka.
	cfg, err := LoadConfig(env(map[string]string{"ORDERING_CONFIG": "mongo-mqtt"}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.Transport != TransportMQTT {
		t.Errorf("Transport = %q, want mqtt", cfg.Transport)
	}
}

func TestLoadConfig_ExplicitTransportBeatsTheLabel(t *testing.T) {
	cfg, err := LoadConfig(env(map[string]string{
		"ORDERING_CONFIG":    "mongo-mqtt",
		"ORDERING_TRANSPORT": "kafka",
	}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.Transport != TransportKafka {
		t.Errorf("Transport = %q, want kafka", cfg.Transport)
	}
}

func TestLoadConfig_LabelWithoutATransportSuffixFallsBackToKafka(t *testing.T) {
	cfg, err := LoadConfig(env(map[string]string{"ORDERING_CONFIG": "smoke"}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.Transport != TransportKafka {
		t.Errorf("Transport = %q, want kafka", cfg.Transport)
	}
}

func TestLoadConfig_UnknownTransportIsAnError(t *testing.T) {
	_, err := LoadConfig(env(map[string]string{"ORDERING_CONFIG": "a", "ORDERING_TRANSPORT": "carrier-pigeon"}))
	if err == nil {
		t.Fatal("expected an error for an unknown transport")
	}
}

func TestLoadConfig_ParsesTheConcurrencySweep(t *testing.T) {
	cfg, err := LoadConfig(env(map[string]string{
		"ORDERING_CONFIG":      "a",
		"ORDERING_CONCURRENCY": "2, 8,32",
	}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	want := []int{2, 8, 32}
	if len(cfg.Concurrency) != len(want) {
		t.Fatalf("Concurrency = %v, want %v", cfg.Concurrency, want)
	}
	for i := range want {
		if cfg.Concurrency[i] != want[i] {
			t.Fatalf("Concurrency = %v, want %v", cfg.Concurrency, want)
		}
	}
}

func TestLoadConfig_RejectsAConcurrencyBelowOne(t *testing.T) {
	_, err := LoadConfig(env(map[string]string{"ORDERING_CONFIG": "a", "ORDERING_CONCURRENCY": "1,0"}))
	if err == nil {
		t.Fatal("expected an error for concurrency 0")
	}
}

func TestLoadConfig_RejectsAnUnparseableConcurrency(t *testing.T) {
	_, err := LoadConfig(env(map[string]string{"ORDERING_CONFIG": "a", "ORDERING_CONCURRENCY": "1,many"}))
	if err == nil {
		t.Fatal("expected an error for a non-numeric concurrency")
	}
}

func TestLoadConfig_ReadsTheSettleTimeout(t *testing.T) {
	cfg, err := LoadConfig(env(map[string]string{"ORDERING_CONFIG": "a", "ORDERING_SETTLE": "45s"}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.Settle != 45*time.Second {
		t.Errorf("Settle = %v, want 45s", cfg.Settle)
	}
}

func TestLoadConfig_RejectsAnUnparseableSettleTimeout(t *testing.T) {
	_, err := LoadConfig(env(map[string]string{"ORDERING_CONFIG": "a", "ORDERING_SETTLE": "soon"}))
	if err == nil {
		t.Fatal("expected an error for an unparseable settle duration")
	}
}

func TestLoadConfig_GateOpsDefaultsToAMeasurableRun(t *testing.T) {
	cfg, err := LoadConfig(env(map[string]string{"ORDERING_CONFIG": "a"}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.GateOps < 1 {
		t.Errorf("GateOps = %d, want >= 1", cfg.GateOps)
	}
	if cfg.Ops < 1 {
		t.Errorf("Ops = %d, want >= 1", cfg.Ops)
	}
}

func TestLoadConfig_OverridesAreHonoured(t *testing.T) {
	cfg, err := LoadConfig(env(map[string]string{
		"ORDERING_CONFIG":           "mongo-mqtt",
		"ORDERING_BASYX_URL":        "http://basyx:8081",
		"ORDERING_MONGODB_URI":      "mongodb://localhost:27017/?directConnection=true",
		"ORDERING_MONGO_DB":         "other-db",
		"ORDERING_MONGO_COLLECTION": "other-coll",
		"ORDERING_SUBMODEL_ID":      "urn:submodel:probe",
		"ORDERING_ELEMENT":          "Probe",
		"ORDERING_BASYX_TOPIC":      "basyx-arm",
		"ORDERING_ADAPTER_TOPIC":    "adapter-arm",
		"ORDERING_OPS":              "250",
		"ORDERING_GATE_OPS":         "20",
		"ORDERING_OUT":              "/tmp/out",
	}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.BasyxURL != "http://basyx:8081" || cfg.MongoDatabase != "other-db" || cfg.MongoCollection != "other-coll" {
		t.Errorf("overrides not applied: %+v", cfg)
	}
	if cfg.SubmodelID != "urn:submodel:probe" || cfg.ElementPath != "Probe" {
		t.Errorf("target overrides not applied: %+v", cfg)
	}
	if cfg.BasyxTopic != "basyx-arm" || cfg.AdapterTopic != "adapter-arm" {
		t.Errorf("topic overrides not applied: %+v", cfg)
	}
	if cfg.Ops != 250 || cfg.GateOps != 20 || cfg.OutDir != "/tmp/out" {
		t.Errorf("run overrides not applied: %+v", cfg)
	}
}

func TestLoadConfig_RejectsIdenticalTopicsForTheTwoArms(t *testing.T) {
	// Both arms on one topic would interleave two schemas into one sequence and
	// silently produce nonsense rather than fail.
	_, err := LoadConfig(env(map[string]string{
		"ORDERING_CONFIG":        "a",
		"ORDERING_BASYX_TOPIC":   "shared",
		"ORDERING_ADAPTER_TOPIC": "shared",
	}))
	if err == nil {
		t.Fatal("expected an error when both arms are pointed at one topic")
	}
}

func TestLoadConfig_NoLabelMeansNoRunRequested(t *testing.T) {
	cfg, err := LoadConfig(env(map[string]string{}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.ConfigLabel != "" {
		t.Errorf("ConfigLabel = %q, want empty", cfg.ConfigLabel)
	}
}
