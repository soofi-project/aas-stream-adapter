package ordering

import (
	"strings"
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

	// On MQTT the BaSyx topic names the probe element, so with no submodel
	// configured there is nothing to name yet — ResolveBasyxTopic fills it in
	// after discovery.
	mqtt, err := LoadConfig(env(map[string]string{"ORDERING_CONFIG": "a", "ORDERING_TRANSPORT": "mqtt"}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if mqtt.Transport != TransportMQTT {
		t.Errorf("Transport = %q, want mqtt", mqtt.Transport)
	}
	if mqtt.BasyxTopic != "" {
		t.Errorf("BasyxTopic = %q, want it deferred until the probe is known", mqtt.BasyxTopic)
	}

	withProbe, err := LoadConfig(env(map[string]string{
		"ORDERING_CONFIG": "a", "ORDERING_TRANSPORT": "mqtt",
		"ORDERING_SUBMODEL_ID": "urn:ordering:mqtt:probe:submodel",
	}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if withProbe.BasyxTopic == withProbe.AdapterTopic {
		t.Fatalf("both arms default to topic %q", withProbe.BasyxTopic)
	}
}

// The topic is the one captured off the broker during bring-up, not a
// reconstruction of it: base64url without padding, dotted idShort path left as
// one topic level.
func TestBasyxMQTTTopic_MatchesTheObservedTopic(t *testing.T) {
	got := BasyxMQTTTopic("urn:ordering:mqtt:probe:submodel", "OrderingProbe")
	want := "sm-repository/sm-repo/submodels/" +
		"dXJuOm9yZGVyaW5nOm1xdHQ6cHJvYmU6c3VibW9kZWw/submodelElements/OrderingProbe/value/updated"
	if got != want {
		t.Errorf("topic =\n  %s\nwant\n  %s", got, want)
	}

	// `urn:a?aa` is the id the bring-up used to settle base64url vs standard
	// base64: standard would put a `/` here and split the topic level.
	if got, want := BasyxMQTTTopic("urn:a?aa", "P"),
		"sm-repository/sm-repo/submodels/dXJuOmE_YWE/submodelElements/P/value/updated"; got != want {
		t.Errorf("topic = %s, want %s", got, want)
	}

	if got, want := BasyxMQTTTopic("urn:a?aa", "Nest.Inner"),
		"sm-repository/sm-repo/submodels/dXJuOmE_YWE/submodelElements/Nest.Inner/value/updated"; got != want {
		t.Errorf("nested topic = %s, want %s", got, want)
	}
}

func TestResolveBasyxTopic_DerivesTheMQTTTopicAfterDiscovery(t *testing.T) {
	cfg, err := LoadConfig(env(map[string]string{"ORDERING_CONFIG": "mongo-mqtt"}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	cfg.SubmodelID = "urn:ordering:mqtt:probe:submodel" // as discovery would set it

	if err := cfg.ResolveBasyxTopic(); err != nil {
		t.Fatalf("ResolveBasyxTopic: %v", err)
	}
	// The literal, not BasyxMQTTTopic(...) — comparing the function under test
	// against itself would pass for any construction, right or wrong.
	want := "sm-repository/sm-repo/submodels/" +
		"dXJuOm9yZGVyaW5nOm1xdHQ6cHJvYmU6c3VibW9kZWw/submodelElements/OrderingProbe/value/updated"
	if cfg.BasyxTopic != want {
		t.Errorf("BasyxTopic =\n  %s\nwant\n  %s", cfg.BasyxTopic, want)
	}
}

// A wildcard cannot be equal to the other arm's topic and can still swallow it,
// so equality alone would not catch this.
func TestResolveBasyxTopic_RejectsAWildcardOnMQTT(t *testing.T) {
	for _, topics := range []map[string]string{
		{"ORDERING_BASYX_TOPIC": "sm-repository/#"},
		{"ORDERING_ADAPTER_TOPIC": "#"},
		{"ORDERING_ADAPTER_TOPIC": "ordering/+/events"},
	} {
		vars := map[string]string{"ORDERING_CONFIG": "mongo-mqtt"}
		for k, v := range topics {
			vars[k] = v
		}
		cfg, err := LoadConfig(env(vars))
		if err == nil {
			cfg.SubmodelID = "urn:ordering:mqtt:probe:submodel"
			err = cfg.ResolveBasyxTopic()
		}
		if err == nil {
			t.Errorf("%v was accepted, want a wildcard rejection", topics)
		}
	}
}

// The same filters are legitimate topic names on Kafka, where '#' and '+' carry
// no meaning — the guard must not leak across transports.
func TestLoadConfig_WildcardCharactersAreFineOnKafka(t *testing.T) {
	if _, err := LoadConfig(env(map[string]string{
		"ORDERING_CONFIG":        "mongo-kafka",
		"ORDERING_ADAPTER_TOPIC": "weird#topic",
	})); err != nil {
		t.Errorf("LoadConfig: %v", err)
	}
}

func TestResolveBasyxTopic_KeepsAPinnedTopic(t *testing.T) {
	cfg, err := LoadConfig(env(map[string]string{
		"ORDERING_CONFIG":      "mongo-mqtt",
		"ORDERING_BASYX_TOPIC": "pinned/topic",
	}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	cfg.SubmodelID = "urn:ordering:mqtt:probe:submodel"

	if err := cfg.ResolveBasyxTopic(); err != nil {
		t.Fatalf("ResolveBasyxTopic: %v", err)
	}
	if cfg.BasyxTopic != "pinned/topic" {
		t.Errorf("BasyxTopic = %q, want the pinned topic", cfg.BasyxTopic)
	}
}

// Without a submodel there is no topic to subscribe to, and a wildcard is not
// an acceptable fallback — it would also match the adapter's arm.
func TestResolveBasyxTopic_WithoutAProbeIsAnError(t *testing.T) {
	cfg, err := LoadConfig(env(map[string]string{"ORDERING_CONFIG": "mongo-mqtt"}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}

	if err := cfg.ResolveBasyxTopic(); err == nil {
		t.Fatal("expected an error when the probe submodel is unknown")
	}
}

func TestResolveBasyxTopic_RejectsADerivedTopicThatCollides(t *testing.T) {
	cfg, err := LoadConfig(env(map[string]string{"ORDERING_CONFIG": "mongo-mqtt"}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	cfg.SubmodelID = "urn:ordering:mqtt:probe:submodel"
	cfg.AdapterTopic = BasyxMQTTTopic(cfg.SubmodelID, cfg.ElementPath)

	if err := cfg.ResolveBasyxTopic(); err == nil {
		t.Fatal("expected an error when the derived topic is the adapter's")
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
	// Not "> 0" but "large enough to resolve a sub-percent defect rate": a gate
	// of 100 passed five times in a row against a defect present at ~0.5 %, and
	// the harness was called clean on the strength of it. See DefaultGateOps.
	if cfg.GateOps < 1000 {
		t.Errorf("GateOps = %d, want >= 1000 — a smaller gate cannot resolve a sub-percent defect rate",
			cfg.GateOps)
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

// The backend is derived from the PostgreSQL DSNs rather than named separately,
// so a run cannot be configured for one database and pointed at the other. The
// failure that would cause is silent and total: a change stream on a MongoDB
// nothing writes to records no commit, and every arm reports every event lost.

func TestLoadConfig_NoPostgresDSNsMeansTheMongoDBBackend(t *testing.T) {
	cfg, err := LoadConfig(env(map[string]string{"ORDERING_CONFIG": "mongo-kafka"}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.Backend != BackendMongo {
		t.Errorf("Backend = %q, want %q", cfg.Backend, BackendMongo)
	}
}

func TestLoadConfig_BothPostgresDSNsSelectThePostgresBackend(t *testing.T) {
	cfg, err := LoadConfig(env(map[string]string{
		"ORDERING_CONFIG":       "postgres-kafka",
		"ORDERING_PG_QUERY_URI": "postgres://u@h/db?sslmode=disable",
		"ORDERING_PG_REPL_URI":  "postgres://u@h/db?sslmode=disable&replication=database",
	}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.Backend != BackendPostgres {
		t.Fatalf("Backend = %q, want %q", cfg.Backend, BackendPostgres)
	}
	if got := cfg.Backend.Arms(); len(got) != 1 || got[0] != ArmAdapter {
		t.Errorf("Arms() = %v, want [%s] — BaSyx Go ships no in-request publisher to compare against",
			got, ArmAdapter)
	}
}

func TestLoadConfig_OnePostgresDSNAloneIsAnError(t *testing.T) {
	for name, kv := range map[string]map[string]string{
		"query only": {"ORDERING_PG_QUERY_URI": "postgres://u@h/db"},
		"repl only":  {"ORDERING_PG_REPL_URI": "postgres://u@h/db?replication=database"},
	} {
		kv["ORDERING_CONFIG"] = "postgres-kafka"
		if _, err := LoadConfig(env(kv)); err == nil {
			t.Errorf("%s: LoadConfig accepted a half-configured PostgreSQL ground truth; "+
				"want an error rather than a silent fall back to MongoDB", name)
		}
	}
}

func TestBackendArms_MongoDBHasBothPublishers(t *testing.T) {
	got := BackendMongo.Arms()
	if len(got) != 2 || got[0] != ArmBasyx || got[1] != ArmAdapter {
		t.Errorf("Arms() = %v, want [%s %s]", got, ArmBasyx, ArmAdapter)
	}
}

// TestLoadConfig_RecordsTheStackStart: run-ordering.sh names the stack start
// each repeat runs on, and the result file must carry it for the aggregate to
// count starts rather than repeats.
func TestLoadConfig_RecordsTheStackStart(t *testing.T) {
	cfg, err := LoadConfig(env(map[string]string{
		"ORDERING_CONFIG":      "postgres-kafka",
		"ORDERING_STACK_START": " 20261206T101500Z/2 ",
	}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.StackStart != "20261206T101500Z/2" {
		t.Errorf("StackStart = %q, want the trimmed value", cfg.StackStart)
	}

	cfg, err = LoadConfig(env(map[string]string{"ORDERING_CONFIG": "postgres-kafka"}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.StackStart != "" {
		t.Errorf("StackStart = %q without ORDERING_STACK_START, want empty", cfg.StackStart)
	}
}

// outboxEnv is the configuration of a run with the BaSyx Go outbox arm:
// PostgreSQL, Kafka, the pcn workload.
func outboxEnv(extra map[string]string) map[string]string {
	kv := map[string]string{
		"ORDERING_CONFIG":         "postgres-kafka-outbox",
		"ORDERING_PG_QUERY_URI":   "postgres://u@h/db?sslmode=disable",
		"ORDERING_PG_REPL_URI":    "postgres://u@h/db?sslmode=disable&replication=database",
		"ORDERING_WORKLOAD":       "pcn",
		"ORDERING_INCLUDE_OUTBOX": "1",
	}
	for k, v := range extra {
		kv[k] = v
	}
	return kv
}

func TestLoadConfig_OutboxIsOffByDefault(t *testing.T) {
	kv := outboxEnv(nil)
	delete(kv, "ORDERING_INCLUDE_OUTBOX")
	cfg, err := LoadConfig(env(kv))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.IncludeOutbox {
		t.Error("IncludeOutbox set without ORDERING_INCLUDE_OUTBOX")
	}
	if got := cfg.Arms(); len(got) != 1 || got[0] != ArmAdapter {
		t.Errorf("Arms() = %v, want [%s]", got, ArmAdapter)
	}
}

func TestLoadConfig_OutboxAddsItsArmAndTopic(t *testing.T) {
	cfg, err := LoadConfig(env(outboxEnv(nil)))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if !cfg.IncludeOutbox || cfg.OutboxTopic != DefaultOutboxTopic || DefaultOutboxTopic != "basyx-outbox-events" {
		t.Errorf("IncludeOutbox=%v OutboxTopic=%q", cfg.IncludeOutbox, cfg.OutboxTopic)
	}
	if got := cfg.Arms(); len(got) != 2 || got[0] != ArmAdapter || got[1] != ArmBasyxOutbox {
		t.Errorf("Arms() = %v, want [%s %s]", got, ArmAdapter, ArmBasyxOutbox)
	}

	cfg, err = LoadConfig(env(outboxEnv(map[string]string{
		"ORDERING_OUTBOX_TOPIC":   "custom-outbox",
		"ORDERING_INCLUDE_BRIDGE": "1",
	})))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.OutboxTopic != "custom-outbox" {
		t.Errorf("OutboxTopic = %q, want the override", cfg.OutboxTopic)
	}
	if got := cfg.Arms(); len(got) != 3 || got[1] != ArmBridge || got[2] != ArmBasyxOutbox {
		t.Errorf("Arms() = %v, want [adapter bridge basyx-outbox]", got)
	}
}

func TestLoadConfig_OutboxTopicMustBeDistinct(t *testing.T) {
	for name, extra := range map[string]map[string]string{
		"adapter": {"ORDERING_OUTBOX_TOPIC": DefaultAdapterTopic},
		"bridge":  {"ORDERING_OUTBOX_TOPIC": "b", "ORDERING_BRIDGE_TOPIC": "b", "ORDERING_INCLUDE_BRIDGE": "1"},
		"basyx":   {"ORDERING_OUTBOX_TOPIC": DefaultBasyxKafkaTopic},
	} {
		if _, err := LoadConfig(env(outboxEnv(extra))); err == nil || !strings.Contains(err.Error(), "ORDERING_OUTBOX_TOPIC") {
			t.Errorf("%s: err = %v, want a topic collision naming ORDERING_OUTBOX_TOPIC", name, err)
		}
	}
}

func TestLoadConfig_OutboxNeedsPostgresKafkaAndPCN(t *testing.T) {
	mongo := outboxEnv(nil)
	delete(mongo, "ORDERING_PG_QUERY_URI")
	delete(mongo, "ORDERING_PG_REPL_URI")
	sweep := outboxEnv(nil)
	delete(sweep, "ORDERING_WORKLOAD")
	for name, kv := range map[string]map[string]string{
		"mongodb":     mongo,
		"mqtt":        outboxEnv(map[string]string{"ORDERING_TRANSPORT": "mqtt"}),
		"value sweep": sweep,
	} {
		if _, err := LoadConfig(env(kv)); err == nil || !strings.Contains(err.Error(), "ORDERING_INCLUDE_OUTBOX") {
			t.Errorf("%s: err = %v, want the outbox arm rejected", name, err)
		}
	}
}

func TestLoadConfig_OptInSwitchesParseStrictly(t *testing.T) {
	for _, key := range []string{"ORDERING_INCLUDE_OUTBOX", "ORDERING_INCLUDE_BRIDGE"} {
		for raw, want := range map[string]bool{"": false, "0": false, "false": false, "1": true, "true": true, " TRUE ": true} {
			got, err := envBool(env(map[string]string{key: raw}), key)
			if err != nil || got != want {
				t.Errorf("envBool(%s=%q) = %v, %v; want %v, nil", key, raw, got, err, want)
			}
		}
	}
}

func TestLoadConfig_OutboxZeroLeavesTheArmOff(t *testing.T) {
	cfg, err := LoadConfig(env(outboxEnv(map[string]string{"ORDERING_INCLUDE_OUTBOX": "0"})))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.IncludeOutbox {
		t.Error("ORDERING_INCLUDE_OUTBOX=0 switched the outbox arm on")
	}
	if got := cfg.Arms(); len(got) != 1 || got[0] != ArmAdapter {
		t.Errorf("Arms() = %v, want [%s]", got, ArmAdapter)
	}
}

func TestLoadConfig_RejectsAnUnreadableOptInSwitch(t *testing.T) {
	for _, key := range []string{"ORDERING_INCLUDE_OUTBOX", "ORDERING_INCLUDE_BRIDGE"} {
		_, err := LoadConfig(env(outboxEnv(map[string]string{key: "yes"})))
		if err == nil || !strings.Contains(err.Error(), key) {
			t.Errorf("%s=yes: err = %v, want an error naming %s", key, err, key)
		}
	}
}

func TestLoadConfig_NATSRunHasTheAdapterAlone(t *testing.T) {
	cfg, err := LoadConfig(env(map[string]string{"ORDERING_CONFIG": "mongo-nats-c2b"}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.Transport != TransportNATS {
		t.Errorf("Transport = %q, want %q (inferred from the label)", cfg.Transport, TransportNATS)
	}
	if cfg.NATSURL != "nats://localhost:4222" {
		t.Errorf("NATSURL = %q, want the default nats://localhost:4222", cfg.NATSURL)
	}
	if cfg.HasBasyxArm() {
		t.Error("HasBasyxArm() = true on NATS — BaSyx Java ships no NATS publisher")
	}
	if got := cfg.Arms(); len(got) != 1 || got[0] != ArmAdapter {
		t.Errorf("Arms() = %v, want [%s]", got, ArmAdapter)
	}
	// The backend's own arm list must not be mutated by dropping the BaSyx arm.
	if got := BackendMongo.Arms(); len(got) != 2 {
		t.Errorf("BackendMongo.Arms() = %v after a NATS config, want both arms", got)
	}
}

func TestLoadConfig_ParsesTheNATSTransportExplicitly(t *testing.T) {
	cfg, err := LoadConfig(env(map[string]string{
		"ORDERING_CONFIG":    "mongo-c2b",
		"ORDERING_TRANSPORT": "NATS",
		"ORDERING_NATS_URL":  "nats://broker:4222",
	}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.Transport != TransportNATS || cfg.NATSURL != "nats://broker:4222" {
		t.Errorf("Transport, NATSURL = %q, %q", cfg.Transport, cfg.NATSURL)
	}
}

func TestHasBasyxArm_OnlyBasyxJavaOverKafkaOrMQTT(t *testing.T) {
	for _, tc := range []struct {
		backend   Backend
		transport Transport
		want      bool
	}{
		{BackendMongo, TransportKafka, true},
		{BackendMongo, TransportMQTT, true},
		{BackendMongo, TransportNATS, false},
		{BackendPostgres, TransportKafka, false},
		{BackendPostgres, TransportMQTT, false},
	} {
		c := Config{Backend: tc.backend, Transport: tc.transport}
		if got := c.HasBasyxArm(); got != tc.want {
			t.Errorf("%s/%s: HasBasyxArm() = %v, want %v", tc.backend, tc.transport, got, tc.want)
		}
	}
}

func TestRenderLatencyAggregate_NamesTheMissingBasyxPublisher(t *testing.T) {
	for _, tc := range []struct {
		backend   Backend
		transport Transport
		want      string
	}{
		{BackendMongo, TransportNATS, "BaSyx Java ships no NATS publisher"},
		{BackendPostgres, TransportMQTT, "BaSyx Go ships no in-request publisher"},
		// Mongo/Kafka without BaSyx cells must not claim BaSyx Java lacks a Kafka publisher.
		{BackendMongo, TransportKafka, "this run has no BaSyx arm"},
	} {
		agg := LatencyAggregate{Config: "x", Backend: tc.backend, Transport: tc.transport, GateClean: true,
			Cells: []LatencyCell{{Arm: ArmAdapter, Concurrency: 1}}}
		if got := renderLatencyAggregate(agg); !strings.Contains(got, tc.want) {
			t.Errorf("%s/%s: report lacks %q:\n%s", tc.backend, tc.transport, tc.want, got)
		}
	}
	// With a BaSyx arm there is nothing to explain.
	agg := LatencyAggregate{Config: "x", Backend: BackendMongo, Transport: TransportKafka, GateClean: true,
		Cells: []LatencyCell{{Arm: ArmBasyx, Concurrency: 1}, {Arm: ArmAdapter, Concurrency: 1}}}
	if got := renderLatencyAggregate(agg); strings.Contains(got, "One arm only") {
		t.Errorf("two-arm report claims one arm:\n%s", got)
	}
}
