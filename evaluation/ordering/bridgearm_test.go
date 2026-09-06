package ordering

import "testing"

// These cover the bridge arm's opt-in plumbing (Config.Arms, topic
// distinctness, the pipeline-arm predicate/label) — the parts of the #179
// bridge-benchmark work that need no Docker. The BEE-JSON shape
// (ensureProbeBEE) and the real harness run are exercised by the
// integration-tagged tests and the real infrastructure run respectively, not
// here.

func TestConfigArms_OmitsBridgeByDefault(t *testing.T) {
	cfg, err := LoadConfig(env(map[string]string{"ORDERING_CONFIG": "mongo-kafka"}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	got := cfg.Arms()
	if len(got) != 2 || got[0] != ArmBasyx || got[1] != ArmAdapter {
		t.Errorf("Arms() = %v, want [%s %s] — an unset ORDERING_INCLUDE_BRIDGE must reproduce "+
			"every existing arm's behavior unchanged", got, ArmBasyx, ArmAdapter)
	}
}

func TestConfigArms_IncludesBridgeWhenOptedIn(t *testing.T) {
	cfg, err := LoadConfig(env(map[string]string{
		"ORDERING_CONFIG":         "mongo-kafka",
		"ORDERING_INCLUDE_BRIDGE": "1",
	}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	got := cfg.Arms()
	if len(got) != 3 || got[2] != ArmBridge {
		t.Errorf("Arms() = %v, want [%s %s %s]", got, ArmBasyx, ArmAdapter, ArmBridge)
	}
}

func TestConfigArms_PostgresPlusBridgeIsAdapterAndBridgeOnly(t *testing.T) {
	cfg, err := LoadConfig(env(map[string]string{
		"ORDERING_CONFIG":         "postgres-kafka",
		"ORDERING_PG_QUERY_URI":   "postgres://u@h/db?sslmode=disable",
		"ORDERING_PG_REPL_URI":    "postgres://u@h/db?sslmode=disable&replication=database",
		"ORDERING_INCLUDE_BRIDGE": "1",
	}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	got := cfg.Arms()
	if len(got) != 2 || got[0] != ArmAdapter || got[1] != ArmBridge {
		t.Errorf("Arms() = %v, want [%s %s] — BaSyx Go ships no in-request publisher to compare against",
			got, ArmAdapter, ArmBridge)
	}
}

func TestLoadConfig_RejectsBridgeTopicCollidingWithAdapter(t *testing.T) {
	_, err := LoadConfig(env(map[string]string{
		"ORDERING_CONFIG":         "mongo-kafka",
		"ORDERING_INCLUDE_BRIDGE": "1",
		"ORDERING_ADAPTER_TOPIC":  "shared",
		"ORDERING_BRIDGE_TOPIC":   "shared",
	}))
	if err == nil {
		t.Fatal("expected an error when the bridge and adapter arms are pointed at one topic")
	}
}

func TestLoadConfig_RejectsBridgeTopicCollidingWithBasyx(t *testing.T) {
	_, err := LoadConfig(env(map[string]string{
		"ORDERING_CONFIG":         "mongo-kafka",
		"ORDERING_INCLUDE_BRIDGE": "1",
		"ORDERING_BASYX_TOPIC":    "shared",
		"ORDERING_BRIDGE_TOPIC":   "shared",
	}))
	if err == nil {
		t.Fatal("expected an error when the bridge and basyx arms are pointed at one topic")
	}
}

func TestLoadConfig_BridgeTopicCollisionIgnoredWhenBridgeNotIncluded(t *testing.T) {
	// The same topic value as the adapter's is fine when nothing will ever
	// start a recorder on it.
	cfg, err := LoadConfig(env(map[string]string{
		"ORDERING_CONFIG":        "mongo-kafka",
		"ORDERING_ADAPTER_TOPIC": "shared",
		"ORDERING_BRIDGE_TOPIC":  "shared",
	}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.IncludeBridge {
		t.Fatalf("IncludeBridge = true, want false")
	}
}

func TestIsPipelineArm(t *testing.T) {
	cases := map[Arm]bool{
		ArmAdapter: true,
		ArmBridge:  true,
		ArmBasyx:   false,
	}
	for arm, want := range cases {
		if got := isPipelineArm(arm); got != want {
			t.Errorf("isPipelineArm(%s) = %v, want %v", arm, got, want)
		}
	}
}

func TestPipelineArmLabel(t *testing.T) {
	if got := pipelineArmLabel(ArmAdapter); got != "Adapter" {
		t.Errorf("pipelineArmLabel(ArmAdapter) = %q, want %q", got, "Adapter")
	}
	if got := pipelineArmLabel(ArmBridge); got != "Bridge" {
		t.Errorf("pipelineArmLabel(ArmBridge) = %q, want %q", got, "Bridge")
	}
}
