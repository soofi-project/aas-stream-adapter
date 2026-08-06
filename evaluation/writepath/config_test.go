package writepath

import (
	"slices"
	"testing"
)

func envMap(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestLoadConfig_Defaults(t *testing.T) {
	cfg, err := LoadConfig(envMap(nil))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.BasyxURL != "http://localhost:8081" {
		t.Errorf("BasyxURL = %q, want default http://localhost:8081", cfg.BasyxURL)
	}
	if cfg.ConfigLabel != "" {
		t.Errorf("ConfigLabel = %q, want empty (unset means skip)", cfg.ConfigLabel)
	}
	if want := []int{1, 2, 5, 10, 20, 50}; !slices.Equal(cfg.Concurrency, want) {
		t.Errorf("Concurrency = %v, want %v", cfg.Concurrency, want)
	}
	if cfg.Ops <= 0 || cfg.WarmupOps < 0 || cfg.WorkingSet <= 0 {
		t.Errorf("defaults not positive: ops=%d warmup=%d workingset=%d", cfg.Ops, cfg.WarmupOps, cfg.WorkingSet)
	}
	if cfg.OutDir != "results" {
		t.Errorf("OutDir = %q, want %q", cfg.OutDir, "results")
	}
}

func TestLoadConfig_AllOverridden(t *testing.T) {
	cfg, err := LoadConfig(envMap(map[string]string{
		"WRITEPATH_BASYX_URL":              "http://localhost:9999",
		"WRITEPATH_CONFIG":                 "mongo-c2b",
		"WRITEPATH_CONCURRENCY":            "1,5",
		"WRITEPATH_OPS":                    "200",
		"WRITEPATH_WARMUP_OPS":             "50",
		"WRITEPATH_WORKINGSET":             "5",
		"WRITEPATH_OUT":                    "out",
		"WRITEPATH_MONGODB_URI":            "mongodb://localhost:27017",
		"WRITEPATH_POSTGRES_DSN":           "postgres://user:pass@localhost:5432/aas",
		"WRITEPATH_PREIMAGE_RETENTION_SEC": "3600",
	}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.BasyxURL != "http://localhost:9999" || cfg.ConfigLabel != "mongo-c2b" ||
		cfg.Ops != 200 || cfg.WarmupOps != 50 || cfg.WorkingSet != 5 || cfg.OutDir != "out" {
		t.Errorf("cfg = %+v, want the overridden values", cfg)
	}
	if want := []int{1, 5}; !slices.Equal(cfg.Concurrency, want) {
		t.Errorf("Concurrency = %v, want %v", cfg.Concurrency, want)
	}
	if cfg.MongoDBURI != "mongodb://localhost:27017" {
		t.Errorf("MongoDBURI = %q, want mongodb://localhost:27017", cfg.MongoDBURI)
	}
	if cfg.PostgresDSN != "postgres://user:pass@localhost:5432/aas" {
		t.Errorf("PostgresDSN = %q, want postgres://user:pass@localhost:5432/aas", cfg.PostgresDSN)
	}
	if cfg.PreImageRetentionSec != 3600 {
		t.Errorf("PreImageRetentionSec = %d, want 3600", cfg.PreImageRetentionSec)
	}
}

func TestLoadConfig_MalformedNumbersAreErrors(t *testing.T) {
	for _, env := range []map[string]string{
		{"WRITEPATH_OPS": "many"},
		{"WRITEPATH_WARMUP_OPS": "-1"},
		{"WRITEPATH_WORKINGSET": "0"},
		{"WRITEPATH_CONCURRENCY": "1,zero"},
		{"WRITEPATH_CONCURRENCY": "0"},
		{"WRITEPATH_PREIMAGE_RETENTION_SEC": "not-a-number"},
	} {
		if _, err := LoadConfig(envMap(env)); err == nil {
			t.Errorf("LoadConfig(%v): want error, got nil", env)
		}
	}
}

func TestLoadConfigReadsTargetsFile(t *testing.T) {
	cfg, err := LoadConfig(func(k string) string {
		if k == "WRITEPATH_TARGETS" {
			return "/tmp/targets.json"
		}
		return ""
	})
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.TargetsFile != "/tmp/targets.json" {
		t.Errorf("TargetsFile = %q, want /tmp/targets.json", cfg.TargetsFile)
	}
}

func TestLoadConfigDefaultsToDiscovery(t *testing.T) {
	cfg, err := LoadConfig(func(string) string { return "" })
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.TargetsFile != "" {
		t.Errorf("TargetsFile = %q, want empty (discovery is the default)", cfg.TargetsFile)
	}
}
