package writepath

import (
	"fmt"
	"strconv"
	"strings"
)

// Config holds one run's parameters, read from WRITEPATH_* env vars.
type Config struct {
	// BasyxURL is the AAS environment base URL (WRITEPATH_BASYX_URL). Both
	// runtimes serve the API at the root — no /api/v3.0 prefix.
	BasyxURL string
	// ConfigLabel names the arm the numbers belong to, e.g. "mongo-c2b"
	// (WRITEPATH_CONFIG). Empty means no run was requested — the integration
	// entry skips.
	ConfigLabel string
	// Concurrency is the sweep's worker counts (WRITEPATH_CONCURRENCY,
	// comma-separated).
	Concurrency []int
	// Ops is the measured op count per cell (WRITEPATH_OPS).
	Ops int
	// WarmupOps is the discarded op count per cell, run before measuring —
	// JVM warmup (WRITEPATH_WARMUP_OPS).
	WarmupOps int
	// WorkingSet is the number of PATCH targets to discover (WRITEPATH_WORKINGSET).
	WorkingSet int
	// OutDir is where result JSONs land (WRITEPATH_OUT). The default is
	// relative to the package directory, where `go test` runs.
	OutDir string
	// MongoDBURI is the MongoDB connection string for the amplification probe
	// (WRITEPATH_MONGODB_URI). Empty = no MongoDB amplification collected.
	MongoDBURI string
	// PreImageRetentionSec is expireAfterSeconds set on the pre-image
	// collection (WRITEPATH_PREIMAGE_RETENTION_SEC). Meaningful only for C2b.
	PreImageRetentionSec int64
	// PostgresDSN is the PostgreSQL connection string for the amplification
	// probe (WRITEPATH_POSTGRES_DSN). Empty = no Postgres amplification.
	PostgresDSN string
	// TargetsFile supplies the working set as a JSON file instead of
	// discovering it over the API (WRITEPATH_TARGETS). Required at evaluation
	// scale on MongoDB, where BaSyx cannot page GET /submodels at all; empty
	// falls back to DiscoverWorkingSet. See LoadTargets.
	TargetsFile string
}

func envInt(getenv func(string) string, key string, def, minimum int) (int, error) {
	raw := getenv(key)
	if raw == "" {
		return def, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("writepath: %s=%q: %w", key, raw, err)
	}
	if n < minimum {
		return 0, fmt.Errorf("writepath: %s=%d: must be >= %d", key, n, minimum)
	}
	return n, nil
}

// LoadConfig reads the run parameters via getenv (pass os.Getenv), applying
// defaults for everything but the arm label.
func LoadConfig(getenv func(string) string) (Config, error) {
	cfg := Config{
		BasyxURL:    getenv("WRITEPATH_BASYX_URL"),
		ConfigLabel: getenv("WRITEPATH_CONFIG"),
		OutDir:      getenv("WRITEPATH_OUT"),
	}
	if cfg.BasyxURL == "" {
		cfg.BasyxURL = "http://localhost:8081"
	}
	if cfg.OutDir == "" {
		cfg.OutDir = "results"
	}
	var err error
	if cfg.Ops, err = envInt(getenv, "WRITEPATH_OPS", 1000, 1); err != nil {
		return Config{}, err
	}
	if cfg.WarmupOps, err = envInt(getenv, "WRITEPATH_WARMUP_OPS", 200, 0); err != nil {
		return Config{}, err
	}
	if cfg.WorkingSet, err = envInt(getenv, "WRITEPATH_WORKINGSET", 100, 1); err != nil {
		return Config{}, err
	}
	cfg.MongoDBURI = getenv("WRITEPATH_MONGODB_URI")
	cfg.PostgresDSN = getenv("WRITEPATH_POSTGRES_DSN")
	cfg.TargetsFile = getenv("WRITEPATH_TARGETS")
	if raw := getenv("WRITEPATH_PREIMAGE_RETENTION_SEC"); raw != "" {
		n, parseErr := strconv.ParseInt(raw, 10, 64)
		if parseErr != nil {
			return Config{}, fmt.Errorf("writepath: WRITEPATH_PREIMAGE_RETENTION_SEC=%q: %w", raw, parseErr)
		}
		cfg.PreImageRetentionSec = n
	}

	raw := getenv("WRITEPATH_CONCURRENCY")
	if raw == "" {
		raw = "1,2,5,10,20,50"
	}
	for _, part := range strings.Split(raw, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(part))
		if err != nil {
			return Config{}, fmt.Errorf("writepath: WRITEPATH_CONCURRENCY=%q: %w", raw, err)
		}
		if n < 1 {
			return Config{}, fmt.Errorf("writepath: WRITEPATH_CONCURRENCY=%q: levels must be >= 1", raw)
		}
		cfg.Concurrency = append(cfg.Concurrency, n)
	}
	return cfg, nil
}
