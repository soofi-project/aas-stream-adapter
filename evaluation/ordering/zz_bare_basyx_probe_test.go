//go:build integration

package ordering

// Ad hoc diagnostic, not part of the suite: times raw PATCH .../$value calls
// against BaSyx directly, no adapter/Kafka in the loop, to check whether the
// size-axis latency jump at 200 kB originates in BaSyx itself or downstream
// of it (CDC/diff/publish). Not committed.

import (
	"fmt"
	"os"
	"sort"
	"testing"
	"time"

	"github.com/soofi-project/aas-stream-adapter/evaluation/matrix"
)

func TestBareBasyxProbeLatency(t *testing.T) {
	url := os.Getenv("BARE_BASYX_URL")
	if url == "" {
		url = "http://localhost:8081"
	}
	submodelID := os.Getenv("BARE_SUBMODEL_ID")
	if submodelID == "" {
		t.Skip("set BARE_SUBMODEL_ID")
	}
	n := 20

	api := matrix.NewBasyxAPI(url)

	cfg := Config{SubmodelID: submodelID, ElementPath: "OrderingProbe"}
	if err := ensureProbeElement(api, cfg); err != nil {
		t.Fatalf("ensure top-level probe: %v", err)
	}
	if err := ensureNestedProbe(api, cfg); err != nil {
		t.Fatalf("ensure nested probe: %v", err)
	}

	run := func(label string, path ...string) {
		// warm-up, discarded
		for i := 0; i < 3; i++ {
			if err := api.PatchElementValue(submodelID, fmt.Sprintf("%d", i), path...); err != nil {
				t.Fatalf("%s warmup PATCH: %v", label, err)
			}
		}
		var d []time.Duration
		for i := 0; i < n; i++ {
			start := time.Now()
			if err := api.PatchElementValue(submodelID, fmt.Sprintf("%d", i+1000), path...); err != nil {
				t.Fatalf("%s PATCH %d: %v", label, i, err)
			}
			d = append(d, time.Since(start))
		}
		sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
		fmt.Printf("BARE %-10s n=%d p50=%v min=%v max=%v\n", label, n, d[n/2], d[0], d[n-1])
	}

	run("top-level", "OrderingProbe")
	run("nested", "Payload", "OrderingProbe")
}
