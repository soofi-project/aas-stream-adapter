//go:build integration

package matrix

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// TestObservedCacheLatencyPostgres is TestObservedCacheLatencyMongo's
// PostgreSQL (BaSyx Go) counterpart. Both cache states run as sequential
// bridge restarts against ONE PostgreSQL/BaSyx-Go stack — the bridge's
// replication slot names are hardcoded (cmd/bridge/wiring.go), so two
// concurrent bridge processes against one database collide (the same
// constraint TestBridgePostgresObservable documents), unlike MongoDB where
// each cache state gets its own fresh infra for an unrelated reason (see
// the comment on TestObservedCacheLatencyMongo).
//
// The four restarts are ordered on/off/off/on (ABBA), each contributing a
// quarter of the total ops, to cancel first-order linear drift across the
// whole run (container/JIT warmup, background compaction, …) that a single
// on-then-off run would otherwise fold entirely into the cache-on-vs-off
// comparison.
func TestObservedCacheLatencyPostgres(t *testing.T) {
	ctx := context.Background()
	natsURL := startNATS(ctx, t)
	bin := buildBridge(ctx, t)
	stack := startPostgresStack(ctx, t)
	api := NewBasyxAPI(stack.basyxURL)
	totalOps, warmup := observedCacheLatencyOpsAndWarmup(t)
	blockOps := totalOps / 4
	if blockOps < 1 {
		blockOps = 1
	}

	exact := map[string]map[int64]time.Duration{"on": {}, "off": {}}
	ancestor := map[string]map[int64]time.Duration{"on": {}, "off": {}}
	var nextToken int64

	for i, cacheState := range []string{"on", "off", "off", "on"} {
		cellName := fmt.Sprintf("ocl-postgres-block%d-%s", i, cacheState)
		exactSubject := cellName + "-exact"
		ancestorSubject := cellName + "-ancestor"
		p := startPostgresBridge(ctx, t, bin, stack, natsURL, cellName+"-events", cellName+"-cp",
			map[string]string{"EVENT_PERSPECTIVE": "observable", "EVENT_PERSPECTIVE_CACHE": cacheState})

		submodelID := fmt.Sprintf("https://example.com/sm/%s-%d", cellName, time.Now().UnixNano())
		if err := api.CreateSubmodel(observedCacheLatencySubmodel(submodelID, exactSubject, ancestorSubject)); err != nil {
			t.Fatalf("block %d (%s): create submodel: %v", i, cacheState, err)
		}

		exactSub, ancestorSub := establishObservedCacheLatencySubjects(t, api, natsURL, submodelID, exactSubject, ancestorSubject, p)
		blockExact, blockAncestor, next := runObservedCacheLatencyBlock(t, api, submodelID, p, exactSub, ancestorSub, nextToken, blockOps, warmup)
		nextToken = next
		exactSub.close()
		ancestorSub.close()

		for tok, lat := range blockExact {
			exact[cacheState][tok] = lat
		}
		for tok, lat := range blockAncestor {
			ancestor[cacheState][tok] = lat
		}

		// Release this block's replication slot before the next block starts
		// its own bridge process against the same stack.
		p.stop()
	}

	for _, cacheState := range []string{"on", "off"} {
		reportObservedCacheLatency(t, "postgres_cache_"+cacheState, "postgres", cacheState,
			exact[cacheState], ancestor[cacheState], blockOps*2, warmup*2)
	}
}
