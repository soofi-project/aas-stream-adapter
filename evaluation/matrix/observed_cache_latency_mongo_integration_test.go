//go:build integration

package matrix

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// TestObservedCacheLatencyMongo measures end-to-end publish latency for the
// materialized observed-state cache on MongoDB (BaSyx Java), for both
// registration arms (exact-match vs. ancestor) under
// EVENT_PERSPECTIVE=observable, once with EVENT_PERSPECTIVE_CACHE=on and
// once with =off. This is the empirical basis for the paper's
// "Two Perspectives" contribution, replacing a qualitative-only claim with
// measured numbers.
//
// This is also the first end-to-end coverage of the Mongo × observable ×
// cache path at all — the only existing observable-perspective integration
// test is PostgreSQL-only, even though cmd/bridge/wiring.go wires a
// symmetric Mongo SeedReader. A failure here that traces to a real bug in
// that path (not a harness issue) is this task's to fix, not a follow-up.
//
// cache-on and cache-off run as two separate bridge processes (env is read
// once at startup), each against its OWN fresh MongoDB infra — not because
// of a replication-slot-style exclusivity constraint (MongoDB has none), but
// because of a real, orthogonal bug this benchmark surfaced while under
// development: cmd/bridge always wires a second, independent AAS-kind
// source (buildAasSource in wiring.go) alongside the submodel source, and
// for MongoDB that source's startup scan decodes every existing document in
// the (shared) collection strictly as an AssetAdministrationShell — it does
// not skip non-shell documents. A bridge started against a MongoDB instance
// that already holds Submodel documents (exactly what the first subtest,
// cache_on, leaves behind) crashes at startup with "stored document does
// not match the mapping's assumptions ... Expected ... but got Submodel".
// TestBridgeMongoMatrix/TestBridgePostgresObservable never surface this
// because each of their bridges is the first (and only) writer against a
// freshly started, empty instance. This is a general AAS-source-vs-
// pre-existing-data robustness gap, unrelated to EVENT_PERSPECTIVE or
// EVENT_PERSPECTIVE_CACHE (it reproduces regardless of either), so it is
// worked around here rather than fixed in cmd/bridge/internal/source/mongo —
// see the task discussion for why this is flagged as a separate follow-up
// rather than fixed in place.
func TestObservedCacheLatencyMongo(t *testing.T) {
	ctx := context.Background()
	natsURL := startNATS(ctx, t)
	bin := buildBridge(ctx, t)
	ops, warmup := observedCacheLatencyOpsAndWarmup(t)

	for _, cacheState := range []string{"on", "off"} {
		cacheState := cacheState
		t.Run("cache_"+cacheState, func(t *testing.T) {
			in := startInfra(ctx, t)
			cellName := "ocl-mongo-" + cacheState
			exactSubject := cellName + "-exact"
			ancestorSubject := cellName + "-ancestor"
			p := startBridge(ctx, t, bin, in.mongoHostURI, natsURL, cellName+"-events", cellName+"-cp",
				map[string]string{"EVENT_PERSPECTIVE": "observable", "EVENT_PERSPECTIVE_CACHE": cacheState})
			api := NewBasyxAPI(in.basyxURL)

			submodelID := fmt.Sprintf("https://example.com/sm/%s-%d", cellName, time.Now().UnixNano())
			if err := api.CreateSubmodel(observedCacheLatencySubmodel(submodelID, exactSubject, ancestorSubject)); err != nil {
				t.Fatalf("create submodel: %v", err)
			}

			exactSub, ancestorSub := establishObservedCacheLatencySubjects(t, api, natsURL, submodelID, exactSubject, ancestorSubject, p)
			defer exactSub.close()
			defer ancestorSub.close()

			exact, ancestor, _ := runObservedCacheLatencyBlock(t, api, submodelID, p, exactSub, ancestorSub, 0, ops, warmup)
			reportObservedCacheLatency(t, "mongo_cache_"+cacheState, "mongo", cacheState, exact, ancestor, ops, warmup)
		})
	}
}
