//go:build integration

package matrix

import (
	"os"
	"strconv"
	"testing"
	"time"
)

// Shared block-measurement machinery for TestObservedCacheLatencyMongo/
// Postgres: one submodel carries BOTH a BEE_EXACT (observes Prop1 directly —
// relExact, cache never consulted) and a BEE_ANCESTOR (observes the whole
// submodel — relChangeBelow, cache.Get() + freshness-barrier gate) against
// the same writes to Prop1, so every measured write produces one sample on
// each arm, correlated by an embedded sequence token (see
// observed_cache_latency_nats_test.go).

// observedCacheLatencyOpsAndWarmup reads OBSERVED_CACHE_LATENCY_OPS/_WARMUP,
// falling back to conservative defaults that keep one block well inside a
// matrix cell's 30-minute integration timeout. Override for a paper-quality
// run (the design plan calls for 200 ops).
func observedCacheLatencyOpsAndWarmup(t *testing.T) (ops, warmup int) {
	t.Helper()
	return envInt(t, "OBSERVED_CACHE_LATENCY_OPS", 15), envInt(t, "OBSERVED_CACHE_LATENCY_WARMUP", 3)
}

func envInt(t *testing.T, key string, def int) int {
	t.Helper()
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		t.Fatalf("matrix: %s=%q: %v", key, v, err)
	}
	return n
}

// observedCacheLatencySubmodel builds the shared fixture: Prop1 plus
// BEE_EXACT (observedPath "Prop1") and BEE_ANCESTOR (observedPath ""),
// publishing to exactSubject/ancestorSubject respectively.
func observedCacheLatencySubmodel(submodelID, exactSubject, ancestorSubject string) map[string]any {
	return bridgeSubmodel(submodelID, "ObservedCacheLatency", []map[string]any{
		{modelType: "Property", idShort: "Prop1", valueType: "xs:string", value: "before"},
	}, []beeDef{
		{idShort: "BEE_EXACT", observedPath: "Prop1", subject: exactSubject},
		{idShort: "BEE_ANCESTOR", observedPath: "", subject: ancestorSubject},
	})
}

// runObservedCacheLatencyBlock issues `ops` measured writes (plus `warmup`
// discarded ones), each patching Prop1 to a fresh monotonic token (starting
// at tokenStart+1), and returns the per-token commit-to-arrival latency each
// arm's subscription recorded, plus the next unused token.
//
// Writes are sequential — the design plan's documented fallback when a
// concurrent/pipelined writer isn't needed: at this benchmark's fixed low op
// rate, waiting for both arms' arrival before issuing the next write keeps
// the measurement simple without materially affecting the barrier-wait cost
// under measurement (that cost is paid once per commit, not amortized across
// concurrent writes).
func runObservedCacheLatencyBlock(t *testing.T, api *BasyxAPI, submodelID string, p *bridgeProc, exactSub, ancestorSub *tokenSubscription, tokenStart int64, ops, warmup int) (exact, ancestor map[int64]time.Duration, nextToken int64) {
	t.Helper()
	exact = map[int64]time.Duration{}
	ancestor = map[int64]time.Duration{}
	tok := tokenStart

	write := func(record bool) {
		tok++
		commitAt := time.Now()
		if err := api.PatchElementValue(submodelID, strconv.FormatInt(tok, 10), "Prop1"); err != nil {
			t.Fatalf("mutate token %d: %v", tok, err)
		}
		exactLat, exactOK := exactSub.latencyFor(tok, commitAt, 45*time.Second)
		ancestorLat, ancestorOK := ancestorSub.latencyFor(tok, commitAt, 45*time.Second)
		if !record {
			return
		}
		if !exactOK {
			t.Errorf("exact arm: token %d: no arrival within timeout\nstderr: %s", tok, p.stderrForDiagnostics())
		} else {
			exact[tok] = exactLat
		}
		if !ancestorOK {
			t.Errorf("ancestor arm: token %d: no arrival within timeout\nstderr: %s", tok, p.stderrForDiagnostics())
		} else {
			ancestor[tok] = ancestorLat
		}
	}

	for i := 0; i < warmup; i++ {
		write(false)
	}
	for i := 0; i < ops; i++ {
		write(true)
	}
	return exact, ancestor, tok
}

// establishObservedCacheLatencySubjects proves the maintainer has indexed
// submodelID's two BEEs (both must be routable before either token
// subscription is created) and returns fresh subscriptions on both subjects.
func establishObservedCacheLatencySubjects(t *testing.T, api *BasyxAPI, natsURL, submodelID, exactSubject, ancestorSubject string, p *bridgeProc) (exactSub, ancestorSub *tokenSubscription) {
	t.Helper()
	waitForRoutedTrigger(t, api, natsURL, submodelID, "Prop1", exactSubject, "observed-cache-latency: seed exact", p)
	waitForRoutedTrigger(t, api, natsURL, submodelID, "Prop1", ancestorSubject, "observed-cache-latency: seed ancestor", p)

	exactSub, err := startTokenSubscription(natsURL, exactSubject)
	if err != nil {
		t.Fatalf("exact arm subscription: %v", err)
	}
	t.Cleanup(exactSub.close) // safety net against a leak on an intervening t.Fatalf; close() is idempotent
	ancestorSub, err = startTokenSubscription(natsURL, ancestorSubject)
	if err != nil {
		exactSub.close()
		t.Fatalf("ancestor arm subscription: %v", err)
	}
	t.Cleanup(ancestorSub.close)
	return exactSub, ancestorSub
}

func reportObservedCacheLatency(t *testing.T, config, backend, cacheState string, exact, ancestor map[int64]time.Duration, ops, warmup int) {
	t.Helper()
	result := ObservedCacheLatencyResult{
		Config:    config,
		Timestamp: time.Now(),
		Ops:       ops,
		WarmupOps: warmup,
		Arms: []ArmLatency{
			summarizeArm(backend, cacheState, "exact", exact),
			summarizeArm(backend, cacheState, "ancestor", ancestor),
		},
		PairedDelta: pairDeltas(backend, cacheState, exact, ancestor),
	}
	path, err := WriteObservedCacheLatencyResult("results", result)
	if err != nil {
		t.Fatalf("write result: %v", err)
	}
	t.Logf("%s\n%s\n-> %s", config, RenderObservedCacheLatencyReport(result), path)
}
