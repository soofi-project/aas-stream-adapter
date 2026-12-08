//go:build integration

package matrix

import (
	"context"
	"fmt"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

// These tests restart the bridge against a live BaSyx stack and check what
// changes made while it was down reach a subscriber (#290). The restart keeps
// both checkpoints, as a deployment with a volume and a broker does: the
// pipeline's in the NATS checkpoint bucket, the index maintainer's in the file
// INDEX_CHECKPOINT_PATH names. While the bridge is down:
//
//   - X is created with a BasicEventElement observing the existing Z, and Z
//     is then patched. The patch must be delivered exactly once, routed
//     against the index the restart scans (which holds X's BEE).
//   - Y's self-observing BEE is removed and added back, then Y is patched.
//     The maintainer resumes before the removal, so it replays both changes,
//     which the scan already holds: the replay must not take the
//     registration out of the index, and the patch must arrive.
//
// The fail-stop path itself (the barrier timing out on such a commit) needs a
// lagging maintainer, which a live stack cannot produce on demand. It is
// covered by the component tests in internal/route (commit_boundary_test.go).

func TestBridgeMongoRestart(t *testing.T) {
	ctx := context.Background()
	in := startInfra(ctx, t)
	natsURL := startNATS(ctx, t)
	bin := buildBridge(ctx, t)
	start := func(env map[string]string) *bridgeProc {
		p := startBridge(ctx, t, bin, in.mongoHostURI, natsURL, "bridge-restart-events", "bridge-restart-cp", env)
		waitForLogMarker(t, p, `"msg":"route index ready"`, 120*time.Second, "mongo bridge")
		return p
	}
	runBridgeRestart(t, NewBasyxAPI(in.basyxURL), natsURL, "mongo", start)
}

func TestBridgePostgresRestart(t *testing.T) {
	ctx := context.Background()
	stack := startPostgresStack(ctx, t)
	natsURL := startNATS(ctx, t)
	bin := buildBridge(ctx, t)
	start := func(env map[string]string) *bridgeProc {
		return startPostgresBridge(ctx, t, bin, stack, natsURL, "bridge-pg-restart-events", "bridge-pg-restart-cp", env)
	}
	runBridgeRestart(t, NewBasyxAPI(stack.basyxURL), natsURL, "pg", start)
}

// scanSeedLine matches the maintainer's scan log line with a non-empty
// scan_commit_id.
var scanSeedLine = regexp.MustCompile(`"msg":"route: index built from scan"[^\n]*"scan_commit_id":"[^"]+"`)

func runBridgeRestart(t *testing.T, api *BasyxAPI, natsURL, cell string, start func(env map[string]string) *bridgeProc) {
	t.Helper()
	env := map[string]string{"INDEX_CHECKPOINT_PATH": filepath.Join(t.TempDir(), "index-cp")}
	stamp := time.Now().UnixNano()
	zID := fmt.Sprintf("https://example.com/sm/restart-%s-z-%d", cell, stamp)
	xID := fmt.Sprintf("https://example.com/sm/restart-%s-x-%d", cell, stamp)
	yID := fmt.Sprintf("https://example.com/sm/restart-%s-y-%d", cell, stamp)
	subjZ := fmt.Sprintf("restart-%s-z", cell)
	subjY := fmt.Sprintf("restart-%s-y", cell)
	prop := func(id, v string) map[string]any {
		return map[string]any{modelType: "Property", idShort: id, valueType: "xs:string", value: v}
	}
	yBEE := beeDef{idShort: "BEE_Y", observedPath: "PropQ", subject: subjY}
	ySubmodel := func(bees ...beeDef) map[string]any {
		return bridgeSubmodel(yID, "RestartY", []map[string]any{prop("PropQ", "q0")}, bees)
	}

	first := start(env)
	bridgeWarmup(t, api, first, natsFeed(natsURL), "restart-"+cell)
	must(t, "create Z", api.CreateSubmodel(bridgeSubmodel(zID, "RestartZ", []map[string]any{prop("PropP", "p0")}, nil)))
	must(t, "create Y", api.CreateSubmodel(ySubmodel(yBEE)))
	// Y's BEE routes a patch: both the maintainer and the pipeline have
	// passed Z's and Y's creation before the stop.
	waitForRoutedTrigger(t, api, natsFeed(natsURL), yID, "PropQ", subjY, "Y before the restart", first)
	first.stop()

	// While the bridge is down.
	xBEE := beeToJSON(zID, beeDef{idShort: "BEE_Z", subject: subjZ})
	must(t, "create X observing Z", api.CreateSubmodel(map[string]any{
		modelType: "Submodel", "id": xID, idShort: "RestartX", "submodelElements": []map[string]any{xBEE},
	}))
	must(t, "patch Z", api.PatchElementValue(zID, "down", "PropP"))
	must(t, "remove Y's BEE", api.CreateSubmodel(ySubmodel()))
	must(t, "add Y's BEE back", api.CreateSubmodel(ySubmodel(yBEE)))
	yBefore, err := countNATSMessages(natsURL, subjY)
	must(t, "count Y", err)
	must(t, "patch Y", api.PatchElementValue(yID, "down", "PropQ"))

	second := start(env)
	if !scanSeedLine.MatchString(second.stderrSnapshot()) {
		t.Errorf("restart logged no non-empty scan_commit_id\nstderr: %s", second.stderrForDiagnostics())
	}

	waitForCount(t, natsURL, subjZ, 1, "Z's patch made while the bridge was down", second)
	eventually(t, 30*time.Second, func() error {
		n, err := countNATSMessages(natsURL, subjY)
		if err != nil {
			return err
		}
		if n <= yBefore {
			return fmt.Errorf("%s: %d messages, want more than %d", subjY, n, yBefore)
		}
		return nil
	})
	// Settle: a replay that routed Z's patch twice would show up here.
	time.Sleep(3 * time.Second)
	if n, err := countNATSMessages(natsURL, subjZ); err != nil || n != 1 {
		t.Errorf("%s: %d messages (err %v), want exactly 1", subjZ, n, err)
	}

	// Live after the restart.
	must(t, "patch Z live", api.PatchElementValue(zID, "live", "PropP"))
	waitForCount(t, natsURL, subjZ, 2, "Z's live patch after the restart", second)

	out := second.stderrSnapshot()
	for _, bad := range []string{"barrier_timeout", "did not apply the commit in time", "registration_missing_after_barrier"} {
		if strings.Contains(out, bad) {
			t.Errorf("restart logged %q\nstderr: %s", bad, second.stderrForDiagnostics())
		}
	}
	if second.hasExited() {
		t.Fatalf("bridge exited after the restart\nstderr: %s", second.stderrForDiagnostics())
	}
}

func must(t *testing.T, what string, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("%s: %v", what, err)
	}
}

// waitForCount waits until subject holds want messages.
func waitForCount(t *testing.T, natsURL, subject string, want uint64, what string, p *bridgeProc) {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	var n uint64
	var err error
	for time.Now().Before(deadline) {
		n, err = countNATSMessages(natsURL, subject)
		if err == nil && n >= want {
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("%s: %s holds %d messages (err %v), want %d\nstderr: %s", what, subject, n, err, want, p.stderrForDiagnostics())
}
