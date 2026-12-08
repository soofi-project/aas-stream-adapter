//go:build integration

package matrix

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// These tests delete a submodel whose BasicEventElement observes one of its
// own elements, against a live BaSyx stack, and check that the delete reaches
// the BEE's topic exactly once (#291). The bridge routes the delete from the
// prior image the source attaches (MongoDB pre-image, PostgreSQL replica)
// and takes only foreign registrations from its index, so the delete must
// neither be lost nor go out twice when the index still holds the BEE.

func TestBridgeMongoDeleteSelfObserved(t *testing.T) {
	ctx := context.Background()
	in := startInfra(ctx, t)
	natsURL := startNATS(ctx, t)
	bin := buildBridge(ctx, t)
	p := startBridge(ctx, t, bin, in.mongoHostURI, natsURL, "bridge-delete-events", "bridge-delete-cp", nil)
	waitForLogMarker(t, p, `"msg":"route index ready"`, 120*time.Second, "mongo bridge")
	runBridgeDelete(t, NewBasyxAPI(in.basyxURL), natsURL, "mongo", p)
}

func TestBridgePostgresDeleteSelfObserved(t *testing.T) {
	ctx := context.Background()
	stack := startPostgresStack(ctx, t)
	natsURL := startNATS(ctx, t)
	bin := buildBridge(ctx, t)
	p := startPostgresBridge(ctx, t, bin, stack, natsURL, "bridge-pg-delete-events", "bridge-pg-delete-cp", nil)
	runBridgeDelete(t, NewBasyxAPI(stack.basyxURL), natsURL, "pg", p)
}

func runBridgeDelete(t *testing.T, api *BasyxAPI, natsURL, cell string, p *bridgeProc) {
	t.Helper()
	bridgeWarmup(t, api, p, natsFeed(natsURL), "delete-"+cell)
	id := fmt.Sprintf("https://example.com/sm/delete-%s-%d", cell, time.Now().UnixNano())
	subject := "delete-" + cell + "-self"
	must(t, "create", api.CreateSubmodel(bridgeSubmodel(id, "DeleteMe",
		[]map[string]any{{modelType: "Property", idShort: "PropD", valueType: "xs:string", value: "d0"}},
		[]beeDef{{idShort: "BEE_D", observedPath: "PropD", subject: subject}})))
	waitForRoutedTrigger(t, api, natsFeed(natsURL), id, "PropD", subject, "the BEE before the delete", p)

	before, err := countNATSMessages(natsURL, subject)
	must(t, "count", err)
	must(t, "delete", api.DeleteSubmodel(id))
	waitForCount(t, natsURL, subject, before+1, "the delete", p)
	time.Sleep(3 * time.Second)
	if n, err := countNATSMessages(natsURL, subject); err != nil || n != before+1 {
		t.Errorf("%s: %d messages (err %v), want exactly %d (one delete)", subject, n, err, before+1)
	}
	if p.hasExited() {
		t.Fatalf("bridge exited\nstderr: %s", p.stderrForDiagnostics())
	}
}
