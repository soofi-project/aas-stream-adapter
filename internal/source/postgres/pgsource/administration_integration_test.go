//go:build integration

package pgsource

import (
	"context"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// BaSyx Go stores the administration of shells and submodels in
// administrative_information_payload; the reconstruction must hand it to
// aas-core under its AAS JSON key "administration". Under any other key
// aas-core rejects the whole entity, derivation fails and the engine stops
// at that commit on every redelivery. The gate fixtures carry no
// administration, so this test is the one that sees it, against BaSyx Go's
// real schema and payload format.
func TestAdministrationCarriedThrough(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	st := itest.StartBasyxGoStack(ctx, t)

	p, err := Open(ctx, Config{
		PrimaryURI: st.Primary.QueryURI, ReplicaURI: st.ReplicaURI, Slot: "admin_replica",
		Streams: gateStreams(gateLogger()), Logger: gateLogger(),
	})
	must(t, err)
	t.Cleanup(p.Close)

	admin := map[string]any{"version": "3", "revision": "1"}
	sm := itest.GoSubmodelWithCollection("urn:admin:sm", "Coll", "a1")
	sm["administration"] = admin
	must(t, st.API.CreateSubmodel(sm))
	shell := itest.GoShell("urn:admin:aas")
	shell["administration"] = admin
	must(t, st.API.CreateShell(shell))

	checkAdmin := func(what string, a aastypes.IAdministrativeInformation) {
		t.Helper()
		if a == nil || a.Version() == nil || *a.Version() != "3" || a.Revision() == nil || *a.Revision() != "1" {
			t.Errorf("%s: administration not carried through: %+v", what, a)
		}
	}

	smEvents := collect(ctx, t, p, "submodel", 1)
	if err := p.Err(); err != nil {
		t.Fatalf("engine failed: %v", err)
	}
	if len(smEvents) != 1 {
		t.Fatalf("submodel stream: got %d events, want 1", len(smEvents))
	}
	smEv, ok := smEvents[0].(*event.SubmodelEvent)
	if !ok || smEv.Submodel == nil {
		t.Fatalf("submodel stream: got %T, want a submodel event with a submodel", smEvents[0])
	}
	checkAdmin("submodel", smEv.Submodel.Administration())
	if n := len(smEv.Submodel.SubmodelElements()); n != 2 {
		t.Errorf("submodel: got %d elements, want 2 (content lost)", n)
	}

	aasEvents := collect(ctx, t, p, "aas", 1)
	if len(aasEvents) != 1 {
		t.Fatalf("aas stream: got %d events, want 1 (engine error: %v)", len(aasEvents), p.Err())
	}
	aasEv, ok := aasEvents[0].(*event.AasEvent)
	if !ok || aasEv.AAS == nil {
		t.Fatalf("aas stream: got %T, want a shell event with a shell", aasEvents[0])
	}
	checkAdmin("shell", aasEv.AAS.Administration())
	if err := p.Err(); err != nil {
		t.Fatalf("engine failed: %v", err)
	}
}
