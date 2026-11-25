//go:build integration

package itest

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// TestBasyxGoStack proves the stack the replica's gates run on is the real
// thing: both databases are migrated by the same BaSyx version, the replica
// carries BaSyx' triggers and cascades but no entity rows, and every gate
// operation succeeds against the primary.
func TestBasyxGoStack(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	st := StartBasyxGoStack(ctx, t)

	primary := mustPool(ctx, t, st.Primary.QueryURI)
	replica := mustPool(ctx, t, st.ReplicaURI)

	pv, rv := schemaVersion(ctx, t, primary), schemaVersion(ctx, t, replica)
	if pv == "" || pv != rv {
		t.Fatalf("schema versions: primary %q, replica %q — want equal and non-empty", pv, rv)
	}
	t.Logf("BaSyx Go schema version %s on both databases", pv)

	// The replica must have BaSyx' triggers and cascades, otherwise it cannot
	// validate an apply that has to suppress them.
	var triggers, cascades int
	if err := replica.QueryRow(ctx,
		`SELECT count(*) FROM pg_trigger WHERE NOT tgisinternal`).Scan(&triggers); err != nil {
		t.Fatal(err)
	}
	if err := replica.QueryRow(ctx,
		`SELECT count(*) FROM pg_constraint WHERE contype = 'f' AND confdeltype = 'c'`).Scan(&cascades); err != nil {
		t.Fatal(err)
	}
	if triggers == 0 || cascades == 0 {
		t.Fatalf("replica has %d user triggers and %d cascading FKs; want both > 0", triggers, cascades)
	}
	t.Logf("replica: %d user triggers, %d ON DELETE CASCADE foreign keys", triggers, cascades)

	const smID = "urn:itest:basyxgo:sm:1"
	api := st.API
	steps := []struct {
		name string
		do   func() error
	}{
		{"create submodel", func() error { return api.CreateSubmodel(GoSubmodelWithCollection(smID, "Coll", "a1", "b1")) }},
		{"patch value", func() error { return api.PatchValue(smID, "Coll.a1", "42") }},
		{"put rename", func() error { return api.PutElement(smID, "Coll", GoCollection("Coll", "a2", "b2")) }},
		{"create element", func() error { return api.CreateElement(smID, "Coll", GoProperty("c1", "1")) }},
		{"delete element", func() error { return api.DeleteElement(smID, "Coll.c1") }},
		{"create shell", func() error { return api.CreateShell(GoShell("urn:itest:basyxgo:aas:1")) }},
		{"put shell", func() error {
			s := GoShell("urn:itest:basyxgo:aas:1")
			s["idShort"] = "renamed"
			return api.PutShell("urn:itest:basyxgo:aas:1", s)
		}},
		{"delete shell", func() error { return api.DeleteShell("urn:itest:basyxgo:aas:1") }},
		{"create cd", func() error { return api.CreateConceptDescription(GoConceptDescription("urn:itest:basyxgo:cd:1")) }},
		{"put cd", func() error {
			cd := GoConceptDescription("urn:itest:basyxgo:cd:1")
			cd["idShort"] = "renamed"
			return api.PutConceptDescription("urn:itest:basyxgo:cd:1", cd)
		}},
		{"delete cd", func() error { return api.DeleteConceptDescription("urn:itest:basyxgo:cd:1") }},
	}
	for _, s := range steps {
		if err := s.do(); err != nil {
			t.Fatalf("%s: %v", s.name, err)
		}
	}

	got, err := api.GetElement(smID, "Coll.a2")
	if err != nil {
		t.Fatalf("read back renamed child: %v", err)
	}
	t.Logf("renamed child: %s", got)

	var primaryElems, replicaElems int
	if err := primary.QueryRow(ctx, `SELECT count(*) FROM submodel_element`).Scan(&primaryElems); err != nil {
		t.Fatal(err)
	}
	if err := replica.QueryRow(ctx, `SELECT count(*) FROM submodel_element`).Scan(&replicaElems); err != nil {
		t.Fatal(err)
	}
	if primaryElems == 0 || replicaElems != 0 {
		t.Fatalf("submodel_element rows: primary %d (want > 0), replica %d (want 0)", primaryElems, replicaElems)
	}

	if err := api.DeleteSubmodel(smID); err != nil {
		t.Fatalf("delete submodel: %v", err)
	}
}

func mustPool(ctx context.Context, t *testing.T, uri string) *pgxpool.Pool {
	t.Helper()
	p, err := pgxpool.New(ctx, uri)
	if err != nil {
		t.Fatalf("pool %s: %v", uri, err)
	}
	t.Cleanup(p.Close)
	return p
}

func schemaVersion(ctx context.Context, t *testing.T, p *pgxpool.Pool) string {
	t.Helper()
	var v string
	if err := p.QueryRow(ctx,
		`SELECT schema_version FROM basyxsystem ORDER BY identifier DESC LIMIT 1`).Scan(&v); err != nil {
		t.Fatalf("read schema version: %v", err)
	}
	return v
}
