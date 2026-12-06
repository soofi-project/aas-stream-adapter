//go:build integration

package pgsource

import (
	"context"
	"maps"
	"sort"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// TestReplicaReadPathUsesIndexes runs typical commits through the replica
// and requires that no table of the replica is scanned sequentially while
// the engine applies them and the derivers read the content through the
// embedded BaSyx read path. The replica keeps only the indexes in
// replica.readPathIndexes, so a read the embedded path does by another
// column shows up here.
//
// On a database this small the planner would pick sequential scans anyway,
// so the replica runs with enable_seqscan = off: a sequential scan is then
// only counted where no index can serve the query.
func TestReplicaReadPathUsesIndexes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	st := itest.StartBasyxGoStack(ctx, t)

	replica, err := pgx.Connect(ctx, st.ReplicaURI)
	must(t, err)
	t.Cleanup(func() { replica.Close(context.Background()) })
	var dbName string
	must(t, replica.QueryRow(ctx, `SELECT current_database()`).Scan(&dbName))
	_, err = replica.Exec(ctx, `ALTER DATABASE `+pgx.Identifier{dbName}.Sanitize()+` SET enable_seqscan = off`)
	must(t, err)

	p, err := Open(ctx, Config{
		PrimaryURI: st.Primary.QueryURI, ReplicaURI: st.ReplicaURI, Slot: "replica_indexes",
		Streams: gateStreams(gateLogger()), Logger: gateLogger(),
	})
	must(t, err)
	t.Cleanup(p.Close)
	sms := newEventReader(ctx, t, p, "submodel")
	shells := newEventReader(ctx, t, p, "aas")
	const quiet, max = 2 * time.Second, 60 * time.Second

	// Warm-up outside the measurement: the seed builds the replica's
	// indexes with full scans.
	must(t, st.API.CreateSubmodel(allKindsSubmodel()))
	if evs := sms.untilQuiet(1, quiet, max); len(evs) == 0 {
		t.Fatal("warm-up: no submodel event")
	}
	shell := shellParityShell()
	shellID := shell["id"].(string)
	must(t, st.API.CreateShell(shell))
	if evs := shells.untilQuiet(1, quiet, max); len(evs) == 0 {
		t.Fatal("warm-up: no shell event")
	}

	before := seqScansSettled(ctx, t, replica)

	step := func(name string, r *eventReader, do func() error) {
		t.Helper()
		if err := do(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if evs := r.untilQuiet(1, quiet, max); len(evs) == 0 {
			t.Fatalf("%s: no event", name)
		}
	}
	for _, v := range allXSDValues[:3] {
		path := propIDShort(v.typ)
		step("patch "+path, sms, func() error { return st.API.PatchValue(allKindsSM, path, v.patch) })
	}
	step("patch EntitySelf.StmtProp", sms, func() error {
		return st.API.PatchValue(allKindsSM, "EntitySelf.StmtProp", "-1000001.25")
	})
	step("create element", sms, func() error {
		return st.API.CreateElement(allKindsSM, "", map[string]any{
			"modelType": "Property", "idShort": "IndexProbe", "valueType": "xs:int", "value": "1",
		})
	})
	step("delete element", sms, func() error { return st.API.DeleteElement(allKindsSM, "IndexProbe") })
	step("put submodel", sms, func() error { return st.API.PutSubmodel(allKindsSM, allKindsPutSubmodel()) })
	step("put thumbnail", shells, func() error {
		return st.API.PutThumbnail(shellID, "thumb.png", "image/png", []byte{0x89, 'P', 'N', 'G'})
	})
	shell["idShort"] = "ParityShellRenamed"
	step("put shell", shells, func() error { return st.API.PutShell(shellID, shell) })

	after := seqScansSettled(ctx, t, replica)
	var scanned []string
	for table, n := range after {
		if n > before[table] {
			scanned = append(scanned, table)
		}
	}
	sort.Strings(scanned)
	for _, table := range scanned {
		t.Errorf("replica table %s: %d sequential scans during the commits", table, after[table]-before[table])
	}
}

// seqScansSettled returns seq_scan per table of the replica once the
// counters stop moving. Other backends flush their statistics only when
// idle, within ten seconds, so it waits for that and then for two equal
// readings.
func seqScansSettled(ctx context.Context, t *testing.T, conn *pgx.Conn) map[string]int64 {
	t.Helper()
	read := func() map[string]int64 {
		rows, err := conn.Query(ctx, `SELECT relname, coalesce(seq_scan, 0) FROM pg_stat_user_tables`)
		must(t, err)
		out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (struct {
			name string
			n    int64
		}, error) {
			var v struct {
				name string
				n    int64
			}
			err := r.Scan(&v.name, &v.n)
			return v, err
		})
		must(t, err)
		m := make(map[string]int64, len(out))
		for _, v := range out {
			m[v.name] = v.n
		}
		return m
	}
	time.Sleep(11 * time.Second)
	prev := read()
	for i := 0; i < 10; i++ {
		time.Sleep(2 * time.Second)
		cur := read()
		if maps.Equal(prev, cur) {
			return cur
		}
		prev = cur
	}
	t.Fatal("replica statistics did not settle")
	return nil
}
