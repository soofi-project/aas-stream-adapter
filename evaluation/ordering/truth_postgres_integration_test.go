//go:build integration

package ordering

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/soofi-project/aas-stream-adapter/evaluation/matrix"
)

// TestPostgresTruthRecordsCommitSequence proves the PostgreSQL yardstick before
// anything is measured against it.
//
// It is deliberately not a measurement of the adapter. The adapter need not
// even be running: what is under test here is whether an independent
// replication slot reproduces the database's commit sequence for the probe
// element, which is the assumption every later number on this backend rests on.
// Establishing it separately is what keeps a broken yardstick from being read
// as a publisher defect — the failure mode the MongoDB run guards against with
// its sanity gate.
//
// Bring the stack up per ../compose/docker-compose.ordering.postgres.yml, then:
//
//	cd evaluation && \
//	  ORDERING_BASYX_URL=http://localhost:8081 \
//	  ORDERING_PG_QUERY_URI='postgres://…?sslmode=disable' \
//	  ORDERING_PG_REPL_URI='postgres://…?sslmode=disable&replication=database' \
//	  go test ./ordering/ -tags=integration \
//	    -run TestPostgresTruthRecordsCommitSequence -v -timeout 0
func TestPostgresTruthRecordsCommitSequence(t *testing.T) {
	queryURI := os.Getenv("ORDERING_PG_QUERY_URI")
	replURI := os.Getenv("ORDERING_PG_REPL_URI")
	if queryURI == "" || replURI == "" {
		t.Skip("ORDERING_PG_QUERY_URI / ORDERING_PG_REPL_URI unset — set both to run against a live PostgreSQL stack")
	}

	cfg, err := LoadConfig(os.Getenv)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	ctx := context.Background()

	api := matrix.NewBasyxAPI(cfg.BasyxURL)
	submodelID, err := resolveSubmodelID(cfg, api)
	if err != nil {
		t.Fatalf("resolve probe submodel: %v", err)
	}
	cfg.SubmodelID = submodelID
	if err := ensureProbeElement(api, cfg); err != nil {
		t.Fatalf("prepare probe element: %v", err)
	}
	t.Logf("probe element: %s / %s", cfg.SubmodelID, cfg.ElementPath)

	// The reader must be streaming before any load runs, or commits would be
	// missing from the yardstick rather than from something it measures.
	truth, err := NewPostgresTruth(ctx, PostgresTruthConfig{
		ReplURI:     replURI,
		QueryURI:    queryURI,
		SubmodelID:  cfg.SubmodelID,
		ElementPath: cfg.ElementPath,
	})
	if err != nil {
		t.Fatalf("connect ground truth: %v", err)
	}
	defer func() {
		if cerr := truth.Close(context.Background()); cerr != nil {
			t.Logf("close ground truth: %v", cerr)
		}
	}()
	if err := truth.Start(ctx); err != nil {
		t.Fatalf("start ground truth: %v", err)
	}

	writer := NewWriter(api, cfg.SubmodelID, cfg.ElementPath)
	consumed := 0

	// Phase one, a single session. Issue order is commit order here, so the
	// yardstick can be checked against the writer's own record entry by entry —
	// the strongest assertion available, and only available without concurrency.
	seq, err := writer.Run(1, 25)
	if err != nil {
		t.Fatalf("sequential write phase: %v", err)
	}
	settle(t, truth, cfg, &consumed, len(seq.Issued))
	recorded := truth.Values()[consumed-len(seq.Issued):]
	if err := truth.Err(); err != nil {
		t.Fatalf("ground truth failed during the sequential phase: %v", err)
	}
	if len(recorded) != len(seq.Issued) {
		t.Fatalf("sequential phase: wrote %d values, the slot recorded %d — "+
			"the yardstick is incomplete and nothing may be scored against it",
			len(seq.Issued), len(recorded))
	}
	for i, want := range seq.Issued {
		if recorded[i] != want {
			t.Fatalf("sequential phase: position %d recorded %d, want %d — "+
				"the slot is not reproducing commit order", i, recorded[i], want)
		}
	}
	t.Logf("sequential phase: %d commits recorded in order", len(recorded))

	// Phase two, ten sessions on the one element. Issue order is no longer
	// commit order, so the assertion changes shape: every committed value must
	// appear exactly once. Completeness and uniqueness are what the arms are
	// later scored on, and a yardstick that cannot hold them cannot score them.
	conc, err := writer.Run(10, 200)
	if err != nil {
		t.Fatalf("concurrent write phase: %v", err)
	}
	settle(t, truth, cfg, &consumed, len(conc.Issued))
	if err := truth.Err(); err != nil {
		t.Fatalf("ground truth failed during the concurrent phase: %v", err)
	}
	observed := truth.Values()[consumed-len(conc.Issued):]

	seen := make(map[int64]int, len(observed))
	for _, v := range observed {
		seen[v]++
	}
	var missing, duplicated int
	for _, want := range conc.Issued {
		switch seen[want] {
		case 1:
		case 0:
			missing++
		default:
			duplicated++
		}
	}
	if missing > 0 || duplicated > 0 {
		t.Fatalf("concurrent phase: %d of %d committed values missing from the slot and %d duplicated — "+
			"the WAL reader does not hold the property the measurement depends on",
			missing, len(conc.Issued), duplicated)
	}
	t.Logf("concurrent phase: all %d commits recorded exactly once at 10 sessions", len(conc.Issued))
}

// TestPostgresTruthDatesPathsByTheirOwnCommit is the yardstick's second
// self-test, and it is needed for the same reason as the first: the address
// comparison is only worth anything if the left-hand side of it — the path a
// commit wrote under — is itself correct. A ground truth that dated every
// commit with the path the element ends up with would report the arms as clean
// however wrong they were, and one that dated them all with the starting path
// would report a wall of defects that is its own.
//
// The workload writes into a collection and renames it under load, so the
// commit sequence genuinely spans two paths. What is asserted is that both
// appear, that the leaf never moves, and that no commit is lost across the
// rename. On BaSyx Go 1.1.5 and later the rename keeps the row ids and rewrites
// idshort_path of the collection and its descendants without writing the
// probe's value, so the rename is a commit of its own: the reader records it
// once, with the value the probe carried, as the MongoDB reader does from its
// post-image.
//
// Bring the stack up per ../compose/docker-compose.ordering.postgres.yml, then:
//
//	cd evaluation && \
//	  ORDERING_BASYX_URL=http://localhost:8081 \
//	  ORDERING_PG_QUERY_URI='postgres://…?sslmode=disable' \
//	  ORDERING_PG_REPL_URI='postgres://…?sslmode=disable&replication=database' \
//	  go test ./ordering/ -tags=integration \
//	    -run TestPostgresTruthDatesPathsByTheirOwnCommit -v -timeout 0
func TestPostgresTruthDatesPathsByTheirOwnCommit(t *testing.T) {
	queryURI := os.Getenv("ORDERING_PG_QUERY_URI")
	replURI := os.Getenv("ORDERING_PG_REPL_URI")
	if queryURI == "" || replURI == "" {
		t.Skip("ORDERING_PG_QUERY_URI / ORDERING_PG_REPL_URI unset — set both to run against a live PostgreSQL stack")
	}

	cfg, err := LoadConfig(os.Getenv)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	ctx := context.Background()

	api := matrix.NewBasyxAPI(cfg.BasyxURL)
	submodelID, err := resolveSubmodelID(cfg, api)
	if err != nil {
		t.Fatalf("resolve probe submodel: %v", err)
	}
	cfg.SubmodelID = submodelID

	workload := NewRenameWorkload(api, cfg.SubmodelID)
	if err := workload.Prepare(api, &cfg); err != nil {
		t.Fatalf("prepare rename workload: %v", err)
	}
	pathBefore := workload.ElementPath()
	t.Logf("probe element: %s / %s", cfg.SubmodelID, pathBefore)

	truth, err := NewPostgresTruth(ctx, PostgresTruthConfig{
		ReplURI:     replURI,
		QueryURI:    queryURI,
		SubmodelID:  cfg.SubmodelID,
		ElementPath: pathBefore,
		SlotName:    DefaultTruthSlotName + "_rename",
		Publication: DefaultTruthPublication + "_rename",
	})
	if err != nil {
		t.Fatalf("connect ground truth: %v", err)
	}
	defer func() {
		if cerr := truth.Close(context.Background()); cerr != nil {
			t.Logf("close ground truth: %v", cerr)
		}
	}()
	if err := truth.Start(ctx); err != nil {
		t.Fatalf("start ground truth: %v", err)
	}

	consumed := 0
	phase, err := workload.Run(4, 200)
	if err != nil {
		t.Fatalf("rename write phase: %v", err)
	}
	pathAfter := workload.ElementPath()
	if pathAfter == pathBefore {
		t.Fatalf("the workload reports the same path before and after the rename (%q) — nothing was renamed",
			pathBefore)
	}
	// One entry per PATCH plus one for the rename commit.
	want := len(phase.Issued) + 1
	settle(t, truth, cfg, &consumed, want)
	if err := truth.Err(); err != nil {
		t.Fatalf("ground truth failed: %v", err)
	}

	entries := truth.Entries()[consumed-want:]
	if len(entries) != want {
		t.Fatalf("wrote %d values across a rename, the slot recorded %d entries, want %d "+
			"(one per PATCH plus the rename commit)", len(phase.Issued), len(entries), want)
	}

	var before, after, other int
	for _, e := range entries {
		switch e.Path {
		case pathBefore:
			before++
		case pathAfter:
			after++
		default:
			other++
			if other == 1 {
				t.Errorf("a commit was dated with path %q, which is neither the pre-rename %q nor the "+
					"post-rename %q", e.Path, pathBefore, pathAfter)
			}
		}
	}
	if before == 0 || after == 0 {
		t.Fatalf("recorded %d commits under %q and %d under %q — the yardstick collapsed the rename "+
			"onto one path and could not detect an arm doing the same",
			before, pathBefore, after, pathAfter)
	}
	t.Logf("rename phase: %d commits under %q, %d under %q", before, pathBefore, after, pathAfter)
}

// settle waits until the slot has caught up with the writes just issued. A WAL
// reader lags its writer by design, so reading the sequence immediately after
// the load would report a shortfall that is latency, not loss.
func settle(t *testing.T, truth *PostgresTruth, cfg Config, consumed *int, expect int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Minute)
	for {
		if err := truth.Err(); err != nil {
			t.Fatalf("ground truth failed while settling: %v", err)
		}
		if got := len(truth.Values()); got >= *consumed+expect {
			// One more settle window: a slot that has just reached the expected
			// count may still deliver a straggler, and counting it into the next
			// phase would corrupt that phase rather than this one.
			time.Sleep(cfg.Settle)
			*consumed += expect
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the slot recorded %d of the expected %d commits within the deadline",
				len(truth.Values())-*consumed, expect)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// TestPostgresTruthRecordsPCNInserts proves the yardstick for the PCN workload
// (#302): a record POST writes new rows instead of updating one, so the slot
// must turn each record's ManufacturerChangeID INSERT into one entry, in
// commit order, across every PCN submodel. Same stack and environment as
// TestPostgresTruthRecordsCommitSequence.
func TestPostgresTruthRecordsPCNInserts(t *testing.T) {
	queryURI := os.Getenv("ORDERING_PG_QUERY_URI")
	replURI := os.Getenv("ORDERING_PG_REPL_URI")
	if queryURI == "" || replURI == "" {
		t.Skip("ORDERING_PG_QUERY_URI / ORDERING_PG_REPL_URI unset — set both to run against a live PostgreSQL stack")
	}
	cfg, err := LoadConfig(os.Getenv)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	cfg.Concurrency = []int{10}
	ctx := context.Background()

	api := matrix.NewBasyxAPI(cfg.BasyxURL)
	workload := NewPCNWorkload(api, 10)
	if err := workload.Prepare(api, &cfg); err != nil {
		t.Fatalf("prepare pcn submodels: %v", err)
	}
	truth, err := NewPostgresTruth(ctx, PostgresTruthConfig{
		ReplURI:       replURI,
		QueryURI:      queryURI,
		SubmodelID:    cfg.SubmodelID,
		ElementPath:   cfg.ElementPath,
		RecordInserts: true,
		SubmodelIDs:   cfg.SubmodelIDs,
	})
	if err != nil {
		t.Fatalf("connect ground truth: %v", err)
	}
	defer func() {
		if cerr := truth.Close(context.Background()); cerr != nil {
			t.Logf("close ground truth: %v", cerr)
		}
	}()
	if err := truth.Start(ctx); err != nil {
		t.Fatalf("start ground truth: %v", err)
	}
	consumed := 0

	seq, err := workload.Run(1, 25)
	if err != nil {
		t.Fatalf("sequential pcn phase: %v", err)
	}
	settle(t, truth, cfg, &consumed, len(seq.Issued))
	recorded := truth.Values()[consumed-len(seq.Issued):]
	for i, want := range seq.Issued {
		if recorded[i] != want {
			t.Fatalf("sequential pcn phase: position %d recorded %d, want %d", i, recorded[i], want)
		}
	}
	t.Logf("sequential pcn phase: %d record INSERTs recorded in order", len(recorded))

	conc, err := workload.Run(10, 200)
	if err != nil {
		t.Fatalf("concurrent pcn phase: %v", err)
	}
	settle(t, truth, cfg, &consumed, len(conc.Issued))
	seen := map[int64]int{}
	for _, v := range truth.Values()[consumed-len(conc.Issued):] {
		seen[v]++
	}
	for _, want := range conc.Issued {
		if seen[want] != 1 {
			t.Fatalf("concurrent pcn phase: value %d recorded %d times, want once", want, seen[want])
		}
	}
	if err := truth.Err(); err != nil {
		t.Fatalf("ground truth failed: %v", err)
	}
	t.Logf("concurrent pcn phase: all %d record INSERTs recorded exactly once at 10 sessions", len(conc.Issued))
}
