package identity

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.etcd.io/bbolt"
)

// The decision matters more than it looks: getting it wrong in one direction
// re-scans ~14.6M rows on every ordinary restart, and in the other resumes from
// a position whose WAL is gone and reports the resulting gap as an
// uninterrupted stream.
func TestNeedsSeed(t *testing.T) {
	tests := []struct {
		name       string
		prepare    func(t *testing.T, s *Store)
		restartLSN pglogrepl.LSN
		wantSeed   bool
		wantReason SeedReason
	}{
		{
			name:       "first start has no position at all",
			prepare:    func(*testing.T, *Store) {},
			restartLSN: 0x1000,
			wantSeed:   true,
			wantReason: SeedNoIndex,
		},
		{
			name: "a position that cannot be decoded is not guessed at",
			prepare: func(t *testing.T, s *Store) {
				if err := s.db.Update(func(tx *bbolt.Tx) error {
					return tx.Bucket(bucketMeta).Put(keyPosition, []byte("nope"))
				}); err != nil {
					t.Fatalf("write corrupt position: %v", err)
				}
			},
			restartLSN: 0x1000,
			wantSeed:   true,
			wantReason: SeedCorruptIndex,
		},
		{
			name: "behind the slot: the WAL needed to catch up is gone",
			prepare: func(t *testing.T, s *Store) {
				setPosition(t, s, 0x900)
			},
			restartLSN: 0x1000,
			wantSeed:   true,
			wantReason: SeedBehindSlot,
		},
		{
			name: "an ordinary restart resumes and must not re-scan",
			prepare: func(t *testing.T, s *Store) {
				setPosition(t, s, 0x2000)
			},
			restartLSN: 0x1000,
			wantSeed:   false,
			wantReason: SeedNotNeeded,
		},
		{
			// Exactly at the slot's restart position is still resumable: the
			// slot guarantees WAL from restart_lsn onward, so there is nothing
			// missing between the two.
			name: "exactly at the slot's restart position is resumable",
			prepare: func(t *testing.T, s *Store) {
				setPosition(t, s, 0x1000)
			},
			restartLSN: 0x1000,
			wantSeed:   false,
			wantReason: SeedNotNeeded,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s, _ := openTestStore(t)
			tc.prepare(t, s)

			seed, reason, err := NeedsSeed(s, tc.restartLSN)
			if err != nil {
				t.Fatalf("NeedsSeed: %v", err)
			}
			if seed != tc.wantSeed || reason != tc.wantReason {
				t.Errorf("NeedsSeed = %v, %q; want %v, %q", seed, reason, tc.wantSeed, tc.wantReason)
			}
		})
	}
}

func setPosition(t *testing.T, s *Store, pos uint64) {
	t.Helper()
	if err := s.Apply(func(w *Writer) error { return w.SetPosition(pos) }); err != nil {
		t.Fatalf("SetPosition(%d): %v", pos, err)
	}
}

func TestNeedsSeedRejectsANilStore(t *testing.T) {
	if _, _, err := NeedsSeed(nil, 0); err == nil {
		t.Error("NeedsSeed(nil) succeeded; want an error")
	}
}

// Sync has to work on a NoSync store, which is the only kind the seed opens.
//
// This asserts that it succeeds and that the data is readable afterwards; it
// does not — and in-process cannot — prove the fsync reached the platter, since
// NoSync still writes every page and only skips the flush. Durability under
// power loss is argued in Seed's comments, not measured here.
func TestSyncSucceedsOnANoSyncStore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "identity.db")
	s, err := Open(path, Options{NoSync: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := s.Apply(func(w *Writer) error {
		return w.PutElement(42, Element{SubmodelSurrogate: 7, RootID: 40})
	}); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if err := s.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := Open(path, Options{})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	if _, ok, err := reopened.Element(42); !ok || err != nil {
		t.Errorf("after Sync and reopen Element(42) = _, %v, %v; want found", ok, err)
	}
}

// ClearPosition is what keeps "a crashed seed leaves no position" true for a
// re-seed as well as a first seed. It must remove the position and leave the
// entries, which are harmless: the next seed overwrites them.
func TestClearPositionLeavesEntriesAndDropsThePosition(t *testing.T) {
	s, _ := openTestStore(t)

	if err := s.Apply(func(w *Writer) error {
		if err := w.PutElement(42, Element{SubmodelSurrogate: 7, RootID: 40}); err != nil {
			return err
		}
		return w.SetPosition(0x1000)
	}); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if err := s.Apply(func(w *Writer) error { return w.ClearPosition() }); err != nil {
		t.Fatalf("ClearPosition: %v", err)
	}

	if _, ok, err := s.Position(); ok || err != nil {
		t.Errorf("Position() = _, %v, %v after ClearPosition; want not found", ok, err)
	}
	if _, ok, _ := s.Element(42); !ok {
		t.Error("ClearPosition removed an entry; it must only remove the position")
	}
	// And the index now reads as one that needs seeding, which is the point.
	seed, reason, err := NeedsSeed(s, 0)
	if err != nil || !seed || reason != SeedNoIndex {
		t.Errorf("NeedsSeed after ClearPosition = %v, %q, %v; want true, %q", seed, reason, err, SeedNoIndex)
	}
}

func TestSeedRejectsMissingArguments(t *testing.T) {
	ctx := context.Background()
	s, _ := openTestStore(t)
	if _, err := Seed(ctx, nil, s, SeedConfig{}); err == nil {
		t.Error("Seed with a nil pool succeeded; want an error")
	}

	// pgxpool.New only parses the DSN — it does not dial — so this is a usable
	// non-nil pool for the argument check without a database behind it.
	pool, err := pgxpool.New(ctx, "postgres://user:pw@127.0.0.1:1/db?sslmode=disable")
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	defer pool.Close()
	if _, err := Seed(ctx, pool, nil, SeedConfig{}); err == nil {
		t.Error("Seed with a nil store succeeded; want an error")
	}
}

func TestSlotRestartLSNRejectsANilPool(t *testing.T) {
	if _, _, err := SlotRestartLSN(context.Background(), nil, "slot"); err == nil {
		t.Error("SlotRestartLSN(nil pool) succeeded; want an error")
	}
}
