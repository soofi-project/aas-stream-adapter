// Package identity holds the adapter's own copy of the mapping from a
// PostgreSQL surrogate key to the business identity an event has to carry: the
// owning submodel's identifier and the element's idShort path.
//
// # Why a copy exists at all
//
// A value-only PATCH writes exactly one row on BaSyx Go's schema:
//
//	UPDATE property_element SET value_num = …, db_updated_at = now() WHERE id = $1
//
// The WAL record of that transaction therefore carries the new value but not
// the element's address — the idShort path lives in submodel_element, the
// business identifier in submodel, and neither table is touched. The adapter
// used to recover the address with a live query at the moment it processed the
// event, and that query is the defect this package exists to remove: a read
// issued after the commit returns the state of *now*, so an element renamed or
// deleted in between yields an event addressed wrongly or dropped in silence.
// All three failure modes were measured: a rename rewrites idshort_path in
// place, so the query answers with the new path for an event about the old one;
// a delete leaves no row at all, so the event is dropped; and any later
// structural change moves the element, leaving every event still in the backlog
// addressed as of now rather than as of its own commit.
//
// The copy is not a cache of query results. It is seeded once from a scan
// anchored at a log position and maintained from the log thereafter, so it
// advances exactly as far as the consumer has — while transaction A is being
// processed, transaction B has not been applied and the index still answers as
// of A. A database query cannot do that; it is always current, and current is
// the wrong answer.
//
// # Why embedded, and why bbolt
//
// The lookup sits on the event path, which is measured in single-digit
// milliseconds end to end, so a network round-trip per event is not affordable
// — that rules out Redis or any other service. Writing the index into the
// source database is worse: the adapter is deliberately read-only there, and
// its own writes would appear in the very WAL it consumes.
//
// bbolt is in-process, a single file, transactional and pure Go, so it adds no
// service, no port and no CGO. Transactional is the load-bearing property: the
// entries of one source transaction and the position they correspond to have
// to become visible together or not at all, or a crash leaves the index
// claiming a position it has not reached.
//
// This is the project's first embedded store; before it, only the bridge's
// route-index checkpoint was persisted, and that as a plain file.
//
// # Layout
//
// Three data buckets and one metadata bucket. The submodel identifier is kept
// out of the per-element record on purpose: in the evaluation dataset one
// submodel holds ~61 elements, so inlining a ~50-byte IRI per element would
// cost several hundred megabytes to say the same thing 61 times.
//
//	element   element id        → submodel surrogate ‖ root element id   (16 B)
//	path      root element id   → idShort path
//	submodel  submodel surrogate→ submodel identifier
//	meta      "position"        → source log position
//
// Paths are stored for root elements only. The adapter resolves any detail-row
// change to its root element and rebuilds that, so the path of a nested element
// is never the one an event carries. At the evaluation dataset that is the
// difference between ~1M entries and ~14.6M.
package identity

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"go.etcd.io/bbolt"
)

// Bucket names. Kept as vars rather than consts because bbolt takes []byte.
var (
	bucketElement  = []byte("element")
	bucketPath     = []byte("path")
	bucketSubmodel = []byte("submodel")
	bucketMeta     = []byte("meta")

	keyPosition = []byte("position")
)

// elementRecordLen is the fixed width of an element record: two big-endian
// int64s. Fixed width means no framing and no allocation to decode.
const elementRecordLen = 16

// ErrCorruptRecord reports a stored record that cannot be decoded. It means the
// file was written by an incompatible version or damaged, and the caller's
// recovery is to discard the index and re-seed rather than to guess.
var ErrCorruptRecord = errors.New("identity: corrupt index record")

// Element is the identity of one submodel element, as the WAL cannot supply it.
type Element struct {
	// SubmodelSurrogate is submodel_element.submodel_id — the surrogate, not
	// the business identifier. Resolve it through the submodel bucket.
	SubmodelSurrogate int64
	// RootID is the top-level ancestor's submodel_element.id, which BaSyx Go
	// stores as COALESCE(root_sme_id, id). It is the element the adapter
	// rebuilds and the one whose path an event carries.
	RootID int64
}

// Store is the on-disk index. Safe for concurrent use: bbolt permits many
// readers alongside one writer.
type Store struct {
	db *bbolt.DB
}

// Options tune how the file is opened.
type Options struct {
	// NoSync skips the fsync after each write transaction. It is for the
	// cold-start bulk load only, where a crash simply means re-seeding: the
	// index is worthless until the seed completes anyway, so paying for
	// durability per batch buys nothing. Never leave it on for streaming —
	// the whole point of the position being written with its entries is that
	// both survive a crash.
	NoSync bool
	// Timeout bounds how long Open waits for the file lock. Zero means the
	// bbolt default of waiting forever, which turns a second adapter instance
	// pointed at the same file into a silent hang rather than an error.
	Timeout time.Duration
}

// DefaultOpenTimeout is used when Options.Timeout is zero. A bounded wait makes
// "another process holds this index" a startup error instead of a hang.
const DefaultOpenTimeout = 10 * time.Second

// Open opens or creates the index at path, creating the parent directory and
// the buckets if they are absent.
func Open(path string, opts Options) (*Store, error) {
	if path == "" {
		return nil, errors.New("identity: index path is required")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("identity: create index directory: %w", err)
	}
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = DefaultOpenTimeout
	}
	db, err := bbolt.Open(path, 0o600, &bbolt.Options{Timeout: timeout, NoSync: opts.NoSync})
	if err != nil {
		return nil, fmt.Errorf("identity: open index %s: %w", path, err)
	}
	if err := db.Update(func(tx *bbolt.Tx) error {
		for _, name := range [][]byte{bucketElement, bucketPath, bucketSubmodel, bucketMeta} {
			if _, err := tx.CreateBucketIfNotExists(name); err != nil {
				return fmt.Errorf("create bucket %s: %w", name, err)
			}
		}
		return nil
	}); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("identity: prepare index %s: %w", path, err)
	}
	return &Store{db: db}, nil
}

// Close flushes and releases the file lock.
func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

// Sync flushes writes a NoSync store deferred. The seed must call it before the
// index is used, or a crash after seeding loses batches the seed reported as
// written — Close does not flush them.
func (s *Store) Sync() error { return s.db.Sync() }

// Path returns the file the index is stored in, for logging.
func (s *Store) Path() string { return s.db.Path() }

// Apply runs fn inside one write transaction. Everything fn writes — entries
// and position alike — becomes visible together, or, if fn returns an error,
// not at all.
//
// That atomicity is the reason this is the only way to write: an index whose
// entries landed but whose position did not would, after a crash, claim to be
// further along than it is and answer later transactions with stale identities.
func (s *Store) Apply(fn func(*Writer) error) error {
	return s.db.Update(func(tx *bbolt.Tx) error {
		return fn(&Writer{tx: tx})
	})
}

// Element looks up one element's identity. The boolean is false when the index
// holds no entry, which the caller must treat as "unknown", never as "absent
// from the database" — those are different facts.
func (s *Store) Element(id int64) (Element, bool, error) {
	var (
		out   Element
		found bool
	)
	err := s.db.View(func(tx *bbolt.Tx) error {
		raw := tx.Bucket(bucketElement).Get(key(id))
		if raw == nil {
			return nil
		}
		if len(raw) != elementRecordLen {
			return fmt.Errorf("%w: element %d has %d bytes, want %d",
				ErrCorruptRecord, id, len(raw), elementRecordLen)
		}
		out = Element{
			SubmodelSurrogate: int64(binary.BigEndian.Uint64(raw[:8])),
			RootID:            int64(binary.BigEndian.Uint64(raw[8:])),
		}
		found = true
		return nil
	})
	return out, found, err
}

// ElementPath returns the idShort path of a root element.
func (s *Store) ElementPath(rootID int64) (string, bool, error) {
	return s.lookupString(bucketPath, rootID)
}

// SubmodelIdentifier resolves a submodel surrogate to its business identifier.
func (s *Store) SubmodelIdentifier(surrogate int64) (string, bool, error) {
	return s.lookupString(bucketSubmodel, surrogate)
}

func (s *Store) lookupString(bucket []byte, id int64) (string, bool, error) {
	var (
		out   string
		found bool
	)
	err := s.db.View(func(tx *bbolt.Tx) error {
		raw := tx.Bucket(bucket).Get(key(id))
		if raw == nil {
			return nil
		}
		// Copied: bbolt's byte slices are only valid for the life of the
		// transaction, and returning one would hand the caller memory that is
		// unmapped the moment View returns.
		out = string(raw)
		found = true
		return nil
	})
	return out, found, err
}

// Position returns the source log position the index has been maintained to.
// The boolean is false before anything has been applied, which is what tells a
// caller the index needs seeding rather than resuming.
func (s *Store) Position() (uint64, bool, error) {
	var (
		out   uint64
		found bool
	)
	err := s.db.View(func(tx *bbolt.Tx) error {
		raw := tx.Bucket(bucketMeta).Get(keyPosition)
		if raw == nil {
			return nil
		}
		if len(raw) != 8 {
			return fmt.Errorf("%w: position has %d bytes, want 8", ErrCorruptRecord, len(raw))
		}
		out = binary.BigEndian.Uint64(raw)
		found = true
		return nil
	})
	return out, found, err
}

// Mutator is the entry-level write surface of the index, without the position.
// *Writer is its only production implementation; the interface exists so that a
// caller which has to buffer changes before committing them can record them
// through the very same maintenance code that later replays them. Splitting
// that into a "record" path and an "apply" path is how the two drift apart.
type Mutator interface {
	PutElement(id int64, e Element) error
	DeleteElement(id int64) error
	PutElementPath(rootID int64, path string) error
	DeleteElementPath(rootID int64) error
	PutSubmodel(surrogate int64, identifier string) error
	DeleteSubmodel(surrogate int64) error
}

// Writer is the write side of one transaction, handed to Apply.
type Writer struct {
	tx *bbolt.Tx
}

var _ Mutator = (*Writer)(nil)

// PutElement records or replaces an element's identity.
func (w *Writer) PutElement(id int64, e Element) error {
	var buf [elementRecordLen]byte
	binary.BigEndian.PutUint64(buf[:8], uint64(e.SubmodelSurrogate))
	binary.BigEndian.PutUint64(buf[8:], uint64(e.RootID))
	return w.tx.Bucket(bucketElement).Put(key(id), buf[:])
}

// DeleteElement removes an element. Deleting an absent key is not an error —
// the log may carry a delete for a row the index never saw, and refusing it
// would turn a harmless gap into a stream failure.
func (w *Writer) DeleteElement(id int64) error {
	return w.tx.Bucket(bucketElement).Delete(key(id))
}

// PutElementPath records or replaces a root element's idShort path.
func (w *Writer) PutElementPath(rootID int64, path string) error {
	return w.tx.Bucket(bucketPath).Put(key(rootID), []byte(path))
}

// DeleteElementPath removes a root element's path.
func (w *Writer) DeleteElementPath(rootID int64) error {
	return w.tx.Bucket(bucketPath).Delete(key(rootID))
}

// PutSubmodel records or replaces a submodel surrogate's business identifier.
func (w *Writer) PutSubmodel(surrogate int64, identifier string) error {
	return w.tx.Bucket(bucketSubmodel).Put(key(surrogate), []byte(identifier))
}

// DeleteSubmodel removes a submodel surrogate.
func (w *Writer) DeleteSubmodel(surrogate int64) error {
	return w.tx.Bucket(bucketSubmodel).Delete(key(surrogate))
}

// SetPosition records how far the index has been maintained. Written in the
// same transaction as the entries it describes — see Apply.
func (w *Writer) SetPosition(pos uint64) error {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], pos)
	return w.tx.Bucket(bucketMeta).Put(keyPosition, buf[:])
}

// ClearPosition removes the recorded position, leaving the index in the state a
// fresh one is in: entries may be present, but nothing vouches for them being
// complete. The seed clears it before rewriting, so that a crash during a
// re-seed is as recoverable as one during a first seed.
func (w *Writer) ClearPosition() error {
	return w.tx.Bucket(bucketMeta).Delete(keyPosition)
}

// FillPercent biases page splits for an append-heavy load. The cold-start seed
// writes keys in ascending order, where bbolt's default of splitting at 50%
// leaves every page half empty; 90% roughly halves the resulting file. It has
// no effect on the streaming path, whose writes are scattered.
func (w *Writer) FillPercent(pct float64) {
	for _, name := range [][]byte{bucketElement, bucketPath, bucketSubmodel} {
		w.tx.Bucket(name).FillPercent = pct
	}
}

// SequentialFillPercent is the value the cold-start seed should pass to
// FillPercent.
const SequentialFillPercent = 0.9

// key encodes an int64 as 8 big-endian bytes.
//
// Big-endian, not the platform's order: bbolt orders keys bytewise, and only
// big-endian makes that order numeric. The seed writes ascending ids and
// depends on it to append rather than split pages all over the file.
//
// Negative ids do not occur — these are PostgreSQL bigserial surrogates — and
// would sort after positives under this encoding if they ever did.
func key(id int64) []byte {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(id))
	return buf[:]
}
