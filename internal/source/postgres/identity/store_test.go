package identity

import (
	"bytes"
	"errors"
	"path/filepath"
	"testing"

	"go.etcd.io/bbolt"
)

func openTestStore(t *testing.T) (*Store, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "identity.db")
	s, err := Open(path, Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s, path
}

func TestRoundTripsEveryBucket(t *testing.T) {
	s, _ := openTestStore(t)

	if err := s.Apply(func(w *Writer) error {
		if err := w.PutElement(42, Element{SubmodelSurrogate: 7, RootID: 40}); err != nil {
			return err
		}
		if err := w.PutElementPath(40, "Nest.Inner"); err != nil {
			return err
		}
		if err := w.PutSubmodel(7, "urn:synthetic:writepath:submodel:000009:00"); err != nil {
			return err
		}
		return w.SetPosition(0xDEADBEEF)
	}); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	elem, ok, err := s.Element(42)
	if err != nil || !ok {
		t.Fatalf("Element(42) = _, %v, %v", ok, err)
	}
	if elem.SubmodelSurrogate != 7 || elem.RootID != 40 {
		t.Errorf("Element(42) = %+v, want {7 40}", elem)
	}

	path, ok, err := s.ElementPath(40)
	if err != nil || !ok || path != "Nest.Inner" {
		t.Errorf("ElementPath(40) = %q, %v, %v", path, ok, err)
	}

	id, ok, err := s.SubmodelIdentifier(7)
	if err != nil || !ok || id != "urn:synthetic:writepath:submodel:000009:00" {
		t.Errorf("SubmodelIdentifier(7) = %q, %v, %v", id, ok, err)
	}

	pos, ok, err := s.Position()
	if err != nil || !ok || pos != 0xDEADBEEF {
		t.Errorf("Position() = %x, %v, %v", pos, ok, err)
	}
}

// A missing key is "unknown", not an error and not a zero value the caller
// might mistake for a real record. Callers have to be able to tell the two
// apart, because "the index does not know this element" and "this element has
// submodel 0" are very different facts.
func TestMissingKeysReportNotFound(t *testing.T) {
	s, _ := openTestStore(t)

	if _, ok, err := s.Element(1); ok || err != nil {
		t.Errorf("Element(missing) = _, %v, %v; want false, nil", ok, err)
	}
	if _, ok, err := s.ElementPath(1); ok || err != nil {
		t.Errorf("ElementPath(missing) = _, %v, %v; want false, nil", ok, err)
	}
	if _, ok, err := s.SubmodelIdentifier(1); ok || err != nil {
		t.Errorf("SubmodelIdentifier(missing) = _, %v, %v; want false, nil", ok, err)
	}
	if _, ok, err := s.Position(); ok || err != nil {
		t.Errorf("Position(fresh) = _, %v, %v; want false, nil — a fresh index needs seeding, not resuming", ok, err)
	}
}

// The whole reason writes go through Apply: entries and the position they
// describe must land together. An index that kept the entries but lost the
// position would, after a crash, claim to be further along than it is.
func TestApplyIsAtomic(t *testing.T) {
	s, _ := openTestStore(t)

	sentinel := errors.New("fail midway")
	err := s.Apply(func(w *Writer) error {
		if err := w.PutElement(42, Element{SubmodelSurrogate: 7, RootID: 40}); err != nil {
			return err
		}
		if err := w.SetPosition(99); err != nil {
			return err
		}
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("Apply returned %v, want the sentinel", err)
	}

	if _, ok, _ := s.Element(42); ok {
		t.Error("the element survived a failed Apply — the write was not rolled back")
	}
	if _, ok, _ := s.Position(); ok {
		t.Error("the position survived a failed Apply — entries and position are not atomic")
	}
}

func TestSurvivesReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "identity.db")
	s, err := Open(path, Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := s.Apply(func(w *Writer) error {
		if err := w.PutElement(42, Element{SubmodelSurrogate: 7, RootID: 40}); err != nil {
			return err
		}
		return w.SetPosition(12345)
	}); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := Open(path, Options{})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	if elem, ok, _ := reopened.Element(42); !ok || elem.RootID != 40 {
		t.Errorf("after reopen Element(42) = %+v, %v", elem, ok)
	}
	pos, ok, _ := reopened.Position()
	if !ok || pos != 12345 {
		t.Errorf("after reopen Position() = %d, %v; want 12345", pos, ok)
	}
}

// Deleting a key the index never held is not an error. The log can carry a
// delete for a row that predates the seed, and failing there would turn a
// harmless gap into a dead stream.
func TestDeletingAnAbsentKeyIsNotAnError(t *testing.T) {
	s, _ := openTestStore(t)

	if err := s.Apply(func(w *Writer) error {
		if err := w.DeleteElement(404); err != nil {
			return err
		}
		if err := w.DeleteElementPath(404); err != nil {
			return err
		}
		return w.DeleteSubmodel(404)
	}); err != nil {
		t.Errorf("deleting absent keys failed: %v", err)
	}
}

func TestDeleteRemoves(t *testing.T) {
	s, _ := openTestStore(t)

	if err := s.Apply(func(w *Writer) error {
		return w.PutElement(42, Element{SubmodelSurrogate: 7, RootID: 40})
	}); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if err := s.Apply(func(w *Writer) error { return w.DeleteElement(42) }); err != nil {
		t.Fatalf("Apply delete: %v", err)
	}
	if _, ok, _ := s.Element(42); ok {
		t.Error("Element(42) still present after delete")
	}
}

// Keys must sort numerically, not lexicographically. The cold-start seed writes
// ascending ids and relies on this to append instead of splitting pages across
// the whole file; a little-endian or decimal-string encoding would scatter them
// and inflate both the seed time and the file.
func TestKeysSortNumerically(t *testing.T) {
	s, _ := openTestStore(t)

	// Chosen so that a decimal-string encoding would order them 1, 10, 2 and a
	// little-endian one would order them by their least significant byte.
	ids := []int64{2, 10, 1, 256, 255}
	if err := s.Apply(func(w *Writer) error {
		for _, id := range ids {
			if err := w.PutElement(id, Element{SubmodelSurrogate: id, RootID: id}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	var got []int64
	if err := s.db.View(func(tx *bbolt.Tx) error {
		return tx.Bucket(bucketElement).ForEach(func(k, _ []byte) error {
			var id int64
			for _, b := range k {
				id = id<<8 | int64(b)
			}
			got = append(got, id)
			return nil
		})
	}); err != nil {
		t.Fatalf("View: %v", err)
	}

	want := []int64{1, 2, 10, 255, 256}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("cursor order %v, want ascending %v", got, want)
		}
	}
}

func TestKeyEncodingIsBigEndian(t *testing.T) {
	if !bytes.Equal(key(1), []byte{0, 0, 0, 0, 0, 0, 0, 1}) {
		t.Errorf("key(1) = %v, want big-endian 0…01", key(1))
	}
}

// A record of the wrong width is a damaged or foreign file. It must surface as
// an error the caller can act on (discard and re-seed), never as a silently
// decoded value.
func TestCorruptElementRecordIsAnError(t *testing.T) {
	s, _ := openTestStore(t)

	if err := s.db.Update(func(tx *bbolt.Tx) error {
		return tx.Bucket(bucketElement).Put(key(42), []byte("short"))
	}); err != nil {
		t.Fatalf("seed corrupt record: %v", err)
	}

	if _, _, err := s.Element(42); !errors.Is(err, ErrCorruptRecord) {
		t.Errorf("Element(corrupt) error = %v, want ErrCorruptRecord", err)
	}
}

func TestOpenRequiresAPath(t *testing.T) {
	if _, err := Open("", Options{}); err == nil {
		t.Error("Open(\"\") succeeded; want an error")
	}
}

// Open creates the parent directory: the index lives on a mounted volume whose
// subdirectory may not exist on first start, and failing there would make the
// adapter unstartable for a reason that is trivially fixable.
func TestOpenCreatesTheParentDirectory(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nested", "dir", "identity.db")
	s, err := Open(path, Options{})
	if err != nil {
		t.Fatalf("Open in a missing directory: %v", err)
	}
	_ = s.Close()
}
