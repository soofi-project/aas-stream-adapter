// Package realdataset reads an on-disk folder of AAS environment files — the
// industrial dataset the write-path confirmation run measures against — and
// answers the two questions that folder has to answer before a benchmark run
// can start.
//
// **What to PATCH.** For the generated dataset the working set follows from the
// generator's parameters, so dataset.Targets computes it without touching a
// repository. Here the ids are arbitrary, and the repository cannot be asked
// either: BaSyx Java materialises the whole submodel collection before applying
// the page limit, so GET /submodels does not return at this scale (see
// writepath.LoadTargets). The remaining source of truth is the dataset itself.
//
// **Whether it will load at all.** Two files declaring the same submodel id
// abort BaSyx Java's startup outright, which costs a seeding run to discover
// the slow way. Scan reports the collisions up front.
//
// It also counts ConceptDescription duplication, which is this dataset's
// defining property — the same descriptions are repeated in file after file, so
// the ingest cost is dominated by re-writing them. Where duplicates of one id
// differ in content, last-write-wins is not a no-op and the loaded repository
// depends on file order; those ids are listed.
package realdataset

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/soofi-project/aas-stream-adapter/evaluation/dataset"
	"github.com/soofi-project/aas-stream-adapter/evaluation/writepath"
)

// Options controls what Scan collects.
type Options struct {
	// TargetsPerFile caps how many PATCH targets are taken from one
	// environment file. Values below 1 are read as 1.
	//
	// Targets are taken per file rather than filling up from the first file
	// on purpose: the working set is meant to exercise the collection the way
	// a client would, not to hammer documents that share a page.
	TargetsPerFile int

	// MaxTargets stops target collection after that many. Scanning continues
	// regardless — the duplicate-id answer is only valid over the whole
	// folder. Zero means no cap.
	MaxTargets int
}

// Duplicate is one id declared by more than one file, in scan order.
type Duplicate struct {
	ID    string   `json:"id"`
	Files []string `json:"files"`
}

// Report is what one scan found.
type Report struct {
	Dir string `json:"dir"`

	// Files parsed as environments; SkippedFiles carry another extension.
	Files        int `json:"files"`
	SkippedFiles int `json:"skipped_files"`
	// FilesWithoutTarget hold no top-level Property the load generator can
	// write to — if this is most of the folder, the working set is thinner
	// than the file count suggests.
	FilesWithoutTarget int `json:"files_without_target"`

	Shells             int `json:"shells"`
	Submodels          int `json:"submodels"`
	TopLevelProperties int `json:"top_level_properties"`

	ConceptDescriptionOccurrences int `json:"concept_description_occurrences"`
	DistinctConceptDescriptions   int `json:"distinct_concept_descriptions"`
	// ConflictingConceptDescriptions are ids whose occurrences do not all
	// carry the same content.
	ConflictingConceptDescriptions []string `json:"conflicting_concept_descriptions"`

	DuplicateShellIDs    []Duplicate `json:"duplicate_shell_ids"`
	DuplicateSubmodelIDs []Duplicate `json:"duplicate_submodel_ids"`

	Targets []dataset.Target `json:"targets"`
}

// environment is the slice of an AAS environment file this package reads.
type environment struct {
	Shells []struct {
		ID string `json:"id"`
	} `json:"assetAdministrationShells"`
	Submodels []struct {
		ID       string `json:"id"`
		Elements []struct {
			ModelType string `json:"modelType"`
			IDShort   string `json:"idShort"`
			ValueType string `json:"valueType"`
		} `json:"submodelElements"`
	} `json:"submodels"`
	ConceptDescriptions []json.RawMessage `json:"conceptDescriptions"`
}

// idOnly pulls the id out of a ConceptDescription without decoding the rest.
type idOnly struct {
	ID string `json:"id"`
}

// idTracker records which file first declared an id and collects the
// collisions.
type idTracker struct {
	first map[string]string
	dups  map[string][]string
	order []string
}

func newIDTracker() *idTracker {
	return &idTracker{first: map[string]string{}, dups: map[string][]string{}}
}

func (t *idTracker) add(id, file string) {
	prev, seen := t.first[id]
	if !seen {
		t.first[id] = file
		return
	}
	if _, known := t.dups[id]; !known {
		t.dups[id] = []string{prev}
		t.order = append(t.order, id)
	}
	t.dups[id] = append(t.dups[id], file)
}

func (t *idTracker) duplicates() []Duplicate {
	out := make([]Duplicate, 0, len(t.order))
	for _, id := range t.order {
		out = append(out, Duplicate{ID: id, Files: t.dups[id]})
	}
	return out
}

// Scan walks dir and reports what the dataset contains. Files are visited in
// lexical order, so the working set is the same on every run.
func Scan(dir string, opts Options) (*Report, error) {
	perFile := opts.TargetsPerFile
	if perFile < 1 {
		perFile = 1
	}

	rep := &Report{Dir: dir}
	shellIDs, submodelIDs := newIDTracker(), newIDTracker()
	// One hash per distinct ConceptDescription id. 842 distinct ids over the
	// real dataset, so this stays small however many occurrences there are.
	cdHashes := map[string][32]byte{}
	conflicting := map[string]bool{}

	walkErr := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		if !strings.EqualFold(filepath.Ext(path), ".json") {
			rep.SkippedFiles++
			return nil
		}
		rel, relErr := filepath.Rel(dir, path)
		if relErr != nil {
			rel = path
		}
		rel = filepath.ToSlash(rel)

		data, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("realdataset: read %s: %w", rel, err)
		}
		var env environment
		if err := json.Unmarshal(data, &env); err != nil {
			return fmt.Errorf("realdataset: parse %s: %w", rel, err)
		}

		rep.Files++
		for _, s := range env.Shells {
			rep.Shells++
			shellIDs.add(s.ID, rel)
		}

		taken := 0
		// Tracked apart from taken so MaxTargets does not make every file
		// past the cap look like a file with nothing to write to.
		usable := false
		for _, sm := range env.Submodels {
			rep.Submodels++
			submodelIDs.add(sm.ID, rel)
			for _, el := range sm.Elements {
				if el.ModelType != "Property" || el.IDShort == "" {
					continue
				}
				rep.TopLevelProperties++
				if !writepath.Renderable(el.ValueType) {
					continue
				}
				usable = true
				if taken >= perFile {
					continue
				}
				if opts.MaxTargets > 0 && len(rep.Targets) >= opts.MaxTargets {
					continue
				}
				rep.Targets = append(rep.Targets, dataset.Target{
					SubmodelID:  sm.ID,
					ElementPath: el.IDShort,
					ValueType:   el.ValueType,
				})
				taken++
			}
		}
		if !usable {
			rep.FilesWithoutTarget++
		}

		for _, raw := range env.ConceptDescriptions {
			var cd idOnly
			if err := json.Unmarshal(raw, &cd); err != nil {
				return fmt.Errorf("realdataset: parse concept description in %s: %w", rel, err)
			}
			rep.ConceptDescriptionOccurrences++
			// The raw bytes rather than a canonical re-encoding: the files come
			// from one exporter, so formatting is uniform and a differing hash
			// means differing content. A formatting-only difference would be
			// reported as a conflict, which errs toward flagging.
			sum := sha256.Sum256(raw)
			prev, seen := cdHashes[cd.ID]
			if !seen {
				cdHashes[cd.ID] = sum
				continue
			}
			if prev != sum {
				conflicting[cd.ID] = true
			}
		}
		return nil
	})
	if walkErr != nil {
		return nil, walkErr
	}

	rep.DistinctConceptDescriptions = len(cdHashes)
	rep.ConflictingConceptDescriptions = make([]string, 0, len(conflicting))
	for id := range conflicting {
		rep.ConflictingConceptDescriptions = append(rep.ConflictingConceptDescriptions, id)
	}
	sort.Strings(rep.ConflictingConceptDescriptions)
	rep.DuplicateShellIDs = shellIDs.duplicates()
	rep.DuplicateSubmodelIDs = submodelIDs.duplicates()
	return rep, nil
}

// WriteTargets writes the scanned working set to path in the wire form the
// write-path harness reads (writepath.LoadTargets).
func WriteTargets(path string, targets []dataset.Target) error {
	if len(targets) == 0 {
		return fmt.Errorf("realdataset: write targets %s: nothing to write", path)
	}
	data, err := json.MarshalIndent(targets, "", "  ")
	if err != nil {
		return fmt.Errorf("realdataset: marshal targets: %w", err)
	}
	if err := os.WriteFile(path, append(data, '\n'), 0o644); err != nil {
		return fmt.Errorf("realdataset: write targets %s: %w", path, err)
	}
	return nil
}
