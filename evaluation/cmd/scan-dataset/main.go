// Command scan-dataset is the preflight for a write-path run against the real
// industrial dataset: it reads the folder of AAS environment files and writes
// the PATCH working set the harness needs, while answering whether the folder
// can be seeded at all.
//
// The dataset is machine-local and never committed, so its path is a flag and
// appears nowhere in this repository.
//
//	cd evaluation
//	go run ./cmd/scan-dataset -dir /path/to/aasx \
//	    -targets writepath/targets-real40k.json -report /tmp/scan.json
//
// Exits non-zero when files declare colliding submodel ids: BaSyx Java aborts
// startup on those, so seeding would fail hours later rather than here. The
// outputs are written either way.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"github.com/soofi-project/aas-stream-adapter/evaluation/realdataset"
)

func main() {
	dir := flag.String("dir", "", "folder of AAS environment JSON files (required)")
	targetsPath := flag.String("targets", "", "write the PATCH working set here (writepath's WRITEPATH_TARGETS format)")
	reportPath := flag.String("report", "", "write the full scan report here as JSON")
	count := flag.Int("count", 100, "size of the working set; 0 for every target found")
	perFile := flag.Int("per-file", 1, "targets taken from one environment file, so the working set spreads across shells")
	flag.Parse()

	if *dir == "" {
		fmt.Fprintln(os.Stderr, "scan-dataset: -dir is required")
		flag.Usage()
		os.Exit(2)
	}

	rep, err := realdataset.Scan(*dir, realdataset.Options{TargetsPerFile: *perFile, MaxTargets: *count})
	if err != nil {
		fmt.Fprintln(os.Stderr, "scan-dataset:", err)
		os.Exit(1)
	}

	fmt.Printf("files             %d parsed, %d skipped (non-.json), %d without a usable PATCH target\n",
		rep.Files, rep.SkippedFiles, rep.FilesWithoutTarget)
	fmt.Printf("model             %d shells, %d submodels, %d top-level Properties\n",
		rep.Shells, rep.Submodels, rep.TopLevelProperties)
	fmt.Printf("concept descs     %d occurrences, %d distinct", rep.ConceptDescriptionOccurrences, rep.DistinctConceptDescriptions)
	if rep.DistinctConceptDescriptions > 0 {
		fmt.Printf(" (%.1fx duplication)", float64(rep.ConceptDescriptionOccurrences)/float64(rep.DistinctConceptDescriptions))
	}
	fmt.Printf(", %d with differing content\n", len(rep.ConflictingConceptDescriptions))
	fmt.Printf("duplicate ids     %d submodel, %d shell\n", len(rep.DuplicateSubmodelIDs), len(rep.DuplicateShellIDs))
	fmt.Printf("targets           %d\n", len(rep.Targets))

	for _, d := range rep.DuplicateSubmodelIDs {
		fmt.Fprintf(os.Stderr, "duplicate submodel id %s in %v\n", d.ID, d.Files)
	}

	if *targetsPath != "" {
		if err := realdataset.WriteTargets(*targetsPath, rep.Targets); err != nil {
			fmt.Fprintln(os.Stderr, "scan-dataset:", err)
			os.Exit(1)
		}
		fmt.Println("targets written to", *targetsPath)
	}
	if *reportPath != "" {
		data, err := json.MarshalIndent(rep, "", "  ")
		if err == nil {
			err = os.WriteFile(*reportPath, append(data, '\n'), 0o644)
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, "scan-dataset:", err)
			os.Exit(1)
		}
		fmt.Println("report written to", *reportPath)
	}

	if len(rep.DuplicateSubmodelIDs) > 0 {
		fmt.Fprintf(os.Stderr, "\nscan-dataset: %d colliding submodel id(s) — BaSyx Java aborts startup on these; the folder cannot be seeded as it stands\n",
			len(rep.DuplicateSubmodelIDs))
		os.Exit(1)
	}
}
