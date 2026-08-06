// Package dataset generates and seeds a synthetic AAS dataset for the
// write-path evaluation.
//
// # Why synthetic
//
// The write-path design spec calls for the ~39,500-shell industrial dataset.
// That dataset is machine-local and cannot be committed, so a reviewer cannot
// reproduce a run from this repository. What the write-path measurement
// actually depends on is data *volume* and document *size* — pre-image bytes
// per write in MongoDB and WAL bytes per write in PostgreSQL scale with those,
// not with how realistic the content is. A parameterised generator therefore
// reproduces the scaling effect while being an artifact of the paper. The real
// dataset stays as a confirmation run, for external validity and for
// comparability with the event-pipeline measurement of the event-pipeline evaluation.
//
// # Shape
//
// Each generated submodel carries ElementsPerSubmodel top-level Property
// elements with renderable value types (numeric, boolean, string). This is a
// hard constraint, not a stylistic one: writepath.DiscoverWorkingSet only
// accepts top-level Properties whose valueType the load generator can render
// fresh values for, so a dataset without them yields no PATCH targets and the
// sweep cannot run.
//
// Bulk is added as filler Properties nested inside a single
// "Payload" SubmodelElementCollection rather than as more top-level
// Properties. Nesting keeps them out of the discovered working set, so
// document size and working-set size stay independent knobs — growing a
// submodel to 40 KB does not silently change which elements the sweep
// PATCHes.
//
// # Calibration
//
// The defaults are calibrated against the ~39.5k-shell industrial reference
// dataset (39,508 AASX/JSON environment files). Measured over a random sample
// of 200 of those files (1,136 submodels), compact JSON:
//
//	shells per file          median 1
//	submodels per shell      median 6      (min 5, max 7)
//	submodel bytes           median 8,801  (min 702, p95 25,892, p99 56,864)
//	top-level elements       median 3      (p95 14, max 89)
//
// Hence DefaultSubmodelsPerShell = 6, DefaultElementsPerSubmodel = 3 and
// DefaultTargetSubmodelBytes = 8800. The medians are what the write-path
// measurement depends on: pre-image bytes and WAL bytes per write scale with
// document size, so matching the median submodel keeps the per-write
// amplification comparable to the real dataset.
//
// The distribution is heavily right-skewed (p99 is 6.5x the median), which the
// generator does not reproduce — every generated submodel sits at the target
// size. That is deliberate: a fixed size makes the arms comparable to each
// other, which is what the four deltas need. It also means the figures
// understate the tail behaviour of the real dataset.
//
// For reference, the same measurement over the committed MiR100 seed in
// deploy/compose/aasx/ (6 submodels only, no distributional weight):
// min 951, median 3,317, max 7,168 bytes.
//
// One further property of the reference dataset, relevant to seeding it
// directly rather than synthetically: its ConceptDescriptions are massively
// duplicated — 135,015 occurrences resolving to 842 distinct ids over a
// 2,000-file sample (~160x), 15 of which carry differing content between
// files. See evaluation/compose/README.md.
//
// # Determinism
//
// Generation is a pure function of (Params, shell index): every submodel
// derives its own PRNG from an FNV-1a hash of the seed and the indices, so a
// given seed produces byte-identical output regardless of how many workers
// seed it or in what order.
package dataset
