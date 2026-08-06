// Package dataset generates and seeds a synthetic AAS dataset for the
// write-path evaluation (#124/#139).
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
// comparability with the event-pipeline measurement of story #1.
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
// TargetSubmodelBytes is calibrated against the serialised size distribution
// of the reference dataset. Measured so far, over the committed MiR100 seed in
// deploy/compose/aasx/ (6 submodels, compact JSON, bytes):
//
//	min 951 · median 3317 · max 7168
//
// DefaultTargetSubmodelBytes is 4096, just above that median. The ~39.5k-shell
// industrial dataset has not been measured yet — its host path was not
// available when this package was written. Once it is, measure the median and
// p95 submodel bytes over it and re-set the default here; the MiR100 figures
// are an interim baseline over six documents and carry no distributional
// weight.
//
// # Determinism
//
// Generation is a pure function of (Params, shell index): every submodel
// derives its own PRNG from an FNV-1a hash of the seed and the indices, so a
// given seed produces byte-identical output regardless of how many workers
// seed it or in what order.
package dataset
