// Package ordering measures what dual-write publishing does to event ordering
// and event fidelity, against change-data-capture publishing, under the same
// concurrent load.
//
// # What is being compared
//
// The baseline is not written here. BaSyx Java ships it: the Kafka and MQTT
// repository features publish inside the request path, and their sequence is
//
//	decorated.setSubmodelElementValue(submodelId, idShortPath, value);
//	SubmodelElement el = decorated.getSubmodelElement(submodelId, idShortPath);
//	eventHandler.onSubmodelElementUpdated(el, submodelId, idShortPath);
//
// with no lock, no synchronized block and no transaction spanning the write and
// the publish. Measuring against shipped software rather than against a
// baseline of one's own construction is the point: a self-built baseline
// invites the objection that the thing being beaten was built to be beaten.
//
// The other arm is the adapter, which publishes from the MongoDB change stream.
// Both run at the same time in the same stack, driven by one load, onto
// separate topics of the same broker, and are scored against one ground truth —
// so run-to-run variance cannot explain a difference between them.
//
// # Why three defect classes
//
// The re-read moves the measurement beyond reordering. What is published is not
// the value the thread wrote but the value the follow-up read found. If session
// A writes 5 and session B writes 6 and both then read, two events carry 6 and
// none carries 5, although 5 is in the oplog. That is event loss plus
// duplication, not merely an inversion, so Analyze counts inversion, loss and
// staleness separately (see Defects).
//
// # The CDC arm is not exempt
//
// All three MongoDB sources request the post-image with
// SetFullDocument(options.UpdateLookup), which is also a follow-up read. The
// adapter's *ordering* comes from the oplog and cannot be attacked — inversions
// are structurally zero — but its per-commit *fidelity* rests on that lookup,
// so this arm can show loss or staleness too. That is measured and reported
// rather than repaired in advance. If it shows up, the fix is small
// (options.WhenAvailable over an already-enabled pre/post-image collection) and
// belongs in its own bug ticket, whereas the in-request decorator has no
// equivalent available to it without a transaction. That is the stronger claim
// for the paper: under CDC, ordering is free and fidelity is reachable; under
// dual-write, fidelity is not.
//
// # Ground truth
//
// Truth opens its own change stream with SetFullDocument(options.Required) on a
// collection with changeStreamPreAndPostImages enabled. The stream's delivery
// order is the oplog order, and Required delivers the image recorded for that
// commit rather than whatever the document holds at read time — the difference
// from UpdateLookup is exactly what qualifies this reader as the yardstick.
//
// # Running
//
// Against a running compose stack (see ../compose/README.md), never against
// testcontainers:
//
//	cd evaluation
//	ORDERING_CONFIG=mongo-kafka go test ./ordering/ -tags=integration -v -timeout 0
//
// The unit tests — analysis, extraction, config, value encoding — need no
// Docker: `go test ./ordering/`.
//
// The harness treats the adapter as a black box, per the evaluation module's
// rule: no import from internal/*. Enabling post-images is therefore
// reimplemented locally in truth.go instead of reusing
// internal/source/mongo/cdc.
package ordering
