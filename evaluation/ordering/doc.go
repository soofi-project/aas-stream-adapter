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
// The adapter's *ordering* comes from the oplog and cannot be attacked —
// inversions are structurally zero. Its per-commit *fidelity* rests on the
// post-image the source reads: the MongoDB sources request
// fullDocument=whenAvailable over collections with
// changeStreamPreAndPostImages enabled, so the server delivers the image
// recorded for the commit rather than the document state at fetch time. The
// fetch-time variant (options.UpdateLookup) is a follow-up read that
// resolves whenever the consumer gets to the event — which even with
// sequential writes can be after the next commit — and the first live run of
// this harness measured exactly that collapse before the sources were
// switched. Under CDC the recorded image makes fidelity reachable; the
// in-request decorator has no equivalent without a transaction. That is the
// stronger claim of the evaluation: under CDC, ordering is free and fidelity is
// reachable; under dual-write, fidelity is not. Any loss or staleness this
// arm still shows is a publisher defect and is reported as one.
//
// # Addresses, not only values
//
// A value alone does not say whether an event was correct. An event can carry
// the right value, at a measurable time, and deliver it under the wrong idShort
// path — which is what a consumer routes on. For a long time this harness could
// not see that at all: the ground truth recorded only values, and the join
// paired commit and event by value alone, so a right value at a wrong address
// was indistinguishable from a correct event.
//
// It now records, per commit, the path the element carried *at that commit*
// (TruthEntry.Path), extracts the address each event claims (ExtractProbe), and
// counts the disagreements as Defects.Misaddressed. Misaddressed events keep
// their latency sample: they arrived, only elsewhere.
//
// Two limits are deliberate and visible in the output rather than smoothed over:
//
//   - The BaSyx MQTT arm carries no address in the message body — the element's
//     identity lives in the topic — so its comparisons are counted as
//     AddressUnverifiable. A zero in its Misaddressed column means *not
//     measured*, never *none found*.
//   - The value sweep never renames and never deletes, so it walks the identity
//     path only in its easy case. Reaching the other branches needs
//     ORDERING_WORKLOAD=rename or =delete (see Workload); the rename workload
//     writes below a collection and renames the collection under load, the
//     delete workload destroys the submodel it was writing to.
//
// The detection power itself is demonstrated rather than asserted, by running
// one workload twice against configurations that differ in exactly one
// correctness mechanism — the adapter's log-fed replica on PostgreSQL
// (SOURCE_CONTENT_READ), change-stream pre-images on MongoDB. A harness reporting the
// same numbers for both halves of such a pair has not gained the sight this is
// about, and a green run alone would look no different.
//
// # Ground truth
//
// Truth opens its own change stream with SetFullDocument(options.Required) on a
// collection with changeStreamPreAndPostImages enabled. The stream's delivery
// order is the oplog order, and Required delivers the image recorded for that
// commit and errors if there is none — no silent fallback to the fetch-time
// lookup, which is what qualifies this reader as the yardstick.
//
// PostgresTruth is its counterpart on the other backend, and it decodes the
// identity table as well as the value table: the path a commit wrote under is
// only knowable from the log, since by scoring time the database holds whatever
// the last rename left. That makes it a second, independent implementation of
// the invariant the adapter's replica also maintains — deliberately not a reuse
// of it. A yardstick that imports the mechanism under test cannot
// detect that mechanism failing.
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
