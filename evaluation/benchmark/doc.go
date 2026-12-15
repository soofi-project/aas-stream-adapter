// Package benchmark measures message size, encode/decode throughput, and
// end-to-end publish latency across the adapter's four payload encoding modes
// (json, json+string, json+base64, and json+blob), for the adapter's
// evaluation.
//
// The size and throughput benchmarks are pure in-process Go micro-benchmarks
// (testing.B) — they need no Docker. The publish-latency benchmark brings up
// a Kafka testcontainer (build tag: integration).
//
// This is a black-box re-implementation: the encoders here are byte-for-byte
// identical to the adapter's internal/sink/kafka encoders, but the evaluation
// module never imports internal/*.
package benchmark
