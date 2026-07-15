// Package benchmark measures message size, encode/decode throughput, and
// end-to-end publish latency across the adapter's two payload encoding modes
// (json and json+blob), for the evaluation.
//
// The size and throughput benchmarks are pure in-process Go micro-benchmarks
// (testing.B) — they need no Docker. The publish-latency benchmark brings up
// a Kafka testcontainer (build tag: integration).
//
// This is a black-box re-implementation: the encoders here are byte-for-byte
// identical to the adapter's internal/sink/kafka encoders, but the evaluation
// module never imports internal/* (see
// docs/superpowers/specs/2026-07-13-evaluation-subfolder-design.md).
//
// Tracked as GitLab issue #73.
package benchmark
