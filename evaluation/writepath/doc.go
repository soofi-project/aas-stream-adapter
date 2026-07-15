// Package writepath implements the write-path cost harness for the paper's
// evaluation (story #124): a closed-loop load generator that drives repeated
// submodel-element PATCHes against a running compose arm and reports
// client-observed latency percentiles (p50/p95/p99) and sustained throughput
// per concurrency level.
//
// The harness measures a stack that is already up — it does not orchestrate
// compose; arm bring-up is documented in ../compose/README.md. The adapter
// stays a black box throughout.
//
// Tracked as GitLab issue #126 (harness); #127 (amplification counters) and
// #128 (the six-arm run) sit on top.
package writepath
