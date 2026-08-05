// Package matrix implements the paper's cross-backend test matrix: a
// shared scenario table (Scenarios, MatrixScenario, ExpectedEvent) and a
// BasyxAPI helper that drive the adapter/bridge binaries against MongoDB
// and PostgreSQL backends and observe sink output, black-box.
//
// Tracked as GitLab issues #107 (harness), #108 (adapter x MongoDB),
// #109 (adapter x PostgreSQL), #110 (bridge x MongoDB), #111
// (bridge x PostgreSQL) and #112 (the sink dimension: adapter x NATS,
// MQTT and HTTP).
//
// Run the cells one at a time; see the "Integration test matrix" section
// of evaluation/README.md for the invocations and their prerequisites.
package matrix
