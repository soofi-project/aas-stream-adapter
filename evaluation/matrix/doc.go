// Package matrix implements the evaluation's cross-backend test matrix: a
// shared scenario table (Scenarios, MatrixScenario, ExpectedEvent) and a
// BasyxAPI helper that drive the adapter/bridge binaries against MongoDB
// and PostgreSQL backends and observe sink output, black-box.
//
// The cells are: the shared harness, adapter x MongoDB,
// adapter x PostgreSQL, bridge x MongoDB, bridge x PostgreSQL
// and the sink dimension (adapter x NATS,
// MQTT and HTTP).
//
// Run the cells one at a time; see the "Integration test matrix" section
// of evaluation/README.md for the invocations and their prerequisites.
package matrix
