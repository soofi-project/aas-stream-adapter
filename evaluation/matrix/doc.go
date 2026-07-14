// Package matrix implements the paper's cross-backend test matrix: a
// shared scenario table (Scenarios, MatrixScenario, ExpectedEvent) and a
// BasyxAPI helper that drive the adapter/bridge binaries against MongoDB
// and PostgreSQL backends and observe sink output, black-box.
//
// Tracked as GitLab issues #107 (harness), #108 (adapter x MongoDB),
// #109 (adapter x PostgreSQL), #110 (bridge x MongoDB), #111
// (bridge x PostgreSQL).
package matrix
