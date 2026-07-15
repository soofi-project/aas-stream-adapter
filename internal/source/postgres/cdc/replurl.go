package cdc

import (
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

// ReplicationURI derives the replication DSN from an ordinary PostgreSQL DSN
// by requesting the replication protocol on it.
//
// The two protocols are mutually exclusive on a single connection: with
// replication=database the server answers IDENTIFY_SYSTEM but rejects the
// extended query protocol ("extended query protocol not supported in a
// replication connection"), and without it the reverse holds ("syntax error at
// or near IDENTIFY_SYSTEM"). A WalStreamer needs both, so it opens two
// connections — but deployments configure only one URI (SOURCE_URI), which has
// to be the query DSN because that is the form everything else understands.
// Hence the derivation.
//
// An existing replication setting is left alone: a caller that spelled it out
// means it, and silently rewriting replication=true (the physical-replication
// form) to database would be a surprising override rather than a default.
//
// Both DSN forms pgx accepts are handled: URI (postgres://…) and keyword/value
// (host=… dbname=…). An empty URI passes through so callers can keep treating
// "unset" as unset.
func ReplicationURI(uri string) string {
	if uri == "" {
		return ""
	}
	if hasReplicationParam(uri) {
		return uri
	}
	// Keyword/value DSNs have no scheme and separate settings by spaces; URIs
	// carry the setting in the query string.
	if !strings.Contains(uri, "://") {
		return uri + " replication=database"
	}
	if strings.Contains(uri, "?") {
		return uri + "&replication=database"
	}
	return uri + "?replication=database"
}

// hasReplicationParam reports whether the DSN already sets `replication`.
//
// It asks pgx rather than matching separators, because both directions of a
// textual guess are wrong in ways that matter and neither is exotic:
//
//   - "replication=true host=x" has no separator before the setting, so a
//     separator match misses it and appends a second one. pgx applies
//     last-wins, so the caller's explicit physical-replication setting would
//     be silently rewritten to database.
//   - "host=x password='a replication=b'" contains " replication=" inside a
//     quoted value. A separator match reads that as the setting, appends
//     nothing, and the connection then opens as an ordinary one and dies at
//     IDENTIFY_SYSTEM — the exact failure this file exists to prevent.
//
// ParseConfig applies pgx's own quoting and precedence rules, so it agrees
// with what Connect will actually do. A DSN pgx cannot parse is reported as
// "not set": Connect will reject it anyway, and its error is the better one
// for the caller to see.
func hasReplicationParam(uri string) bool {
	cfg, err := pgconn.ParseConfig(uri)
	if err != nil {
		return false
	}
	return cfg.RuntimeParams["replication"] != ""
}
