package cdc

import "strings"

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

// hasReplicationParam reports whether the DSN already sets `replication`,
// in either DSN form. It matches the parameter name only where one can
// actually start — after ?, & or a space — so a database or password
// containing the text "replication=" is not mistaken for the setting.
func hasReplicationParam(uri string) bool {
	for _, sep := range []string{"?", "&", " "} {
		if strings.Contains(uri, sep+"replication=") {
			return true
		}
	}
	return false
}
