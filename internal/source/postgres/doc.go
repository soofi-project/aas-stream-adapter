// Package postgres will host the BaSyx Go Components / PostgreSQL change-data-
// capture source adapters — the AAS (#17), Submodel (#18) and
// ConceptDescription (#19) listeners, plus the BasicEventElement scanner
// (#37) — built on PostgreSQL logical replication (pgoutput) consumed via
// pglogrepl.
//
// This file is a foundation placeholder created by the #76 spike. It pins the
// replication dependencies (pgx, pglogrepl) so they survive `go mod tidy`
// before any listener code lands; there is no production logic here yet. The
// empirical schema and WAL-decoding findings that this package will build on
// are recorded in FINDINGS.md (section "BaSyx Go Components / PostgreSQL").
package postgres

import (
	// Pinned for the upcoming WAL listener (#17/#18/#19/#37); see package doc.
	_ "github.com/jackc/pglogrepl"
	_ "github.com/jackc/pgx/v5"
)
