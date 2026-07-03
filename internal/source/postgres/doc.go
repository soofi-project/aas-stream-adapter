// Package postgres hosts the BaSyx Go Components / PostgreSQL change-data-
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
//
// Two findings from the spike are load-bearing for the listener design:
//   - Scope the PUBLICATION to the repository tables, NOT `FOR ALL TABLES`:
//     because the Go env runs with the registry integrated, one repository
//     write also touches descriptor tables in the same transaction, so a
//     `FOR ALL TABLES` publication would double-emit every change.
//   - DELETE records carry only the primary key under `REPLICA IDENTITY
//     default`. For aas/submodel/submodel_element that PK is the surrogate
//     bigint, not the business identifier, so the listener maps it back via
//     `REPLICA IDENTITY FULL` (self-describing DELETE tuples) instead of an
//     unbounded surrogate→identifier cache.
//
// # Implemented adapters
//
//   - postgres/aas: AAS repository WAL listener (#17) — implemented.
//   - postgres/submodel: Submodel repository WAL listener (#18) — implemented.
//   - postgres/conceptdescription: ConceptDescription (#19) — implemented.
//   - postgres/cdc: shared pgoutput decoding and transaction grouping.
package postgres

import (
	// Pinned for the WAL listeners; see package doc.
	_ "github.com/jackc/pglogrepl"
	_ "github.com/jackc/pgx/v5"
)
