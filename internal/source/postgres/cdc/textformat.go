package cdc

import (
	"context"

	"github.com/jackc/pgx/v5/pgconn"
)

// valueTextParams are the session settings that decide how pgoutput renders
// a column value as text. pgoutput runs the type's output function in the
// walsender, so without them the text follows the primary's server, database
// or role configuration: under DateStyle "SQL, DMY" a date leaves as
// 02/12/2026, which a reader under the default "ISO, MDY" takes for
// 12 February. PostgreSQL's own subscriber pins the same three settings on its
// replication connection, for the same reason.
var valueTextParams = map[string]string{
	"datestyle":          "ISO",
	"intervalstyle":      "postgres",
	"extra_float_digits": "3",
}

// connectReplication opens the replication connection with valueTextParams
// pinned, so the text of every value is independent of how the primary is
// configured. They override the DSN too: the replica parses the text under its
// own session, so any other value would only move the mismatch into the DSN.
func connectReplication(ctx context.Context, uri string) (*pgconn.PgConn, error) {
	cfg, err := pgconn.ParseConfig(uri)
	if err != nil {
		return nil, err
	}
	pinValueText(cfg)
	return pgconn.ConnectConfig(ctx, cfg)
}

func pinValueText(cfg *pgconn.Config) {
	for k, v := range valueTextParams {
		cfg.RuntimeParams[k] = v
	}
}
