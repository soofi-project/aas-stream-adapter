package writepath

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// postgresProbe reads WAL position and replication-slot lag before and after
// the sweep.
type postgresProbe struct {
	dsn    string
	arm    string
	conn   *pgx.Conn
	before pgSample
}

// pgSample is one reading of WAL position plus the adapter's logical slot.
type pgSample struct {
	walBytes     int64 // absolute WAL position in bytes (LSN diff from 0/0)
	slotName     string
	slotPresent  bool
	slotLagBytes int64 // confirmed_flush_lsn lag at sample time
}

func (p *postgresProbe) Before(ctx context.Context) error {
	connCtx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	c, err := pgx.Connect(connCtx, p.dsn)
	if err != nil {
		return fmt.Errorf("pg connect %s: %w", redactDSN(p.dsn), err)
	}
	p.conn = c
	s, err := readPGSample(ctx, c)
	if err != nil {
		_ = c.Close(ctx)
		return err
	}
	p.before = s
	return nil
}

func (p *postgresProbe) After(ctx context.Context, writeOps int, sweep time.Duration) (*Amplification, error) {
	s, err := readPGSample(ctx, p.conn)
	if err != nil {
		return nil, err
	}
	return &Amplification{
		Backend:  "postgresql",
		Arm:      p.arm,
		WriteOps: writeOps,
		SweepSec: sweep.Seconds(),
		Postgres: ptr(postgresReport(p.before, s, writeOps)),
	}, nil
}

// redactDSN strips userinfo (and, for keyword-style DSNs, any password=...
// component) so a connection string can be logged without leaking credentials.
// A DSN that can't be parsed as a URL is treated as keyword-style, where the
// only credential-bearing bit is a password=... key.
func redactDSN(dsn string) string {
	if u, err := url.Parse(dsn); err == nil && u.Host != "" {
		u.User = nil
		return u.Redacted()
	}
	return redactKeywordPassword(dsn)
}

// redactKeywordPassword replaces the value of a "password=..." key in a
// libpq keyword/value connection string ("host=... password=secret ...")
// with a placeholder, leaving every other field intact.
func redactKeywordPassword(dsn string) string {
	fields := strings.Fields(dsn)
	for i, f := range fields {
		if k, _, ok := strings.Cut(f, "="); ok && strings.EqualFold(k, "password") {
			fields[i] = "password=***"
		}
	}
	return strings.Join(fields, " ")
}

func (p *postgresProbe) Close(ctx context.Context) error {
	if p.conn == nil {
		return nil
	}
	return p.conn.Close(ctx)
}

// readPGSample reads the current WAL byte position and, when one exists, the
// adapter's logical replication slot and its flush-lag.
func readPGSample(ctx context.Context, c *pgx.Conn) (pgSample, error) {
	sampleCtx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()

	var s pgSample
	// Absolute WAL position: bytes from the start of WAL to the current LSN.
	// The diff to '0/0' is the standard way to turn an LSN into a monotonic
	// byte counter whose delta is the WAL generated over the sweep.
	if err := c.QueryRow(sampleCtx,
		"SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::bigint").Scan(&s.walBytes); err != nil {
		return pgSample{}, fmt.Errorf("pg wal lsn: %w", err)
	}

	// The adapter's slot (pgoutput, logical). C0 has no slot → the query
	// returns no rows, which is the expected negative-control state.
	var lag int64
	err := c.QueryRow(sampleCtx, `
		SELECT slot_name,
		       pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint
		FROM pg_replication_slots
		WHERE slot_type = 'logical' AND plugin = 'pgoutput'
		ORDER BY slot_name LIMIT 1`).Scan(&s.slotName, &lag)
	switch {
	case err == nil:
		s.slotPresent = true
		s.slotLagBytes = lag
	case errors.Is(err, pgx.ErrNoRows):
		// no slot (C0) — slot fields stay zero
	default:
		return pgSample{}, fmt.Errorf("pg replication slot: %w", err)
	}
	return s, nil
}
