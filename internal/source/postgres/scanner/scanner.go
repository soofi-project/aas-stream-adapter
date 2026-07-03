package scanner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

const (
	DefaultBasicEventElementTable = "basic_event_element"
	DefaultSubmodelElementTable   = "submodel_element"
	DefaultSubmodelTable          = "submodel"
)

// Config configures the PostgreSQL BasicEventElement scanner.
type Config struct {
	// URI is the PostgreSQL connection string. Required.
	URI string
	// BasicEventElementTable defaults to DefaultBasicEventElementTable when empty.
	BasicEventElementTable string
	// SubmodelElementTable defaults to DefaultSubmodelElementTable when empty.
	SubmodelElementTable string
	// SubmodelTable defaults to DefaultSubmodelTable when empty.
	SubmodelTable string
	// Logger receives warnings. Defaults to slog.Default() when nil.
	Logger *slog.Logger
}

// postgresScanner implements scanner.BasicEventElementScanner for PostgreSQL.
// It scans the basic_event_element table (BaSyx Go normalized schema) for
// BasicEventElements using a JOIN across the submodel hierarchy and returns
// them alongside a WAL LSN as the resume token.
type postgresScanner struct {
	pool *pgxpool.Pool
	cfg  Config
	log  *slog.Logger
}

var _ scanner.BasicEventElementScanner = (*postgresScanner)(nil)

// New connects to PostgreSQL, pings it, and returns a postgresScanner.
func New(ctx context.Context, cfg Config) (*postgresScanner, error) {
	if cfg.URI == "" {
		return nil, errors.New("postgres/scanner: Config.URI is required")
	}
	if cfg.BasicEventElementTable == "" {
		cfg.BasicEventElementTable = DefaultBasicEventElementTable
	}
	if cfg.SubmodelElementTable == "" {
		cfg.SubmodelElementTable = DefaultSubmodelElementTable
	}
	if cfg.SubmodelTable == "" {
		cfg.SubmodelTable = DefaultSubmodelTable
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	pool, err := pgxpool.New(ctx, cfg.URI)
	if err != nil {
		return nil, fmt.Errorf("postgres/scanner: create pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres/scanner: ping: %w", err)
	}

	return &postgresScanner{
		pool: pool,
		cfg:  cfg,
		log:  logger,
	}, nil
}

// Close releases the connection pool.
func (s *postgresScanner) Close() {
	s.pool.Close()
}

// scanRow is the intermediate result of the SQL query before conversion to
// scanner.DiscoveredEventElement.
type scanRow struct {
	SubmodelID    string
	MessageTopic  *string
	MessageBroker *string
	Observed      *string
}

// Scan implements scanner.BasicEventElementScanner.
//
// It captures the current WAL LSN via pg_current_wal_lsn(), then runs a JOIN
// query across the basic_event_element, submodel_element and submodel tables
// to discover all BasicEventElements. Each element's JSONB columns (observed,
// messageBroker) are decoded and converted to DiscoveredEventElement. The LSN
// is returned as the resume token so the caller can open a WAL stream from
// exactly that position.
func (s *postgresScanner) Scan(ctx context.Context) ([]scanner.DiscoveredEventElement, scanner.ResumeToken, error) {
	var lsn pglogrepl.LSN
	if err := s.pool.QueryRow(ctx, "SELECT pg_current_wal_lsn()").Scan(&lsn); err != nil {
		return nil, nil, fmt.Errorf("postgres/scanner: read LSN: %w", err)
	}

	query := fmt.Sprintf(`
		SELECT
			sm.submodel_identifier,
			bee.message_topic,
			bee.message_broker,
			bee.observed
		FROM %s bee
		JOIN %s sme ON bee.id = sme.id
		JOIN %s sm ON sme.submodel_id = sm.id
	`, s.cfg.BasicEventElementTable, s.cfg.SubmodelElementTable, s.cfg.SubmodelTable)

	rows, err := s.pool.Query(ctx, query)
	if err != nil {
		return nil, nil, fmt.Errorf("postgres/scanner: query: %w", err)
	}
	defer rows.Close()

	// TODO: Populate ObservableSemanticID for each element by querying
	// submodel_element_semantic_id_reference + _key tables (similar to
	// fillElementPayload in internal/source/postgres/submodel/reconstruct.go).
	// This requires the numeric submodel_element.id — add it to the SELECT
	// and scanRow struct.

	var discovered []scanner.DiscoveredEventElement
	for rows.Next() {
		var r scanRow
		if err := rows.Scan(&r.SubmodelID, &r.MessageTopic, &r.MessageBroker, &r.Observed); err != nil {
			s.log.Warn("postgres/scanner: skip row: scan failed", "error", err)
			continue
		}
		d := rowToDiscovered(r)
		discovered = append(discovered, d)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("postgres/scanner: iterate rows: %w", err)
	}

	return discovered, lsn, nil
}

// rowToDiscovered converts a scanRow into a DiscoveredEventElement by
// decoding the JSONB columns (observed, messageBroker) into their
// DiscoveredEventElement fields.
func rowToDiscovered(r scanRow) scanner.DiscoveredEventElement {
	d := scanner.DiscoveredEventElement{
		SubmodelID: r.SubmodelID,
	}
	if r.MessageTopic != nil {
		d.MessageTopic = *r.MessageTopic
	}
	if r.MessageBroker != nil && *r.MessageBroker != "" {
		var ref map[string]any
		if err := json.Unmarshal([]byte(*r.MessageBroker), &ref); err == nil {
			d.MessageBroker = extractReferenceID(ref)
		} else {
			d.MessageBroker = *r.MessageBroker
		}
	}
	if r.Observed != nil && *r.Observed != "" {
		var ref map[string]any
		if err := json.Unmarshal([]byte(*r.Observed), &ref); err == nil {
			d.ObservedIDShortPath = extractObservedPath(ref)
			if semID := extractReferenceSemanticID(ref); semID != "" {
				d.ObservedSemanticID = &semID
			}
		}
	}
	return d
}

// extractObservedPath reads the AAS Reference's keys and returns the idShort
// path (key values joined by "."), skipping the Submodel-level key.
func extractObservedPath(ref map[string]any) string {
	rawKeys, ok := ref["keys"].([]any)
	if !ok {
		return ""
	}
	var parts []string
	for _, rk := range rawKeys {
		key, ok := rk.(map[string]any)
		if !ok {
			continue
		}
		val, _ := key["value"].(string)
		if val == "" {
			continue
		}
		if keyType, _ := key["type"].(string); keyType == "Submodel" {
			continue
		}
		parts = append(parts, val)
	}
	return strings.Join(parts, ".")
}

// extractReferenceID serialises an AAS Reference map to a single-string
// identifier. If the reference has a GlobalReference-type key, that key's
// value is returned; otherwise the entire keys array is joined with "/".
func extractReferenceID(ref map[string]any) string {
	rawKeys, ok := ref["keys"].([]any)
	if !ok || len(rawKeys) == 0 {
		return ""
	}
	for _, rk := range rawKeys {
		key, ok := rk.(map[string]any)
		if !ok {
			continue
		}
		kt, _ := key["type"].(string)
		if kt == "GlobalReference" {
			if v, ok := key["value"].(string); ok {
				return v
			}
		}
	}
	var vals []string
	for _, rk := range rawKeys {
		key, ok := rk.(map[string]any)
		if !ok {
			continue
		}
		if v, ok := key["value"].(string); ok {
			vals = append(vals, v)
		}
	}
	return strings.Join(vals, "/")
}

// extractReferenceSemanticID reads the referredSemanticId from a Reference map.
func extractReferenceSemanticID(ref map[string]any) string {
	semID, ok := ref["referredSemanticId"].(map[string]any)
	if !ok {
		return ""
	}
	return extractReferenceID(semID)
}
