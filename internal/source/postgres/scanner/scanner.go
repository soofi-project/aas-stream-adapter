package scanner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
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

	mu               sync.Mutex
	lastScanCommitID string
}

var _ scanner.BasicEventElementScanner = (*postgresScanner)(nil)
var _ scanner.CommitIDCapturer = (*postgresScanner)(nil)

// LastScanCommitID implements scanner.CommitIDCapturer: the LSN Scan
// captured, in the same commit ID format as StreamItem.CommitID for a
// PostgreSQL source (cdc.CommitIDFromLSN). "" before the first Scan.
func (s *postgresScanner) LastScanCommitID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastScanCommitID
}

// New connects to PostgreSQL, pings it, and returns a postgresScanner.
func New(ctx context.Context, cfg Config) (*postgresScanner, error) {
	if ctx == nil {
		return nil, errors.New("postgres/scanner: context is nil")
	}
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

// Close releases the connection pool. It is safe to call multiple times.
func (s *postgresScanner) Close() error {
	s.pool.Close()
	return nil
}

// scanRow is the intermediate result of the SQL query before conversion to
// scanner.DiscoveredEventElement.
type scanRow struct {
	SMEID         int64
	SubmodelID    string
	MessageTopic  *string
	MessageBroker *string
	Observed      *string
	IDShortPath   *string
}

// Scan implements scanner.BasicEventElementScanner.
//
// It captures the current WAL LSN via pg_current_wal_lsn(), then runs a JOIN
// query across the basic_event_element, submodel_element and submodel tables
// to discover all BasicEventElements. Each element's JSONB columns (observed,
// messageBroker) are decoded and converted to DiscoveredEventElement. The LSN
// is encoded via cdc.LSNToCheckpoint and returned as the resume token — the
// same []byte-in-checkpoint-format contract route.MaintainerConfig.Scanner
// documents and mongoScanner.Scan follows (raw change-stream resume token
// bytes) — so route.Maintainer's checkpointFromToken accepts it and the
// caller can open a WAL stream from exactly that position via
// cdc.LSNFromCheckpoint. ObservableSemanticID is resolved by querying the
// submodel_element_semantic_id_reference tables per element.
func (s *postgresScanner) Scan(ctx context.Context) ([]scanner.DiscoveredEventElement, scanner.ResumeToken, error) {
	var lsn pglogrepl.LSN
	if err := s.pool.QueryRow(ctx, "SELECT pg_current_wal_lsn()").Scan(&lsn); err != nil {
		return nil, nil, fmt.Errorf("postgres/scanner: read LSN: %w", err)
	}
	s.mu.Lock()
	s.lastScanCommitID = cdc.CommitIDFromLSN(lsn)
	s.mu.Unlock()

	query := fmt.Sprintf(`
		SELECT
			sme.id,
			sm.submodel_identifier,
			bee.message_topic,
			bee.message_broker,
			bee.observed,
			sme.idshort_path
		FROM %s bee
		JOIN %s sme ON bee.id = sme.id
		JOIN %s sm ON sme.submodel_id = sm.id
	`, s.cfg.BasicEventElementTable, s.cfg.SubmodelElementTable, s.cfg.SubmodelTable)

	rows, err := s.pool.Query(ctx, query)
	if err != nil {
		return nil, nil, fmt.Errorf("postgres/scanner: query: %w", err)
	}
	defer rows.Close()

	var discovered []scanner.DiscoveredEventElement
	for rows.Next() {
		var r scanRow
		if err := rows.Scan(&r.SMEID, &r.SubmodelID, &r.MessageTopic, &r.MessageBroker, &r.Observed, &r.IDShortPath); err != nil {
			s.log.Warn("postgres/scanner: skip row: scan failed", "error", err)
			continue
		}
		d := rowToDiscovered(r)
		if semID := s.resolveSemanticID(ctx, r.SMEID); semID != "" {
			d.ObservableSemanticID = &semID
		}
		discovered = append(discovered, d)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("postgres/scanner: iterate rows: %w", err)
	}

	return discovered, scanner.ResumeToken(cdc.LSNToCheckpoint(lsn)), nil
}

// rowToDiscovered converts a scanRow into a DiscoveredEventElement by
// decoding the JSONB columns (observed, messageBroker) into their
// DiscoveredEventElement fields. Caller must set ObservableSemanticID
// separately via resolveSemanticID.
//
// EventElementIDShortPath is populated from submodel_element.idshort_path,
// which already contains the full AASd-128 bracket-notation path (e.g.
// "EventList[0]" for SubmodelElementList children). This identifies the
// BasicEventElement itself and feeds the outgoing event's `source` reference.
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
			d.MessageBroker = aasref.ExtractReferenceID(ref)
		} else {
			d.MessageBroker = *r.MessageBroker
		}
	}
	if r.IDShortPath != nil {
		d.EventElementIDShortPath = *r.IDShortPath
	}
	if r.Observed != nil && *r.Observed != "" {
		var ref map[string]any
		if err := json.Unmarshal([]byte(*r.Observed), &ref); err == nil {
			target := aasref.ExtractObservedTarget(ref)
			d.ObservedKind = target.Kind
			d.ObservedTargetID = target.TargetID
			d.ObservedIDShortPath = target.Path
			if semID := aasref.ExtractReferenceSemanticID(ref); semID != "" {
				d.ObservedSemanticID = &semID
			}
		}
	}
	return d
}

// resolveSemanticID queries submodel_element_semantic_id_reference and its
// _key table to reconstruct the semanticId reference for the given element.
// Returns the reference as a single-string identifier (via aasref.ExtractReferenceID),
// or empty string if no semanticId is set.
func (s *postgresScanner) resolveSemanticID(ctx context.Context, smeID int64) string {
	var refType int
	if err := s.pool.QueryRow(ctx, `
		SELECT type FROM submodel_element_semantic_id_reference WHERE id = $1
	`, smeID).Scan(&refType); err != nil {
		return ""
	}

	keyRows, err := s.pool.Query(ctx, `
		SELECT type, value FROM submodel_element_semantic_id_reference_key
		WHERE reference_id = $1 ORDER BY position
	`, smeID)
	if err != nil {
		return ""
	}
	defer keyRows.Close()

	var keys []any
	for keyRows.Next() {
		var kt int
		var val string
		if err := keyRows.Scan(&kt, &val); err != nil {
			continue
		}
		keys = append(keys, map[string]any{"type": keyTypeName(kt), "value": val})
	}
	if len(keys) == 0 {
		return ""
	}

	ref := map[string]any{"type": referenceTypeName(refType), "keys": keys}
	return aasref.ExtractReferenceID(ref)
}

// keyTypeName converts a KeyTypes integer enum to its spec string name.
// Maps are from aas-go-sdk stringification.KeyTypesToString.
func keyTypeName(kt int) string {
	names := map[int]string{
		0:  "Anonymous",
		1:  "AssetAdministrationShell",
		2:  "BasicEventElement",
		3:  "Blob",
		4:  "Capability",
		5:  "ConceptDescription",
		6:  "DataElement",
		7:  "Entity",
		8:  "EventElement",
		9:  "File",
		10: "FragmentReference",
		11: "GlobalReference",
		12: "Identifiable",
		13: "MultiLanguageProperty",
		14: "Operation",
		15: "Property",
		16: "Range",
		17: "Referable",
		18: "ReferenceElement",
		19: "RelationshipElement",
		20: "Submodel",
		21: "SubmodelElement",
		22: "SubmodelElementCollection",
		23: "SubmodelElementList",
		24: "SubmodelElementStruct",
	}
	if name, ok := names[kt]; ok {
		return name
	}
	return fmt.Sprintf("KeyTypes(%d)", kt)
}

// referenceTypeName converts a ReferenceTypes integer enum to its spec string name.
func referenceTypeName(rt int) string {
	switch rt {
	case 0:
		return "ExternalReference"
	case 1:
		return "ModelReference"
	default:
		return fmt.Sprintf("ReferenceTypes(%d)", rt)
	}
}
