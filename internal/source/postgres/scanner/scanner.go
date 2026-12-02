package scanner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"github.com/FriedJannik/aas-go-sdk/stringification"
	aastypes "github.com/FriedJannik/aas-go-sdk/types"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/submodel"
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
	Direction     *int // BaSyx Go's Direction enum column
	State         *int // BaSyx Go's StateOfEvent enum column
	// ListSemanticID is the semanticIdListElement JSONB of the
	// SubmodelElementList the BEE is a direct child of; nil when the parent
	// is no list (or the BEE is top-level).
	ListSemanticID *string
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
// cdc.LSNFromCheckpoint. The BEE's own semanticId is resolved by querying the
// submodel_element_semantic_id_reference tables per element (for a list item
// without one, the list's semanticIdListElement, AASd-115), and its typed
// key chain by walking parent_sme_id up to the top-level element.
//
// A read that fails, on the main query or on any element's semanticId or key
// chain, fails the whole scan. The index is built once, at startup: a partial
// one would let the bridge report ready and silently drop every event of the
// elements it lacks, so the bridge stops instead.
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
			sme.idshort_path,
			bee.direction,
			bee.state,
			sml.semantic_id_list_element
		FROM %s bee
		JOIN %s sme ON bee.id = sme.id
		JOIN %s sm ON sme.submodel_id = sm.id
		LEFT JOIN submodel_element_list sml ON sml.id = sme.parent_sme_id
	`, s.cfg.BasicEventElementTable, s.cfg.SubmodelElementTable, s.cfg.SubmodelTable)

	rows, err := s.pool.Query(ctx, query)
	if err != nil {
		return nil, nil, fmt.Errorf("postgres/scanner: query: %w", err)
	}
	defer rows.Close()

	var discovered []scanner.DiscoveredEventElement
	for rows.Next() {
		var r scanRow
		if err := rows.Scan(&r.SMEID, &r.SubmodelID, &r.MessageTopic, &r.MessageBroker, &r.Observed, &r.IDShortPath, &r.Direction, &r.State, &r.ListSemanticID); err != nil {
			// pgx makes a scan error fatal for the whole result set, so
			// there is no next row to skip to.
			return nil, nil, fmt.Errorf("postgres/scanner: scan row: %w", err)
		}
		d := rowToDiscovered(r)
		own, err := s.resolveSemanticID(ctx, r.SMEID)
		if err != nil {
			return nil, nil, fmt.Errorf("postgres/scanner: BasicEventElement %q (sme_id %d) in submodel %q: semanticId: %w",
				d.EventElementIDShortPath, r.SMEID, r.SubmodelID, err)
		}
		d.SemanticID = semanticIDOrListElement(own, r.ListSemanticID)
		keys, err := s.resolveEventElementKeys(ctx, r.SMEID, d.EventElementIDShortPath)
		if err != nil {
			return nil, nil, fmt.Errorf("postgres/scanner: BasicEventElement %q (sme_id %d) in submodel %q: key chain: %w",
				d.EventElementIDShortPath, r.SMEID, r.SubmodelID, err)
		}
		d.EventElementKeys = keys
		discovered = append(discovered, d)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("postgres/scanner: iterate rows: %w", err)
	}

	return discovered, scanner.ResumeToken(cdc.LSNToCheckpoint(lsn)), nil
}

// rowToDiscovered converts a scanRow into a DiscoveredEventElement by
// decoding the JSONB columns (observed, messageBroker) into their
// DiscoveredEventElement fields. Caller must set SemanticID and
// EventElementKeys separately (resolveSemanticID, resolveEventElementKeys).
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
		// The JSONB column holds a Reference; anything that does not decode
		// is kept as a bare identifier. Both become the canonical reference
		// key the sink map matches against.
		var ref any
		if err := json.Unmarshal([]byte(*r.MessageBroker), &ref); err == nil {
			d.MessageBroker = aasref.ReferenceKey(ref)
		} else {
			d.MessageBroker = aasref.ReferenceKey(*r.MessageBroker)
		}
	}
	if r.IDShortPath != nil {
		d.EventElementIDShortPath = *r.IDShortPath
	}
	if r.Direction != nil {
		if dir, ok := stringification.DirectionToString(aastypes.Direction(*r.Direction)); ok {
			d.Direction = scanner.DirectionLiteral(dir)
		}
	}
	if r.State != nil {
		if st, ok := stringification.StateOfEventToString(aastypes.StateOfEvent(*r.State)); ok {
			d.State = scanner.StateLiteral(st)
		}
	}
	if r.Observed != nil && *r.Observed != "" {
		var ref map[string]any
		if err := json.Unmarshal([]byte(*r.Observed), &ref); err == nil {
			target := aasref.ExtractObservedTarget(ref)
			d.ObservedKind = target.Kind
			d.ObservedTargetID = target.TargetID
			d.ObservedIDShortPath = target.Path
			canonical := aasref.CanonicalReference(ref)
			if canonical != nil {
				d.ObservedKeys = aasref.ReferenceKeys(canonical)
				d.ObservedSemanticID = aasref.CanonicalReference(canonical["referredSemanticId"])
			} else {
				d.ObservedKeys = aasref.ReferenceKeys(ref)
			}
		}
	}
	return d
}

// resolveSemanticID reads the semanticId of the given element as a canonical
// Reference map, through the stream's own reconstruction
// (submodel.ReadSemanticID), so scan and stream agree on it by construction:
// the Reference's JSON in submodel_element_semantic_id_reference_payload,
// the only place that holds a referredSemanticId, and otherwise the
// relational submodel_element_semantic_id_reference and its _key table. Nil
// if no semanticId is set. A read that fails, a key type or reference type
// the SDK does not define, or a payload that is no Reference object is an
// error, as it is for the stream.
func (s *postgresScanner) resolveSemanticID(ctx context.Context, smeID int64) (map[string]any, error) {
	ref, err := submodel.ReadSemanticID(ctx, s.pool, "submodel_element_semantic_id_reference", smeID)
	if err != nil || ref == nil {
		return nil, err
	}
	return aasref.CanonicalReference(ref), nil
}

// semanticIDOrListElement applies AASd-115: a direct child of a
// SubmodelElementList without a semanticId of its own has the list's
// semanticIdListElement (listJSONB, the JSONB column as read). An own
// semanticId wins; AASd-107 makes it equal to the list's anyway. BaSyx Go
// stores an absent semanticIdListElement as NULL, JSON null, {} or [];
// CanonicalReference yields nil for all of them, as the stream side's
// reconstruction drops them (postgres/submodel setJSONBIfSet).
func semanticIDOrListElement(own map[string]any, listJSONB *string) map[string]any {
	if own != nil || listJSONB == nil || *listJSONB == "" {
		return own
	}
	var ref any
	if err := json.Unmarshal([]byte(*listJSONB), &ref); err != nil {
		// Unreachable for a JSONB column: PostgreSQL only returns valid JSON.
		return nil
	}
	return aasref.CanonicalReference(ref)
}

// eventElementChainQuery returns the model_type of the element and of all its
// ancestors, top-level element first.
const eventElementChainQuery = `
	WITH RECURSIVE chain AS (
		SELECT id, parent_sme_id, model_type, 0 AS lvl
		FROM submodel_element WHERE id = $1
		UNION ALL
		SELECT p.id, p.parent_sme_id, p.model_type, c.lvl + 1
		FROM submodel_element p JOIN chain c ON p.id = c.parent_sme_id
	)
	SELECT model_type FROM chain ORDER BY lvl DESC
`

// resolveEventElementKeys reconstructs the BasicEventElement's typed key
// chain below the Submodel: one key per level, with the key values taken from
// the BEE's idshort_path (idShorts, and list positions as BaSyx Go wrote them
// into the brackets, per AASd-128) and the concrete key types from the
// model_type of each element on the parent_sme_id chain. Taking the values
// from the path rather than the position column keeps them identical to what
// the live stream derives from the reconstructed submodel.
//
// A chain that cannot be read is an error. A chain that was read but does not
// line up with the path (an element deleted after the main query, say) is
// nil without an error: the event's `source` then falls back to keys derived
// from the idShort path alone, and the stream replays the change.
func (s *postgresScanner) resolveEventElementKeys(ctx context.Context, smeID int64, idShortPath string) ([]aasref.Key, error) {
	if idShortPath == "" {
		return nil, nil
	}
	rows, err := s.pool.Query(ctx, eventElementChainQuery, smeID)
	if err != nil {
		return nil, fmt.Errorf("query: %w", err)
	}
	defer rows.Close()

	var types []string
	for rows.Next() {
		var modelType int
		if err := rows.Scan(&modelType); err != nil {
			return nil, fmt.Errorf("scan model_type: %w", err)
		}
		types = append(types, aasref.ModelTypeKeyType(aastypes.ModelType(modelType)))
	}
	// rows.Next also returns false on a read error; without this check a
	// failed read looked like a shorter chain.
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read: %w", err)
	}
	keys := keysFromPathAndTypes(idShortPath, types)
	if keys == nil {
		s.log.Warn("postgres/scanner: BasicEventElement ancestor chain does not match its idshort_path; source falls back to untyped ancestors",
			"sme_id", smeID, "idshort_path", idShortPath, "chain_length", len(types))
	}
	return keys, nil
}

// keysFromPathAndTypes zips an idShort path's levels (idShorts and list
// positions) with the concrete key types of the elements on that path,
// top-level first. Nil when the two do not line up.
func keysFromPathAndTypes(idShortPath string, types []string) []aasref.Key {
	keys := event.ElementPathKeys(idShortPath, aasref.GenericSubmodelElementKeyType)
	if len(keys) == 0 || len(keys) != len(types) {
		return nil
	}
	for i := range keys {
		keys[i].Type = types[i]
	}
	return keys
}
