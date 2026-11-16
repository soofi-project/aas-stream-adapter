package matrix

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// BasyxAPI is a thin client over the AAS Part 2 REST API surface needed to
// seed and mutate matrix scenario fixtures. Both BaSyx runtimes (Java on
// MongoDB, Go on PostgreSQL) serve this API at the root — no /api/v3.0
// prefix, no branching between them here.
type BasyxAPI struct {
	baseURL string
	client  *http.Client
}

// maxIdleConnsPerHost sizes the connection pool for the most concurrent user
// of this client: the write-path sweep, which drives up to 50 concurrent
// sessions (WRITEPATH_CONCURRENCY). Headroom above that costs nothing — idle
// connections are closed on timeout — while being short costs a fresh TCP
// handshake per request.
const maxIdleConnsPerHost = 128

// requestTimeout bounds a single request. It is far above anything legitimate
// on this API (the slowest observed write-path op is well under 100 ms), so it
// never fires during a sweep; its job is to turn a wedged server into an error
// instead of a hang. That is not hypothetical here — GET /submodels against a
// 240k-submodel repository never returns at all (see the finding on submodel
// listing), and without a timeout a seeding worker would block forever.
const requestTimeout = 2 * time.Minute

// NewBasyxAPI returns a BasyxAPI targeting baseURL (e.g. "http://localhost:8081").
//
// The client gets an explicitly sized connection pool. http.DefaultTransport
// allows only 2 idle connections per host, so under concurrency every surplus
// connection is closed immediately after use rather than reused. That churn
// exhausted the Windows ephemeral port range mid-run ("Only one usage of each
// socket address is normally permitted") during the 40k write-path seeding, and
// it would hit the sweep itself at the higher concurrency levels.
func NewBasyxAPI(baseURL string) *BasyxAPI {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = maxIdleConnsPerHost
	transport.MaxIdleConns = maxIdleConnsPerHost
	return &BasyxAPI{
		baseURL: strings.TrimRight(baseURL, "/"),
		client:  &http.Client{Transport: transport, Timeout: requestTimeout},
	}
}

func encodeID(id string) string {
	return base64.URLEncoding.EncodeToString([]byte(id))
}

// elementPath joins idShort segments into the dotted path the AAS API uses
// to address nested submodel elements (e.g. "Container.Prop1").
func elementPath(segments ...string) string {
	return strings.Join(segments, ".")
}

func (a *BasyxAPI) doJSON(method, path string, body any) (*http.Response, error) {
	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("matrix: marshal body for %s %s: %w", method, path, err)
		}
		reader = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, a.baseURL+path, reader)
	if err != nil {
		return nil, fmt.Errorf("matrix: build request %s %s: %w", method, path, err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := a.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("matrix: %s %s: %w", method, path, err)
	}
	return resp, nil
}

// maxDrainBytes caps the drain. Reading the remainder is what lets the
// connection be reused, but an arbitrarily large body is not worth reading
// just to save a handshake — beyond this the connection is dropped instead,
// mirroring net/http's own bounded-drain convention.
const maxDrainBytes = 1 << 16

// drainAndClose consumes the rest of the response body before closing it.
// Closing an unread body makes net/http drop the connection instead of
// returning it to the idle pool, so without this every request costs a fresh
// TCP connection no matter how the pool is sized — which exhausted the
// Windows ephemeral port range during the 40k write-path seeding.
func drainAndClose(body io.ReadCloser) {
	_, _ = io.Copy(io.Discard, io.LimitReader(body, maxDrainBytes))
	_ = body.Close()
}

func checkStatus(resp *http.Response, want ...int) error {
	defer drainAndClose(resp.Body)
	for _, w := range want {
		if resp.StatusCode == w {
			return nil
		}
	}
	body, _ := io.ReadAll(resp.Body)
	return fmt.Errorf("matrix: %s %s: status %d: %s", resp.Request.Method, resp.Request.URL.Path, resp.StatusCode, body)
}

// idOf extracts the "id" field BaSyx expects on shells and submodels.
func idOf(entity any) (string, bool) {
	m, ok := entity.(map[string]any)
	if !ok {
		return "", false
	}
	id, ok := m["id"].(string)
	return id, ok
}

// createOrUpsert POSTs to collectionPath; on 409 Conflict it falls back to
// PUT at collectionPath/{base64url(id)}, mirroring internal/itest/basyx.go's
// CreateViaBasyx idempotent-upsert fallback.
func (a *BasyxAPI) createOrUpsert(collectionPath string, entity any) error {
	resp, err := a.doJSON(http.MethodPost, collectionPath, entity)
	if err != nil {
		return err
	}
	if resp.StatusCode == http.StatusConflict {
		drainAndClose(resp.Body)
		id, ok := idOf(entity)
		if !ok {
			return fmt.Errorf("matrix: %s: 409 conflict but entity has no string \"id\" field to upsert by", collectionPath)
		}
		putResp, err := a.doJSON(http.MethodPut, collectionPath+"/"+encodeID(id), entity)
		if err != nil {
			return err
		}
		return checkStatus(putResp, http.StatusOK, http.StatusNoContent, http.StatusCreated)
	}
	return checkStatus(resp, http.StatusCreated, http.StatusOK)
}

// CreateShell creates shell via POST /shells, upserting via PUT on 409.
func (a *BasyxAPI) CreateShell(shell any) error {
	return a.createOrUpsert("/shells", shell)
}

// CreateSubmodel creates submodel via POST /submodels, upserting via PUT on 409.
func (a *BasyxAPI) CreateSubmodel(submodel any) error {
	return a.createOrUpsert("/submodels", submodel)
}

// CreateConceptDescription creates cd via POST /concept-descriptions,
// upserting via PUT on 409.
func (a *BasyxAPI) CreateConceptDescription(cd any) error {
	return a.createOrUpsert("/concept-descriptions", cd)
}

// DeleteSubmodel removes the whole submodel, cascading to its elements.
//
// A missing submodel is success, not an error: the only caller deletes to make
// sure the thing is gone, and demanding that it existed first would turn a
// clean start into a failure.
func (a *BasyxAPI) DeleteSubmodel(submodelID string) error {
	p := "/submodels/" + encodeID(submodelID)
	resp, err := a.doJSON(http.MethodDelete, p, nil)
	if err != nil {
		return err
	}
	return checkStatus(resp, http.StatusOK, http.StatusNoContent, http.StatusNotFound)
}

// DeleteShell removes the shell. A missing shell is success.
func (a *BasyxAPI) DeleteShell(shellID string) error {
	return a.deleteEntity("/shells/" + encodeID(shellID))
}

// DeleteConceptDescription removes the concept description. A missing one is
// success.
func (a *BasyxAPI) DeleteConceptDescription(cdID string) error {
	return a.deleteEntity("/concept-descriptions/" + encodeID(cdID))
}

func (a *BasyxAPI) deleteEntity(path string) error {
	resp, err := a.doJSON(http.MethodDelete, path, nil)
	if err != nil {
		return err
	}
	return checkStatus(resp, http.StatusOK, http.StatusNoContent, http.StatusNotFound)
}

// GetElement fetches the submodel element at the dotted path under
// submodelID.
func (a *BasyxAPI) GetElement(submodelID string, path ...string) (map[string]any, error) {
	p := "/submodels/" + encodeID(submodelID) + "/submodel-elements/" + elementPath(path...)
	resp, err := a.doJSON(http.MethodGet, p, nil)
	if err != nil {
		return nil, err
	}
	if err := checkStatusKeepBody(resp, http.StatusOK); err != nil {
		return nil, err
	}
	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		drainAndClose(resp.Body)
		return nil, fmt.Errorf("matrix: decode GET %s response: %w", p, err)
	}
	drainAndClose(resp.Body)
	return out, nil
}

// checkStatusKeepBody is like checkStatus but does not close resp.Body on
// success, so the caller can still decode it.
func checkStatusKeepBody(resp *http.Response, want ...int) error {
	for _, w := range want {
		if resp.StatusCode == w {
			return nil
		}
	}
	body, _ := io.ReadAll(resp.Body)
	drainAndClose(resp.Body)
	return fmt.Errorf("matrix: %s %s: status %d: %s", resp.Request.Method, resp.Request.URL.Path, resp.StatusCode, body)
}

// listPage fetches one page of the identifiable collection at collectionPath
// (e.g. "/submodels") using cursor-based paging per AAS Part 2. cursor is the
// value from the previous page's paging_metadata (empty for the first page);
// the returned cursor is empty on the last page.
func (a *BasyxAPI) listPage(collectionPath string, limit int, cursor string) ([]map[string]any, string, error) {
	p := collectionPath + "?limit=" + strconv.Itoa(limit)
	if cursor != "" {
		p += "&cursor=" + url.QueryEscape(cursor)
	}
	resp, err := a.doJSON(http.MethodGet, p, nil)
	if err != nil {
		return nil, "", err
	}
	if err := checkStatusKeepBody(resp, http.StatusOK); err != nil {
		return nil, "", err
	}
	var out struct {
		PagingMetadata struct {
			Cursor string `json:"cursor"`
		} `json:"paging_metadata"`
		Result []map[string]any `json:"result"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		drainAndClose(resp.Body)
		return nil, "", fmt.Errorf("matrix: decode GET %s response: %w", p, err)
	}
	drainAndClose(resp.Body)
	return out.Result, out.PagingMetadata.Cursor, nil
}

// ListSubmodels fetches one page of GET /submodels. See listPage for the
// cursor contract.
func (a *BasyxAPI) ListSubmodels(limit int, cursor string) ([]map[string]any, string, error) {
	return a.listPage("/submodels", limit, cursor)
}

// ListShells fetches one page of GET /shells. See listPage for the cursor
// contract.
func (a *BasyxAPI) ListShells(limit int, cursor string) ([]map[string]any, string, error) {
	return a.listPage("/shells", limit, cursor)
}

// PatchElementValue sets the value-only representation of the element at
// the dotted path under submodelID via PATCH .../$value, per the mechanism
// proven in cmd/adapter/basyx_sme_update_integration_test.go.
func (a *BasyxAPI) PatchElementValue(submodelID string, value any, path ...string) error {
	p := "/submodels/" + encodeID(submodelID) + "/submodel-elements/" + elementPath(path...) + "/$value"
	resp, err := a.doJSON(http.MethodPatch, p, value)
	if err != nil {
		return err
	}
	return checkStatus(resp, http.StatusOK, http.StatusNoContent)
}

// CreateElement POSTs element as a new child. If parentPath is non-empty,
// it is created nested under that dotted path; otherwise it is created as a
// top-level submodel element.
func (a *BasyxAPI) CreateElement(submodelID string, element any, parentPath ...string) error {
	p := "/submodels/" + encodeID(submodelID) + "/submodel-elements"
	if len(parentPath) > 0 {
		p += "/" + elementPath(parentPath...)
	}
	resp, err := a.doJSON(http.MethodPost, p, element)
	if err != nil {
		return err
	}
	return checkStatus(resp, http.StatusCreated, http.StatusOK)
}

// PutElement replaces the element at the dotted path under submodelID.
func (a *BasyxAPI) PutElement(submodelID string, element any, path ...string) error {
	p := "/submodels/" + encodeID(submodelID) + "/submodel-elements/" + elementPath(path...)
	resp, err := a.doJSON(http.MethodPut, p, element)
	if err != nil {
		return err
	}
	return checkStatus(resp, http.StatusOK, http.StatusNoContent)
}

// DeleteElement removes the element at the dotted path under submodelID.
func (a *BasyxAPI) DeleteElement(submodelID string, path ...string) error {
	p := "/submodels/" + encodeID(submodelID) + "/submodel-elements/" + elementPath(path...)
	resp, err := a.doJSON(http.MethodDelete, p, nil)
	if err != nil {
		return err
	}
	return checkStatus(resp, http.StatusOK, http.StatusNoContent)
}
