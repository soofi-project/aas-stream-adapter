//go:build integration

package itest

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"strings"
	"time"
)

// BasyxGoAPI is a small client for the AAS Part 2 operations the replica's
// gate tests drive against BaSyx Go: create, PUT (including the rename that
// re-creates children), PATCH $value, and the deletes for elements,
// submodels, shells and concept descriptions. BaSyx Go serves the API at the
// root, without an /api/v3.0 prefix.
//
// Every method returns an error rather than failing the test, so callers can
// drive it from an Eventually loop.
type BasyxGoAPI struct {
	baseURL string
	client  *http.Client
}

// NewBasyxGoAPI returns a client for the environment at baseURL.
func NewBasyxGoAPI(baseURL string) *BasyxGoAPI {
	return &BasyxGoAPI{
		baseURL: strings.TrimRight(baseURL, "/"),
		client:  &http.Client{Timeout: 60 * time.Second},
	}
}

// EncodeID is the base64url identifier encoding the AAS API uses in paths.
func EncodeID(id string) string {
	return base64.URLEncoding.EncodeToString([]byte(id))
}

func (a *BasyxGoAPI) do(method, path string, body any, want ...int) ([]byte, error) {
	var r io.Reader
	if body != nil {
		var b []byte
		switch v := body.(type) {
		case []byte:
			b = v
		case json.RawMessage:
			b = v
		default:
			var err error
			if b, err = json.Marshal(body); err != nil {
				return nil, fmt.Errorf("itest: marshal %s %s: %w", method, path, err)
			}
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, a.baseURL+path, r)
	if err != nil {
		return nil, fmt.Errorf("itest: build %s %s: %w", method, path, err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := a.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("itest: %s %s: %w", method, path, err)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	for _, w := range want {
		if resp.StatusCode == w {
			return out, nil
		}
	}
	return out, fmt.Errorf("itest: %s %s: status %d: %s", method, path, resp.StatusCode, out)
}

func submodelPath(submodelID string) string { return "/submodels/" + EncodeID(submodelID) }

// The brackets of a list index are percent-encoded: RFC 3986 does not allow
// them in a path, and BaSyx Java's Tomcat refuses them raw.
func elementURL(submodelID, path string) string {
	return submodelPath(submodelID) + "/submodel-elements/" + strings.NewReplacer("[", "%5B", "]", "%5D").Replace(path)
}

var okStatuses = []int{http.StatusOK, http.StatusCreated, http.StatusNoContent}

// CreateShell POSTs a shell.
func (a *BasyxGoAPI) CreateShell(shell any) error {
	_, err := a.do(http.MethodPost, "/shells", shell, http.StatusCreated, http.StatusOK)
	return err
}

// PutShell replaces the shell with id.
func (a *BasyxGoAPI) PutShell(id string, shell any) error {
	_, err := a.do(http.MethodPut, "/shells/"+EncodeID(id), shell, okStatuses...)
	return err
}

// DeleteShell removes the shell with id.
func (a *BasyxGoAPI) DeleteShell(id string) error {
	_, err := a.do(http.MethodDelete, "/shells/"+EncodeID(id), nil, okStatuses...)
	return err
}

// GetShell returns the shell with id as raw JSON.
func (a *BasyxGoAPI) GetShell(id string) (json.RawMessage, error) {
	return a.do(http.MethodGet, "/shells/"+EncodeID(id), nil, http.StatusOK)
}

func shellPath(id string) string { return "/shells/" + EncodeID(id) }

// PutAssetInformation replaces the shell's assetInformation.
func (a *BasyxGoAPI) PutAssetInformation(shellID string, assetInformation any) error {
	_, err := a.do(http.MethodPut, shellPath(shellID)+"/asset-information", assetInformation, okStatuses...)
	return err
}

// PutThumbnail uploads content as the shell's thumbnail (multipart field
// "file", as the AAS API defines it).
func (a *BasyxGoAPI) PutThumbnail(shellID, fileName, contentType string, content []byte) error {
	var body bytes.Buffer
	w := multipart.NewWriter(&body)
	h := make(textproto.MIMEHeader)
	h.Set("Content-Disposition", fmt.Sprintf(`form-data; name="file"; filename=%q`, fileName))
	h.Set("Content-Type", contentType)
	part, err := w.CreatePart(h)
	if err != nil {
		return err
	}
	if _, err := part.Write(content); err != nil {
		return err
	}
	if err := w.WriteField("fileName", fileName); err != nil {
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	path := shellPath(shellID) + "/asset-information/thumbnail"
	req, err := http.NewRequest(http.MethodPut, a.baseURL+path, &body)
	if err != nil {
		return fmt.Errorf("itest: build PUT %s: %w", path, err)
	}
	req.Header.Set("Content-Type", w.FormDataContentType())
	resp, err := a.client.Do(req)
	if err != nil {
		return fmt.Errorf("itest: PUT %s: %w", path, err)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	for _, ok := range okStatuses {
		if resp.StatusCode == ok {
			return nil
		}
	}
	return fmt.Errorf("itest: PUT %s: status %d: %s", path, resp.StatusCode, out)
}

// DeleteThumbnail removes the shell's thumbnail.
func (a *BasyxGoAPI) DeleteThumbnail(shellID string) error {
	_, err := a.do(http.MethodDelete, shellPath(shellID)+"/asset-information/thumbnail", nil, okStatuses...)
	return err
}

// CreateSubmodelReference POSTs a submodel reference to the shell.
func (a *BasyxGoAPI) CreateSubmodelReference(shellID string, ref any) error {
	_, err := a.do(http.MethodPost, shellPath(shellID)+"/submodel-refs", ref, http.StatusCreated, http.StatusOK)
	return err
}

// DeleteSubmodelReference removes the shell's reference to submodelID.
func (a *BasyxGoAPI) DeleteSubmodelReference(shellID, submodelID string) error {
	_, err := a.do(http.MethodDelete, shellPath(shellID)+"/submodel-refs/"+EncodeID(submodelID), nil, okStatuses...)
	return err
}

// CreateSubmodel POSTs a submodel.
func (a *BasyxGoAPI) CreateSubmodel(sm any) error {
	_, err := a.do(http.MethodPost, "/submodels", sm, http.StatusCreated, http.StatusOK)
	return err
}

// PutSubmodel replaces the submodel with id.
func (a *BasyxGoAPI) PutSubmodel(id string, sm any) error {
	_, err := a.do(http.MethodPut, submodelPath(id), sm, okStatuses...)
	return err
}

// DeleteSubmodel removes the submodel with id, cascading to its elements.
func (a *BasyxGoAPI) DeleteSubmodel(id string) error {
	_, err := a.do(http.MethodDelete, submodelPath(id), nil, okStatuses...)
	return err
}

// GetSubmodel returns the submodel with id as raw JSON.
func (a *BasyxGoAPI) GetSubmodel(id string) (json.RawMessage, error) {
	return a.do(http.MethodGet, submodelPath(id), nil, http.StatusOK)
}

// CreateConceptDescription POSTs a concept description.
func (a *BasyxGoAPI) CreateConceptDescription(cd any) error {
	_, err := a.do(http.MethodPost, "/concept-descriptions", cd, http.StatusCreated, http.StatusOK)
	return err
}

// PutConceptDescription replaces the concept description with id.
func (a *BasyxGoAPI) PutConceptDescription(id string, cd any) error {
	_, err := a.do(http.MethodPut, "/concept-descriptions/"+EncodeID(id), cd, okStatuses...)
	return err
}

// DeleteConceptDescription removes the concept description with id.
func (a *BasyxGoAPI) DeleteConceptDescription(id string) error {
	_, err := a.do(http.MethodDelete, "/concept-descriptions/"+EncodeID(id), nil, okStatuses...)
	return err
}

// CreateElement POSTs element under parentPath (dotted idShort path), or as a
// top-level element when parentPath is empty.
func (a *BasyxGoAPI) CreateElement(submodelID, parentPath string, element any) error {
	p := submodelPath(submodelID) + "/submodel-elements"
	if parentPath != "" {
		p += "/" + parentPath
	}
	_, err := a.do(http.MethodPost, p, element, http.StatusCreated, http.StatusOK)
	return err
}

// PutElement replaces the element at path. For a collection whose idShort or
// children change, BaSyx Go keeps the collection row and deletes and
// re-inserts every child under a new surrogate id — the rename case.
func (a *BasyxGoAPI) PutElement(submodelID, path string, element any) error {
	_, err := a.do(http.MethodPut, elementURL(submodelID, path), element, okStatuses...)
	return err
}

// PatchValue sets the value-only representation of the element at path
// (PATCH …/$value). For a Property this writes exactly one row.
func (a *BasyxGoAPI) PatchValue(submodelID, path string, value any) error {
	_, err := a.do(http.MethodPatch, elementURL(submodelID, path)+"/$value", value, okStatuses...)
	return err
}

// DeleteElement removes the element at path.
func (a *BasyxGoAPI) DeleteElement(submodelID, path string) error {
	_, err := a.do(http.MethodDelete, elementURL(submodelID, path), nil, okStatuses...)
	return err
}

// GetElement returns the element at path as raw JSON.
func (a *BasyxGoAPI) GetElement(submodelID, path string) (json.RawMessage, error) {
	return a.do(http.MethodGet, elementURL(submodelID, path), nil, http.StatusOK)
}

// withBlobValue asks for Blob values: the AAS API's default extent is
// withoutBlobValue, and BaSyx Go then drops every Blob value from the
// response, while an event carries it.
const withBlobValue = "?extent=withBlobValue"

// GetSubmodelWithBlobValues is GetSubmodel including Blob values.
func (a *BasyxGoAPI) GetSubmodelWithBlobValues(id string) (json.RawMessage, error) {
	return a.do(http.MethodGet, submodelPath(id)+withBlobValue, nil, http.StatusOK)
}

// GetElementWithBlobValues is GetElement including Blob values.
func (a *BasyxGoAPI) GetElementWithBlobValues(submodelID, path string) (json.RawMessage, error) {
	return a.do(http.MethodGet, elementURL(submodelID, path)+withBlobValue, nil, http.StatusOK)
}
