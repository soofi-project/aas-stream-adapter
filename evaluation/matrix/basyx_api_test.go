// evaluation/matrix/basyx_api_test.go
package matrix

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

func TestCreateShell_PostSucceeds(t *testing.T) {
	var gotMethod, gotPath string
	var gotBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		json.NewDecoder(r.Body).Decode(&gotBody)
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()

	api := NewBasyxAPI(srv.URL)
	shell := map[string]any{"modelType": "AssetAdministrationShell", "id": "shell-1"}
	if err := api.CreateShell(shell); err != nil {
		t.Fatalf("CreateShell: %v", err)
	}
	if gotMethod != http.MethodPost {
		t.Errorf("method = %q, want POST", gotMethod)
	}
	if gotPath != "/shells" {
		t.Errorf("path = %q, want /shells", gotPath)
	}
	if gotBody["id"] != "shell-1" {
		t.Errorf("body id = %v, want shell-1", gotBody["id"])
	}
}

func TestCreateShell_ConflictFallsBackToPut(t *testing.T) {
	const id = "shell-conflict"
	encID := base64.URLEncoding.EncodeToString([]byte(id))
	var calls []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls = append(calls, r.Method+" "+r.URL.Path)
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/shells":
			w.WriteHeader(http.StatusConflict)
		case r.Method == http.MethodPut && r.URL.Path == "/shells/"+encID:
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	api := NewBasyxAPI(srv.URL)
	shell := map[string]any{"modelType": "AssetAdministrationShell", "id": id}
	if err := api.CreateShell(shell); err != nil {
		t.Fatalf("CreateShell: %v", err)
	}
	want := []string{"POST /shells", "PUT /shells/" + encID}
	if len(calls) != len(want) || calls[0] != want[0] || calls[1] != want[1] {
		t.Fatalf("calls = %v, want %v", calls, want)
	}
}

func TestCreateSubmodel_ConflictFallsBackToPut(t *testing.T) {
	const id = "sm-conflict"
	encID := base64.URLEncoding.EncodeToString([]byte(id))
	var calls []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls = append(calls, r.Method+" "+r.URL.Path)
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/submodels":
			w.WriteHeader(http.StatusConflict)
		case r.Method == http.MethodPut && r.URL.Path == "/submodels/"+encID:
			w.WriteHeader(http.StatusOK)
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	api := NewBasyxAPI(srv.URL)
	sm := map[string]any{"modelType": "Submodel", "id": id}
	if err := api.CreateSubmodel(sm); err != nil {
		t.Fatalf("CreateSubmodel: %v", err)
	}
	want := []string{"POST /submodels", "PUT /submodels/" + encID}
	if len(calls) != len(want) || calls[0] != want[0] || calls[1] != want[1] {
		t.Fatalf("calls = %v, want %v", calls, want)
	}
}

func TestCreateConceptDescription_PostSucceeds(t *testing.T) {
	var gotMethod, gotPath string
	var gotBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		json.NewDecoder(r.Body).Decode(&gotBody)
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()

	api := NewBasyxAPI(srv.URL)
	cd := map[string]any{"modelType": "ConceptDescription", "id": "cd-1"}
	if err := api.CreateConceptDescription(cd); err != nil {
		t.Fatalf("CreateConceptDescription: %v", err)
	}
	if gotMethod != http.MethodPost {
		t.Errorf("method = %q, want POST", gotMethod)
	}
	if gotPath != "/concept-descriptions" {
		t.Errorf("path = %q, want /concept-descriptions", gotPath)
	}
	if gotBody["id"] != "cd-1" {
		t.Errorf("body id = %v, want cd-1", gotBody["id"])
	}
}

func TestGetElement_NestedDottedPath(t *testing.T) {
	const smID = "sm-1"
	encID := base64.URLEncoding.EncodeToString([]byte(smID))
	wantPath := "/submodels/" + encID + "/submodel-elements/Container.Prop1"
	var gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"idShort":"Prop1","value":"1"}`))
	}))
	defer srv.Close()

	api := NewBasyxAPI(srv.URL)
	element, err := api.GetElement(smID, "Container", "Prop1")
	if err != nil {
		t.Fatalf("GetElement: %v", err)
	}
	if gotPath != wantPath {
		t.Errorf("path = %q, want %q", gotPath, wantPath)
	}
	if element["idShort"] != "Prop1" {
		t.Errorf("idShort = %v, want Prop1", element["idShort"])
	}
}

func TestPatchElementValue_RawScalarBody(t *testing.T) {
	const smID = "sm-2"
	encID := base64.URLEncoding.EncodeToString([]byte(smID))
	wantPath := "/submodels/" + encID + "/submodel-elements/BatteryLevel/$value"
	var gotMethod, gotPath string
	var gotBody []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	api := NewBasyxAPI(srv.URL)
	if err := api.PatchElementValue(smID, "77", "BatteryLevel"); err != nil {
		t.Fatalf("PatchElementValue: %v", err)
	}
	if gotMethod != http.MethodPatch {
		t.Errorf("method = %q, want PATCH", gotMethod)
	}
	if gotPath != wantPath {
		t.Errorf("path = %q, want %q", gotPath, wantPath)
	}
	if string(gotBody) != `"77"` {
		t.Errorf("body = %s, want %q", gotBody, `"77"`)
	}
}

func TestCreateElement_NestedParentPath(t *testing.T) {
	const smID = "sm-3"
	encID := base64.URLEncoding.EncodeToString([]byte(smID))
	wantPath := "/submodels/" + encID + "/submodel-elements/Container"
	var gotMethod, gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()

	api := NewBasyxAPI(srv.URL)
	element := map[string]any{"modelType": "Property", "idShort": "Prop2"}
	if err := api.CreateElement(smID, element, "Container"); err != nil {
		t.Fatalf("CreateElement: %v", err)
	}
	if gotMethod != http.MethodPost {
		t.Errorf("method = %q, want POST", gotMethod)
	}
	if gotPath != wantPath {
		t.Errorf("path = %q, want %q", gotPath, wantPath)
	}
}

func TestCreateElement_TopLevelNoParentPath(t *testing.T) {
	const smID = "sm-4"
	encID := base64.URLEncoding.EncodeToString([]byte(smID))
	wantPath := "/submodels/" + encID + "/submodel-elements"
	var gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()

	api := NewBasyxAPI(srv.URL)
	element := map[string]any{"modelType": "Property", "idShort": "Prop3"}
	if err := api.CreateElement(smID, element); err != nil {
		t.Fatalf("CreateElement: %v", err)
	}
	if gotPath != wantPath {
		t.Errorf("path = %q, want %q", gotPath, wantPath)
	}
}

func TestPutElement_DottedPath(t *testing.T) {
	const smID = "sm-5"
	encID := base64.URLEncoding.EncodeToString([]byte(smID))
	wantPath := "/submodels/" + encID + "/submodel-elements/Container"
	var gotMethod, gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	api := NewBasyxAPI(srv.URL)
	element := map[string]any{"modelType": "SubmodelElementCollection", "idShort": "Container"}
	if err := api.PutElement(smID, element, "Container"); err != nil {
		t.Fatalf("PutElement: %v", err)
	}
	if gotMethod != http.MethodPut {
		t.Errorf("method = %q, want PUT", gotMethod)
	}
	if gotPath != wantPath {
		t.Errorf("path = %q, want %q", gotPath, wantPath)
	}
}

func TestDeleteElement_DottedPath(t *testing.T) {
	const smID = "sm-6"
	encID := base64.URLEncoding.EncodeToString([]byte(smID))
	wantPath := "/submodels/" + encID + "/submodel-elements/Container.Prop1"
	var gotMethod, gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	api := NewBasyxAPI(srv.URL)
	if err := api.DeleteElement(smID, "Container", "Prop1"); err != nil {
		t.Fatalf("DeleteElement: %v", err)
	}
	if gotMethod != http.MethodDelete {
		t.Errorf("method = %q, want DELETE", gotMethod)
	}
	if gotPath != wantPath {
		t.Errorf("path = %q, want %q", gotPath, wantPath)
	}
}

func TestListSubmodels_FirstPageNoCursor(t *testing.T) {
	var gotQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/submodels" {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
		gotQuery = r.URL.RawQuery
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"paging_metadata":{"cursor":"next-cursor"},"result":[{"id":"sm-1"},{"id":"sm-2"}]}`))
	}))
	defer srv.Close()

	api := NewBasyxAPI(srv.URL)
	page, cursor, err := api.ListSubmodels(2, "")
	if err != nil {
		t.Fatalf("ListSubmodels: %v", err)
	}
	if gotQuery != "limit=2" {
		t.Errorf("query = %q, want %q", gotQuery, "limit=2")
	}
	if len(page) != 2 || page[0]["id"] != "sm-1" || page[1]["id"] != "sm-2" {
		t.Errorf("page = %v, want sm-1, sm-2", page)
	}
	if cursor != "next-cursor" {
		t.Errorf("cursor = %q, want %q", cursor, "next-cursor")
	}
}

func TestListSubmodels_CursorPassedThrough(t *testing.T) {
	var gotCursor string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotCursor = r.URL.Query().Get("cursor")
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"paging_metadata":{},"result":[]}`))
	}))
	defer srv.Close()

	api := NewBasyxAPI(srv.URL)
	page, cursor, err := api.ListSubmodels(10, "abc=/+123")
	if err != nil {
		t.Fatalf("ListSubmodels: %v", err)
	}
	if gotCursor != "abc=/+123" {
		t.Errorf("cursor param = %q, want %q", gotCursor, "abc=/+123")
	}
	if len(page) != 0 {
		t.Errorf("page = %v, want empty", page)
	}
	if cursor != "" {
		t.Errorf("next cursor = %q, want empty (last page)", cursor)
	}
}

func TestListSubmodels_ErrorStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	api := NewBasyxAPI(srv.URL)
	if _, _, err := api.ListSubmodels(10, ""); err == nil {
		t.Fatal("ListSubmodels: want error on 500, got nil")
	}
}

func TestListShells_FirstPage(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/shells" {
			t.Errorf("path = %q, want /shells", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"paging_metadata":{"cursor":""},"result":[{"id":"shell-1"}]}`))
	}))
	defer srv.Close()

	api := NewBasyxAPI(srv.URL)
	page, cursor, err := api.ListShells(100, "")
	if err != nil {
		t.Fatalf("ListShells: %v", err)
	}
	if len(page) != 1 || page[0]["id"] != "shell-1" {
		t.Errorf("page = %v, want shell-1", page)
	}
	if cursor != "" {
		t.Errorf("cursor = %q, want empty", cursor)
	}
}

func TestCreateShell_UnexpectedStatusIsError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	api := NewBasyxAPI(srv.URL)
	if err := api.CreateShell(map[string]any{"id": "x"}); err == nil {
		t.Fatal("CreateShell: want error on 500, got nil")
	}
}

// TestNewBasyxAPI_PoolsConnectionsUnderConcurrency pins the defect that broke
// the 40k seeding run twice: with http.DefaultTransport's MaxIdleConnsPerHost
// of 2, concurrent workers close every surplus connection right after use
// instead of pooling it. On Windows the resulting TIME_WAIT churn exhausts the
// ephemeral port range ("Only one usage of each socket address ...") long
// before the load itself is a problem — and the write-path sweep drives up to
// 50 concurrent sessions against this client.
func TestNewBasyxAPI_PoolsConnectionsUnderConcurrency(t *testing.T) {
	var mu sync.Mutex
	conns := map[net.Conn]bool{}

	// The handler MUST write a response body. A connection is only returned
	// to the pool if the body was fully read before Close — closing an unread
	// body forces Go to drop the connection. An empty-body handler therefore
	// cannot catch that defect, and a first version of this test missed it
	// for exactly that reason while the real run kept exhausting ports.
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		fmt.Fprintf(w, `{"id":%q,"modelType":"Submodel","submodelElements":[]}`, r.URL.Path)
	}))
	srv.Config.ConnState = func(c net.Conn, s http.ConnState) {
		if s == http.StateNew {
			mu.Lock()
			conns[c] = true
			mu.Unlock()
		}
	}
	srv.Start()
	defer srv.Close()

	const workers, perWorker = 12, 40
	api := NewBasyxAPI(srv.URL)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range perWorker {
				if err := api.CreateSubmodel(map[string]any{"id": fmt.Sprintf("urn:x:%d", i)}); err != nil {
					t.Errorf("CreateSubmodel: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()

	mu.Lock()
	opened := len(conns)
	mu.Unlock()

	// With pooling, connection count tracks concurrency, not request count.
	// The default transport opens hundreds here.
	if opened > workers*2 {
		t.Errorf("opened %d connections for %d requests at concurrency %d — connections are not being pooled",
			opened, workers*perWorker, workers)
	}
}
