//go:build integration

package itest

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
)

// BasyxImage is the pinned BaSyx Java aas-environment image. aas-environment
// bundles the AAS, Submodel and ConceptDescription repositories in one container
// serving the standardized AAS Part 2 REST API on port 8081.
//
// An immutable milestone tag is pinned (rather than the moving 2.0.0-SNAPSHOT)
// so the contract test is reproducible. Bump deliberately when validating a newer
// BaSyx release.
const BasyxImage = "eclipsebasyx/aas-environment:2.0.0-milestone-11"

const basyxPort = "8081/tcp"

// BasyxDatabase is the MongoDB database BaSyx writes its repositories into. The
// adapter under test must watch this same database.
const BasyxDatabase = "aas-itest"

// BaSyx default MongoDB collection names (verified against basyx-java-server-sdk:
// *RepositoryConfiguration.DEFAULT_COLLECTION_NAME). The adapter must watch these
// exact collections to observe BaSyx's writes.
const (
	BasyxAASCollection                = "aas-repo"
	BasyxSubmodelCollection           = "submodel-repo"
	BasyxConceptDescriptionCollection = "cd-repo"
)

// StartBasyxEnvironment boots the BaSyx aas-environment container on nw, backed
// by the MongoDB reachable at InternalMongoURI (database BasyxDatabase), and
// returns its host-mapped base URL (http://host:port). It waits until the REST
// API answers GET /shells with 200, then is terminated via t.Cleanup.
//
// The startup timeout is generous (Spring Boot + Mongo connect is slow to warm).
func StartBasyxEnvironment(ctx context.Context, t *testing.T, nw *testcontainers.DockerNetwork) (baseURL string) {
	t.Helper()

	container, err := testcontainers.Run(ctx, BasyxImage,
		testcontainers.WithExposedPorts(basyxPort),
		network.WithNetwork([]string{"basyx"}, nw),
		testcontainers.WithEnv(map[string]string{
			"BASYX_BACKEND":                 "MongoDB",
			"SPRING_DATA_MONGODB_URI":       InternalMongoURI,
			"SPRING_DATA_MONGODB_DATABASE":  BasyxDatabase,
		}),
		testcontainers.WithWaitStrategy(
			wait.ForHTTP("/shells").
				WithPort(basyxPort).
				WithStatusCodeMatcher(func(status int) bool { return status == http.StatusOK }).
				WithStartupTimeout(120*time.Second),
		),
	)
	if err != nil {
		t.Fatalf("itest: start basyx: %v", err)
	}
	t.Cleanup(func() {
		if err := container.Terminate(context.Background()); err != nil {
			t.Logf("itest: terminate basyx: %v", err)
		}
	})

	host, err := container.Host(ctx)
	if err != nil {
		t.Fatalf("itest: basyx host: %v", err)
	}
	port, err := container.MappedPort(ctx, basyxPort)
	if err != nil {
		t.Fatalf("itest: basyx mapped port: %v", err)
	}
	return fmt.Sprintf("http://%s:%s", host, port.Port())
}

// CreateViaBasyx creates (or updates) an entity through BaSyx's REST API. It
// POSTs bodyJSON to baseURL+path (e.g. "/shells"); if BaSyx reports the entity
// already exists (409 Conflict), it falls back to PUT baseURL+path+"/"+base64url(id),
// the AAS API's identifier-addressed update. This makes the call idempotent so it
// can be retried inside an Eventually loop to beat the change-stream readiness
// race without re-creating duplicates.
//
// It returns an error (rather than failing the test) so callers can drive it from
// an Eventually loop.
func CreateViaBasyx(baseURL, path, id string, bodyJSON []byte) error {
	status, body, err := doJSON(http.MethodPost, baseURL+path, bodyJSON)
	if err != nil {
		return err
	}
	switch {
	case status == http.StatusCreated || status == http.StatusOK:
		return nil
	case status == http.StatusConflict:
		encID := base64.URLEncoding.EncodeToString([]byte(id))
		putStatus, putBody, putErr := doJSON(http.MethodPut, baseURL+path+"/"+encID, bodyJSON)
		if putErr != nil {
			return putErr
		}
		if putStatus != http.StatusOK && putStatus != http.StatusNoContent && putStatus != http.StatusCreated {
			return fmt.Errorf("basyx PUT %s/%s: status %d: %s", path, encID, putStatus, putBody)
		}
		return nil
	default:
		return fmt.Errorf("basyx POST %s: status %d: %s", path, status, body)
	}
}

// doJSON performs a JSON request and returns the status code and response body.
func doJSON(method, url string, body []byte) (int, string, error) {
	req, err := http.NewRequest(method, url, bytes.NewReader(body))
	if err != nil {
		return 0, "", err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(respBody), nil
}
