//go:build integration

package itest

import (
	"bytes"
	"context"
	"path"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
)

// basyxGoPreconfigDir is where Preload places the files it imports.
const basyxGoPreconfigDir = "/application/files/aasx"

// Preload runs a second aasenvironment-go against the stack's primary with
// GENERAL_AAS_PRECONFIG_PATHS pointing at files (name -> content), waits
// until its startup import has finished, and stops it again. That is the
// import BaSyx Go runs at every start over a mounted folder; calling Preload
// twice with the same files is a restart over files it has already loaded.
func (st BasyxGoStack) Preload(ctx context.Context, t *testing.T, files map[string][]byte) {
	t.Helper()
	env := basyxGoPGEnv(basyxGoPrimaryAlias)
	for k, v := range map[string]string{
		"SERVER_PORT":                         "8082",
		"JWS_PRIVATEKEYPATH":                  basyxGoKeyPath,
		"ABAC_ENABLED":                        "false",
		"GENERAL_AASREGISTRYINTEGRATION":      "false",
		"GENERAL_SUBMODELREGISTRYINTEGRATION": "false",
		"GENERAL_DISCOVERYINTEGRATION":        "false",
		"GENERAL_AAS_PRECONFIG_PATHS":         basyxGoPreconfigDir,
	} {
		env[k] = v
	}
	cfs := []testcontainers.ContainerFile{keyFile(st.keyPEM)}
	for name, content := range files {
		cfs = append(cfs, testcontainers.ContainerFile{
			Reader:            bytes.NewReader(content),
			ContainerFilePath: path.Join(basyxGoPreconfigDir, name),
			FileMode:          0o644,
		})
	}
	c, err := testcontainers.Run(ctx,
		"eclipsebasyx/aasenvironment-go:"+st.Version,
		network.WithNetwork(nil, st.nw),
		testcontainers.WithCmd("/app/aasenvironmentservice"),
		testcontainers.WithEnv(env),
		testcontainers.WithFiles(cfs...),
		testcontainers.WithWaitStrategy(
			wait.ForLog("AAS preconfiguration completed").WithStartupTimeout(120*time.Second),
		),
	)
	if err != nil {
		t.Fatalf("itest: preload: %v", err)
	}
	if err := c.Terminate(context.Background()); err != nil {
		t.Logf("itest: terminate preloading aasenvironment-go: %v", err)
	}
}
