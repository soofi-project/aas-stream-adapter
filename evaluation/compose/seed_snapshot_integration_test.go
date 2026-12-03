//go:build integration

// Package compose holds no Go code of its own; this test drives
// seed-snapshot.sh against a throwaway PostgreSQL, because a restore that
// silently mixes two schema versions is exactly the failure a shell count
// cannot see.
package compose

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const (
	ssUser = "postgres"
	ssDB   = "aas-env"
)

// fixtureSchema is a miniature of BaSyx Go's schema: the version marker and
// the five tables whose counts the sidecar records, chained by foreign keys.
func fixtureSchema(version string) string {
	return fmt.Sprintf(`
CREATE TABLE basyxsystem (identifier bigserial PRIMARY KEY,
  schema_version varchar NOT NULL, state varchar NOT NULL DEFAULT 'clean');
INSERT INTO basyxsystem (schema_version, state) VALUES ('%s', 'clean');
CREATE TABLE aas (id bigint PRIMARY KEY);
CREATE TABLE submodel (id bigint PRIMARY KEY, aas_id bigint REFERENCES aas(id));
CREATE TABLE submodel_element (id bigint PRIMARY KEY,
  submodel_id bigint NOT NULL REFERENCES submodel(id));
CREATE TABLE property_element (id bigint PRIMARY KEY REFERENCES submodel_element(id), value text);
CREATE TABLE concept_description (id bigint PRIMARY KEY);
`, version)
}

const fixtureData = `
INSERT INTO aas SELECT g FROM generate_series(1, 3) g;
INSERT INTO submodel SELECT g, (g + 1) / 2 FROM generate_series(1, 6) g;
INSERT INTO submodel_element SELECT g, (g + 1) / 2 FROM generate_series(1, 12) g;
INSERT INTO property_element SELECT g, 'v' || g FROM generate_series(1, 12) g;
`

type snapshotEnv struct {
	container string
	envFile   string
	dir       string
	bash      string
}

// bashPath finds a POSIX bash. On Windows, PATH may resolve "bash" to WSL's
// launcher, which sees neither Docker Desktop's CLI context nor these paths.
func bashPath(t *testing.T) string {
	t.Helper()
	if p := os.Getenv("SEED_SNAPSHOT_BASH"); p != "" {
		return p
	}
	if runtime.GOOS == "windows" {
		// Git for Windows ships bash two directories above its exec path
		// (<root>/mingw64/libexec/git-core), wherever it is installed.
		var candidates []string
		if out, err := exec.Command("git", "--exec-path").Output(); err == nil {
			root := filepath.Join(strings.TrimSpace(string(out)), "..", "..", "..")
			candidates = append(candidates, filepath.Join(root, "bin", "bash.exe"), filepath.Join(root, "usr", "bin", "bash.exe"))
		}
		candidates = append(candidates, `C:\Program Files\Git\bin\bash.exe`)
		for _, p := range candidates {
			if _, err := os.Stat(p); err == nil {
				return p
			}
		}
		t.Skip("no Git bash found; set SEED_SNAPSHOT_BASH")
	}
	p, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("bash not found")
	}
	return p
}

func startSnapshotPostgres(t *testing.T) *snapshotEnv {
	t.Helper()
	ctx := context.Background()
	c, err := testcontainers.Run(ctx, "postgres:16",
		testcontainers.WithEnv(map[string]string{
			"POSTGRES_USER":     ssUser,
			"POSTGRES_PASSWORD": "snapshot-test",
			"POSTGRES_DB":       ssDB,
		}),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).WithStartupTimeout(120*time.Second),
		),
	)
	if err != nil {
		t.Fatalf("start postgres: %v", err)
	}
	t.Cleanup(func() {
		if err := c.Terminate(context.Background()); err != nil {
			t.Logf("terminate postgres: %v", err)
		}
	})
	name, err := c.Name(ctx)
	if err != nil {
		t.Fatalf("container name: %v", err)
	}
	dir := t.TempDir()
	envFile := filepath.Join(dir, "test.env")
	if err := os.WriteFile(envFile,
		[]byte("POSTGRES_USER="+ssUser+"   # inline comment as in deploy/compose/.env\nPOSTGRES_DB="+ssDB+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	snaps := filepath.Join(dir, "snapshots")
	if err := os.MkdirAll(snaps, 0o755); err != nil {
		t.Fatal(err)
	}
	return &snapshotEnv{
		container: strings.TrimPrefix(name, "/"),
		envFile:   filepath.ToSlash(envFile),
		dir:       filepath.ToSlash(snaps),
		bash:      bashPath(t),
	}
}

// psql runs SQL in the test database and returns its unaligned output.
func (e *snapshotEnv) psql(t *testing.T, sql string) string {
	t.Helper()
	cmd := exec.Command("docker", "exec", "-i", e.container,
		"psql", "-U", ssUser, "-d", ssDB, "-v", "ON_ERROR_STOP=1", "-tAq")
	cmd.Stdin = strings.NewReader(sql)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("psql: %v\n%s\nSQL:\n%s", err, out, sql)
	}
	return strings.TrimSpace(strings.ReplaceAll(string(out), "\r", ""))
}

// boot leaves the database as BaSyx Go's configuration service would: the
// schema of the given version, its marker, no data.
func (e *snapshotEnv) boot(t *testing.T, version string, extra string) {
	t.Helper()
	e.psql(t, "DROP SCHEMA public CASCADE; CREATE SCHEMA public;"+fixtureSchema(version)+extra)
}

// run invokes seed-snapshot.sh and returns its combined output.
func (e *snapshotEnv) run(t *testing.T, args ...string) (string, error) {
	t.Helper()
	cmd := exec.Command(e.bash, append([]string{"seed-snapshot.sh"}, args...)...)
	cmd.Env = append(os.Environ(),
		"POSTGRES_CONTAINER="+e.container,
		"ENV_FILE="+e.envFile,
		"SNAPSHOT_DIR="+e.dir,
		"MSYS_NO_PATHCONV=1",
	)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func (e *snapshotEnv) mustRun(t *testing.T, args ...string) string {
	t.Helper()
	out, err := e.run(t, args...)
	if err != nil {
		t.Fatalf("seed-snapshot.sh %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return out
}

func (e *snapshotEnv) mustFail(t *testing.T, want string, args ...string) string {
	t.Helper()
	out, err := e.run(t, args...)
	if err == nil {
		t.Fatalf("seed-snapshot.sh %s succeeded, want failure containing %q\n%s", strings.Join(args, " "), want, out)
	}
	if !strings.Contains(out, want) {
		t.Fatalf("seed-snapshot.sh %s failed without %q:\n%s", strings.Join(args, " "), want, out)
	}
	return out
}

func TestSeedSnapshotPostgresFailsClosed(t *testing.T) {
	if os.Getenv("DOCKER_HOST") == "" && runtime.GOOS == "windows" {
		t.Log("hint: set DOCKER_HOST=npipe:////./pipe/docker_engine on Windows")
	}
	e := startSnapshotPostgres(t)

	// The current snapshot: schema v1.2.4 with data, dumped with its sidecar.
	e.boot(t, "v1.2.4", fixtureData)
	out := e.mustRun(t, "snapshot", "postgres", "fixture")
	if !strings.Contains(out, "fixture.postgres.meta") {
		t.Fatalf("snapshot wrote no sidecar:\n%s", out)
	}
	meta, err := os.ReadFile(filepath.Join(e.dir, "fixture.postgres.meta"))
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range []string{"schema_version=v1.2.4", "schema_state=clean",
		"count.aas=3", "count.submodel=6", "count.submodel_element=12",
		"count.property_element=12", "count.concept_description=0", "fk_count=3"} {
		if !strings.Contains(string(meta), line+"\n") {
			t.Errorf("sidecar lacks %q:\n%s", line, meta)
		}
	}

	// An old snapshot from before the sidecar existed: v1.1.4, no .meta.
	e.boot(t, "v1.1.4", fixtureData)
	e.mustRun(t, "snapshot", "postgres", "old")
	if err := os.Remove(filepath.Join(e.dir, "old.postgres.meta")); err != nil {
		t.Fatal(err)
	}

	t.Run("same marker restores and verifies", func(t *testing.T) {
		e.boot(t, "v1.2.4", "")
		out := e.mustRun(t, "restore", "postgres", "fixture")
		for _, want := range []string{"schema marker matches: v1.2.4,clean",
			"3 foreign keys present and validated, row counts and fingerprint as recorded",
			"restore verified: 3 shells"} {
			if !strings.Contains(out, want) {
				t.Errorf("restore output lacks %q:\n%s", want, out)
			}
		}
		if got := e.psql(t, "SELECT count(*) FROM property_element"); got != "12" {
			t.Errorf("property_element = %s rows, want 12", got)
		}
	})

	t.Run("different marker aborts before the restore", func(t *testing.T) {
		e.boot(t, "v1.2.5", "")
		e.mustFail(t, "schema mismatch: the dump is at 'v1.2.4,clean', database 'aas-env' is at 'v1.2.5,clean'",
			"restore", "postgres", "fixture")
		if got := e.psql(t, "SELECT count(*) FROM aas"); got != "0" {
			t.Errorf("aas = %s rows after an aborted restore, want 0 (untouched)", got)
		}
	})

	t.Run("old dump without sidecar aborts with a migration hint", func(t *testing.T) {
		e.boot(t, "v1.2.4", "")
		out := e.mustFail(t, "schema mismatch: the dump is at 'v1.1.4,clean'", "restore", "postgres", "old")
		if !strings.Contains(out, "Migrate the dump first") {
			t.Errorf("no migration hint:\n%s", out)
		}
		if got := e.psql(t, "SELECT count(*) FROM aas"); got != "0" {
			t.Errorf("aas = %s rows after an aborted restore, want 0 (untouched)", got)
		}
	})

	t.Run("pg_restore error aborts", func(t *testing.T) {
		// A view on aas blocks --clean from dropping the table, so the
		// table's re-creation and its data fail.
		e.boot(t, "v1.2.4", "CREATE VIEW blocker AS SELECT * FROM aas;")
		e.mustFail(t, "pg_restore failed", "restore", "postgres", "fixture")
	})

	t.Run("missing foreign key aborts", func(t *testing.T) {
		e.boot(t, "v1.2.4", "")
		e.mustRun(t, "restore", "postgres", "fixture")
		e.psql(t, "ALTER TABLE submodel DROP CONSTRAINT submodel_aas_id_fkey;")
		e.mustFail(t, "1 foreign key(s) of the dump missing", "verify", "postgres", "fixture")
	})

	t.Run("missing foreign key aborts without a sidecar", func(t *testing.T) {
		// The check against the dump's own TOC must stand without the
		// sidecar's fingerprint: that is the only check an old dump gets.
		e.boot(t, "v1.2.4", "")
		e.mustRun(t, "restore", "postgres", "fixture")
		e.psql(t, "ALTER TABLE submodel DROP CONSTRAINT submodel_aas_id_fkey;")
		src := filepath.Join(e.dir, "fixture.postgres.dump")
		data, err := os.ReadFile(src)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(e.dir, "nometa.postgres.dump"), data, 0o644); err != nil {
			t.Fatal(err)
		}
		out := e.mustFail(t, "1 foreign key(s) of the dump missing", "verify", "postgres", "nometa")
		if !strings.Contains(out, "submodel submodel_aas_id_fkey") {
			t.Errorf("missing key not named:\n%s", out)
		}
	})

	t.Run("unvalidated foreign key aborts", func(t *testing.T) {
		e.boot(t, "v1.2.4", "")
		e.mustRun(t, "restore", "postgres", "fixture")
		e.psql(t, `ALTER TABLE submodel DROP CONSTRAINT submodel_aas_id_fkey;
ALTER TABLE submodel ADD CONSTRAINT submodel_aas_id_fkey FOREIGN KEY (aas_id) REFERENCES aas(id) NOT VALID;`)
		e.mustFail(t, "foreign key(s) not validated", "verify", "postgres", "fixture")
	})

	t.Run("too few rows abort", func(t *testing.T) {
		e.boot(t, "v1.2.4", "")
		e.mustRun(t, "restore", "postgres", "fixture")
		e.psql(t, "DELETE FROM property_element WHERE id = 12;")
		e.mustFail(t, "property_element has 11 rows, the sidecar records 12", "verify", "postgres", "fixture")
	})

	t.Run("extra column changes the fingerprint", func(t *testing.T) {
		// The mixed schema had all its foreign keys' counterparts in some
		// form, but newer columns (auth_uuid) — the fingerprint sees those.
		e.boot(t, "v1.2.4", "")
		e.mustRun(t, "restore", "postgres", "fixture")
		e.psql(t, "ALTER TABLE aas ADD COLUMN auth_uuid uuid;")
		e.mustFail(t, "schema fingerprint", "verify", "postgres", "fixture")
	})

	t.Run("stale sidecar is refused", func(t *testing.T) {
		metaPath := filepath.Join(e.dir, "fixture.postgres.meta")
		orig, err := os.ReadFile(metaPath)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.WriteFile(metaPath, orig, 0o644) })
		lines := strings.Split(string(orig), "\n")
		for i, l := range lines {
			if strings.HasPrefix(l, "dump_sha256=") {
				lines[i] = "dump_sha256=" + strings.Repeat("0", 64)
			}
		}
		if err := os.WriteFile(metaPath, []byte(strings.Join(lines, "\n")), 0o644); err != nil {
			t.Fatal(err)
		}
		e.boot(t, "v1.2.4", "")
		e.mustFail(t, "records a different dump", "restore", "postgres", "fixture")
	})

	t.Run("restore without a sidecar succeeds on the dump's own checks", func(t *testing.T) {
		copyDump(t, e, "fixture", "bare")
		e.boot(t, "v1.2.4", "")
		out := e.mustRun(t, "restore", "postgres", "bare")
		for _, want := range []string{"schema marker matches: v1.2.4,clean",
			"no sidecar", "3 foreign keys present and validated", "restore verified: 3 shells"} {
			if !strings.Contains(out, want) {
				t.Errorf("restore output lacks %q:\n%s", want, out)
			}
		}
	})

	t.Run("meta writes the sidecar a later restore checks", func(t *testing.T) {
		copyDump(t, e, "fixture", "remeta")
		e.boot(t, "v1.2.4", "")
		e.mustRun(t, "restore", "postgres", "remeta")
		e.mustRun(t, "meta", "postgres", "remeta")
		got, err := os.ReadFile(filepath.Join(e.dir, "remeta.postgres.meta"))
		if err != nil {
			t.Fatal(err)
		}
		want, err := os.ReadFile(filepath.Join(e.dir, "fixture.postgres.meta"))
		if err != nil {
			t.Fatal(err)
		}
		// Same dump, same database content: everything but the time stamp agrees.
		strip := func(b []byte) string {
			var keep []string
			for _, l := range strings.Split(string(b), "\n") {
				if !strings.HasPrefix(l, "created=") {
					keep = append(keep, l)
				}
			}
			return strings.Join(keep, "\n")
		}
		if strip(got) != strip(want) {
			t.Errorf("meta sidecar differs from the snapshot's:\n%s\n---\n%s", got, want)
		}
		e.boot(t, "v1.2.4", "")
		out := e.mustRun(t, "restore", "postgres", "remeta")
		if !strings.Contains(out, "row counts and fingerprint as recorded") {
			t.Errorf("restore did not check the new sidecar:\n%s", out)
		}
	})

	t.Run("meta refuses a database that lacks a foreign key of the dump", func(t *testing.T) {
		copyDump(t, e, "fixture", "badmeta")
		e.boot(t, "v1.2.4", "")
		e.mustRun(t, "restore", "postgres", "badmeta")
		e.psql(t, "ALTER TABLE submodel DROP CONSTRAINT submodel_aas_id_fkey;")
		e.mustFail(t, "1 foreign key(s) of the dump missing", "meta", "postgres", "badmeta")
		if _, err := os.Stat(filepath.Join(e.dir, "badmeta.postgres.meta")); err == nil {
			t.Error("meta wrote a sidecar for a database that does not hold the dump")
		}
	})

	t.Run("verify refuses a dump without a readable marker", func(t *testing.T) {
		if err := os.WriteFile(filepath.Join(e.dir, "junk.postgres.dump"), []byte("not a dump"), 0o644); err != nil {
			t.Fatal(err)
		}
		e.boot(t, "v1.2.4", "")
		_, err := e.run(t, "verify", "postgres", "junk")
		if err == nil {
			t.Fatal("verify passed on a file that is not a dump")
		}
	})

	t.Run("a database without foreign keys is neither recorded nor checked against", func(t *testing.T) {
		e.boot(t, "v1.2.4", fixtureData+`ALTER TABLE property_element DROP CONSTRAINT property_element_id_fkey;
ALTER TABLE submodel_element DROP CONSTRAINT submodel_element_submodel_id_fkey;
ALTER TABLE submodel DROP CONSTRAINT submodel_aas_id_fkey;`)
		e.mustFail(t, "foreign keys — not a BaSyx Go schema", "snapshot", "postgres", "nofk")
		for _, f := range []string{"nofk.postgres.dump", "nofk.postgres.dump.partial", "nofk.postgres.meta", "nofk.postgres.meta.partial"} {
			if _, err := os.Stat(filepath.Join(e.dir, f)); err == nil {
				t.Errorf("%s left behind by a refused snapshot", f)
			}
		}
		// A dump taken by hand, without a sidecar: verify must not compare
		// against the empty list its table of contents yields.
		cmd := exec.Command("docker", "exec", "-i", e.container, "pg_dump", "-U", ssUser, "-d", ssDB,
			"--format=custom", "--no-owner", "--no-acl")
		dump, err := cmd.Output()
		if err != nil {
			t.Fatalf("pg_dump: %v", err)
		}
		if err := os.WriteFile(filepath.Join(e.dir, "nofk.postgres.dump"), dump, 0o644); err != nil {
			t.Fatal(err)
		}
		e.mustFail(t, "lists no foreign keys", "verify", "postgres", "nofk")
	})

	t.Run("a sidecar with a blank marker half is refused", func(t *testing.T) {
		// The same dump as the sidecar's, or the sha check fires first.
		copyDump(t, e, "fixture", "blank")
		orig, err := os.ReadFile(filepath.Join(e.dir, "fixture.postgres.meta"))
		if err != nil {
			t.Fatal(err)
		}
		blank := strings.Replace(string(orig), "schema_state=clean", "schema_state=", 1)
		if err := os.WriteFile(filepath.Join(e.dir, "blank.postgres.meta"), []byte(blank), 0o644); err != nil {
			t.Fatal(err)
		}
		e.boot(t, "v1.2.4", "")
		e.mustFail(t, "cannot read the schema marker", "verify", "postgres", "blank")
	})

	t.Run("a failing pg_dump leaves no partial file", func(t *testing.T) {
		// pg_dump fails after the redirect has created the .partial file;
		// the script then stops under set -e, not through die, and its EXIT
		// trap must still remove the file.
		bad := *e
		bad.envFile = filepath.ToSlash(filepath.Join(t.TempDir(), "nodb.env"))
		if err := os.WriteFile(bad.envFile, []byte("POSTGRES_USER="+ssUser+"\nPOSTGRES_DB=no_such_db\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		out, err := bad.run(t, "snapshot", "postgres", "nodb")
		if err == nil {
			t.Fatal("snapshot of a database that does not exist succeeded")
		}
		// It must be pg_dump that failed, after the redirect: a failure
		// before it would leave no .partial and prove nothing.
		if !strings.Contains(out, `database "no_such_db" does not exist`) {
			t.Fatalf("snapshot failed before pg_dump ran:\n%s", out)
		}
		for _, f := range []string{"nodb.postgres.dump", "nodb.postgres.dump.partial", "nodb.postgres.meta.partial"} {
			if _, err := os.Stat(filepath.Join(e.dir, f)); err == nil {
				t.Errorf("%s left behind after pg_dump failed", f)
			}
		}
	})

	t.Run("snapshot refuses a dirty marker", func(t *testing.T) {
		e.boot(t, "v1.2.4", fixtureData+"UPDATE basyxsystem SET state = 'dirty';")
		e.mustFail(t, "not clean", "snapshot", "postgres", "dirty")
		for _, f := range []string{"dirty.postgres.dump", "dirty.postgres.dump.partial", "dirty.postgres.meta"} {
			if _, err := os.Stat(filepath.Join(e.dir, f)); err == nil {
				t.Errorf("%s left behind by a refused snapshot", f)
			}
		}
	})
}

// copyDump copies the dump of snapshot from to snapshot to, without its
// sidecar.
func copyDump(t *testing.T, e *snapshotEnv, from, to string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(e.dir, from+".postgres.dump"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(e.dir, to+".postgres.dump"), data, 0o644); err != nil {
		t.Fatal(err)
	}
}
