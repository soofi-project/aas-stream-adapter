# scripts

Build and development helper scripts for aas-stream-adapter.

## build-push-images.sh

Builds the container images from the `Dockerfile` for both architectures
(`linux/amd64`, `linux/arm64`) via `docker buildx` and pushes them to the
GitLab container registry of the `fai2/soofi` group.

```sh
./scripts/build-push-images.sh
```

**What it does:**

- Uses the single `Dockerfile` (no second one needed) and selects the binary
  per run via the `BINARY` build arg.
- Cross-compilation happens statically in the build stage via `GOOS`/`GOARCH`,
  so buildx produces both architectures directly.
- Builds and pushes three multi-arch images (one per binary):
  - `adapter` (passthrough/mirror)
  - `bridge` (BasicEventElement-driven routing)
  - `importer` (broker→AAS IN-mirror)
- Tags each image with `latest` and the short git commit SHA, e.g.:
  - `<internal>`
  - `<internal><sha>`

**Prerequisites:**

- Docker with buildx available.
- Logged in to the registry. The container registry is a separate host
  (`<internal-registry>`), not the GitLab web host. It is only reachable
  from inside the DFKI network / VPN:
  ```sh
  docker login <internal-registry>
  ```
  Use a GitLab token (Personal or Project Access Token) with the
  `read_registry` and `write_registry` scopes as the password.
- `git` on PATH (for the commit SHA).

**Multi-arch (arm64) note:**

The `default` Docker buildx builder only supports the host architecture
(amd64). Building the native runtime stage (alpine + `apk`) for arm64 requires
QEMU/binfmt. The script automatically creates a `docker-container` builder
(`soofi-multiarch`) and registers the QEMU interpreters via
`multiarch/qemu-user-static`. This runs a privileged container once — if your
Docker setup rejects that, set up QEMU/binfmt manually.

**Customizing:**

Registry, image name, platforms and the list of binaries are defined as
constants at the top of the script and can be changed there.

## race.sh

Runs the test suite with the race detector inside a `golang` Docker image
(workaround for missing cgo/compiler on the Windows host). See
`scripts/race.sh` for usage examples.

## check-publication-hygiene.sh

Fails when a file that ships to the public GitHub mirror carries a reference
only a reader of the private tracker could resolve: a ticket number, a link
into the development-only `docs/` trees (by path or by bare finding filename),
or a plan-step reference. IEC CDD identifiers are excluded. Run it before
opening an MR.

Exit codes: `0` clean, `1` violations found, `2` the check itself failed.
