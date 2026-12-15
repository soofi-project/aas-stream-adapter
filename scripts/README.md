# scripts

Build and development helper scripts for aas-stream-adapter.

## race.sh

Runs the test suite with the race detector inside a `golang` Docker image
(workaround for missing cgo/compiler on the Windows host). See
`scripts/race.sh` for usage examples.
