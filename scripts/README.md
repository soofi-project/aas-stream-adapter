# scripts

Build and development helper scripts for aas-stream-adapter.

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
