# scripts

Build and development helper scripts for aas-stream-adapter.

## race.sh

Runs the test suite with the race detector inside a `golang` Docker image
(workaround for missing cgo/compiler on the Windows host). See
`scripts/race.sh` for usage examples.

## check-publication-hygiene.sh

Fails when a file that ships in the public copy carries something its readers
cannot resolve or should not see: a ticket number, a pointer into the
development-only paths (by path or by file name), a plan-step reference, a
mention of AI tooling, an internal host name, a machine-local path, or a
mention of an accompanying publication before it is published. IEC CDD identifiers
and the IDTA "Discussion Paper" are allowed. Run it before opening an MR.

Exit codes: `0` clean, `1` violations found, `2` the check itself failed.
