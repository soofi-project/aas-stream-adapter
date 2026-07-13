# Evaluation compose overlays

Docker-compose overlays used to run the evaluation suite, layered on top
of the adapter's `../../deploy/compose/` stack (e.g. adding baseline
services or extra sink observers). Populated as the matrix harness (#107)
and baseline services (#69, #70) are implemented.
