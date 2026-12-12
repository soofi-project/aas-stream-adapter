# What BaSyx Go's outbox events carry — addendum to campaign eval-2026-12-m17 (#314)

The paper states that BaSyx Go's outbox event names the changed entity but carries neither the written value nor the
changed element's path. The campaign measured this for a value PATCH. This addendum measures it for nine element, submodel and
shell operations (one element creation, five updates, three deletes). The creations of the seeded submodels and
shells are only counted (column Seed of the generated report), not searched. Not covered are, among others, element
PATCH without `$value`, nested element POST/PUT/DELETE, submodel PATCH, and submodel-reference, asset-information,
attachment and concept-description operations. It is not part of the tagged campaign.

- **Commit:** `fb7bc39` (branch `feature/314-go-outbox-event-content`), one commit on top of the campaign tag
  `eval-2026-12-m17` (`8b77ce4`). It changes files under `evaluation/` only.
- **System:** unmodified BaSyx Go 1.1.6 image on PostgreSQL, outbox enabled as in `withGoOutboxKafka`
  (`BASYX_EVENTING_*`: CloudEvents, Kafka sink, outbox on), history mode at its default.
- **Run:** 2026-12-12, 1 run, from a worktree at `fb7bc39`, on the campaign's host.
  Environment: `DOCKER_HOST=npipe:////./pipe/docker_engine`, `TESTCONTAINERS_RYUK_DISABLED=true`.
- **Command:** `GO_OUTBOX_CONTENT_REPORT_OUT=<file> go test ./matrix/ -tags=integration -run '^TestGoOutboxEventContent$' -v
  -timeout 0` (from `evaluation/`). PASS (70 s).

Each writing case writes a unique marker (as the element value, or for O8 as the new idShort), and the test searches every outbox record about the entity written after the seed (key,
CloudEvent attributes, data) for the marker and for the changed element's idShort path or its last segment.

| Case | Change | Events | Event types | Data keys | Marker | Path |
|---|---|---|---|---|---|---|
| O1 | value PATCH, top-level element | 1 | `submodel.updated` | `globalAssetIds`, `submodelId` | no | no |
| O2 | value PATCH, nested element | 1 | `submodel.updated` | `globalAssetIds`, `submodelId` | no | no |
| O3 | element POST | 1 | `submodel.updated` | `globalAssetIds`, `submodelId` | no | no |
| O4 | element PUT | 1 | `submodel.updated` | `globalAssetIds`, `submodelId` | no | no |
| O5 | element DELETE | 1 | `submodel.updated` | `globalAssetIds`, `submodelId` | n/a | no |
| O6 | submodel PUT | 1 | `submodel.updated` | `globalAssetIds`, `submodelId` | no | no |
| O7 | submodel DELETE | 1 | `submodel.deleted` | `globalAssetIds`, `submodelId` | n/a | n/a |
| O8 | shell PUT | 2 | `aas.updated`, `asset.updated` | `aasId`, `aasRefs`, `globalAssetId`, `submodels` | no | n/a |
| O9 | shell DELETE | 2 | `aas.deleted`, `asset.deleted` | `aasId`, `aasRefs`, `globalAssetId`, `submodels` | n/a | n/a |

Event types are abbreviated from `io.admin-shell.<entity>.<change>.v1`. For O8 and O9 the data keys are the union
over both events (the `aas.*` event carries `aasId`, `globalAssetId`, `submodels`). Deletes write no marker (n/a).
No record of any case carried the marker or the changed element's path. An element-level change (O1–O5) yields a
`submodel.updated` event with the same type and data keys as the submodel PUT (O6), so from the event alone a
consumer cannot tell the two apart.

The generated report with one raw event per case and the test log: `go-outbox-content-results/`.
