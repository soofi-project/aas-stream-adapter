## Measured

One stack, both event mechanisms live at once on separate topics, so each row is the *same* mutation seen by both observers rather than two separate runs.

| Case | Mutation | BaSyx native | CDC adapter | Diverges | Matches prediction |
|---|---|---|---|---|---|
| G1 NoOpWrite | PATCH an element's $value with the value it already has, over the REST API (S7). | 1 event(s) | no event | yes | yes |
| G2 OrdinaryWrite | PATCH an element's $value with a genuinely new value, over the REST API. | 1 event(s) | 1 event(s) | no | yes |

### Granularity

Where both observers fire, the comparison is not a boolean — the keys show what each one addresses.

| Case | Observer | Events | Keys |
|---|---|---:|---|
| G1 | basyx-go-outbox | 1 | `submodel_history:https://example.com/sm/semantics-pg-G1-1796971660066507900` |
| G1 | cdc-adapter | 0 | — |
| G2 | basyx-go-outbox | 1 | `submodel_history:https://example.com/sm/semantics-pg-G2-1796971666958753300` |
| G2 | cdc-adapter | 1 | `https://example.com/sm/semantics-pg-G2-1796971666958753300/Prop1` |

### Raw evidence

**G1 NoOpWrite** — Predicted from the v1.1.6 code: the element PATCH hands its mutation to the outbox without comparing old and new snapshots. The WAL carries the unconditional UPDATE, but the adapter compares it with its replica and derives no event.

- `basyx-go-outbox`: key `submodel_history:https://example.com/sm/semantics-pg-G1-1796971660066507900`, payload `{"datacontenttype":"application/json","specversion":"1.0","id":"01a263db-909a-7006-9958-91d0ab5dcfbb","time":"2026-12-11T06:47:43.514476Z","subject":"https://example.com/sm/semantics-pg-G1-1796971660066507900","type":"io.admin-shell.submodel.updated.v1","source":"http://localhost:8082/submodels","dataschema":"http://localhost:8082//.well-known/event-feed/schemas/metamodel-submodelChangeEvent.v1.sc…`
- `cdc-adapter`: no event observed

**G2 OrdinaryWrite** — Both observers see this one: there is an API call and a stored change. It is the control that proves both observers were live.

- `basyx-go-outbox`: key `submodel_history:https://example.com/sm/semantics-pg-G2-1796971666958753300`, payload `{"datacontenttype":"application/json","specversion":"1.0","id":"01a263db-ab6c-7009-ae46-61fa93594609","time":"2026-12-11T06:47:50.38097Z","subject":"https://example.com/sm/semantics-pg-G2-1796971666958753300","type":"io.admin-shell.submodel.updated.v1","source":"http://localhost:8082/submodels","dataschema":"http://localhost:8082//.well-known/event-feed/schemas/metamodel-submodelChangeEvent.v1.sch…`
- `cdc-adapter`: key `https://example.com/sm/semantics-pg-G2-1796971666958753300/Prop1`, payload `{"changeType":"https://fai2.cos.dfki.de/aas/ChangeType/Updated","observableReference":{"keys":[{"type":"Submodel","value":"https://example.com/sm/semantics-pg-G2-1796971666958753300"},{"type":"Property","value":"Prop1"}],"type":"ModelReference"},"topic":"matrix-semantics-pg-cdc","commitId":"1F2AD78","timestamp":"2026-12-11T06:47:50.381421Z","payload":{"idShort":"Prop1","modelType":"Property","valu…`

