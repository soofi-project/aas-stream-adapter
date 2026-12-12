## Measured

One stack, both event mechanisms live at once on separate topics, so each row is the *same* mutation seen by both observers rather than two separate runs.

| Case | Mutation | BaSyx native | CDC adapter | Diverges | Matches prediction |
|---|---|---|---|---|---|
| D1 NoOpWrite | PATCH an element with the value it already has, over the REST API. | 1 event(s) | no event | yes | yes |
| D2 OutOfBandWrite | Update the submodel document directly in MongoDB, bypassing the REST API. | no event | 1 event(s) | yes | yes |
| D3 OrdinaryWrite | PATCH an element with a genuinely new value, over the REST API. | 1 event(s) | 1 event(s) | no | yes |

### Granularity

Where both observers fire, the comparison is not a boolean — the keys show what each one addresses.

| Case | Observer | Events | Keys |
|---|---|---:|---|
| D1 | basyx-native | 1 | `https://example.com/sm/semantics-D1-1797034540667075200` |
| D1 | cdc-adapter | 0 | — |
| D2 | basyx-native | 0 | — |
| D2 | cdc-adapter | 1 | `https://example.com/sm/semantics-D2-1797034547573000700/Prop1` |
| D3 | basyx-native | 1 | `https://example.com/sm/semantics-D3-1797034554435566500` |
| D3 | cdc-adapter | 1 | `https://example.com/sm/semantics-D3-1797034554435566500/Prop1` |

### Raw evidence

**D1 NoOpWrite** — The decorator sees a repository operation and publishes; it cannot ask the database whether anything changed. MongoDB writes no oplog entry for a byte-identical document, so no change event reaches the adapter at all.

- `basyx-native`: key `https://example.com/sm/semantics-D1-1797034540667075200`, payload `{"id":"https://example.com/sm/semantics-D1-1797034540667075200","smElement":{"modelType":"Property","idShort":"Prop1","value":"initial","valueType":"xs:string"},"smElementPath":"Prop1","type":"SME_UPDATED"}`
- `cdc-adapter`: no event observed

**D2 OutOfBandWrite** — No repository operation happens, so an application-layer decorator is blind to this by construction. The oplog records the write like any other, so the adapter emits.

- `basyx-native`: no event observed
- `cdc-adapter`: key `https://example.com/sm/semantics-D2-1797034547573000700/Prop1`, payload `{"changeType":"https://fai2.cos.dfki.de/aas/ChangeType/Updated","observableReference":{"keys":[{"type":"Submodel","value":"https://example.com/sm/semantics-D2-1797034547573000700"},{"type":"Property","value":"Prop1"}],"type":"ModelReference"},"topic":"matrix-semantics-cdc","commitId":"1797034550_1","timestamp":"2026-12-12T00:15:50.998Z","payload":{"idShort":"Prop1","modelType":"Property","value":"…`

**D3 OrdinaryWrite** — Both observers see this one: there is an API call and there is a persisted state change. It is the control that proves both observers were live during the run, and the place where granularity can be compared.

- `basyx-native`: key `https://example.com/sm/semantics-D3-1797034554435566500`, payload `{"id":"https://example.com/sm/semantics-D3-1797034554435566500","smElement":{"modelType":"Property","idShort":"Prop1","value":"changed","valueType":"xs:string"},"smElementPath":"Prop1","type":"SME_UPDATED"}`
- `cdc-adapter`: key `https://example.com/sm/semantics-D3-1797034554435566500/Prop1`, payload `{"changeType":"https://fai2.cos.dfki.de/aas/ChangeType/Updated","observableReference":{"keys":[{"type":"Submodel","value":"https://example.com/sm/semantics-D3-1797034554435566500"},{"type":"Property","value":"Prop1"}],"type":"ModelReference"},"topic":"matrix-semantics-cdc","commitId":"1797034557_1","timestamp":"2026-12-12T00:15:57.876Z","payload":{"idShort":"Prop1","modelType":"Property","value":"…`

