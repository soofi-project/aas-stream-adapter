# Event format

Events follow the `EventPayload` of the IDTA AAS specification Part 1, with two
extension fields (`changeType`, `commitId`). One database change becomes one or
more events; one event is one broker message.

## Example

A Software Nameplate submodel `urn:ex:sm:swn` holds a collection
`SoftwareNameplateInstance` with a property `InstalledVersion`, and a
BasicEventElement `OnUpdate` that observes the collection and declares the
`messageTopic` `swn`. A client changes the version. Both sources report a
change at the element that changed, so in the default `change` perspective the
bridge delivers an update of the property, reached through the collection the
BasicEventElement observes:

```json
{
  "source": {
    "type": "ModelReference",
    "keys": [
      { "type": "Submodel", "value": "urn:ex:sm:swn" },
      { "type": "BasicEventElement", "value": "OnUpdate" }
    ]
  },
  "sourceSemanticId": {
    "type": "ExternalReference",
    "keys": [{ "type": "GlobalReference", "value": "urn:sem:SoftwareUpdateEvent" }]
  },
  "changeType": "https://www.AAS.io/Event/update",
  "observableReference": {
    "type": "ModelReference",
    "keys": [
      { "type": "Submodel", "value": "urn:ex:sm:swn" },
      { "type": "SubmodelElementCollection", "value": "SoftwareNameplateInstance" },
      { "type": "Property", "value": "InstalledVersion" }
    ]
  },
  "observableSemanticId": {
    "type": "ExternalReference",
    "keys": [{ "type": "GlobalReference", "value": "urn:sem:InstalledVersion" }]
  },
  "topic": "swn",
  "commitId": "1786386845_3",
  "timestamp": "2026-08-10T18:34:15.533Z",
  "payload": {
    "idShort": "InstalledVersion",
    "modelType": "Property",
    "valueType": "xs:string",
    "value": "0.9.2.0",
    ...
  }
}
```

In the `observable` perspective the same change is delivered as an update of
the observed collection: `observableReference` ends with the key
`{ "type": "SubmodelElementCollection", "value": "SoftwareNameplateInstance" }`
and the payload is the collection as the commit left it. See
[bridge.md](bridge.md#event-perspectives).

The passthrough adapter publishes the same change without a BasicEventElement,
so its events carry neither `source` nor `sourceSemanticId`.

## Fields

- **`source`** — a `ModelReference` to the BasicEventElement whose registration
  the event fulfils (bridge only).
- **`sourceSemanticId`** — the BasicEventElement's own semanticId, copied
  verbatim; omitted when it has none (bridge only).
- **`changeType`** (adapter extension) — what happened, as one of the IRIs the
  IDTA Discussion Paper "Understanding AAS Events" uses for the kinds of
  change: `https://www.AAS.io/Event/create`, `…/update`, `…/delete`.
  Configurable through `AAS_EVENT_SEMID_CREATED`, `AAS_EVENT_SEMID_UPDATED`
  and `AAS_EVENT_SEMID_DELETED`. Part 1 gives the BasicEventElement no
  attribute that selects a kind of change, so a BasicEventElement reports all
  changes of its observed element and consumers filter on this field. The one
  exception follows the Discussion Paper: a BasicEventElement whose semanticId
  is a change-type IRI (one of the three above, or a configured replacement)
  reports only that kind of change.
- **`observableReference`** — the element the event is about: in the adapter
  and in the `change` perspective the changed element (see
  [Granularity](#granularity)), in the `observable` perspective the registered
  observable. References carry one key per level
  of the AAS hierarchy, each with its concrete key type; below a
  `SubmodelElementList` key, the next key's value is the item's position.
- **`observableSemanticId`** — the semanticId of the element
  `observableReference` names, as a Reference.
- **`topic`** — the topic the event is delivered to: the BasicEventElement's
  `messageTopic`, else the sink's configured topic. Empty for the HTTP sink.
- **`subjectId`** — not set. The database logs do not record who initiated a
  change.
- **`commitId`** (adapter extension) — identifies the database commit (MongoDB
  cluster time, PostgreSQL commit LSN). All events of one commit share it, and a
  replay of the same commit yields the same value, so consumers can group and
  deduplicate by it.
- **`timestamp`** — commit time in UTC, RFC 3339 with `Z` suffix.
- **`payload`** — the changed element after the change; deletes carry none.

## Granularity

Both sources report a change inside a submodel at the element that changed,
the MongoDB source by diffing the submodel document before and after the
change, the PostgreSQL source by mapping each changed row of a commit to the
element it belongs to:

- An update of a property nested in collections is one update of that
  property; the collections around it get none.
- A created or deleted collection or entity is one event for it; its children
  get none.
- An update of a collection or entity is reported only when its own
  attributes changed (description, semanticId, qualifiers, …), with the
  container as payload.
- Every other element is atomic, a `SubmodelElementList` in particular: a
  change of an item is an update of the whole list, because items have no
  idShort of their own and positions shift.
- A renamed element, or one whose type changed under the same idShort, is a
  delete at the old path followed by a create at the new one.
- A change of the submodel's own attributes is an update of the submodel.

The events of one commit come deletes first, then creates, then updates, each
in path order.

## Payload encoding

`PAYLOAD_ENCODING` selects how the `payload` field is written. The envelope is
JSON in every case.

| Value | `payload` on the wire |
|---|---|
| `json` (default) | the element as a native JSON object |
| `json+string` | the element's JSON text as a JSON string (matches Part 1's OpenAPI `payload: type: string`) |
| `json+base64` | the element's JSON bytes as a bare base64 string (Part 1's metamodel types `payload` as `BlobType`, base64 in JSON) |
| `json+blob` | a `Blob`-shaped object, `contentType` `application/json` and base64 `value`, following the Discussion Paper's Blob mapping |

`json` is the smallest and the only one a consumer can read without a second
decoding step. The other three exist for consumers that follow one of the
specification readings literally.

## Delivery guarantees

- **Order.** Events are published in the database's commit order, per source.
  The bridge additionally orders the events of one commit hierarchically (see
  [bridge.md](bridge.md#emission-order)). Order holds per topic; no broker keeps
  it across topics. On Kafka, messages are keyed by element and spread over the
  topic's partitions, so on a topic with several partitions order holds per
  element only. The adapter creates its default topic with one partition; the
  bridge creates routed topics with the broker's `num.partitions`, so set that
  to 1 or create the topics beforehand if the order across elements matters.
- **At least once.** With NATS, MQTT and Kafka the checkpoint, stored in the
  broker, advances only after the broker has acknowledged the publish. After a
  crash the adapter resumes from the last checkpoint, so a consumer can see an
  event again and must apply events idempotently; `commitId` is stable across
  such a replay. MQTT with `SINK_MQTT_QOS=0` is at most once.
- **HTTP sink.** Fire-and-forget: retried with backoff, but without a
  checkpoint and without a delivery guarantee.
