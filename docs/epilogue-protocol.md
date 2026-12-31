[auth-protocol]: <auth-protocol.md>
[basin]: <glossary/basin.md>
[branching-protocol]: <branching-protocol.md>
[causal-consistency]: <glossary/causal-consistency.md>
[commit-marker]: <glossary/commit-marker.md>
[compaction-protocol]: <compaction-protocol.md>
[conditional-read]: <glossary/conditional-read.md>
[context]: <glossary/context.md>
[delta-event]: <glossary/delta-event.md>
[deltaflow-protocol]: <deltaflow-protocol.md>
[envbuf]: <glossary/envbuf.md>
[flow]: <glossary/flow.md>
[heap-protocol]: <heap-protocol.md>
[json0]: <glossary/json0.md>
[lease-protocol]: <lease-protocol.md>
[lexidecimal]: <glossary/lexidecimal.md>
[milestone]: <glossary/milestone.md>
[node]: <glossary/node.md>
[object-keys]: <object-keys.md>
[publication]: <glossary/publication.md>
[range-get]: <glossary/range-get.md>
[reservoir]: <glossary/reservoir.md>
[revision]: <glossary/revision.md>
[sha384]: <glossary/sha384.md>
[strength]: <glossary/strength.md>
[viewpoint]: <glossary/viewpoint.md>

# Epilogue protocol

*CommitMarkers*[~][commit-marker] use complemented positions within each
*Reservoir*[~][reservoir] namespace; see the *object-key patterns*[~][object-keys].
*Viewpoints*[~][viewpoint] increase from one; their
*encoded keys*[~][lexidecimal] decrease lexicographically.

`PUT /api/v0/epilogue` accepts multipart `details` (*JSON0*[~][json0]) and
`blob` (raw bytes). `details` contains `viewpoint: bigint`, `covers: bigint`,
`leases: Leases | null`, and `sha384: Uint8Array`, optional `context: Record<string, string>` (default `{}`),
and a required `edges` array (`[]` for an empty graph), using the
*reservation API's*[~][heap-protocol] edges, each with its child's *revision*[~][revision].
`covers` is the *Milestone*[~][milestone] of the last of the *Flow's*[~][flow] events that
the *marker's*[~][commit-marker] state includes, zero if it includes none, and below 2^2048.
It never falls from one *Viewpoint*[~][viewpoint] to the next, and
*tells which leases to release*[~][lease-protocol] later. The *Flow*[~][flow] must have that
event. `leases`, in the form that a *delta*[~][deltaflow-protocol] has, are those of the
*Flow*[~][flow] that the state *relies on*[~][lease-protocol] for *nodes*[~][node] with no edge.
Unknown `details` fields, a `context`, `edges`, `covers`, or `leases` of
the wrong JSON type, and `leases` of another *Flow*[~][flow], are malformed.
Accept request bodies up to 8 MiB, answering larger ones with 413 and the usual failure body, with the two parts in either order; a missing,
repeated, unnamed, or unknown part is malformed, and part content types are ignored.

The first commit, at *Viewpoint*[~][viewpoint] one, creates the *Flow*[~][flow] unless a
*reservation*[~][heap-protocol] already has.

Store *context*[~][context] entries as `x-amz-meta-ctx-${key}` object metadata, and
`covers` in decimal as `x-amz-meta-covers`.
Verify each referenced *node*[~][node] before accepting its edge. Require the expected
*viewpoint*[~][viewpoint] and matching *digest*[~][sha384] before accepting a
commit. Rejection must not advance the sequence. Check in this order: request
structure (400), then content (*context*[~][context], edges, and *digest*[~][sha384],
in that order; 422, using the *reservation*[~][heap-protocol] codes for an edge, whose
degree limit applies to the marker's distinct children) before queuing, and the *viewpoint*[~][viewpoint] (409) last, when the
request is prepared, against the prefix that includes earlier prepared batches.
After the *viewpoint*[~][viewpoint] matches, a `covers` below that of the
*marker*[~][commit-marker] before returns 422 `covers_too_low`, with that one's in `covers`.
One past the *Flow's*[~][flow] last event, counting those *appended*[~][deltaflow-protocol] by
requests prepared before it, returns 422 `covers_too_high`, with that event in `latest`.
The first *marker*[~][commit-marker] of a *branch*[~][branching-protocol] must cover zero, and
gets `covers_too_high` with zero in `latest` otherwise. After `covers`, a `min` of `leases` below the
*Flow's*[~][flow] *strength*[~][strength] after the event in `covers`, or before its first for zero,
returns 422 `lease_too_weak`, with that *strength*[~][strength] in `strength`.
Then preparation rechecks each edge's live
allocation, so a child that changed since can still return 422.
*Authorization*[~][auth-protocol] refuses a request without a known key before all
of these, and is decided first when the request is prepared.
Reply only once that prefix is *published*[~][publication]. Rejected requests never enter a
*DeltaEvent*[~][delta-event]; a batch with none accepted publishes
nothing, and its refusals still wait for every earlier batch. It occupies one of the
two pipeline places until those batches are published, but does not keep the pipeline
from being drained. Content
failures are answered without waiting for writes in progress.

Responses use *JSON0*[~][json0] with bigint *viewpoints*[~][viewpoint].
All `/api/v0` responses include `timelines.basin.milestone`, malformed ones too, a bigint identifying
their known published *basin*[~][basin] *Milestone*[~][milestone] (zero before the first
*DeltaEvent*[~][delta-event]).
Successful commits report their published batch; status reports its materialized
prefix, including when cached. A lower value than a client has already observed
reveals a *causal reverse*[~][causal-consistency] across server instances.
A successful commit returns HTTP 201 with its committed *Viewpoint*[~][viewpoint]:

```json
{"viewpoint":"0x1","timelines":{"basin":{"milestone":"0x1"}}}
```

Other failures return `{"error": code, "message": text, "timelines": …}`: 400
for a malformed request or multipart body, 401 or 403 when
*authorization*[~][auth-protocol] refuses, 422 for content that fails
validation (such as `digest_mismatch` or a `sha384` of the wrong length, or
invalid *context*[~][context] or edges), 503 `stopped` when the server stops
before the request's batch is published, including after a failed publication or
lost race (the outcome may be unknown: the commit may have been published, so a
retry's 409 may report the client's own commit; read the marker back and compare,
putting an identity in its blob or *context*[~][context] if bytes may repeat), and 500 when a transaction fails to prepare. An invalid *Flow*[~][flow] id is a malformed request (400)
on every endpoint. Clients act on the status; `error` codes beyond those named
in these pages are informative and may change. Successful status and *reservation*[~][heap-protocol]
requests return 200.
A *viewpoint*[~][viewpoint] mismatch returns HTTP 409:

```json
{"next":{"viewpoint":"0x2"},"timelines":{"basin":{"milestone":"0x2"}}}
```

`GET /api/v0/epilogue/status` reports the latest committed
*CommitMarker*[~][commit-marker]:

```json
{"latest":{"viewpoint":"0x1","covers":"0x0","length":10,"url":"<presigned GET>","headers":{"If-Match":"*","Range":"bytes=128-137"}},"timelines":{"basin":{"milestone":"0x2"}}}
```

For `latest`, send the returned `headers` with its URL, including the signed
*conditional read*[~][conditional-read] header. A
*Range GET*[~][range-get] must be cryptographically restricted to the expected
*marker*[~][commit-marker] bytes. When the matching stored
*marker*[~][commit-marker] supplies the URL, its signed Range starts at byte eight
and selects only the raw *EnvBuf message*[~][envbuf]. For zero length,
omit `url` and `headers` and use empty bytes without fetching.

With no committed *marker*[~][commit-marker], `latest` is `null`, whether or not the
*Flow*[~][flow] exists. A missing or
invalid `flow` returns 400. Beside it, `origin` says where a
*branch*[~][branching-protocol] came from, and is `null` for any other *Flow*[~][flow].

`GET /api/v0/epilogue/marker?flow=<id>&viewpoint=<bigint>`, with the *Viewpoint*[~][viewpoint]
as *JSON0*[~][json0] writes it, returns the *marker*[~][commit-marker] there as `marker`, in the
form of `latest`. It returns 404 `marker_not_found` if there is none yet, and 404
`compacted` once a *compaction*[~][compaction-protocol] has begun to remove it.
