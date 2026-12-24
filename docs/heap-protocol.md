[auth-protocol]: <auth-protocol.md>
[commit-marker]: <glossary/commit-marker.md>
[conditional-read]: <glossary/conditional-read.md>
[conditional-write]: <glossary/conditional-write.md>
[context]: <glossary/context.md>
[delta-event]: <glossary/delta-event.md>
[epilogue-protocol]: <epilogue-protocol.md>
[etag]: <glossary/etag.md>
[flow]: <glossary/flow.md>
[heap-reservation]: <glossary/heap-reservation.md>
[json0]: <glossary/json0.md>
[node]: <glossary/node.md>
[node-height]: <glossary/node-height.md>
[node-promotion]: <glossary/node-promotion.md>
[object-keys]: <object-keys.md>
[old-generation]: <glossary/old-generation.md>
[publication]: <glossary/publication.md>
[revision]: <glossary/revision.md>
[userspace]: <glossary/userspace.md>
[viewpoint]: <glossary/viewpoint.md>
[young-generation]: <glossary/young-generation.md>

# UserSpace Heap staging protocol

`POST /api/v0/userspace/heap/reserve` stages *UserSpace*[~][userspace] nodes and accepts *JSON0*[~][json0] for the
*Flow's*[~][flow] expected next *Viewpoint*[~][viewpoint]:

```ts
{
  flow: string;
  viewpoint: bigint;
  nodes: Array<{
    auth: [height: number, version: number, token: Uint8Array];
    length: number;          // a JSON integer, not a bigint
    context?: Record<string, string>;
    edges: Array<{ auth: [height: number, version: number, token: Uint8Array] }>;
  }>;
}
```

Edges identify a child set: each child has lower *height*[~][node-height] and a
verified stored allocation in either generation; a child first reserved in the same
request has none yet (`child_unknown`). Existing *nodes*[~][node] require matching content
length, *context*[~][context], and child-id set, even when already referenced by other *nodes*[~][node];
their children are not checked again, and `write` repeats the same revision until
its *etag*[~][etag] is cached. Only these child checks and commit edge checks cache *etags*[~][etag].

*Authorization*[~][auth-protocol] comes first. Then a wrong *Viewpoint*[~][viewpoint]
returns the *common 409 response*[~][epilogue-protocol], decided when the reservation is
prepared, as for a commit. A *Flow*[~][flow] without a *marker*[~][commit-marker],
or that does not exist, expects *Viewpoint*[~][viewpoint] one. There, a reservation
that accepts any *node*[~][node] creates the *Flow*[~][flow] if it does not exist; one
that accepts none does not.
Otherwise return HTTP 200 with maps indexed by input position, keyed by its decimal
string and `null` when empty:

```ts
type Action = { url: string; headers: Record<string, string> };
{
  errors: Record<number, { code: string; message: string }> | null;
  results: Record<number, { actions: {
    write: Action | null; preview: Action | null; read: Action;
  } }> | null;
  timelines: { basin: { milestone: bigint } };
}
```

Successful *reservations*[~][heap-reservation] are *published*[~][publication] before returning. One
that changes nothing, such as a repeat of a published one, publishes no
*DeltaEvent*[~][delta-event], like a batch with none accepted, and still
waits for every earlier batch. After an hour in which none was published for its
*Flow*[~][flow], a repeat with accepted *nodes*[~][node] is published too, to show that
the client is still at work.
`write` is a *conditional PUT*[~][conditional-write] to the
*young generation*[~][young-generation], signing `If-None-Match: *` and the
specified `Content-Length` plus every `x-amz-meta-ctx-${key}` header from that
*node's*[~][node] *context*[~][context] (default `{}`). The first reservation fixes its *context*[~][context]; compare names
case-insensitively and values exactly. Mismatches return an indexed
`context_collision` error without actions, even before upload. `preview` and `read` are
*conditional GETs*[~][conditional-read] for that *node*[~][node] in the
*young*[~][young-generation] and *old*[~][old-generation] generations respectively.
Both *object-key patterns*[~][object-keys] share the stored UUIDv4
*revision*[~][revision]. Send each action's headers. A nonempty stored *etag*[~][etag] makes `write` null; a valid
*promotion*[~][node-promotion] timestamp makes `preview` null.

Indexed error codes:

| `code` | Meaning |
| --- | --- |
| `invalid_node` | Malformed node fields, edges, or authentication |
| `invalid_context` | Invalid S3 *context*[~][context] metadata |
| `invalid_length` | Content length beyond the database integer range |
| `invalid_height` | An edge's *height*[~][node-height] is not below its parent's |
| `unsupported_version` | Authentication version other than zero |
| `height_limit`, `token_limit`, `degree_limit` | A configured service limit is exceeded |
| `node_freed` | The *node*[~][node] awaits reclamation; retry afterward |
| `length_collision`, `edges_collision`, `context_collision` | The existing *node*[~][node] differs |
| `child_unknown` | A child has no reserved allocation |
| `child_freed` | A child awaits reclamation |
| `child_missing` | A child's object is absent from both generations |
| `child_length_mismatch` | A child's young object has the wrong length, and none is in the old generation |
| `child_unavailable` | A child's object could not be verified, such as on a denied or failed read, or a transport failure |
| `child_unverified` | No HEAD of this child's object completed for this request; retry |
| `child_changed` | A child's allocation changed during verification; retry |

Commit edges that fail the same checks return 422 with these `child_*` codes.
A failed check caches no *etag*[~][etag], so the child's presence stays unverified.
Once an *etag*[~][etag] is cached, its length is not checked again.

A commit's edges may name any live *node*[~][node], one with an allocation that is
not freed, of any height within the limits, whether or
not it was reserved at that *Viewpoint*[~][viewpoint].

Presigned URLs, here and in status responses, expire in five minutes; request
new ones rather than caching them.
