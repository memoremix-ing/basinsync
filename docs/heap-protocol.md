[auth-protocol]: <auth-protocol.md>
[commit-marker]: <glossary/commit-marker.md>
[conditional-read]: <glossary/conditional-read.md>
[conditional-write]: <glossary/conditional-write.md>
[context]: <glossary/context.md>
[delta-event]: <glossary/delta-event.md>
[etag]: <glossary/etag.md>
[flow]: <glossary/flow.md>
[heap-reservation]: <glossary/heap-reservation.md>
[json0]: <glossary/json0.md>
[lease-protocol]: <lease-protocol.md>
[leasing-window]: <glossary/leasing-window.md>
[node]: <glossary/node.md>
[node-height]: <glossary/node-height.md>
[node-pointer]: <glossary/node-pointer.md>
[node-promotion]: <glossary/node-promotion.md>
[object-keys]: <object-keys.md>
[old-generation]: <glossary/old-generation.md>
[publication]: <glossary/publication.md>
[retainer]: <glossary/retainer.md>
[revision]: <glossary/revision.md>
[strength]: <glossary/strength.md>
[userspace]: <glossary/userspace.md>
[viewpoint]: <glossary/viewpoint.md>
[young-generation]: <glossary/young-generation.md>

# UserSpace Heap staging protocol

`POST /api/v0/userspace/heap/reserve` stages *UserSpace*[~][userspace] nodes and accepts *JSON0*[~][json0]. It names the
*retainers*[~][retainer] that are to hold them:

```ts
type Pointer = {
  auth: [height: number, version: number, token: Uint8Array];
  length: number;            // a JSON integer, not a bigint
  revision: string;
};
type Retainer =
  | [version: 0, kind: "stage", { flow: string; viewpoint: bigint }]
  | [version: 0, kind: "lease", { flow: string; strength: Uint8Array }];
{
  retainers: Retainer[];
  nodes: Array<{ roots: number[] } & (  // indices into retainers, at least one
    | { auth: Pointer["auth"]; length: number; context?: Record<string, string>; edges: Pointer[] }
    | Pointer & { edges: null }         // for a node that is there already
  )>;
}
```

A *node's*[~][node] `auth` and `length` make up its *id*[~][object-keys]. The same token with
another length is another *node*[~][node]. An edge is a *pointer*[~][node-pointer] to its child, so it
has the child's *revision*[~][revision] too, as `results` gave it. If the child's id has another
allocation by now, the edge is refused, even one of an existing *node*[~][node].

A `stage` retainer is a *Flow's*[~][flow] `_a_` staging area, valid only for its expected
next *Viewpoint*[~][viewpoint]. A `lease` retainer is a
*leasing window*[~][leasing-window], valid only in a *Flow*[~][flow] that exists and at a
*strength*[~][strength] no lower than its *floor*[~][lease-protocol]; the
*lease protocol*[~][lease-protocol] says when to use one. Each accepted
*node*[~][node] gets an edge from every one of its `roots`. If any of them is invalid, the
*node*[~][node] is refused. A retainer that no accepted *node*[~][node] names does nothing,
and naming one twice is the same as once.

Edges identify a child set: each child has lower *height*[~][node-height] and a
verified stored allocation in either generation; a child first reserved in the same
request has none yet (`child_unknown`). Existing *nodes*[~][node] require matching
*context*[~][context] and child-id set, even when already referenced by other *nodes*[~][node];
their children are not checked again, and `write` repeats the same revision until
its *etag*[~][etag] is cached.

Whoever has only the *pointer*[~][node-pointer] to a *node*[~][node] gives that,
null `edges`, and no *context*[~][context]. That holds an existing *node*[~][node] and
allocates nothing: it must pass the checks of a child, and gets a null `write`. The
*id*[~][object-keys] that a *marker*[~][commit-marker] has isn't enough: it has only the token's
digest, and the token is what gives access to the *node*[~][node]. Use this to *lease again*[~][lease-protocol] what a
*Flow's*[~][flow] state has, without uploading that. Only this check, those of children, and those
of commit edges cache *etags*[~][etag].

*Authorization*[~][auth-protocol] comes first, for every *Flow*[~][flow] in `retainers`:
one refused refuses the whole request. A malformed retainer gets 400, as does a
*strength*[~][strength] over 64 bytes. The rest is decided when the reservation is
prepared, as for a commit. A *Flow*[~][flow] without a *marker*[~][commit-marker],
or that does not exist, expects *Viewpoint*[~][viewpoint] one. There, a `stage` retainer
of an accepted *node*[~][node] creates the *Flow*[~][flow] if it does not exist. A lease
never does, even beside one that would.
Return HTTP 200 with maps indexed by input position, keyed by its decimal
string and `null` when empty:

```ts
type Action = { url: string; headers: Record<string, string> };
{
  retainers: Record<number, { code: string; message: string;  // the invalid ones
    next?: { viewpoint: bigint }; strength?: Uint8Array }> | null;
  errors: Record<number, { code: string; message: string }> | null;  // by node
  results: Record<number, { revision: string; actions: {
    write: Action | null; preview: Action | null; read: Action;
  } }> | null;
  timelines: { basin: { milestone: bigint } };
}
```

Successful *reservations*[~][heap-reservation] are *published*[~][publication] before returning. One
that changes nothing, such as a repeat of a published one, publishes no
*DeltaEvent*[~][delta-event], like a batch with none accepted, and still
waits for every earlier batch. After an hour in which none was published for a
staging area, a repeat with accepted *nodes*[~][node] in it is published too, to show that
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

Codes of invalid retainers:

| `code` | Meaning |
| --- | --- |
| `viewpoint_mismatch` | A `stage` retainer's *Viewpoint*[~][viewpoint] isn't the expected one, which `next` gives |
| `flow_not_found` | A `lease` retainer's *Flow*[~][flow] doesn't exist |
| `lease_too_weak` | A lease is below the *Flow's*[~][flow] *floor*[~][lease-protocol], which `strength` gives |

Codes of refused *nodes*[~][node]:

| `code` | Meaning |
| --- | --- |
| `no_roots` | The *node*[~][node] names no retainer |
| `invalid_root` | It names one that is invalid, or not in `retainers` |
| `invalid_node` | Malformed node fields, edges, *revisions*[~][revision], or authentication, *context*[~][context] beside null `edges`, or a `revision` beside others |
| `invalid_context` | Invalid S3 *context*[~][context] metadata |
| `invalid_length` | Content length beyond the database integer range |
| `invalid_height` | An edge's *height*[~][node-height] is not below its parent's |
| `unsupported_version` | Authentication version other than zero |
| `height_limit`, `token_limit`, `degree_limit` | A configured service limit is exceeded |
| `node_freed` | The *node*[~][node] awaits reclamation; retry afterward |
| `edges_collision`, `context_collision` | The existing *node*[~][node] differs |
| `child_unknown` | A child has no reserved allocation |
| `child_replaced` | A child's id has another allocation than its edge's *revision*[~][revision] |
| `child_freed` | A child awaits reclamation |
| `child_missing` | A child's object is absent from both generations |
| `child_length_mismatch` | A child's young object hasn't the length its id says, and none is in the old generation |
| `child_unavailable` | A child's object could not be verified, such as on a denied or failed read, or a transport failure |
| `child_unverified` | No HEAD of this child's object completed for this request; retry |
| `child_changed` | A child's allocation changed during verification; retry |

A *node*[~][node] with null `edges` gets `node_unknown`, `node_missing`, and so on, for each
`child_*` code. Commit edges that fail the same checks return 422 with these `child_*` codes.
A failed check caches no *etag*[~][etag], so the child's presence stays unverified.
Once an *etag*[~][etag] is cached, its length is not checked again.

A commit's edges may name any live *node*[~][node], one with an allocation that is
not freed, of any height within the limits, whether or
not it was reserved at that *Viewpoint*[~][viewpoint], or only leased.

## Reading nodes

`POST /api/v0/userspace/heap/resolve` turns *pointers*[~][node-pointer] into URLs:

```ts
{ nodes: Pointer[] }
```

Any *key*[~][auth-protocol] that is a `reader` of something may ask. The *nodes'*[~][node] tokens are what gives access to
them. Return HTTP 200 with the actions of each, in order:

```ts
{
  results: Array<{ actions: { preview: Action; read: Action } }>;
  timelines: { basin: { milestone: bigint } };
}
```

After *authorization*[~][auth-protocol], signing needs only the request: look nothing up in the state or
the bucket, retain nothing, and publish nothing. So nothing is said of a single *node*[~][node], and a request with a
malformed *pointer*[~][node-pointer] gets 400.

Both actions are always there. Try `preview` first, and `read` if that answers 404 or 412. If
both do, the allocation is gone or its object never came: read again
whatever gave the *pointer*[~][node-pointer], such as the *Flow's*[~][flow] latest
*marker*[~][commit-marker]. As the *revision*[~][revision] is in the object's key, another allocation of
the same id is never read instead.

To read only part of a *node*[~][node], here or by a reservation's actions, add a `Range` header to
`preview` or `read`. No `Range` is signed, so one URL serves any number of them.

## Expiry

Presigned URLs, here and in status responses, expire in five minutes; request
new ones rather than caching them.
