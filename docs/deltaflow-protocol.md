[analogue]: <glossary/analogue.md>
[auth-protocol]: <auth-protocol.md>
[basin]: <glossary/basin.md>
[basin-backup]: <basin-backup.md>
[basin-rows]: <basin-rows.md>
[basin-timeline]: <basin-timeline.md>
[branching-protocol]: <branching-protocol.md>
[bulk-manifest]: <glossary/bulk-manifest.md>
[bulk-order]: <glossary/bulk-order.md>
[byte-coordinate]: <glossary/byte-coordinate.md>
[commit-marker]: <glossary/commit-marker.md>
[compaction-protocol]: <compaction-protocol.md>
[conditional-write]: <glossary/conditional-write.md>
[crc32c]: <glossary/crc32c.md>
[delta-event]: <glossary/delta-event.md>
[envbuf]: <glossary/envbuf.md>
[epilogue-protocol]: <epilogue-protocol.md>
[etag]: <glossary/etag.md>
[flexbuffers]: <glossary/flexbuffers.md>
[flow]: <glossary/flow.md>
[flow-reads]: <flow-reads.md>
[heap-reservation]: <glossary/heap-reservation.md>
[lease-protocol]: <lease-protocol.md>
[lexidecimal]: <glossary/lexidecimal.md>
[margin]: <glossary/margin.md>
[message-schemas]: <message-schemas.md>
[milestone]: <glossary/milestone.md>
[object-keys]: <object-keys.md>
[publication]: <glossary/publication.md>
[range-get]: <glossary/range-get.md>
[recovery-anchor]: <glossary/recovery-anchor.md>
[rsocket]: <glossary/rsocket.md>
[strength]: <glossary/strength.md>
[timeline]: <glossary/timeline.md>
[turso-state]: <turso-state.md>
[update-id]: <glossary/update-id.md>

# Deltaflow protocol

Clients append *DeltaEvents*[~][delta-event] to one or more *Flows*[~][flow] atomically.
The *Basin*[~][basin] journals each request in its own *Timeline*[~][basin-timeline], beside
commits, and arranges the events in each *Flow's*[~][flow] *Analogue*[~][analogue].

## Requests

One tuple is both the client's request and the command that the *Basin*[~][basin] journals:

```ts
type DeltaflowCommand = Command<"sync.memoremix.com", "sts/0/databasin/deltaflow", {
  deltas: { [flow: string]: FlowDelta };  // at least one
}>;
type FlowDelta = {
  milestone: PositiveLexidecimal;           // the Flow's latest; 0zg0 for none
  updates: [Uint8Array] | [Uint8Array, Uint8Array];  // its update id, then this delta's
  events: Uint8Array | null;                // a feed of DeltaEvents; null for none
  leases: Leases | null;                    // those the events rely on; null for none
  strength: Uint8Array;                     // the Flow's from now on
};
type Leases = [flow: string, both: Uint8Array] | [flow: string, min: Uint8Array, max: Uint8Array];
```

```cddl
deltaflow-command = command<"sync.memoremix.com", "sts/0/databasin/deltaflow", {
  deltas: { + tstr => flow-delta }
}>
flow-delta = {
  milestone: positive-lexidecimal,  ; the Flow's latest; 0zg0 for none
  updates: [1*2 bstr],              ; its update id, then this delta's
  events: bstr / null,              ; a feed of DeltaEvents; null for none
  leases: leases / null,            ; those the events rely on; null for none
  strength: strength,               ; the Flow's from now on
}
leases = [flow: tstr, ? min: strength, max: strength]
strength = bstr .size (0..64)
```

Shared definitions such as `command` and `decimal`, and TypeScript ones such as
`Command` and `Decimal`, are in the *message schemas*[~][message-schemas].

`milestone` and the first of `updates` name the last *DeltaEvent*[~][delta-event]
the client has seen in that *Flow*[~][flow]: its
*Lexidecimal*[~][lexidecimal] *Milestone*[~][milestone] and its
*update id*[~][update-id], which is empty at *Milestone*[~][milestone] zero. Each
event in the feed takes the next *Milestone*[~][milestone], and the second of `updates`,
there exactly when the feed is, is the *update id*[~][update-id] that the next delta must
name. A `null` feed appends nothing, only requiring that the *Flow*[~][flow]
has not progressed. `leases` has the *strengths*[~][strength] of the weakest and the
strongest *lease*[~][lease-protocol] that the events rely on, with `min` no stronger than
`max`; a `null` feed has none. One *strength*[~][strength] stands for both. Accept either form,
and write the shorter. The *Flow*[~][flow] that the leases are of must be the delta's own, so
a client that sends another's events by mistake is told at once.

Accept a request only if every named *Flow's*[~][flow] latest
*Milestone*[~][milestone] and *update id*[~][update-id] match, and its
*strength*[~][strength] is above neither `strength` nor the `min` of `leases`; otherwise change
none of them. The id catches what the *Milestone*[~][milestone] alone cannot: another
client's event where the sender expected its own. So a client may send a request
that builds on one still unanswered, and it fails if the earlier one does.

The last event of a delta raises its *Flow's*[~][flow] *strength*[~][strength] to
`strength`; those before it leave it, since a *marker*[~][commit-marker] may
*cover*[~][lease-protocol] only some of them. A `null` feed is checked too, but raises
nothing.

*Flow ids*[~][object-keys] must already be lowercase. A feed has at least one event. Each is one nested *EnvBuf*[~][envbuf] with
eight-byte alignment (descriptor `0x83`), without *margins*[~][margin] between events. Check
its framing, but keep its message opaque and its bytes unchanged. A request larger than 8 MiB
ends its channel unanswered.

The *Flow*[~][flow] must exist: its first commit, a staging
*reservation*[~][heap-reservation], or a *branch*[~][branching-protocol] creates it, never an
append. A deltaflow may name a *Flow*[~][flow] in a `null` feed before its first event: it is
at *Milestone*[~][milestone] zero.

## RPC

Clients open an *RSocket*[~][rsocket] channel over a WebSocket to `/api/v0/rsocket`, at the
address of the HTTP API, and send one deltaflow tuple
per payload, as a bare *FlexBuffers*[~][flexbuffers] message in its data. Ignore
payload metadata, and SETUP's too unless it is an *API key*[~][auth-protocol]. A channel keeps requests in order even when large
ones are fragmented, and its credit is the server's admission limit: grant only
what admission can hold. Separate channels are independent. However much credit is
out, hold at most about 512 MiB of all clients' requests: past that, stop reading
from connections. A client that leaves replies untaken still has its requests
decided, so that they do not keep that room. A reply to a request that names many
*Flows*[~][flow] is long too, so hold at most about 128 MiB of untaken ones: past that, end with
an `APPLICATION_ERROR` any channel that leaves more than one.

Browsers don't apply CORS to WebSockets, so refuse with 403 every upgrade whose `Origin`
`BASINSYNC_WEBSOCKET_ORIGINS`, comma-separated, does not list. The default lists none. A client
that sends no `Origin` isn't a page. Answer an upgrade with 503 `unavailable` past 1,024
connections, or once the server is stopping.

Answer each request with one payload, in order:

```ts
type DeltaflowReply = {
  error: null | { code: string; message: string };
  latest: null | { [flow: string]: FlowLatest };
  timelines: { basin: { milestone: PositiveLexidecimal } };
};
type FlowLatest = { milestone: PositiveLexidecimal; update: Uint8Array; strength: Uint8Array };
```

```cddl
deltaflow-reply = {
  error: { code: tstr, message: tstr } / null,
  latest: { * tstr => flow-latest } / null,  ; for a conflict, every named Flow
  timelines: { basin: { milestone: positive-lexidecimal } },
}
flow-latest = { milestone: positive-lexidecimal, update: bstr, strength: bstr }
```

| `code` | Meaning |
| --- | --- |
| `malformed` | The request breaks a rule above |
| `unauthenticated`, `forbidden` | *Authorization*[~][auth-protocol] refuses it |
| `flow_not_found` | There is no such *Flow*[~][flow] |
| `conflict` | A *Flow's*[~][flow] latest *Milestone*[~][milestone] or *update id*[~][update-id] differs, or its *strength*[~][strength] is above `strength` or the `min` of `leases`; `latest` gives them |
| `internal` | The transaction failed to prepare |
| `stopped` | The server stopped first; the outcome is unknown |

A failed request leaves its channel open, except `stopped`. `timelines.basin.milestone`
is the *Milestone*[~][milestone] of the *Basin's*[~][basin] that a success was
*published*[~][publication] at, or otherwise its known *published*[~][publication] one.

As for a commit, answer a success, conflict, or refusal only once the prefix it was decided
against, including its own event, is *published*[~][publication]. Each also means
that no server had *published*[~][publication] past that prefix when the request
arrived. Creating the batch's event proves it, but a batch that journals nothing,
such as `null` feeds alone, has no event. Decide one only once everything before
it is *published*[~][publication], from a prefix probed since the requests arrived:
a batch still awaiting its response may have been *published*[~][publication] before
they did, and another server's event after it.

A connection lost before a reply means the same as `stopped`. Resend the request: a
conflict whose `latest` holds its own *update id*[~][update-id] means it had
succeeded. If others have appended since, *read*[~][flow-reads] the event at the
*Milestone*[~][milestone] its last would have, and compare its bytes. A client whose
events may repeat another's puts an identity in them.

## Events

Write one deltaflow tuple per accepted request, copying its bytes, in the same
*batches*[~][basin-timeline] as commits: one event may have both. Decide the requests of a
batch in the order they were admitted, each against what those before it did. The presigned
*Range*[~][range-get] that a *status*[~][epilogue-protocol] gives into such an event shows none
of its deltas.

The *Basin's rows*[~][basin-rows] have what validation needs, and the index of every
*Flow's*[~][flow] *BulkOrders*[~][bulk-order]:

```sql
CREATE TABLE flow_tails (
  flow TEXT PRIMARY KEY NOT NULL,
  milestone TEXT NOT NULL,
  update_id BLOB NOT NULL,
  strength BLOB NOT NULL,
  coordinate TEXT NOT NULL,
  crc32c TEXT NOT NULL,
  compacted TEXT NOT NULL DEFAULT '0zg0',
  compacted_coordinate TEXT NOT NULL DEFAULT '0',
  compacted_crc32c TEXT NOT NULL DEFAULT '00000000'
);
CREATE TABLE bulk_orders (
  flow TEXT NOT NULL,
  lowest TEXT NOT NULL,
  highest TEXT NOT NULL,
  coordinate TEXT NOT NULL,
  bulkmanifest_start INTEGER NOT NULL CHECK (bulkmanifest_start > 0),
  base_crc32c TEXT NOT NULL,
  crc32c TEXT NOT NULL,
  update_id BLOB NOT NULL,
  etag TEXT NOT NULL DEFAULT '',
  PRIMARY KEY (flow, lowest)
);
CREATE INDEX bulk_orders_etag ON bulk_orders (etag, flow, lowest);
CREATE TABLE bulk_manifests (
  flow TEXT NOT NULL,
  lowest TEXT NOT NULL,
  manifest BLOB NOT NULL,
  PRIMARY KEY (flow, lowest)
);
```

A *Flow's*[~][flow] first event inserts its row in `flow_tails`. *Milestones*[~][milestone]
there are positive *Lexidecimal*[~][lexidecimal], and coordinates decimal. `coordinate` and
`crc32c` are the exclusive end of the
*Flow's*[~][flow] own *coordinate run*[~][byte-coordinate] and its
*CRC32C*[~][crc32c]. `compacted` is the last *Milestone*[~][milestone] that a
*compaction*[~][compaction-protocol] erased, with where that run was then. A `bulk_orders` row has what its *object key*[~][object-keys]
and metadata need: `lowest` and the exclusive `highest`, the `coordinate` and the
*CRC32C*[~][crc32c] at its start and exclusive end, and its last *update id*[~][update-id].
An empty `etag` means that its object may not exist yet.
`bulk_manifests` has its *BulkManifest*[~][bulk-manifest], for
*readers*[~][flow-reads], in a row of its own, as it may be long and most
changes and lookups don't need it.

## Recent events

Each server has every event that no backup covers *on disk*[~][turso-state], in two parts
that it writes as it prepares or replays one:

- the *Basin's*[~][basin] events themselves, where their
  *byte coordinates*[~][byte-coordinate] find them, for both kinds of *BulkOrder*[~][bulk-order];
- an index of them: for each *Flow*[~][flow] that an event appends to, which
  *Milestones*[~][milestone] it has, where in the event they are, the *update
  id*[~][update-id] and *leases*[~][lease-protocol] of each delta, and the
  *strength*[~][strength] after each event.

No event or backup has the index. Journaling it among the *Basin's*[~][basin] rows would add to every event of
the *Timeline*[~][timeline] what its deltaflows already say. Recovery makes both again
from the events it replays. What an event that failed left behind is never read. Forget what
a `commitkernel` covers, whole files at a time.

## BulkOrders

A *Flow's*[~][flow] *BulkOrders*[~][bulk-order] are the only objects that hold its events once
the *Basin's*[~][basin] own are gone, so they are planned before they are uploaded:

1. Insert a row in `bulk_orders`, without an *ETag*[~][etag], for each
   *BulkOrder*[~][bulk-order] to come. A *Flow's*[~][flow] first starts at
   *Milestone*[~][milestone] one, and each later one exactly where the last row
   ends, or after `compacted` if that is later; none passes the *Flow's*[~][flow] *published*[~][publication]
   *Milestone*[~][milestone]. Start another once one reaches
   `BASINSYNC_BULK_TARGET_BYTES`, or 8,192 events, so that no `manifest` grows large, but
   only between two deltas. So one may pass either by a request, and each ends
   with an *update id*[~][update-id].
2. Once the event that has those rows is *published*[~][publication],
   upload them, in any order, with *conditional creation*[~][conditional-write].
   Take their events from disk, not from S3, and stream them from there
   with a `Content-MD5` made while planning, so that neither a backup's size nor a
   *Flow's*[~][flow] takes memory.
   An object already there must hold the same events, last *update id*[~][update-id], and
   *CRC32C*[~][crc32c].
3. Record each object's *ETag*[~][etag] in its row.

Do so for every *Flow*[~][flow] before a *backup*[~][basin-backup]; between backups for one
whose events without a *BulkOrder*[~][bulk-order] have reached that size; and when a
*compaction*[~][compaction-protocol] needs it. Nothing else waits for a
*BulkOrder*[~][bulk-order], so they have no greatest age.

A server that finds rows without *ETags*[~][etag], after a restart or on taking over,
rebuilds those *BulkOrders*[~][bulk-order] from the *Basin's*[~][basin] events and
uploads them, never planning their events again. So until a *Flow*[~][flow] is
*compacted*[~][compaction-protocol] its *BulkOrders*[~][bulk-order] neither overlap nor leave a
gap, whichever servers wrote them. Steps 1 and 3 count as no
*activity*[~][basin-backup].

Give each of these *BulkManifests*[~][bulk-manifest] the `strengths` and `leases` fields, and each
object its last *update id*[~][update-id] in metadata.

## Reading a Flow

A server *serves ranges and tails*[~][flow-reads]. A reader of the bucket needs none, nor any
object but these:

1. Take `M` from the metadata of the *Basin's*[~][basin] latest
   *recovery anchor*[~][recovery-anchor], or zero if it has none.
2. LIST the *Flow's*[~][flow] *Analogue*[~][analogue], and read its
   *BulkOrders*[~][bulk-order] from *Milestone*[~][milestone] one, or if it may be
   *compacted*[~][compaction-protocol] from what its latest *marker*[~][commit-marker]
   covers, for as long as one has the next event. They reach at least the *Flow's*[~][flow] last event
   through `M`. Ignore any past a gap, which is an upload still under way.
3. Read the *Basin's*[~][basin] events after `M`, from its *Analogue*[~][analogue] and
   *Timeline*[~][timeline], and take from their deltaflows the *Flow's*[~][flow] events
   past those.

If an event after `M` is gone, a later backup has covered it: start again. The last
event's *Milestone*[~][milestone] and *update id*[~][update-id] are what a request that
builds on it names; the id is in its delta, or in the metadata of the
*BulkOrder*[~][bulk-order] that it ends. With a later `M`, a reader that kept its place needs only what
follows it.
