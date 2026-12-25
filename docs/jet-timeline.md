[analogue]: <glossary/analogue.md>
[auth-protocol]: <auth-protocol.md>
[basin]: <glossary/basin.md>
[basin-backup]: <basin-backup.md>
[basin-timeline]: <basin-timeline.md>
[bulk-manifest]: <glossary/bulk-manifest.md>
[bulk-order]: <glossary/bulk-order.md>
[byte-coordinate]: <glossary/byte-coordinate.md>
[commit-marker]: <glossary/commit-marker.md>
[conditional-write]: <glossary/conditional-write.md>
[crc32c]: <glossary/crc32c.md>
[delta-event]: <glossary/delta-event.md>
[envbuf]: <glossary/envbuf.md>
[epilogue]: <glossary/epilogue.md>
[etag]: <glossary/etag.md>
[flexbuffers]: <glossary/flexbuffers.md>
[flow]: <glossary/flow.md>
[flow-reads]: <flow-reads.md>
[follower-protocol]: <follower-protocol.md>
[heap-reservation]: <glossary/heap-reservation.md>
[jet]: <glossary/jet.md>
[kernelspace]: <glossary/kernelspace.md>
[lease-protocol]: <lease-protocol.md>
[lexidecimal]: <glossary/lexidecimal.md>
[margin]: <glossary/margin.md>
[message-schemas]: <message-schemas.md>
[milestone]: <glossary/milestone.md>
[object-keys]: <object-keys.md>
[publication]: <glossary/publication.md>
[recovery-anchor]: <glossary/recovery-anchor.md>
[reservoir]: <glossary/reservoir.md>
[revision]: <glossary/revision.md>
[rsocket]: <rsocket.md>
[strength]: <glossary/strength.md>
[timeline]: <glossary/timeline.md>
[turso-state]: <turso-state.md>
[update-id]: <glossary/update-id.md>

# Jet Timeline

Every server runs a *Jet*[~][jet] beside its *Basin*[~][basin], at
`BASINSYNC_JET_LISTEN` (`127.0.0.1:3001`). A *Jet*[~][jet] appends clients'
*DeltaEvents*[~][delta-event] to one or more *Flows*[~][flow] atomically, and arranges them in each *Flow's*[~][flow]
*Analogue*[~][analogue]. It follows the
*Basin Timeline*[~][basin-timeline] and *Basin backup*[~][basin-backup]
protocols, with its own *Timeline*[~][timeline], *Analogue*[~][analogue],
*Epilogue*[~][epilogue], and *KernelSpace*[~][kernelspace] databases under the
*Jet object keys*[~][object-keys]. This page gives only what differs.

## Deltaflow

One tuple is both the client's request and the command its *Jet*[~][jet] journals:

```ts
type DeltaflowCommand = Command<"sync.memoremix.com", "sts/0/databasin/deltaflow", {
  deltas: { [flow: string]: FlowDelta };  // at least one
}>;
type FlowDelta = {
  milestone: PositiveLexidecimal;           // the Flow's latest; 0zg0 for none
  updates: [Uint8Array] | [Uint8Array, Uint8Array];  // its update id, then this delta's
  events: Uint8Array | null;                // a feed of DeltaEvents; null for none
  weakness: Uint8Array;                     // the weakest lease the events rely on
  strength: Uint8Array;                     // the Flow's from now on
};
```

```cddl
deltaflow-command = command<"sync.memoremix.com", "sts/0/databasin/deltaflow", {
  deltas: { + tstr => flow-delta }
}>
flow-delta = {
  milestone: positive-lexidecimal,  ; the Flow's latest; 0zg0 for none
  updates: [1*2 bstr],              ; its update id, then this delta's
  events: bstr / null,              ; a feed of DeltaEvents; null for none
  weakness: bstr .size (0..64),     ; the weakest lease the events rely on
  strength: bstr .size (0..64),     ; the Flow's from now on
}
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
has not progressed.

Accept a request only if every named *Flow's*[~][flow] latest
*Milestone*[~][milestone] and *update id*[~][update-id] match, and its
*strength*[~][strength] is above neither `weakness` nor `strength`; otherwise change
none of them. The id catches what the *Milestone*[~][milestone] alone cannot: another
client's event where the sender expected its own. So a client may send a request
that builds on one still unanswered, and it fails if the earlier one does.

The last event of a delta raises its *Flow's*[~][flow] *strength*[~][strength] to
`strength`; those before it leave it, since a *marker*[~][commit-marker] may
*cover*[~][lease-protocol] only some of them. A `null` feed is checked too, but raises
nothing.

*Flow ids*[~][object-keys] must already be lowercase. A feed has at least one event. Each is one nested *EnvBuf*[~][envbuf] with
eight-byte alignment (descriptor `0x83`), without *margins*[~][margin] between events. Check
its framing, but keep its message opaque and its bytes unchanged. A request
follows the *Basin's*[~][basin] 8 MiB limit; a larger one ends its channel
unanswered.

The *Flow*[~][flow] must exist in the *Basin*[~][basin], where its first commit or staging
*reservation*[~][heap-reservation] assigns the *revision*[~][revision] that both *Reservoirs*[~][reservoir] use in its
*object keys*[~][object-keys]. Look it up in the *Basin's*[~][basin]
*published*[~][publication] state, catching up before calling it missing, and
record it with the *Flow's*[~][flow] first event. A deltaflow may name a *Flow*[~][flow]
in a `null` feed before then: it has no row, and is at *Milestone*[~][milestone] zero.

## RPC

Clients open an *RSocket*[~][rsocket] channel and send one deltaflow tuple
per payload, as a bare *FlexBuffers*[~][flexbuffers] message in its data. Ignore
payload metadata, and SETUP's too unless it is an *API key*[~][auth-protocol]. A channel keeps requests in order even when large
ones are fragmented, and its credit is the server's admission limit: grant only
what admission can hold. Separate channels are independent. However much credit is
out, hold at most about 512 MiB of all clients' requests: past that, stop reading
from connections. A client that leaves replies untaken still has its requests
decided, so that they do not keep that room.

Refuse every browser origin that `BASINSYNC_JET_ORIGINS`, comma-separated, does not
list.

Answer each request with one payload, in order:

```ts
type DeltaflowReply = {
  error: null | { code: string; message: string };
  latest: null | { [flow: string]: FlowLatest };
  timelines: { jet: { milestone: PositiveLexidecimal } };
};
type FlowLatest = { milestone: PositiveLexidecimal; update: Uint8Array; strength: Uint8Array };
```

```cddl
deltaflow-reply = {
  error: { code: tstr, message: tstr } / null,
  latest: { * tstr => flow-latest } / null,  ; for a conflict, every named Flow
  timelines: { jet: { milestone: positive-lexidecimal } },
}
flow-latest = { milestone: positive-lexidecimal, update: bstr, strength: bstr }
```

| `code` | Meaning |
| --- | --- |
| `malformed` | The request breaks a rule above |
| `unauthenticated`, `forbidden` | *Authorization*[~][auth-protocol] refuses it |
| `flow_not_found` | The *Basin*[~][basin] has no such *Flow*[~][flow] |
| `conflict` | A *Flow's*[~][flow] latest *Milestone*[~][milestone] or *update id*[~][update-id] differs, or its *strength*[~][strength] is above `weakness` or `strength`; `latest` gives them |
| `internal` | The transaction failed to prepare |
| `stopped` | The server stopped first; the outcome is unknown |

A failed request leaves its channel open, except `stopped`. `timelines.jet.milestone`
is the *Milestone*[~][milestone] a success was *published*[~][publication] at, or
otherwise the *Jet's*[~][jet] known *published*[~][publication] one.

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

Each *Jet*[~][jet] *DeltaEvent*[~][delta-event] wraps zero or more deltaflow or
`commitkernel` tuples, then `ingestturso` and `rangemanifest`, all as the
*Basin's*[~][basin]. Write one deltaflow tuple per accepted request, copying its
bytes. A *Jet*[~][jet] that loses a race, or whose *publication*[~][publication]
fails, stops alone: answer what is unpublished with `stopped`, close its
connections, and refuse new ones until the server restarts, while the
*Basin*[~][basin] carries on. When the *Basin*[~][basin] stops, the server does.
With an *iroh endpoint*[~][follower-protocol], a *Jet*[~][jet] repeats what failed,
and follows the winner of a lost race, instead.

`kernel.turso` is the *Basin's*[~][basin], with `jet` as the internal owner.
`default.turso` holds what validation needs, and the index of every
*Flow's*[~][flow] *BulkOrders*[~][bulk-order]. In both, `jet` replaces
`basin` as the table of the applied *Milestone*[~][milestone]:

```sql
CREATE TABLE jet (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  milestone TEXT NOT NULL
);
CREATE TABLE flows (
  id TEXT PRIMARY KEY NOT NULL,
  revision TEXT NOT NULL CHECK (revision <> ''),
  milestone TEXT NOT NULL,
  update_id BLOB NOT NULL,
  strength BLOB NOT NULL DEFAULT x'',
  coordinate TEXT NOT NULL,
  crc32c TEXT NOT NULL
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
  manifest BLOB NOT NULL,
  etag TEXT NOT NULL DEFAULT '',
  PRIMARY KEY (flow, lowest)
);
CREATE INDEX bulk_orders_etag ON bulk_orders (etag, flow, lowest);
INSERT INTO jet VALUES (1, '0');
```

`jet.milestone` and `coordinate` are decimal, and `flows.milestone` positive
*Lexidecimal*[~][lexidecimal]. `coordinate` and `crc32c` are the exclusive end of the
*Flow's*[~][flow] own *coordinate run*[~][byte-coordinate] and its
*CRC32C*[~][crc32c]. A `bulk_orders` row has what its *object key*[~][object-keys]
and metadata need: `lowest` and the exclusive `highest` as positive
*Lexidecimal*[~][lexidecimal], and the decimal `coordinate` and the *CRC32C*[~][crc32c]
at its start and exclusive end, and its last *update id*[~][update-id]. `manifest` is
its *BulkManifest*[~][bulk-manifest], for
*readers*[~][flow-reads]. An empty `etag`
means that its object may not exist yet. Capture *state edits*[~][turso-state] as the
*Basin*[~][basin] does.

## Backup

The *Jet*[~][jet] backs up as the *Basin*[~][basin] does, with the same root
message. Where the *Basin*[~][basin] first replicates *markers*[~][commit-marker],
the *Jet*[~][jet] first makes each *Flow's*[~][flow] *Analogue*[~][analogue] cover
the backup. A *Flow's*[~][flow] *BulkOrders*[~][bulk-order] are the only objects
that hold its events once the *Jet's*[~][jet] own are gone, so they are planned
before they are uploaded:

1. Insert a row in `bulk_orders`, without an *ETag*[~][etag], for each
   *BulkOrder*[~][bulk-order] to come. A *Flow's*[~][flow] first starts at
   *Milestone*[~][milestone] one, and each later one exactly where the previous row
   ends; none passes the *Flow's*[~][flow] *published*[~][publication]
   *Milestone*[~][milestone]. Start another once one reaches
   `BASINSYNC_BULK_TARGET_BYTES`, or 8,192 events, so that no `manifest` grows large, but
   only between two deltas. So one may pass either by a request, and each ends
   with an *update id*[~][update-id].
2. Once the event whose `ingestturso` has those rows is *published*[~][publication],
   upload them, in any order, with *conditional creation*[~][conditional-write].
   Take their events from *disk*[~][flow-reads], not from S3, and stream them from there
   with a `Content-MD5` made while planning, so that neither a backup's size nor a
   *Flow's*[~][flow] takes memory.
   An object already there must hold the same events, last *update id*[~][update-id], and
   *CRC32C*[~][crc32c].
3. Record each object's *ETag*[~][etag] in its row.
4. Request `commitkernel` for *Milestone*[~][milestone] `M` once rows with
   *ETags*[~][etag] cover every *Flow's*[~][flow] events through `M`. Refuse it
   while any row lacks one.

A server that finds rows without *ETags*[~][etag], after a restart or on taking over,
rebuilds those *BulkOrders*[~][bulk-order] from the *Jet's*[~][jet] events and
uploads them, never planning their events again. So a *Flow's*[~][flow]
*BulkOrders*[~][bulk-order] neither overlap nor leave a gap, whichever servers wrote
them. The events of steps 1 and 3 have no deltaflow, and like a backup's own they
call for no further backup.

Take steps 1 to 3 between backups too, for each *Flow*[~][flow] whose events without a
*BulkOrder*[~][bulk-order] have reached that size, or whose oldest has gone without for
`BASINSYNC_FLOW_ORDER_MAX_AGE_MS` (3600000) since this server learned of it. So every
event reaches a *BulkOrder*[~][bulk-order], however quiet its *Flow*[~][flow] or the
*Jet*[~][jet], and *leases*[~][lease-protocol] end.

Give each of these *BulkManifests*[~][bulk-manifest] the `strengths` field, and each
object its last *update id*[~][update-id] in metadata.

## Reading a Flow

A *Jet*[~][jet] *serves ranges and tails*[~][flow-reads]. A reader of the bucket needs no
server, nor any object but these:

1. Take `M` from the metadata of the *Jet's*[~][jet] latest
   *recovery anchor*[~][recovery-anchor], or zero if it has none.
2. LIST the *Flow's*[~][flow] *Analogue*[~][analogue], and read its
   *BulkOrders*[~][bulk-order] from *Milestone*[~][milestone] one for as long as each
   starts where the last ended. They reach at least the *Flow's*[~][flow] last event
   through `M`. Ignore any past a gap, which is an upload still under way.
3. Read the *Jet's*[~][jet] events after `M`, from its *Analogue*[~][analogue] and
   *Timeline*[~][timeline], and take from their deltaflows the *Flow's*[~][flow] events
   past those.

If an event after `M` is gone, a later backup has covered it: start again. The last
event's *Milestone*[~][milestone] and *update id*[~][update-id] are what a request that
builds on it names; the id is in its delta, or in the metadata of the
*BulkOrder*[~][bulk-order] that it ends. With a later `M`, a reader that kept its place needs only what
follows it.
