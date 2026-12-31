[api-key]: <glossary/api-key.md>
[auth-protocol]: <auth-protocol.md>
[bulk-manifest]: <glossary/bulk-manifest.md>
[bulk-order]: <glossary/bulk-order.md>
[commit-marker]: <glossary/commit-marker.md>
[compaction-protocol]: <compaction-protocol.md>
[conditional-read]: <glossary/conditional-read.md>
[delta-event]: <glossary/delta-event.md>
[deltaflow-protocol]: <deltaflow-protocol.md>
[etag]: <glossary/etag.md>
[flexbuffers]: <glossary/flexbuffers.md>
[flow]: <glossary/flow.md>
[follower]: <glossary/follower.md>
[grant]: <glossary/grant.md>
[kept-range]: <glossary/kept-range.md>
[leader]: <glossary/leader.md>
[message-schemas]: <message-schemas.md>
[milestone]: <glossary/milestone.md>
[publication]: <glossary/publication.md>
[range-get]: <glossary/range-get.md>
[rsocket]: <glossary/rsocket.md>
[strength]: <glossary/strength.md>

# Reading Flows

Clients read a *Flow's*[~][flow] *DeltaEvents*[~][delta-event]
over the connections they *append*[~][deltaflow-protocol] on: a range of them, or its tail as
it grows. The server sends recent events itself, and presigned URLs for those in
*BulkOrders*[~][bulk-order]. It never reads S3 for either.

## Request

Open an *RSocket*[~][rsocket] stream with one tuple, as a bare
*FlexBuffers*[~][flexbuffers] message in the request's data:

```ts
type ReadflowCommand = Command<"sync.memoremix.com", "sts/0/databasin/readflow", {
  flow: string;                         // already lowercase
  after: PositiveLexidecimal;           // the last Milestone the client has; 0zg0 for none
  through: PositiveLexidecimal | null;  // the last it wants; null for every one
  tail: boolean;                        // whether to wait for events still to come
}>;
```

```cddl
readflow-command = command<"sync.memoremix.com", "sts/0/databasin/readflow", {
  flow: tstr,                            ; already lowercase
  after: positive-lexidecimal,           ; the last Milestone the client has; 0zg0 for none
  through: positive-lexidecimal / null,  ; the last it wants; null for every one
  tail: bool,                            ; whether to wait for events still to come
}>
```

Shared definitions such as `command` are in the *message schemas*[~][message-schemas].
`through` is never below `after`, and each has at most 1,024 characters. The stream
completes after `through`; without `tail`, it also completes after the *Flow's*[~][flow]
last event.

## Replies

Each payload carries the events after its own `after`, which is where the last payload's
ended:

```ts
type ReadflowReply = {
  error: null | { code: string; message: string };
  after: PositiveLexidecimal;
  through: PositiveLexidecimal;  // the last event's Milestone; after for none
  events: Uint8Array | null;  // a feed of them
  link: null | { url: string; headers: { [name: string]: string } };  // or where it is
  latest: null | { milestone: PositiveLexidecimal; update: Uint8Array; strength: Uint8Array };
  timelines: { basin: { milestone: PositiveLexidecimal } };
};
```

```cddl
readflow-reply = {
  error: { code: tstr, message: tstr } / null,
  after: positive-lexidecimal,
  through: positive-lexidecimal,                      ; the last event's Milestone; after for none
  events: bstr / null,                                ; a feed of them
  link: { url: tstr, headers: { * tstr => tstr } } / null,  ; or where it is
  latest: { milestone: positive-lexidecimal, update: bstr, strength: bstr } / null,
  timelines: { basin: { milestone: positive-lexidecimal } },
}
```

An event's *Milestone*[~][milestone] is `after` plus its place among the events, from one.
`latest` is the *Flow's*[~][flow] last event, and its *strength*[~][strength], at `timelines.basin.milestone`, the
*published*[~][publication] prefix that the reply was made from; a client that has it is caught
up, and names that event and *strength*[~][strength] to append. Without events, `through`
is `after`, and `events` and `link` are null. The first reply
always comes, even so, before a tail waits, but then only from a prefix probed since the
request arrived.

GET a `link` with its `headers`, whose signatures cover them: a
*Range*[~][range-get] with exactly these events, and *`If-Match`*[~][conditional-read]
with the *BulkOrder's*[~][bulk-order] *ETag*[~][etag]. It expires after five minutes, after
which ask again from `after`, as also if the object is
*gone*[~][compaction-protocol]. A browser also needs the bucket to allow its origin.

Send a payload only when the client has credit for it, choosing its events then. So a slow
client delays no other, and one that falls far behind gets links instead of a backlog.
End a feed before it passes 1 MiB of events, unless its only
event is larger, and a link at the end of its *BulkOrder*[~][bulk-order] or at `through`.
Close a connection whose client takes nothing that waits for it for 30 seconds, and end with an
ERROR of `CANCELED` a read whose client grants it no credit for as long while there may be
something for it. A client that is ready again asks from the last event received.

An `error` ends the stream:

| `code` | Meaning |
| --- | --- |
| `malformed` | The request breaks a rule above |
| `unauthenticated`, `forbidden` | *Authorization*[~][auth-protocol] refuses it |
| `flow_not_found` | There is no such *Flow*[~][flow] |
| `compacted` | The event after `after` is *erased*[~][compaction-protocol]: load the *Flow's*[~][flow] latest *marker*[~][commit-marker], and read from what that covers |
| `conflict` | The *Flow's*[~][flow] last event, in `latest`, is before `after` |
| `internal` | The events could not be read |
| `stopped` | The server stopped, or can't tell whether it is up to date |

After `stopped`, or a lost connection, ask any server again from the last event received.

## What a reply may say

Any server answers from its own *published*[~][publication] state,
*followers*[~][follower] too, and takes a reply's events and the
*grants*[~][grant] it checks from the same prefix. It may be behind the
*leader*[~][leader], so it shows events and nothing more: never answer an error, or complete
a stream before `through`, except from a prefix probed since the request arrived.
`compacted` needs no probe, as it never stops being true.
A *range kept for a branch*[~][kept-range] may be read like any other, up to its end. So a client
that knows of an event finds it on every server, by asking for all there is or for that
event's *Milestone*[~][milestone].

Check the *API key*[~][api-key] and its *grants*[~][grant] again for each payload. A tail
ends with the refusal once a change to them is in effect or the key expires, in place of the
next payload, and shows no event from after the change. A URL already sent works until it expires.

## State

`manifest` in `bulk_orders` is the *BulkManifest*[~][bulk-manifest] that ends
each *BulkOrder*[~][bulk-order]. With it, the server turns *Milestones*[~][milestone]
into a byte range. Link only to a *BulkOrder*[~][bulk-order] with an *ETag*[~][etag].

Every other event is after the last one that a backup covers. Each server has those
*on disk*[~][deltaflow-protocol], and keeps them until every reader of a prefix that needs
them is done.

*Followers*[~][follower] and *leaders*[~][leader] alike have them after each event, so a tail
goes on through a change of *leader*[~][leader]. While a server can't reach the
*leader*[~][leader] or the bucket, its tails are only quiet; `/health` says why.
