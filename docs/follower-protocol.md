[api-key]: <glossary/api-key.md>
[auth-protocol]: <auth-protocol.md>
[authintent]: <glossary/authintent.md>
[basin]: <glossary/basin.md>
[basin-timeline]: <basin-timeline.md>
[causal-consistency]: <glossary/causal-consistency.md>
[conditional-read]: <glossary/conditional-read.md>
[conditional-write]: <glossary/conditional-write.md>
[delta-event]: <glossary/delta-event.md>
[envbuf]: <glossary/envbuf.md>
[epilogue-protocol]: <epilogue-protocol.md>
[flexbuffers]: <glossary/flexbuffers.md>
[flow]: <glossary/flow.md>
[flow-reads]: <flow-reads.md>
[follower]: <glossary/follower.md>
[iroh]: <glossary/iroh.md>
[jet]: <glossary/jet.md>
[jet-timeline]: <jet-timeline.md>
[kernelspace]: <glossary/kernelspace.md>
[leader]: <glossary/leader.md>
[message-schemas]: <message-schemas.md>
[milestone]: <glossary/milestone.md>
[object-keys]: <object-keys.md>
[publication]: <glossary/publication.md>
[recovery-anchor]: <glossary/recovery-anchor.md>
[reservoir]: <glossary/reservoir.md>
[revision]: <glossary/revision.md>
[timeline]: <glossary/timeline.md>
[turso-state]: <turso-state.md>

# Follower protocol

A server that loses a race follows the *leader*[~][leader] that beat it, over
*iroh*[~][iroh], instead of stopping. The *Basin*[~][basin] and the
*Jet*[~][jet] each lead or follow on their own.

The *Timeline*[~][timeline] stays the only authority. *Conditional
creation*[~][conditional-write] still decides every race, so a connection that is
lost, late, or to a former *leader*[~][leader] can cost time but never correctness.

## Endpoints

A server with `BASINSYNC_IROH_LISTEN`, a socket address, binds one
*iroh*[~][iroh] endpoint there with a new key each time it starts. Without it, the
server neither follows nor is followed, and stops on a lost race as in the
*Basin Timeline*[~][basin-timeline] and *Jet Timeline*[~][jet-timeline] protocols.
Where several servers share a bucket, give each one: without it, a *Jet*[~][jet] that
loses a race can't lead again until its server restarts, though its *Basin*[~][basin] may
come to need it.

Before publishing or dialling, write the endpoint's addresses to its
*endpoint object*[~][object-keys], replace it when they change, and delete it
on a clean exit:

```ts
type EndpointRecord = { addresses: [string, ...string[]] };  // IP:port, or a relay's URL
```

```cddl
endpoint-record = { addresses: [+ tstr] }  ; IP:port, or a relay's URL
```

The object is one bare *FlexBuffers*[~][flexbuffers] message. Addresses are those
the endpoint finds, or `BASINSYNC_IROH_ADVERTISE`, comma-separated, if set.
`BASINSYNC_IROH_RELAY` names a relay to use as well. By default use no relay, and
never a discovery service: the bucket is one.

A server that is killed can't delete its object. So before writing it, leave a note of
the endpoint and the bucket with the server's other *files*[~][turso-state], locked
until the object is deleted. A server that starts with the same folder deletes the
objects in its own bucket that unlocked notes name, then those notes. It keeps the
others, however old, for a server of their bucket or an operator to delete. An object may still outlive its
server, such as when the folder is lost too, so never take it to mean that the server
runs.

Nor does a missing one always mean that its server stopped: a copy of the folder has
unlocked notes of servers that run. While it is missing, others neither follow its server
nor let it follow them. So check about every 30 seconds that the server's own is there,
and write it again if not. Use a *conditional read*[~][conditional-read] with an
`If-Modified-Since` of its last modification, once known, as most checks then find it
unmodified.

Every *DeltaEvent*[~][delta-event] in a *KernelSpace*[~][kernelspace]
*Timeline*[~][timeline] names its server's endpoint:

```text
x-amz-meta-iroh-endpoint: <EndpointId, 64 lowercase hexadecimal digits>
```

Put nothing else about the endpoint there. A *status response's*[~][epilogue-protocol]
presigned URL can read a *Basin*[~][basin] event, and S3 returns its metadata.

A *leader*[~][leader] accepts a connection only if a
*conditional read*[~][conditional-read] finds the dialling `EndpointId`'s
*endpoint object*[~][object-keys], which only a server that can write the bucket
creates.

## Becoming a follower

A server that starts recovers, then asks the endpoint that the
*Timeline's*[~][timeline] latest event names for its updates. If the answer comes
within `BASINSYNC_LEADER_PING_MS` (500), the server follows it. Otherwise it leads
at once.

A server loses a *Reservoir*[~][reservoir] when another server's event is at the
*Milestone*[~][milestone] it tries to create, or at the next one when it probes
while drained. Then it:

1. stops preparing batches, backups, cleanup, and every other write;
2. answers what was already *published*[~][publication], and keeps the rest of its
   own clients' requests, in order, to forward: none of them can have been written;
3. answers its *followers'*[~][follower] other requests `null`, and ends their
   updates;
4. sends its *followers*[~][follower] to the endpoint that the event which beat it
   names, and follows that endpoint itself, as under "Redirection" below.

## Uncertain writes

A server with an endpoint doesn't stop when a *publication*[~][publication] fails
or its outcome is unknown. It repeats the same PUT, with the same bytes and
condition, backing off to at most 5 seconds, until it learns the outcome. If the
PUT is refused because an event is there, that event's metadata tells:
one naming the server's own endpoint is what an earlier attempt wrote, so the
server has *published*[~][publication] and stays *leader*[~][leader]. Any other
means that it lost. Likewise it keeps repeating reads that still fail after their
retries.

Until then the server is unhealthy. It keeps admitting requests up to its limit, and
holds them for either outcome. After `BASINSYNC_LEADER_TIMEOUT_MS` it also closes its
*followers'*[~][follower] connections and refuses new ones, so that one of them
that can reach the bucket may take over.

`GET /health` answers 200, or 503 while either *Reservoir*[~][reservoir] is
unhealthy, has stopped, or is following without a connection to a
*leader*[~][leader]. It speaks for the answering server, so it is never forwarded.

## Connection

The ALPN is `sync.memoremix.com/basin/0` or `sync.memoremix.com/jet/0`. The
*follower*[~][follower] opens every stream, and each carries a feed of tuples in
format `101` *EnvBufs*[~][envbuf], beginning with one that says what it is for.
Shared definitions such as `command` are in the *message schemas*[~][message-schemas].

```ts
type SubscribeCommand = Command<"sync.memoremix.com", "sts/0/databasin/subscribe", {}>;
type SubscribedCommand = Command<"sync.memoremix.com", "sts/0/databasin/subscribed", {
  milestone: Decimal;  // the leader's published prefix
}>;
type UpdateCommand = Command<"sync.memoremix.com", "sts/0/databasin/update", {
  milestone: Decimal; event: Uint8Array;  // a complete DeltaEvent
}>;
type RedirectCommand = Command<"sync.memoremix.com", "sts/0/databasin/redirect", {
  endpoint: string | null;  // the EndpointId that leads, if the sender knows
}>;
type ForwardCommand = Command<"sync.memoremix.com", "sts/0/databasin/forward", {
  method: string; target: string; type: string | null; key: Hex384 | null; body: Uint8Array;
}>;
type ForwardedCommand = Command<"sync.memoremix.com", "sts/0/databasin/forwarded", {
  response: null | { status: number; type: string | null; body: Uint8Array };
}>;
type ChannelCommand = Command<"sync.memoremix.com", "sts/0/databasin/channel", {
  key: Hex384 | null;
}>;
type RepliedCommand = Command<"sync.memoremix.com", "sts/0/databasin/replied", {
  reply: null | Uint8Array;  // a DeltaflowReply message
}>;
```

```cddl
subscribe-command = command<"sync.memoremix.com", "sts/0/databasin/subscribe", {}>
subscribed-command = command<"sync.memoremix.com", "sts/0/databasin/subscribed", {
  milestone: decimal,  ; the leader's published prefix
}>
update-command = command<"sync.memoremix.com", "sts/0/databasin/update", {
  milestone: decimal, event: bstr,  ; event: a complete DeltaEvent
}>
redirect-command = command<"sync.memoremix.com", "sts/0/databasin/redirect", {
  endpoint: tstr / null,  ; the EndpointId that leads, if the sender knows
}>
forward-command = command<"sync.memoremix.com", "sts/0/databasin/forward", {
  method: tstr, target: tstr, type: tstr / null, key: hex384 / null, body: bstr,
}>
forwarded-command = command<"sync.memoremix.com", "sts/0/databasin/forwarded", {
  response: { status: uint, type: tstr / null, body: bstr } / null,
}>
channel-command = command<"sync.memoremix.com", "sts/0/databasin/channel", {
  key: hex384 / null,
}>
replied-command = command<"sync.memoremix.com", "sts/0/databasin/replied", {
  reply: bstr / null,  ; reply: a deltaflow-reply message
}>
```

`type` is the `Content-Type`, and `key` the *digest*[~][auth-protocol] of the
*API key*[~][api-key] that the client presented, if any. It is as good as the key to a
*leader*[~][leader], and isn't what the bucket stores. A `null` answer says that the server isn't leading,
and promises that the request was not and will not be applied.

### Updates

The *leader*[~][leader] answers `subscribe` with `subscribed`, then with an
`update` for each later event, in order, once it is *published*[~][publication].
It never waits for a slow *follower*[~][follower], but leaves out events that one
has no room for. Subscribe to publications before reading the prefix to answer with,
so that no event falls between the two.

The *follower*[~][follower] collects updates while it brings its state to the
`subscribed` *Milestone*[~][milestone] from the bucket. One that has just lost first
discards its state, which may hold unpublished batches, and recovers as at startup.
It then applies the collected updates, and later ones as they arrive, with the
checks recovery makes. Take an event that is missing, or fails a check, from the
*Timeline*[~][timeline].

### Redirection

A *follower*[~][follower] keeps one connection, to the *leader*[~][leader], and none
to other *followers*[~][follower]. A server that isn't leading says who is:

- A *leader*[~][leader] that stops leading ends each updates stream with a `redirect`
  to the endpoint that the event which beat it names, or `null` if it is stopping.
  The *follower*[~][follower] then opens no more streams on that connection, and
  closes it once its requests are answered.
- A server that doesn't lead answers `subscribe` with a `redirect` to its own
  *leader*[~][leader], or `null` while it has none. The dialling server closes the
  connection.

Dial the endpoint named without asking the bucket first, as a server that has just
lost dials the one it lost to. If that server doesn't answer, after three redirects in
a row, or after `null`, go by the *Timeline's*[~][timeline] latest event. A redirect is
only advice: it may be out of date, and conditional creation still decides who leads.

### Requests

A *follower*[~][follower] forwards every API request, status included, and returns
the *leader's*[~][leader] answer. A *leader*[~][leader] serves nothing outside the
API to *followers*[~][follower]. A *Basin*[~][basin] request takes one stream: a
`forward`, then its `forwarded`. A *Jet*[~][jet] client's channel takes one: a
`channel`, then deltaflow tuples one way and a `replied` for each, in order,
the other; after one `null`, the rest are `null` too. The *leader*[~][leader] treats
them as its own clients', with the same limits, and the *follower*[~][follower]
grants its clients only the credit it can hold. It answers *reads of
Flows*[~][flow-reads] itself.

A *follower*[~][follower] of the *Jet*[~][jet] whose *Basin*[~][basin] leads pushes
*authintents*[~][authintent] over a stream of its own, which carries nothing else and
has no answer. A server that isn't leading ignores it.

The *follower*[~][follower] keeps a request answered `null` for the next
*leader*[~][leader], which may be itself. It never forwards one for another
*follower*[~][follower].

When a connection ends with a forwarded request unanswered, its outcome is
unknown. Send only status requests again; answer the others `stopped`, though the
server keeps serving, and a *Jet*[~][jet] accepts new channels.

A *Jet*[~][jet] looks up *Flow*[~][flow] *revisions*[~][revision] in its own
server's *Basin*[~][basin] state, whether that leads or follows, catching up from
the *Timeline*[~][timeline] before calling one missing.

## Taking over

A *follower*[~][follower] that loses its connection without a redirect reads the
latest event again, and dials the endpoint it names. If none answers for
`BASINSYNC_LEADER_TIMEOUT_MS` (10000), plus a random part of the same again so that
*followers*[~][follower] rarely act together, it catches up from the
*Timeline*[~][timeline]. If that brings a new event it starts over with the
endpoint named there. If that endpoint's *object*[~][object-keys] is gone, its server
stopped cleanly: wait only a random part of one second. Otherwise it leads: it repairs *anchors*[~][recovery-anchor]
and resumes background work as after a restart, and decides the requests it
holds. Until then it holds new requests, up to its admission limit.

It may be wrong about the *leader*[~][leader], which loses the next race and
follows in turn. If two servers reach the bucket but not each other, the lead can
pass between them once per timeout. Requests wait then, but none is lost or
applied twice, and *causal consistency*[~][causal-consistency] holds, because
every new *leader*[~][leader] has caught up first.
