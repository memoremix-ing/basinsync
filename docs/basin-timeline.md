[auth-protocol]: <auth-protocol.md>
[basin]: <glossary/basin.md>
[basin-backup]: <basin-backup.md>
[basin-rows]: <basin-rows.md>
[causal-consistency]: <glossary/causal-consistency.md>
[commit-marker]: <glossary/commit-marker.md>
[conditional-read]: <glossary/conditional-read.md>
[conditional-write]: <glossary/conditional-write.md>
[context]: <glossary/context.md>
[delta-event]: <glossary/delta-event.md>
[deltaflow-protocol]: <deltaflow-protocol.md>
[diy/0zg2/261023-turso-reservoir-vfs]: <diy/0zg2/261023-turso-reservoir-vfs/README.md>
[envbuf]: <glossary/envbuf.md>
[epilogue-protocol]: <epilogue-protocol.md>
[flexbuffers]: <glossary/flexbuffers.md>
[flow]: <glossary/flow.md>
[follower-protocol]: <follower-protocol.md>
[kernel-compaction-protocol]: <kernel-compaction-protocol.md>
[lease-protocol]: <lease-protocol.md>
[lexidecimal]: <glossary/lexidecimal.md>
[margin]: <glossary/margin.md>
[message-schemas]: <message-schemas.md>
[milestone]: <glossary/milestone.md>
[node]: <glossary/node.md>
[object-keys]: <object-keys.md>
[publication]: <glossary/publication.md>
[range-manifest]: <glossary/range-manifest.md>
[recovery-anchor]: <glossary/recovery-anchor.md>
[sha384]: <glossary/sha384.md>
[strength]: <glossary/strength.md>
[timeline]: <glossary/timeline.md>
[tombstone]: <glossary/tombstone.md>
[turso-state]: <turso-state.md>
[viewpoint]: <glossary/viewpoint.md>

# Basin Timeline

The *Basin's*[~][basin] shared *Timeline*[~][timeline] records state changes using the
*Timeline object-key pattern*[~][object-keys]. *Milestones*[~][milestone] start at one and increase
without gaps; *Milestone*[~][milestone] zero has no *Timeline*[~][timeline] key. To catch up, including after
a positive write or status probe, first discover the latest *Basin*[~][basin] *recovery anchor*[~][recovery-anchor]
and ingest every subsequent *DeltaEvent*[~][delta-event]. Its
recorded *Milestone*[~][milestone] seeds exponential search for the tail. A running server
looks for the anchor too, on every catch-up, even where no server evicts yet: events
it covers may already be evicted. If it finds a *tombstone*[~][tombstone] where it needs an
event, there is *a later anchor*[~][kernel-compaction-protocol] by then. When its prefix is older than the anchor it may
load the anchor's snapshot instead of ingesting each event up to it, with the same result.
Encode complemented *Milestones*[~][milestone] as *Lexidecimal*[~][lexidecimal],
so newer entries sort first. Without a *CommitMarker*[~][commit-marker], LIST the
lowest key, which is the latest published, and replay from the beginning through
that *Milestone*[~][milestone].
A nonempty object under the *Timeline*[~][timeline] prefix whose key is not a
canonical complemented *Milestone*[~][milestone], among those recovery lists, is corruption; refuse to start. Leading *tombstones*[~][tombstone] occupy retired positions, not replayable
entries; recovery needs a snapshot covering them. An empty *Timeline*[~][timeline] expects *Milestone*[~][milestone] one.
Use *conditional reads*[~][conditional-read] for GETs and HEADs, including search probes.
Retry a read that fails, by transport error or HTTP 408, 429, or 5xx, up to
`BASINSYNC_READ_RETRY_LIMIT` (3) more times with exponential backoff from 100 ms; an
answer such as 404 or 412 is not a failure. A probe or catch-up read that
still fails, rather than finding the position absent, stops the server like a lost race.

Commitflow tuples begin with `Symbol.species`, using the
*FlexBuffers*[~][flexbuffers] extension encoding, and carry a `markers` map
keyed by *Flow*[~][flow] id.
Each entry contains decimal `viewpoint`, hexadecimal *SHA-384*[~][sha384] in
`sha384`, binary `blob`, *context*[~][context] as `Record<string, string>`, required `edges` (`[]` for an empty graph) containing derived child *node*[~][node] ids, `covers`, the decimal *Milestone*[~][milestone] of the *Flow*[~][flow] that it *covers*[~][lease-protocol], or `0`, and `leases`, the *strengths*[~][strength] of the weakest and the strongest *lease*[~][lease-protocol] of the *Flow*[~][flow] that its state relies on, one if they are the same, or null.
Write one commitflow tuple per accepted commit, with a single-entry `markers`
map; readers accept any grouping that keeps each *Flow's*[~][flow]
*Viewpoints*[~][viewpoint] in order. *Conditional creation*[~][conditional-write] of a
*DeltaEvent*[~][delta-event] at the next *Milestone*[~][milestone]
arbitrates competing writers. Concatenate zero or more *EnvBuf-wrapped*[~][envbuf]
commitflow, *deltaflow*[~][deltaflow-protocol], `sts/0/databasin/commitkernel`, or
*`commitauth`*[~][auth-protocol] tuples, one *`ingestrows`*[~][basin-rows] tuple, one
`sts/0/databasin/ingestturso` tuple, then a
*range manifest*[~][range-manifest]. Wrap that command feed in one nested
*EnvBuf*[~][envbuf] (`100`). Each tuple is its own
*FlexBuffers*[~][flexbuffers] document. The last two tuples say what the
event changes: as *rows*[~][basin-rows], and as the *state edits*[~][turso-state] of
Turso's pages. All requests wait for publication.

`commitkernel` carries the server-driven *Basin backup graph*[~][basin-backup]
as a *CommitMarker*[~][commit-marker] does: `blob` is that backup's root message,
byte for byte as its *Basin*[~][basin] *marker*[~][commit-marker] wraps it, and
`sha384` is its hexadecimal *SHA-384*[~][sha384]. Digest and compare those bytes;
never re-encode a decoded root, since *FlexBuffers*[~][flexbuffers] allows more
than one layout of the same map. Reservations use only the last two.

```ts
type CommitkernelCommand = Command<"sync.memoremix.com", "sts/0/databasin/commitkernel", {
  viewpoint: Decimal; sha384: Hex384;
  blob: Uint8Array;  // a BasinRoot message
}>;
```

```cddl
commitkernel-command = command<"sync.memoremix.com", "sts/0/databasin/commitkernel", {
  viewpoint: decimal, sha384: hex384, blob: bstr,  ; blob: a basin-root message
}>
```

Shared definitions such as `command` and `decimal`, and TypeScript ones such as
`Command` and `Decimal`, are in the *message schemas*[~][message-schemas].

At most two batches sit between preparation and publication. A batch
takes the oldest admitted commits and deltaflows in admission order, resubmissions included as
new requests, and closes at `BASINSYNC_BATCH_MAX` requests, 8 MiB of request data, or the
`BASINSYNC_BATCH_WAIT_MS` window, and its requests share one
*DeltaEvent*[~][delta-event]; admission holds two more full
batches, or 32 requests if that is more, and further requests wait to be admitted rather than being rejected. *Turso Reservoir VFS*[~][diy/0zg2/261023-turso-reservoir-vfs] gives the defaults.
Regardless of in-flight limits, publication must follow
*Milestone*[~][milestone] order to preserve *causal consistency*[~][causal-consistency].
Complete one *conditional PUT*[~][conditional-write] before starting the next;
acknowledge a batch only after it and all predecessors are *published*[~][publication].
Predecessor *digests*[~][sha384] cover the complete event *EnvBuf*[~][envbuf],
including its header, message, alignment padding, and footer, and no trailing
*margins*[~][margin].

`PUT /api/v0/epilogue` adds a `flow` string to the
*commit details*[~][epilogue-protocol] and validates against that
*Flow's*[~][flow] expected *Viewpoint*[~][viewpoint].
`GET /api/v0/epilogue/status?flow=<id>` returns the *common status response*[~][epilogue-protocol].
The `flow` query parameter is an ordinary URL-encoded string.
Mismatches use the *common response*[~][epilogue-protocol].

`BASINSYNC_STATUS_PROBE_MAX_AGE_MS` defaults to 3000; zero probes on every status
request. Reuse a successful probe or refresh across *Flows*[~][flow] within that
window, without extending it on cache hits. Recovery at startup is not a probe:
the first status request probes. Status still waits for pending local
uploads: it waits until every batch prepared before it is published. Servers
ingest other writers' events only from a drained pipeline, one whose prepared
batches are all published, answered or not, so prepared batches always extend the
materialized prefix. A server's materialized prefix, which status reports, includes
its own batch once that batch's PUT succeeds. Status takes no pipeline place. Writes always probe
independently of this allowance: before
preparing from a drained pipeline, probe the next *Milestone*[~][milestone] and catch up
only when it exists; the catch-up's last probe, finding the next position absent,
is the probe the batch relies on. Batches prepared behind an unpublished one need no probe;
the conditional PUT is the race guard. A server that loses
a *conditional write*[~][conditional-write] race fails its unpublished batches and
every queued request, including 409s and status requests still awaiting their
prefix, with 503 `stopped`, answers them, then exits unsuccessfully; batches already published keep
their success, and are answered with it before the exit (a batch with none
accepted counts as published once every earlier batch is), though a published
backup's root is left to *repair*[~][recovery-anchor]; restarting recovers it from
the *Timeline*[~][timeline]. A publication PUT that fails, or whose outcome is
unknown, fails the server the same way; its event may have been stored, and
restarting recovers it if so. A drained server probes first, so it loses only
races that begin between that probe and its PUT. A server with an
*iroh endpoint*[~][follower-protocol] does not stop for any of these: it repeats
what failed, and follows the winner of a lost race.
