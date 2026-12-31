[api-key]: <glossary/api-key.md>
[auth-protocol]: <auth-protocol.md>
[bulk-order]: <glossary/bulk-order.md>
[commit-marker]: <glossary/commit-marker.md>
[compaction-protocol]: <compaction-protocol.md>
[datashed]: <glossary/datashed.md>
[delta-event]: <glossary/delta-event.md>
[epilogue-protocol]: <epilogue-protocol.md>
[erasure-task]: <glossary/erasure-task.md>
[flow]: <glossary/flow.md>
[flow-branching]: <glossary/flow-branching.md>
[flow-lock]: <glossary/flow-lock.md>
[flow-reads]: <flow-reads.md>
[heap-protocol]: <heap-protocol.md>
[json0]: <glossary/json0.md>
[kept-range]: <glossary/kept-range.md>
[lease-protocol]: <lease-protocol.md>
[lexidecimal]: <glossary/lexidecimal.md>
[milestone]: <glossary/milestone.md>
[node]: <glossary/node.md>
[object-keys]: <object-keys.md>
[publication]: <glossary/publication.md>
[strength]: <glossary/strength.md>
[viewpoint]: <glossary/viewpoint.md>

# Branching protocol

*Branching*[~][flow-branching] makes a new *Flow*[~][flow], the *destination*, that goes on
from a point in the history of another, its *source*. Nothing is copied. Until the
destination has a *marker*[~][commit-marker] of its own, its readers read the source's
history, and a *lock*[~][flow-lock] keeps that from being *erased*[~][compaction-protocol].

The destination is otherwise a *Flow*[~][flow] like any other. Its
*Viewpoints*[~][viewpoint] and *Milestones*[~][milestone] both begin at one.

## Making a branch

`POST /api/v0/branches` takes `{ destination: string, source: string, milestone: bigint | null }`
as *JSON0*[~][json0]. It *needs*[~][auth-protocol] `reader` and `brancher` on the source, and
`writer` on the destination. This and every request below uses the
*common responses*[~][epilogue-protocol] with `timelines`.

The *Milestone*[~][milestone] is that of the last of the source's *events*[~][delta-event] to
go on from, zero for none, and null for its latest. Any will do, whether or not a
*marker*[~][commit-marker] or a *BulkOrder*[~][bulk-order] has it yet, unless it is
*erased*[~][compaction-protocol].

The request is decided when it is prepared, in one transaction:

1. Refuse a *Milestone*[~][milestone] after the source's last event, or one whose *base* is
   erased or going.
2. Insert the destination's row in `flows`, with its *origin*: the source and the
   *Milestone*[~][milestone]. Insert its *lock*[~][flow-lock] on that *Milestone*[~][milestone]
   of the source.
3. Give it the least *strength*[~][strength] that is no lower than the source's after that event, and
   above every lease in the *`leases`*[~][lease-protocol] of the base's *marker*[~][commit-marker]
   and of the source's events after that through the *Milestone*[~][milestone]. That is the strongest
   of those leases with a zero byte after it. One of 64 bytes has no room for that: drop any `ff` at
   its end instead, and add one to the last byte left; none is above 64 of those. If the source's *strength*[~][strength] there
   is no longer known, as the event is erased, take its *floor*[~][lease-protocol].

Answer 201 with `{ origin: Origin, strength: Uint8Array }` once that is *published*[~][publication]. The
destination may be appended to at once.

| Refusal | |
| --- | --- |
| 409 `flow_exists` | The destination exists |
| 404 `flow_not_found` | The source does not |
| 422 `compacted` | What it is to be read from is erased, or going |
| 422 `milestone_too_high` | The source has no such event yet; `latest` gives its last |

### The base

The *base* of a branch is the *Viewpoint*[~][viewpoint] of the source's last
*marker*[~][commit-marker] that covers no more than the branch's *Milestone*[~][milestone], or
zero while there is none. As `covers` never falls, a binary search of `marker_ranges` finds it.
Work it out whenever it is needed, and never store it. The source may still commit a later
*marker*[~][commit-marker] that covers no more than that *Milestone*[~][milestone], since a
*marker*[~][commit-marker] is often committed after events that it doesn't cover: the base is then
that one, which says the same with fewer events, and the older one is no longer kept for the
branch. The base is settled once a *marker*[~][commit-marker] covers more.

## Reading a branch

*Status*[~][epilogue-protocol] tells where a *Flow*[~][flow] came from:

```ts
type Origin = {
  source: string;
  milestone: bigint;
  base: bigint | null;  // its Viewpoint, or 0; null once the branch needs none
};
```

If its `latest` is null, a client makes up its state:

1. Load the source's *marker*[~][commit-marker] at the base with
   `GET /api/v0/epilogue/marker`. Without a base, start from nothing, or if the source is a branch
   too, make up its state in this way.
2. *Read*[~][flow-reads] the source's events after what that *marker*[~][commit-marker]
   covers, through the origin's *Milestone*[~][milestone].
3. *Read*[~][flow-reads] the destination's own, from one.

That needs `reader` on each *Flow*[~][flow] it reads. If any of it is refused as compacted, or
the *marker*[~][commit-marker] is gone, ask for the status again: the base has moved, or somewhere
on the way there is a *marker*[~][commit-marker] now.

The destination's first *marker*[~][commit-marker] says exactly what steps 1 and 2 give, with
a `covers` of zero. For each *node*[~][node] that its state needs, it has an edge, or states a
*lease*[~][lease-protocol] of the destination's own. The transaction
that commits it also deletes the *lock*[~][flow-lock], so what it retains never goes
unretained in between. Anyone who may write the destination can commit it, at any time; until
then the source keeps its history. As it is exact, a branch of a branch needs to lock only
its own source, whichever of the two gets its *marker*[~][commit-marker] first.

### Leases of a branch

A *lease*[~][lease-protocol] of the source never serves the destination. While the
*lock*[~][flow-lock] holds, stronger ones than the branch knows of may go, and once it ends, so do
those that were kept for it. That is why the destination starts stronger than any that its readers
know of: whoever sends the source's later deltas to the destination, `leases` and all, has them
refused as they arrive, not when a later *marker*[~][commit-marker] needs what is gone.

The destination may lease any *node*[~][node], inherited ones included, from the start, whether or
not it has a *marker*[~][commit-marker] yet. A *node*[~][node] that the inherited state refers to
needs no upload, only its *id*[~][heap-protocol], and *no lease*[~][lease-protocol] for an event to
refer to it. But it has to be retained by the first *marker*[~][commit-marker], which ends the
*lock*[~][flow-lock].

### Peers

Branches with the same source and *Milestone*[~][milestone] have the same first
*marker*[~][commit-marker], so one can commit what another already has.
`GET /api/v0/branches/peers?flow=<id>` lists, 100 at a time and by id, those others whose first
*marker*[~][commit-marker] is there and no *compaction*[~][compaction-protocol] has begun to
remove, as `{ peers: string[], next: string | null }`. It needs `reader` on that
*Flow*[~][flow], and leaves out any other that the *key*[~][api-key] may not read. Give `next`
as `after` for more: it is the last one listed, never one left out.

## Locks

`GET /api/v0/locks?flow=<target>` lists the *locks*[~][flow-lock] on a
*Flow*[~][flow], lowest *Milestone*[~][milestone] first, 100 at a time, with `next` and `after` as
above:

```ts
type Holder = [version: 0, kind: "flow", { flow: string }];
{ locks: {
  holder: Holder; milestone: bigint;
  base: bigint;     // the Viewpoint that the lock keeps for now, or 0
  created: string;  // RFC 3339
}[]; next: string | null }
```

It needs `admin` on the target.

A branch that never gets a *marker*[~][commit-marker] holds a range of its source's history for good, and
only that *marker*[~][commit-marker] ends its *lock*[~][flow-lock]. There is no request to
take a *lock*[~][flow-lock] away: the branch, and every branch of it without a
*marker*[~][commit-marker], could then no longer be recovered. An administrator who finds a
forgotten one here has it committed instead: make up its state as above and write its first
*marker*[~][commit-marker], with a *key*[~][api-key] that may read the source and write the
branch. An `admin` of the *Datashed*[~][datashed] may do both. If nobody can tell
what its state should be, all that is left is to delete the branch, after every branch of its
own; no request deletes a *Flow*[~][flow] yet.

## Compaction

A *lock*[~][flow-lock] keeps the history from its base's *marker*[~][commit-marker] to the next
one, and no more. *Rounds*[~][compaction-protocol] go past it, and leave that as a
*kept range*[~][kept-range], from which further branches may be made. An unsettled branch holds
nothing back either: its base is the source's latest *marker*[~][commit-marker], which no round
passes.

The transaction that deletes the last *lock*[~][flow-lock] in a *kept range*[~][kept-range] also
turns that into an *erasure task*[~][erasure-task].

## State

```sql
-- More columns of flows, all null unless it is a branch:
--   source TEXT, source_milestone TEXT, source_strength BLOB
CREATE INDEX flows_source ON flows (source, source_milestone, id);
CREATE TABLE flow_locks (
  holder TEXT PRIMARY KEY NOT NULL,
  target TEXT NOT NULL,
  milestone TEXT NOT NULL,
  created DATETIME NOT NULL
);
CREATE INDEX flow_locks_target ON flow_locks (target, milestone, holder);
```

`holder` has the *layout of a retainer*[~][object-keys]. *Milestones*[~][milestone] here are
positive *Lexidecimal*[~][lexidecimal], with zero as `0`. `source_strength` is what the
*Flow*[~][flow] started with, and has before its first event. An origin is kept for good, though its
source may have been compacted long since.
