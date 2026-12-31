[analogue]: <glossary/analogue.md>
[basin]: <glossary/basin.md>
[basin-backup]: <basin-backup.md>
[branching-protocol]: <branching-protocol.md>
[bulk-manifest]: <glossary/bulk-manifest.md>
[bulk-order]: <glossary/bulk-order.md>
[byte-coordinate]: <glossary/byte-coordinate.md>
[commit-marker]: <glossary/commit-marker.md>
[compaction-task]: <glossary/compaction-task.md>
[conditional-write]: <glossary/conditional-write.md>
[crc32c]: <glossary/crc32c.md>
[delta-event]: <glossary/delta-event.md>
[deltaflow-protocol]: <deltaflow-protocol.md>
[epilogue]: <glossary/epilogue.md>
[epilogue-compaction]: <glossary/epilogue-compaction.md>
[epilogue-protocol]: <epilogue-protocol.md>
[erasure-task]: <glossary/erasure-task.md>
[etag]: <glossary/etag.md>
[flow]: <glossary/flow.md>
[flow-compaction]: <glossary/flow-compaction.md>
[flow-lock]: <glossary/flow-lock.md>
[flow-reads]: <flow-reads.md>
[json0]: <glossary/json0.md>
[kept-range]: <glossary/kept-range.md>
[kernel-compaction-protocol]: <kernel-compaction-protocol.md>
[leader]: <glossary/leader.md>
[lease-protocol]: <lease-protocol.md>
[leasing-window]: <glossary/leasing-window.md>
[lexidecimal]: <glossary/lexidecimal.md>
[marking-task]: <glossary/marking-task.md>
[milestone]: <glossary/milestone.md>
[node]: <glossary/node.md>
[old-generation]: <glossary/old-generation.md>
[promotion-sign]: <glossary/promotion-sign.md>
[publication]: <glossary/publication.md>
[sweeping-task]: <glossary/sweeping-task.md>
[timeline]: <glossary/timeline.md>
[tombstone]: <glossary/tombstone.md>
[update-id]: <glossary/update-id.md>
[viewpoint]: <glossary/viewpoint.md>
[young-generation]: <glossary/young-generation.md>

# Compaction protocol

*Compacting a Flow*[~][flow-compaction] to a *Viewpoint*[~][viewpoint] discards what only
an earlier start would need: the *markers*[~][commit-marker] before it, the
*events*[~][delta-event] that its *marker*[~][commit-marker]
*covers*[~][lease-protocol], and the *nodes*[~][node] that nothing else retains. The
*Flow*[~][flow] then begins at that *marker*[~][commit-marker], apart from any
*ranges kept*[~][kept-range] for its *branches*[~][branching-protocol].

## Asking

`POST /api/v0/compactions` takes `{ flow: string, viewpoint: bigint }` as
*JSON0*[~][json0], and `GET /api/v0/compactions?flow=<id>` says how far it has come. Both
need `admin` on the *Flow*[~][flow], and use the
*common responses*[~][epilogue-protocol] with `timelines`:

```ts
{ compaction: {
  requested: bigint;  // the Viewpoint last asked for, or `viewpoint` if nothing is left to do
  viewpoint: bigint;  // the one that rounds have begun for, or 0
  finished: bigint;   // the last one for which nothing was left to erase, or 0
  kept: number;       // how many ranges before `viewpoint` are kept for branches
} }
```

`POST` answers 202 once the request is *published*[~][publication], decided as a commit is.
It answers 404 `flow_not_found`, 422 `viewpoint_too_high` with the *Flow's*[~][flow]
`latest` *Viewpoint*[~][viewpoint] for one past that, and 400 for one below one. A later
request replaces one that no round has begun for, so a lower
*Viewpoint*[~][viewpoint] takes it back. What a round has begun is always finished.

## Rounds

The *leader*[~][leader] works through the
*compaction tasks*[~][compaction-task], each in a round for the *Viewpoint*[~][viewpoint] `V`
asked for.
Let `C` be the *Milestone*[~][milestone] that its *marker*[~][commit-marker] covers. A server that takes a
round up knows only what is *published*[~][publication] or stored, so every step here and under
*Erasing* may be repeated.

1. Wait until all of this is so, and look again every few seconds:
   - no *sweeping*[~][sweeping-task] or *marking task*[~][marking-task] is left for `V` or
     before. Later ones don't matter, or a busy *Flow*[~][flow] would never be compacted;
   - the *marker*[~][commit-marker] at `V` is in the *Flow's*[~][flow]
     *Epilogue*[~][epilogue]. Copy it there *as a backup would*[~][basin-backup], since a
     quiet *Basin*[~][basin] may not make one for long;
   - *BulkOrders*[~][bulk-order] with *ETags*[~][etag] have every event through `C` that isn't
     erased. *Make them*[~][deltaflow-protocol] now if need be.
2. Work out the *Flow's*[~][flow] new *floor*[~][lease-protocol], and for each
   *Viewpoint*[~][viewpoint] `W` before `V`, from where the last round ended, that is the
   *base of a locked Milestone*[~][branching-protocol], the *band*[~][lease-protocol] of its
   *marker*[~][commit-marker] and events.
3. In one event, unless other *Viewpoints*[~][viewpoint] are locked by then:
   - put `V` and the floor in `flow_compactions`;
   - insert each such `W` in `kept_ranges`;
   - insert an *erasure task*[~][erasure-task] for each stretch of *Viewpoints*[~][viewpoint]
     between them, zero included.

   Erase nothing before this. Otherwise go back to step 2.

`kept_ranges` and *erasure tasks*[~][erasure-task] say which events they are about: those after
what the first *marker*[~][commit-marker] covers, or after zero for *Viewpoint*[~][viewpoint]
zero, through what the *marker*[~][commit-marker] at the next *Viewpoint*[~][viewpoint] covers.
Nothing else remembers that once those *markers*[~][commit-marker] are gone.

A *lock*[~][flow-lock] made later may be on any *Milestone*[~][milestone] of a *kept
range*[~][kept-range], from what its *marker*[~][commit-marker] covers up to, but not including, its
last event. Once none is left on one, delete it and insert an *erasure task*[~][erasure-task] for
it, in the same event as the last *lock's*[~][flow-lock] end.

## Erasing

Take the tasks in any order, and more than one at once if you like. For one whose events are those
after `A` through `B`:

1. If a *BulkOrder*[~][bulk-order] has events of the task and others, before them, after them, or
   both, upload a shorter one with each of those parts, as *any other*[~][conditional-write]: the same event bytes and
   *lists*[~][bulk-manifest] for them, with the
   *coordinate*[~][byte-coordinate] and *CRC32C*[~][crc32c] at its own start and end. The part that
   ends with the last event keeps its last *update id*[~][update-id]; any other has none, and an
   empty `update_id`. Each has a key of its own.
2. *Publish*[~][publication] one event that deletes the rows of every *BulkOrder*[~][bulk-order]
   that has an event of the task, inserts those of the shorter ones, with their
   *ETags*[~][etag], and raises `compacted` to `B` if it is lower. From then on a
   *read*[~][flow-reads] of those events is refused.
3. LIST the *Flow's*[~][flow] *Analogue*[~][analogue] from the position of `B` on, as far as the
   first *BulkOrder*[~][bulk-order] that ends at or before `A`, and DELETE every one with an
   *erased event*: one through `compacted` that no row has. Leave any other without a row: a
   shorter one from step 1 has none until step 2, which another *leader*[~][leader] may be at.
4. Take the task's *markers*[~][commit-marker], if any. *Replace each with a
   tombstone*[~][epilogue-compaction] and DELETE its *PromotionSign*[~][promotion-sign].
   Only then release its `_m_` edges, and delete its row in `marker_ranges` once it has none.
5. If no *erasure task*[~][erasure-task] of the *Flow*[~][flow] has events that can still be
   read, or *markers*[~][commit-marker] left, release the *leases*[~][leasing-window] below the
   *floor*[~][lease-protocol] and outside every *band*[~][lease-protocol], in bounded transactions
   that each check this again. Those events and *markers*[~][commit-marker] may rely on any of
   them, so the last of the tasks releases them for all. A round that
   keeps everything has none, so they wait for the end of a *lock*[~][flow-lock].
6. *Publish*[~][publication] that the task is done, by deleting its row. If the
   *Flow*[~][flow] has no other, `finished` becomes `viewpoint`.

A *node*[~][node] that loses its last edge is reclaimed as *any other*[~][sweeping-task],
but it may have been promoted. If so, DELETE its *old-generation*[~][old-generation] object as
well as its *young*[~][young-generation] one before removing its row.

## Readers

A URL that a *read*[~][flow-reads] gave out may find its object gone. Read again from the last
event received.

Whoever *reads the bucket*[~][deltaflow-protocol] alone starts from the *Flow's*[~][flow] latest
*marker*[~][commit-marker], after the
*Milestone*[~][milestone] in its `x-amz-meta-covers`. If a *BulkOrder*[~][bulk-order] it needs
is gone, it starts again. Two *BulkOrders*[~][bulk-order] may have the same events for a while,
and either will do. An earlier *marker*[~][commit-marker] that is no
*tombstone*[~][tombstone] is no better: what follows it may be erased, or about to be.

## Late uploads

An upload that a stopped or replaced *leader*[~][leader] had begun can still bring a deleted
*BulkOrder*[~][bulk-order] back. So LIST from the position of `compacted` on, to the end, and
DELETE every *BulkOrder*[~][bulk-order] with an erased event, once, without retrying:

- after each *sweeping task*[~][sweeping-task] of a *Flow*[~][flow] that has been compacted;
- `BASINSYNC_COMPACTION_RECHECK_MS` (3600000) after a *Flow's*[~][flow] last
  *erasure task*[~][erasure-task] is done, for one that has gone quiet.

## State

```sql
CREATE TABLE flow_compactions (
  flow TEXT PRIMARY KEY NOT NULL,
  viewpoint TEXT NOT NULL,            -- of the last round begun
  finished TEXT NOT NULL,             -- or 0
  floor BLOB NOT NULL                 -- the weakest strength a lease may have
);
CREATE TABLE compaction_tasks (
  flow TEXT PRIMARY KEY NOT NULL,
  viewpoint TEXT NOT NULL,            -- the one asked for
  prioritized DATETIME NOT NULL
);
CREATE INDEX compaction_tasks_prioritized ON compaction_tasks (prioritized, flow);
CREATE TABLE kept_ranges (
  flow TEXT NOT NULL,
  viewpoint TEXT NOT NULL,
  after TEXT NOT NULL,                -- the Milestone that its marker covers, or 0
  through TEXT NOT NULL,              -- and the next one's
  weakest BLOB,                       -- the band; both null if nothing in it relies on a lease
  strongest BLOB,
  PRIMARY KEY (flow, viewpoint)
);
CREATE TABLE erasure_tasks (
  flow TEXT NOT NULL,
  viewpoint TEXT NOT NULL,            -- the first
  until TEXT NOT NULL,                -- the one after the last
  after TEXT NOT NULL,
  through TEXT NOT NULL,
  prioritized DATETIME NOT NULL,
  PRIMARY KEY (flow, viewpoint)
);
CREATE INDEX erasure_tasks_prioritized ON erasure_tasks (prioritized, flow, viewpoint);
```

*Viewpoints*[~][viewpoint] and *Milestones*[~][milestone] here are positive
*Lexidecimal*[~][lexidecimal], with zero as `0`. Work on no task before its `prioritized` time.
Once a *Flow's*[~][flow] last *erasure task*[~][erasure-task] is done, set its
*compaction task*[~][compaction-task] to when the last LIST is due, or make one for that. After
that LIST, delete it, unless a later *Viewpoint*[~][viewpoint] is asked for.

`marker_ranges` also has the ends of each *marker's*[~][commit-marker] *`leases`*[~][lease-protocol],
in `weakest` and `strongest`.

`compacted` in a *Flow's*[~][flow] *own row*[~][deltaflow-protocol] comes with where its
*coordinate run*[~][byte-coordinate] and its *CRC32C*[~][crc32c] were there. The
*Flow's*[~][flow] next *BulkOrder*[~][bulk-order] starts there if none ends later.

## What is still there

Erased *events*[~][delta-event] and *markers*[~][commit-marker] stay in the
*Basin's*[~][basin] own *Timeline*[~][timeline] and
*Analogue*[~][analogue] until *those are compacted*[~][kernel-compaction-protocol] too, and a
bucket that keeps old versions keeps every object. Don't rely on this alone to erase something.
