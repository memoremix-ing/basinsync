[analogue]: <glossary/analogue.md>
[basin]: <glossary/basin.md>
[basin-backup]: <basin-backup.md>
[bulk-order]: <glossary/bulk-order.md>
[commit-marker]: <glossary/commit-marker.md>
[compaction-protocol]: <compaction-protocol.md>
[conditional-write]: <glossary/conditional-write.md>
[delta-event]: <glossary/delta-event.md>
[epilogue-compaction]: <glossary/epilogue-compaction.md>
[epilogue-protocol]: <epilogue-protocol.md>
[flow]: <glossary/flow.md>
[follower]: <glossary/follower.md>
[json0]: <glossary/json0.md>
[kernel-compaction]: <glossary/kernel-compaction.md>
[leader]: <glossary/leader.md>
[marking-task]: <glossary/marking-task.md>
[milestone]: <glossary/milestone.md>
[node]: <glossary/node.md>
[object-keys]: <object-keys.md>
[promotion-sign]: <glossary/promotion-sign.md>
[publication]: <glossary/publication.md>
[recovery-anchor]: <glossary/recovery-anchor.md>
[timeline]: <glossary/timeline.md>
[tombstone]: <glossary/tombstone.md>
[turso-state]: <turso-state.md>
[viewpoint]: <glossary/viewpoint.md>

# Kernel compaction protocol

*Compacting the Basin*[~][kernel-compaction] through a *Milestone*[~][milestone] discards what
only an older start than one of its *backups*[~][recovery-anchor] would need: the
*events*[~][delta-event] that this backup covers, the *BulkOrders*[~][bulk-order] with any of
them in its *Analogue*[~][analogue], and the backups before it. A *Flow*[~][flow] loses nothing by it: its
*markers*[~][commit-marker] and *BulkOrders*[~][bulk-order] have
*objects of their own*[~][object-keys] before a backup covers their events.

## Asking

`POST /api/v0/compactions/kernel` takes
`{ milestone: bigint | null }` as *JSON0*[~][json0], where `null`
is for all that is *published*[~][publication] by then, and
`GET /api/v0/compactions/kernel` says how far it has come. Both need `admin`
on `datashed:default`, and use the *common responses*[~][epilogue-protocol] with `timelines`:

```ts
{ compaction: {            // the Basin's Milestones, or 0
  requested: bigint;       // the highest asked for
  through: bigint;         // the last that the backup of the last round begun covers
  finished: bigint;        // and that of the last round finished
} }
```

`POST` answers 202 once the request is *published*[~][publication], and 422 `milestone_too_high` with
`latest` for a *Milestone*[~][milestone] that isn't there yet. A request can't be taken back, and
one no higher than an earlier one changes nothing.

## Rounds

The *leader*[~][leader] works in rounds until `through` reaches
`requested`. As in a *Flow's*[~][compaction-protocol], whoever takes one up knows only what is
*published*[~][publication] or stored, so every step may be repeated.

1. Take the first *backup*[~][recovery-anchor] that covers `requested`, at
   *Viewpoint*[~][viewpoint] `V` and *Milestone*[~][milestone] `M`. If there is none, make one at
   once, *however little there is to catch up on*[~][basin-backup] and even if periodic backups
   are off. Wait until no *marking task*[~][marking-task] is left for `V` or before. Then read
   its files, and go on only if they match its root; otherwise take the next backup, or make
   one.
2. *Publish*[~][publication] `M` as `through`, with `V`, in an event that also deletes the rows
   of `bulk_orders` through `M`. Delete nothing before this. As
   *a BulkOrder ends exactly there*[~][basin-backup], none has to be shortened.
3. LIST its *Analogue*[~][analogue] from the position of `M` on, and DELETE every
   *BulkOrder*[~][bulk-order] there.
4. LIST its *Timeline*[~][timeline] from the position of `M` on, back to where the last
   finished round went, and replace every *event*[~][delta-event] there with a
   *tombstone*[~][tombstone], in any order. Never DELETE one:
   a *leader*[~][leader] that stalled long ago would *create*[~][conditional-write] its own
   event in the empty place, and take it for *published*[~][publication].
5. Take its backups before `V`, oldest first, and
   *replace each root with a tombstone*[~][epilogue-compaction] and DELETE its
   *PromotionSign*[~][promotion-sign]. Only then release its `_m_` edges, and delete its row in
   `kernel_commits`.
6. DELETE both generations of every *node*[~][node] that has no edge left. A backup that failed may
   have left some too. A later backup *may share files*[~][basin-backup] with those that
   are gone, and its edges keep them. Keep their rows, as an upload or a copy that a
   stopped *leader*[~][leader] had begun can still bring any of them back.
7. *Publish*[~][publication] that the round is finished.

`BASINSYNC_COMPACTION_RECHECK_MS` after a round, repeat steps 3 and 6 once for such uploads, and
delete the rows of those *nodes*[~][node].

## Finding a tombstone

- A server that catches up or recovers, and finds one where it needs an
  *event*[~][delta-event], is behind a later backup: look for the latest one again, and go on from
  there. The same goes for a backup whose root or files are gone.
- A *leader*[~][leader] whose *conditional PUT*[~][conditional-write] is refused by one has lost,
  but can't tell to whom, nor whether an earlier attempt of its own had succeeded before the
  event was evicted. So its *followers'*[~][follower] and clients' requests in that event are
  answered `stopped` and not made again.
- A URL into an *event*[~][delta-event], which a *status response*[~][epilogue-protocol] gives
  until the *marker*[~][commit-marker] has an object of its own, no longer works. Ask again.

## State

```sql
CREATE TABLE kernel_compactions (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  requested TEXT NOT NULL,            -- decimal Milestones, or 0
  through TEXT NOT NULL,
  finished TEXT NOT NULL,
  viewpoint TEXT NOT NULL,            -- decimal, of the backup that covers `through`, or 0
  recheck DATETIME NOT NULL           -- when the last LIST is due, or empty
);
INSERT INTO kernel_compactions VALUES (1, '0', '0', '0', '0', '');
```

None of these events counts as activity, or each round would call for another periodic backup.

## Erasing something for good

An *event*[~][delta-event] or a *marker*[~][commit-marker] has a copy in its
*Flow's*[~][flow] own objects and others in the *Basin's*[~][basin], and both
*compactions*[~][compaction-protocol] have to pass it. A *Flow*[~][flow] always keeps one
*marker*[~][commit-marker], and every *event*[~][delta-event] after what that covers, so commit
one whose state no longer has it first.

1. Compact every *Flow*[~][flow] that has it, and wait until each of those is `finished`. It
   stays for as long as a range that has it is `kept` for a branch.
2. Only then compact the *Basin*[~][basin] with a `null` *Milestone*[~][milestone], and
   wait until that round is finished, and for the last LIST.

Even then a bucket that keeps old versions still has it, and so may the
*files*[~][turso-state] of a server that hasn't restarted since.
