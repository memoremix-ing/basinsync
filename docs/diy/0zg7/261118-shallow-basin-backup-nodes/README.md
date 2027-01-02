---
prerequisites:
  - 0zg6/261112-commit-marker-edges-with-node-promotion
  - 0zg4/261117-timeline-recovery-acceleration/0zg6/261117-recovering-from-bulk-orders
---

[access-token]: <../../../glossary/access-token.md>
[basin]: <../../../glossary/basin.md>
[basin-backup]: <../../../basin-backup.md>
[basin-timeline]: <../../../basin-timeline.md>
[bulk-order]: <../../../glossary/bulk-order.md>
[byte-coordinate]: <../../../glossary/byte-coordinate.md>
[commit-marker]: <../../../glossary/commit-marker.md>
[conditional-write]: <../../../glossary/conditional-write.md>
[development]: <../../../development.md>
[epilogue]: <../../../glossary/epilogue.md>
[etag]: <../../../glossary/etag.md>
[flow]: <../../../glossary/flow.md>
[heap]: <../../../glossary/heap.md>
[kernelspace]: <../../../glossary/kernelspace.md>
[lexidecimal]: <../../../glossary/lexidecimal.md>
[marking-task]: <../../../glossary/marking-task.md>
[milestone]: <../../../glossary/milestone.md>
[node]: <../../../glossary/node.md>
[node-promotion]: <../../../glossary/node-promotion.md>
[object-keys]: <../../../object-keys.md>
[old-generation]: <../../../glossary/old-generation.md>
[promotion-sign]: <../../../glossary/promotion-sign.md>
[recovery-anchor]: <../../../glossary/recovery-anchor.md>
[retainer]: <../../../glossary/retainer.md>
[revision]: <../../../glossary/revision.md>
[timeline]: <../../../glossary/timeline.md>
[turso-state]: <../../../turso-state.md>
[userspace]: <../../../glossary/userspace.md>
[viewpoint]: <../../../glossary/viewpoint.md>
[young-generation]: <../../../glossary/young-generation.md>

# Shallow Basin backup nodes

Keep server-driven *KernelSpace*[~][kernelspace] beside client-driven *UserSpace*[~][userspace], in the same
*store*[~][turso-state] and the same `ingestrows`, sharing one *Timeline*[~][timeline] publication. Its collections
have names that start with `kernel`.

If anything fails while an event is prepared, forget all of that event. Preserve the preceding prepared
prefix; published events are unaffected. Exercise failures at every step, without S3 recovery.

Create `kernelspace_nodes` and `kernelspace_edges` as
*UserSpace's*[~][userspace] corresponding tables, with the same composite edge
indexes, revision column, and `retainer < node` constraint. Add hexadecimal `sha384` to the
*node*[~][node] descriptor. Add:

```sql
CREATE TABLE kernel_state (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  next_viewpoint TEXT NOT NULL,
  activity TEXT NOT NULL
);
INSERT INTO kernel_state VALUES (1, '1', '0');
CREATE TABLE kernel_commits (
  viewpoint TEXT PRIMARY KEY NOT NULL,
  upstream TEXT NOT NULL,
  covered TEXT NOT NULL,
  sha384 TEXT NOT NULL
);
```

`next_viewpoint` and `activity` are decimal; `viewpoint`, `upstream`, and `covered` use
positive *Lexidecimal*[~][lexidecimal]. `kernel_state` tracks the next *Basin*[~][basin] *Viewpoint*[~][viewpoint]
and the last non-backup mutation's *Milestone*[~][milestone] (`activity`); every
event advances it except one of kernel reservations, `commitkernel`, or
`KernelSpace` marking, promotion, and task removal, so backup bookkeeping cannot
continually trigger new backups.

Each server runs one backup at a time, repair included: none runs while its last
backup awaits its root. Before each, it publishes every root that
its `kernel_commits` indexes but the *Epilogue*[~][epilogue] lacks, in
*Viewpoint*[~][viewpoint] order, whichever server made it. It then backs up only
while `activity` exceeds the covered *Milestone*[~][milestone] `M` of the latest
*recovery anchor*[~][recovery-anchor] it knows of: one it recovered from, found by a
catch-up's anchor discovery, or published itself, by repair too. A backup whose root is not yet
published does not count.
Recovery can always catch up from the *Timeline*[~][timeline], so a backup also
waits until that would cost enough: `BASINSYNC_BACKUP_MIN_BYTES` (64 MiB) of
*Timeline*[~][timeline] past `M`, by *byte coordinate*[~][byte-coordinate], or
`BASINSYNC_BACKUP_MIN_GETS` (64) GETs, counting one per *BulkOrder*[~][bulk-order]
the server knows covers events past `M` and one per later event. Zero for both
backs up on any activity. An opted-in final backup at shutdown ignores both.
It is a whole image, or *only what changed since the last*[~][basin-backup] as long as that is at most
`BASINSYNC_BACKUP_CHANGES_PERCENT` (25) of the image.

`kernel_commits`
indexes each *Viewpoint*[~][viewpoint] by its committing *Milestone*[~][milestone],
covered prefix, and hexadecimal root digest. Keep root messages only in a bounded
memory cache; recover misses from `commitkernel` on the *Timeline*[~][timeline]
or the published *Epilogue marker*[~][commit-marker].
The files of backups remain in *Heap*[~][heap] *nodes*[~][node].

The backup worker holds the version at published *Milestone*[~][milestone] `M`,
replicates covered *Flow*[~][flow] *markers*[~][commit-marker] as before, and writes its rows, or those that changed, to a file outside the
request handler. Generate a height-zero *node*[~][node] id, from a random token that is
then discarded, and a UUIDv4
*revision*[~][revision], then reserve it through the handler's internal queue, with the files that it shares with the backup before.
Persist descriptors and `_a_` staging *retainers*[~][retainer] in
*KernelSpace*[~][kernelspace]; never persist *access tokens*[~][access-token].

Await the reservation's publication before uploading the file to the
*Heap's young generation*[~][young-generation], using the *KernelSpace keys*[~][object-keys]
and single *conditional PUTs*[~][conditional-write]. HEAD the uploaded revision: a
young object must have the reserved length and checksum, but any object in the
*old generation*[~][old-generation] counts as present, whatever young holds. Then
request `commitkernel`: recheck its descriptor, staging edge, and the next
*Viewpoint*[~][viewpoint] (another worker's commit there means retrying next interval),
require the covered prefix to advance, cache its *ETag*[~][etag], replace the staging edge with an `_m_` *retainer*[~][retainer], advance
the *Viewpoint*[~][viewpoint], and index the root in one transaction.
Journal the rows and the command through the *Basin Timeline*[~][basin-timeline].

Publish the acknowledged root in the *Epilogue*[~][epilogue]; repair interrupted
publication using `kernel_commits` to locate the published command on restart. The *backup root*[~][basin-backup]
identifies the files and prefix `M`. Stream them to disk, lay what changed over the image, and replay from `M + 1`,
including its own reservations and `commitkernel`. Backup bookkeeping never
advances `activity`, so it alone never triggers another backup.

Queue a *marking task*[~][marking-task] for every `commitkernel` in the same
transaction, using the internal `basin` owner:

```sql
CREATE TABLE kernel_marking_tasks (
  flow TEXT NOT NULL,
  viewpoint TEXT NOT NULL,
  upstream TEXT NOT NULL,
  prioritized DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (flow, viewpoint)
);
CREATE INDEX kernel_marking_tasks_prioritized
  ON kernel_marking_tasks(prioritized, flow, viewpoint);
```

Here `viewpoint` and `upstream` use positive *Lexidecimal*[~][lexidecimal];
`upstream` identifies the committing *Milestone*[~][milestone], after `M`.
The backup worker performs bounded *marking*[~][marking-task] and
*promotion*[~][node-promotion] phases even when no new backup is needed.
Reuse the task, marking-batch, and object-I/O concurrency limits. These shallow
*nodes*[~][node] have no children: mark verified retained revisions, then consume
the `(promoted, marked)` queue. *Conditionally COPY*[~][conditional-write] to the
*old generation*[~][old-generation], preserving image checksums and source
*ETags*[~][etag]; confirm the destination before deleting young. Retry failures
without relaying images through the server.

Record `marked` and `promoted` through the internal handler. Once every
root is promoted and the *CommitMarker*[~][commit-marker] is stored, create and
confirm its *PromotionSign*[~][promotion-sign], with the task's committing
*Milestone*[~][milestone] as `upstream`; only then remove the task.
Promotion bookkeeping must not recursively create backups. Shutdown drains
already-started work; `BASINSYNC_BACKUP_ON_SHUTDOWN=true` opts into an additional
final backup and promotion pass. Keep the internal handler available until those
producers' updates are published.

Test the checksums of files, that those of a backup have what a new image would, replay, bounded marking,
failed and ambiguous COPYs, failed DELETEs and sign confirmation, interrupted
publication, prefix eviction, concurrent writers, restart, and foreground
progress during blocked uploads or COPYs. Run the *development checks*[~][development].
*KernelSpace*[~][kernelspace] reclamation follows later.
