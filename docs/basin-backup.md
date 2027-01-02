[analogue]: <glossary/analogue.md>
[basin]: <glossary/basin.md>
[basin-rows]: <basin-rows.md>
[bulk-order]: <glossary/bulk-order.md>
[commit-marker]: <glossary/commit-marker.md>
[conditional-write]: <glossary/conditional-write.md>
[context]: <glossary/context.md>
[crc32c]: <glossary/crc32c.md>
[deltaflow-protocol]: <deltaflow-protocol.md>
[envbuf]: <glossary/envbuf.md>
[epilogue]: <glossary/epilogue.md>
[epilogue-compaction]: <glossary/epilogue-compaction.md>
[etag]: <glossary/etag.md>
[flexbuffers]: <glossary/flexbuffers.md>
[flow]: <glossary/flow.md>
[kernel-compaction-protocol]: <kernel-compaction-protocol.md>
[kernelspace]: <glossary/kernelspace.md>
[lease-protocol]: <lease-protocol.md>
[lexidecimal]: <glossary/lexidecimal.md>
[marking-task]: <glossary/marking-task.md>
[message-schemas]: <message-schemas.md>
[milestone]: <glossary/milestone.md>
[node]: <glossary/node.md>
[node-promotion]: <glossary/node-promotion.md>
[object-keys]: <object-keys.md>
[promotion-sign]: <glossary/promotion-sign.md>
[publication]: <glossary/publication.md>
[recovery-anchor]: <glossary/recovery-anchor.md>
[reservoir]: <glossary/reservoir.md>
[sha384]: <glossary/sha384.md>
[timeline]: <glossary/timeline.md>
[timeline-eviction]: <glossary/timeline-eviction.md>
[tombstone]: <glossary/tombstone.md>
[turso-state]: <turso-state.md>
[viewpoint]: <glossary/viewpoint.md>

# Basin backup and recovery

Keep *Reservoir*[~][reservoir] keyspaces separate using the shared
*object-key patterns*[~][object-keys].

Use *complemented Lexidecimal*[~][lexidecimal] positions for *markers*[~][commit-marker]
in both *Epilogues*[~][epilogue]; their *PromotionSigns*[~][promotion-sign] use
uncomplemented positions in those same namespaces. *Basin*[~][basin]
*Viewpoints*[~][viewpoint] count backups independently of *Milestones*[~][milestone].
A *Basin*[~][basin] root is a *FlexBuffers*[~][flexbuffers] message:

```ts
type BasinRoot = {
  milestone: Decimal;      // covered Milestone M
  coordinate: Decimal;     // exclusive coordinate
  crc32c: HexCrc32c;       // cumulative CRC32C
  parent: Hex384;          // event SHA-384 at M
  // By group: its rows at M as the last event that changed them states them, and that event.
  state: Record<string, { milestone: Decimal; sha384: Hex384 }>;
  // Every row as it was at some Milestone, by this engine and its version.
  image: { engine: string; milestone: Decimal; node: BackupNode };
  // What changed since, oldest first, each from where the last ends, until M.
  changes: { milestone: Decimal; node: BackupNode }[];
};
type BackupNode = { id: string; revision: string; length: number; sha384: Hex384 };
```

```cddl
basin-root = {
  milestone: decimal,      ; covered Milestone M
  coordinate: decimal,     ; exclusive coordinate
  crc32c: hex-crc32c,      ; cumulative CRC32C
  parent: hex384,          ; event SHA-384 at M
  state: { * tstr => { milestone: decimal, sha384: hex384 } },  ; by group: its rows at M, and who changed them last
  image: { engine: tstr, milestone: decimal, node: backup-node },  ; every row at some Milestone, and what wrote it
  changes: [* { milestone: decimal, node: backup-node }],  ; since, oldest first, each from where the last ends, until M
}
backup-node = { id: tstr, revision: tstr, length: uint, sha384: hex384 }
```

Shared definitions such as `command` and `decimal`, and TypeScript ones such as
`Command` and `Decimal`, are in the *message schemas*[~][message-schemas].

The image is the file of the *store that has all rows*[~][turso-state], and what changed since, as below, is in files that any engine can take. Each
file is a height-zero *KernelSpace*[~][kernelspace] *node*[~][node]. Their bytes
decide which objects the server keeps, so verify the checksum of each before using any, and the *Milestone*[~][milestone] and `state` of
what they come to before exposing that; when one
generation's object does not match, use the other's. The root's *SHA-384*[~][sha384]
decides, not the length. When both generations answered and a file still does not
match, try the next older anchor, or the *Timeline*[~][timeline]
alone once none is left: either recovers the same state while the events it needs
remain, and otherwise the server refuses to start. A file found in one generation
with the wrong bytes and absent from the other does not match. Never fall back after
a read that failed, or for one absent from both, which a concurrent promotion
can make momentary: a reader can miss the old object before promotion's COPY lands, then the
young one after its DELETE. Read the old generation, then the young, then the old
again before calling a file absent. Then replay
from `M + 1`; the *marker's*[~][commit-marker] own reservation and commit events
follow `M`. Fetch immutable revisions from either generation using the
*object-key patterns*[~][object-keys].
The *Basin*[~][basin] marker's S3 metadata
binds the backup to the recovery prefix; each file has metadata too, but only `x-amz-meta-sha384`:

```text
x-amz-meta-milestone: <canonical decimal>
x-amz-meta-coordinate: <exclusive Timeline byte coordinate, canonical decimal>
x-amz-meta-crc32c: <cumulative coordinate-run CRC32C, eight lowercase hex digits>
x-amz-meta-event-sha384: <digest of DeltaEvent at that Milestone>
x-amz-meta-sha384: <digest of the root message, the marker's blob>
x-amz-meta-engine: <that wrote the image, and its version>
```

Retain the *CRC32C*[~][crc32c] as the recovered prefix's accumulator.
Other digests are hexadecimal *SHA-384*[~][sha384]. Unwrap the raw *EnvBuf message*[~][envbuf], validate metadata and its checksum,
then validate the engine of the root's image and the recovery prefix. An image is for that engine alone, so refuse one that this server can't open. If it has that engine but uses another, have it *go on with that*[~][turso-state].

Before publishing a *Basin*[~][basin] *CommitMarker*[~][commit-marker], have each
*Flow's*[~][flow] *BulkOrders*[~][bulk-order] *hold its events*[~][deltaflow-protocol] through its
*Milestone*[~][milestone], and replicate
all *Flow*[~][flow] *markers*[~][commit-marker] through its
*Milestone*[~][milestone] into their *Epilogues*[~][epilogue]. Every
*Flow*[~][flow] *marker*[~][commit-marker] through a published anchor's
*Milestone*[~][milestone] is therefore already in its *Epilogue*[~][epilogue], so a
server that recovers from an anchor, or falls back to an older one, replicates only
the *markers*[~][commit-marker] after it, and serves the covered ones from their
*Epilogues*[~][epilogue], since the events that carried them may be gone. Use
*conditional creation*[~][conditional-write]; preserve *context*[~][context] metadata, add
`x-amz-meta-sha384` with the blob's hexadecimal *SHA-384*[~][sha384] and `x-amz-meta-covers`
with the decimal *Milestone*[~][milestone] it *covers*[~][lease-protocol], and verify existing
bytes, context, and `covers` on retry. A *tombstone*[~][tombstone] there means that the
*Flow*[~][flow] was *compacted*[~][epilogue-compaction] first: leave it.
Competing backup workers adopt the winning *Viewpoint*[~][viewpoint] and retry at
their next interval, keeping
backed-up *Milestones*[~][milestone] increasing: `commitkernel` names the next
*Basin*[~][basin] *Viewpoint*[~][viewpoint], chosen after repair, and is refused when
prepared if another commit took it or if its covered prefix does not pass the latest
accepted one's; a refused backup takes no
*Viewpoint*[~][viewpoint] and is never published; every accepted one is published at its own, by its server or by
*repair*[~][recovery-anchor] before any later backup or after a restart, so the
*Basin's*[~][basin] *Epilogue*[~][epilogue] stays gapless.

Queue *marking tasks*[~][marking-task] with `commitkernel`; retain them through
*promotion*[~][node-promotion] of all its files and S3 confirmation of the
*PromotionSign*[~][promotion-sign]. Preserve its checksum through COPY.
A sign's `upstream` is the committing *Milestone*[~][milestone], which follows
the root's covered prefix `M`.

A *kernel compaction*[~][kernel-compaction-protocol] retires backups from the oldest on, up to
one that stays, and *evicts the Timeline*[~][timeline-eviction] through what that covers. A LIST of
*PromotionSigns*[~][promotion-sign] deletes and skips those whose *marker*[~][commit-marker] is a
*tombstone*[~][tombstone].

## What changed since

A backup may share the files of the one before, and add only one: of the rows that events changed since. So backing up
often costs about as much as what changed, and not as much as all there is. Its root names every file, and
has an edge to each, so *no compaction*[~][kernel-compaction-protocol] deletes one while some backup needs it. To be built on, the one before has to be:

- **the latest** when this one is reserved. From then on, the reservation retains the files that they share.
- **one that this server made or loaded**, so that it knows the files are sound.
- **of its engine**, as the image otherwise has to be written anew anyway.

Make a whole image instead if an event since changed a schema, if someone calls for a backup since they can't read the last, or if the changes would
take more than `BASINSYNC_BACKUP_CHANGES_PERCENT` (25) of the image. With 0, every backup is an image.

Such a file has pieces one after another, each in an *EnvBuf*[~][envbuf] of its own, so that nobody needs all of it in memory. About
every 64 KB of rows, start another. Each is a map with `edits` alone, *as events have them*[~][basin-rows], but for what was there before:

- A row that is there has null before, and all of it after.
- One that is gone has its key alone before, and null after.

A row is in a file once, and the rows are in the order of their collections' ids and then their keys, across all pieces. So to lay a file over an image, write what it has over
what is there, and change the indexes to match. To merge files, take each row that any of them has, once, and write what it is now.

Merge, or a backup has ever more files. Call two of one size if they are between the same powers of four, and all below 16 KB of one. A new file takes in the last one for as long as that is
of a smaller size, and the last three if they are of its own. So at most three are of each size, and a row is written again at most once for each.

However few files it adds, count every row before a backup, and make none unless they are *those that the events state*[~][basin-rows].
Otherwise what has gone wrong in a server would be in every later one.

## BulkOrders of the Basin

Plan the *Basin's*[~][basin] own *BulkOrders*[~][bulk-order] as
*those of Flows*[~][deltaflow-protocol] are: insert a row, upload once that is
*published*[~][publication], then record the *ETag*[~][etag]. These index them:

```sql
CREATE TABLE kernel_bulk_orders (
  lowest TEXT PRIMARY KEY NOT NULL,
  highest TEXT NOT NULL,
  coordinate TEXT NOT NULL,
  bulkmanifest_start INTEGER NOT NULL CHECK (bulkmanifest_start > 0),
  base_crc32c TEXT NOT NULL,
  crc32c TEXT NOT NULL,
  etag TEXT NOT NULL DEFAULT ''
);
```

The columns are as those of *Flows*[~][deltaflow-protocol]. An order starts where the last one
ends, or after what the latest *recovery anchor*[~][recovery-anchor] covers if that is later, and
another starts once one reaches `BASINSYNC_BULK_TARGET_BYTES`.

Before a backup, plan one that ends exactly at the *Milestone*[~][milestone] it covers, in the same
events as those of *Flows*[~][flow], and wait for its *ETag*[~][etag]. Between backups, plan more
once the events after the last have reached that size, or once
the first of them that counts as *activity* is older than `BASINSYNC_BULK_MAX_AGE_MS`; zero
plans none at all. Planning and completing *BulkOrders*[~][bulk-order], of either kind, is
journaled in events too. Those never count as activity, or an idle server would go on archiving its
own bookkeeping forever. They go into the next one.

These rows say what to delete, not where to look: the newest are in the very events
that a recovery needs *BulkOrders*[~][bulk-order] for. So recovery LISTs the
*Analogue*[~][analogue], and takes what no order has yet from the *Timeline*[~][timeline].
