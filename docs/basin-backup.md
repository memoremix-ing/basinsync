[analogue]: <glossary/analogue.md>
[auth-protocol]: <auth-protocol.md>
[basin]: <glossary/basin.md>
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
[turso]: <glossary/turso.md>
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
  version: string;         // Turso release and revision
  milestone: Decimal;      // covered Milestone M
  coordinate: Decimal;     // exclusive coordinate
  crc32c: HexCrc32c;       // cumulative CRC32C
  parent: Hex384;          // event SHA-384 at M
  databases: Record<"default.turso" | "kernel.turso", BackupNode> & { "auth.turso"?: BackupNode };
};
type BackupNode = { id: string; revision: string; length: number; sha384: Hex384 };
```

```cddl
basin-root = {
  version: tstr,           ; Turso release and revision
  milestone: decimal,      ; covered Milestone M
  coordinate: decimal,     ; exclusive coordinate
  crc32c: hex-crc32c,      ; cumulative CRC32C
  parent: hex384,          ; event SHA-384 at M
  databases: {
    "default.turso": backup-node, "kernel.turso": backup-node,
    ? "auth.turso": backup-node,  ; once it exists
  },
}
backup-node = { id: tstr, revision: tstr, length: uint, sha384: hex384 }
```

Shared definitions such as `command` and `decimal`, and TypeScript ones such as
`Command` and `Decimal`, are in the *message schemas*[~][message-schemas].

The database images are height-zero *KernelSpace*[~][kernelspace] *nodes*[~][node]
at the same prefix, though `auth.turso` may have *last changed*[~][auth-protocol]
before it. Their bytes decide which objects the server keeps, so verify their checksums and recorded *Milestones*[~][milestone] before exposing any; when one
generation's object does not match, use the other's. The root's *SHA-384*[~][sha384]
decides, not the length. When both generations answered and an image still does not
match, discard that set and try the next older anchor, or the *Timeline*[~][timeline]
alone once none is left: either recovers the same state while the events it needs
remain, and otherwise the server refuses to start. An image found in one generation
with the wrong bytes and absent from the other does not match. Never fall back after
a read that failed, or for an image absent from both, which a concurrent promotion
can make momentary: a reader can miss the old object before promotion's COPY lands, then the
young one after its DELETE. Read the old generation, then the young, then the old
again before calling an image absent. Restore all, then replay
from `M + 1`; the *marker's*[~][commit-marker] own reservation and commit events
follow `M`. Fetch immutable revisions from either generation using the
*object-key patterns*[~][object-keys].
The *Basin*[~][basin] marker's S3 metadata
binds its images to the recovery prefix; each image carries only `x-amz-meta-sha384`:

```text
x-amz-meta-milestone: <canonical decimal>
x-amz-meta-coordinate: <exclusive Timeline byte coordinate, canonical decimal>
x-amz-meta-crc32c: <cumulative coordinate-run CRC32C, eight lowercase hex digits>
x-amz-meta-event-sha384: <digest of DeltaEvent at that Milestone>
x-amz-meta-sha384: <digest of the root message, the marker's blob>
x-amz-meta-turso-version: <Turso release and revision>
```

Retain the *CRC32C*[~][crc32c] as the recovered prefix's accumulator.
Other digests are hexadecimal *SHA-384*[~][sha384]. Unwrap the raw *EnvBuf message*[~][envbuf], validate metadata and its checksum,
then validate the root's *Turso*[~][turso] version and recovery prefix.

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
*promotion*[~][node-promotion] of every database image and S3 confirmation of the
*PromotionSign*[~][promotion-sign]. Preserve image checksums through COPY.
A sign's `upstream` is the committing *Milestone*[~][milestone], which follows
the root's covered prefix `M`.

A *kernel compaction*[~][kernel-compaction-protocol] retires backups from the oldest on, up to
one that stays, and *evicts the Timeline*[~][timeline-eviction] through what that covers. A LIST of
*PromotionSigns*[~][promotion-sign] deletes and skips those whose *marker*[~][commit-marker] is a
*tombstone*[~][tombstone].

## BulkOrders of the Basin

Plan the *Basin's*[~][basin] own *BulkOrders*[~][bulk-order] as
*those of Flows*[~][deltaflow-protocol] are: insert a row, upload once that is
*published*[~][publication], then record the *ETag*[~][etag]. `kernel.turso` indexes them:

```sql
CREATE TABLE bulk_orders (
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
