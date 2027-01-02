---
prerequisites:
  - 0zg2/261023-turso-reservoir-vfs
---

[0004-backup-overhead]: <benchmark/0004-backup-overhead.md>
[basin]: <../../../glossary/basin.md>
[basin-backup]: <../../../basin-backup.md>
[basin-timeline]: <../../../basin-timeline.md>
[commit-marker]: <../../../glossary/commit-marker.md>
[conditional-write]: <../../../glossary/conditional-write.md>
[delta-event]: <../../../glossary/delta-event.md>
[development]: <../../../development.md>
[diy/0zg0/261022-shallow-epilogue-commits]: <../../0zg0/261022-shallow-epilogue-commits/README.md>
[diy/0zg2/261023-turso-reservoir-vfs]: <../../0zg2/261023-turso-reservoir-vfs/README.md>
[envbuf]: <../../../glossary/envbuf.md>
[epilogue]: <../../../glossary/epilogue.md>
[epilogue-compaction]: <../../../glossary/epilogue-compaction.md>
[flow]: <../../../glossary/flow.md>
[milestone]: <../../../glossary/milestone.md>
[prologue]: <../../../glossary/prologue.md>
[prologue-vacuuming]: <../../../glossary/prologue-vacuuming.md>
[range-get]: <../../../glossary/range-get.md>
[reservoir]: <../../../glossary/reservoir.md>
[sha384]: <../../../glossary/sha384.md>
[timeline]: <../../../glossary/timeline.md>
[timeline-eviction]: <../../../glossary/timeline-eviction.md>
[turso-state]: <../../../turso-state.md>
[viewpoint]: <../../../glossary/viewpoint.md>
[virtual-file-system]: <../../../glossary/virtual-file-system.md>

# Basin backup and recovery

*Basins*[~][basin] and *Flows*[~][flow] are *Reservoirs*[~][reservoir], each with
an *Epilogue*[~][epilogue], *Timeline (Chronologue)*[~][timeline], and
*Prologue*[~][prologue]. Give the *Basin*[~][basin] its own
*Epilogue*[~][epilogue]. Revisit *Prologues*[~][prologue] later.

With *Turso Reservoir VFS's*[~][diy/0zg2/261023-turso-reservoir-vfs] copy-on-write
*VFS*[~][virtual-file-system], pin a consistent, checkpointed
*Milestone*[~][milestone] through backup publication while request preparation
continues. Use the entire file that has every row as the raw
*EnvBuf message*[~][envbuf] of the *Basin*[~][basin]
*CommitMarker*[~][commit-marker]; follow the
*key and metadata contract*[~][basin-backup].

A separate worker first copies every *Flow*[~][flow] *CommitMarker*[~][commit-marker]
through that published *Milestone*[~][milestone] into its
*Epilogue*[~][epilogue], as in *Shallow epilogue commits*[~][diy/0zg0/261022-shallow-epilogue-commits]. Only then
publish the pinned backup at the next *Basin*[~][basin]
*Viewpoint*[~][viewpoint] using a single streamed *conditional PUT*[~][conditional-write]
with the complete enveloped object's content length. The raw database remains
one *message*[~][envbuf]; `u64` message-length support is pending work for the format.
Keep one active backup and coalesce pending targets. Bound independent
*Flow*[~][flow] copies to eight concurrent workers, preserving each
*Flow*[~][flow] sequence and completing each *Milestone*[~][milestone] before
copying the next. Client success still waits only for *Timeline*[~][timeline]
publication. For status `latest`, HEAD its known *Flow*[~][flow]
*Epilogue*[~][epilogue] key and verify length and *digest*[~][sha384] before using its
message-range URL; otherwise retain the *Timeline*[~][timeline]
*Range GET*[~][range-get]. A *marker's*[~][commit-marker] key is known once this server
copied it or recovered from a backup covering it. Test URL selection and copied contents directly.

To catch up before writing the *Timeline*[~][timeline], read the latest
*Basin*[~][basin] *Viewpoint*[~][viewpoint] and corresponding
*Milestone*[~][milestone]. When needed, load its snapshot into a file, and successfully ingest
all subsequent *DeltaEvents*[~][delta-event]. Use that
*Milestone*[~][milestone] as the exponential-search seed. With no backup, recover
from the beginning. Preserve ordered publication across the two-batch pipeline.
Writes from a drained pipeline always probe; for status, honor the
*probe freshness window*[~][basin-timeline]. Either way, probe the next
*Milestone*[~][milestone] first. Only when that successor exists, discover the latest
*Basin*[~][basin] backup and refresh, every time: catch-up must not rely on covered
events surviving, though *Timeline eviction*[~][timeline-eviction] comes later.

Test pinned-image equality against full replay, snapshot-plus-suffix
recovery, large and delayed uploads, concurrent backup workers, interrupted copies, lost
replies, corrupt backups, and servers that are killed beside others that share their
folder. Run the *development checks*[~][development] and
compare *background backup overhead*[~][0004-backup-overhead].

`BASINSYNC_SCRATCH_DIR` defaults to `.local/scratch`, and holds only files that a
server may lose; none reads what an earlier one left. Servers may share it, each
keeping its files in private subdirectories, locked while in use. A server that
starts deletes the subdirectories that nobody has locked, such as those of a killed
one.
`BASINSYNC_ENGINE` names the *engine*[~][turso-state] that has the server's rows: `turso`, the default,
`redb`, or `sqlite`. Any of them goes on from a backup of another.
`BASINSYNC_BACKUP_INTERVAL_MS` defaults to 1000, and the first periodic backup
waits one interval; zero disables background backups for comparisons. Export with bounded buffers
and stream uploads. *Epilogue compaction*[~][epilogue-compaction],
*Timeline eviction*[~][timeline-eviction], and
*Prologue vacuuming*[~][prologue-vacuuming] remain for later tutorials.
