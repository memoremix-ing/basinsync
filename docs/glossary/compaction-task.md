[compaction-protocol]: <../compaction-protocol.md>
[flow]: <flow.md>
[flow-compaction]: <flow-compaction.md>
[viewpoint]: <viewpoint.md>

# Compaction task

A queued request to *compact*[~][flow-compaction] a *Flow*[~][flow] to a
*Viewpoint*[~][viewpoint]. Stored in `compaction_tasks`, one for each *Flow*[~][flow], and
indexed by its `prioritized` timestamp. It lasts until the last
*check for late uploads*[~][compaction-protocol].
