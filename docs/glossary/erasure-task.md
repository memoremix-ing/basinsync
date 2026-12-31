[commit-marker]: <commit-marker.md>
[compaction-protocol]: <../compaction-protocol.md>
[delta-event]: <delta-event.md>
[flow]: <flow.md>
[flow-compaction]: <flow-compaction.md>
[flow-lock]: <flow-lock.md>
[kept-range]: <kept-range.md>
[viewpoint]: <viewpoint.md>

# Erasure task

A queued range of a *Flow's*[~][flow] *Viewpoints*[~][viewpoint] whose
*markers*[~][commit-marker] and *events*[~][delta-event] a worker is to
*erase*[~][compaction-protocol]. Stored in `erasure_tasks`, and indexed by its `prioritized`
timestamp. A *compaction*[~][flow-compaction] makes one for each stretch without a
*Flow lock*[~][flow-lock], and the end of the last *lock*[~][flow-lock] on a
*kept range*[~][kept-range] one for that.
