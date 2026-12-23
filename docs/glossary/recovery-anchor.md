[basin]: <basin.md>
[basin-backup]: <../basin-backup.md>
[bulk-order]: <bulk-order.md>
[commit-marker]: <commit-marker.md>
[delta-event]: <delta-event.md>
[epilogue]: <epilogue.md>
[flow]: <flow.md>
[jet]: <jet.md>
[milestone]: <milestone.md>
[publication]: <publication.md>
[timeline]: <timeline.md>
[timeline-eviction]: <timeline-eviction.md>
[viewpoint]: <viewpoint.md>

# Recovery anchor

A *Basin backup*[~][basin-backup] root *published*[~][publication] as a
*CommitMarker*[~][commit-marker] in the *Basin's*[~][basin] *Epilogue*[~][epilogue],
naming both database images and the *Milestone*[~][milestone] `M` they cover. A
backup counts only once its root is published. Its `commitkernel`
*DeltaEvent*[~][delta-event], published first, takes the next
*Basin*[~][basin] *Viewpoint*[~][viewpoint], where the root must then be published:
by the server that made the backup, or by repair: before starting a backup, and
after a restart, a server publishes every missing root that `kernel_commits`
indexes, in order, whichever server made it. A server that stops, even one
answering the backup's published event, leaves its root to that repair, so no later anchor is published past it. Recovery loads
the latest anchor and replays the *Timeline*[~][timeline] from `M + 1`; an anchor
permits *Timeline eviction*[~][timeline-eviction] through `M` once *Flow*[~][flow]
*markers*[~][commit-marker], or for a *Jet*[~][jet] the events in
*Flow*[~][flow] *BulkOrders*[~][bulk-order], are there.
