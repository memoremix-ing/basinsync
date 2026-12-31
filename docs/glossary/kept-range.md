[commit-marker]: <commit-marker.md>
[compaction-protocol]: <../compaction-protocol.md>
[delta-event]: <delta-event.md>
[flow]: <flow.md>
[flow-lock]: <flow-lock.md>
[lease-protocol]: <../lease-protocol.md>
[milestone]: <milestone.md>
[viewpoint]: <viewpoint.md>

# Kept range

The *events*[~][delta-event] of a *Flow*[~][flow] from one *marker*[~][commit-marker] to
the next, and the first of the two *markers*[~][commit-marker], that a
*compaction*[~][compaction-protocol] went past without erasing, as a
*Flow lock*[~][flow-lock] is on one of its *Milestones*[~][milestone]. Stored in `kept_ranges`,
by the *marker's*[~][commit-marker] *Viewpoint*[~][viewpoint], with the band of
*leases*[~][lease-protocol] that the *marker*[~][commit-marker] and the events rely on.
