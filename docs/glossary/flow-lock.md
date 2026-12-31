[branching-protocol]: <../branching-protocol.md>
[commit-marker]: <commit-marker.md>
[flow]: <flow.md>
[flow-branching]: <flow-branching.md>
[flow-compaction]: <flow-compaction.md>
[milestone]: <milestone.md>
[object-keys]: <../object-keys.md>

# Flow lock

What stops *compactions*[~][flow-compaction] of a *Flow*[~][flow], its *target*, from erasing
the events around one of its *Milestones*[~][milestone]. A *branch*[~][flow-branching] without a
*marker*[~][commit-marker] of its own *holds one*[~][branching-protocol] on the
*Flow*[~][flow] that it is read from. Stored in `flow_locks` by its holder, whose
*layout*[~][object-keys] leaves room for other kinds.
