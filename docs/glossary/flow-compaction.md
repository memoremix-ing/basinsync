[commit-marker]: <commit-marker.md>
[compaction-protocol]: <../compaction-protocol.md>
[delta-event]: <delta-event.md>
[epilogue-compaction]: <epilogue-compaction.md>
[flow]: <flow.md>
[kept-range]: <kept-range.md>
[node]: <node.md>
[viewpoint]: <viewpoint.md>

# Flow compaction

Discarding a *Flow's*[~][flow] history before one *Viewpoint's*[~][viewpoint]
*marker*[~][commit-marker]: earlier *markers*[~][epilogue-compaction], the
*events*[~][delta-event] that it covers, and the *nodes*[~][node] and leases that only they
needed, except *what branches still need*[~][kept-range]. The *compaction protocol*[~][compaction-protocol] gives the steps.
