[flow]: <flow.md>
[lease-protocol]: <../lease-protocol.md>
[retainer]: <retainer.md>
[viewpoint]: <viewpoint.md>

# Sweeping task

A queued request to release what a *Flow*[~][flow] *Viewpoint*[~][viewpoint] no longer
needs: its `_a_` staging *retainer*[~][retainer] edges, then the
*leases*[~][lease-protocol] that its commit covers. Stored in `sweeping_tasks`, keyed by
`(flow, viewpoint)` and indexed by `prioritized`, the time it is next due.
