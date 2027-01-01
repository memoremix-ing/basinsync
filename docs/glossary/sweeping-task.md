[flow]: <flow.md>
[lexidecimal]: <lexidecimal.md>
[retainer]: <retainer.md>
[viewpoint]: <viewpoint.md>

# Sweeping task

A queued request to release a *Flow*[~][flow] *Viewpoint's*[~][viewpoint]
`_a_` staging *retainer*[~][retainer] edges. Stored in `sweeping_tasks`, keyed by
`(flow, viewpoint)`, in *Lexidecimal*[~][lexidecimal] so that a *Flow's*[~][flow]
are in order, and indexed by its `prioritized` timestamp.
