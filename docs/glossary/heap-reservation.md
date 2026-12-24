[context]: <context.md>
[flow]: <flow.md>
[heap]: <heap.md>
[node]: <node.md>
[retainer]: <retainer.md>
[userspace]: <userspace.md>
[viewpoint]: <viewpoint.md>

# Heap reservation

A staging *retainer*[~][retainer] edge from a *Flow's*[~][flow] next
*Viewpoint*[~][viewpoint] to a *node*[~][node], published before upload.
It stages data in *UserSpace's*[~][userspace] *Heap*[~][heap].

Only the commit at its *Viewpoint*[~][viewpoint] queues its release, so it lasts as long as
that *Viewpoint*[~][viewpoint] goes uncommitted.

It fixes the reserved content length, *context*[~][context], and child-id set.
