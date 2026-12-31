[context]: <context.md>
[flow]: <flow.md>
[heap]: <heap.md>
[leasing-window]: <leasing-window.md>
[node]: <node.md>
[retainer]: <retainer.md>
[userspace]: <userspace.md>
[viewpoint]: <viewpoint.md>

# Heap reservation

An edge to a *node*[~][node] from a *retainer*[~][retainer] that the client names, published
before upload: the staging area of a *Flow's*[~][flow] next *Viewpoint*[~][viewpoint], or a
*leasing window*[~][leasing-window]. It stages data in *UserSpace's*[~][userspace]
*Heap*[~][heap].

Only the commit at its *Viewpoint*[~][viewpoint] queues a staging edge's release, so it
lasts as long as that *Viewpoint*[~][viewpoint] goes uncommitted.

It fixes the reserved content length, *context*[~][context], and child-id set.
