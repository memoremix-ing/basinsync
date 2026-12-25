[commit-marker]: <commit-marker.md>
[flow]: <flow.md>
[heap-reservation]: <heap-reservation.md>
[leasing-window]: <leasing-window.md>
[node]: <node.md>
[object-keys]: <../object-keys.md>
[viewpoint]: <viewpoint.md>

# Retainer

The source of an incoming edge to a *node*[~][node]: another `n-` *node*[~][node],
a *Flow*[~][flow] *Viewpoint's*[~][viewpoint] `_a_` staging area for
*reservations*[~][heap-reservation], its `_m_` *CommitMarker*[~][commit-marker], or a
*Flow's*[~][flow] `_w_` *leasing window*[~][leasing-window].
See the *retainer layouts*[~][object-keys].

Require `retainer < node`; `_a_`/`_m_`/`_w_` precede `n-`.
