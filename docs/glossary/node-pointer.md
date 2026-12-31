[access-token]: <access-token.md>
[commit-marker]: <commit-marker.md>
[heap-protocol]: <../heap-protocol.md>
[node]: <node.md>
[node-height]: <node-height.md>
[revision]: <revision.md>

# Node pointer

What a client keeps to reach a *node*[~][node]: its *height*[~][node-height], version,
*access token*[~][access-token], and length, which make up its id, and the
*revision*[~][revision] that a reservation returned. As the *revision*[~][revision] is of one
allocation, a pointer never leads to a later *node*[~][node] of the same id.

Put pointers in the blob of the *CommitMarker*[~][commit-marker] or of the parent *node*[~][node]
that needs them, preferably encrypted, since they give access. *Resolve*[~][heap-protocol] them to
read what they point to.
