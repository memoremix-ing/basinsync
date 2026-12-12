[basin]: <basin.md>
[commit-marker]: <commit-marker.md>
[epilogue]: <epilogue.md>
[epilogue-compaction]: <epilogue-compaction.md>
[flow]: <flow.md>
[lexidecimal]: <lexidecimal.md>
[margin]: <margin.md>
[milestone]: <milestone.md>
[node-promotion]: <node-promotion.md>
[object-keys]: <../object-keys.md>
[tombstone]: <tombstone.md>
[upstream]: <upstream.md>
[viewpoint]: <viewpoint.md>

# PromotionSign

The S3 complement of a *CommitMarker*[~][commit-marker], stored in the same
*Epilogue*[~][epilogue] using its uncomplemented *Lexidecimal*[~][lexidecimal]
*Viewpoint*[~][viewpoint]; see the *object-key patterns*[~][object-keys].
Its object is one empty *margin*[~][margin] (`110`), sixteen bytes, so a LIST
tells it apart from a *tombstone*[~][tombstone] by length. Its presence certifies that the entire graph has completed *promotion*[~][node-promotion],
including an empty graph. A *Flow's*[~][flow] sign does not wait for its marker to be
replicated into its *Epilogue*[~][epilogue]; a *Basin*[~][basin] sign requires the stored marker. Its `x-amz-meta-upstream` records the source
*upstream*[~][upstream] *Milestone*[~][milestone] as canonical decimal.
*Epilogue compaction*[~][epilogue-compaction] is expected to use a contiguous available prefix
of stored *marker*[~][commit-marker]/sign pairs. Compaction should DELETE signs while
*markers*[~][commit-marker] are tombstoned. LISTers validate corresponding
*markers*[~][commit-marker], deleting and skipping stale signs on demand to locate
the oldest available snapshot.
