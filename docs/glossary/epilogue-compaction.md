[basin]: <basin.md>
[commit-marker]: <commit-marker.md>
[compaction-protocol]: <../compaction-protocol.md>
[conditional-write]: <conditional-write.md>
[datashed]: <datashed.md>
[epilogue]: <epilogue.md>
[etag]: <etag.md>
[flow]: <flow.md>
[kept-range]: <kept-range.md>
[kernel-compaction-protocol]: <../kernel-compaction-protocol.md>
[promotion-sign]: <promotion-sign.md>
[tombstone]: <tombstone.md>
[viewpoint]: <viewpoint.md>

# Epilogue compaction

Reclaim *CommitMarker*[~][commit-marker] payloads in an *Epilogue*[~][epilogue]
up to, but not through, a retained *Viewpoint*[~][viewpoint]: one whose marker stays
readable, with its *PromotionSign*[~][promotion-sign], at or before the latest published. A
*Flow's*[~][flow] administrator *chooses it*[~][compaction-protocol], and the
*Datashed's*[~][datashed] does *for the Basin*[~][kernel-compaction-protocol].

Compact the *Basin's*[~][basin] oldest first, so *tombstones*[~][tombstone] stay contiguous. A
*Flow's*[~][flow] may be compacted in any order, and leave those *kept for branches*[~][kept-range]. Replace each
*marker*[~][commit-marker] with one, using `If-Match` on its observed *ETag*[~][etag], or
*create*[~][conditional-write] one where there is no marker yet. Give it none of the marker's
metadata, only `x-amz-meta-compacted-at`, an RFC 3339 time. Then DELETE the
*PromotionSign*[~][promotion-sign].

A sign's publisher checks for a *tombstone*[~][tombstone] after its PUT, removing the sign
if compaction overtook it. LISTers validate the corresponding
*markers*[~][commit-marker], deleting and skipping signs for *tombstones*[~][tombstone] on demand
before selecting the oldest available snapshot.
