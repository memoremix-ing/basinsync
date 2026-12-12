[commit-marker]: <commit-marker.md>
[epilogue-compaction]: <epilogue-compaction.md>
[etag]: <etag.md>
[object-keys]: <../object-keys.md>
[tombstone]: <tombstone.md>

# Conditional write

S3 `PutObject` with `If-None-Match: *` creates an object only when its key is
absent; 412 means another writer won. Sequence entries, including
*tombstones*[~][tombstone], are first-writer-wins and are never overwritten,
with one exception: *Epilogue compaction*[~][epilogue-compaction] replaces a
retired *CommitMarker*[~][commit-marker] with a *tombstone*[~][tombstone] using
`If-Match` on the marker's observed *ETag*[~][etag]. A zero-byte object at a
sequence key is an *invalid entry*[~][object-keys], never replaced.
