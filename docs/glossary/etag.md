[bulk-order]: <bulk-order.md>
[jet]: <jet.md>
[node]: <node.md>
[revision]: <revision.md>

# ETag

An opaque validator returned by object storage, cached in `userspace_nodes.etag` after verifying
object presence, and content length for a young object, and in a *Jet's*[~][jet]
`bulk_orders.etag` once a *BulkOrder*[~][bulk-order] is there. Identical uploads may share an ETag;
*revisions*[~][revision] distinguish allocations of the same *node*[~][node] id.
Provider and encryption settings can affect validators; do not assume MD5.
Changing only metadata may leave an ETag unchanged.
