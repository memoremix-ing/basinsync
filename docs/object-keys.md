[access-token]: <glossary/access-token.md>
[analogue]: <glossary/analogue.md>
[basin]: <glossary/basin.md>
[bulk-manifest]: <glossary/bulk-manifest.md>
[bulk-order]: <glossary/bulk-order.md>
[byte-coordinate]: <glossary/byte-coordinate.md>
[commit-marker]: <glossary/commit-marker.md>
[delta-event]: <glossary/delta-event.md>
[derived-subkey]: <glossary/derived-subkey.md>
[envbuf]: <glossary/envbuf.md>
[flow]: <glossary/flow.md>
[follower-protocol]: <follower-protocol.md>
[heap]: <glossary/heap.md>
[jet]: <glossary/jet.md>
[kernelspace]: <glossary/kernelspace.md>
[leasing-window]: <glossary/leasing-window.md>
[lexidecimal]: <glossary/lexidecimal.md>
[margin]: <glossary/margin.md>
[milestone]: <glossary/milestone.md>
[node]: <glossary/node.md>
[node-height]: <glossary/node-height.md>
[old-generation]: <glossary/old-generation.md>
[promotion-sign]: <glossary/promotion-sign.md>
[retainer]: <glossary/retainer.md>
[revision]: <glossary/revision.md>
[sha384]: <glossary/sha384.md>
[strength]: <glossary/strength.md>
[tombstone]: <glossary/tombstone.md>
[userspace]: <glossary/userspace.md>
[viewpoint]: <glossary/viewpoint.md>
[young-generation]: <glossary/young-generation.md>

# Object keys

All S3 key patterns, relative to the configured bucket:

| Object | Key |
| --- | --- |
| *Basin*[~][basin] *DeltaEvent*[~][delta-event] | `kernelspace/basin/timeline/${lex(~milestone)}` |
| *Basin*[~][basin] *Analogue*[~][analogue] *BulkOrder*[~][bulk-order] | `kernelspace/basin/analogue/${lex(~lowest)}/${lex(~highest)}/v0/${bulkmanifest_start}/${coordinate}` |
| *Basin*[~][basin] backup *CommitMarker*[~][commit-marker] | `kernelspace/basin/epilogue/${lex(~viewpoint)}` |
| *Basin*[~][basin] *PromotionSign*[~][promotion-sign] | `kernelspace/basin/epilogue/${lex(viewpoint)}` |
| *Basin*[~][basin] *Heap*[~][heap] *young-generation*[~][young-generation] *node*[~][node] | `kernelspace/basin/heap/young/${node_id}/${node_revision}` |
| *Basin*[~][basin] *Heap*[~][heap] *old-generation*[~][old-generation] *node*[~][node] | `kernelspace/basin/heap/old/${node_id}/${node_revision}` |
| *Jet*[~][jet] *DeltaEvent*[~][delta-event] | `kernelspace/jet/timeline/${lex(~milestone)}` |
| *Jet*[~][jet] *Analogue*[~][analogue] *BulkOrder*[~][bulk-order] | `kernelspace/jet/analogue/${lex(~lowest)}/${lex(~highest)}/v0/${bulkmanifest_start}/${coordinate}` |
| *Jet*[~][jet] backup *CommitMarker*[~][commit-marker] | `kernelspace/jet/epilogue/${lex(~viewpoint)}` |
| *Jet*[~][jet] *PromotionSign*[~][promotion-sign] | `kernelspace/jet/epilogue/${lex(viewpoint)}` |
| *Jet*[~][jet] *Heap*[~][heap] *young-generation*[~][young-generation] *node*[~][node] | `kernelspace/jet/heap/young/${node_id}/${node_revision}` |
| *Jet*[~][jet] *Heap*[~][heap] *old-generation*[~][old-generation] *node*[~][node] | `kernelspace/jet/heap/old/${node_id}/${node_revision}` |
| Server's *endpoint object*[~][follower-protocol] | `kernelspace/endpoints/${endpoint_id}` |
| *Flow*[~][flow] *CommitMarker*[~][commit-marker] | `userspace/flows/${flow}/${flow_revision}/epilogue/${lex(~viewpoint)}` |
| *Flow*[~][flow] *PromotionSign*[~][promotion-sign] | `userspace/flows/${flow}/${flow_revision}/epilogue/${lex(viewpoint)}` |
| *Flow*[~][flow] *Analogue*[~][analogue] *BulkOrder*[~][bulk-order] | `userspace/flows/${flow}/${flow_revision}/analogue/${lex(~lowest)}/${lex(~highest)}/v0/${bulkmanifest_start}/${coordinate}` |
| *UserSpace*[~][userspace] *Heap*[~][heap] *young-generation*[~][young-generation] *node*[~][node] | `userspace/heap/young/${node_id}/${node_revision}` |
| *UserSpace*[~][userspace] *Heap*[~][heap] *old-generation*[~][old-generation] *node*[~][node] | `userspace/heap/old/${node_id}/${node_revision}` |

`lex` is signed *Lexidecimal*[~][lexidecimal]; `~` is arbitrary-precision bitwise
complement. *Viewpoints*[~][viewpoint]
and *Milestones*[~][milestone] start at one.
*Revisions*[~][revision] are lowercase UUIDv4 strings. A *Flow's*[~][flow]
revision is assigned when it is created; each *node*[~][node] allocation gets a
new revision, shared across both generations. Object keys must fit S3's
1024-byte limit. `endpoint_id` is 64 lowercase hexadecimal digits.

## Flow ids

Accept 1–160 ASCII letters, digits, `.`, `_`, or `-`, excluding `.` and `..`.
Lowercase letters before identifying the *Flow*[~][flow]. Use this canonical id
directly, without hexadecimal or *Lexidecimal*[~][lexidecimal] encoding.
Reject `/` and every other character outside that subset.

## Node ids

```text
n-${lex(~height)}/v.${lex(version)}/t.${lex(token.length)}/d_${sha384(token)}
```

`height` is the *node height*[~][node-height]; `version` is currently zero.
`token.length` counts *access-token*[~][access-token] bytes. The *derived
subkey*[~][derived-subkey] is lowercase hexadecimal *SHA-384*[~][sha384]; never
persist the token itself.

## Database retainers

These are *retainer*[~][retainer] identifiers, not additional S3 objects:

```text
_a_${flow}/v.${lex(version)}/e.${lex(viewpoint)}   # staging area
_m_${flow}/v.${lex(version)}/e.${lex(viewpoint)}   # CommitMarker
_w_${flow}/v.${lex(version)}/s.${hex(strength)}    # leasing window
```

For *KernelSpace*[~][kernelspace], replace `${flow}` with the internal owner,
`basin` or `jet`. It has no *leasing windows*[~][leasing-window]. Lowercase hexadecimal
orders them as their *strengths*[~][strength] are.

An outgoing *node*[~][node] edge uses the parent's `node_id` as its
*retainer*[~][retainer]. Require `retainer < node`; `_a_`/`_m_`/`_w_` precede `n-`,
and complemented *heights*[~][node-height] order parents before children.

## Object bodies

Sequence objects are every *DeltaEvent*[~][delta-event],
*BulkOrder*[~][bulk-order], *CommitMarker*[~][commit-marker], and
*PromotionSign*[~][promotion-sign] above, in *KernelSpace*[~][kernelspace] and
*UserSpace*[~][userspace] alike, including *Basin*[~][basin] backup roots and
replicated markers. *DeltaEvents*[~][delta-event] each wrap a command
feed in one nested *EnvBuf*[~][envbuf] (`100`); *CommitMarkers*[~][commit-marker],
including database backups, wrap their blob in one raw message, so even an empty
blob has framing. A *PromotionSign*[~][promotion-sign] is one empty
*margin*[~][margin], and a *tombstone*[~][tombstone] the two bytes `0xdead`.
*Heap*[~][heap] objects stay opaque, including valid empty blobs.

A zero-byte object at a sequence key is an invalid entry: reserved for operators,
which may later use it, with metadata, to point servers at control-plane
configuration. A server that reads one where it expects an entry terminates
unsuccessfully.

*BulkOrder*[~][bulk-order] bounds are inclusive `lowest` and exclusive `highest`, with `lowest >= 1`.
*BulkOrders*[~][bulk-order] contain complete event envelopes and their own footer tuple.

`bulkmanifest_start` is the exclusive end of the event bytes and the starting
object offset of the *BulkManifest*[~][bulk-manifest]. `coordinate` is the events'
starting *Timeline byte coordinate*[~][byte-coordinate]; both are canonical decimal.
The manifest's representation and length do not enter the key.
