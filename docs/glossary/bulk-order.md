[analogue]: <analogue.md>
[bulk-manifest]: <bulk-manifest.md>
[byte-coordinate]: <byte-coordinate.md>
[compaction-protocol]: <../compaction-protocol.md>
[crc32c]: <crc32c.md>
[delta-event]: <delta-event.md>
[envbuf]: <envbuf.md>
[flow]: <flow.md>
[margin]: <margin.md>
[object-keys]: <../object-keys.md>
[update-id]: <update-id.md>

# BulkOrder

An *EnvBuf feed*[~][envbuf] in an *Analogue*[~][analogue]: complete, contiguous
*DeltaEvents*[~][delta-event], followed by a *BulkManifest*[~][bulk-manifest]
footer. Its *object key*[~][object-keys] carries
the event interval, exclusive end of the event bytes, and starting *Timeline byte coordinate*[~][byte-coordinate].

Omit any trailing *margins*[~][margin] after each *event's*[~][delta-event]
outer footer and copy its complete *EnvBuf*[~][envbuf] unchanged, preserving all bytes and digests.

S3 metadata records cumulative *CRC32C*[~][crc32c] at the order's start and
exclusive event end; footer bytes are excluded.
A *Flow's*[~][flow] order also ends with a whole delta, and has the lowercase hexadecimal
*update id*[~][update-id] of that one in `x-amz-meta-update-id`, unless a
*compaction*[~][compaction-protocol] shortened it at its end.
