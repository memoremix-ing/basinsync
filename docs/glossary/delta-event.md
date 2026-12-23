[byte-coordinate]: <byte-coordinate.md>
[crc32c]: <crc32c.md>
[envbuf]: <envbuf.md>
[flexbuffers]: <flexbuffers.md>
[flow]: <flow.md>
[jet]: <jet.md>
[margin]: <margin.md>
[milestone]: <milestone.md>
[range-manifest]: <range-manifest.md>
[reservoir]: <reservoir.md>
[timeline]: <timeline.md>

# DeltaEvent

A batch of *Reservoir*[~][reservoir] commands stored at one *Milestone*[~][milestone]
in its *Timeline*[~][timeline]. One nested *EnvBuf*[~][envbuf] (`100`) wraps its
command feed of *FlexBuffers*[~][flexbuffers] envelopes and final manifest.
Archives concatenate complete event envelopes, without any trailing
*margins*[~][margin] after their outer footers.

Its *range manifest*[~][range-manifest] records its starting *byte coordinate*[~][byte-coordinate].

S3 metadata records the cumulative *CRC32C*[~][crc32c] at its start and exclusive end.

A *Flow's*[~][flow] is also one nested *EnvBuf*[~][envbuf], but its client chooses
the message, which the *Jet*[~][jet] neither reads nor requires a manifest in.
