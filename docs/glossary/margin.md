[byte-coordinate]: <byte-coordinate.md>
[envbuf]: <envbuf.md>
[promotion-sign]: <promotion-sign.md>

# Margin

A skippable format `110` *EnvBuf*[~][envbuf], distinct from the `0xee` alignment
padding between an envelope's message and footer. Readers skip margins wherever
an envelope may appear, including after an entry's last envelope. They carry no
data, so digests, *byte coordinates*[~][byte-coordinate], and checksums exclude
them. Servers write none, except that each *PromotionSign*[~][promotion-sign] is
one empty margin.
