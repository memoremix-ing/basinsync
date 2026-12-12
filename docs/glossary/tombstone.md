[envbuf]: <envbuf.md>

# Tombstone

An immutable retired sequence position, holding the two bytes `0xdead`: below
the sixteen-byte *EnvBuf*[~][envbuf] floor, so never data. Any other object
that short at a sequence key is invalid. Tombstones occupy older positions as
exclusive lower bounds; they are not published data. Keep their keys and
retirement metadata.
