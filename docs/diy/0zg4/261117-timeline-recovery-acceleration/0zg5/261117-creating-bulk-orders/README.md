---
prerequisites:
  - 0zg4/261117-timeline-recovery-acceleration
---

[analogue]: <../../../../../glossary/analogue.md>
[basin]: <../../../../../glossary/basin.md>
[benchmark]: <benchmark/benchmark.md>
[bulk-manifest]: <../../../../../glossary/bulk-manifest.md>
[bulk-order]: <../../../../../glossary/bulk-order.md>
[byte-coordinate]: <../../../../../glossary/byte-coordinate.md>
[conditional-write]: <../../../../../glossary/conditional-write.md>
[crc32c]: <../../../../../glossary/crc32c.md>
[development]: <../../../../../development.md>
[differential-event]: <../../../../../glossary/differential-event.md>
[envbuf]: <../../../../../glossary/envbuf.md>
[margin]: <../../../../../glossary/margin.md>
[object-keys]: <../../../../../object-keys.md>
[reservoir]: <../../../../../glossary/reservoir.md>
[timeline]: <../../../../../glossary/timeline.md>

# Creating BulkOrders

Give each *Reservoir*[~][reservoir] an *Analogue*[~][analogue]. Its *BulkOrders*[~][bulk-order]
concatenate complete *DifferentialEvents*[~][differential-event] from the
*Timeline*[~][timeline], retaining each *event's*[~][differential-event] nested *EnvBuf*[~][envbuf]. Follow
the *key layout*[~][object-keys]: complemented lower bounds sort descending,
then complemented exclusive upper bounds sort descending.

For the *Basin*[~][basin], hand published bytes to a background
worker through a bounded, nonblocking queue. Omit any trailing *margins*[~][margin]
after each *event's*[~][differential-event] outer footer and copy its outer
*EnvBuf*[~][envbuf] unchanged before concatenation, preserving every event byte and digest. On overflow or restart, fetch missing events
from the *Timeline*[~][timeline]; resume beyond contiguous existing orders.

Accumulate in memory. Upload after reaching at least 5 MiB of whole events or
30 seconds from the first buffered event; flush a partial order during shutdown.
Append the *BulkManifest*[~][bulk-manifest],
record the exclusive event end and starting *byte coordinate*[~][byte-coordinate] in the key, and the footer range and coordinate in metadata, and use one *conditional PUT*[~][conditional-write]; on losing, adopt the existing order if its event bytes match.
Concurrent workers may create overlapping intervals; adopt an existing identical
trimmed event sequence at the same key.
Publish cumulative *CRC32C*[~][crc32c] at the order's start and exclusive event end,
continuing the same *coordinate run*[~][byte-coordinate] across orders and restarts.
Worker failures retry independently of client acknowledgments.

`BASINSYNC_BULK_TARGET_BYTES` defaults to `5242880`;
`BASINSYNC_BULK_MAX_AGE_MS` defaults to `30000`, with zero disabling creation.
Disk-backed accumulation and multipart uploads remain for later work.

Test the two independent codecs, exclusive-end boundaries, exact trimmed bytes and preserved digests,
byte/age/shutdown flushing, queue overflow, trailing margins, competing workers,
and restart. Run the *development checks*[~][development].

See the *measurements*[~][benchmark].
