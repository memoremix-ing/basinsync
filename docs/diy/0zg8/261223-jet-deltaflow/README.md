---
prerequisites:
  - 0zg0/261222-rsocket-over-websockets
  - 0zg7/261118-shallow-basin-backup-nodes
---

[analogue]: <../../../glossary/analogue.md>
[basin]: <../../../glossary/basin.md>
[benchmark]: <benchmark/benchmark.md>
[bulk-order]: <../../../glossary/bulk-order.md>
[development]: <../../../development.md>
[diy/0zg4/261117-timeline-recovery-acceleration/0zg6/261117-recovering-from-bulk-orders]: <../../0zg4/261117-timeline-recovery-acceleration/0zg6/261117-recovering-from-bulk-orders/README.md>
[epilogue]: <../../../glossary/epilogue.md>
[etag]: <../../../glossary/etag.md>
[flow]: <../../../glossary/flow.md>
[jet]: <../../../glossary/jet.md>
[jet-timeline]: <../../../jet-timeline.md>
[milestone]: <../../../glossary/milestone.md>
[publication]: <../../../glossary/publication.md>
[reservoir]: <../../../glossary/reservoir.md>
[rsocket]: <../../../glossary/rsocket.md>
[timeline]: <../../../glossary/timeline.md>
[update-id]: <../../../glossary/update-id.md>

# Jet deltaflow

Add the third *Reservoir*[~][reservoir], the *Jet*[~][jet]: over
*RSocket*[~][rsocket], clients atomically append blobs to one or more
*Flows*[~][flow], whose *Analogues*[~][analogue] are what it is for: they hold each
*Flow's*[~][flow] events in gapless *BulkOrders*[~][bulk-order], from which clients
recover. Follow the *Jet Timeline protocol*[~][jet-timeline].

1. Specify the protocol in Quint. A request appends to every *Flow*[~][flow] it
   names or to none; a *Flow's*[~][flow] events, and its *BulkOrders*[~][bulk-order],
   have no gaps or overlaps; no *BulkOrder*[~][bulk-order] splits a delta; every
   *published*[~][publication] event reaches one in the end, while some *Jet*[~][jet] can
   lead; a request built on one that failed never succeeds;
   success is answered only after *publication*[~][publication]; no
   *BulkOrder*[~][bulk-order] is uploaded that the *Timeline*[~][timeline] does not
   plan; and `commitkernel` follows the *BulkOrders*[~][bulk-order] it covers.
2. Listen for *RSocket*[~][rsocket] connections in the same server as the HTTP
   API, at `BASINSYNC_JET_LISTEN`; every server runs a *Jet*[~][jet]. First bound
   what clients can make the server hold: each connection's open streams and
   unfinished payloads, and the bytes of all their requests together. Refuse pages
   of origins that `BASINSYNC_JET_ORIGINS` does not list; the default lists none.
3. Give the *Jet*[~][jet] the *Basin's*[~][basin] two-batch pipeline and
   *Timeline*[~][timeline], with deltaflow in place of commitflow, and its own
   `default.turso` and `kernel.turso`. Clients pipeline requests without awaiting
   replies. Requests have a `weakness` and a `strength`, and `flows` a `strength`,
   which stays empty until a later tutorial checks them.
4. Give it the *Basin's*[~][basin] *Analogue*[~][analogue],
   *Epilogue*[~][epilogue] backups, and recovery. For each backup, index the
   *Flow*[~][flow] *BulkOrders*[~][bulk-order] it needs in `default.turso`, upload them
   once that is *published*[~][publication], and record their *ETags*[~][etag]
   before `commitkernel`. End each between two deltas, once it reaches
   `BASINSYNC_BULK_TARGET_BYTES` or 8,192 events. Finish what an earlier server indexed. Do the same between
   backups for a *Flow*[~][flow] with much to index, or something old.
   `BASINSYNC_JET_RECOVERY_MODE` defaults to `bidirectional`, with the choices of
   *Recovering from BulkOrders*[~][diy/0zg4/261117-timeline-recovery-acceleration/0zg6/261117-recovering-from-bulk-orders].
5. Benchmark, then set the defaults. `BASINSYNC_JET_BATCH_MAX` defaults to 256 and
   `BASINSYNC_JET_BATCH_WAIT_MS` to 2, from these *measurements*[~][benchmark]. Vary them, the
   number of pipelined batches, event size, *Flows*[~][flow] per request, and
   the requests each client leaves unanswered, with added S3 latency; compare
   throughput and acknowledgement latency with clients that await each reply.

The *Jet*[~][jet] otherwise shares the *Basin's*[~][basin] settings.

Test racing clients and servers, commits after a *Jet*[~][jet] stops, wrong
*Milestones*[~][milestone] and *update ids*[~][update-id], `null` feeds against
stale servers, partial matches across *Flows*[~][flow], pipelined requests behind
a failed one, lost replies, restart at every step of a backup, and
*BulkOrder*[~][bulk-order] uploads that fail or meet other bytes, deltas longer than a
*BulkOrder's*[~][bulk-order] target, and a quiet *Flow*[~][flow] whose last event gets a
*BulkOrder*[~][bulk-order] with no backup. After each, a
reader with only the bucket finds every event of every *Flow*[~][flow]. Run the
*development checks*[~][development].

Test clients that send only long requests, stop halfway through one, or take no
replies: memory stays bounded, and other clients' short requests go on.

Leave authentication, serving *Flow*[~][flow] *Analogues*[~][analogue] to readers,
merging small *BulkOrders*[~][bulk-order], and any *Flow*[~][flow]
*Timeline*[~][timeline] objects for later.
