---
prerequisites:
  - 0zg0/261222-rsocket-over-websockets
  - 0zg7/261118-shallow-basin-backup-nodes
---

[analogue]: <../../../glossary/analogue.md>
[basin]: <../../../glossary/basin.md>
[basin-backup]: <../../../basin-backup.md>
[basin-timeline]: <../../../basin-timeline.md>
[benchmark]: <benchmark/benchmark.md>
[bulk-order]: <../../../glossary/bulk-order.md>
[commit-marker]: <../../../glossary/commit-marker.md>
[deltaflow-protocol]: <../../../deltaflow-protocol.md>
[development]: <../../../development.md>
[diy/0zg4/261117-timeline-recovery-acceleration/0zg5/261117-creating-bulk-orders]: <../../0zg4/261117-timeline-recovery-acceleration/0zg5/261117-creating-bulk-orders/README.md>
[epilogue-protocol]: <../../../epilogue-protocol.md>
[etag]: <../../../glossary/etag.md>
[flow]: <../../../glossary/flow.md>
[milestone]: <../../../glossary/milestone.md>
[publication]: <../../../glossary/publication.md>
[rsocket]: <../../../glossary/rsocket.md>
[strength]: <../../../glossary/strength.md>
[timeline]: <../../../glossary/timeline.md>
[update-id]: <../../../glossary/update-id.md>

# Deltaflow

Over *RSocket*[~][rsocket], let clients atomically append blobs to one or more
*Flows*[~][flow], whose *Analogues*[~][analogue] hold each
*Flow's*[~][flow] events in gapless *BulkOrders*[~][bulk-order], from which clients
recover. Follow the *deltaflow protocol*[~][deltaflow-protocol].

1. Specify the protocol in Quint. A request appends to every *Flow*[~][flow] it
   names or to none; a *Flow's*[~][flow] events, and its *BulkOrders*[~][bulk-order],
   have no gaps or overlaps; no *BulkOrder*[~][bulk-order] splits a delta;
   a request built on one that failed never succeeds;
   success is answered only after *publication*[~][publication]; no
   *BulkOrder*[~][bulk-order] is uploaded that the *Timeline*[~][timeline] does not
   plan; and `commitkernel` follows the *BulkOrders*[~][bulk-order] it covers. Once clients
   stop, so do the events that plan and complete *BulkOrders*[~][bulk-order].
2. Accept *RSocket*[~][rsocket] connections as WebSockets at the HTTP API's address. First bound
   what clients can make the server hold: each connection's open streams and
   unfinished payloads, and the bytes of all their requests together. Refuse pages
   of origins that `BASINSYNC_WEBSOCKET_ORIGINS` does not list; the default lists none.
3. Take deltaflows into the *Basin's*[~][basin-timeline] batches, beside commits. Clients
   pipeline requests without awaiting
   replies. Requests have `leases` and a `strength`, which a later tutorial has a use for:
   check them in the order requests are prepared, answer with the *Flow's*[~][flow]
   *strength*[~][strength] in `latest`, and record both with every *BulkOrder*[~][bulk-order].
4. Refuse a commit whose *`covers`*[~][epilogue-protocol] is lower than the
   *marker's*[~][commit-marker] before it, or names an event that the *Flow*[~][flow] doesn't
   have, counting what was accepted earlier in the same batch.
5. Keep *recent events*[~][deltaflow-protocol] on disk on every server, and an index of them,
   through failed transactions, replay, backups, and recovery. *Measure*[~][benchmark] the
   index in a store of its own against journaling it among the *Basin's*[~][basin] rows. Make every
   *BulkOrder*[~][bulk-order] from those files instead of from memory or S3.
6. For each backup, index the
   *Flow*[~][flow] *BulkOrders*[~][bulk-order] it needs, upload them
   once that is *published*[~][publication], and record their *ETags*[~][etag]
   before `commitkernel`. End each between two deltas, once it reaches
   `BASINSYNC_BULK_TARGET_BYTES` or 8,192 events. Finish what an earlier server indexed. Do the same between
   backups for a *Flow*[~][flow] with much to index.
7. Replace the worker of *Creating BulkOrders*[~][diy/0zg4/261117-timeline-recovery-acceleration/0zg5/261117-creating-bulk-orders]:
   *plan the Basin's own*[~][basin-backup] in the same events.
8. Benchmark, then set the defaults. `BASINSYNC_BATCH_MAX` now defaults to 256, from these
   *measurements*[~][benchmark]. Vary it, the
   window, the number of pipelined batches, event size, *Flows*[~][flow] per request, and
   the requests each client leaves unanswered, with added S3 latency; compare
   throughput and acknowledgement latency with clients that await each reply, and with commits
   and reservations beside them.

Test racing clients and servers, wrong
*Milestones*[~][milestone] and *update ids*[~][update-id], `null` feeds against
stale servers, partial matches across *Flows*[~][flow], pipelined requests behind
a failed one, a commit and the first events of its *Flow*[~][flow] in one batch, *strengths*[~][strength]
and `leases` that are too low, `covers` at, below, and above that of the *marker*[~][commit-marker]
before, and of events that no *BulkOrder*[~][bulk-order] has yet, lost replies,
restart at every step of a backup, and
*BulkOrder*[~][bulk-order] uploads that fail or meet other bytes, and deltas longer than a
*BulkOrder's*[~][bulk-order] target. After each, a
reader with only the bucket finds every event of every *Flow*[~][flow]. Leave a server idle, and
check that its *Timeline*[~][timeline] stops growing. Run the
*development checks*[~][development].

Test clients that send only long requests, stop halfway through one, or take no
replies: memory stays bounded, and other clients' short requests go on.

Leave authentication, serving *Flow*[~][flow] *Analogues*[~][analogue] to readers,
merging small *BulkOrders*[~][bulk-order], and any *Flow*[~][flow]
*Timeline*[~][timeline] objects for later.
