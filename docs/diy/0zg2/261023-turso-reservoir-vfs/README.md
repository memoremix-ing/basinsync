---
prerequisites:
  - 0zg1/261023-basin-timeline-race
---

[0003-commit-baseline]: <benchmark/0003-commit-baseline.md>
[0003-disk-shadow]: <benchmark/0003-disk-shadow.md>
[0003-s3-latency]: <benchmark/0003-s3-latency.md>
[0003-snapshot-readers]: <benchmark/0003-snapshot-readers.md>
[0003-wal-experiments]: <benchmark/0003-wal-experiments.md>
[0003-zset-experiments]: <benchmark/0003-zset-experiments.md>
[basin]: <../../../glossary/basin.md>
[basin-rows]: <../../../basin-rows.md>
[basin-timeline]: <../../../basin-timeline.md>
[commit-marker]: <../../../glossary/commit-marker.md>
[conditional-write]: <../../../glossary/conditional-write.md>
[delta-event]: <../../../glossary/delta-event.md>
[development]: <../../../development.md>
[diy/0zg1/261023-basin-timeline-race]: <../../0zg1/261023-basin-timeline-race/README.md>
[downstream]: <../../../glossary/downstream.md>
[durable-storage]: <../../../glossary/durable-storage.md>
[envbuf]: <../../../glossary/envbuf.md>
[epilogue]: <../../../glossary/epilogue.md>
[flexbuffers]: <../../../glossary/flexbuffers.md>
[flow]: <../../../glossary/flow.md>
[leader]: <../../../glossary/leader.md>
[lexidecimal]: <../../../glossary/lexidecimal.md>
[logical-frame]: <../../../glossary/logical-frame.md>
[milestone]: <../../../glossary/milestone.md>
[mvcc]: <../../../glossary/mvcc.md>
[object-keys]: <../../../object-keys.md>
[range-manifest]: <../../../glossary/range-manifest.md>
[revision]: <../../../glossary/revision.md>
[timeline]: <../../../glossary/timeline.md>
[turso]: <../../../glossary/turso.md>
[turso-state]: <../../../turso-state.md>
[upstream]: <../../../glossary/upstream.md>
[viewpoint]: <../../../glossary/viewpoint.md>
[virtual-file-system]: <../../../glossary/virtual-file-system.md>
[z-set]: <../../../glossary/z-set.md>

# Turso Reservoir VFS

Materialize the *Basin's*[~][basin] *Timeline*[~][timeline] in *Turso*[~][turso]
with 16 KiB pages, *MVCC*[~][mvcc], and portable logical changes, pinned and
configured as *Materialized state*[~][turso-state] describes. Store the applied *Milestone*[~][milestone] and each *Flow's*[~][flow]
latest committed *Viewpoint*[~][viewpoint] (not the next one it expects) as decimal text;
other servers recover these values from the images:

```sql
PRAGMA page_size = 16384;
PRAGMA journal_mode = mvcc;
CREATE TABLE basin (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  milestone TEXT NOT NULL
);
CREATE TABLE flows (
  id TEXT PRIMARY KEY NOT NULL,
  viewpoint TEXT NOT NULL,
  revision TEXT NOT NULL DEFAULT (uuid4_str()) CHECK (revision <> '')
);
CREATE TABLE marker_ranges (
  flow TEXT NOT NULL,
  downstream TEXT NOT NULL,
  upstream TEXT NOT NULL,
  blob_offset INTEGER NOT NULL CHECK (blob_offset >= 0),
  content_length INTEGER NOT NULL CHECK (content_length >= 0),
  sha384 TEXT NOT NULL,
  covers TEXT NOT NULL,
  PRIMARY KEY (flow, downstream)
);
CREATE INDEX marker_ranges_upstream ON marker_ranges(upstream);
INSERT INTO basin VALUES (1, '0');
```

The first successful commit, at *Viewpoint*[~][viewpoint] one, inserts the
*Flow's*[~][flow] row in `flows`. The transaction draws a random UUIDv4
*revision*[~][revision] from *Turso's*[~][turso] `uuid` extension. Later commits
update only `viewpoint`. Recovery restores the *revision*[~][revision] from the event's rows.
Include it in the *Flow object-key patterns*[~][object-keys].

Materialize *Basin Timeline race's*[~][diy/0zg1/261023-basin-timeline-race] blob locations in `marker_ranges`
in the commit transaction, along with what it covers. Its *upstream*[~][upstream] and
covered *Milestones*[~][milestone] and its *downstream*[~][downstream]
*Viewpoints*[~][viewpoint] use positive *Lexidecimal*[~][lexidecimal] text, with zero as `0`. Preserve locations for intermediate
*Viewpoints*[~][viewpoint] within a batch and verify indexed-location recovery.

Have each event say which *rows*[~][basin-rows] its transaction changed, by name, with what they were and are, so that no
engine's files are needed to follow the *Basin*[~][basin]:

1. Write *FlexBuffers*[~][flexbuffers] that share keys, lists of keys, and texts.
2. Give every table a collection, with ids that stay.
3. *Learn from the engine*[~][turso-state] which rows a transaction touched. Implement
   *DurableStorage*[~][durable-storage] by delegating to the engine and observing `log_tx`'s serialization
   callback for *logical frames*[~][logical-frame].
4. Take old rows from the version before the transaction, and new ones from the one after.
5. Keep the state's digest while leading and replaying.

A server refuses any schema but those that it was built with, though the format lets them change.

Keep the database *on disk*[~][turso-state], beneath a copy-on-write
*VFS*[~][virtual-file-system]. Pin a checkpointed
generation before the next transaction; retain overwritten pages on disk and
seal the next generation after its checkpoint. Independent SQL readers query
the pinned views while the primary advances, without rebuilding a shadow.
Release page history when readers finish. Take each event's old rows from these views, as the *Z-set*[~][z-set] experiment did; the
*snapshot-reader measurements*[~][0003-snapshot-readers] record the procedure.

Retain a private database in a preparation worker. Allow two batches from
preparation through publication, preparing the next while one ordered S3 upload
waits. Refresh at drained boundaries; pending *conditional writes*[~][conditional-write]
arbitrate *leadership*[~][leader]. Gather bounded requests, validate their
*Viewpoints*[~][viewpoint] in order, and materialize final row values in one
transaction. Preserve every *CommitMarker*[~][commit-marker] in ordered
*EnvBuf*[~][envbuf] chunks, each containing a *FlexBuffers*[~][flexbuffers]
tuple. Append one `ingestrows` command before the final
*range manifest*[~][range-manifest].

One *DeltaEvent*[~][delta-event] occupies one
*Milestone*[~][milestone], regardless of request count. Increasing in-flight
limits must preserve *causal publication order*[~][basin-timeline];
acknowledge all successful requests only after their event's
*conditional PUT*[~][conditional-write] succeeds. On failure or an ambiguous
reply, reject queued work and terminate. Status requests wait behind outstanding
uploads and report published state. Defer mismatch replies until the prefix used
to calculate their expected *Viewpoints*[~][viewpoint] is published too.

Defaults: at most 32 requests, a 2 ms collection window, and 8 MiB of combined
request data per batch. A request that would take a batch past that starts the
next one; a batch's first request always fits.
`BASINSYNC_BATCH_MAX` and `BASINSYNC_BATCH_WAIT_MS` tune count and waiting;
admission and the queue remain bounded, with room for two full batches beyond
the two pipeline places, and never fewer than 32 requests (64 at the default size).

Recover the complete history as in *Basin Timeline race*[~][diy/0zg1/261023-basin-timeline-race], applying
each event's rows to the database's file instead of rerunning commit SQL. Refuse an event that isn't the next, whose old rows
aren't what is there, whose rows aren't what its commands do, or that breaks another rule of the *format*[~][basin-rows].

Test that a server that replays has the rows of the one that led after each event, in every collection, over randomized histories, large counters,
large rows, rollback, ordered batches, races, delayed writes, lost replies, and restart recovery; that random changes of schemas among
edits of rows replay, undo, and add up to one change; that a reader of its own, in another language, comes to every
state; and that an event is refused for each rule that it breaks, and then has changed nothing. Run the
*development checks*[~][development]. The earlier
*baseline*[~][0003-commit-baseline] and *experiments*[~][0003-wal-experiments], some with an engine's pages in events, which only that engine can read,
record the procedure choices. *Weighted-row experiments*[~][0003-zset-experiments]
explore an additional reactive-query feed; *on-disk pipeline measurements*[~][0003-disk-shadow]
compare a full shadow with a persistent row cache.

A persistent snapshot catalog is pending. Compare serial and bounded preparation
with *added S3 latency*[~][0003-s3-latency]. Copying into *Flow*[~][flow]
*Epilogues*[~][epilogue] is deferred.
