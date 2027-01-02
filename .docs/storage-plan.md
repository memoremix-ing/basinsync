[api-key]: <../docs/glossary/api-key.md>
[backup-spike]: <https://github.com/jcmoore/basinsync/blob/backup-spike/spike/images/REPORT.md>
[basin-backup]: <../docs/basin-backup.md>
[basin-rows]: <../docs/basin-rows.md>
[basin-timeline]: <../docs/basin-timeline.md>
[bulk-order]: <../docs/glossary/bulk-order.md>
[cbor]: <https://www.rfc-editor.org/rfc/rfc8949>
[development]: <development.md>
[diy/0zgf/261230-test-suite-audit]: <diy/0zgf/261230-test-suite-audit/README.md>
[flexbuffers]: <../docs/glossary/flexbuffers.md>
[flow]: <../docs/glossary/flow.md>
[flow-branching]: <../docs/glossary/flow-branching.md>
[flow-compaction]: <../docs/glossary/flow-compaction.md>
[grant]: <../docs/glossary/grant.md>
[heap-protocol]: <../docs/heap-protocol.md>
[heap-reservation]: <../docs/glossary/heap-reservation.md>
[iceberg]: <https://iceberg.apache.org/spec/#schema-evolution>
[kernel-compaction]: <../docs/glossary/kernel-compaction.md>
[neutral-events]: <neutral-events.md>
[redb]: <https://docs.rs/redb>
[redb-fork]: <https://github.com/jcmoore/redb/tree/public-page-size>
[sqlite]: <https://www.sqlite.org/wal.html>
[storage-spike]: <https://github.com/jcmoore/basinsync/tree/storage-spike>
[tuple-layer]: <https://github.com/apple/foundationdb/blob/main/design/tuple.md>
[turso]: <../docs/glossary/turso.md>
[turso-state]: <../docs/turso-state.md>
[vortex]: <https://docs.vortex.dev>

# Plan: rows in S3, and engines to choose from

The order, the table of steps, and the rule at the end are agreed, as are FlexBuffers for edits, Iceberg's rules for schemas, pages of 16 KB
for every engine, and the format of events as a place to start. Details of the later steps are proposals, after more
*measurements*[~][backup-spike]. The *design note*[~][neutral-events] has the
reasons, and the *first spike*[~][storage-spike] the other measurements and the proofs that this starts from.

## What an event has

*Each event*[~][basin-timeline] says what it changes in one `ingestrows`, for all databases, where it had an engine's pages for each.
*Basin rows*[~][basin-rows] has the format. It differs from what was
proposed here in three ways:

- `state` is by group, `basin` and `auth`. Clients can read events with their markers, and one digest for everything would have let them
  test guesses about who has which grant.
- An old value that was the default is stated as such. That needs no symbol for "absent".
- A schema has no `last`: as no field ever leaves it, its highest id says the same.

It is *FlexBuffers*[~][flexbuffers], like the messages around it, and can be read in place. Names cost little if a writer shares what repeats:
each name is stored once in an event, and so is the list of names that rows of one shape have, and each text. The same
1,410 events, their edits alone:

| | MB | With zstd-3 |
| --- | --- | --- |
| **Names, all of those shared** | 10.3 | 5.0 |
| Names, only keys shared, as the Rust crate does now | 16.7 | 5.3 |
| Names, nothing shared | 19.6 | 4.2 |
| Numbers for names, texts shared | 9.9 | 4.8 |
| A layout of our own, as first planned | 12.6 | |
| *CBOR*[~][cbor], numbers for names | 12.9 | 3.3 |

The crate `flexbuffers` for Rust doesn't share texts or lists of names, so there is a writer of ours that does. Readers take any layout.

How large whole events are, with their commands:

| | MB |
| --- | --- |
| With pages, as before | 776 |
| of which pages | 730 |
| Without them, so with only Turso's logical log | 46 |
| As rows, old and new, with names | about 26 |

So dropping the pages gives nearly all of it. About 16 MB are commands, which stay as they are. (The last is a sum, not a
measurement. A text that is in both a command and a row could be shared too, which isn't counted.)

## How a schema changes

*Iceberg's*[~][iceberg] rules for schemas, which *Basin rows*[~][basin-rows] lists, let rows that were written under an old schema stay as they are.
A change of schema can come in any event, in the middle of others and beside edits of rows. Whoever replays, adds up, undoes, or checks events needs only
what they say. That code has no names of basinsync's tables in it, and an example for *Flows*[~][neutral-events] can use the same format.

| Change | What an event has |
| --- | --- |
| Add a field, a collection, or an index; rename; drop | `schema` only. Each server builds a new index for itself |
| Another type, a field split in two, computed values | A new field, then edits that fill it, in one event or over many, among other traffic. Then drop the old one |
| Another key | A new collection, filled in the same way |

Rows can be edited without knowing them, but commands can't be decided so. So a row says by which `rules` commands are decided
now, and the oldest rules that may still decide beside them:

- **Forwards:** first replace the servers with ones that know the old rules and the new. Only then does the leader publish
  the change, once an operator asks. A follower that doesn't know the new rules goes on applying rows and checking digests, but
  can't check decisions. If its own are older than the oldest allowed, it neither leads nor answers reads from its rows.
- **Backwards:** the reverse change is another event forwards. Nothing in the Timeline is rewritten. It must come before
  what it needs is removed.
- **Replay of old events:** a server decides again only those whose `rules` it has, and applies the others by their rows.

Random streams in which schemas and rows change together, with names that come back, replay, undo, and add up. That covers neither `rules`, nor
indexes, nor what each engine does about a change: servers refuse any schema but their own so far.

Before 0.1.0, basinsync's own changes of tables still need no migration, those below included. What is tested is that they could have one.

## What changes in the tables

- Every Viewpoint and Milestone in a key or index is positive Lexidecimal, with zero as `0`. `sweeping_tasks` and
  `marking_tasks` had decimals, whose order isn't that of the numbers.
- A BulkOrder's manifest has a table of its own, so that recording an ETag doesn't write 17 KB again.
- Revisions and times are values in the edit. Replay makes none.

Only servers may read `ingestrows`, since it has what verifies keys: no feed or Flow read includes it. An event with a client's marker, which a presigned URL may show whole, has nothing of keys or grants in it, and the client suites check that.

## What a backup has

An *image* is the file of one store: pages, indexes, and free space, readable only by its engine. A
*backup*[~][basin-backup] is the whole recovery point: a root message in the Basin's Epilogue, which names one image, and what changed since it, for every row at one Milestone.

Only an image lets a server answer as soon however large the Basin is. Loading every row took 1.0 s, and 8.9 s with 8 times the rows, where the first lookup
in redb's file took 0.2 s with either.

A backup needn't be an image of its own moment, though. A server that recovers has events to replay anyway, so changes to lay over an image are nothing new to it.
Two ways were measured, on redb with pages of 16 KB:

- **Shared pages:** each backup uploads the pages that changed, and a tree that says where each page is. An image is then in many objects.
- **A whole image now and then, and what changed since:** each backup uploads the net change of rows since the last, merged by 4 as they
  add up. Once they take a quarter of the image, the next backup is a new image.

| Every 10 events, in KB | Shared pages | Image and changes |
| --- | --- | --- |
| Median upload | 102, and 23 for the tree | **2** |
| Mean upload | 449, and 37 | **120**, images included |
| Mean, with 8 times the rows | 818, and 97 | 45, and by an estimate 180 for images |

A server that has nothing but the backup, then fetches 100 later events. In ms, over a link with 25 ms for each request and 20 MiB/s, and in
brackets with 10 ms and 200 MiB/s. The changes are those of 600 events:

| | First lookup | 100 lookups | All there | Requests |
| --- | --- | --- | --- | --- |
| Shared pages | 575 (220) | 1,584 (477) | 1,710 (578) | 453 |
| **Image and changes** | 664 (242) | **1,055 (290)** | **1,287 (408)** | 168 |
| Shared pages, 8 times the rows | 620 (241) | 5,067 (1,003) | 5,809 (1,378) | 1,275 |
| **Image and changes, 8 times the rows** | 631 (210) | **2,733 (432)** | **4,093 (696)** | 467 |

So **a backup is a whole image and the changes since**. It uploads a quarter as much every 10 events, and two thirds every 100, is all there sooner, and needs no tree and no repacking. The first lookup
comes 0.02 to 0.09 s later at most, since the changes have to be there first; with them of 1,300 events, 0.1 s. In both, the changes and events are laid over the image in memory
until they are in it. Applying them first instead took as long as fetching everything.

```cddl
basin-root = {
  milestone: decimal, coordinate: decimal, crc32c: hex-crc32c, parent: hex384, state: { * tstr => { milestone: decimal, sha384: hex384 } },
  image: { engine: tstr, milestone: decimal, node: node },  ; the whole file, as it was at an earlier Milestone
  changes: [* { milestone: decimal, node: node }],          ; each from where the last ends, until this one
}
node = { id: tstr, revision: tstr, length: uint, sha384: hex384 }
```

- **`changes`** have `edits` as `ingestrows` does, but say only what each row is now. After a change of a schema, the next backup is an image. At most three of each size are there before they are merged, so ten in the
  runs above. The root has an edge to each and to the image, so the Heap keeps them as long as some backup needs them.
- **Later, the image** is in groups of 64 KB, each compressed and with a digest, and a list of where each is, so that a reader can fetch any part and check it.
  Until then it is the file itself, and nothing is compressed.
- **When to make a new image** is a trade: at a half of the image instead of a quarter, fewer are uploaded, and recovery has more to lay over it.
- **`engine`** names the engine and its file format, such as `redb/3`. redb calls its file format stable, and means to offer a way to upgrade it, but only redb reads
  it. So to change engines, a server that has both opens the old image, writes every row into the new store, and publishes an image of that.
  Rows stay the form that doesn't depend on an engine: events are rows, and an export is `edits` after zero.
- **`state`** can't be checked before every row is there, so do it once all of the image is. Until then the digests of its parts stand for it.
  A server counts every row before it makes a backup, too, however little that adds.

Every engine has pages of 16 KB. For redb that needs a change in it: its builder can set the size, but only its own tests may call that. A
*fork*[~][redb-fork] makes it public, to ask for the same upstream, and to use until then. The runs above had that one change too. With 4 KB, images and
changes were as large, and recovery as fast or up to 40% slower. To make an image, redb also has to commit once in its `quick_repair` mode, or whoever opens it reads all of it. 

## A server that only checks keys

Some requests need nothing but who may do what. *Resolving pointers*[~][heap-protocol] is one: whether the key works, whether it is a reader of
anything, and then only signing. A small server without a disk, such as a Cloudflare Worker, should be able to answer those without
the rest of the Basin. That asks for three things:

- **Few reads.** The key by its verifier, then its grants, each in an index. Nothing in it may scan, or need another collection.
- **Only the pages of those.** From an image, a first lookup fetched 0.14 MB at one size and 0.48 at 8 times that, and nothing has to be laid over it. As the collections of
  authorization have ids next to each other, their entries are neighbours. If that isn't small enough, they can be an image of their own in the
  same root.
- **What changed since the image.** That is in `changes`, and only those of the group `auth` matter. The server can stop there, at the newest
  backup, and needn't read events: a key that was revoked a moment ago may still resolve pointers to objects that never change, and that it could read
  before. How old the backup may be is a setting, such as a few minutes.

It would need the bucket's credentials, to sign. This is a requirement on the format, not a step below: building such a server comes after.

## Where a columnar format fits

*Vortex*[~][vortex] was measured as well, at 0.99. A file of it has one schema and is written once. It holds all rows in 3.9 to 4.6 MB,
about what rows with zstd take, and reads them all in 16 to 19 ms. But one row by its key takes about 1 ms, where redb takes 15 µs or less, and one event
as a file took 17 KB, where rows take 1.2. So it suits neither events nor the store. It would suit an export for DuckDB
and the like, beside redb rather than instead of it, and as fields have Iceberg's ids, that can be added without changing anything here.

## The engine

```rust
/// One version of the rows, for as long as it is held. Clones share it.
trait Read {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>>;
    /// Up to `limit` entries from `from` until `to`, from the first on, or from the last back.
    fn first(&self, from: &[u8], to: &[u8], limit: usize) -> Result<Vec<Entry>>;
    fn last(&self, from: &[u8], to: &[u8], limit: usize) -> Result<Vec<Entry>>;
}
trait Engine {
    type Version: Read + Clone + Send + Sync;
    fn version(&self) -> Result<Self::Version>;
    /// All of the puts and deletes, or none.
    fn apply(&mut self, changes: &[Change]) -> Result<()>;
}
```

- Rules don't see it. They name a collection and the fields of its key or of an index, and get rows, through
  `Read` in `src/store.rs`, which `src/collections.rs` answers from this interface.
- A key's first bytes are its collection and index. The engine knows neither; one function above it derives index entries.
- Keys in the store are the key's values in *FoundationDB's tuple encoding*[~][tuple-layer], whose bytes sort as the values do. That stays within a
  server and in what `state` hashes: no event has it. An image does, so it belongs to what `engine` names.
- One store has what `default.turso`, `kernel.turso`, and `auth.turso` had, so an event is one change of one store.
  The index of recent events stays apart: it is each server's own, of the events that it has on disk, and no event or backup has it.
- The store has only what is published. The one or two batches that are prepared but not published wait in memory as edits
  (`src/database.rs`), and reads look there first. A lost race drops them, so nothing has to be rolled back.
- There is one writer. Rules read a version and make their changes in a `Draft` of the next, without I/O, so a test can run one on any version, and a
  replay of a spec's trace step by step. What a rule decides is what the event has, and the leader makes it as a follower does.
- redb, SQLite, and Turso each hold one table of keys and values. Each is a Cargo feature, and `BASINSYNC_ENGINE` picks one
  that was built in. Tests build all three; a release has only the default unless asked. redb by itself built in 9 s, and Turso in 97.
- Known limits: redb's file grows while an old version is held, and its cache size must be set. SQLite's log
  can't shrink while any version is held, so it has to pause for that. Turso keeps the copy-on-write files.

## One store, though it lists its own backups

The Basin's rows say which objects its backups consist of, so each backup changes rows that the next one has. That it can't
loop comes from the order in time, not from a file of its own: a backup covers through `M`, what records it is published after
`M`, and those events don't count as activity. The root names a backup's objects itself, so no row is needed to find it.

A backup that shared pages would have had another danger: each new object adds rows at random places, which make other pages change, which are new
objects. With each page an object, a simulation soon had every backup write all that has the bookkeeping. A whole image and its changes don't have
that: a backup adds one object, or two with an image, and the rows for those.

## Measuring engines apart from the design

A new engine can look better for what was redesigned along with it. In the spike, 1,000 events took Turso 3.6 s as it is used now, 1.0 s without
copy-on-write files or MVCC, and redb 0.44 s. So more of that gain came from the design than from the engine. The benchmarks
therefore take the same recorded events and the same requests through:

| | Events | Rules | Engine |
| --- | --- | --- | --- |
| 1 | pages | SQL | Turso, as now |
| 2 | rows | SQL | Turso, as after step 2 |
| 3 | rows | ported | redb |
| 4 | rows | ported | Turso again, set up as well as we can: keys and values or a table for each collection, with the VFS and with its own log |
| 5 | rows | ported | SQLite, likewise |

1 to 4 is what the design gives, and 4 to 3 what redb does. Each has the same cache size, at two sizes of database, for the time to
commit, replay, read, back up, and recover, and for memory, disk, and build time. **Which engine is the default is decided with those
numbers**, not before.

### What was measured

On one machine with 16 threads, against VersityGW on the same disk, with release builds. Each *Flow*[~][flow] has one commit of 256 bytes at first. These are
medians of three runs with 20,000 of them, which differed by about 10% at most, and by 15% in the peak memory of the first:

| | 1 | 2 | 3, redb | 4, Turso | 5, SQLite |
| --- | --- | --- | --- | --- | --- |
| Commits a second, 32 at once | 323 | 453 | 542 | 505 | 542 |
| One commit after another | 41.5 ms | 33.3 ms | 25.1 ms | 25.7 ms | 25.5 ms |
| Status reads a second, 16 at once | 279 | 288 | 436 | 356 | 427 |
| Replay of every event | 11.8 s | 8.7 s | 3.9 s | 6.7 s | 4.2 s |
| Recovery from a backup | 0.29 s | 0.37 s | 0.50 s | 0.66 s | 0.50 s |
| A whole image | 15.3 MiB | 15.3 MiB | 21.7 MiB | 23.2 MiB | 14.9 MiB |
| Each later backup, of ten commits | 15.4 MiB | 15.3 MiB | 4 KiB | 4 KiB | 4 KiB |
| Peak memory | 75 MiB | 46 MiB | 32 MiB | 53 MiB | 34 MiB |
| Files on disk | 19 MiB | 16 MiB | 44 MiB, once 66 | 28 MiB | 17 MiB |

And of one run with 60,000, on a machine that was short of memory by then, so how fast it commits says little there:

| | 1 | 2 | 3, redb | 4, Turso | 5, SQLite |
| --- | --- | --- | --- | --- | --- |
| Replay of every event | 67 s | 36 s | 14 s | 26 s | 17 s |
| Recovery from a backup | 0.34 s | 0.61 s | 0.81 s | 1.21 s | 0.85 s |
| A whole image | 43.7 MiB | 43.6 MiB | 44.0 MiB | 68.2 MiB | 43.6 MiB |
| Each later backup, of ten commits | 43.7 MiB | 43.6 MiB | 4 KiB | 4 KiB | 4 KiB |
| Peak memory | 114 MiB | 53 MiB | 32 MiB | 59 MiB | 36 MiB |
| Files on disk | 50 MiB | 45 MiB | 132 MiB | 78 MiB | 47 MiB |

- **From 1 to 2**, most of what got faster is replay and commits, as events have rows and no pages.
- **From 2 to 4**, with the same engine, it commits about a tenth faster, reads about a quarter faster, and replays faster, but has larger files. Later backups are so small because of what
  changed in backups, and could have been with SQL too.
- **redb and SQLite** are about equal, but for replay, where redb is faster, and files, where SQLite's are about a third as large.
- **Recovery got slower**, and grows with the rows, as a server counts all of them before it begins. The root already has the digests that it goes on from.
- Turso wasn't measured with its own log in place of our files.

To repeat it, build a server of each setup, and run `tests/clients/engine-benchmark.ts` with `BASINSYNC_SERVER` and
`BASINSYNC_ENGINE`. It prints one line of JSON.

A release build of everything takes 181 s with Turso alone, 150 with SQLite, and 147 with redb. Without symbols, the server then has 44, 30, and 29 MiB.

## In what order

Each is a PR, with every check of the *development notes*[~][development].

| | What | Done when |
| --- | --- | --- |
| 1, done | Write `ingestrows` beside the pages, with the schema apart | In every test, each event replayed from its rows gives what its pages give, in all tables. The spike never saw two: `kernel_compactions` and the kernel's `bulk_orders`. Random changes of schema among edits of rows replay, undo, and add up |
| 2, done | Drop the pages, and with them their capture and the `Legacy` format | All suites pass on rows alone, and replay is faster but for full batches |
| 3, done | Replay the specs of leases, compaction, branching, and the kernel against the server | Each planted bug in those rules fails a replay |
| 4, done | The interface, over Turso, then one rule at a time, beside its SQL, with the *replays*[~][development] of its spec. First: no node is freed while something retains it | No SQL is left. The two never differed in any suite, and each planted bug in a rule fails a replay |
| 5, begun | One store over *Turso*[~][turso], with *redb*[~][redb] and *SQLite*[~][sqlite] beside it, and backups as an image and what changed since, which are done. The five setups are measured. The default is still to be chosen | All suites pass on each engine, and the five setups are measured. Then choose the default |

Of the fourth, these rules are done:

| Rule | Where | Guarded by the replay of |
| --- | --- | --- |
| No node is freed, or forgotten, while something retains it, or while it retains others | Cleanups (`src/cleanup.rs`), and the steps of compactions that release edges | `heap_server.qnt`, `leases_server.qnt`, `kernel_server.qnt` |
| No lease is released, and no marker forgotten, while a read can still find what relies on it | The steps of a Flow's compaction that release or end something (`src/erasure.rs`) | `leases_server.qnt`, `compaction_server.qnt` |
| No node is marked, or promoted, before all that it retains is, and no commit's or backup's task ends before all its nodes are promoted | The steps of promotion (`src/promotion.rs`, `src/kernel/promotion.rs`) | `heap_server.qnt`, which also asks for steps too early. Nothing asks the Basin's own so but its unit tests |
| Which changes of *keys*[~][api-key] and *grants*[~][grant] hold, what they make of both, and who has a grant | `src/auth.rs` | No replay, as `auth.qnt` is about when a change shows, not what one may be. Random changes replayed from every prefix, and random pages of grants |
| What a backup of the Basin needs, which *BulkOrders*[~][bulk-order] it has, and which steps of its *compaction*[~][kernel-compaction] are due | `src/kernel.rs`, `src/kernel/orders.rs`, and `src/kernel/compaction.rs`. No SQL for it is left | `kernel_server.qnt` |
| Which *reservations*[~][heap-reservation] are accepted, what a commit retains, queues, and ends, and when a *branch*[~][flow-branching] lets go of its source | `src/reservation.rs`, `src/commits.rs`, and `src/branching.rs` | `heap_server.qnt`, `leases_server.qnt`, `branching_server.qnt` |
| Which BulkOrders a *Flow*[~][flow] has, and what a compaction cuts out of them | `src/flow_orders/index.rs` | `compaction_server.qnt` |
| When a round of a Flow's *compaction*[~][flow-compaction] may begin and is over, what it keeps, and where a branch may be made | `src/rounds.rs` and `src/branching.rs`. No SQL decides what an event changes | `compaction_server.qnt`, `branching_server.qnt`, `leases_server.qnt` |

Each goes in two steps. First SQL still decides, and an event fails if the rule differs, while every suite runs. Then the SQL goes, so that
planted bugs are caught by the tests and the replays alone. For the first rule the two were compared 15,166 times, 4,429 of them with something to decide, and
for the second 78,055 and 37,454 times, for the third 15,912 and 4,758 times, for the fourth 41,990 and 8,546 times, for the fifth 163,958 and 98,342 times, for the sixth 499,666 and 346,329 times, for the seventh 328,845 and 157,528 times, and for the eighth 272,209 and 183,110 times. They never differed.

The third comes before the port because it guards it: the port rewrites the rules that delete data, and the *specs of
those*[~][diy/0zgf/261230-test-suite-audit] weren't tied to the server before.

## Replay without pages

`recovery-fixture --recover`, from VersityGW on the same machine, two-ended, medians of four runs:

| | Bytes an event | Recovery |
| --- | --- | --- |
| 600 events of one commit, with pages | 285,008 | 4.3 s |
| The same with rows alone | 1,839 | 0.9 s |
| 25 events of up to 256 commits, 6,144 in all, with pages | 1,022,000 | 2.2 s |
| The same with rows alone | 197,000 | 2.6 s |

One commit after another took 32 ms with rows alone and 40 with pages, by the median of 100. With 32 clients at once the runs varied more than the two
did. A server batches at most 256 commits, so the events that replayed 25 times slower in the spike, which only its seeding
made, don't arise. Replay has to checkpoint now and then. When it did so only where something read a snapshot, 3,000 events took 13.5 s and 54 MB, as the engine
looks through every version of a row since the last checkpoint; with one for every 256 changed rows, 4.6 s and 34 MB.

## A rule that changed

`AGENTS.md` and *Files*[~][turso-state] said that every database goes through the VFS. They now say that each is on disk, with a small cache of a set size,
and that only edits may wait in memory. It was agreed for those of batches that aren't published yet. The latest that are published wait too, for at most 16 events
or 1,024 entries, since an engine takes several events at once for little more than one.
