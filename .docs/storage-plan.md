[backup-spike]: <https://github.com/jcmoore/basinsync/blob/backup-spike/spike/images/REPORT.md>
[basin-backup]: <../docs/basin-backup.md>
[basin-timeline]: <../docs/basin-timeline.md>
[cbor]: <https://www.rfc-editor.org/rfc/rfc8949>
[development]: <development.md>
[diy/0zgf/261230-test-suite-audit]: <diy/0zgf/261230-test-suite-audit/README.md>
[flexbuffers]: <../docs/glossary/flexbuffers.md>
[heap-protocol]: <../docs/heap-protocol.md>
[iceberg]: <https://iceberg.apache.org/spec/#schema-evolution>
[message-schemas]: <../docs/message-schemas.md>
[neutral-events]: <neutral-events.md>
[storage-spike]: <https://github.com/jcmoore/basinsync/tree/storage-spike>
[tuple-layer]: <https://github.com/apple/foundationdb/blob/main/design/tuple.md>
[turso-state]: <../docs/turso-state.md>
[vortex]: <https://docs.vortex.dev>

# Plan: rows in S3, and engines to choose from

The order, the table of steps, and the rule at the end are agreed, as are FlexBuffers for edits, Iceberg's rules for schemas, and images for
every backup. Their details below are proposals, after more *measurements*[~][backup-spike]. The *design note*[~][neutral-events] has the
reasons, and the *first spike*[~][storage-spike] the other measurements and the proofs that this starts from.

## What an event has

`ingestrows` takes the place of `ingestturso` in *each event*[~][basin-timeline], with one set of edits instead of
one for each database. *Shared definitions*[~][message-schemas] are as they are.

```cddl
ingestrows-command = command<"sync.memoremix.com", "sts/0/databasin/ingestrows", {
  rules: decimal,          ; by which its commands were decided
  milestone: decimal,      ; of this event
  parent: hex384 / null,   ; SHA-384 of the event before, null for the first
  state: hex384,           ; digest of all schemas and rows after this event
  schema: [* schema-change],
  edits: { * tstr => { key: [+ tstr], rows: [+ row-change] } },  ; by the collection's name
}>
schema-change = [collection / null, collection]    ; before and after
row-change = [before: row / null, after: row / null]  ; never both null
row = { * tstr => value }  ; by the field's name
value = null / int / tstr / bstr / [* value] / { * tstr => value } / #6.60001("absent")
```

An event says first what changes in the *schemas*, if anything does, and then which *rows* change, under the schemas as they are after that. So an
event that raises a Flow's Viewpoint reads, as JSON would have it:

```json
{ "flows": { "key": ["id"], "rows": [
  [{ "viewpoint": "0z1" }, { "id": "workspace.document", "viewpoint": "0z2", "revision": "2e1db49f-…" }]] } }
```

`edits` is a net change: only rows that it changes. An insert has null before, and a delete null after. An update has the whole new
row after, and before only the old values of fields that changed, with the symbol `absent` for one that wasn't there.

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

The crate `flexbuffers` for Rust doesn't share texts or lists of names yet, so step 1 needs a writer of ours that does. Readers don't change: they
already take any layout.

- **`state`** is the sum, modulo 2^384, of the SHA-384 of every schema and every row. FlexBuffers has many layouts for one value, so what is
  hashed is the values, by ids, in *FoundationDB's tuple encoding*[~][tuple-layer], which the store's keys use too. Nothing is stored in
  it. A server takes off the hash of the old row *that it has*, not the one that the event states, so a row that went
  astray shows once it is changed. One that is never changed shows only when every row is read.
- **Refuse an event** if an old value isn't what the store has, an inserted row is there already, a row is there twice, a name isn't in the
  schemas, or `state` differs. As now, also decide its commands again, and compare.
- **The first event** creates the collections and inserts the rows that they start with. There is no initial image.
- **Left out:** index entries, which follow from the rows, and each database's own record of the Milestone.

How large whole events are, with their commands:

| | MB |
| --- | --- |
| Now | 776 |
| of which pages | 730 |
| Now without the pages, so with only Turso's logical log | 46 |
| As rows, old and new, with names | about 26 |

So dropping the pages gives nearly all of it. About 16 MB are commands, which stay as they are. (The last is a sum, not a
measurement. A text that is in both a command and a row could be shared too, which isn't counted.)

## How a schema changes

*Iceberg*[~][iceberg] is a format for large tables kept as files in S3. Only its rules for schemas are of use here, not its files: they have shown
that data written under an old schema can stay as it is. What they come to is that a field has an id beside its name. A schema:

```cddl
collection = {
  id: uint, name: tstr, dropped: bool,
  last: uint,                      ; the last field id given out
  key: [+ uint],                   ; the fields that are the key, in order
  fields: [+ { id: uint, name: tstr, type: tstr, default: value, dropped: bool }],
  indexes: [* { id: uint, fields: [+ uint], unique: bool }],
}
```

1. **A field is known by its id**, which is never given to another. Its name is what events and people use. Renaming changes only the schema.
2. **What a row doesn't have reads as the initial default**, which never changes. A new field needs no row to be rewritten.
3. **Dropping a field only marks it.** Undoing that brings it back. The same goes for a collection.

Edits need three more, which Iceberg doesn't have, as it writes files and not changes of rows:

4. **A field that has its initial default is left out**, so a row has the same digest whether it was written before the field came or after.
5. **A writer leaves fields that it doesn't know as they are.** An older server can't lose what a newer one wrote, and going back after
   dropping a field loses nothing, until an edit removes the values.
6. **No two fields of a collection have one name**, dropped ones included, and no two collections. To use a dropped field's name again, rename that first.

`schema` states a change as `edits` does, before and after, so it can be undone and added up in the same way. It can come in any event, in the
middle of others and beside edits of rows. Whoever replays, adds up, undoes, or checks events needs only what they
say. That code has no names of basinsync's tables in it, and an example for *Flows*[~][neutral-events] can use the same format.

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

A model of this ran 1,500 random streams in which schemas and rows change together, with names that come back. Replaying, undoing,
and adding up any range all came out right, and it failed for each of six planted mistakes: defaults written out, no
mark for a field that was absent, an older writer that drops what it doesn't know, an id used twice, a dropped field's name used
again, and names from before the event. It is not of `rules`, types, or indexes. The first step brings a test like it, in Rust.

Before 0.1.0, basinsync's own changes of tables still need no migration, those below included. What is tested is that they could have one.

## What changes in the tables

- Every Viewpoint and Milestone in a key or index becomes positive Lexidecimal, with zero as `0`. `sweeping_tasks` and both
  `marking_tasks` have decimals today, whose order isn't that of the numbers.
- A BulkOrder's manifest moves to a table of its own, so that recording an ETag doesn't write 17 KB again.
- Revisions and times are values in the edit. Replay makes none.

Only servers may read `ingestrows`, since it has what verifies keys: no feed or Flow read includes it, and a test is to show that.

## What a backup has

An *image* is a copy of one database file: pages, indexes, and free space, readable only by its engine. A
*backup*[~][basin-backup] is the whole recovery point: a root message in the Basin's Epilogue, which names one image each of
`default.turso`, `kernel.turso`, and `auth.turso`, all at one Milestone.

The first plan had rows in place of images. That was judged without measuring an image of redb, and measured, it loses. A server
that has nothing but the backup, over a simulated link with 25 ms for each request and 20 MiB/s, and in brackets with 10 ms and
200 MiB/s:

| | First lookup, ms | 100 lookups | First lookup with 8 times the rows |
| --- | --- | --- | --- |
| Every row, loaded into redb | 970 (734) | 972 (736) | 8,875 (7,550) |
| Sorted entries in blocks of 64 KB, read as needed | 241 (159) | 732 (237) | 855 (731) |
| redb's file in chunks of 64 KB, read as needed | 214 (88) | 751 (155) | 205 (79) |

Only the image answers as soon however large the Basin is. It also needs no format or search of our own, and its later lookups are the
engine's. What spoke against it was the upload, since a few rows touch pages all over the file, and those numbers shared only whole
chunks with the last backup. Sharing every page of 4 KB that didn't change, with the changed ones packed in groups of 16, takes most of that away:

| Uploaded by one backup, mean and median in KB | redb | SQLite | Turso |
| --- | --- | --- | --- |
| Every 10 events, chunks of 64 KB | 1,341 / 585 | 1,005 / 461 | 727 / 320 |
| **Every 10 events, changed pages** | **270 / 62** | 237 / 45 | 227 / 54 |
| and a tree that says where each page is | 98 / 69 | 67 / 42 | 57 / 38 |
| Every 100 events, chunks of 64 KB | 2,874 / 2,611 | 2,529 / 1,909 | 1,914 / 1,295 |
| **Every 100 events, changed pages** | **1,038 / 394** | 975 / 395 | 957 / 434 |
| and the tree | 177 / 152 | 126 / 83 | 106 / 82 |

With 8 times the rows, redb's every 100 events are 2,113 / 655 KB, and 614 / 538 for the tree.

redb copies a changed page and its parents to a new place, which is structural sharing within its file. That makes it no worse to share between
backups: it changes half as many pages again as SQLite, but not many more bytes. Net changes of rows are smaller still, 75 / 2 KB every 10 events, but a server would
have to lay them over an image before it answers. So **every backup is an image**, and they share pages:

```cddl
basin-root = {
  milestone: decimal, coordinate: decimal, crc32c: hex-crc32c, parent: hex384, state: hex384,
  engine: tstr, page: uint, pages: uint, tree: place, packs: [+ pack],
}
pack = (id: tstr, revision: tstr, length: uint)
place = (pack: uint, offset: uint, length: uint, sha384: hex384)  ; a range of one of `packs`
```

- **Each backup uploads one node, a pack:** the changed pages in groups of 16, each group compressed, then the tree's new nodes. `tree` is the
  place of the tree's root. The first backup has every page, 7.4 MB for the 85 MB file.
- **`packs`** are all that the image has a page in, and the root has an edge to each. So the Heap keeps a pack as long as some
  backup needs it, and nothing new is needed to delete it.
- **The tree** has 64 pages, or nodes, below each node, with the place of each. A reader fetches the few nodes on a page's path, checks each by its digest, and
  fetches the rest behind. The numbers above have a digest for every page. One for each group would do, and should make the tree much smaller. Step 5 measures it.
- **Packs are rewritten now and then.** After 142 backups, loading everything took 27 MB in 2,500 ranges, of which 11 MB were still in use. So once half of what the
  packs have is unused, a backup also takes over what is left in the emptiest ones. That bounds both.
- **`engine`** names the engine and its file format, such as `redb/3`. redb calls its file format stable, and means to offer a way to upgrade it, but only redb reads
  it. So to change engines, a server that has both opens the old image, writes every row into the new store, and publishes an image of that.
  Rows stay the form that doesn't depend on an engine: events are rows, and an export is `edits` after zero.
- **`state`** can't be checked before every row is there, so do it once all pages are. Until then their digests stand for it.

Not measured yet, so part of step 5: how soon a server answers from pages that are scattered over many packs, and what rewriting them costs. Two costs are known.
The writer waits for the copy of what changed, 1.4 ms at the median every 10 events in chunks of 64 KB, and redb has to commit once in its
`quick_repair` mode first, or whoever opens the image reads all of it. Until step 5, backups stay the images of today.

## A server that only checks keys

Some requests need nothing but who may do what. *Resolving pointers*[~][heap-protocol] is one: whether the key works, whether it is a reader of
anything, and then only signing. A small server without a disk, such as a Cloudflare Worker, should be able to answer those without
the rest of the Basin. That asks for three things:

- **Few reads.** The key by its verifier, then its grants, each in an index. Nothing in it may scan, or need another collection.
- **Only the pages of those.** From an image, a first lookup fetched 0.14 MB at one size and 0.48 at 8 times that, and nothing has to be laid over it. As the collections of
  authorization have ids next to each other, their entries are neighbours. If that isn't small enough, they can be an image of their own in the
  same root.
- **What changed since the backup.** A revoked key has to stop working there too. Proposed: each event's object says in its metadata the Milestone of the
  last event that changed keys or grants. Then a HEAD of the newest event shows whether what the server has is current, and only events that
  changed them have to be read. How old that may be is set as it is for a *status*[~][basin-timeline].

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

- A key's first byte is its table or index. The engine knows neither; one function above it derives index entries.
- Keys in the store are the key's values in *FoundationDB's tuple encoding*[~][tuple-layer], whose bytes sort as the values do. That stays within a
  server and in what `state` hashes: no event has it. An image does, so it belongs to what `engine` names.
- One store has what `default.turso`, `kernel.turso`, and `auth.turso` have now, so an event is one `apply`.
  `recent.turso` stays apart: it is each server's own index of the events that it has on disk, and no event or backup has it.
- The store has only what is published. The one or two batches that are prepared but not published wait in memory as edits,
  and reads of them look there first. A lost race drops them, so nothing has to be rolled back.
- There is one writer. Rules read a version and return edits, without I/O, so Verus can prove them.
- redb, SQLite, and Turso each hold one table of keys and values. Each is a Cargo feature, and `BASINSYNC_ENGINE` picks one
  that was built in. Tests build all three; a release has only the default unless asked. redb by itself built in 9 s, and Turso in 97.
- Known limits: redb's file grows while an old version is held, and its cache size must be set. SQLite's log
  can't shrink while any version is held, so it has to pause for that. Turso keeps the copy-on-write files.

## One store, though it lists its own backups

The Basin's rows say which objects its backups consist of, so each backup changes rows that the next one has. That it can't
loop comes from the order in time, not from a file of its own: a backup covers through `M`, what records it is published after
`M`, and those events don't count as activity. The root names a backup's objects itself, so no row is needed to find it.

As images share pages, there is another danger: each new object adds rows at random places, which make other blocks change, which are new
objects. A simulation of 800,000 blocks of 300 rows, of which clients change 10 between backups:

| Blocks written by a backup | 1st | 2nd | 4th | 8th | from then on |
| --- | --- | --- | --- | --- | --- |
| Each block an object | 10 | 54 | 859 | 5,235 | about 5,220: all that has the bookkeeping |
| 64 blocks to an object | 10 | 16 | 16 | 16 | 16 |

A database of its own wouldn't prevent the first row, since its blocks would grow in the same way. Writing it whole each time
costs as much. What prevents it is that an object has many more blocks than the rows that it adds. So a backup is always one pack, never an
object for each page. As the kernel's collections have ids next to each other, its rows are one range of keys, and could still be a part
of their own if that is ever wanted.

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

## In what order

Each is a PR, with every check of the *development notes*[~][development].

| | What | Done when |
| --- | --- | --- |
| 1 | Write `ingestrows` beside `ingestturso`, with the schema as rows | In every test, each event replayed from its rows gives what its pages give, in all tables. The spike never saw two: `kernel_compactions` and the kernel's `bulk_orders`. Random changes of schema among edits of rows replay, undo, and add up |
| 2 | Drop `ingestturso`, and with it page capture and the `Legacy` format | All suites pass on rows alone. Events with thousands of edits replay slower on Turso, up to 25 times when seeding |
| 3 | Replay the specs of leases, compaction, branching, and the kernel against the server | Each planted bug in those rules fails a replay |
| 4 | The interface, over Turso, then one rule at a time with its proof, beside its SQL. First: no node is freed while something retains it | No SQL is left. The two never differed in any suite |
| 5 | redb and SQLite, backups as images that share pages, and the benchmarks | All suites pass on each engine, and the five setups are measured. Then choose the default |

The third comes before the port because it guards it: the port rewrites the rules that delete data, and the *specs of
those*[~][diy/0zgf/261230-test-suite-audit] aren't tied to the server yet.

## A rule to change

`AGENTS.md` and *Files*[~][turso-state] say that every database goes through the VFS. Agreed, with step 5:

> Keep every database on disk: on leaders and followers, in recovery, and in tests. Never open one in memory, nor read a
> whole one, or a whole backup, into memory. Give each engine a small cache of a set size. To change or replay one, write
> only what changes. Turso's files go through the VFS (`src/turso/cow.rs`); redb and SQLite keep old versions themselves. Only
> the edits of batches that aren't published yet may wait in memory.
