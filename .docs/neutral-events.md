[0003-portable-prior-rows]: <../docs/diy/0zg2/261023-turso-reservoir-vfs/benchmark/0003-portable-prior-rows.md>
[0003-zset-experiments]: <../docs/diy/0zg2/261023-turso-reservoir-vfs/benchmark/0003-zset-experiments.md>
[basin]: <../docs/glossary/basin.md>
[basin-rows]: <../docs/basin-rows.md>
[dbsp]: <https://arxiv.org/abs/2203.16684>
[deltaflow-protocol]: <../docs/deltaflow-protocol.md>
[flow]: <../docs/glossary/flow.md>
[milestone]: <../docs/glossary/milestone.md>
[pixeltable]: <https://github.com/pixeltable/pixeltable>
[storage-plan]: <storage-plan.md>
[turso]: <turso.md>

# Events that any engine can replay

A design note. Events *have rows*[~][basin-rows] since; the rest isn't built.

An event had the pages that *Turso*[~][turso] wrote, so only the same engine, at the same
layout, could replay it. It could have the rows that changed instead: a table, a key, and the
row or its absence. A replica would apply those with whichever engine it has.

A spike drove the server's own code over 8,192 *Flows*[~][flow] and 18,590 nodes of made-up data, a
`default.turso` of 49.8 MB:

| Measure | Pages | Edits |
| --- | --- | --- |
| 1,410 events | 776 MB, or 46 MB without the pages | 26.7 MB |
| The same with zstd-3; events aren't compressed today | 131 MB | 10.1 MB |
| One commit | 282,808 B | 2,384 B |
| Replaying one commit | 5.0 ms | 0.97 ms |
| Replaying 256 commits | 83 ms | 48 ms |
| Replaying a parent with 64 edges | 9.7 ms | 11 ms |
| Replaying the compaction of 256 markers | 15 ms | 27 ms |

Pages are 730 of the 776 MB. The 46 MB are what Turso's logical log alone would take, so that is what to compare the edits
with. Replay of pages also opens connections and checks more, so the last four rows don't compare
engines alone. Very large events, which only seeding made, replayed up to 25 times slower as
edits. All rows sorted took 13.7 MB, where images of the databases took 50.1 MB.

The edits can be read from the logical frame that Turso already makes, in about 0.06 ms for one
commit, so no transaction has to be rewritten first. The leader would still depend on that
frame's format; what is stored and replayed would not. The 131 library tests passed while
every event was also applied as edits, for 24 of the 26 tables: all but `kernel_compactions` and the
kernel's `bulk_orders`. The other suites were not run.

## Queries that follow the Basin

A goal of the format: the Basin's Timeline can drive queries that update as it goes on, in the
way of *DBSP*[~][dbsp]. There, a change is a Z-set, rows that each have a weight: an insert is the new
row at +1, a delete the old one at -1, and an update both. An event would be one step, its
*Milestone*[~][milestone] the time, and none is seen before it is published. A query starts from a backup, with
every row at +1, and takes each later event once.

So an event has to tell what a row was, or its reader has to keep every row. Earlier notes sketch
*Z-sets*[~][0003-zset-experiments], and say why Turso's own output can miss
*old rows*[~][0003-portable-prior-rows], which reading them from the version before avoids. With them, an
event can also be undone, and a digest of all rows can follow from the events alone.

They are packed: an update has the key, the new row, and the old values of the columns that
changed, and a delete the whole old row. The same 1,410 events, with zstd-3:

| Old rows | Size |
| --- | --- |
| None | 10.07 MB |
| Packed | 10.24 MB |
| Whole | 10.42 MB |

Deletes cost most: compacting 256 markers goes from 15.4 to 30.4 KB. Reading the old rows takes a
leader 0.06 ms of a 3.5 ms commit on a connection that is already open, and 4 ms more to open one.

A digest could be the sum of each row's SHA-384, modulo 2^384: 48 bytes, and 4 µs for a commit. It shows a replica
that went astray, not rows chosen to collide, but the chain of digests of the events already guards those.

Undoing events, adding them up, and checking weights all missed a bug that dropped an old row,
since it kept its weight beside the new one. In a net change, comparing the rows
afterwards missed a wrong old value, and only a digest of all rows showed some deletes that were dropped. So
compare old values as they are applied, and publish the digest with events or backups.

What queries see of the *Basin's*[~][basin] own state is a named and documented set of relations, not the
tables. A feed of it needs the checks that reads have, and nothing of `auth.turso`, above all what
verifies a key, may be in it.

## Files

With old rows, a server can take back what lost a race, rather than replay, and undoing events that way passed
every check on each engine. Whether it then needs copy-on-write files of its own depends on the engine. In the spike,
with one database of 59,267 rows and no S3:

| Engine | Without copy-on-write files | Applying one event, median |
| --- | --- | --- |
| redb | Its own snapshots do. One held for 1,000 events took its file from 49 to 308 MB, to be used again later; today's files kept 7 MB | 0.14 ms |
| SQLite | Only if at times nobody reads, as its log never empties otherwise | 0.25 ms |
| Turso, as it is used now | No. While anyone reads an old version, no checkpoint succeeds, and changed rows stay in memory: 18 to 100 MB over 1,000 events. It also syncs its files | 1.29 ms |

redb is expected to be the default, once it is *measured*[~][storage-plan] against Turso in the same new design, with Turso and SQLite
still to choose from. Two things were asked of it first, and the spike found both:

- **On disk, with a small cache.** With 4 MiB for each engine, one event took redb 0.15 ms, SQLite 0.10, and Turso as it
  is used now 1.30. No engine synced its files. redb's own default cache is 1 GiB, so its size has to be set.
- **Rules that can be proven**, though no proofs are planned in this repository. In the spike, Verus proved three that take the place of SQL: which nodes can be released, which
  are ready to promote, and changes to keys and grants. They use a small interface to storage: get, an ordered range
  either way, and an atomic apply. Not proven are redb, its adapter, concurrent use, and crashes, so there has to be one writer,
  with nothing written between what a rule reads and what it applies.

Until every suite passes on redb, Turso is the default and every database stays on those files. With any engine,
databases stay on disk.

One trap to test for: two keys can swap verifiers in one event. A replay that keeps the unique index row by row can then lose
an entry, while the rows and their digest look right.

## Flows

What a *Flow's*[~][flow] own events mean stays *opaque*[~][deltaflow-protocol] to the server. Whether they suit such
queries is up to clients, and the Timeline should help those whose events do. So the format above is for the
Basin's state alone, and none is prescribed for Flows: each use can have its own, and
there are only examples to start from. Wanted are ones for redb, Turso and SQLite,
DuckDB, and Postgres or PGlite, for applications that keep blobs and tables together, as
*Pixeltable*[~][pixeltable] does, and for a file system that devices share. A server itself could keep its state in Turso,
SQLite, or redb; the others only follow Flows.

An example can show what is there already: a commit is a checkpoint that covers a Flow's events, leases tie
events to uploaded blobs, and conditional appends let a derived Flow have each result once.

A whole shared file system would be one Flow at first, though it may have several databases. The Flow's own
Milestones are then the time for them all, one event can change several at once, and reading one Flow is
enough. All devices' writes meet there, so an example should show how one redoes its edits after a conflict.
Joining Flows is not needed yet; appending to several at once stays.

## To settle

Before building it:

- how keys are encoded, so that their bytes sort as they do in the tables. Two task tables
  have Viewpoints as decimal text, which doesn't;
- which values an edit states, such as revisions and times, that replay must not work out again;
- what shows that a replica has diverged. The digests of pages did, but a file's
  bytes depend on how commits were grouped. It would be a digest of rows, or of edits, and it has
  to come before the pages go;
- where a BulkOrder's ETag goes. A change of it alone rewrites the whole row, with a manifest of about 17 KB
  for 4,096 events, unless it has a table of its own or edits have only the columns that changed;
- what a backup of a *Basin*[~][basin] is, as below. Today's are images, so servers with different engines could
  not share one.

The *plan*[~][storage-plan] has a proposal for each.

## Backups that load as they are read

A later goal, which the format shouldn't rule out: a replica answers before it has the whole backup, and gets
each part when something first needs it.

| Form | For | Against |
| --- | --- | --- |
| All rows, sorted, in one object | Simple; the smallest | Nothing can be read before all of it is there, and each backup stores everything again |
| Sorted rows in blocks named by their digests, under index nodes named the same way | Read by need; two backups share what didn't change; a compare skips what is equal | More objects and requests; blocks have to be cut by content, so that an insert moves few of them |
| An engine's own pages, by need | Little to build; the soonest to answer | Ties the backup to one engine, needs a hook beneath it, and small changes upload the most |
| A whole backup now and then, and net changes after it, merged by 4 | 75 KB for a backup on average, and 4.4 MB at most, where images are 50 MB | Recovery reads several, up to 5.4 MB, and took 380 ms where images took 83 |

Measured since, the *plan*[~][storage-plan] is the third and the fourth together: an image now and then, of which a server fetches what
it needs first, and the net changes since. Those are laid over the image, not applied to it, so that nothing waits for the
whole of it. From redb's file a server had its first row in 0.1 to 0.2 s, and no later with 8 times the rows, where blocks of
sorted rows went from 0.2 to 0.9 s and loading every row from 1.0 to 8.9. A backup every 10 events uploaded 120 KB on average, images included,
where images that shared their unchanged pages took 490. The price is what the table says: an image is one engine's. So events stay rows, from which any engine can start.

With old rows in the events, a replica can lay later ones over a backup without loading all of it, and go on from the backup's
digest. It also has to fetch what isn't there: redb and the files of Turso both let a server put its own reads beneath them.

A replica that is far behind could catch up by net changes too: 1,000 events took 100 ms so on redb, and 534
one by one. One that follows shouldn't. It would no longer check each edit against its commands, markers
against their blobs, or any digest but the last, nor have the events that recent reads need, or the states between.
