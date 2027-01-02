[basin]: <glossary/basin.md>
[basin-backup]: <basin-backup.md>
[basin-rows]: <basin-rows.md>
[deltaflow-protocol]: <deltaflow-protocol.md>
[follower]: <glossary/follower.md>
[leader]: <glossary/leader.md>
[milestone]: <glossary/milestone.md>
[publication]: <glossary/publication.md>
[redb]: <https://docs.rs/redb>
[sqlite]: <https://www.sqlite.org/wal.html>
[timeline]: <glossary/timeline.md>
[tuple-layer]: <https://github.com/apple/foundationdb/blob/main/design/tuple.md>
[turso]: <glossary/turso.md>
[turso-source]: <https://github.com/tursodatabase/turso/tree/032f5bb2c7e74107f7ef9b66d576312379000a88>
[virtual-file-system]: <glossary/virtual-file-system.md>

# Materialized state

Keep all *rows of the Basin*[~][basin-rows] in one store that maps keys to values, both of them bytes, in the order of the keys. That
is little enough for many engines to do. So nothing but a thin layer knows which one it is, and an event is one change of one store.

Events have no part of the store, only the rows that they change, so what a server has in it is its own affair, but for
the image in a *backup*[~][basin-backup].

## Entries

| Key | Value |
| --- | --- |
| The collection's id, as one byte, then `0`, then the values of the row's key | The id and value of every other field, by ascending id, without those that have their default |
| The collection's id, then the index's, then the values of the index's fields and of those of the row's key that it lacks | Empty |
| `0`, `0`, then the name of a *group*[~][basin-rows] | The *Milestone*[~][milestone] of the last event that changed it, as decimal text. For `basin` that is the last event |

After the first two bytes, values are in *FoundationDB's tuple encoding*[~][tuple-layer], whose bytes sort as the values do. So whatever has the same
first fields is together, and the collections of `auth`, whose ids are next to each other, are too.

Where these docs show a collection as an SQL table, its columns are the fields, and what the table demands of a row is checked before
any is put there: no null where it says `NOT NULL`, no negative number, and no other row with the same values in a `UNIQUE` index.
A group is there from the first event that changes it, which has its schemas and the rows that those start with.

## Changes

Work out which rows an event changes before any of them does: read them as they were before it, decide what each is to be, and
leave out those that stay the same. Then make those changes as whoever replays the event does. Check each old row on the way, and the new
state before anyone else can read it. An event that is refused, or can't be made, leaves nothing.

Have the changes of an event that isn't *published*[~][publication] yet wait in memory, over the store, where whoever reads finds them first. So
what is prepared and then lost is only forgotten, and nothing has to be undone in a file. Those that are published can wait as well, for
a few events or about a thousand entries, as a store takes several at once for little more than one.

Each request reads one version, whatever comes next. An engine keeps old versions for as long as someone reads them.

## Files

Keep the store in a file, whether a server *leads*[~][leader], *follows*[~][follower], or recovers, and give the engine a small
cache of a set size, such as 2 MB. Never hold all of it in memory, nor a whole image, however small: only the changes that wait. Stream a
*backup's*[~][basin-backup] image to and from files, and compute its checksum on the way.

Sync none of these files, whatever the engine asks. A server that starts reads only its
*Basin's*[~][basin] backup and *Timeline*[~][timeline], never what an earlier one left in a file, so a
crash can lose nothing that counts. Servers may share a folder for these files, each
locking what it uses, so that one that starts can delete what a killed one left.

The index of *recent events*[~][deltaflow-protocol] is a store of its own, as it isn't of the *Basin's*[~][basin] rows.

## Engines

A server keeps its rows in one engine, which it can choose among those that it has. An image names the engine that wrote it, and only that
can open it. So whoever starts from the image of another engine opens it with that one, writes every row into a file of its own,
and goes on with those. Its next *backup*[~][basin-backup] is of the new engine. Refuse an image of an engine that the server lacks, but replay the
event that publishes it, which takes no such engine.

Each engine has pages of 16 KB, and keeps all entries together. What it takes besides:

| `engine` | Setup | Old versions |
| --- | --- | --- |
| `turso/0.9.0-pre.1+032f5bb2c7e74107f7ef9b66d576312379000a88` | As below | A copy-on-write *VFS*[~][virtual-file-system] keeps their pages |
| `redb/3` | *redb*[~][redb], with a file that isn't synced. Close it in order before anyone copies the file, or whoever opens that has to read all of it | *redb*[~][redb] keeps their pages in the file, which grows while anyone reads one. After a write that failed it refuses every other, so have the server stop and recover |
| `sqlite/3` | *SQLite*[~][sqlite] in WAL mode, with `synchronous = OFF` and a table `WITHOUT ROWID` | The log keeps what came since. It can only start over while nobody needs it, and somebody always has the latest version. So before a change, once the log is long, copy it into the file, and move the latest version onto a new connection, which needs the file alone |

### Turso

Use *Turso*[~][turso] at upstream *revision 032f5bb*[~][turso-source]
(crate `turso_core`, release 0.9.0-pre.1), with default features off and `fs`,
`conn_raw_api`, and `uuid` enabled. Open each file with `PRAGMA page_size = 16384`
and `PRAGMA journal_mode = mvcc`, and have all entries in one table:

```sql
CREATE TABLE entries (key BLOB PRIMARY KEY NOT NULL, value BLOB NOT NULL);
```

Disable automatic checkpoints, and checkpoint after every change, or the engine keeps each version of a row in memory. Have the file go through a
copy-on-write *VFS*[~][virtual-file-system]: a version that someone reads keeps the pages that it had, so what a change costs grows with what
it changes, not with the store.
