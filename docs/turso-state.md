[auth-protocol]: <auth-protocol.md>
[basin]: <glossary/basin.md>
[basin-backup]: <basin-backup.md>
[basin-rows]: <basin-rows.md>
[delta-event]: <glossary/delta-event.md>
[deltaflow-protocol]: <deltaflow-protocol.md>
[follower]: <glossary/follower.md>
[leader]: <glossary/leader.md>
[logical-frame]: <glossary/logical-frame.md>
[milestone]: <glossary/milestone.md>
[timeline]: <glossary/timeline.md>
[turso]: <glossary/turso.md>
[turso-source]: <https://github.com/tursodatabase/turso/tree/032f5bb2c7e74107f7ef9b66d576312379000a88>
[virtual-file-system]: <glossary/virtual-file-system.md>

# Materialized state

Materialize state in *Turso*[~][turso] at upstream *revision 032f5bb*[~][turso-source]
(crate `turso_core`, release 0.9.0-pre.1), with default features off and `fs`,
`conn_raw_api`, and `uuid` enabled. Open each database with `PRAGMA page_size = 16384`
and `PRAGMA journal_mode = mvcc`. Disable automatic checkpoints; checkpoint explicitly.

Events have no part of these files, only the *rows that they change*[~][basin-rows], so what a server has in them
is its own affair, but for the images in a *backup*[~][basin-backup]. Their `version` is
`0.9.0-pre.1+032f5bb2c7e74107f7ef9b66d576312379000a88`, and readers refuse images of versions that they cannot open.

Every event's transaction records its *Milestone*[~][milestone] in the `basin` row of
`default.turso` and of `kernel.turso`. An event that *changes who may do what*[~][auth-protocol] has rows of
`auth.turso` too, which skips every other. The rows of a new database are those that its schema starts with, and
its first event says them all.

To know which rows a transaction changed, enable portable logical changes on the connection that leads
(`connection.set_portable_logical_changes_enabled(true)`) and read the transaction's *logical frame*[~][logical-frame], which names
them. Take what they were from the version before it, and what they are from the one after, and leave out those that are the same.

## Files

Keep every database in a file, whether a server leads, follows, or recovers. Never hold
one in memory, nor a whole image of one, however small it is.

Replay an event by making its rows' changes in a transaction for each database, in the files of the state before it, through a
copy-on-write *VFS*[~][virtual-file-system]: its work grows with what the event changed,
not with the database. Check each old row on the way, and the new state in the open transactions; if the event is refused,
roll all of them back. Commit only once every database has passed, and stop if one then fails. Checkpoint when a version has
to be pinned, or once 256 changed rows wait for it, not after each event: until then the engine keeps every version of them in
memory, and a row with many takes long to read. A database that no event carries, such as
the index of *recent events*[~][deltaflow-protocol], goes forward and back with those that do. A *follower*[~][follower] that starts to
*lead*[~][leader] writes to the files it has. Branch a database, when needed, by sharing
its unchanged pages. Stream a *backup's*[~][basin-backup] images to and from files, and
compute their checksums on the way.

Sync none of these files, whatever the engine asks. A server that starts reads only its
*Basin's*[~][basin] backup and *Timeline*[~][timeline], never what an earlier one left in a file, so a
crash can lose nothing that counts. Servers may share a folder for these files, each
locking what it uses, so that one that starts can delete what a killed one left.

## Groups

All participants in one group share the same base (`auth.turso` aside), resulting
*Milestone*[~][milestone], and predecessor digest. Validate every candidate before advancing the visible
prefix. Local rollback restores the whole group, including writers' engine state
and sidecars; the published *Timeline event*[~][delta-event] remains the boundary.
